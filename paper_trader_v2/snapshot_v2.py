#!/usr/bin/env python3
"""
v2.0 Dashboard Snapshot Exporter.

Builds the exact same snapshot schema as paper_trader/neon_sync.py from
paper_trader_v2/paper_trading_v2.sqlite (read-only) and atomically writes:
  1. /workspace/kalshi-weather/paper_trader_v2/live_snapshot_v2.json
  2. /workspace/kalshi-weather/web-pwa/dist/snapshot_v2.json
  3. /workspace/kalshi-weather/web-pwa/public/snapshot_v2.json

Because pages-mirror/publish.py (untouched v1.0 daemon) syncs web-pwa/dist/*
into pages-mirror/ and force-pushes to gh-pages every 120s, writing
web-pwa/dist/snapshot_v2.json automatically publishes live v2.0 data to
https://santoshi15.github.io/kalshi-weather-paper/ with ZERO changes to any
running v1.0 daemon!
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import os
import sqlite3
import sys
import tempfile

ROOT = "/workspace/kalshi-weather"


def _load_even_split_divisor() -> int:
    """UNCAPPED_EVEN_SPLIT_DIVISOR from the sibling strategies_v2_frozen.py (loaded by file path so a
    different copy on sys.path can never shadow it)."""
    import importlib.util

    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "strategies_v2_frozen.py")
    spec = importlib.util.spec_from_file_location("_kw_strategies_v2_frozen_snapshot", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod  # dataclasses resolve string annotations via sys.modules
    spec.loader.exec_module(mod)
    return int(mod.UNCAPPED_EVEN_SPLIT_DIVISOR)


UNCAPPED_EVEN_SPLIT_DIVISOR = _load_even_split_divisor()
V2_DIR = os.path.join(ROOT, "paper_trader_v2")
V2_DB = os.path.join(V2_DIR, "paper_trading_v2.sqlite")
V2_PID = os.path.join(V2_DIR, "paper_trader_v2.pid")
EXPORT_LOCAL = os.path.join(V2_DIR, "live_snapshot_v2.json")
EXPORT_DIST = os.path.join(ROOT, "web-pwa", "dist", "snapshot_v2.json")
EXPORT_PUBLIC = os.path.join(ROOT, "web-pwa", "public", "snapshot_v2.json")
DEFAULT_ACCOUNT_V2 = "acct_v2_2500"
UNCAPPED_ACCOUNT_V2 = "acct_v2_2500_uncapped"
UNCAPPED_NOTE = (
    "Even-split paper account (v2.1 $2,500 Even split 1/12, id acct_v2_2500_uncapped): same v2.1 "
    "signals/gates/cancels as the capped accounts, no portfolio caps, no drawdown halt. Each bet is sized "
    "at current equity / 12 (recomputed at every placement), limited by available cash; when less than a "
    "full slot of cash is left the remaining cash is used (subject to the strategy minimum quantity). "
    "Every valid signal gets an unlimited-cash capacity tracker, whether or not the "
    "account could fund it: capacity_qty = contracts that traded through our FIFO queue position on the real "
    "Kalshi tape while the strategy's order would still be live; for takers = displayed ask depth at or below "
    "max price. Capacity IGNORES OUR OWN MARKET IMPACT (a large real order would change the book/queue). "
    "Not part of the shared $2,500 All Live total."
)
HYPOTHETICAL_NOTE = (
    "HYPOTHETICAL P&L: each tracker's full capacity settled at $1 (winning side) / $0, minus capacity cost and "
    "fees (maker $0; taker exact Kalshi taker fee). Completely separate from the account's real paper P&L; "
    "ignores our own market impact. Independent trackers on the same ticker (different side/price/strategy) "
    "can count the same trade prints, so totals can overlap. Funded = the even-split account placed a real "
    "paper order for the signal (real fills are part of the capacity); unfunded = no real order "
    "(see unfunded_reason)."
)
MAX_EXPORTED_TRACKER_ROWS = 300  # rows are capped; totals always cover every tracker

sys.path.insert(0, os.path.join(ROOT, "dashboard"))
with contextlib.redirect_stdout(io.StringIO()):
    import server as dash  # read-only dashboard builders


def _ro_connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


def _write_atomic(dest_path: str, payload_text: str) -> None:
    """Write payload_text to dest_path atomically using a temp file in V2_DIR (same FS),
    so no temporary file ever appears inside web-pwa/dist while publish.py syncs it."""
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp_snap_v2_", dir=V2_DIR)
    try:
        with os.fdopen(fd, "w") as f:
            f.write(payload_text)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, dest_path)
    except Exception:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise


def _empty_bucket() -> dict:
    return {
        "signals": 0, "live": 0, "capacity_qty": 0, "capacity_notional": 0.0, "capacity_fees": 0.0,
        "settled": 0, "settled_capacity_qty": 0, "hypo_payout": 0.0, "hypo_fees": 0.0, "hypo_net_pnl": 0.0,
        "wins": 0,
    }


def _add(b: dict, r: dict) -> None:
    b["signals"] += 1
    b["live"] += 1 if r["shadow_active"] else 0
    b["capacity_qty"] += int(r["capacity_qty"] or 0)
    b["capacity_notional"] += float(r["capacity_notional"] or 0.0)
    b["capacity_fees"] += float(r["capacity_fee"] or 0.0)
    if r["settlement_result"] in ("yes", "no"):
        b["settled"] += 1
        b["settled_capacity_qty"] += int(r["capacity_qty"] or 0)
        b["hypo_payout"] += float(r["hypo_payout"] or 0.0)
        b["hypo_fees"] += float(r["hypo_fees"] or 0.0)
        b["hypo_net_pnl"] += float(r["hypo_net_pnl"] or 0.0)
        b["wins"] += 1 if r["side"] == r["settlement_result"] else 0


def _round_bucket(b: dict) -> dict:
    for k in ("capacity_notional", "capacity_fees", "hypo_payout", "hypo_fees", "hypo_net_pnl"):
        b[k] = round(b[k], 4)
    b["pending_settlement"] = b["signals"] - b["settled"]
    return b


def _meta(conn: sqlite3.Connection, key: str):
    try:
        r = conn.execute("SELECT value, updated_utc FROM uncapped_tracker_meta WHERE key = ?", (key,)).fetchone()
    except sqlite3.Error:
        return None
    if not r:
        return None
    try:
        v = json.loads(r[0])
    except ValueError:
        return None
    if isinstance(v, dict):
        v.setdefault("updated_utc", r[1])
    return v


def build_uncapped_section(conn: sqlite3.Connection, account_id: str = UNCAPPED_ACCOUNT_V2) -> dict:
    """Uncapped account summary + per-signal liquidity-capacity trackers (read-only; tolerant of old DBs).

    totals keep the KW-29 keys (orders = real uncapped orders, actual_filled_*, capacity_* now across ALL
    trackers) and add signals_tracked, funded/unfunded buckets and HYPOTHETICAL settled P&L.
    """
    out = {"account_id": account_id, "note": UNCAPPED_NOTE, "hypothetical_note": HYPOTHETICAL_NOTE,
           "account": None, "rows": [], "totals": {}, "maintenance": None, "settlement_polling": None}
    acct = conn.execute("SELECT * FROM accounts WHERE account_id = ?", (account_id,)).fetchone()
    if acct is not None:
        a = dict(acct)
        a["equity"] = round(
            float(a["cash_available"]) + float(a["reserved_orders"]) + float(a["locked_positions"]), 6
        )
        out["account"] = a
        out["label"] = a.get("label")
        # KW-31 even-split sizing: next bet size = current equity / divisor (capped by available cash).
        out["sizing"] = {
            "rule": "even_split",
            "divisor": UNCAPPED_EVEN_SPLIT_DIVISOR,
            "slot_usd": round(max(0.0, a["equity"]) / UNCAPPED_EVEN_SPLIT_DIVISOR, 2),
        }
    tbls = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    rows: list = []
    if "uncapped_trackers" in tbls:
        rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT t.tracker_id, t.real_order_id AS order_id, t.strategy_id, t.ticker, t.side, t.order_type,
                       t.limit_price, t.signal_price, t.real_qty_ordered AS qty_ordered, t.queue_ahead_init,
                       t.displayed_depth_at_placement, t.capacity_qty, t.capacity_notional, t.capacity_fee,
                       t.shadow_active, t.shadow_end_reason, t.shadow_end_utc, t.created_utc, t.close_time_utc,
                       t.funded, t.unfunded_reason, t.signal_count, t.settlement_result, t.settled_utc,
                       t.hypo_payout, t.hypo_fees, t.hypo_net_pnl, t.maint_skip_count, t.maint_fail_count,
                       t.source,
                       o.status, COALESCE(o.qty_filled, 0) AS actual_filled_qty,
                       COALESCE((SELECT SUM(f.notional) FROM fills f
                                 WHERE t.real_order_id IS NOT NULL AND f.order_id = t.real_order_id), 0.0)
                           AS actual_filled_notional
                FROM uncapped_trackers t LEFT JOIN orders o ON o.order_id = t.real_order_id
                WHERE t.account_id = ?
                ORDER BY t.created_utc DESC
                """,
                (account_id,),
            )
        ]
    elif "uncapped_liquidity" in tbls:  # pre-KW-29b DB: legacy per-order rows are all funded
        rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT ul.order_id AS tracker_id, ul.order_id, ul.strategy_id, ul.ticker, ul.side, ul.order_type,
                       ul.limit_price, ul.limit_price AS signal_price, ul.qty_ordered, ul.queue_ahead_init,
                       ul.displayed_depth_at_placement, ul.capacity_qty, ul.capacity_notional,
                       0.0 AS capacity_fee, ul.shadow_active, ul.shadow_end_reason, ul.shadow_end_utc,
                       ul.created_utc, NULL AS close_time_utc, 1 AS funded, NULL AS unfunded_reason,
                       1 AS signal_count, NULL AS settlement_result, NULL AS settled_utc, NULL AS hypo_payout,
                       NULL AS hypo_fees, NULL AS hypo_net_pnl, 0 AS maint_skip_count, 0 AS maint_fail_count,
                       'legacy_uncapped_liquidity' AS source,
                       o.status, COALESCE(o.qty_filled, 0) AS actual_filled_qty,
                       COALESCE((SELECT SUM(f.notional) FROM fills f WHERE f.order_id = ul.order_id), 0.0)
                           AS actual_filled_notional
                FROM uncapped_liquidity ul LEFT JOIN orders o ON o.order_id = ul.order_id
                WHERE ul.account_id = ?
                ORDER BY ul.created_utc DESC
                """,
                (account_id,),
            )
        ]
    funded_b, unfunded_b = _empty_bucket(), _empty_bucket()
    reasons: dict = {}
    act_q = 0
    act_n = 0.0
    partial = 0
    for r in rows:
        r["actual_filled_qty"] = int(r["actual_filled_qty"] or 0)
        r["actual_filled_notional"] = round(float(r["actual_filled_notional"] or 0.0), 6)
        funded = bool(r["funded"])
        if funded:
            # partial funding: the unlimited-cash capacity exceeded what the cash-limited real order bought
            r["funding_status"] = "funded_partial" if int(r["capacity_qty"] or 0) > r["actual_filled_qty"] else "funded"
            r["unfunded_capacity_qty"] = max(0, int(r["capacity_qty"] or 0) - r["actual_filled_qty"])
            partial += 1 if r["funding_status"] == "funded_partial" else 0
            act_q += r["actual_filled_qty"]
            act_n += r["actual_filled_notional"]
            _add(funded_b, r)
        else:
            r["funding_status"] = "unfunded"
            r["unfunded_capacity_qty"] = int(r["capacity_qty"] or 0)
            reasons[r["unfunded_reason"] or "UNKNOWN"] = reasons.get(r["unfunded_reason"] or "UNKNOWN", 0) + 1
            _add(unfunded_b, r)
    funded_b["actual_filled_qty"] = act_q
    funded_b["actual_filled_notional"] = round(act_n, 4)
    funded_b["partial_signals"] = partial
    funded_b["unfunded_remainder_qty"] = sum(r["unfunded_capacity_qty"] for r in rows if r["funded"])
    unfunded_b["reasons"] = dict(sorted(reasons.items(), key=lambda kv: -kv[1]))
    allb = _empty_bucket()
    for r in rows:
        _add(allb, r)
    _round_bucket(funded_b)
    _round_bucket(unfunded_b)
    _round_bucket(allb)
    cap_q = allb["capacity_qty"]
    out["rows"] = rows[:MAX_EXPORTED_TRACKER_ROWS]
    out["rows_total"] = len(rows)
    out["rows_exported"] = len(out["rows"])
    out["rows_truncated"] = len(rows) > MAX_EXPORTED_TRACKER_ROWS
    out["totals"] = {
        # KW-29 keys (orders = real uncapped orders; capacity_* now covers ALL trackers)
        "orders": sum(1 for r in rows if r["order_id"]),
        "maker_orders": sum(1 for r in rows if r["order_id"] and r["order_type"] == "maker"),
        "taker_orders": sum(1 for r in rows if r["order_id"] and r["order_type"] == "taker"),
        "shadow_active": allb["live"],
        "actual_filled_qty": act_q,
        "capacity_qty": cap_q,
        "actual_filled_notional": round(act_n, 4),
        "capacity_notional": allb["capacity_notional"],
        "capacity_utilization_pct": round(100.0 * act_q / cap_q, 2) if cap_q > 0 else None,
        # KW-29b per-signal totals (HYPOTHETICAL P&L, net of fees)
        "signals_tracked": allb["signals"],
        "signals_live": allb["live"],
        "capacity_fees": allb["capacity_fees"],
        "settled_signals": allb["settled"],
        "pending_settlement": allb["pending_settlement"],
        "hypo_payout": allb["hypo_payout"],
        "hypo_fees": allb["hypo_fees"],
        "hypo_net_pnl": allb["hypo_net_pnl"],
        "funded": funded_b,
        "unfunded": unfunded_b,
        # per-tracker maintenance undercount visibility (sums of per-tracker counters, all rows)
        "maint_skip_tracker_cycles": sum(int(r["maint_skip_count"] or 0) for r in rows),
        "maint_fail_tracker_cycles": sum(int(r["maint_fail_count"] or 0) for r in rows),
        "trackers_ever_skipped": sum(1 for r in rows if int(r["maint_skip_count"] or 0) > 0),
    }
    if "uncapped_tracker_meta" in tbls:
        latest = _meta(conn, "maint_latest")
        cum = _meta(conn, "maint_cumulative")
        if latest or cum:
            out["maintenance"] = {"latest": latest, "cumulative": cum}
        out["settlement_polling"] = _meta(conn, "settle_latest")
    return out


def build_v2_snapshot(db_path: str = V2_DB) -> dict:
    # Point dashboard/server.py module globals temporarily at v2 DB/PID (in this process only!)
    orig_db = dash.PAPER_DB
    orig_pid = getattr(dash, "PAPER_PID_FILE", None)
    dash.PAPER_DB = db_path
    setattr(dash, "PAPER_PID_FILE", V2_PID)
    try:
        conn = _ro_connect(db_path)
        try:
            accounts = [
                r[0]
                for r in conn.execute(
                    "SELECT account_id FROM accounts ORDER BY starting_equity ASC, account_id ASC"
                )
            ]
            tables = [
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' ORDER BY rowid"
                )
            ]

            def all_rows(table: str, order: str):
                return [dict(r) for r in conn.execute(f"SELECT * FROM {table} ORDER BY {order}")]

            sample_orders = all_rows("orders", "created_utc DESC")
            sample_fills = all_rows("fills", "filled_utc DESC")
            sample_positions = all_rows("positions", "opened_utc DESC")
            sample_accounts = all_rows("accounts", "starting_equity ASC, account_id ASC")
            uncapped = build_uncapped_section(conn)
        finally:
            conn.close()

        default_acct = DEFAULT_ACCOUNT_V2 if DEFAULT_ACCOUNT_V2 in accounts else (accounts[0] if accounts else DEFAULT_ACCOUNT_V2)
        overview = dash.build_overview(default_acct)
        decisions = dash.build_decisions(default_acct, "all", "all", 300)
        health = dash.build_health(default_acct)

        by_account = {}
        for aid in accounts:
            by_account[aid] = {
                "overview": overview if aid == default_acct else dash.build_overview(aid),
                "decisions": decisions if aid == default_acct else dash.build_decisions(aid, "all", "all", 300),
            }

        now_utc = dt.datetime.now(dt.timezone.utc).isoformat()
        return {
            "version": "v2.1",
            "overview": overview,
            "decisions": decisions,
            "health": health,
            "tables": tables,
            "sample_orders": sample_orders,
            "sample_fills": sample_fills,
            "sample_positions": sample_positions,
            "sample_accounts": sample_accounts,
            "generated_at": now_utc,
            "schema_version": 2,
            "by_account": by_account,
            "all_orders": sample_orders,
            "all_fills": sample_fills,
            "all_positions": sample_positions,
            # KW-29: uncapped account liquidity-capacity report (NOT part of the $2,500 All Live total).
            "uncapped": uncapped,
        }
    finally:
        dash.PAPER_DB = orig_db
        if orig_pid is not None:
            setattr(dash, "PAPER_PID_FILE", orig_pid)


def export_v2_snapshot(db_path: str = V2_DB) -> dict:
    snap = build_v2_snapshot(db_path)
    text = json.dumps(snap, separators=(",", ":"), default=str)
    _write_atomic(EXPORT_LOCAL, text)
    if os.path.isdir(os.path.dirname(EXPORT_DIST)):
        _write_atomic(EXPORT_DIST, text)
    if os.path.isdir(os.path.dirname(EXPORT_PUBLIC)):
        _write_atomic(EXPORT_PUBLIC, text)
    return snap


if __name__ == "__main__":
    s = export_v2_snapshot()
    print(f"Exported v2 snapshot: generated_at={s['generated_at']}, accounts={list(s['by_account'].keys())}")
