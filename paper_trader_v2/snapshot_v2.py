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
V2_DIR = os.path.join(ROOT, "paper_trader_v2")
V2_DB = os.path.join(V2_DIR, "paper_trading_v2.sqlite")
V2_PID = os.path.join(V2_DIR, "paper_trader_v2.pid")
EXPORT_LOCAL = os.path.join(V2_DIR, "live_snapshot_v2.json")
EXPORT_DIST = os.path.join(ROOT, "web-pwa", "dist", "snapshot_v2.json")
EXPORT_PUBLIC = os.path.join(ROOT, "web-pwa", "public", "snapshot_v2.json")
DEFAULT_ACCOUNT_V2 = "acct_v2_2500"
UNCAPPED_ACCOUNT_V2 = "acct_v2_2500_uncapped"
UNCAPPED_NOTE = (
    "Uncapped paper account: same v2.1 signals/gates/cancels as the capped accounts, no portfolio caps, "
    "no drawdown halt. capacity_qty = contracts that traded through our FIFO queue position on the real "
    "Kalshi tape while the strategy's order would still be live (unlimited cash); for takers = displayed "
    "ask depth at or below max price at placement. Capacity IGNORES OUR OWN MARKET IMPACT (a large real "
    "order would change the book/queue). Not part of the shared $2,500 All Live total."
)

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


def build_uncapped_section(conn: sqlite3.Connection, account_id: str = UNCAPPED_ACCOUNT_V2) -> dict:
    """Uncapped account summary + per-order liquidity capacity rows (read-only; tolerant of old DBs)."""
    out = {"account_id": account_id, "note": UNCAPPED_NOTE, "account": None, "rows": [], "totals": {}}
    acct = conn.execute("SELECT * FROM accounts WHERE account_id = ?", (account_id,)).fetchone()
    if acct is not None:
        a = dict(acct)
        a["equity"] = round(
            float(a["cash_available"]) + float(a["reserved_orders"]) + float(a["locked_positions"]), 6
        )
        out["account"] = a
        out["label"] = a.get("label")
    has_tbl = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='uncapped_liquidity'"
    ).fetchone()
    rows = []
    if has_tbl:
        rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT ul.order_id, ul.strategy_id, ul.ticker, ul.side, ul.order_type, ul.limit_price,
                       ul.qty_ordered, ul.queue_ahead_init, ul.displayed_depth_at_placement,
                       ul.capacity_qty, ul.capacity_notional, ul.shadow_active, ul.shadow_end_reason,
                       ul.shadow_end_utc, ul.created_utc,
                       o.status, o.qty_filled AS actual_filled_qty,
                       COALESCE((SELECT SUM(f.notional) FROM fills f WHERE f.order_id = ul.order_id), 0.0)
                           AS actual_filled_notional
                FROM uncapped_liquidity ul LEFT JOIN orders o ON o.order_id = ul.order_id
                WHERE ul.account_id = ?
                ORDER BY ul.created_utc DESC
                """,
                (account_id,),
            )
        ]
    for r in rows:
        r["actual_filled_qty"] = int(r["actual_filled_qty"] or 0)
        r["actual_filled_notional"] = round(float(r["actual_filled_notional"] or 0.0), 6)
    act_q = sum(r["actual_filled_qty"] for r in rows)
    cap_q = sum(int(r["capacity_qty"] or 0) for r in rows)
    act_n = round(sum(r["actual_filled_notional"] for r in rows), 4)
    cap_n = round(sum(float(r["capacity_notional"] or 0.0) for r in rows), 4)
    out["rows"] = rows
    out["totals"] = {
        "orders": len(rows),
        "maker_orders": sum(1 for r in rows if r["order_type"] == "maker"),
        "taker_orders": sum(1 for r in rows if r["order_type"] == "taker"),
        "shadow_active": sum(1 for r in rows if r["shadow_active"]),
        "actual_filled_qty": act_q,
        "capacity_qty": cap_q,
        "actual_filled_notional": act_n,
        "capacity_notional": cap_n,
        "capacity_utilization_pct": round(100.0 * act_q / cap_q, 2) if cap_q > 0 else None,
    }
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
