#!/usr/bin/env python3
"""
Read-Only Live Monitoring Dashboard Server for Kalshi Weather Paper Trader.

Zero external dependencies (Python 3.13 stdlib ThreadingHTTPServer).
Reads strictly in read-only mode from paper_trading.sqlite and l2_tape.sqlite.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import signal
import sqlite3
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional

ROOT_DIR = "/workspace/kalshi-weather"
PAPER_DB = os.path.join(ROOT_DIR, "paper_trader", "paper_trading.sqlite")
PAPER_PID_FILE = os.path.join(ROOT_DIR, "paper_trader", "paper_trader.pid")
L2_DB = os.path.join(ROOT_DIR, "data", "l2_live", "l2_tape.sqlite")
L2_STATUS_FILE = os.path.join(ROOT_DIR, "data", "l2_live", "collector_status.json")
L2_PID_FILE = os.path.join(ROOT_DIR, "collector", "l2_recorder.pid")

DASH_DIR = os.path.join(ROOT_DIR, "dashboard")
STATIC_DIR = os.path.join(DASH_DIR, "static")
DASH_PID_FILE = os.path.join(DASH_DIR, "dashboard.pid")
DASH_LOG_FILE = os.path.join(DASH_DIR, "dashboard.log")

HOST = "127.0.0.1"
PORT = 8765

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(DASH_LOG_FILE), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("dashboard")


def ro_connect(db_path: str) -> Optional[sqlite3.Connection]:
    if not os.path.exists(db_path):
        return None
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def pid_alive(pid_file: str) -> Dict[str, Any]:
    if not os.path.exists(pid_file):
        return {"pid": None, "alive": False}
    try:
        pid = int(open(pid_file).read().strip())
        os.kill(pid, 0)
        return {"pid": pid, "alive": True}
    except Exception:
        return {"pid": None, "alive": False}


def rows_to_dicts(rows: List[sqlite3.Row]) -> List[dict]:
    return [dict(r) for r in rows]


def build_overview(account_id: str) -> dict:
    conn = ro_connect(PAPER_DB)
    if conn is None:
        return {"error": "paper_trading.sqlite not initialized yet"}
    try:
        accts_raw = rows_to_dicts(conn.execute("SELECT * FROM accounts ORDER BY starting_equity ASC, account_id ASC").fetchall())
        if not accts_raw:
            return {"error": "No accounts found"}

        valid_ids = {a["account_id"] for a in accts_raw}
        if account_id not in valid_ids:
            account_id = "acct_2500_dynamic" if "acct_2500_dynamic" in valid_ids else accts_raw[0]["account_id"]

        accounts_out = []
        selected_acct = None
        for a in accts_raw:
            aid = a["account_id"]
            eq = round(float(a["cash_available"]) + float(a["reserved_orders"]) + float(a["locked_positions"]), 2)
            start_eq = float(a["starting_equity"])
            roe_pct = round(((eq - start_eq) / start_eq) * 100.0, 2) if start_eq > 0 else 0.0

            # Order fill rate & settled win rate
            ord_stats = conn.execute(
                """
                SELECT COUNT(*) AS total_orders,
                       SUM(CASE WHEN qty_filled > 0 THEN 1 ELSE 0 END) AS filled_orders,
                       SUM(qty_ordered) AS total_qty_ord,
                       SUM(qty_filled) AS total_qty_fil
                FROM orders WHERE account_id = ?
                """,
                (aid,),
            ).fetchone()
            tot_ord = int(ord_stats["total_orders"] or 0)
            fil_ord = int(ord_stats["filled_orders"] or 0)
            fill_rate = round((fil_ord / tot_ord) * 100.0, 1) if tot_ord > 0 else 0.0

            pos_stats = conn.execute(
                """
                SELECT COUNT(*) AS settled_n,
                       SUM(CASE WHEN realized_pnl > 0 THEN 1 ELSE 0 END) AS wins_n
                FROM positions WHERE account_id = ? AND status = 'settled'
                """,
                (aid,),
            ).fetchone()
            set_n = int(pos_stats["settled_n"] or 0)
            win_n = int(pos_stats["wins_n"] or 0)
            win_rate = round((win_n / set_n) * 100.0, 1) if set_n > 0 else None

            open_pos_cnt = conn.execute(
                "SELECT COUNT(*) FROM positions WHERE account_id = ? AND status = 'open'", (aid,)
            ).fetchone()[0]
            open_ord_cnt = conn.execute(
                "SELECT COUNT(*) FROM orders WHERE account_id = ? AND status IN ('open', 'partial')", (aid,)
            ).fetchone()[0]

            enriched = {
                **a,
                "equity": eq,
                "roe_pct": roe_pct,
                "max_drawdown_pct_display": round(float(a["max_drawdown_pct"]) * 100.0, 2),
                "total_orders": tot_ord,
                "filled_orders": fil_ord,
                "fill_rate_pct": fill_rate,
                "settled_positions": set_n,
                "wins": win_n,
                "win_rate_pct": win_rate,
                "open_positions_count": open_pos_cnt,
                "open_orders_count": open_ord_cnt,
            }
            accounts_out.append(enriched)
            if aid == account_id:
                selected_acct = enriched

        # Equity curve (last 180 points)
        eq_curve = rows_to_dicts(
            conn.execute(
                """
                SELECT ts_utc, equity, cash_available, reserved_orders, locked_positions, realized_pnl, drawdown_pct
                FROM equity_curve WHERE account_id = ?
                ORDER BY id DESC LIMIT 180
                """,
                (account_id,),
            ).fetchall()
        )
        eq_curve.reverse()

        # Frozen v1.0 strategy scorecards for selected account
        strats = rows_to_dicts(conn.execute("SELECT * FROM strategy_versions ORDER BY strategy_id ASC").fetchall())
        scorecards = []
        for s in strats:
            sid = s["strategy_id"]
            cfg = json.loads(s["config_json"])
            dec_counts = conn.execute(
                """
                SELECT
                    COUNT(*) AS opps,
                    SUM(CASE WHEN outcome = 'rejected' THEN 1 ELSE 0 END) AS rejections
                FROM decisions WHERE account_id = ? AND strategy_id = ?
                """,
                (account_id, sid),
            ).fetchone()
            o_stat = conn.execute(
                """
                SELECT
                    COUNT(*) AS orders_n,
                    SUM(CASE WHEN qty_filled > 0 THEN 1 ELSE 0 END) AS filled_n,
                    SUM(CASE WHEN status IN ('open', 'partial') THEN 1 ELSE 0 END) AS active_n
                FROM orders WHERE account_id = ? AND strategy_id = ?
                """,
                (account_id, sid),
            ).fetchone()
            p_stat = conn.execute(
                """
                SELECT
                    SUM(CASE WHEN status = 'open' THEN 1 ELSE 0 END) AS open_pos,
                    SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) AS settled_pos,
                    SUM(CASE WHEN status = 'settled' AND realized_pnl > 0 THEN 1 ELSE 0 END) AS wins,
                    SUM(CASE WHEN status = 'settled' THEN realized_pnl ELSE 0.0 END) AS pnl,
                    SUM(CASE WHEN status = 'settled' THEN cost_basis + fees_paid ELSE 0.0 END) AS risked
                FROM positions WHERE account_id = ? AND strategy_id = ?
                """,
                (account_id, sid),
            ).fetchone()

            orders_n = int(o_stat["orders_n"] or 0)
            filled_n = int(o_stat["filled_n"] or 0)
            settled_n = int(p_stat["settled_pos"] or 0)
            wins_n = int(p_stat["wins"] or 0)
            pnl = round(float(p_stat["pnl"] or 0.0), 2)
            risked = float(p_stat["risked"] or 0.0)

            scorecards.append({
                "strategy_id": sid,
                "version": s["version"],
                "name": s["name"],
                "family": s["family"],
                "order_type": s["order_type"],
                "config_hash": s["config_hash"],
                "enabled": bool(s["enabled"]),
                "description": cfg.get("description", ""),
                "opportunities": int(dec_counts["opps"] or 0),
                "rejections": int(dec_counts["rejections"] or 0),
                "orders_placed": orders_n,
                "active_orders": int(o_stat["active_n"] or 0),
                "orders_filled": filled_n,
                "fill_rate_pct": round((filled_n / orders_n) * 100.0, 1) if orders_n > 0 else 0.0,
                "open_positions": int(p_stat["open_pos"] or 0),
                "settled_trades": settled_n,
                "wins": wins_n,
                "win_rate_pct": round((wins_n / settled_n) * 100.0, 1) if settled_n > 0 else None,
                "realized_pnl": pnl,
                "roi_pct": round((pnl / risked) * 100.0, 2) if risked > 0 else None,
            })

        active_orders = rows_to_dicts(
            conn.execute(
                """
                SELECT order_id, strategy_id, subtag, ticker, event_ticker, family, station_code,
                       region, side, order_type, limit_price, qty_ordered, qty_filled, qty_remaining,
                       queue_ahead_init, queue_ahead_rem, capital_reserved, fair_prob,
                       market_bid, market_ask, weather_note, status, created_utc
                FROM orders
                WHERE account_id = ? AND status IN ('open', 'partial')
                ORDER BY created_utc DESC LIMIT 100
                """,
                (account_id,),
            ).fetchall()
        )

        open_positions = rows_to_dicts(
            conn.execute(
                """
                SELECT position_id, strategy_id, subtag, ticker, event_ticker, family, station_code,
                       region, side, qty, avg_entry_price, cost_basis, fees_paid,
                       fair_prob_entry, weather_note, opened_utc
                FROM positions
                WHERE account_id = ? AND status = 'open'
                ORDER BY opened_utc DESC LIMIT 100
                """,
                (account_id,),
            ).fetchall()
        )

        recent_fills = rows_to_dicts(
            conn.execute(
                """
                SELECT fill_id, order_id, strategy_id, subtag, ticker, station_code, family,
                       side, order_type, fill_price, qty, notional, fee_usd, fair_prob, filled_utc
                FROM fills
                WHERE account_id = ?
                ORDER BY filled_utc DESC LIMIT 40
                """,
                (account_id,),
            ).fetchall()
        )

        recent_settled = rows_to_dicts(
            conn.execute(
                """
                SELECT position_id, strategy_id, subtag, ticker, station_code, family, side, qty,
                       avg_entry_price, cost_basis, fees_paid, settlement_result, payout,
                       realized_pnl, settled_utc
                FROM positions
                WHERE account_id = ? AND status = 'settled'
                ORDER BY settled_utc DESC LIMIT 40
                """,
                (account_id,),
            ).fetchall()
        )

        return {
            "ts_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "selected_account_id": account_id,
            "accounts": accounts_out,
            "selected_account": selected_acct,
            "equity_curve": eq_curve,
            "strategies": scorecards,
            "active_orders": active_orders,
            "open_positions": open_positions,
            "recent_fills": recent_fills,
            "recent_settled": recent_settled,
        }
    finally:
        conn.close()


def build_decisions(account_id: str, strategy_id: str, outcome: str, limit: int) -> dict:
    conn = ro_connect(PAPER_DB)
    if conn is None:
        return {"decisions": [], "reason_counts": []}
    try:
        clauses = ["1=1"]
        params: List[Any] = []
        if account_id and account_id != "all":
            clauses.append("account_id = ?")
            params.append(account_id)
        if strategy_id and strategy_id != "all":
            clauses.append("strategy_id = ?")
            params.append(strategy_id)
        if outcome and outcome != "all":
            clauses.append("outcome = ?")
            params.append(outcome)

        where = " AND ".join(clauses)
        rows = rows_to_dicts(
            conn.execute(
                f"""
                SELECT decision_id, ts_utc, cycle_num, account_id, strategy_id, subtag,
                       ticker, station_code, family, side, price, fair_prob, edge_c,
                       outcome, reason, details_json
                FROM decisions
                WHERE {where}
                ORDER BY decision_id DESC LIMIT ?
                """,
                params + [min(max(limit, 10), 300)],
            ).fetchall()
        )
        reason_counts = rows_to_dicts(
            conn.execute(
                f"""
                SELECT outcome, reason, COUNT(*) AS cnt
                FROM decisions
                WHERE {where}
                GROUP BY outcome, reason
                ORDER BY cnt DESC LIMIT 20
                """,
                params,
            ).fetchall()
        )
        return {"decisions": rows, "reason_counts": reason_counts}
    finally:
        conn.close()


def build_health(account_id: str) -> dict:
    paper_proc = pid_alive(PAPER_PID_FILE)
    l2_proc = pid_alive(L2_PID_FILE)

    l2_status = {}
    if os.path.exists(L2_STATUS_FILE):
        try:
            l2_status = json.load(open(L2_STATUS_FILE))
        except Exception:
            l2_status = {}

    conn = ro_connect(PAPER_DB)
    if conn is None:
        return {"error": "paper_trading.sqlite unavailable"}
    try:
        last_health = conn.execute("SELECT * FROM engine_health ORDER BY id DESC LIMIT 1").fetchone()
        recent_cycles = rows_to_dicts(
            conn.execute(
                "SELECT cycle_num, ts_utc, cycle_sec, markets_scanned, opportunities_found, orders_placed, fills_count, cancels_count, api_errors, hits_429, stale_stations, status FROM engine_health ORDER BY id DESC LIMIT 15"
            ).fetchall()
        )

        # Account equity & regional cluster exposures
        acct = conn.execute("SELECT * FROM accounts WHERE account_id = ?", (account_id,)).fetchone()
        if acct is None:
            acct = conn.execute("SELECT * FROM accounts LIMIT 1").fetchone()
        aid = acct["account_id"]
        eq = float(acct["cash_available"]) + float(acct["reserved_orders"]) + float(acct["locked_positions"])
        cap_usd = round(eq * 0.25, 2)

        regions = {r: {"region": r, "reserved_usd": 0.0, "locked_usd": 0.0, "total_usd": 0.0, "cap_usd": cap_usd, "pct_of_equity": 0.0}
                   for r in ("Northeast", "Midwest", "South", "West")}
        for r in conn.execute(
            "SELECT region, SUM(capital_reserved) AS res FROM orders WHERE account_id = ? AND status IN ('open', 'partial') GROUP BY region",
            (aid,),
        ).fetchall():
            reg = r["region"] if r["region"] in regions else "West"
            regions[reg]["reserved_usd"] = round(float(r["res"] or 0.0), 2)
        for r in conn.execute(
            "SELECT region, SUM(cost_basis) AS lck FROM positions WHERE account_id = ? AND status = 'open' GROUP BY region",
            (aid,),
        ).fetchall():
            reg = r["region"] if r["region"] in regions else "West"
            regions[reg]["locked_usd"] = round(float(r["lck"] or 0.0), 2)
        for reg_d in regions.values():
            tot = round(reg_d["reserved_usd"] + reg_d["locked_usd"], 2)
            reg_d["total_usd"] = tot
            reg_d["pct_of_equity"] = round((tot / eq) * 100.0, 2) if eq > 0 else 0.0

        # Circuit breakers across all accounts
        breakers = rows_to_dicts(
            conn.execute(
                "SELECT account_id, label, halted, halt_reason, daily_start_equity, cash_available, reserved_orders, locked_positions, max_drawdown_pct FROM accounts ORDER BY account_id"
            ).fetchall()
        )
        for b in breakers:
            b_eq = float(b["cash_available"]) + float(b["reserved_orders"]) + float(b["locked_positions"])
            d_start = float(b["daily_start_equity"])
            b["daily_pnl_pct"] = round(((b_eq - d_start) / d_start) * 100.0, 2) if d_start > 0 else 0.0

        # Weather stations freshness (latest row per station)
        weather_rows = rows_to_dicts(
            conn.execute(
                """
                SELECT w.*
                FROM weather_cache w
                INNER JOIN (
                    SELECT station_code, MIN(obs_age_min) AS min_age
                    FROM weather_cache
                    GROUP BY station_code
                ) g ON w.station_code = g.station_code AND w.obs_age_min = g.min_age
                GROUP BY w.station_code
                ORDER BY w.station_code ASC
                """
            ).fetchall()
        )

        return {
            "ts_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "paper_trader": {
                **paper_proc,
                "last_cycle": dict(last_health) if last_health else None,
                "recent_cycles": recent_cycles,
            },
            "l2_recorder": {
                **l2_proc,
                "status": l2_status,
            },
            "regional_exposure": list(regions.values()),
            "circuit_breakers": breakers,
            "weather_stations": weather_rows,
        }
    finally:
        conn.close()


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        # Quiet routine 200 logs; log errors only
        pass

    def _send_json(self, data: Any, status: int = 200) -> None:
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: str, content_type: str) -> None:
        if not os.path.exists(path):
            self.send_error(404, "Not found")
            return
        body = open(path, "rb").read()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        path = parsed.path

        if path == "/" or path == "/index.html":
            self._send_file(os.path.join(STATIC_DIR, "index.html"), "text/html; charset=utf-8")
            return
        if path == "/api/overview":
            aid = (qs.get("account_id") or ["acct_2500_dynamic"])[0]
            self._send_json(build_overview(aid))
            return
        if path == "/api/decisions":
            aid = (qs.get("account_id") or ["acct_2500_dynamic"])[0]
            sid = (qs.get("strategy_id") or ["all"])[0]
            out = (qs.get("outcome") or ["all"])[0]
            lim = int((qs.get("limit") or ["120"])[0])
            self._send_json(build_decisions(aid, sid, out, lim))
            return
        if path == "/api/health":
            aid = (qs.get("account_id") or ["acct_2500_dynamic"])[0]
            self._send_json(build_health(aid))
            return
        self.send_error(404, "Endpoint not found")


def main() -> None:
    with open(DASH_PID_FILE, "w") as f:
        f.write(str(os.getpid()))
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    log.info("Kalshi Weather Dashboard listening on http://%s:%d (PID=%d)", HOST, PORT, os.getpid())

    def _stop(signum, frame):
        log.info("Dashboard received signal %s, shutting down...", signum)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    try:
        server.serve_forever()
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        server.server_close()
        log.info("Dashboard server stopped.")


if __name__ == "__main__":
    main()
