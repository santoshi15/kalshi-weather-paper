#!/usr/bin/env python3
"""
Paper broker for non-weather strategies (KXRT, KXYTVIEWSW, KXYTVIEWSHIGH).

STRICTLY LOCAL SIMULATION. No order is ever sent to Kalshi.
- Exact quadratic:1 fees: maker $0, taker ceil(0.07*qty*p*(1-p)*100)/100.
- FIFO queue: queue_ahead_init = visible same-side bid depth at >= our price (0 if we improved).
  Trades at our price by the opposite taker drain the queue first; trades strictly through our
  price clear the queue and fill. Displayed depth decreases (cancels ahead) also advance us,
  capped so we never jump ahead of what the book shows.
- 1 position/resting order per ticker across ALL strategies; per-market, per-event and
  per-strategy concurrent risk caps; single $2,500 paper account acct_nw_2500.
"""
from __future__ import annotations

import datetime as dt
import json
import math
import sqlite3
import uuid
from typing import Any, Dict, List, Optional, Tuple

from strategies_nw_frozen import (
    ACCOUNT_ID, STARTING_EQUITY, FROZEN, FROZEN_HASHES, PORTFOLIO_MAX_CONCURRENT_RISK_USD,
    kalshi_maker_fee, kalshi_taker_fee,
)


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def parse_iso(s: str) -> float:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def iso(t: Optional[dt.datetime] = None) -> str:
    return (t or utc_now()).isoformat()


class Book:
    def __init__(self, ticker: str, yes_bids: List[Tuple[float, float]], no_bids: List[Tuple[float, float]]):
        self.ticker = ticker
        self.yes_bids = sorted([(round(p, 4), q) for p, q in yes_bids if q > 0], key=lambda x: -x[0])
        self.no_bids = sorted([(round(p, 4), q) for p, q in no_bids if q > 0], key=lambda x: -x[0])

    @property
    def best_yes_bid(self) -> float:
        return self.yes_bids[0][0] if self.yes_bids else 0.0

    @property
    def best_no_bid(self) -> float:
        return self.no_bids[0][0] if self.no_bids else 0.0

    @property
    def best_yes_ask(self) -> float:
        return round(1.0 - self.no_bids[0][0], 4) if self.no_bids else 1.0

    @property
    def best_no_ask(self) -> float:
        return round(1.0 - self.yes_bids[0][0], 4) if self.yes_bids else 1.0

    def depth_at_or_above(self, side: str, price: float) -> float:
        lv = self.yes_bids if side == "yes" else self.no_bids
        return sum(q for p, q in lv if p >= price - 1e-6)

    def asks_for(self, side: str) -> List[Tuple[float, float]]:
        """Asks available to a taker buying this side, ascending price."""
        opp = self.no_bids if side == "yes" else self.yes_bids
        return sorted([(round(1.0 - p, 4), q) for p, q in opp], key=lambda x: x[0])


SCHEMA = """
CREATE TABLE IF NOT EXISTS strategy_versions (
    strategy_id TEXT PRIMARY KEY, config_hash TEXT NOT NULL, config_json TEXT NOT NULL, registered_utc TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY, starting_equity REAL, cash_available REAL, reserved_orders REAL,
    locked_positions REAL, realized_pnl REAL, fees_paid REAL, updated_utc TEXT);
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY, account_id TEXT, strategy_id TEXT, strategy_hash TEXT, ticker TEXT,
    event_ticker TEXT, series TEXT, side TEXT, order_type TEXT, limit_price REAL, qty_ordered INTEGER,
    qty_filled INTEGER, qty_remaining INTEGER, queue_ahead_init REAL, queue_ahead_rem REAL,
    capital_reserved REAL, fair_prob REAL, note TEXT, status TEXT, cancel_reason TEXT,
    created_utc TEXT, updated_utc TEXT, last_trade_ts_seen REAL, close_time TEXT);
CREATE TABLE IF NOT EXISTS fills (
    fill_id TEXT PRIMARY KEY, order_id TEXT, account_id TEXT, strategy_id TEXT, ticker TEXT, event_ticker TEXT,
    side TEXT, order_type TEXT, fill_price REAL, qty INTEGER, notional REAL, fee_usd REAL, filled_utc TEXT);
CREATE TABLE IF NOT EXISTS positions (
    position_id TEXT PRIMARY KEY, account_id TEXT, strategy_id TEXT, ticker TEXT, event_ticker TEXT, series TEXT,
    side TEXT, qty INTEGER, avg_price REAL, cost REAL, fees REAL, status TEXT, result TEXT, payout REAL,
    pnl REAL, opened_utc TEXT, settled_utc TEXT, close_time TEXT);
CREATE TABLE IF NOT EXISTS decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT, cycle INTEGER, ts_utc TEXT, strategy_id TEXT, ticker TEXT,
    decision TEXT, reason TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS cycles (
    cycle INTEGER PRIMARY KEY, started_utc TEXT, finished_utc TEXT, summary_json TEXT);
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
"""


class NWBroker:
    def __init__(self, db_path: str):
        self.conn = sqlite3.connect(db_path, timeout=30)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.executescript(SCHEMA)
        now = iso()
        for sid, cfg in FROZEN.items():
            self.conn.execute("INSERT OR IGNORE INTO strategy_versions VALUES (?,?,?,?)",
                              (sid, FROZEN_HASHES[sid], json.dumps(cfg, sort_keys=True), now))
            row = self.conn.execute("SELECT config_hash FROM strategy_versions WHERE strategy_id=?", (sid,)).fetchone()
            if row["config_hash"] != FROZEN_HASHES[sid]:
                raise RuntimeError(f"Frozen hash changed for {sid}; refusing to mix versions in one DB")
        self.conn.execute(
            "INSERT OR IGNORE INTO accounts VALUES (?,?,?,?,?,?,?,?)",
            (ACCOUNT_ID, STARTING_EQUITY, STARTING_EQUITY, 0.0, 0.0, 0.0, 0.0, now))
        self.conn.commit()

    def account(self) -> sqlite3.Row:
        return self.conn.execute("SELECT * FROM accounts WHERE account_id=?", (ACCOUNT_ID,)).fetchone()

    def equity(self) -> float:
        a = self.account()
        return round(a["cash_available"] + a["reserved_orders"] + a["locked_positions"], 4)

    def _risk_rows(self) -> List[Tuple[str, str, str, float]]:
        rows = []
        for o in self.conn.execute("SELECT strategy_id, ticker, event_ticker, capital_reserved FROM orders WHERE status IN ('open','partial')"):
            rows.append((o["strategy_id"], o["ticker"], o["event_ticker"], float(o["capital_reserved"])))
        for p in self.conn.execute("SELECT strategy_id, ticker, event_ticker, cost, fees FROM positions WHERE status='open'"):
            rows.append((p["strategy_id"], p["ticker"], p["event_ticker"], float(p["cost"]) + float(p["fees"])))
        return rows

    def ticker_busy(self, ticker: str) -> bool:
        r = self.conn.execute("SELECT 1 FROM orders WHERE ticker=? AND status IN ('open','partial') LIMIT 1", (ticker,)).fetchone()
        if r:
            return True
        r = self.conn.execute("SELECT 1 FROM positions WHERE ticker=? LIMIT 1", (ticker,)).fetchone()
        return r is not None

    def risk_capacity(self, strategy_id: str, event_ticker: str) -> Tuple[float, str]:
        cfg = FROZEN[strategy_id]
        rows = self._risk_rows()
        ev_used = sum(r[3] for r in rows if r[0] == strategy_id and r[2] == event_ticker)
        st_used = sum(r[3] for r in rows if r[0] == strategy_id)
        tot_used = sum(r[3] for r in rows)
        caps = [
            (cfg["max_risk_per_market_usd"], "market"),
            (cfg["max_risk_per_event_usd"] - ev_used, "event"),
            (cfg["max_concurrent_risk_usd"] - st_used, "strategy"),
            (PORTFOLIO_MAX_CONCURRENT_RISK_USD - tot_used, "portfolio"),
            (float(self.account()["cash_available"]), "cash"),
        ]
        cap, which = min(caps, key=lambda x: x[0])
        return max(0.0, cap), which

    def place_maker(self, strategy_id: str, m: Dict[str, Any], side: str, price: float, book: Book,
                    fair_prob: Optional[float], note: str, now_ts: float) -> Optional[str]:
        ticker = m["ticker"]
        if self.ticker_busy(ticker):
            return None
        cap, _ = self.risk_capacity(strategy_id, m["event_ticker"])
        qty = int(math.floor(cap / price + 1e-9))
        if qty < 1:
            return None
        best = book.best_yes_bid if side == "yes" else book.best_no_bid
        if price > best + 1e-6:
            queue = 0.0
        else:
            queue = book.depth_at_or_above(side, price)
        notional = round(qty * price, 6)
        oid = "NW-" + uuid.uuid4().hex[:12]
        now = iso()
        self.conn.execute("UPDATE accounts SET cash_available=cash_available-?, reserved_orders=reserved_orders+?, updated_utc=? WHERE account_id=?",
                          (notional, notional, now, ACCOUNT_ID))
        self.conn.execute(
            """INSERT INTO orders (order_id, account_id, strategy_id, strategy_hash, ticker, event_ticker, series, side, order_type,
               limit_price, qty_ordered, qty_filled, qty_remaining, queue_ahead_init, queue_ahead_rem, capital_reserved, fair_prob,
               note, status, created_utc, updated_utc, last_trade_ts_seen, close_time)
               VALUES (?,?,?,?,?,?,?,?, 'maker', ?,?,?,?, ?,?,?,?,?, 'open', ?,?,?,?)""",
            (oid, ACCOUNT_ID, strategy_id, FROZEN_HASHES[strategy_id], ticker, m["event_ticker"], m["series"], side,
             price, qty, 0, qty, queue, queue, notional, fair_prob, note, now, now, now_ts, m.get("close_time")))
        self.conn.commit()
        return oid

    def execute_taker(self, strategy_id: str, m: Dict[str, Any], side: str, max_price: float, book: Book,
                      fair_prob: Optional[float], note: str) -> Optional[Dict[str, Any]]:
        ticker = m["ticker"]
        if self.ticker_busy(ticker):
            return None
        cap, _ = self.risk_capacity(strategy_id, m["event_ticker"])
        filled = 0
        cost = 0.0
        for p, q in book.asks_for(side):
            if p > max_price + 1e-9:
                break
            avail = int(math.floor(q))
            if avail <= 0:
                continue
            room = int(math.floor((cap - cost) / p + 1e-9))
            take = min(avail, room)
            if take <= 0:
                break
            filled += take
            cost += take * p
        if filled < 1:
            return None
        avg = cost / filled
        fee = kalshi_taker_fee(filled, avg)
        cash = float(self.account()["cash_available"])
        while filled > 0 and cost + fee > cash + 1e-9:
            filled -= 1
            cost = avg * filled
            fee = kalshi_taker_fee(filled, avg)
        if filled < 1:
            return None
        cost = round(cost, 6)
        oid = "NW-" + uuid.uuid4().hex[:12]
        now = iso()
        self.conn.execute(
            """INSERT INTO orders (order_id, account_id, strategy_id, strategy_hash, ticker, event_ticker, series, side, order_type,
               limit_price, qty_ordered, qty_filled, qty_remaining, queue_ahead_init, queue_ahead_rem, capital_reserved, fair_prob,
               note, status, created_utc, updated_utc, last_trade_ts_seen, close_time)
               VALUES (?,?,?,?,?,?,?,?, 'taker', ?,?,?,0, 0,0, 0, ?,?, 'filled', ?,?,?,?)""",
            (oid, ACCOUNT_ID, strategy_id, FROZEN_HASHES[strategy_id], ticker, m["event_ticker"], m["series"], side,
             max_price, filled, filled, fair_prob, note, now, now, 0.0, m.get("close_time")))
        self.conn.execute("UPDATE accounts SET cash_available=cash_available-?, locked_positions=locked_positions+?, fees_paid=fees_paid+?, updated_utc=? WHERE account_id=?",
                          (cost + fee, cost, fee, now, ACCOUNT_ID))
        self._record_fill(oid, strategy_id, m["ticker"], m["event_ticker"], m["series"], side, "taker", round(avg, 4), filled, cost, fee)
        self.conn.commit()
        return {"order_id": oid, "qty": filled, "avg_price": round(avg, 4), "fee": fee, "cost": cost}

    def _record_fill(self, oid, sid, ticker, ev, series, side, otype, price, qty, notional, fee):
        now = iso()
        self.conn.execute("INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                          ("FIL-" + uuid.uuid4().hex[:12], oid, ACCOUNT_ID, sid, ticker, ev, side, otype, price, qty, notional, fee, now))
        pos = self.conn.execute("SELECT * FROM positions WHERE ticker=? AND strategy_id=? AND status='open'", (ticker, sid)).fetchone()
        if pos:
            nq = pos["qty"] + qty
            nc = pos["cost"] + notional
            self.conn.execute("UPDATE positions SET qty=?, cost=?, avg_price=?, fees=fees+? WHERE position_id=?",
                              (nq, nc, round(nc / nq, 6), fee, pos["position_id"]))
        else:
            ct = self.conn.execute("SELECT close_time FROM orders WHERE order_id=?", (oid,)).fetchone()
            self.conn.execute(
                """INSERT INTO positions (position_id, account_id, strategy_id, ticker, event_ticker, series, side, qty, avg_price,
                   cost, fees, status, opened_utc, close_time) VALUES (?,?,?,?,?,?,?,?,?,?,?, 'open', ?, ?)""",
                ("POS-" + uuid.uuid4().hex[:12], ACCOUNT_ID, sid, ticker, ev, series, side, qty, price, notional, fee, now,
                 ct["close_time"] if ct else None))

    def process_trades(self, ticker: str, trades: List[Dict[str, Any]]) -> int:
        orders = self.conn.execute("SELECT * FROM orders WHERE ticker=? AND order_type='maker' AND status IN ('open','partial')", (ticker,)).fetchall()
        if not orders:
            return 0
        trades = sorted(trades, key=lambda t: t["ts"])
        nfills = 0
        for o in orders:
            last = float(o["last_trade_ts_seen"])
            rem, filled = int(o["qty_remaining"]), int(o["qty_filled"])
            qa = float(o["queue_ahead_rem"])
            lp, side = float(o["limit_price"]), o["side"]
            new_last = last
            new_fill = 0
            for t in trades:
                if t["ts"] <= last + 1e-6:
                    continue
                new_last = max(new_last, t["ts"])
                if rem <= 0:
                    continue
                sp = t["yes_price"] if side == "yes" else round(1.0 - t["yes_price"], 4)
                hits = (t["taker_side"] == "no") if side == "yes" else (t["taker_side"] == "yes")
                f = 0
                if sp < lp - 1e-4:
                    qa = 0.0
                    f = min(rem, int(math.floor(t["count"])))
                elif abs(sp - lp) <= 1e-4 and hits:
                    if t["count"] <= qa:
                        qa = round(qa - t["count"], 4)
                    else:
                        excess = t["count"] - qa
                        qa = 0.0
                        f = min(rem, int(math.floor(excess)))
                if f > 0:
                    rem -= f
                    filled += f
                    new_fill += f
            now = iso()
            if new_fill > 0:
                fill_notional = round(new_fill * lp, 6)
                cap_res = max(0.0, round(float(o["capital_reserved"]) - fill_notional, 6))
                status = "filled" if rem == 0 else "partial"
                self.conn.execute("""UPDATE orders SET qty_filled=?, qty_remaining=?, queue_ahead_rem=?, capital_reserved=?, status=?,
                                     updated_utc=?, last_trade_ts_seen=? WHERE order_id=?""",
                                  (filled, rem, qa, cap_res, status, now, new_last, o["order_id"]))
                self.conn.execute("UPDATE accounts SET reserved_orders=MAX(0,reserved_orders-?), locked_positions=locked_positions+?, updated_utc=? WHERE account_id=?",
                                  (fill_notional, fill_notional, now, ACCOUNT_ID))
                self._record_fill(o["order_id"], o["strategy_id"], ticker, o["event_ticker"], o["series"], side, "maker", lp,
                                  new_fill, fill_notional, kalshi_maker_fee(new_fill, lp))
                nfills += 1
            elif new_last > last or qa != float(o["queue_ahead_rem"]):
                self.conn.execute("UPDATE orders SET queue_ahead_rem=?, last_trade_ts_seen=?, updated_utc=? WHERE order_id=?",
                                  (qa, new_last, now, o["order_id"]))
        self.conn.commit()
        return nfills

    def sync_queue_with_book(self, ticker: str, book: Book) -> None:
        for o in self.conn.execute("SELECT * FROM orders WHERE ticker=? AND order_type='maker' AND status IN ('open','partial')", (ticker,)).fetchall():
            shown = book.depth_at_or_above(o["side"], float(o["limit_price"]))
            if shown < float(o["queue_ahead_rem"]) - 1e-9:
                self.conn.execute("UPDATE orders SET queue_ahead_rem=?, updated_utc=? WHERE order_id=?", (shown, iso(), o["order_id"]))
        self.conn.commit()

    def cancel_order(self, order_id: str, reason: str) -> bool:
        o = self.conn.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
        if not o or o["status"] not in ("open", "partial"):
            return False
        rel = float(o["capital_reserved"])
        status = "canceled" if int(o["qty_filled"]) == 0 else "partial_canceled"
        self.conn.execute("UPDATE orders SET status=?, cancel_reason=?, capital_reserved=0, qty_remaining=0, updated_utc=? WHERE order_id=?",
                          (status, reason, iso(), order_id))
        self.conn.execute("UPDATE accounts SET cash_available=cash_available+?, reserved_orders=MAX(0,reserved_orders-?), updated_utc=? WHERE account_id=?",
                          (rel, rel, iso(), ACCOUNT_ID))
        self.conn.commit()
        return True

    def open_orders(self) -> List[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM orders WHERE status IN ('open','partial')").fetchall()

    def settle(self, ticker: str, result: str) -> int:
        if result not in ("yes", "no"):
            return 0
        n = 0
        for o in self.conn.execute("SELECT order_id FROM orders WHERE ticker=? AND status IN ('open','partial')", (ticker,)).fetchall():
            self.cancel_order(o["order_id"], "MARKET_CLOSED_OR_SETTLED")
        for p in self.conn.execute("SELECT * FROM positions WHERE ticker=? AND status='open'", (ticker,)).fetchall():
            win = p["side"] == result
            payout = float(p["qty"]) if win else 0.0
            pnl = round(payout - float(p["cost"]) - float(p["fees"]), 6)
            self.conn.execute("UPDATE positions SET status='settled', result=?, payout=?, pnl=?, settled_utc=? WHERE position_id=?",
                              (result, payout, pnl, iso(), p["position_id"]))
            self.conn.execute("""UPDATE accounts SET locked_positions=MAX(0,locked_positions-?), cash_available=cash_available+?,
                                 realized_pnl=realized_pnl+?, updated_utc=? WHERE account_id=?""",
                              (float(p["cost"]), payout, pnl, iso(), ACCOUNT_ID))
            n += 1
        self.conn.commit()
        return n

    def unsettled_tickers(self) -> List[str]:
        s = set(r[0] for r in self.conn.execute("SELECT ticker FROM positions WHERE status='open'"))
        s |= set(r[0] for r in self.conn.execute("SELECT ticker FROM orders WHERE status IN ('open','partial')"))
        return sorted(s)

    def log_decision(self, cycle: int, sid: str, ticker: str, decision: str, reason: str, detail: Any = None) -> None:
        self.conn.execute("INSERT INTO decisions (cycle, ts_utc, strategy_id, ticker, decision, reason, detail) VALUES (?,?,?,?,?,?,?)",
                          (cycle, iso(), sid, ticker, decision, reason, json.dumps(detail) if detail is not None else None))
