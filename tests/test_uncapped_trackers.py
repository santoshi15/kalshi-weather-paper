#!/usr/bin/env python3
"""KW-29b offline tests: unlimited-cash capacity trackers for EVERY valid v2.1 signal.

All DBs live in temp dirs; nothing under /workspace/kalshi-weather is written (the engine's live-log
FileHandler is detached for the duration of this module, and snapshot export is patched out).
"""
from __future__ import annotations

import datetime as dt
import importlib
import json
import logging
import os
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from paper_trader.paper_broker import OrderBookSnapshot, TradePrint  # noqa: E402
from paper_trader_v2 import broker_v2 as broker_mod  # noqa: E402
from paper_trader_v2.broker_v2 import PaperBrokerV2, hypothetical_settlement  # noqa: E402
from paper_trader_v2.stations_v2 import STATIONS_V2  # noqa: E402
from paper_trader_v2.strategies_v2_frozen import (  # noqa: E402
    FROZEN_STRATEGIES_V2,
    kalshi_taker_fee,
)

with patch("logging.FileHandler", lambda *a, **k: logging.NullHandler()):
    engine = importlib.import_module("paper_trader_v2.engine_v2")
from paper_trader_v2 import snapshot_v2  # noqa: E402

UNC = "acct_v2_2500_uncapped"
CAPPED = ("acct_v2_2500", "acct_v2_1000")
S1 = FROZEN_STRATEGIES_V2["S1_KXRAIN_MKR_NO_70_94_v2.1"]
S2 = FROZEN_STRATEGIES_V2["S2_KXRAIN_MKR_95_98_v2.1"]
S8 = FROZEN_STRATEGIES_V2["S8_KXRAIN_ASOS_LOCKIN_v2.1"]
TKR = "KXRAIN-26DEC30-CMH"
EV = "KXRAIN-26DEC30"

_saved_handlers = []


def setUpModule():
    # If another test module imported engine_v2 without patching, a FileHandler on the LIVE log is attached
    # to the root logger. Detach it so nothing here writes under /workspace/kalshi-weather.
    for h in list(logging.root.handlers):
        if isinstance(h, logging.FileHandler):
            logging.root.removeHandler(h)
            _saved_handlers.append(h)


def tearDownModule():
    for h in _saved_handlers:
        logging.root.addHandler(h)


def iso(minutes_from_now: float) -> str:
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=minutes_from_now)).isoformat()


def no_book(no_price=0.84, depth=100.0, yes_bid=None, yes_depth=0.0, ticker=TKR):
    return OrderBookSnapshot(
        ticker=ticker,
        yes_bids=[(yes_bid, yes_depth)] if yes_bid is not None else [],
        no_bids=[(no_price, depth)] if depth > 0 else [],
    )


def tp(tid, ts, no_price, count, taker_side="yes"):
    """Print in NO coordinates: taker_side 'yes' sells NO into NO bids (hits our NO bid)."""
    return TradePrint(tid, ts, round(1 - no_price, 4), count, taker_side)


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = os.path.join(self.tmp.name, "paper_trading_v2.sqlite")
        self.b = PaperBrokerV2(self.db)
        self.addCleanup(self.b.close)

    def track(self, strat=S1, ticker=TKR, price=0.84, book=None, ts=1.0, side="no", close=None, max_price=None):
        return self.b.track_uncapped_signal(UNC, strat, ticker, EV, "CMH", side, price,
                                            book or no_book(ticker=ticker), ts, 0.95, close_time=close,
                                            max_price=max_price)

    def trk(self, tid):
        return self.b.conn.execute("SELECT * FROM uncapped_trackers WHERE tracker_id = ?", (tid,)).fetchone()

    def ntrk(self):
        return self.b.conn.execute("SELECT COUNT(*) FROM uncapped_trackers").fetchone()[0]

    def acct(self, aid=UNC):
        return dict(self.b.get_account(aid))

    def real_rows(self):
        out = {}
        for t in ("orders", "fills", "positions", "equity_curve", "decisions"):
            try:
                out[t] = self.b.conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            except sqlite3.OperationalError:
                pass
        return out


class TestTrackerBasics(Base):
    def test_unfunded_tracker_touches_nothing_real(self):
        self.b.conn.execute("UPDATE accounts SET cash_available = 0 WHERE account_id = ?", (UNC,))
        self.b.conn.commit()
        accts = {a: self.acct(a) for a in (UNC,) + CAPPED}
        before = self.real_rows()
        tid, created = self.track()
        self.assertTrue(created)
        self.b.mark_tracker_unfunded(tid, "INSUFFICIENT_CASH")
        self.b.process_fifo_trades(TKR, [tp("a", 2.0, 0.84, 130)])
        self.b.settle_trackers(TKR, "no")
        self.assertEqual(self.real_rows(), before)
        for a, row in accts.items():
            self.assertEqual(self.acct(a), row, a)
        r = self.trk(tid)
        self.assertEqual((r["funded"], r["real_order_id"], r["unfunded_reason"]), (0, None, "INSUFFICIENT_CASH"))
        self.assertEqual(r["capacity_qty"], 30)
        # unfunded tracker never blocks a real order on the same ticker
        qty, rej = self.b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC31-CMH", 0.84, "Midwest", EV, 10, 10)
        self.assertEqual((qty, rej), (0, "INSUFFICIENT_CASH"))  # cash 0, not TICKER_ALREADY_ACTIVE
        self.assertFalse(self.b.has_active_order_or_position_any_strategy(UNC, TKR))

    def test_dedup_per_ticker_side_strategy_price(self):
        t1, c1 = self.track()
        t2, c2 = self.track(ts=99.0)  # later cycle, same key -> same tracker, cursor unchanged
        self.assertEqual((t1, c1, c2), (t2, True, False))
        self.assertEqual(self.trk(t1)["signal_count"], 2)
        self.assertEqual(self.trk(t1)["shadow_last_trade_ts"], 1.0)
        t3, _ = self.track(price=0.83)                       # different price
        t4, _ = self.track(strat=S2, price=0.84)             # different strategy
        t5, _ = self.track(side="yes", price=0.84, book=OrderBookSnapshot(TKR, [(0.84, 10)], []))
        self.assertEqual(len({t1, t3, t4, t5}), 4)
        self.assertEqual(self.ntrk(), 4)
        # after the maker tracker ends (cancel), a fresh live signal starts a new tracker
        self.b.cancel_stale_or_invalid_orders(TKR, no_book(), 0.05, True, False, False)
        t6, c6 = self.track()
        self.assertTrue(c6)
        self.assertNotEqual(t6, t1)

    def test_queue_tape_partial_and_duplicate_prints(self):
        tid, _ = self.track(book=no_book(depth=100.0), ts=10.0)
        self.assertEqual(self.trk(tid)["queue_ahead_init"], 100.0)
        tape = [
            tp("pre", 9.0, 0.84, 500),            # before the signal's tape cursor -> ignored
            tp("at", 10.0, 0.84, 500),            # == cursor -> ignored (same rule as real orders)
            tp("a", 11.0, 0.84, 60),              # at price, hits bid: drains queue 100 -> 40
            tp("b", 12.0, 0.84, 50, "no"),        # at price but taker BUYS NO -> not our bid
            tp("c", 13.0, 0.85, 999),             # above our price -> nothing
            tp("d", 14.0, 0.84, 45.7),            # 40 ahead, excess 5.7 -> floor 5 (partial print)
            tp("d", 14.0, 0.84, 45.7),            # duplicate print in same batch -> ignored
        ]
        self.b.process_fifo_trades(TKR, tape)
        r = self.trk(tid)
        self.assertEqual((r["capacity_qty"], r["shadow_queue_ahead_rem"], r["shadow_last_trade_ts"]), (5, 0.0, 14.0))
        # same prints re-polled (overlapping tape window) -> no double count; trade-through counts fully
        self.b.process_fifo_trades(TKR, tape + [tp("e", 15.0, 0.80, 33.9), TradePrint("", 16.0, 0.16, 7, "yes"),
                                                TradePrint("", 16.0, 0.16, 7, "yes")])
        r = self.trk(tid)
        self.assertEqual(r["capacity_qty"], 5 + 33 + 7)
        self.assertAlmostEqual(r["capacity_notional"], 45 * 0.84, places=6)
        self.assertEqual(r["capacity_fee"], 0.0)

    def test_funded_link_no_double_count(self):
        tid, _ = self.track(book=no_book(depth=100.0), ts=1.0)
        self.b.mark_tracker_unfunded(tid, "INSUFFICIENT_CASH")  # e.g. an earlier cycle had no cash
        oid = self.b.place_maker_order(UNC, S1, TKR, EV, "CMH", "no", 0.84, 20, no_book(depth=100.0), 1.0, 0.95)
        self.assertEqual(self.ntrk(), 1)
        r = self.trk(tid)
        self.assertEqual((r["funded"], r["real_order_id"], r["real_qty_ordered"]), (1, oid, 20))
        self.b.process_fifo_trades(TKR, [tp("a", 2.0, 0.84, 150)])
        r = self.trk(tid)
        self.assertEqual(r["capacity_qty"], 50)
        o = self.b.conn.execute("SELECT * FROM orders WHERE order_id = ?", (oid,)).fetchone()
        self.assertEqual((o["qty_filled"], o["status"]), (20, "filled"))
        # mark_unfunded after funding is a no-op (TICKER_ALREADY_ACTIVE on later cycles)
        self.assertFalse(self.b.mark_tracker_unfunded(tid, "TICKER_ALREADY_ACTIVE"))
        u = snapshot_v2.build_uncapped_section(snapshot_v2._ro_connect(self.db))
        t = u["totals"]
        self.assertEqual((t["signals_tracked"], t["orders"], t["capacity_qty"], t["actual_filled_qty"]), (1, 1, 50, 20))
        self.assertEqual((t["funded"]["signals"], t["unfunded"]["signals"]), (1, 0))
        self.assertEqual(u["rows"][0]["funding_status"], "funded_partial")
        self.assertEqual(t["funded"]["unfunded_remainder_qty"], 30)

    def test_place_without_tracker_creates_funded_tracker(self):
        oid = self.b.place_maker_order(UNC, S1, TKR, EV, "CMH", "no", 0.84, 20, no_book(depth=7.0), 3.0, 0.95)
        r = self.b.conn.execute("SELECT * FROM uncapped_trackers WHERE real_order_id = ?", (oid,)).fetchone()
        self.assertEqual((r["funded"], r["queue_ahead_init"], r["shadow_last_trade_ts"], r["source"]), (1, 7.0, 3.0, "order"))
        # capped orders never create trackers
        self.b.place_maker_order("acct_v2_2500", S1, TKR, EV, "CMH", "no", 0.84, 20, no_book(), 3.0, 0.95)
        self.assertEqual(self.ntrk(), 1)

    def test_cancel_rules(self):
        # unfunded: same predicate as real orders
        t_stale, _ = self.track(price=0.84)
        t_ok, _ = self.track(ticker="KXRAIN-26DEC30-CLE", book=no_book(ticker="KXRAIN-26DEC30-CLE"))
        self.b.cancel_stale_or_invalid_orders(TKR, no_book(), 0.05, False, False, False)
        self.assertEqual(self.trk(t_stale)["shadow_active"], 1)
        self.b.cancel_stale_or_invalid_orders(TKR, no_book(), 0.50, False, False, False)
        r = self.trk(t_stale)
        self.assertEqual(r["shadow_active"], 0)
        self.assertTrue(r["shadow_end_reason"].startswith("WETTER_FORECAST_CANCEL_NO"))
        self.assertEqual(self.trk(t_ok)["shadow_active"], 1)  # other ticker untouched
        # STALE_JUMP: book moved >= 3c away from the tracker's limit
        self.b.cancel_stale_or_invalid_orders("KXRAIN-26DEC30-CLE", no_book(no_price=0.88, ticker="KXRAIN-26DEC30-CLE"),
                                              0.05, False, False, False)
        self.assertTrue(self.trk(t_ok)["shadow_end_reason"].startswith("STALE_JUMP_CANCEL"))
        # accumulation stops after cancel; the tracker still settles with what it accumulated
        self.b.process_fifo_trades(TKR, [tp("z", 50.0, 0.70, 100)])
        self.assertEqual(self.trk(t_stale)["capacity_qty"], 0)

    def test_cancel_linked_real_order_and_capped_cancel_isolated(self):
        tid, _ = self.track()
        oid = self.b.place_maker_order(UNC, S1, TKR, EV, "CMH", "no", 0.84, 100, no_book(), 1.0, 0.95)
        t_other, _ = self.track(price=0.80)  # unfunded tracker on same ticker
        cap_oid = self.b.place_maker_order("acct_v2_2500", S1, TKR, EV, "CMH", "no", 0.84, 10, no_book(), 1.0, 0.95)
        self.b.cancel_order(cap_oid, "MANUAL_TEST")
        self.assertEqual((self.trk(tid)["shadow_active"], self.trk(t_other)["shadow_active"]), (1, 1))
        self.b.cancel_order(oid, "REAL_CANCEL")
        self.assertEqual((self.trk(tid)["shadow_active"], self.trk(tid)["shadow_end_reason"]), (0, "REAL_CANCEL"))
        self.assertEqual(self.trk(t_other)["shadow_active"], 1)

    def test_disabled_strategy_and_market_closed(self):
        import dataclasses

        retired = dataclasses.replace(S1, strategy_id="S9_RETIRED_TEST")
        t_ret, _ = self.track(strat=retired)
        t_live, _ = self.track(price=0.80, close=iso(-1))
        t_future, _ = self.track(price=0.81, close=iso(+60))
        self.b.cancel_disabled_strategy_orders()
        self.assertEqual(self.trk(t_ret)["shadow_end_reason"], "STRATEGY_DISABLED_V2_1")
        self.assertEqual(self.b.end_closed_trackers(), 1)
        self.assertEqual(self.trk(t_live)["shadow_end_reason"], "MARKET_CLOSED")
        self.assertEqual(self.trk(t_future)["shadow_active"], 1)
        self.assertNotIn("S9_KXLOW_MID_NO_30_74", FROZEN_STRATEGIES_V2)

    def test_taker_capacity_fee_dedup_and_overlap(self):
        tk = "KXRAIN-26DEC30-ATL"
        book = OrderBookSnapshot(tk, yes_bids=[(0.10, 50.0), (0.08, 30.0), (0.01, 999.0)], no_bids=[])
        # asks for NO: 0.90 x50, 0.92 x30, 0.99 x999 (above max price)
        tid, created = self.track(strat=S8, ticker=tk, price=0.90, book=book, max_price=0.94)
        r = self.trk(tid)
        notional = 50 * 0.90 + 30 * 0.92
        self.assertEqual((r["capacity_qty"], r["limit_price"], r["signal_price"]), (80, 0.94, 0.90))
        self.assertAlmostEqual(r["capacity_notional"], notional, places=6)
        self.assertEqual(r["capacity_fee"], kalshi_taker_fee(80, notional / 80))
        self.assertEqual((r["shadow_active"], r["shadow_end_reason"]), (0, "TAKER_IMMEDIATE"))
        # same ticker/side/strategy/max price on later cycles -> same tracker until settlement
        tid2, created2 = self.track(strat=S8, ticker=tk, price=0.92, book=book, max_price=0.94)
        self.assertEqual((tid2, created2), (tid, False))
        # higher max price: only levels above the 0.94 ceiling count (no overlapping displayed depth)
        book2 = OrderBookSnapshot(tk, yes_bids=[(0.10, 50.0), (0.04, 10.0)], no_bids=[])
        tid3, _ = self.track(strat=S8, ticker=tk, price=0.90, book=book2, max_price=0.97)
        self.assertEqual(self.trk(tid3)["capacity_qty"], 10)
        # lower max price: fully overlapped -> 0 new capacity
        tid4, _ = self.track(strat=S8, ticker=tk, price=0.90, book=book, max_price=0.91)
        self.assertEqual(self.trk(tid4)["capacity_qty"], 0)
        # real taker order for the first signal links (no duplicate)
        oid, filled, avg = self.b.place_taker_order(UNC, S8, tk, EV, "ATL", "no", 0.94, 60, book, 0.99)
        self.assertEqual(filled, 60)
        self.assertEqual(self.trk(tid)["real_order_id"], oid)
        self.assertEqual(self.trk(tid)["capacity_qty"], 80)
        self.assertEqual(self.ntrk(), 3)
        # after settlement the same key starts a new tracker
        self.b.settle_market(tk, "yes")
        tid5, created5 = self.track(strat=S8, ticker=tk, price=0.90, book=book, max_price=0.94)
        self.assertTrue(created5)
        self.assertNotEqual(tid5, tid)


class TestSettlement(Base):
    def test_hypothetical_pnl_maker_and_taker(self):
        self.assertEqual(hypothetical_settlement("no", "no", 50, 42.0, 0.0), (50.0, 0.0, 8.0))
        self.assertEqual(hypothetical_settlement("no", "yes", 50, 42.0, 0.0), (0.0, 0.0, -42.0))
        fee = kalshi_taker_fee(80, 0.9075)
        self.assertEqual(hypothetical_settlement("no", "no", 80, 72.6, fee), (80.0, fee, round(80 - 72.6 - fee, 6)))

    def fake_api(self, results, omit=(), fail_batch=False):
        """calls: "/markets/{t}" for single GETs, "batch:T1,T2" for GET /markets?tickers=..."""
        calls = []

        def mk(t):
            return {"ticker": t, "result": results[t], "status": "finalized" if results[t] else "closed"}

        def get(path, params=None, timeout=20):
            if path == "/markets" and params and "tickers" in params:
                tks = params["tickers"].split(",")
                calls.append("batch:" + ",".join(tks))
                if fail_batch:
                    return None
                return {"markets": [mk(t) for t in tks if t in results and t not in omit], "cursor": ""}
            calls.append(path)
            t = path.rsplit("/", 1)[-1]
            if t not in results:
                return None
            return {"market": mk(t)}

        return calls, get

    @staticmethod
    def batched(calls):
        return [c[len("batch:"):].split(",") for c in calls if c.startswith("batch:")]

    def make_engine(self):
        eng = engine.PaperTradingEngineV2.__new__(engine.PaperTradingEngineV2)
        eng.broker = self.b
        eng.api = engine.ReadOnlyKalshiClient()
        eng.cycle_num = 1
        return eng

    def test_tracker_only_settlement_throttled_rotated_and_reused(self):
        b = self.b
        tickers = [f"KXRAIN-26DEC29-C{i}" for i in range(6)]
        tids = {}
        for i, t in enumerate(tickers):
            tids[t], _ = self.track(ticker=t, book=no_book(ticker=t), close=iso(-60 + i))
            b.process_fifo_trades(t, [tp("a", 2.0, 0.84, 150)])  # 50 through each
        tk = "KXRAIN-26DEC29-ATL"
        tids[tk], _ = self.track(strat=S8, ticker=tk, price=0.90, max_price=0.94, close=iso(-1),
                                 book=OrderBookSnapshot(tk, [(0.10, 50.0), (0.08, 30.0)], []))
        future, _ = self.track(ticker="KXRAIN-26DEC31-NYC", book=no_book(ticker="KXRAIN-26DEC31-NYC"), close=iso(600))
        # ticker C5 also has a REAL open uncapped position -> handled by the normal active-ticker path only
        b.place_maker_order(UNC, S1, tickers[5], EV, "CMH", "no", 0.70, 5, no_book(no_price=0.70, depth=0), 1.0, 0.95)
        b.process_fifo_trades(tickers[5], [tp("x", 3.0, 0.60, 10)])
        # C4 settlement is already known in the DB (another position settled there)
        b.conn.execute(
            """INSERT INTO positions (position_id, account_id, strategy_id, strategy_hash, ticker, event_ticker, family,
               station_code, region, side, qty, avg_entry_price, cost_basis, fees_paid, status, settlement_result,
               opened_utc, settled_utc) VALUES ('P-x','acct_v2_1000','s','h',?,?, 'KXRAIN','CMH','Midwest','no',1,0.5,
               0.5,0,'settled','no','2026-12-29','2026-12-29')""", (tickers[4], EV))
        b.conn.commit()
        results = {t: "no" for t in tickers}
        results[tickers[0]] = ""  # closed but not yet settled
        results[tk] = "yes"
        calls, get = self.fake_api(results)
        eng = self.make_engine()
        with patch.object(engine, "TRACKER_SETTLE_BATCH_SIZE", 3), patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_settlements()
        acct_calls = [c for c in calls if c == f"/markets/{tickers[5]}"]
        self.assertEqual(len(acct_calls), 1)  # active ticker requested exactly once (real path, unchanged)
        batches = self.batched(calls)
        self.assertEqual(len(calls), 2)  # 1 real single GET + ONE batched tracker request
        # oldest close first among never-checked: C0, C1, C2 (C4 reused from DB, C5 real, NYC not closed)
        self.assertEqual(batches, [tickers[:3]])
        self.assertEqual(self.trk(tids[tickers[4]])["settlement_result"], "no")
        self.assertIsNone(self.trk(tids[tickers[0]])["settlement_result"])
        r1 = self.trk(tids[tickers[1]])
        self.assertEqual((r1["settlement_result"], r1["hypo_payout"], r1["hypo_fees"]), ("no", 50.0, 0.0))
        self.assertAlmostEqual(r1["hypo_net_pnl"], 50 - 50 * 0.84, places=6)
        self.assertEqual((r1["shadow_active"], r1["shadow_end_reason"]), (0, "MARKET_SETTLED (no)"))
        # real C5 position settled through the normal path; its tracker got the hypothetical result too
        self.assertEqual(self.trk(tids[tickers[5]])["settlement_result"], "no")
        pos = b.conn.execute("SELECT status FROM positions WHERE ticker = ? AND account_id = ?", (tickers[5], UNC)).fetchone()
        self.assertEqual(pos["status"], "settled")
        meta = b.get_tracker_meta(broker_mod.SETTLE_META_KEY)
        self.assertEqual((meta["requests"], meta["polled"], meta["deferred"], meta["reused_db"]), (1, 3, 2, 1))
        # next cycle: rotation -> remaining never-checked first (C3, ATL); C0 within recheck window
        calls.clear()
        with patch.object(engine, "TRACKER_SETTLE_BATCH_SIZE", 3), patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_settlements()
        self.assertEqual(self.batched(calls), [[tickers[3], tk]])
        rt = self.trk(tids[tk])
        fee = kalshi_taker_fee(80, (50 * 0.90 + 30 * 0.92) / 80)
        self.assertEqual((rt["settlement_result"], rt["hypo_payout"], rt["hypo_fees"]), ("yes", 0.0, fee))
        self.assertAlmostEqual(rt["hypo_net_pnl"], -(50 * 0.90 + 30 * 0.92) - fee, places=6)
        # recheck interval: C0 not re-requested until TRACKER_SETTLE_RECHECK_SEC passed
        calls.clear()
        with patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_settlements()
        self.assertEqual(calls, [])
        with patch.object(engine, "TRACKER_SETTLE_RECHECK_SEC", 0.0), patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_settlements()
        self.assertEqual(self.batched(calls), [[tickers[0]]])
        self.assertIsNone(self.trk(future)["settlement_result"])
        meta = b.get_tracker_meta(broker_mod.SETTLE_META_KEY)
        self.assertEqual(meta["polled"], 1)
        # realistic live 429 load (every cycle 100-199): still one batched request covering ALL pending
        for t in ("KXRAIN-26DEC28-A", "KXRAIN-26DEC28-B"):
            self.track(ticker=t, book=no_book(ticker=t), close=iso(-5))
        for k, h in enumerate((169, 159, 150)):
            b.conn.execute("""INSERT INTO engine_health (ts_utc, cycle_num, pid, cycle_sec, markets_scanned,
                opportunities_found, orders_placed, fills_count, cancels_count, settlements_count, api_errors, hits_429,
                stale_stations, status) VALUES (?, ?, 1, 1, 1, 0, 0, 0, 0, 0, 0, ?, 0, 'degraded')""", (iso(-k), k, h))
        b.conn.commit()
        results.update({"KXRAIN-26DEC28-A": "yes", "KXRAIN-26DEC28-B": "no"})
        calls.clear()
        with patch.object(engine, "TRACKER_SETTLE_RECHECK_SEC", 0.0), patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_settlements()
        self.assertEqual(len(calls), 1)
        self.assertEqual(sorted(self.batched(calls)[0]), sorted([tickers[0], "KXRAIN-26DEC28-A", "KXRAIN-26DEC28-B"]))
        meta = b.get_tracker_meta(broker_mod.SETTLE_META_KEY)
        self.assertEqual((meta["backoff_level"], meta["requests"], meta["settled_tickers"]), ("reduced", 1, 2))

    def test_batch_settlement_chunked_failed_and_omitted_stay_pending(self):
        b = self.b
        tickers = [f"KXRAIN-26DEC29-B{i:02d}" for i in range(7)]
        tids = {t: self.track(ticker=t, book=no_book(ticker=t), close=iso(-30 + i))[0] for i, t in enumerate(tickers)}
        results = {t: "no" for t in tickers}
        eng = self.make_engine()
        # batch request fails -> all stay pending, but rotate (checked timestamp set)
        calls, get = self.fake_api(results, fail_batch=True)
        with patch.object(engine, "TRACKER_SETTLE_BATCH_SIZE", 3), \
                patch.object(engine, "TRACKER_SETTLE_BATCHES_PER_CYCLE", 2), patch.object(eng.api, "get", side_effect=get):
            stats = eng.reconcile_tracker_settlements(set())
        self.assertEqual(self.batched(calls), [tickers[0:3], tickers[3:6]])  # chunked, <= 2 requests
        self.assertEqual((stats["requests"], stats["failed_requests"], stats["deferred"]), (2, 2, 1))
        self.assertTrue(all(self.trk(tids[t])["settlement_result"] is None for t in tickers))
        # next cycle: B06 (never checked) first; B01 omitted from the response stays pending
        calls, get = self.fake_api(results, omit={tickers[1]})
        requested = {tickers[2]}  # already requested this cycle by the real path -> not duplicated
        with patch.object(engine, "TRACKER_SETTLE_RECHECK_SEC", 0.0), patch.object(eng.api, "get", side_effect=get):
            stats = eng.reconcile_tracker_settlements(requested)
        batches = self.batched(calls)
        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0][0], tickers[6])
        self.assertNotIn(tickers[2], batches[0])
        self.assertEqual(len(batches[0]), len(set(batches[0])))
        self.assertEqual(stats["missing"], 1)
        self.assertIsNone(self.trk(tids[tickers[1]])["settlement_result"])
        self.assertIsNone(self.trk(tids[tickers[2]])["settlement_result"])
        for t in set(tickers) - {tickers[1], tickers[2]}:
            self.assertEqual(self.trk(tids[t])["settlement_result"], "no")
        self.assertTrue(set(tickers) - {tickers[1], tickers[2]} <= requested)
        # later cycle picks up the omitted one
        calls, get = self.fake_api(results)
        with patch.object(engine, "TRACKER_SETTLE_RECHECK_SEC", 0.0), patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_tracker_settlements(set())
        self.assertEqual(self.trk(tids[tickers[1]])["settlement_result"], "no")

    def test_tracker_exceptions_never_block_real_settlement_or_fills(self):
        b = self.b
        tid, _ = self.track(close=iso(-5))
        b.place_maker_order(UNC, S1, TKR, EV, "CMH", "no", 0.70, 5, no_book(no_price=0.70, depth=0), 1.0, 0.95)
        with patch.object(b, "_process_shadow_liquidity", side_effect=RuntimeError("boom")):
            n = b.process_fifo_trades(TKR, [tp("x", 3.0, 0.60, 10)])  # real fill still happens
        self.assertEqual(n, 1)
        eng = self.make_engine()
        calls, get = self.fake_api({TKR: "no"})
        with patch.object(b, "settle_trackers", side_effect=RuntimeError("boom")), \
                patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_settlements()
        pos = b.conn.execute("SELECT status FROM positions WHERE ticker = ? AND account_id = ?", (TKR, UNC)).fetchone()
        self.assertEqual(pos["status"], "settled")
        self.assertIsNone(self.trk(tid)["settlement_result"])
        # tracker settles later via the tracker-only path once it works again
        with patch.object(engine, "TRACKER_SETTLE_RECHECK_SEC", 0.0), patch.object(eng.api, "get", side_effect=get):
            eng.reconcile_settlements()
        self.assertEqual(self.trk(tid)["settlement_result"], "no")

    def test_no_real_writes_from_tracker_settlement(self):
        tid, _ = self.track(close=iso(-5))
        self.b.process_fifo_trades(TKR, [tp("a", 2.0, 0.84, 150)])
        before = {a: self.acct(a) for a in (UNC,) + CAPPED}
        rows = self.real_rows()
        self.assertEqual(self.b.settle_trackers(TKR, "yes"), 1)
        self.assertEqual(rows, self.real_rows())
        self.assertEqual(before, {a: self.acct(a) for a in (UNC,) + CAPPED})
        r = self.trk(tid)
        self.assertEqual((r["hypo_payout"], r["hypo_net_pnl"]), (0.0, -42.0))
        self.assertEqual(self.b.settle_trackers(TKR, "no"), 0)  # idempotent: settled once


class TestMaintenance(Base):
    def markets(self, n=160):
        return [{"ticker": f"KXRAIN-26DEC30-M{i:03d}", "_family": "KXRAIN", "_hrs_to_close": float(i)}
                for i in range(n)]

    def test_budget_levels(self):
        f = engine.maint_budget
        self.assertEqual(f([]), (20, "normal"))
        self.assertEqual(f([0, 0, 0]), (20, "normal"))
        self.assertEqual(f([1, 1, 1]), (20, "normal"))  # any-429 is no longer a backoff signal
        self.assertEqual(f([99, 99, 99]), (20, "normal"))
        self.assertEqual(f([169, 159, 150]), (10, "reduced"))  # typical live load
        self.assertEqual(f([121, 199, 150]), (10, "reduced"))
        self.assertEqual(f([238, 210, 200]), (5, "heavy"))
        self.assertEqual(f([0, 0, 0], current_429=250), (5, "heavy"))
        self.assertEqual(f([10**6] * 3), (engine.MIN_UNCAPPED_MAINT_MARKETS, "heavy"))
        for hist in ([], [1, 1, 1], [169, 159, 150], [238, 238, 238], [10**6] * 3):
            self.assertGreaterEqual(f(hist)[0], engine.MIN_UNCAPPED_MAINT_MARKETS)  # never 0

    def test_rotation_priority_backoff_and_skip_counts(self):
        b = self.b
        mk = self.markets()
        base_scan, _ = engine.select_scan_markets(b, list(mk))
        # 30 unfunded trackers outside the scan window + 2 tickers with a RESTING real uncapped order
        trk_tickers = [f"KXRAIN-26DEC30-M{i:03d}" for i in range(110, 140)]
        for t in trk_tickers:
            self.track(ticker=t, book=no_book(ticker=t))
        resting = ["KXRAIN-26DEC30-M150", "KXRAIN-26DEC30-M155"]
        for t in resting:
            b.place_maker_order(UNC, S1, t, EV, "CMH", "no", 0.84, 5, no_book(ticker=t), 0.0, 0.95)
        self.track(ticker="KXRAIN-26DEC30-M005", book=no_book(ticker="KXRAIN-26DEC30-M005"))  # in scan
        self.track(ticker="KXRAIN-26DEC30-GONE", book=no_book(ticker="KXRAIN-26DEC30-GONE"))  # not discovered
        plan = {"backoff_level": "normal", "recent_429": []}
        scan, maint = engine.select_scan_markets(b, list(mk), 20, plan)
        self.assertEqual([m["ticker"] for m in scan], [m["ticker"] for m in base_scan])  # capped scan unchanged
        got = [m["ticker"] for m in maint]
        self.assertEqual(len(got), 20)
        self.assertEqual(got[:2], resting)  # resting real orders first
        self.assertEqual(len(plan["skipped_limit"]), 12)
        self.assertEqual(plan["in_scan"], ["KXRAIN-26DEC30-M005"])
        self.assertEqual(plan["not_discovered"], ["KXRAIN-26DEC30-GONE"])
        ok = {t: True for t in got}
        ok[got[5]] = False  # failed poll still rotates
        latest = b.record_maint_cycle(1, plan, ok)
        self.assertEqual((latest["polled_markets"], latest["failed_markets"], latest["skipped_limit_markets"],
                          latest["skipped_limit_trackers"], latest["skipped_trackers"]), (20, 1, 12, 12, 13))
        first = set(got[2:])
        # cycle 2: the 12 never-polled trackers first, then least-recently polled
        plan2 = {"backoff_level": "normal", "recent_429": []}
        _, maint2 = engine.select_scan_markets(b, list(mk), 20, plan2)
        got2 = [m["ticker"] for m in maint2]
        self.assertEqual(got2[:2], resting)
        self.assertEqual(set(got2[2:14]), set(trk_tickers) - first)
        b.record_maint_cycle(2, plan2, {t: True for t in got2})
        # over a few cycles every tracker ticker gets polled (no starvation)
        seen = set(got) | set(got2)
        for c in range(3, 5):
            p = {"backoff_level": "normal", "recent_429": []}
            _, m3 = engine.select_scan_markets(b, list(mk), 20, p)
            seen |= {m["ticker"] for m in m3}
            b.record_maint_cycle(c, p, {m["ticker"]: True for m in m3})
        self.assertTrue(set(trk_tickers) <= seen)
        # heavy 429 backoff: limit 5 -> 15 more skipped due to backoff, normal scan untouched
        lim, level = engine.maint_budget([238, 220, 210])
        p = {"backoff_level": level, "recent_429": [238, 220, 210]}
        scan_b, m_b = engine.select_scan_markets(b, list(mk), lim, p)
        self.assertEqual([m["ticker"] for m in scan_b], [m["ticker"] for m in base_scan])
        self.assertEqual(len(m_b), 5)
        got_b = [m["ticker"] for m in m_b]
        self.assertEqual(got_b[:2], resting)  # resting first ...
        self.assertEqual(p["reserved_tracker_slots"], 1)  # ... but tracker-only slots reserved
        latest = b.record_maint_cycle(9, p, {m["ticker"]: True for m in m_b})
        self.assertEqual((latest["skipped_backoff_markets"], latest["skipped_limit_markets"], latest["backoff_level"]),
                         (15, 12, "heavy"))
        # even an explicit 0 limit never drops below the floor
        p0 = {"backoff_level": "heavy"}
        _, m0 = engine.select_scan_markets(b, list(mk), 0, p0)
        self.assertEqual(len(m0), engine.MIN_UNCAPPED_MAINT_MARKETS)
        cum = b.get_tracker_meta(broker_mod.MAINT_CUM_KEY)
        self.assertEqual(cum["cycles"], 5)
        self.assertGreater(cum["skipped_trackers"], 0)
        # per-tracker skip counts persisted; snapshot exposes latest + cumulative + per-tracker sums
        n_skip = b.conn.execute("SELECT SUM(maint_skip_count) FROM uncapped_trackers").fetchone()[0]
        self.assertGreater(n_skip, 0)
        u = snapshot_v2.build_uncapped_section(snapshot_v2._ro_connect(self.db))
        self.assertEqual(u["maintenance"]["latest"]["cycle_num"], 9)
        self.assertEqual(u["maintenance"]["cumulative"]["cycles"], 5)
        self.assertEqual(u["totals"]["maint_skip_tracker_cycles"], n_skip)
        self.assertGreater(u["totals"]["trackers_ever_skipped"], 0)


    def test_realistic_429_load_keeps_rotating_budget_and_counts_excluded(self):
        """Regression: live Kalshi has 429s in EVERY cycle (recent 121-199). Maintenance must keep polling
        a nonzero rotating budget, prioritize real resting orders without starving tracker-only tickers,
        and count capped-held (excluded) trackers in the skipped total."""
        b = self.b
        mk = self.markets()
        recent = [169, 159, 150]
        lim, level = engine.maint_budget(recent)
        self.assertEqual((lim, level), (10, "reduced"))
        # 12 resting real uncapped orders (more than the whole budget) + 8 tracker-only tickers
        resting = [f"KXRAIN-26DEC30-M{i:03d}" for i in range(100, 112)]
        for t in resting:
            b.place_maker_order(UNC, S1, t, EV, "CMH", "no", 0.84, 1, no_book(ticker=t), 0.0, 0.95)
        trk_only = [f"KXRAIN-26DEC30-M{i:03d}" for i in range(120, 128)]
        for t in trk_only:
            self.track(ticker=t, book=no_book(ticker=t))
        # M130: later marked excluded_capped (as if a capped account rested there outside the scan)
        held = "KXRAIN-26DEC30-M130"
        self.track(ticker=held, book=no_book(ticker=held))
        self.track(ticker=held, book=no_book(ticker=held), price=0.83)
        seen_trk, seen_rest = set(), set()
        for c in range(1, 9):
            plan = {"backoff_level": level, "recent_429": recent}
            _, maint = engine.select_scan_markets(b, list(mk), lim, plan)
            got = [m["ticker"] for m in maint]
            self.assertEqual(len(got), 10)  # nonzero rotating budget under typical load
            n_trk = sum(1 for t in got if t in trk_only or t == held)  # held is tracker-only until excluded
            self.assertEqual(n_trk, engine.maint_tracker_reserve(10))  # reserved slots, resting fill the rest
            seen_trk |= set(got) & (set(trk_only) | {held})
            seen_rest |= set(got) & set(resting)
            b.record_maint_cycle(c, plan, {t: True for t in got})
        self.assertEqual(seen_trk, set(trk_only) | {held})  # tracker-only tickers do not starve
        self.assertEqual(seen_rest, set(resting))  # resting orders rotate too
        # excluded_capped: counted as skipped (markets + trackers), and per-tracker skip counters bump
        plan = {"backoff_level": level, "recent_429": recent}
        _, maint = engine.select_scan_markets(b, list(mk), lim, plan)
        plan["excluded_capped"] = [held]  # simulate a capped resting order outside the scan window
        for k in ("polled", "skipped_backoff", "skipped_limit"):
            plan[k] = [t for t in plan[k] if t != held]
        maint = [m for m in maint if m["ticker"] != held]
        q = "SELECT SUM(maint_skip_count) FROM uncapped_trackers WHERE ticker = ?"
        before = b.conn.execute(q, (held,)).fetchone()[0]
        latest = b.record_maint_cycle(99, plan, {m["ticker"]: True for m in maint})
        self.assertEqual((latest["excluded_capped_markets"], latest["excluded_capped_trackers"]), (1, 2))
        self.assertEqual(latest["skipped_trackers"],
                         latest["skipped_limit_trackers"] + latest["skipped_backoff_trackers"]
                         + latest["failed_trackers"] + 2)
        self.assertEqual(latest["skipped_markets"],
                         latest["skipped_limit_markets"] + latest["skipped_backoff_markets"]
                         + latest["failed_markets"] + 1)
        self.assertEqual(b.conn.execute(q, (held,)).fetchone()[0] - before, 2)  # both trackers bumped once

    def test_maint_selection_failure_leaves_scan_intact(self):
        mk = self.markets()
        base_scan, _ = engine.select_scan_markets(self.b, list(mk))
        plan = {}
        with patch.object(self.b, "uncapped_maint_candidates", side_effect=RuntimeError("boom")):
            scan, maint = engine.select_scan_markets(self.b, list(mk), 20, plan)
        self.assertEqual([m["ticker"] for m in scan], [m["ticker"] for m in base_scan])
        self.assertEqual(maint, [])
        self.assertIn("selection_error", plan)


class FakeEngineMixin:
    """Drive PaperTradingEngineV2.run_cycle offline with one KXRAIN market and a controlled signal."""

    def build_engine(self, db, signal_price=0.84, depth=100.0):
        eng = engine.PaperTradingEngineV2(db)
        st = STATIONS_V2["CMH"]
        self.market = {
            "ticker": TKR, "event_ticker": EV, "close_time": iso(600), "_family": "KXRAIN", "_series": "KXRAIN",
            "_station": st, "_hrs_to_close": 10.0, "_target_date": dt.date(2026, 12, 30),
        }
        self.book = no_book(no_price=signal_price, depth=depth)
        self.trades = [tp("t0", 1.0, signal_price, 1)]
        eng.discover_open_markets = lambda: [dict(self.market)]
        eng.weather.refresh_if_due = lambda *a, **k: 0
        eng.weather.is_station_stale = lambda code: (False, 5.0)
        eng.weather.compute_fair_yes_and_note = lambda *a, **k: (0.05, "dry")
        eng.fetch_book_and_trades = lambda t: (self.book, list(self.trades))
        eng.api.get = lambda *a, **k: None
        self.signal = [("no", "DRY_NO", signal_price, 0.95, 11.0, None, "dry")]

        def fake_eval(strat, **kw):
            return list(self.signal) if strat.strategy_id == S1.strategy_id else []

        return eng, fake_eval

    def cycle(self, eng, fake_eval, cycles=1, unc_ids=None):
        with patch.object(engine, "evaluate_strategy_candidate_v2", side_effect=fake_eval), \
                patch.object(engine, "export_v2_snapshot", lambda *a, **k: None):
            ctx = patch.object(engine, "UNCAPPED_ACCOUNT_IDS", unc_ids) if unc_ids is not None else None
            if ctx:
                ctx.start()
            try:
                for _ in range(cycles):
                    eng.run_cycle()
            finally:
                if ctx:
                    ctx.stop()


def capped_state(conn):
    """Capped-account state with ids/timestamps stripped (for before/after comparisons)."""
    out = {}
    out["accounts"] = [tuple(r) for r in conn.execute(
        """SELECT account_id, cash_available, reserved_orders, locked_positions, realized_pnl, fees_paid, halted
           FROM accounts WHERE account_id != ? ORDER BY account_id""", (UNC,))]
    out["orders"] = [tuple(r) for r in conn.execute(
        """SELECT account_id, strategy_id, ticker, side, limit_price, qty_ordered, qty_filled, status, queue_ahead_init
           FROM orders WHERE account_id != ? ORDER BY account_id, ticker""", (UNC,))]
    out["fills"] = [tuple(r) for r in conn.execute(
        "SELECT account_id, ticker, qty, fill_price FROM fills WHERE account_id != ? ORDER BY account_id", (UNC,))]
    out["decisions"] = [tuple(r) for r in conn.execute(
        """SELECT account_id, strategy_id, ticker, outcome, reason FROM decisions WHERE account_id != ?
           ORDER BY account_id, outcome, reason""", (UNC,))]
    return out


class TestEngineIntegration(FakeEngineMixin, unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def db(self, name):
        return os.path.join(self.tmp.name, name)

    def test_zero_cash_signal_tracked_dedup_then_funded_link(self):
        eng, ev = self.build_engine(self.db("a.sqlite"))
        self.addCleanup(eng.broker.close)
        c = eng.broker.conn
        c.execute("UPDATE accounts SET cash_available = 0 WHERE account_id = ?", (UNC,))
        c.commit()
        unc_before = dict(eng.broker.get_account(UNC))
        self.cycle(eng, ev, cycles=2)
        trk = c.execute("SELECT * FROM uncapped_trackers").fetchall()
        self.assertEqual(len(trk), 1)  # deduplicated across cycles
        r = trk[0]
        self.assertEqual((r["funded"], r["unfunded_reason"], r["signal_count"]), (0, "INSUFFICIENT_CASH", 2))
        self.assertEqual((r["queue_ahead_init"], r["shadow_last_trade_ts"]), (100.0, 1.0))
        self.assertIsNotNone(r["close_time_utc"])
        self.assertEqual(c.execute("SELECT COUNT(*) FROM orders WHERE account_id = ?", (UNC,)).fetchone()[0], 0)
        unc_after = dict(eng.broker.get_account(UNC))
        for k in ("cash_available", "reserved_orders", "locked_positions", "realized_pnl", "fees_paid"):
            self.assertEqual(unc_after[k], unc_before[k], k)
        # capped accounts placed their normal orders
        self.assertEqual(c.execute("SELECT COUNT(*) FROM orders WHERE account_id != ?", (UNC,)).fetchone()[0], 2)
        # new prints after the signal accumulate capacity
        self.trades = [tp("t0", 1.0, 0.84, 1), tp("t1", 5.0, 0.84, 130)]
        self.cycle(eng, ev)
        self.assertEqual(c.execute("SELECT capacity_qty FROM uncapped_trackers").fetchone()[0], 30)
        # cash arrives -> the uncapped account places a real order that LINKS to the live tracker
        c.execute("UPDATE accounts SET cash_available = 2500 WHERE account_id = ?", (UNC,))
        c.commit()
        self.cycle(eng, ev)
        trk = c.execute("SELECT * FROM uncapped_trackers").fetchall()
        self.assertEqual(len(trk), 1)
        oid = c.execute("SELECT order_id FROM orders WHERE account_id = ?", (UNC,)).fetchone()[0]
        self.assertEqual((trk[0]["funded"], trk[0]["real_order_id"]), (1, oid))
        # next cycle: account holds the ticker; funded tracker keeps its link (no TICKER_ALREADY_ACTIVE overwrite)
        self.cycle(eng, ev)
        r = c.execute("SELECT * FROM uncapped_trackers").fetchone()
        self.assertEqual((r["funded"], r["real_order_id"]), (1, oid))
        self.assertIsNotNone(c.execute("SELECT 1 FROM uncapped_tracker_meta WHERE key='maint_latest'").fetchone())

    def test_ticker_already_active_signal_tracked_unfunded(self):
        eng, ev = self.build_engine(self.db("b.sqlite"))
        self.addCleanup(eng.broker.close)
        self.cycle(eng, ev)  # uncapped funds the 0.84 signal
        # same book (no STALE_JUMP cancel), another valid signal on the held ticker at 0.80
        self.signal = [("no", "DRY_NO", 0.80, 0.95, 15.0, None, "dry")]
        self.cycle(eng, ev)
        rows = eng.broker.conn.execute("SELECT * FROM uncapped_trackers ORDER BY limit_price").fetchall()
        self.assertEqual(len(rows), 2)
        self.assertEqual((rows[0]["limit_price"], rows[0]["funded"], rows[0]["unfunded_reason"]),
                         (0.80, 0, "TICKER_ALREADY_ACTIVE"))
        self.assertEqual(rows[1]["funded"], 1)

    def test_capped_accounts_unaffected_by_tracking(self):
        """Same cycles with tracking on vs. off (UNCAPPED_ACCOUNT_IDS=()) -> identical capped state."""
        states = []
        for name, unc in (("on.sqlite", None), ("off.sqlite", ())):
            eng, ev = self.build_engine(self.db(name))
            eng.broker.conn.execute("UPDATE accounts SET cash_available = 0 WHERE account_id = ?", (UNC,))
            eng.broker.conn.commit()
            self.trades = [tp("t0", 1.0, 0.84, 1)]
            self.cycle(eng, ev, unc_ids=unc)
            self.trades = [tp("t0", 1.0, 0.84, 1), tp("t1", 5.0, 0.84, 150), tp("t2", 6.0, 0.80, 7)]
            self.cycle(eng, ev, cycles=2, unc_ids=unc)
            states.append(capped_state(eng.broker.conn))
            n = eng.broker.conn.execute("SELECT COUNT(*) FROM uncapped_trackers").fetchone()[0]
            self.assertEqual(n, 1 if unc is None else 0)
            eng.broker.close()
        self.assertEqual(states[0], states[1])
        self.assertTrue(states[0]["fills"])


class TestSnapshotTotals(Base):
    def test_split_funded_unfunded_and_hypo(self):
        b = self.b
        # funded maker (wins), unfunded maker (loses), unfunded taker (wins), unsettled live unfunded
        tf, _ = self.track(ticker="KXRAIN-26DEC30-A1", book=no_book(ticker="KXRAIN-26DEC30-A1"))
        b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-A1", EV, "CMH", "no", 0.84, 10, no_book(ticker="KXRAIN-26DEC30-A1"), 1.0, 0.95)
        b.process_fifo_trades("KXRAIN-26DEC30-A1", [tp("a", 2.0, 0.84, 140)])  # 40 capacity, 10 real
        tu, _ = self.track(ticker="KXRAIN-26DEC30-A2", book=no_book(ticker="KXRAIN-26DEC30-A2"))
        b.mark_tracker_unfunded(tu, "INSUFFICIENT_CASH")
        b.process_fifo_trades("KXRAIN-26DEC30-A2", [tp("a", 2.0, 0.84, 120)])  # 20 capacity
        tk = "KXRAIN-26DEC30-A3"
        tt, _ = self.track(strat=S8, ticker=tk, price=0.90, max_price=0.94,
                           book=OrderBookSnapshot(tk, [(0.10, 30.0)], []))
        b.mark_tracker_unfunded(tt, "TICKER_ALREADY_ACTIVE")
        tl, _ = self.track(ticker="KXRAIN-26DEC30-A4", book=no_book(ticker="KXRAIN-26DEC30-A4"))
        b.mark_tracker_unfunded(tl, "INSUFFICIENT_CASH")
        b.settle_market("KXRAIN-26DEC30-A1", "no")
        b.settle_trackers("KXRAIN-26DEC30-A2", "yes")
        b.settle_trackers(tk, "no")
        b.record_equity_snapshots()
        snap = snapshot_v2.build_v2_snapshot(self.db)
        json.dumps(snap, default=str)
        u = snap["uncapped"]
        t = u["totals"]
        fee = kalshi_taker_fee(30, 0.90)
        self.assertEqual((t["signals_tracked"], t["orders"], t["settled_signals"], t["pending_settlement"]), (4, 1, 3, 1))
        self.assertEqual(t["capacity_qty"], 40 + 20 + 30)
        self.assertAlmostEqual(t["capacity_notional"], 60 * 0.84 + 27.0, places=4)
        self.assertEqual(t["actual_filled_qty"], 10)
        f, uf = t["funded"], t["unfunded"]
        self.assertEqual((f["signals"], f["capacity_qty"], f["settled"], f["wins"]), (1, 40, 1, 1))
        self.assertAlmostEqual(f["hypo_net_pnl"], 40 - 40 * 0.84, places=4)
        self.assertEqual((uf["signals"], uf["capacity_qty"], uf["settled"], uf["live"]), (3, 50, 2, 1))
        self.assertAlmostEqual(uf["hypo_net_pnl"], -20 * 0.84 + (30 - 27.0 - fee), places=4)
        self.assertAlmostEqual(uf["hypo_fees"], fee, places=6)
        self.assertEqual(uf["reasons"], {"INSUFFICIENT_CASH": 2, "TICKER_ALREADY_ACTIVE": 1})
        self.assertAlmostEqual(t["hypo_net_pnl"], f["hypo_net_pnl"] + uf["hypo_net_pnl"], places=4)
        self.assertIn("hypothetical", u["hypothetical_note"].lower())
        self.assertIn("market impact", u["hypothetical_note"].lower())
        self.assertIn("same trade prints", u["hypothetical_note"].lower())
        # hypothetical P&L stays out of the account's real paper P&L
        real_pnl = float(b.get_account(UNC)["realized_pnl"])
        self.assertAlmostEqual(real_pnl, 10 - 10 * 0.84, places=6)
        self.assertNotIn("uncapped", json.dumps(snap["overview"].get("all_live", {})))

    def test_rows_capped_but_totals_cover_all(self):
        with patch.object(snapshot_v2, "MAX_EXPORTED_TRACKER_ROWS", 3):
            for i in range(7):
                t = f"KXRAIN-26DEC30-R{i}"
                self.track(ticker=t, book=no_book(ticker=t))
            u = snapshot_v2.build_uncapped_section(snapshot_v2._ro_connect(self.db))
        self.assertEqual((len(u["rows"]), u["rows_total"], u["rows_truncated"], u["totals"]["signals_tracked"]),
                         (3, 7, True, 7))

    def test_legacy_db_without_tracker_table(self):
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.executescript(broker_mod.UNCAPPED_LIQUIDITY_SCHEMA)
        conn.execute("CREATE TABLE accounts (account_id TEXT)")
        conn.execute("CREATE TABLE orders (order_id TEXT, qty_filled INTEGER, status TEXT)")
        conn.execute("CREATE TABLE fills (order_id TEXT, notional REAL)")
        conn.execute("""INSERT INTO uncapped_liquidity (order_id, account_id, strategy_id, ticker, side, order_type,
            limit_price, qty_ordered, capacity_qty, capacity_notional, created_utc, updated_utc)
            VALUES ('O1', ?, 's', 'T', 'no', 'maker', 0.84, 10, 50, 42.0, 'x', 'x')""", (UNC,))
        u = snapshot_v2.build_uncapped_section(conn)
        self.assertEqual((u["totals"]["signals_tracked"], u["totals"]["capacity_qty"], u["totals"]["funded"]["signals"]),
                         (1, 50, 1))
        self.assertIsNone(u["maintenance"])


class TestMigration(unittest.TestCase):
    def test_kw29_db_migrates_legacy_rows_idempotently(self):
        with tempfile.TemporaryDirectory() as d:
            db = os.path.join(d, "v2.sqlite")
            b = PaperBrokerV2(db)
            # KW-29-era history: real uncapped orders, a settled one, a taker, plus capped history
            o_live = b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-L1", EV, "CMH", "no", 0.84, 10, no_book(depth=100.0), 1.0, 0.95)
            o_set = b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-L2", EV, "CMH", "no", 0.84, 5, no_book(depth=0.0), 1.0, 0.95)
            book = OrderBookSnapshot("KXRAIN-26DEC30-L3", [(0.10, 40.0)], [])
            o_tk, _, _ = b.place_taker_order(UNC, S8, "KXRAIN-26DEC30-L3", EV, "ATL", "no", 0.94, 20, book, 0.99)
            b.place_maker_order("acct_v2_2500", S1, "KXRAIN-26DEC30-L1", EV, "CMH", "no", 0.84, 29, no_book(), 1.0, 0.95)
            b.record_equity_snapshots()
            # rebuild the exact KW-29 state: legacy rows in uncapped_liquidity, no KW-29b tables
            legacy = [
                (o_live, "KXRAIN-26DEC30-L1", "maker", 0.84, 10, 100.0, 100.0, 20.0, 1.0, 1, None),
                (o_set, "KXRAIN-26DEC30-L2", "maker", 0.84, 5, 0.0, 0.0, 70.0, 2.0, 0, "MARKET_SETTLED (no)"),
                (o_tk, "KXRAIN-26DEC30-L3", "taker", 0.90, 20, 0.0, 40.0, 0.0, 0.0, 0, "TAKER_IMMEDIATE"),
            ]
            for oid, t, ot, lp, q, qa, disp, qrem, lts, act, reason in legacy:
                cap = {o_live: 0, o_set: 70, o_tk: 40}[oid]
                b.conn.execute(
                    """INSERT INTO uncapped_liquidity (order_id, account_id, strategy_id, ticker, side, order_type,
                       limit_price, qty_ordered, queue_ahead_init, displayed_depth_at_placement, shadow_queue_ahead_rem,
                       shadow_last_trade_ts, capacity_qty, capacity_notional, shadow_active, shadow_end_reason,
                       shadow_end_utc, created_utc, updated_utc)
                       VALUES (?, ?, ?, ?, 'no', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '2026-12-30T00:00:00+00:00',
                               '2026-12-30T00:00:00+00:00')""",
                    (oid, UNC, S8.strategy_id if ot == "taker" else S1.strategy_id, t, ot, lp, q, qa, disp,
                     qa if ot == "maker" else 0.0, lts, cap, round(cap * lp, 6), act, reason,
                     "2026-12-30T01:00:00+00:00" if reason else None),
                )
            b.conn.execute("DROP TABLE uncapped_trackers")
            b.conn.execute("DROP TABLE uncapped_maint_state")
            b.conn.execute("DROP TABLE uncapped_tracker_meta")
            b.conn.commit()

            def dump(conn):
                return {t: sorted(tuple(r) for r in conn.execute(f"SELECT * FROM {t}"))
                        for t in ("accounts", "orders", "fills", "positions", "equity_curve", "uncapped_liquidity")}

            before = dump(b.conn)
            # both KW-29 resting uncapped makers (o_live, o_set: never filled) are still open
            reserved_live = float(b.conn.execute("SELECT SUM(capital_reserved) FROM orders WHERE order_id IN (?, ?)",
                                                 (o_live, o_set)).fetchone()[0])
            unc_before = b.conn.execute("SELECT * FROM accounts WHERE account_id = ?", (UNC,)).fetchone()
            b.close()

            def without(d, oids):
                # everything except the uncapped account row and the resize-canceled order rows
                out = dict(d)
                out["accounts"] = [r for r in d["accounts"] if r[0] != UNC]
                out["orders"] = [r for r in d["orders"] if r[0] not in oids]
                return out

            first = None
            for i in range(2):  # restart twice -> idempotent
                b2 = PaperBrokerV2(db)
                now_dump = dump(b2.conn)
                # KW-31: the KW-29 resting all-cash orders are resize-canceled once; nothing else changes
                # (the taker o_tk, its fill/position and the capped order are untouched).
                self.assertEqual(without(now_dump, (o_live, o_set)), without(before, (o_live, o_set)))
                if first is None:
                    first = now_dump
                else:
                    self.assertEqual(now_dump, first)  # second restart cancels nothing
                for oid in (o_live, o_set):
                    o = b2.conn.execute("SELECT * FROM orders WHERE order_id = ?", (oid,)).fetchone()
                    self.assertEqual((o["status"], o["cancel_reason"], o["qty_remaining"], o["capital_reserved"]),
                                     ("canceled", broker_mod.EVEN_SPLIT_RESIZE_CANCEL_REASON, 0, 0.0))
                a = b2.get_account(UNC)
                self.assertAlmostEqual(a["cash_available"], unc_before["cash_available"] + reserved_live, places=6)
                self.assertAlmostEqual(a["reserved_orders"], unc_before["reserved_orders"] - reserved_live, places=6)
                self.assertEqual(a["locked_positions"], unc_before["locked_positions"])
                self.assertEqual(a["realized_pnl"], unc_before["realized_pnl"])
                meta = b2.get_tracker_meta(broker_mod.EVEN_SPLIT_MIGRATION_KEY)
                self.assertEqual(sorted(meta["canceled_unfilled"]), sorted([o_live, o_set]))
                rows = {r["real_order_id"]: r for r in b2.conn.execute("SELECT * FROM uncapped_trackers")}
                self.assertEqual(set(rows), {o_live, o_set, o_tk})
                self.assertTrue(all(r["funded"] == 1 and r["source"] == "legacy_uncapped_liquidity" for r in rows.values()))
                live = rows[o_live]
                # legacy queue position migrated; the shadow ended with the resize cancel (normal cancel path)
                self.assertEqual((live["shadow_active"], live["shadow_end_reason"], live["shadow_queue_ahead_rem"],
                                  live["event_ticker"], live["family"]),
                                 (0, broker_mod.EVEN_SPLIT_RESIZE_CANCEL_REASON, 100.0, EV, "KXRAIN"))
                st = rows[o_set]
                self.assertEqual((st["settlement_result"], st["hypo_payout"]), ("no", 70.0))
                self.assertAlmostEqual(st["hypo_net_pnl"], 70 - 70 * 0.84, places=6)
                tk = rows[o_tk]
                self.assertEqual((tk["capacity_qty"], tk["capacity_fee"], tk["settlement_result"]),
                                 (40, kalshi_taker_fee(40, 0.90), None))
                b2.close()
            # ended shadow no longer advances, and legacy table is never written again
            b3 = PaperBrokerV2(db)
            b3.process_fifo_trades("KXRAIN-26DEC30-L1", [tp("a", 5.0, 0.84, 130)])
            r = b3.conn.execute("SELECT * FROM uncapped_trackers WHERE real_order_id = ?", (o_live,)).fetchone()
            self.assertEqual(r["capacity_qty"], 0)
            self.assertEqual(dump(b3.conn)["uncapped_liquidity"], before["uncapped_liquidity"])
            b3.settle_market("KXRAIN-26DEC30-L3", "no")
            tk = b3.conn.execute("SELECT * FROM uncapped_trackers WHERE real_order_id = ?", (o_tk,)).fetchone()
            self.assertAlmostEqual(tk["hypo_net_pnl"], 40 - 36.0 - kalshi_taker_fee(40, 0.90), places=6)
            b3.close()

    def test_partial_tracker_table_gets_missing_columns(self):
        with tempfile.TemporaryDirectory() as d:
            db = os.path.join(d, "v2.sqlite")
            c = sqlite3.connect(db)
            c.execute("""CREATE TABLE uncapped_trackers (tracker_id TEXT PRIMARY KEY, account_id TEXT NOT NULL,
                strategy_id TEXT NOT NULL, ticker TEXT NOT NULL, side TEXT NOT NULL, order_type TEXT NOT NULL,
                limit_price REAL NOT NULL, dedup_key TEXT NOT NULL, created_utc TEXT NOT NULL, updated_utc TEXT NOT NULL)""")
            c.commit()
            c.close()
            b = PaperBrokerV2(db)
            cols = {r[1] for r in b.conn.execute("PRAGMA table_info(uncapped_trackers)")}
            self.assertTrue({c for c, _ in broker_mod.UNCAPPED_TRACKER_COLUMNS} <= cols)
            tid, _ = b.track_uncapped_signal(UNC, S1, TKR, EV, "CMH", "no", 0.84, no_book(), 1.0, 0.95)
            self.assertIsNotNone(tid)
            b.close()


if __name__ == "__main__":
    unittest.main()
