#!/usr/bin/env python3
"""KW-29 offline tests for the UNCAPPED $2,500 Weather v2.1 paper account.

All DBs / state files live in temp dirs; nothing under /workspace/kalshi-weather is written.
"""
from __future__ import annotations

import dataclasses
import json
import logging
import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import importlib.util  # noqa: E402

# Load the REPO emitter by file path: paper_trader_v2 modules prepend /workspace/kalshi-weather to
# sys.path, so a plain "from ops import event_emitter" could resolve to a different checkout.
_spec = importlib.util.spec_from_file_location("kw29_event_emitter", os.path.join(ROOT, "ops", "event_emitter.py"))
emitter_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(emitter_mod)
from paper_trader.paper_broker import OrderBookSnapshot, TradePrint  # noqa: E402
from paper_trader_v2 import broker_v2 as broker_mod  # noqa: E402
from paper_trader_v2.broker_v2 import PaperBrokerV2  # noqa: E402
from paper_trader_v2.strategies_v2_frozen import (  # noqa: E402
    FROZEN_STRATEGIES_V2,
    PAPER_ACCOUNTS_V2,
    UNCAPPED_ACCOUNT_IDS,
    kalshi_taker_fee,
)

UNC = "acct_v2_2500_uncapped"
S1 = FROZEN_STRATEGIES_V2["S1_KXRAIN_MKR_NO_70_94_v2.1"]
S2 = FROZEN_STRATEGIES_V2["S2_KXRAIN_MKR_95_98_v2.1"]
S5 = FROZEN_STRATEGIES_V2["S5_KXHIGH_POSTPEAK_95_98_v2.1"]
S7 = FROZEN_STRATEGIES_V2["S7_KXTEMP_AFT_EVE_NO_85_98_v2.1"]
S8 = FROZEN_STRATEGIES_V2["S8_KXRAIN_ASOS_LOCKIN_v2.1"]


def no_book(ticker, no_price, depth, yes_bid=None, yes_depth=0.0):
    """Book with NO bids at no_price (queue ahead of a NO maker) and optional YES bids (NO asks)."""
    return OrderBookSnapshot(
        ticker=ticker,
        yes_bids=[(yes_bid, yes_depth)] if yes_bid is not None else [],
        no_bids=[(no_price, depth)] if depth > 0 else [],
    )


# (strategy, ticker, event, station, region, side, price, vis_qty, queue_ahead)
CAPPED_SCENARIO = [
    (S1, "KXRAIN-26DEC30-CMH", "KXRAIN-26DEC30", "CMH", "Midwest", "no", 0.84, 200.0, 200.0),
    (S1, "KXRAIN-26DEC30-SDF", "KXRAIN-26DEC30", "SDF", "Midwest", "no", 0.80, 50.0, 50.0),
    (S1, "KXRAIN-26DEC30-CLE", "KXRAIN-26DEC30", "CLE", "Midwest", "no", 0.84, 200.0, 200.0),
    (S2, "KXRAIN-26DEC30-DEN", "KXRAIN-26DEC30", "DEN", "Mountain", "no", 0.96, 1000.0, 1000.0),
    (S5, "KXHIGHNY-26DEC30-T40", "KXHIGHNY-26DEC30", "NYC", "Northeast", "no", 0.95, 2000.0, 2000.0),
    (S5, "KXHIGHNY-26DEC30-B41", "KXHIGHNY-26DEC30", "NYC", "Northeast", "no", 0.96, 100.0, 100.0),
    (S5, "KXHIGHNY-26DEC30-B43", "KXHIGHNY-26DEC30", "NYC", "Northeast", "no", 0.97, 100.0, 100.0),
    (S7, "KXTEMPNYCH-26DEC30-T50", "KXTEMPNYCH-26DEC30", "NYC", "Northeast", "no", 0.88, 300.0, 300.0),
    (S1, "KXRAIN-26DEC30-SEA", "KXRAIN-26DEC30", "SEA", "Pacific NW", "no", 0.99, 10.0, 10.0),
    (S8, "KXRAIN-26DEC30-ATL", "KXRAIN-26DEC30", "ATL", "Southeast", "no", 0.90, 30.0, 0.0),
    (S8, "KXRAIN-26DEC30-MIA", "KXRAIN-26DEC30", "MIA", "Southeast", "no", 0.50, 1000.0, 0.0),
]

# Quantities produced by the PRE-KW-29 broker (git HEAD 9d9d4a0) for the scenario above, per account.
EXPECTED_CAPPED = {
    "acct_v2_2500": [
        (29, None), (31, None), (0, "REGION_MAX_POSITIONS_EXCEEDED"), (26, None),
        (0, "QUEUE_AHEAD_GT_1500"), (26, None), (25, None), (28, None),
        (0, "PRICE_99C_BANNED"), (27, None), (100, None),
    ],
    "acct_v2_1000": [
        (29, None), (31, None), (0, "REGION_MAX_POSITIONS_EXCEEDED"), (10, None),
        (0, "QUEUE_AHEAD_GT_1500"), (10, None), (10, None), (11, None),
        (0, "PRICE_99C_BANNED"), (11, None), (59, None),
    ],
}
# (cash_available, reserved_orders, locked_positions) after running the scenario for both accounts (HEAD).
EXPECTED_CAPPED_BALANCES = {
    "acct_v2_2500": (2275.8, 147.97, 74.3),
    "acct_v2_1000": (871.75, 87.74, 39.4),
}


def run_scenario(broker, aid, scenario=CAPPED_SCENARIO):
    out = []
    for strat, tkr, ev, st, region, side, price, vis, qa in scenario:
        qty, rej = broker.compute_order_qty_v2(aid, strat, tkr, price, region, ev, vis, qa)
        out.append((qty, rej))
        if rej is None and qty > 0:
            if strat.order_type == "maker":
                book = no_book(tkr, price, qa)
                broker.place_maker_order(aid, strat, tkr, ev, st, side, price, qty, book, 0.0, 0.99)
            else:
                book = no_book(tkr, 0.10, 10.0, yes_bid=round(1 - price, 4), yes_depth=vis)
                broker.place_taker_order(aid, strat, tkr, ev, st, side, price, qty, book, 0.99)
    return out


class BrokerTestBase(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.db = os.path.join(self.tmpdir.name, "paper_trading_v2.sqlite")
        self.broker = PaperBrokerV2(self.db)
        self.addCleanup(self.broker.close)

    def acct(self, aid=UNC):
        return self.broker.get_account(aid)

    def cash(self, aid=UNC):
        return float(self.acct(aid)["cash_available"])

    def liq(self, oid):
        # KW-29b: capacity lives in uncapped_trackers, linked to the real order by real_order_id.
        return self.broker.conn.execute("SELECT * FROM uncapped_trackers WHERE real_order_id = ?", (oid,)).fetchone()

    def order(self, oid):
        return self.broker.conn.execute("SELECT * FROM orders WHERE order_id = ?", (oid,)).fetchone()


class TestModulePaths(unittest.TestCase):
    def test_imports_resolve_to_repo(self):
        self.assertTrue(broker_mod.__file__.startswith(ROOT), broker_mod.__file__)
        self.assertTrue(emitter_mod.__file__.startswith(ROOT), emitter_mod.__file__)


class TestAccountConfig(unittest.TestCase):
    def test_config(self):
        cfg = PAPER_ACCOUNTS_V2[UNC]
        self.assertEqual(cfg.label, "v2.1 $2,500 Even split (1/12)")
        self.assertEqual(cfg.starting_equity, 2500.0)
        self.assertEqual(cfg.sizing_mode, "v2_uncapped")
        self.assertEqual(UNCAPPED_ACCOUNT_IDS, (UNC,))
        for aid in ("acct_v2_1000", "acct_v2_2500"):
            self.assertEqual(PAPER_ACCOUNTS_V2[aid].sizing_mode, "v2_capped")
        self.assertNotIn("S9_KXLOW_MID_NO_30_74", FROZEN_STRATEGIES_V2)


class TestCappedUnchanged(BrokerTestBase):
    def test_capped_sizes_identical_to_pre_kw29(self):
        for aid, expected in EXPECTED_CAPPED.items():
            self.assertEqual(run_scenario(self.broker, aid), expected, aid)
        for aid, (cash, res, locked) in EXPECTED_CAPPED_BALANCES.items():
            a = self.acct(aid)
            self.assertAlmostEqual(float(a["cash_available"]), cash, places=6)
            self.assertAlmostEqual(float(a["reserved_orders"]), res, places=6)
            self.assertAlmostEqual(float(a["locked_positions"]), locked, places=6)
        # S8 taker fills now create a position (pre-existing _upsert_open_position AttributeError fixed)
        n_pos = self.broker.conn.execute(
            "SELECT COUNT(*) FROM positions WHERE strategy_id = ? AND account_id = 'acct_v2_2500'",
            (S8.strategy_id,)).fetchone()[0]
        self.assertEqual(n_pos, 2)

    def test_capped_drawdown_halt_still_applies(self):
        b = self.broker
        oid = b.place_maker_order("acct_v2_2500", S1, "KXRAIN-26DEC30-CMH", "KXRAIN-26DEC30", "CMH", "no",
                                  0.84, 200, no_book("X", 0.84, 0), 0.0, 0.99)
        b.process_fifo_trades("KXRAIN-26DEC30-CMH", [TradePrint("t", 10.0, 0.20, 500, "yes")])
        self.assertEqual(self.order(oid)["status"], "filled")
        b.settle_market("KXRAIN-26DEC30-CMH", "yes")  # lose $168 = 6.7% of $2,500 -> halt
        self.assertEqual(int(self.acct("acct_v2_2500")["halted"]), 1)
        qty, rej = b.compute_order_qty_v2("acct_v2_2500", S1, "KXRAIN-26DEC30-SDF", 0.84, "Midwest",
                                          "KXRAIN-26DEC30", 200, 100)
        self.assertEqual(qty, 0)
        self.assertTrue(rej.startswith("ACCOUNT_HALTED"))


class TestUncappedSizing(BrokerTestBase):
    def test_maker_even_split_no_caps(self):
        b = self.broker
        # Same scenario that the capped accounts cap at ~$25 / region / event limits.
        qty, rej = b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-CMH", 0.84, "Midwest", "KXRAIN-26DEC30", 200, 200)
        self.assertIsNone(rej)
        self.assertEqual(qty, 248)  # floor((2500 / 12) / 0.84); no depth cap even though depth is only 200
        b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-CMH", "KXRAIN-26DEC30", "CMH", "no", 0.84, qty,
                            no_book("X", 0.84, 200), 0.0, 0.99)
        self.assertAlmostEqual(self.cash(), 2500 - 208.32, places=6)
        self.assertAlmostEqual(float(self.acct()["reserved_orders"]), 208.32, places=6)
        # equity unchanged (reserved at cost) -> next slot is still 2500/12
        qty2, rej2 = b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-SDF", 0.80, "Midwest", "KXRAIN-26DEC30", 50, 50)
        self.assertEqual((qty2, rej2), (260, None))  # floor(208.333333 / 0.80)
        self.assertGreaterEqual(self.cash(), 0.0)

    def test_high_price_region_event_caps_removed(self):
        b = self.broker
        # >=85c bet, would be capped at min($25, 1% eq) for capped accounts
        qty, rej = b.compute_order_qty_v2(UNC, S5, "KXHIGHNY-26DEC30-B41", 0.96, "Northeast", "KXHIGHNY-26DEC30", 100, 100)
        self.assertEqual((qty, rej), (217, None))  # floor((2500/12)/0.96)
        # max_positions_per_region (S1: 2) does not apply: 3 Midwest S1 orders
        for i, city in enumerate(("CMH", "SDF", "CLE")):
            tkr = f"KXRAIN-26DEC31-{city}"
            q, r = b.compute_order_qty_v2(UNC, S1, tkr, 0.80, "Midwest", "KXRAIN-26DEC31", 10, 10)
            self.assertEqual((q, r), (260, None), city)
            b.place_maker_order(UNC, S1, tkr, "KXRAIN-26DEC31", city, "no", 0.80, 100, no_book("X", 0.80, 10), 0.0, 0.99)
        self.assertAlmostEqual(self.cash(), 2500 - 240, places=6)

    def test_gates_still_apply(self):
        b = self.broker
        self.assertEqual(b.compute_order_qty_v2(UNC, S2, "T1", 0.99, "Midwest", "E", 10, 10), (0, "PRICE_99C_BANNED"))
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "T2", 0.84, "Midwest", "E", 2000, 1501), (0, "QUEUE_AHEAD_GT_1500"))
        b.place_maker_order(UNC, S1, "T3", "E", "CMH", "no", 0.84, 10, no_book("T3", 0.84, 5), 0.0, 0.99)
        self.assertEqual(b.compute_order_qty_v2(UNC, S2, "T3", 0.96, "Midwest", "E", 10, 10), (0, "TICKER_ALREADY_ACTIVE"))
        # min_qty: equity still $2,500 but only $3 cash left -> 3 contracts @0.84 < min_qty 5
        b.conn.execute("UPDATE accounts SET cash_available = 3.0, reserved_orders = 2497.0 WHERE account_id = ?", (UNC,))
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "T4", 0.84, "Midwest", "E", 10, 10), (0, "INSUFFICIENT_CASH"))

    def test_taker_limited_by_depth_slot_and_cash(self):
        b = self.broker
        # depth-limited
        q, r = b.compute_order_qty_v2(UNC, S8, "KXRAIN-26DEC30-ATL", 0.90, "Southeast", "KXRAIN-26DEC30", 100, 0)
        self.assertEqual((q, r), (100, None))
        # slot-limited (incl. fee): q*0.9 + fee <= 2500/12
        slot = 2500 / 12
        q, r = b.compute_order_qty_v2(UNC, S8, "KXRAIN-26DEC30-ATL", 0.90, "Southeast", "KXRAIN-26DEC30", 5000, 0)
        self.assertIsNone(r)
        self.assertLessEqual(q * 0.90 + kalshi_taker_fee(q, 0.90), slot)
        self.assertGreater((q + 1) * 0.90 + kalshi_taker_fee(q + 1, 0.90), slot)
        # cash-limited (incl. fee): cash 100 (< slot) @0.90 -> q*0.9 + fee <= 100
        b.conn.execute("UPDATE accounts SET cash_available = 100.0, reserved_orders = 2400.0 WHERE account_id = ?", (UNC,))
        q, r = b.compute_order_qty_v2(UNC, S8, "KXRAIN-26DEC30-ATL", 0.90, "Southeast", "KXRAIN-26DEC30", 5000, 0)
        self.assertIsNone(r)
        self.assertLessEqual(q * 0.90 + kalshi_taker_fee(q, 0.90), 100.0)
        self.assertGreater((q + 1) * 0.90 + kalshi_taker_fee(q + 1, 0.90), 100.0)
        # multi-level sweep with a pricier 2nd level: place_taker_order trims so cash never < 0
        book = OrderBookSnapshot("KXRAIN-26DEC30-ATL", yes_bids=[(0.10, 50.0), (0.07, 5000.0)], no_bids=[])
        oid, filled, avg = b.place_taker_order(UNC, S8, "KXRAIN-26DEC30-ATL", "KXRAIN-26DEC30", "ATL", "no",
                                               0.94, q, book, 0.99)
        self.assertIsNotNone(oid)
        self.assertLess(filled, q)
        self.assertGreaterEqual(self.cash(), 0.0)
        self.assertLess(self.cash(), 0.94 + 0.02)  # spent essentially all cash
        row = self.liq(oid)
        self.assertEqual(row["order_type"], "taker")
        self.assertEqual(row["capacity_qty"], 5050)  # displayed ask depth at/below max price
        self.assertEqual(row["shadow_active"], 0)
        self.assertEqual(row["shadow_end_reason"], "TAKER_IMMEDIATE")
        self.assertEqual(row["real_sizing_divisor"], 12)

    def test_no_drawdown_halt(self):
        b = self.broker
        q0, _ = b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-CMH", 0.84, "Midwest", "E", 0, 0)
        oid = b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-CMH", "KXRAIN-26DEC30", "CMH", "no", 0.84, q0,
                                  no_book("X", 0.84, 0), 0.0, 0.99)
        b.process_fifo_trades("KXRAIN-26DEC30-CMH", [TradePrint("t", 10.0, 0.20, 5000, "yes")])
        self.assertEqual(self.order(oid)["status"], "filled")
        b.settle_market("KXRAIN-26DEC30-CMH", "yes")  # -$208.32 (8.3% > the capped 5% daily stop)
        a = self.acct()
        self.assertEqual(int(a["halted"]), 0)
        self.assertGreater(float(a["max_drawdown_pct"]), 0.08)
        q, r = b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-SDF", 0.80, "Midwest", "KXRAIN-26DEC30", 10, 10)
        self.assertEqual((q, r), (238, None))  # floor((2291.68 / 12) / 0.80)
        # Even a (manually) halted flag never blocks the uncapped account.
        b.conn.execute("UPDATE accounts SET halted = 1, halt_reason = 'X', daily_date_utc = ? WHERE account_id = ?",
                       (a["daily_date_utc"], UNC))
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-SDF", 0.80, "Midwest", "E", 10, 10)[1], None)

    def test_cash_never_negative_random_sequence(self):
        import random

        rng = random.Random(7)
        b = self.broker
        for i in range(200):
            tkr = f"KXRAIN-26DEC30-R{i}"
            if rng.random() < 0.6:
                p = round(rng.uniform(0.70, 0.94), 2)
                q, r = b.compute_order_qty_v2(UNC, S1, tkr, p, "Midwest", "E", 10, 10)
                if r is None:
                    b.place_maker_order(UNC, S1, tkr, "E", "CMH", "no", p, q, no_book(tkr, p, 10), 0.0, 0.99)
                    if rng.random() < 0.5:
                        b.process_fifo_trades(tkr, [TradePrint("x", 5.0, round(1 - p, 4), rng.randint(0, 5000), "yes")])
                    if rng.random() < 0.5:
                        b.cancel_order(b.conn.execute("SELECT order_id FROM orders WHERE ticker=?", (tkr,)).fetchone()[0], "X")
                    if rng.random() < 0.5:
                        b.settle_market(tkr, rng.choice(["yes", "no"]))
            else:
                p = round(rng.uniform(0.30, 0.90), 2)
                book = OrderBookSnapshot(tkr, yes_bids=[(round(1 - p, 2), rng.randint(1, 4000)), (round(1 - p - 0.02, 2), 3000)], no_bids=[])
                vis = sum(qq for _, qq in book.ask_depth_at_or_below("no", 0.94))
                q, r = b.compute_order_qty_v2(UNC, S8, tkr, p, "Southeast", "E", vis, 0)
                if r is None:
                    b.place_taker_order(UNC, S8, tkr, "E", "ATL", "no", 0.94, q, book, 0.99)
                    b.settle_market(tkr, rng.choice(["yes", "no"]))
            a = self.acct()
            self.assertGreaterEqual(float(a["cash_available"]), -1e-9, i)
            self.assertGreaterEqual(float(a["reserved_orders"]), -1e-9, i)


class TestFillsAndShadow(BrokerTestBase):
    TKR = "KXRAIN-26DEC30-CMH"

    def place(self, aid, qty, qa=100.0, strat=S1):
        return self.broker.place_maker_order(aid, strat, self.TKR, "KXRAIN-26DEC30", "CMH", "no", 0.84, qty,
                                             no_book(self.TKR, 0.84, qa), 1.0, 0.99)

    def test_partial_fills_bounded_by_tape_and_no_double_count(self):
        b = self.broker
        oid_u = self.place(UNC, 248)
        oid_c = self.place("acct_v2_2500", 29)
        tape1 = [TradePrint("a", 2.0, 0.16, 150, "yes")]  # 150 at our price; 100 ahead -> 50 through
        b.process_fifo_trades(self.TKR, tape1)
        b.process_fifo_trades(self.TKR, tape1)  # same print again -> not double counted
        self.assertEqual(self.order(oid_u)["qty_filled"], 50)
        self.assertEqual(self.order(oid_u)["status"], "partial")
        self.assertEqual(self.order(oid_c)["qty_filled"], 29)  # capped: unchanged base behaviour
        b.process_fifo_trades(self.TKR, tape1 + [TradePrint("b", 3.0, 0.20, 30, "yes")])  # trade-through 30
        self.assertEqual(self.order(oid_u)["qty_filled"], 80)
        row = self.liq(oid_u)
        self.assertEqual(row["capacity_qty"], 80)
        self.assertEqual(row["shadow_queue_ahead_rem"], 0.0)
        self.assertEqual(row["shadow_last_trade_ts"], 3.0)
        self.assertIsNone(self.liq(oid_c))  # capped accounts never get shadow rows
        self.assertAlmostEqual(float(self.acct()["locked_positions"]), 80 * 0.84, places=6)

    def test_shadow_continues_after_full_fill_then_shadow_cancel(self):
        b = self.broker
        oid = self.place(UNC, 10)  # cash-limited stand-in: only 10 contracts
        b.process_fifo_trades(self.TKR, [TradePrint("a", 2.0, 0.16, 150, "yes")])
        self.assertEqual(self.order(oid)["status"], "filled")
        self.assertEqual(self.order(oid)["qty_filled"], 10)
        self.assertEqual(self.liq(oid)["capacity_qty"], 50)
        b.process_fifo_trades(self.TKR, [TradePrint("a", 2.0, 0.16, 150, "yes"), TradePrint("c", 4.0, 0.16, 40, "yes")])
        self.assertEqual(self.liq(oid)["capacity_qty"], 90)
        self.assertAlmostEqual(self.liq(oid)["capacity_notional"], 90 * 0.84, places=6)
        # book unchanged & fair fine -> shadow stays live
        n = b.cancel_stale_or_invalid_orders(self.TKR, no_book(self.TKR, 0.84, 100), 0.05, False, False, False)
        self.assertEqual((n, self.liq(oid)["shadow_active"]), (0, 1))
        # same cancel predicate (station stale) -> shadow ends, real filled order untouched, no cancel counted
        n = b.cancel_stale_or_invalid_orders(self.TKR, no_book(self.TKR, 0.84, 100), 0.05, True, False, False)
        self.assertEqual(n, 0)
        row = self.liq(oid)
        self.assertEqual((row["shadow_active"], row["shadow_end_reason"]), (0, "STATION_STALE_CANCEL"))
        self.assertIsNotNone(row["shadow_end_utc"])
        self.assertEqual(self.order(oid)["status"], "filled")
        b.process_fifo_trades(self.TKR, [TradePrint("d", 5.0, 0.10, 500, "yes")])
        self.assertEqual(self.liq(oid)["capacity_qty"], 90)

    def test_shadow_ends_on_real_cancel_and_settlement(self):
        b = self.broker
        oid = self.place(UNC, 248)
        b.process_fifo_trades(self.TKR, [TradePrint("a", 2.0, 0.16, 130, "yes")])
        b.cancel_stale_or_invalid_orders(self.TKR, no_book(self.TKR, 0.84, 100), 0.50, False, False, False)
        row = self.liq(oid)
        self.assertEqual(self.order(oid)["status"], "canceled_partial")
        self.assertEqual(row["shadow_active"], 0)
        self.assertTrue(row["shadow_end_reason"].startswith("WETTER_FORECAST_CANCEL_NO"))
        self.assertEqual(row["capacity_qty"], 30)
        # settlement path
        tkr2 = "KXRAIN-26DEC30-SDF"
        oid2 = b.place_maker_order(UNC, S1, tkr2, "KXRAIN-26DEC30", "SDF", "no", 0.84, 5, no_book(tkr2, 0.84, 0), 1.0, 0.99)
        b.process_fifo_trades(tkr2, [TradePrint("a", 2.0, 0.16, 70, "yes")])
        self.assertEqual((self.order(oid2)["status"], self.liq(oid2)["capacity_qty"]), ("filled", 70))
        b.settle_market(tkr2, "no")
        row2 = self.liq(oid2)
        self.assertEqual((row2["shadow_active"], row2["shadow_end_reason"]), (0, "MARKET_SETTLED (no)"))

    def test_shadow_ends_for_disabled_strategy(self):
        b = self.broker
        retired = dataclasses.replace(S1, strategy_id="S9_RETIRED_TEST")
        oid = self.place(UNC, 5, strat=retired)
        b.process_fifo_trades(self.TKR, [TradePrint("a", 2.0, 0.16, 200, "yes")])
        self.assertEqual(self.order(oid)["status"], "filled")
        b.cancel_disabled_strategy_orders()
        row = self.liq(oid)
        self.assertEqual((row["shadow_active"], row["shadow_end_reason"]), (0, "STRATEGY_DISABLED_V2_1"))

    def test_shadow_capacity_ge_actual_and_matches_fifo(self):
        """With ample cash the shadow equals the real FIFO fill (same rules, independent state)."""
        b = self.broker
        oid = self.place(UNC, 248, qa=300)
        tape = [TradePrint("a", 2.0, 0.16, 120, "yes"), TradePrint("b", 2.5, 0.16, 90, "no"),
                TradePrint("c", 3.0, 0.16, 250, "yes"), TradePrint("d", 3.5, 0.17, 33, "yes")]
        b.process_fifo_trades(self.TKR, tape[:2])
        b.process_fifo_trades(self.TKR, tape)
        self.assertEqual(self.order(oid)["qty_filled"], 70 + 33)
        self.assertEqual(self.liq(oid)["capacity_qty"], self.order(oid)["qty_filled"])


class TestIdempotentMigration(unittest.TestCase):
    def test_existing_db_gets_account_without_touching_capped_history(self):
        with tempfile.TemporaryDirectory() as d:
            db = os.path.join(d, "v2.sqlite")
            b = PaperBrokerV2(db)
            run_scenario(b, "acct_v2_2500")
            run_scenario(b, "acct_v2_1000")
            b.process_fifo_trades("KXRAIN-26DEC30-CMH", [TradePrint("t", 9.0, 0.10, 500, "yes")])
            b.record_equity_snapshots()
            # Simulate the pre-KW-29 Neon-restored DB: no uncapped account, no uncapped table.
            b.conn.execute("DELETE FROM accounts WHERE account_id = ?", (UNC,))
            b.conn.execute("DELETE FROM equity_curve WHERE account_id = ?", (UNC,))
            b.conn.execute("DROP TABLE uncapped_liquidity")
            b.conn.commit()

            def dump(conn):
                out = {}
                for t in ("accounts", "orders", "fills", "positions", "equity_curve", "strategy_versions"):
                    out[t] = sorted(tuple(r) for r in conn.execute(f"SELECT * FROM {t}")
                                    if t == "strategy_versions" or UNC not in tuple(r))
                return out

            before = dump(b.conn)
            b.close()
            for _ in range(2):  # restart twice -> idempotent
                b2 = PaperBrokerV2(db)
                after = dump(b2.conn)
                self.assertEqual(before, after)
                a = b2.get_account(UNC)
                self.assertEqual((a["label"], a["sizing_mode"], a["starting_equity"], a["cash_available"]),
                                 ("v2.1 $2,500 Even split (1/12)", "v2_uncapped", 2500.0, 2500.0))
                self.assertEqual(b2.conn.execute("SELECT COUNT(*) FROM accounts WHERE account_id=?", (UNC,)).fetchone()[0], 1)
                # forward fills only: no backfilled orders/fills/positions
                for t in ("orders", "fills", "positions"):
                    self.assertEqual(b2.conn.execute(f"SELECT COUNT(*) FROM {t} WHERE account_id=?", (UNC,)).fetchone()[0], 0)
                self.assertEqual(b2.conn.execute("SELECT COUNT(*) FROM uncapped_liquidity").fetchone()[0], 0)
                self.assertEqual(b2.conn.execute("SELECT COUNT(*) FROM uncapped_trackers").fetchone()[0], 0)
                b2.close()


class TestSnapshot(BrokerTestBase):
    def test_snapshot_includes_uncapped(self):
        from paper_trader_v2.snapshot_v2 import build_v2_snapshot

        b = self.broker
        tkr = "KXRAIN-26DEC30-CMH"
        oid = b.place_maker_order(UNC, S1, tkr, "KXRAIN-26DEC30", "CMH", "no", 0.84, 10, no_book(tkr, 0.84, 100), 1.0, 0.99)
        b.place_maker_order("acct_v2_2500", S1, tkr, "KXRAIN-26DEC30", "CMH", "no", 0.84, 29, no_book(tkr, 0.84, 100), 1.0, 0.99)
        b.process_fifo_trades(tkr, [TradePrint("a", 2.0, 0.16, 300, "yes")])
        b.record_equity_snapshots()
        snap = build_v2_snapshot(self.db)
        json.dumps(snap, default=str)
        ids = [a["account_id"] for a in snap["overview"]["accounts"]]
        self.assertIn(UNC, ids)
        self.assertIn(UNC, snap["by_account"])
        self.assertEqual(ids.index(UNC), ids.index("acct_v2_2500") + 1)  # ordered after capped $2,500
        u = snap["uncapped"]
        self.assertEqual(u["account_id"], UNC)
        self.assertEqual(u["label"], "v2.1 $2,500 Even split (1/12)")
        self.assertEqual(u["sizing"], {"rule": "even_split", "divisor": 12, "slot_usd": 208.33})
        self.assertIn("market impact", u["note"].lower())
        self.assertEqual(len(u["rows"]), 1)
        r = u["rows"][0]
        self.assertEqual((r["order_id"], r["actual_filled_qty"], r["capacity_qty"]), (oid, 10, 200))
        self.assertAlmostEqual(r["actual_filled_notional"], 8.4, places=6)
        t = u["totals"]
        self.assertEqual((t["actual_filled_qty"], t["capacity_qty"], t["shadow_active"]), (10, 200, 1))
        self.assertAlmostEqual(t["capacity_notional"], 168.0, places=4)
        self.assertEqual(t["capacity_utilization_pct"], 5.0)
        # default (All Live) account remains the capped $2,500
        self.assertEqual(snap["overview"]["selected_account"]["account_id"], "acct_v2_2500")

    def test_snapshot_tolerates_old_db_without_table(self):
        from paper_trader_v2.snapshot_v2 import build_uncapped_section

        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE accounts (account_id TEXT)")
        u = build_uncapped_section(conn)
        self.assertEqual((u["account"], u["rows"], u["totals"]["orders"]), (None, [], 0))


class TestEngineScanSelection(BrokerTestBase):
    def test_uncapped_orders_do_not_change_capped_scan(self):
        import importlib

        with patch("logging.FileHandler", lambda *a, **k: logging.NullHandler()):
            engine = importlib.import_module("paper_trader_v2.engine_v2")
        markets = [{"ticker": f"KXRAIN-26DEC30-M{i:03d}", "_family": "KXRAIN", "_hrs_to_close": float(i)}
                   for i in range(130)]
        b = self.broker
        b.place_maker_order("acct_v2_2500", S1, "KXRAIN-26DEC30-M110", "E", "CMH", "no", 0.84, 5, no_book("x", 0.84, 0), 0.0, 0.99)
        base_scan, base_maint = engine.select_scan_markets(b, list(markets))
        b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-M120", "E", "CMH", "no", 0.84, 5, no_book("x", 0.84, 0), 0.0, 0.99)
        b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-M005", "E", "CMH", "no", 0.84, 5, no_book("x", 0.84, 0), 0.0, 0.99)
        scan, maint = engine.select_scan_markets(b, list(markets))
        self.assertEqual([m["ticker"] for m in scan], [m["ticker"] for m in base_scan])
        self.assertEqual(scan[0]["ticker"], "KXRAIN-26DEC30-M110")
        self.assertEqual(base_maint, [])
        self.assertEqual([m["ticker"] for m in maint], ["KXRAIN-26DEC30-M120"])
        self.assertIn("acct_v2_2500_uncapped", engine.PAPER_ACCOUNTS_V2)
        self.assertEqual(list(engine.PAPER_ACCOUNTS_V2)[-1], UNC)  # placed after capped accounts


class TestEmitter(unittest.TestCase):
    def setUp(self):
        emitter = emitter_mod
        self.emitter = emitter
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.root = root
        self.state = root / "state.json"
        self.now = datetime(2026, 1, 1, 13, tzinfo=timezone.utc)
        self.enterContext(patch.multiple(emitter, DB_V2=str(root / "v2"), DB_NW=str(root / "nw"),
                                         STATE=str(self.state), LOCK=str(root / "lock"), ROOT=str(root)))
        self.enterContext(patch.dict(os.environ, EVENT_EMITTER_STALL_LOG=str(root / "stalls")))
        self.enterContext(patch.object(emitter, "log"))
        self.post = self.enterContext(patch.object(emitter, "post", return_value=True))
        for path, series, pnl in [(emitter.DB_V2, "family", "realized_pnl"), (emitter.DB_NW, "series", "pnl")]:
            db = sqlite3.connect(path)
            db.execute(f"""CREATE TABLE positions(position_id, account_id, status,
                        strategy_id, ticker, {series}, side, qty, {pnl}, settled_utc)""")
            db.close()
        self.emit()  # baseline
        self.post.assert_not_called()

    def emit(self, seconds=0):
        e = self.emitter
        self.now += timedelta(seconds=seconds)
        with patch.object(sys, "argv", ["emitter"]), patch.object(e, "datetime", wraps=datetime) as clock:
            clock.now.return_value = self.now
            self.assertEqual(e.main(), 0)
        return json.loads(self.state.read_text())

    def make_accounts(self, equity):
        db = sqlite3.connect(self.emitter.DB_V2)
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS accounts(account_id, label, starting_equity, cash_available, "
                       "reserved_orders, locked_positions)")
            db.execute("DELETE FROM accounts")
            db.execute("INSERT INTO accounts VALUES ('acct_v2_2500', 'v2.1 $2,500', 2500, 10, 0, 0)")
            db.execute("INSERT INTO accounts VALUES (?, 'v2.1 $2,500 Uncapped', 2500, ?, 0, 0)", (UNC, equity))
        db.close()

    def add_settled(self, pos, pnl, account):
        db = sqlite3.connect(self.emitter.DB_V2)
        with db:
            db.execute("INSERT INTO positions VALUES (?, ?, 'settled', 's', ?, 'KXRAIN', 'no', 1, ?, ?)",
                       (str(pos), account, str(pos), pnl, self.now.isoformat()))
        db.close()

    def test_no_accounts_table_or_db_does_not_crash(self):
        self.emit()
        os.unlink(self.emitter.DB_V2)
        self.assertIsNone(self.emitter.load_uncapped_equity())

    def test_uncapped_excluded_from_batches_milestones_and_capped_drawdown(self):
        self.make_accounts(2500)
        for i in range(25):
            self.add_settled(f"u{i}", -100.0, UNC)  # huge losses today, 25 settlements
        self.assertEqual([t for t in self.emitter.load_settled() if t["account"] == UNC], [])
        st = self.emit()
        st = self.emit(6 * 3600 + 1)
        self.post.assert_not_called()
        self.assertEqual(st["milestone_sent"], 0)
        self.assertEqual(st["new_settled_total"], 0)
        self.assertEqual(st.get("drawdown_alert_days", []), [])
        self.assertFalse(st.get("batch_buffer"))

    def test_threshold_alerts_fire_once_each(self):
        self.make_accounts(1300.0)
        st = self.emit()
        self.post.assert_not_called()
        self.make_accounts(1250.0)
        st = self.emit()
        self.assertEqual(self.post.call_count, 1)
        body, dry = self.post.call_args.args
        self.assertFalse(dry)
        self.assertEqual((body["event"], body["account"], body["threshold_id"], body["threshold_usd"], body["equity"],
                          body["label"]), ("drawdown_alert", UNC, "half_start", 1250.0, 1250.0, "v2.1 $2,500 Uncapped"))
        self.assertEqual(st["uncapped_threshold_alerts_sent"], ["half_start"])
        self.emit(60)
        self.make_accounts(900.0)
        self.emit(60)
        self.assertEqual(self.post.call_count, 1)  # half_start never repeats
        self.make_accounts(49.99)
        st = self.emit(60)
        self.assertEqual(self.post.call_count, 2)
        self.assertEqual(self.post.call_args.args[0]["threshold_id"], "below_50")
        self.make_accounts(10.0)
        st = self.emit(60)
        self.emit(7 * 3600)
        self.assertEqual(self.post.call_count, 2)
        self.assertEqual(sorted(st["uncapped_threshold_alerts_sent"]), ["below_50", "half_start"])
        for k in ("seen", "pending", "new_settled_total", "milestone_sent", "nw_first_settled_sent", "drawdown_alert_days"):
            self.assertIn(k, st)

    def test_both_thresholds_same_run_and_failed_post_retry(self):
        self.make_accounts(20.0)
        self.post.return_value = False
        st = self.emit()
        self.assertEqual(self.post.call_count, 2)
        self.assertEqual(st["pending"], ["uncapped_dd:below_50", "uncapped_dd:half_start"])
        self.assertEqual(sorted(st["uncapped_threshold_alerts_sent"]), ["below_50", "half_start"])
        self.post.return_value = True
        st = self.emit(60)
        self.assertEqual(self.post.call_count, 4)  # 2 retries, sent immediately (not batched)
        self.assertEqual(st["pending"], [])
        self.assertFalse(st.get("batch_buffer"))
        self.emit(60)
        self.assertEqual(self.post.call_count, 4)


if __name__ == "__main__":
    unittest.main()
