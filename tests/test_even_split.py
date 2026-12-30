#!/usr/bin/env python3
"""KW-31 offline tests: even-split sizing (equity / 12) for acct_v2_2500_uncapped, the one-time
EVEN_SPLIT_RESIZE_CANCEL startup migration, and the label migration.

All DBs live in temp dirs; nothing under /workspace/kalshi-weather is written.
"""
from __future__ import annotations

import os
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from paper_trader.paper_broker import OrderBookSnapshot, TradePrint  # noqa: E402
from paper_trader_v2 import broker_v2 as broker_mod  # noqa: E402
from paper_trader_v2.broker_v2 import PaperBrokerV2, max_maker_qty, max_taker_qty  # noqa: E402
from paper_trader_v2.strategies_v2_frozen import (  # noqa: E402
    FROZEN_STRATEGIES_V2,
    PAPER_ACCOUNTS_V2,
    UNCAPPED_EVEN_SPLIT_DIVISOR,
    kalshi_taker_fee,
)
from tests.test_uncapped_account import EXPECTED_CAPPED, EXPECTED_CAPPED_BALANCES, run_scenario  # noqa: E402

UNC = "acct_v2_2500_uncapped"
S1 = FROZEN_STRATEGIES_V2["S1_KXRAIN_MKR_NO_70_94_v2.1"]
S8 = FROZEN_STRATEGIES_V2["S8_KXRAIN_ASOS_LOCKIN_v2.1"]
EV = "KXRAIN-26DEC30"
REASON = broker_mod.EVEN_SPLIT_RESIZE_CANCEL_REASON
NEW_LABEL = "v2.1 $2,500 Even split (1/12)"
OLD_LABEL = "v2.1 $2,500 Uncapped"


def no_book(ticker, no_price=0.84, depth=0.0, yes_bid=None, yes_depth=0.0):
    return OrderBookSnapshot(
        ticker=ticker,
        yes_bids=[(yes_bid, yes_depth)] if yes_bid is not None else [],
        no_bids=[(no_price, depth)] if depth > 0 else [],
    )


def fill_print(tid, ts, no_price, count):
    """YES taker sells NO into NO bids at no_price (hits a resting NO maker)."""
    return TradePrint(tid, ts, round(1 - no_price, 4), count, "yes")


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = os.path.join(self.tmp.name, "v2.sqlite")
        self.b = PaperBrokerV2(self.db)
        self.addCleanup(lambda: self.b.close())

    def restart(self):
        self.b.close()
        self.b = PaperBrokerV2(self.db)
        return self.b

    def acct(self, aid=UNC):
        return self.b.get_account(aid)

    def eq(self, aid=UNC):
        return self.b.account_equity(self.acct(aid))

    def maker(self, tkr, price=0.84, aid=UNC, qty=None):
        q, r = self.b.compute_order_qty_v2(aid, S1, tkr, price, "Midwest", EV, 0, 0)
        self.assertIsNone(r, tkr)
        oid = self.b.place_maker_order(aid, S1, tkr, EV, "CMH", "no", price, qty or q, no_book(tkr, price), 0.0, 0.99)
        return oid, qty or q

    def order(self, oid):
        return self.b.conn.execute("SELECT * FROM orders WHERE order_id = ?", (oid,)).fetchone()


class TestEvenSplitSizing(Base):
    def test_divisor_constant_and_label(self):
        self.assertEqual(UNCAPPED_EVEN_SPLIT_DIVISOR, 12)
        self.assertEqual(PAPER_ACCOUNTS_V2[UNC].label, NEW_LABEL)

    def test_slot_follows_equity_up_and_down(self):
        b = self.b
        # start: 2500/12 = 208.333333 -> floor(/0.80) = 260
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "X1", 0.80, "Midwest", EV, 0, 0), (260, None))
        # WIN: 248 @0.84 fills and settles NO -> +248*0.16 = +39.68 -> equity 2539.68
        oid, q = self.maker("KXRAIN-26DEC30-W")
        self.assertEqual(q, 248)
        b.process_fifo_trades("KXRAIN-26DEC30-W", [fill_print("w", 1.0, 0.84, 1000)])
        b.settle_market("KXRAIN-26DEC30-W", "no")
        self.assertAlmostEqual(self.eq(), 2539.68, places=6)
        q_up, _ = b.compute_order_qty_v2(UNC, S1, "X2", 0.80, "Midwest", EV, 0, 0)
        self.assertEqual(q_up, int(2539.68 / 12 / 0.80))  # 264
        self.assertGreater(q_up, 260)
        # LOSS: next slot (211.64) @0.84 = 251 contracts lost -> equity 2539.68 - 210.84 = 2328.84
        oid, q = self.maker("KXRAIN-26DEC30-L")
        self.assertEqual(q, 251)
        b.process_fifo_trades("KXRAIN-26DEC30-L", [fill_print("l", 1.0, 0.84, 1000)])
        b.settle_market("KXRAIN-26DEC30-L", "yes")
        self.assertAlmostEqual(self.eq(), 2539.68 - 251 * 0.84, places=6)
        q_dn, _ = b.compute_order_qty_v2(UNC, S1, "X3", 0.80, "Midwest", EV, 0, 0)
        self.assertEqual(q_dn, int((2539.68 - 251 * 0.84) / 12 / 0.80))  # 242
        self.assertLess(q_dn, 260)

    def test_open_positions_and_reservations_count_in_equity_at_cost(self):
        # 11 resting orders reserve 11 slots; equity (at cost) is unchanged so the 12th is still a full slot.
        for i in range(11):
            self.maker(f"KXRAIN-26DEC30-R{i}")
        self.assertAlmostEqual(self.eq(), 2500.0, places=6)
        q, r = self.b.compute_order_qty_v2(UNC, S1, "R12", 0.84, "Midwest", EV, 0, 0)
        self.assertEqual((q, r), (248, None))

    def test_cash_shortfall_uses_remaining_cash(self):
        for i in range(12):
            self.maker(f"KXRAIN-26DEC30-R{i}")
        cash = float(self.acct()["cash_available"])
        self.assertAlmostEqual(cash, 2500 - 12 * 208.32, places=6)  # 0.16 left
        # leave a PARTIAL slot of cash: cancel one full-slot order and re-place a smaller $157.92 one,
        # so $50.56 of cash remains (less than the $208.33 slot).
        oid0 = self.b.conn.execute("SELECT order_id FROM orders WHERE ticker = 'KXRAIN-26DEC30-R0'").fetchone()[0]
        self.b.cancel_order(oid0, "TEST")
        self.b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-R0", EV, "CMH", "no", 0.84, 188, no_book("x"), 0.0, 0.99)
        cash = float(self.acct()["cash_available"])
        self.assertAlmostEqual(cash, 0.16 + 208.32 - 157.92, places=6)  # 50.56 < slot 208.33
        q, r = self.b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-P", 0.80, "Midwest", EV, 0, 0)
        self.assertEqual((q, r), (63, None))  # floor(50.56 / 0.80): remaining cash, not a full slot
        self.b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-P", EV, "CMH", "no", 0.80, q, no_book("x", 0.80), 0.0, 0.99)
        self.assertGreaterEqual(float(self.acct()["cash_available"]), 0.0)

    def test_below_min_qty_rejected(self):
        b = self.b
        # cash-limited below min_qty (equity still $2,500)
        b.conn.execute("UPDATE accounts SET cash_available = 3.0, reserved_orders = 2497.0 WHERE account_id = ?", (UNC,))
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "T", 0.84, "Midwest", EV, 0, 0), (0, "INSUFFICIENT_CASH"))
        # slot itself below min_qty: equity $48 -> slot $4 < 5 * 0.84
        b.conn.execute("UPDATE accounts SET cash_available = 48.0, reserved_orders = 0.0 WHERE account_id = ?", (UNC,))
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "T", 0.84, "Midwest", EV, 0, 0),
                         (0, "EVEN_SPLIT_SLOT_BELOW_MIN_QTY"))
        # taker: depth below min_qty
        self.assertEqual(b.conn.execute("UPDATE accounts SET cash_available = 2500.0 WHERE account_id = ?", (UNC,)).rowcount, 1)
        self.assertEqual(b.compute_order_qty_v2(UNC, S8, "T", 0.90, "Southeast", EV, 4, 0),
                         (0, "INSUFFICIENT_LIQUIDITY_OR_MIN_QTY"))

    def test_taker_fee_included_within_slot_and_depth(self):
        b = self.b
        slot = 2500 / 12
        q, r = b.compute_order_qty_v2(UNC, S8, "KXRAIN-26DEC30-ATL", 0.90, "Southeast", EV, 10000, 0)
        self.assertIsNone(r)
        self.assertEqual(q, max_taker_qty(slot, 0.90))
        self.assertLessEqual(q * 0.90 + kalshi_taker_fee(q, 0.90), slot)
        self.assertGreater((q + 1) * 0.90 + kalshi_taker_fee(q + 1, 0.90), slot)
        # depth limit
        self.assertEqual(b.compute_order_qty_v2(UNC, S8, "KXRAIN-26DEC30-ATL", 0.90, "Southeast", EV, 37, 0), (37, None))
        # place_taker_order never exceeds the slot incl. fee, even if asked for more over a pricier 2nd level
        book = OrderBookSnapshot("KXRAIN-26DEC30-ATL", yes_bids=[(0.10, 50.0), (0.08, 5000.0)], no_bids=[])
        cash0 = float(self.acct()["cash_available"])
        oid, filled, avg = b.place_taker_order(UNC, S8, "KXRAIN-26DEC30-ATL", EV, "ATL", "no", 0.94, 1000, book, 0.99)
        self.assertIsNotNone(oid)
        f = b.conn.execute("SELECT * FROM fills WHERE order_id = ?", (oid,)).fetchone()
        spent = cash0 - float(self.acct()["cash_available"])
        self.assertAlmostEqual(spent, f["notional"] + f["fee_usd"], places=6)
        self.assertLessEqual(spent, slot + 1e-9)
        self.assertGreater(spent, slot - 1.0)  # used (almost) the full slot
        self.assertEqual(f["fee_usd"], kalshi_taker_fee(filled, f["notional"] / filled))
        trk = b.conn.execute("SELECT * FROM uncapped_trackers WHERE real_order_id = ?", (oid,)).fetchone()
        self.assertEqual((trk["real_sizing_divisor"], round(trk["real_sizing_slot_usd"], 6)), (12, round(slot, 6)))

    def test_maker_guard_rejects_order_above_slot(self):
        with self.assertRaises(ValueError):
            self.b.place_maker_order(UNC, S1, "KXRAIN-26DEC30-Z", EV, "CMH", "no", 0.84, 249, no_book("z"), 0.0, 0.99)
        self.assertEqual(float(self.acct()["cash_available"]), 2500.0)

    def test_helpers_exact(self):
        self.assertEqual(max_maker_qty(208.333333, 0.84), 248)
        self.assertEqual(max_maker_qty(8.4, 0.84), 10)  # exact multiple is allowed
        self.assertEqual(max_maker_qty(0.0, 0.84), 0)
        for budget in (1.0, 50.0, 208.333333, 2500.0):
            for p in (0.30, 0.50, 0.90, 0.97):
                q = max_taker_qty(budget, p)
                self.assertLessEqual(q * p + kalshi_taker_fee(q, p), budget + 1e-9)
                self.assertGreater((q + 1) * p + kalshi_taker_fee(q + 1, p), budget)

    def test_capped_accounts_unchanged(self):
        for aid, expected in EXPECTED_CAPPED.items():
            self.assertEqual(run_scenario(self.b, aid), expected, aid)
        for aid, (cash, res, locked) in EXPECTED_CAPPED_BALANCES.items():
            a = self.acct(aid)
            self.assertAlmostEqual(float(a["cash_available"]), cash, places=6)
            self.assertAlmostEqual(float(a["reserved_orders"]), res, places=6)
            self.assertAlmostEqual(float(a["locked_positions"]), locked, places=6)
            self.assertEqual(a["label"], PAPER_ACCOUNTS_V2[aid].label)


class TestResizeMigration(Base):
    def make_old_order(self, tkr, price=0.84):
        """An order as the KW-29 all-cash code placed it: sized by ALL available cash, tracker without a
        sizing divisor, and no migration flag recorded yet."""
        with patch.object(broker_mod, "UNCAPPED_EVEN_SPLIT_DIVISOR", 1):
            cash = float(self.acct()["cash_available"])
            q = max_maker_qty(cash, price)
            oid = self.b.place_maker_order(UNC, S1, tkr, EV, "CMH", "no", price, q, no_book(tkr, price, 100.0),
                                           0.0, 0.99)
        self.b.conn.execute("UPDATE uncapped_trackers SET real_sizing_divisor = NULL, real_sizing_slot_usd = NULL "
                            "WHERE real_order_id = ?", (oid,))
        self.b.conn.execute("DELETE FROM uncapped_tracker_meta WHERE key = ?", (broker_mod.EVEN_SPLIT_MIGRATION_KEY,))
        self.b.conn.commit()
        return oid, q

    def test_fresh_db_records_flag_and_cancels_nothing(self):
        meta = self.b.get_tracker_meta(broker_mod.EVEN_SPLIT_MIGRATION_KEY)
        self.assertEqual((meta["divisor"], meta["canceled_unfilled"], meta["canceled_partial_remainder"]), (12, [], []))

    def test_old_unfilled_order_canceled_and_cash_released(self):
        oid, q = self.make_old_order("KXRAIN-26DEC30-OLD")
        self.assertEqual(q, 2976)
        self.assertAlmostEqual(float(self.acct()["cash_available"]), 0.16, places=6)
        b = self.restart()
        o = self.order(oid)
        self.assertEqual((o["status"], o["cancel_reason"], o["qty_filled"], o["qty_remaining"], o["capital_reserved"]),
                         ("canceled", REASON, 0, 0, 0.0))
        a = self.acct()
        self.assertAlmostEqual(float(a["cash_available"]), 2500.0, places=6)
        self.assertAlmostEqual(float(a["reserved_orders"]), 0.0, places=6)
        trk = b.conn.execute("SELECT * FROM uncapped_trackers WHERE real_order_id = ?", (oid,)).fetchone()
        self.assertEqual((trk["shadow_active"], trk["shadow_end_reason"]), (0, REASON))
        meta = b.get_tracker_meta(broker_mod.EVEN_SPLIT_MIGRATION_KEY)
        self.assertEqual(meta["canceled_unfilled"], [oid])
        self.assertAlmostEqual(meta["released_usd"], 2499.84, places=6)
        # the ticker is free again: the next signal is sized at the even split
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-OLD", 0.84, "Midwest", EV, 0, 0), (248, None))

    def test_partial_old_order_keeps_filled_position(self):
        oid, q = self.make_old_order("KXRAIN-26DEC30-PRT")
        self.b.process_fifo_trades("KXRAIN-26DEC30-PRT", [fill_print("p", 1.0, 0.84, 400)])  # 100 ahead -> 300
        o = self.order(oid)
        self.assertEqual((o["status"], o["qty_filled"]), ("partial", 300))

        def hist(conn):
            return {t: sorted(tuple(r) for r in conn.execute(f"SELECT * FROM {t} WHERE account_id = ?", (UNC,)))
                    for t in ("fills", "positions")}

        before = hist(self.b.conn)
        locked0 = float(self.acct()["locked_positions"])
        b = self.restart()
        o = self.order(oid)
        self.assertEqual((o["status"], o["cancel_reason"], o["qty_filled"], o["qty_remaining"], o["capital_reserved"]),
                         ("canceled_partial", REASON, 300, 0, 0.0))
        self.assertEqual(hist(b.conn), before)  # fills and the open position are untouched
        a = self.acct()
        self.assertAlmostEqual(float(a["locked_positions"]), locked0, places=6)
        self.assertAlmostEqual(float(a["locked_positions"]), 300 * 0.84, places=6)
        self.assertAlmostEqual(float(a["reserved_orders"]), 0.0, places=6)
        self.assertAlmostEqual(float(a["cash_available"]), 2500 - 252.0, places=6)
        self.assertEqual(b.get_tracker_meta(broker_mod.EVEN_SPLIT_MIGRATION_KEY)["canceled_partial_remainder"], [oid])
        # one-per-ticker still holds: the open position blocks a new order on that ticker
        self.assertEqual(b.compute_order_qty_v2(UNC, S1, "KXRAIN-26DEC30-PRT", 0.84, "Midwest", EV, 0, 0),
                         (0, "TICKER_ALREADY_ACTIVE"))

    def test_repeated_startup_never_cancels_even_split_orders(self):
        old, _ = self.make_old_order("KXRAIN-26DEC30-OLD")
        b = self.restart()
        self.assertEqual(self.order(old)["status"], "canceled")
        new, q = self.maker("KXRAIN-26DEC30-NEW")
        self.assertEqual(q, 248)
        for _ in range(3):
            b = self.restart()
            o = self.order(new)
            self.assertEqual((o["status"], o["cancel_reason"]), ("open", None))
        self.assertAlmostEqual(float(self.acct()["reserved_orders"]), 208.32, places=6)
        # belt and braces: even if the flag were lost, an order whose tracker records the divisor is kept
        b.conn.execute("DELETE FROM uncapped_tracker_meta WHERE key = ?", (broker_mod.EVEN_SPLIT_MIGRATION_KEY,))
        b.conn.commit()
        b = self.restart()
        self.assertEqual(self.order(new)["status"], "open")
        self.assertIsNotNone(b.get_tracker_meta(broker_mod.EVEN_SPLIT_MIGRATION_KEY))

    def test_capped_orders_never_touched(self):
        oid_c, _ = self.maker("KXRAIN-26DEC30-CAP", aid="acct_v2_2500")
        self.make_old_order("KXRAIN-26DEC30-OLD")
        self.restart()
        self.assertEqual(self.order(oid_c)["status"], "open")


class TestLabelMigration(Base):
    def test_existing_old_label_updated_history_preserved(self):
        b = self.b
        oid, _ = self.maker("KXRAIN-26DEC30-H")
        b.process_fifo_trades("KXRAIN-26DEC30-H", [fill_print("h", 1.0, 0.84, 50)])
        b.record_equity_snapshots()
        b.conn.execute("UPDATE accounts SET label = ? WHERE account_id = ?", (OLD_LABEL, UNC))  # Neon-restored row
        b.conn.commit()

        def dump(conn):
            return {t: sorted(tuple(r) for r in conn.execute(f"SELECT * FROM {t}"))
                    for t in ("orders", "fills", "positions", "equity_curve", "decisions", "uncapped_trackers")}

        before = dump(b.conn)
        acct_before = dict(self.acct())
        for _ in range(2):
            b = self.restart()
            self.assertEqual(dump(b.conn), before)
            acct_after = dict(self.acct())
            self.assertEqual(acct_after["label"], NEW_LABEL)
            self.assertEqual({k: v for k, v in acct_after.items() if k != "label"},
                             {k: v for k, v in acct_before.items() if k != "label"})
            self.assertEqual(self.order(oid)["status"], "partial")  # new even-split order kept
        for aid in ("acct_v2_2500", "acct_v2_1000"):
            self.assertEqual(self.acct(aid)["label"], PAPER_ACCOUNTS_V2[aid].label)


if __name__ == "__main__":
    unittest.main()
