#!/usr/bin/env python3
"""KW-30 offline tests for research/uncapped_replay/replay_uncapped.py (synthetic trades only, no network)."""
from __future__ import annotations

import importlib.util
import os
import random
import sqlite3
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

_spec = importlib.util.spec_from_file_location(
    "kw30_replay", os.path.join(ROOT, "research", "uncapped_replay", "replay_uncapped.py"))
R = importlib.util.module_from_spec(_spec)
sys.modules["kw30_replay"] = R  # dataclasses need the module registered
_spec.loader.exec_module(R)

T0 = 1_800_000_000.0
CUTOFF = T0 + 100_000


def P(t, yes, cnt, taker, tid=None):
    return R.Print(tid or f"t{t}-{yes}-{cnt}-{taker}", T0 + t, yes, cnt, taker)


def O(oid, ticker, side="no", limit=0.98, created=0, updated=1000, status="canceled", q=0.0, qty=25, filled=0):
    return R.Order(order_id=oid, ticker=ticker, side=side, limit=limit, qty_ordered=qty, qty_filled=filled,
                   queue_ahead=q, status=status, cancel_reason=None, created=T0 + created, updated=T0 + updated)


def M(ticker, result="no", settled=None, close=None):
    return R.Market(ticker=ticker, close_time=None if close is None else T0 + close, status="finalized",
                    result=result, settled_at=None if settled is None else T0 + settled)


class FifoTests(unittest.TestCase):
    def test_queue_drain_then_fill_at_limit(self):
        o = O("a", "X", side="no", limit=0.98, q=10)
        # NO 0.98 == yes 0.02; taker 'yes' sells into NO bids -> hits our bid
        tape = [P(10, 0.02, 6, "yes"), P(20, 0.02, 7.9, "yes"), P(30, 0.02, 3, "no")]
        self.assertEqual(R.simulate_order(o, tape, T0 + 1000), [(T0 + 20, 3)])  # floor(13.9-10)=3; 'no' ignored

    def test_trade_through_clears_queue_and_floors(self):
        o = O("a", "X", side="yes", limit=0.50, q=500)
        tape = [P(5, 0.49, 2.7, "yes"), P(6, 0.50, 3, "no")]
        # through: queue cleared, floor(2.7)=2; then at-limit taker 'no' hits YES bid, queue 0 -> 3
        self.assertEqual(R.simulate_order(o, tape, T0 + 100), [(T0 + 5, 2), (T0 + 6, 3)])

    def test_created_and_window_bounds(self):
        o = O("a", "X", limit=0.98, created=100, q=0)
        tape = [P(100, 0.03, 5, "no"), P(101, 0.03, 5, "no"), P(200, 0.03, 5, "no"), P(201, 0.03, 5, "no")]
        f = R.simulate_order(o, tape, T0 + 200)
        self.assertEqual([t - T0 for t, _ in f], [101, 200])  # strictly after created, at/before end

    def test_qty_cap_and_dedup(self):
        o = O("a", "X", limit=0.98, q=0)
        tape = R.dedup_sorted([P(1, 0.03, 30, "no", "id1"), P(1, 0.03, 30, "no", "id1"), P(2, 0.03, 30, "no")])
        self.assertEqual(len(tape), 2)
        self.assertEqual(sum(q for _, q in R.simulate_order(o, tape, T0 + 10, 45)), 45)

    def test_parity_with_broker_v2(self):
        try:
            from paper_trader.paper_broker import TradePrint
            from paper_trader_v2.broker_v2 import fifo_fill_for_print
        except Exception as e:  # pragma: no cover
            self.skipTest(f"broker_v2 import failed: {e}")
        rng = random.Random(7)
        for _ in range(3000):
            side = rng.choice(["yes", "no"])
            lim = rng.choice([0.70, 0.95, 0.97, 0.98])
            yp = round(rng.choice([1 - lim, lim, rng.randint(1, 99) / 100]), 2)
            cnt = rng.choice([0.5, 1, 3.7, 25, 100])
            taker = rng.choice(["yes", "no"])
            q = rng.choice([0.0, 2.5, 30.0])
            rem = rng.choice([R.INF, 10])
            a = R.fifo_fill(side, lim, q, R.Print("x", 0.0, yp, cnt, taker), rem)
            b = fifo_fill_for_print(side, lim, q, TradePrint("x", 0.0, yp, cnt, taker), rem)
            self.assertEqual(a, b)


class SequentialTests(unittest.TestCase):
    def test_reserve_blocks_then_release(self):
        # A rests 0..500 unfilled -> B (t=100) skipped for no cash; C (t=600) gets full cash back.
        orders = [O("A", "X", created=0, updated=500), O("B", "Y", created=100, updated=200),
                  O("C", "Z", created=600, updated=700)]
        mk = {k: M(k, settled=900) for k in "XYZ"}
        res = R.run_sequential(orders, {}, mk, CUTOFF)
        acts = {r["order_id"]: r for r in res.rows}
        self.assertEqual(acts["B"]["action"], "skip_no_cash")
        self.assertEqual(acts["C"]["action"], "funded")
        self.assertEqual(acts["C"]["cash_at_placement"], 2500.0)
        self.assertEqual(res.summary["ending_equity"], 2500.0)
        self.assertEqual(res.summary["skipped_no_cash"], 1)

    def test_partial_fill_locks_and_settles_at_settlement_time(self):
        # A fills 100 @0.98 then is canceled; settlement at t=1000 pays $100. B at t=800 sees only the released
        # reserve (cash at cost), C at t=1100 sees the realized payout.
        tape = {"X": [P(10, 0.03, 100, "no")]}
        orders = [O("A", "X", created=0, updated=500), O("B", "Y", created=800, updated=850),
                  O("C", "Z", created=1100, updated=1200)]
        mk = {"X": M("X", settled=1000), "Y": M("Y", settled=2000), "Z": M("Z", settled=2000)}
        res = R.run_sequential(orders, tape, mk, CUTOFF)
        rows = {r["order_id"]: r for r in res.rows}
        self.assertEqual(rows["A"]["qty_filled"], 100)
        self.assertAlmostEqual(rows["B"]["cash_at_placement"], 2500 - 98.0, places=6)
        self.assertAlmostEqual(rows["C"]["cash_at_placement"], 2502.0, places=6)
        self.assertEqual(rows["A"]["pnl"], 2.0)
        self.assertEqual(res.summary["pnl"], 2.0)
        self.assertEqual(res.summary["ending_equity"], 2502.0)

    def test_settlement_after_cutoff_is_pending(self):
        tape = {"X": [P(10, 0.03, 100, "no")]}
        orders = [O("A", "X", created=0, updated=500)]
        mk = {"X": M("X", settled=CUTOFF - T0 + 1)}
        res = R.run_sequential(orders, tape, mk, CUTOFF)
        self.assertEqual(res.rows[0]["outcome"], "pending")
        self.assertEqual(res.summary["pnl"], 0.0)
        self.assertEqual(res.summary["pending_bets"], 1)
        self.assertAlmostEqual(res.summary["ending_locked_at_cost"], 98.0)
        self.assertAlmostEqual(res.summary["ending_equity"], 2500.0)

    def test_loss_and_lowest_equity(self):
        tape = {"X": [P(10, 0.03, 100, "no")]}
        res = R.run_sequential([O("A", "X", created=0, updated=500)], tape, {"X": M("X", result="yes", settled=900)},
                               CUTOFF)
        self.assertEqual(res.summary["pnl"], -98.0)
        self.assertEqual(res.summary["lowest_equity"], 2402.0)
        self.assertEqual(res.summary["settled_lost"], 1)

    def test_ticker_active_skip_and_min_qty(self):
        tape = {"X": [P(10, 0.03, 2550, "no")]}
        orders = [O("A", "X", created=0, updated=500, limit=0.98), O("B", "X", created=600, updated=700),
                  O("C", "Y", created=650, updated=700)]
        mk = {"X": M("X", settled=5000), "Y": M("Y", settled=5000)}
        res = R.run_sequential(orders, tape, mk, CUTOFF)
        rows = {r["order_id"]: r for r in res.rows}
        self.assertEqual(rows["A"]["qty_filled"], 2550)  # 2550*0.98 = 2499.00 -> $1 left
        self.assertEqual(rows["B"]["action"], "skip_ticker_active")  # position open until settlement
        self.assertEqual(rows["C"]["action"], "skip_no_cash")  # $1 < 5 contracts
        self.assertGreaterEqual(min(0, res.summary["ending_cash"]), 0)

    def test_extended_vs_conservative_window(self):
        tape = {"X": [P(10, 0.03, 25, "no"), P(50, 0.03, 1000, "no"), P(5000, 0.03, 1000, "no")]}
        o = O("A", "X", created=0, updated=10, status="filled", qty=25, filled=25)
        mk = {"X": M("X", settled=4000, close=3000)}
        ext = R.run_sequential([o], tape, mk, CUTOFF, "extended")
        con = R.run_sequential([o], tape, mk, CUTOFF, "conservative")
        self.assertEqual(ext.rows[0]["qty_filled"], 1025)  # print at 5000 is after close
        self.assertEqual(ext.rows[0]["window_end_reason"], "market_close")
        self.assertEqual(con.rows[0]["qty_filled"], 25)


class EvenSplitTests(unittest.TestCase):
    """KW-31: size = min(equity / divisor, available cash), equity = cash + reserved + locked at cost."""

    def test_slot_size_and_reservations_count_in_equity(self):
        # 13 orders resting at once: 12 full slots of 2500/12 (208.33 -> 212 @0.98 = 207.76) then the 13th
        # gets only the leftover cash (2500 - 12*207.76 = 6.88 -> 7 contracts).
        orders = [O(f"A{i}", f"X{i}", created=i, updated=500) for i in range(13)]
        mk = {f"X{i}": M(f"X{i}", settled=900) for i in range(13)}
        res = R.run_sequential(orders, {}, mk, CUTOFF, divisor=12)
        rows = {r["order_id"]: r for r in res.rows}
        for i in range(12):
            self.assertEqual((rows[f"A{i}"]["qty_wanted"], rows[f"A{i}"]["slot_usd"]), (212, 208.33))
            self.assertEqual(rows[f"A{i}"]["equity_at_placement"], 2500.0)
        self.assertEqual(rows["A12"]["qty_wanted"], 7)  # remaining cash, less than a slot
        self.assertEqual(res.summary["sizing"], "equity/12")
        self.assertEqual(res.summary["orders_funded"], 13)
        self.assertAlmostEqual(res.summary["peak_total_exposure"], 12 * 207.76 + 7 * 0.98, places=6)
        self.assertEqual(res.summary["peak_exposure_resting_orders"], 13)
        self.assertEqual(res.summary["peak_filled_cost_at_risk"], 0.0)

    def test_below_min_qty_skipped_for_cash(self):
        orders = [O(f"A{i}", f"X{i}", created=i, updated=500) for i in range(14)]
        mk = {f"X{i}": M(f"X{i}", settled=900) for i in range(14)}
        res = R.run_sequential(orders, {}, mk, CUTOFF, divisor=12)
        rows = {r["order_id"]: r for r in res.rows}
        self.assertEqual(rows["A13"]["action"], "skip_no_cash")  # 2500 - 12*207.76 - 6.86 = $0.02 left
        self.assertEqual(res.summary["skipped_no_cash"], 1)

    def test_slot_follows_equity_after_win_and_loss(self):
        tape = {"W": [P(10, 0.03, 10000, "no")], "L": [P(1010, 0.03, 10000, "no")]}
        orders = [O("W", "W", created=0, updated=500), O("N1", "Y", created=1000, updated=1001),
                  O("L", "L", created=1001, updated=1500), O("N2", "Z", created=3000, updated=3001)]
        mk = {"W": M("W", settled=900), "Y": M("Y", settled=99999), "L": M("L", result="yes", settled=2000),
              "Z": M("Z", settled=99999)}
        res = R.run_sequential(orders, tape, mk, CUTOFF, divisor=12)
        rows = {r["order_id"]: r for r in res.rows}
        self.assertEqual(rows["W"]["qty_filled"], 212)
        self.assertAlmostEqual(rows["N1"]["equity_at_placement"], 2500 + 212 * 0.02, places=6)  # 2504.24
        self.assertEqual(rows["N1"]["qty_wanted"], int(2504.24 / 12 / 0.98))
        lost = rows["L"]["qty_filled"] * 0.98
        self.assertAlmostEqual(rows["N2"]["equity_at_placement"], 2504.24 - lost, places=6)
        self.assertEqual(res.summary["lowest_equity"], round(2504.24 - lost, 2))
        self.assertEqual(res.summary["peak_position_cost"], round(rows["L"]["qty_filled"] * 0.98, 2))

    def test_peak_filled_cost_counts_concurrent_positions(self):
        tape = {"X": [P(10, 0.03, 1000, "no")], "Y": [P(20, 0.03, 1000, "no")]}
        orders = [O("A", "X", created=0, updated=500), O("B", "Y", created=5, updated=500)]
        mk = {"X": M("X", settled=900), "Y": M("Y", settled=950)}
        res = R.run_sequential(orders, tape, mk, CUTOFF, divisor=12)
        s = res.summary
        self.assertAlmostEqual(s["peak_filled_cost_at_risk"], 2 * 207.76, places=6)
        self.assertEqual((s["peak_filled_positions"], s["peak_filled_cost_utc"]), (2, R.iso(T0 + 20)))
        self.assertEqual(s["equity_at_peak_filled_cost"], 2500.0)

    def test_all_in_default_unchanged(self):
        orders = [O("A", "X", created=0, updated=500)]
        a = R.run_sequential(orders, {}, {"X": M("X", settled=900)}, CUTOFF)
        self.assertEqual((a.rows[0]["qty_wanted"], a.summary["sizing"]), (2551, "all_in"))


class UnlimitedTests(unittest.TestCase):
    def test_no_double_count_overlap(self):
        # two orders on the same ticker live at the same time: a 100-lot print can be claimed only once
        tape = {"X": [P(10, 0.03, 100, "no")]}
        orders = [O("A", "X", created=0, updated=500), O("B", "X", created=5, updated=500)]
        res = R.run_unlimited(orders, tape, {"X": M("X", settled=900)}, CUTOFF)
        self.assertEqual(res["all_raw"]["contracts"], 200)
        self.assertEqual(res["all_dedup"]["contracts"], 100)
        rows = {r["order_id"]: r for r in res["rows"]}
        self.assertEqual((rows["A"]["dedup"], rows["B"]["dedup"]), (100, 0))  # earlier order first
        self.assertEqual(res["tickers_overlapping"], 1)

    def test_pending_excluded_from_pnl(self):
        tape = {"X": [P(10, 0.03, 100, "no")], "Y": [P(10, 0.03, 50, "no")]}
        orders = [O("A", "X"), O("B", "Y")]
        mk = {"X": M("X", settled=900), "Y": M("Y", result="", settled=None)}
        res = R.run_unlimited(orders, tape, mk, CUTOFF)
        self.assertEqual(res["all_dedup"]["settled_contracts"], 100)
        self.assertEqual(res["all_dedup"]["pending_contracts"], 50)
        self.assertEqual(res["all_dedup"]["pnl"], 2.0)


class CutoffTests(unittest.TestCase):
    def test_open_order_ends_at_cutoff_and_load_filter(self):
        o = O("A", "X", status="open", created=0, updated=0)
        end, why = R.window_end(o, [o], {"X": M("X")}, CUTOFF)
        self.assertEqual((end, why), (CUTOFF, "open_at_cutoff"))
        tape = {"X": [P(10, 0.03, 10, "no"), P(CUTOFF - T0 + 5, 0.03, 10, "no")]}
        self.assertEqual(sum(q for _, q in R.simulate_order(o, tape["X"], end)), 10)

        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "x.sqlite")
            c = sqlite3.connect(db)
            c.execute("CREATE TABLE orders (order_id TEXT, account_id TEXT, strategy_id TEXT, ticker TEXT, side TEXT,"
                      " order_type TEXT, limit_price REAL, qty_ordered INT, qty_filled INT, queue_ahead_init REAL,"
                      " status TEXT, cancel_reason TEXT, created_utc TEXT, updated_utc TEXT)")
            for oid, cr in (("in", "2026-12-30T22:15:38+00:00"), ("out", "2026-12-30T22:15:40+00:00")):
                c.execute("INSERT INTO orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                          (oid, "acct_v2_2500", "s", "X", "no", "maker", 0.98, 25, 0, 0, "open", None, cr, cr))
            c.commit()
            c.close()
            got = R.load_orders(db, "acct_v2_2500", R.ts(R.CUTOFF_UTC))
            self.assertEqual([g.order_id for g in got], ["in"])

    def test_db_settlement_preferred_and_unsettled_pending(self):
        raw = {"market": {"result": "no", "settlement_ts": "2026-12-29T13:08:41Z", "close_time": "2026-12-29T04:59:00Z",
                          "status": "finalized"}}
        m = R.build_market("X", raw, {"X": R.ts("2026-12-29T13:03:52Z")})
        self.assertEqual(m.settled_source, "paper_db_positions.settled_utc")
        m2 = R.build_market("Y", {"market": {"result": "", "status": "closed"}}, {})
        self.assertIsNone(m2.settled_at)


if __name__ == "__main__":
    unittest.main()
