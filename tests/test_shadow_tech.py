"""Offline public-market fixtures, in-memory shadow ledger and fake state transport."""

import importlib.util
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from paper_trader_shadow import shadow_tech as sh


def load_local(name, relpath):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().parents[1] / relpath)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


state_sync = load_local("shadow_sync", "runner/state_sync.py")
publish = load_local("shadow_publish", "pages-mirror/publish.py")
TICKER = "KXLLM1-27DEC31-ZAI"


def trade(at, yes=0.8, qty=1):
    return {
        "created_time": sh.utc(at),
        "yes_price_dollars": str(yes),
        "no_price_dollars": str(round(1 - yes, 4)),
        "taker_side": "no",
        "count_fp": str(qty),
    }


class ShadowTests(unittest.TestCase):
    def setUp(self):
        self.clock = patch.object(sh.time, "time", return_value=1000).start()
        self.addCleanup(patch.stopall)
        self.db = sh.connect(":memory:")
        self.addCleanup(self.db.close)
        self.api = Mock()
        self.api.carried = set()
        self.api.fees = {"KXLLM1": {"fee_type": "quadratic", "fee_multiplier": 1}}
        self.m = {
            "series": "KXLLM1",
            "ticker": TICKER,
            "event_ticker": "KXLLM1-27DEC31",
            "close_time": sh.utc(1001 + sh.DAY),
            "status": "active",
            "fee_type": "quadratic",
            "fee_multiplier": 1,
            "expected_expiration_time": sh.utc(500),
        }
        self.api.discover.return_value = [("KXLLM1", {TICKER: self.m})]
        self.api.trade_pages.return_value = [[trade(1001, 0.9), trade(999)]]
        self.api.get.return_value = {
            "orderbook_fp": {
                "yes_dollars": [["0.7", "40"], ["0.8", "8"], ["0.81", "2"]],
                "no_dollars": [["0.18", "1"]],
            }
        }

    @patch.object(sh.time, "sleep")
    def test_retry_then_success(self, sleep):
        api = sh.Public()
        self.addCleanup(api.session.close)
        ok = Mock(status_code=200)
        ok.json.return_value = {"markets": []}
        api.session.get = Mock(side_effect=[
            Mock(status_code=429, headers={"Retry-After": "9"}),
            Mock(status_code=429, headers={"Retry-After": "later"}),
            sh.requests.Timeout(), sh.requests.ConnectionError(),
            Mock(status_code=503, headers={}), Mock(status_code=502, headers={}), ok,
        ])
        self.assertEqual(api.get("markets"), {"markets": []})
        self.assertEqual((api.requests, api.http_429), (7, 2))
        sleep.assert_any_call(9)
        self.assertGreater(api.min_gap, 0.30)

    @patch.object(sh, "SERIES", ["KXLLM1"])
    def test_second_pass_and_carry_forward(self):
        api = sh.Public()
        self.addCleanup(api.session.close)
        api.fees = self.api.fees
        api.get = Mock(side_effect=[
            sh.requests.Timeout(), {"markets": [self.m]},
            sh.requests.Timeout(), sh.requests.Timeout(),
            {"market": dict(self.m, status="finalized")}, {"markets": []},
        ])
        with self.assertLogs(sh.logger):
            first = sh.cycle(self.db, api)
            second = sh.cycle(self.db, api)
        self.assertEqual(first["discovery_failed_series"], [])
        self.assertEqual(second["discovery_failed_series"], [{"series": "KXLLM1", "carried": True}])
        self.assertEqual((second["open_markets"], second["carry_forward"]), (1, 1))
        self.assertEqual(second["missing_series"], [])
        self.assertEqual(self.db.execute("SELECT done FROM markets").fetchone()[0], 1)
        self.assertEqual(sh.cycle(self.db, api)["carry_forward"], 0)

    @patch.object(sh, "SERIES", ["KXLLM1"])
    def test_pending_without_discovery_or_cached_fees(self):
        self.clock.return_value = 1002
        sh.cycle(self.db, self.api)
        self.api.discover.return_value = []
        self.api.fees.clear()
        self.api.get.return_value = {"market": dict(self.m, status="finalized", result="yes")}
        self.api.trade_pages.return_value = [[trade(1003, qty=120)]]
        self.clock.return_value = 1002 + sh.DAY
        snap = sh.cycle(self.db, self.api)
        self.api.get.assert_any_call("markets/" + TICKER)
        self.assertEqual(snap["wins"], 1)
        self.assertEqual(snap["missing_series"], ["KXLLM1"])
        self.assertEqual(snap["discovery_failed_series"], [{"series": "KXLLM1", "carried": False}])

    @patch.object(sh, "SERIES", ["KXLLM1"])
    @patch.object(sh.time, "sleep")
    def test_snapshot_cycle_counts(self, sleep):
        api = sh.Public()
        self.addCleanup(api.session.close)
        api.fees = self.api.fees
        ok = Mock(status_code=200)
        ok.json.return_value = {"markets": []}
        api.session.get = Mock(side_effect=[Mock(status_code=429, headers={}), ok, ok])
        for expected in [(2, 1), (1, 0)]:
            snap = sh.cycle(self.db, api)
            self.assertEqual((snap["requests"], snap["http_429"]), expected)
            self.assertEqual((snap["carry_forward"], snap["discovery_failed_series"]), (0, []))

    def test_band_and_side(self):
        for p, ok in [(0.70, True), (0.95, True), (0.6999, False), (0.9501, False), (0.50, False)]:
            self.assertEqual(sh.favorite(trade(1, p)), ("yes", p, ok))
        self.assertEqual(sh.favorite(trade(1, 0.05)), ("no", 0.95, True))

    def test_anchor_and_mark(self):
        self.assertEqual(sh.reference(self.m), 1001 + sh.DAY)
        self.assertEqual(sh.reference(dict(self.m, expiration_time=sh.utc(900))), 900)
        self.assertEqual(sh.reference(dict(self.m, expiration_time=sh.utc(999999))), 1001 + sh.DAY)
        self.assertEqual(sh.latest_before([trade(i) for i in [2, 4, 3, 1]], 3), trade(2))

    def test_queue(self):
        for v, n in [(2, 0), (10, 0), (11.5, 1.5), (110, 100), (200, 100)]:
            self.assertEqual(sh.filled(v, 10, 100), n)

    def test_fee(self):
        self.assertEqual(sh.fee(0.8, 100, "quadratic", 1), 0)
        self.assertEqual(sh.fee(0.8, 100, "quadratic_with_maker_fees", 1), 0.28)
        self.assertEqual(sh.fee(0.8, 1, "quadratic_with_maker_fees", 2), 0.01)
        self.assertEqual(sh.fee(0.8, 100, "quadratic", 1, False), 1.12)

    def test_series(self):
        self.assertEqual(len(set(sh.SERIES)), 36)
        self.assertTrue(sh.valid("KXLLM1", TICKER))
        for bad in [None, "", "KXLLM1-", "KXLLM11-A", "KXLLM1--A", "KXLLM1-../x", "KXGPT6-A"]:
            self.assertFalse(sh.valid("KXLLM1", bad))

    def test_prospective(self):
        sh.evaluate(self.db, self.api, self.m, 1002, 1003)
        self.assertEqual(self.db.execute("SELECT count(*) FROM evaluations").fetchone()[0], 0)
        self.api.trade_pages.assert_not_called()

    def test_misses(self):
        for i, (reason, page) in enumerate(
            [("missed_late", []), ("out_of_band", [trade(999, 0.6)]), ("no_mark", [trade(1001)])]
        ):
            self.api.trade_pages.return_value = [page]
            sh.evaluate(
                self.db, self.api, dict(self.m, ticker=TICKER + str(i)), 1000, 5000 if not i else 1002
            )
            self.assertEqual(
                self.db.execute("SELECT reason FROM evaluations ORDER BY rowid DESC").fetchone()[0],
                reason,
            )

    def test_cycle_touch_and_settlement(self):
        snap = sh.cycle(self.db, self.api)
        self.assertEqual(snap["next_cutoffs"][0]["ticker"], TICKER)
        self.clock.return_value = 1002
        snap = sh.cycle(self.db, self.api)
        self.assertEqual(snap["signals_logged"], 1)
        s = json.loads(self.db.execute("SELECT data FROM signals").fetchone()[0])
        self.assertEqual((s["queue_ahead"], s["depth_at_price"], s["qty_100usd"]), (10, 8, 125))
        end = 1001 + 86400 - 21600
        page = [
            trade(1001, 0.79, 99),
            trade(end + 1, 0.8, 2),
            trade(1002, 0.81),
            dict(trade(1003), is_block_trade=True),
            dict(trade(1004), taker_side="yes"),
        ]
        self.api.trade_pages.return_value = [page]
        self.api.get.return_value["orderbook_fp"]["yes_dollars"] = [["0.7", "2"]]
        self.clock.return_value = end + 2
        snap = sh.cycle(self.db, self.api)
        self.assertEqual(snap["touch_proxy"], 0)
        self.assertEqual(snap["recent_signals"][0]["filled_100"], 91)
        self.assertEqual(
            self.db.execute("SELECT below_bid_limit,inferred_cancels FROM observations").fetchone(),
            (1, 6),
        )
        page.append(trade(end))
        self.api.discover.return_value = [("KXLLM1", {})]
        self.api.get.return_value = {
            "market": dict(self.m, status="finalized", result="yes", close_time=sh.utc(end + 5))
        }
        self.clock.return_value = end + 10
        snap = sh.cycle(self.db, self.api)
        self.assertEqual((snap["evaluations"], snap["wins"], snap["touch_proxy"]), (1, 1, 1))
        self.assertEqual((snap["net_100"], snap["net_100usd"]), (18.4, 18.4))
        self.assertEqual(snap["fill_rate"], 1)
        self.assertTrue(json.loads(self.db.execute("SELECT data FROM markets").fetchone()[0])["changes"])

    def test_no_side_loss_and_fee(self):
        self.m["fee_type"] = "quadratic_with_maker_fees"
        self.api.trade_pages.return_value = [[trade(999, 0.2)]]
        self.api.get.return_value["orderbook_fp"] = {"yes_dollars": [], "no_dollars": []}
        self.clock.return_value = 1002
        sh.cycle(self.db, self.api)
        self.api.trade_pages.return_value = [[dict(trade(1003, 0.2, 130), taker_side="yes")]]
        self.m.update(status="settled", result="yes", settlement_value_dollars="1.0000")
        snap = sh.cycle(self.db, self.api)
        self.assertEqual((snap["losses"], snap["net_100"], snap["net_100usd"]), (1, -80.28, -100.35))

    def test_crossed(self):
        self.api.get.return_value["orderbook_fp"]["no_dollars"] = [["0.20", "5"]]
        self.clock.return_value = 1002
        sh.cycle(self.db, self.api)
        self.api.trade_pages.return_value = [[trade(1002, 0.8, 200)]]
        snap = sh.cycle(self.db, self.api)
        self.assertTrue(snap["recent_signals"][0]["would_cross"])
        self.assertEqual((snap["touch_proxy"], snap["would_have_filled"]), (1, 0))

    def test_publish(self):
        with tempfile.TemporaryDirectory() as root:
            src = Path(root) / "live.json"
            dst = Path(root) / "snapshot_shadow.json"
            with patch.multiple(publish, HERE=root, SRC_SHADOW=src):
                self.assertEqual(publish.sync_shadow(), (False, "missing"))
                snap = sh.cycle(self.db, self.api)
                src.write_text(json.dumps(snap))
                self.assertTrue(publish.sync_shadow()[0])
                src.write_text("{}")
                publish.sync_shadow()
                src.unlink()
                publish.sync_shadow()
                self.assertEqual(json.loads(dst.read_text()), snap)

    def test_state_and_wal(self):
        name = "paper_trading_shadow.sqlite"
        self.assertIn((name, "paper_trader_shadow/" + name, "sqlite"), state_sync.BLOBS)
        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(state_sync, "ROOT", root),
            patch.object(state_sync, "connect_pg") as connect,
        ):
            connect.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = []
            self.assertEqual(state_sync.cmd_pull(), 0)
            self.assertEqual(state_sync.cmd_push(only=name), 0)
            path = Path(root) / name
            db = sh.connect(path)
            try:
                self.assertTrue(Path(str(path) + "-wal").stat().st_size)
                copy = Path(root) / "backup.sqlite"
                copy.write_bytes(state_sync.snapshot_sqlite_bytes(str(path)))
                saved = sqlite3.connect(copy)
                self.assertEqual(saved.execute("SELECT * FROM meta").fetchone()[0], sh.utc(1000))
                saved.close()
            finally:
                db.close()
