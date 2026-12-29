"""Offline regression tests for paper settlement reviews."""
import hashlib
import io
import json
import runpy
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops import event_emitter as emitter
from runner import run_session


class BatchTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.state = root / "state.json"
        self.stalls = root / "stalls"
        self.now = datetime(2026, 1, 1, 13, tzinfo=timezone.utc)
        self.enterContext(patch.multiple(
            emitter, DB_V2=str(root / "v2"), DB_NW=str(root / "nw"),
            STATE=str(self.state), LOCK=str(root / "lock"), ROOT=str(root)))
        self.enterContext(patch.dict(os.environ, EVENT_EMITTER_STALL_LOG=str(self.stalls)))
        self.enterContext(patch.object(emitter, "log"))
        self.post = self.enterContext(patch.object(emitter, "post", return_value=True))
        for path, series, pnl in [(emitter.DB_V2, "family", "realized_pnl"),
                                  (emitter.DB_NW, "series", "pnl")]:
            db = sqlite3.connect(path)
            db.execute(f"""CREATE TABLE positions(position_id, account_id, status,
                        strategy_id, ticker, {series}, side, qty, {pnl}, settled_utc)""")
            db.close()
        self.emit()
        self.post.assert_not_called()

    def add(self, pos, pnl, account="v2"):
        db = sqlite3.connect(emitter.DB_V2 if account == "v2" else emitter.DB_NW)
        with db:
            db.execute("INSERT INTO positions VALUES (?, ?, 'settled', 's', ?, 'KXRT', 'yes', 1, ?, ?)",
                       (str(pos), f"acct_{account}_2500", str(pos), pnl, self.now.isoformat()))
        db.close()

    def emit(self, seconds=0, dry=False):
        self.now += timedelta(seconds=seconds)
        argv = ["emitter"] + (["--dry-run"] if dry else [])
        with patch.object(sys, "argv", argv), patch.object(emitter, "datetime", wraps=datetime) as clock:
            clock.now.return_value = self.now
            self.assertEqual(emitter.main(), 0)
        return json.loads(self.state.read_text())

    def test_baseline_and_empty(self):
        self.state.unlink()
        self.add(1, 25, "nw")
        self.assertEqual(self.emit()["seen"], ["nw:1"])
        self.emit(21600)
        self.post.assert_not_called()

    def test_window_and_dedup(self):
        self.add(1, -15)
        self.add(1, 25, "nw")
        for i in range(2, 10):
            self.add(i, 0)
        state = self.emit()
        self.assertEqual(state["milestone_sent"], 1)
        self.assertTrue(state["nw_first_settled_sent"])
        self.add(10, 25)
        self.emit(21599)
        self.post.assert_not_called()
        self.assertFalse(self.emit(1)["batch_buffer"])
        body, dry = self.post.call_args.args
        self.assertFalse(dry)
        self.assertEqual(body["event"], "trade_review_batch")
        self.assertEqual((body["count"], body["net_pnl"], body["new_settled_total"]), (11, 35, 11))
        reasons = {t["key"]: set(t["reasons"]) for t in body["trades"]}
        self.assertEqual(reasons["nw:1"], {"win", "first_rt_youtube_settlement", "milestone:1"})
        self.assertEqual(reasons["v2:1"], {"loss", "milestone:1"})
        self.assertEqual(set(body["reasons"]), set.union(*reasons.values()))
        self.emit(21600)
        self.post.assert_called_once()

    def test_retry_and_cap(self):
        for i in range(51):
            self.add(i, i)
        self.emit()
        self.post.return_value = False
        state = self.emit(21600)
        self.assertEqual(state["pending"], [])
        self.assertEqual(len(state["batch_buffer"]["trades"]), 51)
        self.post.return_value = True
        self.assertFalse(self.emit(1)["batch_buffer"])
        self.assertEqual(self.post.call_count, 2)
        body = self.post.call_args.args[0]
        self.assertEqual((body["count"], body["net_pnl"]), (51, sum(range(51))))
        self.assertEqual([t["pnl"] for t in body["trades"]], list(range(50, 0, -1)))

    def test_pending_migration(self):
        self.add(1, 25)
        state = json.loads(self.state.read_text())
        trade = emitter.brief(emitter.load_settled()[0])
        del trade["key"]
        missing = dict(trade, ticker="missing")
        bodies = {"win:v2:1": {"trade": trade},
                  "milestone:1": {"trades": [trade, missing]},
                  "old": {"event": "notable_win", "trade": missing},
                  "stall:x": {"event": "daemon_stalled"}}
        state.update(pending=list(bodies), pending_bodies=bodies, custom=[42], seen=["v2:1"])
        self.state.write_text(json.dumps(state))
        self.post.return_value = False
        state = self.emit()
        self.post.assert_called_once_with(bodies["stall:x"], False)
        self.assertEqual(state["pending"], ["stall:x"])
        self.assertEqual(state["pending_bodies"], {"stall:x": bodies["stall:x"]})
        self.assertEqual(state["custom"], [42])
        trades = state["batch_buffer"]["trades"]
        self.assertEqual(len(trades), 2)
        self.assertIn("v2:1", trades)
        for trade in trades.values():
            self.assertCountEqual(trade["reasons"], ["win", "milestone:1"])

    def test_immediate_first(self):
        self.add(1, 25)
        self.emit()
        self.add(2, -65)
        self.stalls.write_text(f"{self.now.timestamp() + 21600} engine\n" * 2)
        self.emit(21600)
        self.assertEqual([c.args[0]["event"] for c in self.post.call_args_list],
                         ["drawdown_alert", "daemon_stalled", "trade_review_batch"])

    def test_dry_run(self):
        self.add(1, 25)
        self.emit()
        before = self.state.read_bytes()
        self.emit(21600, dry=True)
        self.assertTrue(self.post.call_args.args[1])
        self.assertEqual(before, self.state.read_bytes())


class SyncTests(unittest.TestCase):
    def test_only_filter(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        with patch.dict(sys.modules, psycopg2=MagicMock()):
            sync = runpy.run_path(str(Path(run_session.__file__).with_name("state_sync.py")))
        name = "event_emitter_state.json"
        for _, path, _ in sync["BLOBS"]:
            (root / path).parent.mkdir(exist_ok=True)
            (root / path).write_bytes(b"{}")
        connect = MagicMock()
        cursor = connect.return_value.cursor.return_value.__enter__.return_value
        snapshot = MagicMock(side_effect=AssertionError("unexpected snapshot"))
        self.enterContext(patch.dict(sync["main"].__globals__, ROOT=str(root), connect_pg=connect,
                                     snapshot_sqlite_bytes=snapshot, log=MagicMock()))
        with patch.object(sys, "argv", ["sync", "push", "--only", "bad"]), \
                patch.object(sys, "stderr", io.StringIO()) as err, self.assertRaises(SystemExit):
            sync["main"]()
        self.assertIn("invalid choice", err.getvalue())
        connect.assert_not_called()
        with patch.object(sys, "argv", ["sync", "push", "--only", name]):
            cursor.fetchall.return_value = []
            self.assertEqual(sync["main"](), 0)
            self.assertEqual(cursor.execute.call_count, 2)
            self.assertEqual(cursor.execute.call_args.args[1][0], name)
            cursor.fetchall.return_value = [(name, hashlib.sha256(b"{}").hexdigest())]
            self.assertEqual(sync["main"](), 0)
            self.assertEqual(cursor.execute.call_count, 3)
        snapshot.assert_not_called()

    @patch.object(run_session, "run_step")
    def test_each_cycle(self, step):
        for force in (False, True):
            step.reset_mock()
            run_session.run_sync_cycle(force_state=force)
            calls = step.call_args_list
            self.assertEqual("--force" in calls[1].args[1], force)
            self.assertEqual(calls[-2].args[0], "event_emitter")
            self.assertTrue(calls[-1].args[1][1].endswith("/runner/state_sync.py"))
            self.assertEqual(calls[-1].args[1][2:], ["push", "--only", "event_emitter_state.json"])


if __name__ == "__main__":
    unittest.main()
