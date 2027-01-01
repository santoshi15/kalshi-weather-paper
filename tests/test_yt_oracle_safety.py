"""Offline YouTube oracle checks. Browser, market discovery and storage are fakes."""
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest


@pytest.fixture
def pusher(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.setenv("KW_REPO", str(root))
    monkeypatch.setitem(sys.modules, "state_sync", MagicMock())
    monkeypatch.setitem(sys.modules, "playwright.sync_api", MagicMock())
    # Load the script in isolation so no real storage or browser module is needed.
    monkeypatch.setattr(sys, "path", sys.path.copy())
    spec = importlib.util.spec_from_file_location("yt_pusher", root / "ops/yt_oracle_pusher.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


OLD = {"daily_views": {"2026-12-29": 123, "2026-12-30": 456}, "fetched_ts": 50}


@pytest.mark.parametrize("views", [
    {}, None, {"2026-12-30": 100}, {"2026-12-29": 100, "2026-12-30": 0},
    {"2026-12-30": -1, "2026-12-31": 5}, {"2026-12-30": 1, "2026-12-31": "2"},
    {"2026-12-28": 1, "2026-12-29": 2},
])
def test_preserve(pusher, views):
    assert pusher.merge_artist(OLD, {"daily_views": views}, 100) is OLD


def test_challenge(pusher):
    assert pusher.is_challenge({"error": "no_daily_views(st=[],url=artist)"})
    assert pusher.is_challenge({"challenged": True})
    assert not pusher.is_challenge({"error": "mid_not_found"})


def test_refresh_backoff_and_recovery(pusher, tmp_path, monkeypatch):
    p = pusher
    artists = list("abcde")
    now = [1000]
    write = Mock()
    local = tmp_path / "oracle.json"
    launch = Mock(return_value=(Mock(), None, object()))
    fetch = Mock(side_effect=lambda names, mids, pg: {names[0]: {"error": "no_daily_views(st=[])"}})
    monkeypatch.setattr(p.engine_nw, "_launch_yt_browser", launch)
    monkeypatch.setattr(p.engine_nw, "fetch_yt_daily", fetch)
    vars(p).update(BACKOFF=str(tmp_path / "gate.json"), LOCAL_COPY=str(local),
                    time=SimpleNamespace(time=lambda: now[0], sleep=Mock()),
                    active_artists=lambda: artists, build_mids=lambda conn: {},
                    read_blob=lambda *args: {"yt": {"a": OLD}}, write_blob=write, log=Mock())
    assert not p.refresh_once()
    assert launch.call_count == 1 and fetch.call_count == 3
    blob = json.loads(local.read_text())
    assert blob == write.call_args.args[2]
    assert blob["yt"]["a"]["fetched_ts"] == 50
    assert blob["yt"]["a"]["daily_views"] == OLD["daily_views"]
    assert blob["errors"]["d"] == blob["errors"]["e"] == "skipped_after_challenge"
    assert blob["challenge"]["challenged_artists"] == artists[:3]
    assert blob["challenge"]["next_attempt_not_before_ts"] == 2800
    now[0] = 2799
    assert p.refresh_once()
    assert launch.call_count == write.call_count == 1
    now[0] = 2800
    fetch.side_effect = lambda names, mids, pg: {names[0]: OLD}
    assert p.refresh_once()
    assert launch.call_count == 2
    recovered = json.loads(local.read_text())
    assert recovered["yt"]["a"]["fetched_ts"] == 2800
    assert recovered["challenge"]["next_attempt_not_before_ts"] == 0
    assert recovered["challenge"]["consecutive_challenged_refreshes"] == 0


@pytest.mark.parametrize("age,ok", [(10799, True), (10800, True), (10801, False)])
def test_signal_age(pusher, age, ok):
    oracle = pusher.engine_nw.yt_event_oracle({"yt": {"a": OLD}}, "a", None, 1800000000, 50 + age)
    assert oracle["ok"] is ok
