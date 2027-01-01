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
    now = [ct(p, 16)]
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
    assert launch.call_count == 1 and fetch.call_count == 1
    blob = json.loads(local.read_text())
    assert blob == write.call_args.args[2]
    assert blob["yt"]["a"]["fetched_ts"] == 50
    assert blob["yt"]["a"]["daily_views"] == OLD["daily_views"]
    assert blob["errors"]["d"] == blob["errors"]["e"] == "skipped_after_challenge"
    assert blob["challenge"]["challenged_artists"] == artists[:1]
    for i, delay in enumerate([1800, 3600, 7200, 14400, 14400], 1):
        deadline = now[0] + delay
        assert json.loads(local.read_text())["challenge"]["next_attempt_not_before_ts"] == deadline
        now[0] = deadline - 1
        assert p.refresh_once()
        assert launch.call_count == write.call_count == i
        now[0] = deadline
        if i < 5:
            assert not p.refresh_once()
    fetch.side_effect = lambda names, mids, pg: {names[0]: OLD}
    assert p.refresh_once()
    assert launch.call_count == 6
    assert len(p.time.sleep.call_args_list) == 4
    assert all(60 <= c.args[0] <= 120 for c in p.time.sleep.call_args_list)
    recovered = json.loads(local.read_text())
    assert recovered["yt"]["a"]["fetched_ts"] == now[0]
    assert recovered["challenge"]["next_attempt_not_before_ts"] == 0
    assert recovered["challenge"]["consecutive_challenged_refreshes"] == 0


def ct(p, hour, day=1):
    return p.dt.datetime(2027, 1, day, hour, 5, tzinfo=p.engine_nw.CT).timestamp()


@pytest.mark.parametrize("hour,day,ok", [(11, 1, True), (12, 1, True), (11, 2, True), (12, 2, False)])
def test_signal_age(pusher, hour, day, ok):
    now = ct(pusher, hour, day)
    rec = dict(OLD, fetched_ts=50 if ok else now)
    oracle = pusher.engine_nw.yt_event_oracle({"yt": {"a": rec}}, "a", None, 1800000000, now)
    assert oracle["ok"] is ok


def test_slots(pusher, tmp_path, monkeypatch):
    p = pusher
    now = [ct(p, 9)]
    local = tmp_path / "oracle.json"
    active = Mock(return_value=["a"])
    fetch = Mock(return_value={"a": {"daily_views": {**OLD["daily_views"], "2026-12-31": 10}}})
    vars(p).update(BACKOFF=str(tmp_path / "gate.json"), LOCAL_COPY=str(local),
                   time=SimpleNamespace(time=lambda: now[0]), active_artists=active,
                   fetch_results=fetch, build_mids=lambda conn: {}, write_blob=Mock(), log=Mock(),
                   read_blob=lambda *args: json.loads(local.read_text()) if local.exists() else {"yt": {"a": dict(OLD)}})
    assert p.refresh_once()
    active.assert_not_called()
    for hour in [10, 10, 16, 20]:
        now[0] = ct(p, hour)
        assert p.refresh_once()
        assert fetch.call_count == int(hour >= 16)
    assert active.call_count == 3
    blob = json.loads(local.read_text())
    assert blob["artists_current"] == 1
    assert blob["yt"]["a"]["latest_published_date"] == blob["expected_published_day"] == "2026-12-31"
    monkeypatch.setenv("YT_PULL_SLOTS_CT", "09:00")
    assert p.due_slot(ct(p, 9), {})


def test_profile(pusher, monkeypatch, tmp_path):
    profile = str(tmp_path / "profile")
    monkeypatch.setenv("YT_BROWSER_PROFILE_DIR", profile)
    chromium = sys.modules["playwright.sync_api"].sync_playwright.return_value.__enter__.return_value.chromium
    monkeypatch.setattr(pusher.engine_nw, "fetch_yt_daily", Mock(return_value={"a": OLD}))
    assert pusher.fetch_results(["a"], {}, []) == {"a": OLD}
    chromium.launch_persistent_context.assert_called_once_with(user_data_dir=profile, channel="chrome", headless=False)
    chromium.launch_persistent_context.return_value.close.assert_called_once()
    assert Path(profile).is_dir()
