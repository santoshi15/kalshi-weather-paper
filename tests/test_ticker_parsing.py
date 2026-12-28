#!/usr/bin/env python3
r"""Pre-run fail-closed regression test gate for Kalshi Weather v2.1.

Covers:
1. Real Kalshi ticker target-date parsing across KXHIGH*, KXLOW*, KXRAIN, KXTEMP*
2. Fail-closed None return on malformed/invalid tickers (NEVER falls back to close_time/today)
3. Direct regression check against unescaped _DATE_RE (d{2} vs \d{2})
4. Weather v2.1 strategy guards (S9 disabled, SDF/LEX Midwest cluster, same_day_only,
   require_live_obs, max_edge_cents=15c, max_positions_per_region=2, no 7.5% rain floor,
   trace/wetter/disabled order cancellation).
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from paper_trader.paper_broker import OrderBookSnapshot
from paper_trader_v2.broker_v2 import PaperBrokerV2
from paper_trader_v2.engine_v2 import (
    STRATEGY_PRIORITY,
    WeatherIntelCacheV2,
    _DATE_RE,
    evaluate_strategy_candidate_v2,
    parse_target_date,
)
from paper_trader_v2.stations_v2 import STATIONS_V2, get_station_region_v2, resolve_station_v2
from paper_trader_v2.strategies_v2_frozen import ENGINE_VERSION_V2, FROZEN_STRATEGIES_V2
from weather_engine.obs import DayObsSummary


def _make_obs(
    code: str,
    target_date: dt.date,
    n_obs: int = 8,
    temp_f: float = 42.0,
    has_meas: bool = False,
    has_trace: bool = False,
) -> DayObsSummary:
    return DayObsSummary(
        station_code=code,
        target_date=target_date,
        as_of_utc=dt.datetime(target_date.year, target_date.month, target_date.day, 18, 0, tzinfo=dt.timezone.utc),
        n_obs=n_obs,
        latest_obs_utc=dt.datetime(target_date.year, target_date.month, target_date.day, 17, 53, tzinfo=dt.timezone.utc),
        latest_temp_f=temp_f,
        hourly_exact_max_f=temp_f + 3.0,
        hourly_exact_min_f=temp_f - 3.0,
        tgroup_max_f=temp_f + 3.0,
        tgroup_min_f=temp_f - 3.0,
        precip_1h_sum_in=0.05 if has_meas else 0.0,
        precip_36h_max_in=0.05 if has_meas else 0.0,
        has_measurable_precip=has_meas,
        has_trace_precip=has_trace,
    )


class TestFailClosedTickerParsing(unittest.TestCase):
    def test_regex_has_escaped_digits(self):
        self.assertIn(r"\d{2}", _DATE_RE.pattern)
        self.assertNotIn("-(d{2})", _DATE_RE.pattern)

    def test_real_kalshi_tickers_all_weather_series(self):
        # Crucially pass a +1-day UTC close_time_iso to prove ticker date wins and never shifts
        next_day_close = "2026-12-29T04:59:00Z"
        cases = [
            # KXHIGH*
            ("KXHIGHNY-26DEC28-T45", dt.date(2026, 12, 28)),
            ("KXHIGHCHI-26DEC28-B34.5", dt.date(2026, 12, 28)),
            ("KXHIGHMIA-26JAN05-T78", dt.date(2026, 1, 5)),
            ("KXHIGHAUS-26JUL14-B99.5", dt.date(2026, 7, 14)),
            ("KXHIGHLAX-26FEB28-T68", dt.date(2026, 2, 28)),
            # KXLOW*
            ("KXLOWTNYC-26DEC28-T31", dt.date(2026, 12, 28)),
            ("KXLOWTCHI-26DEC28-B20.5", dt.date(2026, 12, 28)),
            ("KXLOWTMIA-26DEC27-T62", dt.date(2026, 12, 27)),
            ("KXLOWTDEN-26MAR01-B15.5", dt.date(2026, 3, 1)),
            ("KXLOWTLAX-26NOV30-T50", dt.date(2026, 11, 30)),
            # KXRAIN
            ("KXRAIN-26DEC28-CMH", dt.date(2026, 12, 28)),
            ("KXRAIN-26DEC27-SDF", dt.date(2026, 12, 27)),
            ("KXRAIN-26DEC28-NYC", dt.date(2026, 12, 28)),
            ("KXRAIN-26DEC28-SLC", dt.date(2026, 12, 28)),
            # KXTEMP*
            ("KXTEMP-26DEC28-NYC-T40", dt.date(2026, 12, 28)),
            ("KXTEMP-26DEC28H15-CHI-B30.5", dt.date(2026, 12, 28)),
            ("KXTEMPNY-26DEC2814-T42", dt.date(2026, 12, 28)),
            # lowercase robustness
            ("kxrain-26dec28-ord", dt.date(2026, 12, 28)),
        ]
        for ticker, expected in cases:
            with self.subTest(ticker=ticker):
                parsed = parse_target_date(ticker, next_day_close)
                self.assertEqual(parsed, expected)

    def test_malformed_tickers_fail_closed_none(self):
        # Even when close_time_iso is provided, malformed tickers MUST return None
        valid_close = "2026-12-29T04:59:00Z"
        bad_tickers = [
            "",
            "KXRAIN-NYC",
            "KXRAIN-BADDATE-NYC",
            "KXHIGHNY-26FEB30-T45",   # invalid calendar date
            "KXHIGHNY-26XYZ15-T45",   # invalid month
            "KXHIGHNY-26DEC00-T45",   # day 00
            "KXHIGHNY-26DEC32-T45",   # day 32
            "KXRAIN-2026DEC28-NYC",   # 4-digit year not matching -YYMMMDD
            "RANDOM_NON_WEATHER",
            None,
        ]
        for ticker in bad_tickers:
            with self.subTest(ticker=ticker):
                self.assertIsNone(parse_target_date(ticker, valid_close))  # type: ignore[arg-type]


class TestWeatherV21Guards(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False)
        self.tmp.close()
        self.broker = PaperBrokerV2(self.tmp.name)

    def tearDown(self):
        self.broker.close()
        for ext in ("", "-wal", "-shm"):
            p = self.tmp.name + ext
            if os.path.exists(p):
                os.unlink(p)

    def test_version_and_s9_disabled(self):
        self.assertEqual(ENGINE_VERSION_V2, "v2.1")
        for sid in FROZEN_STRATEGIES_V2:
            self.assertFalse(sid.startswith("S9_"), f"S9 must be disabled in v2.1: {sid}")
        for sid in STRATEGY_PRIORITY:
            self.assertFalse(sid.startswith("S9_"), f"S9 must not be in STRATEGY_PRIORITY: {sid}")
            self.assertIn(sid, FROZEN_STRATEGIES_V2)

    def test_ohio_valley_synoptic_cluster_regions(self):
        self.assertEqual(get_station_region_v2("SDF"), "Midwest")
        self.assertEqual(get_station_region_v2("LEX"), "Midwest")
        self.assertEqual(get_station_region_v2("CMH"), "Midwest")
        self.assertEqual(get_station_region_v2("CLE"), "Midwest")
        self.assertEqual(get_station_region_v2("DTW"), "Midwest")
        self.assertIsNotNone(resolve_station_v2("KXRAIN", "KXRAIN", "KXRAIN-26DEC28-SDF"))

    def test_s1_same_day_live_obs_trace_and_max_edge_guards(self):
        s1 = FROZEN_STRATEGIES_V2["S1_KXRAIN_MKR_NO_70_94_v2.1"]
        st = STATIONS_V2["CMH"]
        tdate = dt.date(2026, 12, 28)
        book = OrderBookSnapshot(
            ticker="KXRAIN-26DEC28-CMH",
            yes_bids=[(0.15, 200.0)],
            no_bids=[(0.84, 200.0)],
        )
        mkt = {
            "ticker": "KXRAIN-26DEC28-CMH",
            "_family": "KXRAIN",
            "_station": st,
            "_hrs_to_close": 12.0,
            "_target_date": tdate,
        }

        # 1. Pre-day (Dec 28 03:00 UTC = Dec 27 22:00 EST -> lst_hour_now = -2.0) -> PRE_DAY_BANNED
        pre_day_utc = dt.datetime(2026, 12, 28, 3, 0, tzinfo=dt.timezone.utc)
        res = evaluate_strategy_candidate_v2(
            s1, mkt, book, 0.05, "Pre-day", pre_day_utc, False, _make_obs("CMH", tdate)
        )
        self.assertEqual(res[0][5], "PRE_DAY_BANNED")

        # 2. Same-day (Dec 28 15:00 UTC = 10:00 EST) with NO live obs -> NO_LIVE_OBS
        same_day_utc = dt.datetime(2026, 12, 28, 15, 0, tzinfo=dt.timezone.utc)
        res_no_obs = evaluate_strategy_candidate_v2(
            s1, mkt, book, 0.05, "No ASOS obs", same_day_utc, False, None
        )
        self.assertEqual(res_no_obs[0][5], "NO_LIVE_OBS")

        # 3. Same-day with ASOS trace precip -> ASOS_TRACE_PRECIP
        res_trace = evaluate_strategy_candidate_v2(
            s1, mkt, book, 0.05, "ASOS Trace", same_day_utc, False, _make_obs("CMH", tdate, has_trace=True)
        )
        self.assertEqual(res_trace[0][5], "ASOS_TRACE_PRECIP")

        # 4. Same-day with model-vs-market disagreement > 15c (fair_no=0.99 vs bid=0.80 -> 19c) -> EDGE_GT_MAX_DISAGREEMENT
        book_wide = OrderBookSnapshot(
            ticker="KXRAIN-26DEC28-CMH",
            yes_bids=[(0.19, 200.0)],
            no_bids=[(0.80, 200.0)],
        )
        res_edge = evaluate_strategy_candidate_v2(
            s1, mkt, book_wide, 0.01, "ASOS Dry", same_day_utc, False, _make_obs("CMH", tdate)
        )
        self.assertEqual(res_edge[0][5], "EDGE_GT_MAX_DISAGREEMENT")

        # 5. Valid same-day dry obs with edge 11c (fair_no=0.95 vs bid=0.84) -> PASS (reject_reason=None)
        res_ok = evaluate_strategy_candidate_v2(
            s1, mkt, book, 0.05, "ASOS Dry", same_day_utc, False, _make_obs("CMH", tdate)
        )
        self.assertIsNone(res_ok[0][5])
        self.assertEqual(res_ok[0][1], "DRY_NO")

    def test_broker_max_positions_per_region_and_cancellations(self):
        s1 = FROZEN_STRATEGIES_V2["S1_KXRAIN_MKR_NO_70_94_v2.1"]
        book = OrderBookSnapshot(
            ticker="KXRAIN-26DEC28-CMH",
            yes_bids=[(0.15, 200.0)],
            no_bids=[(0.84, 200.0)],
        )
        # Place 2 Midwest orders (CMH, SDF) -> allowed
        for city in ("CMH", "SDF"):
            tkr = f"KXRAIN-26DEC28-{city}"
            qty, rej = self.broker.compute_order_qty_v2(
                "acct_v2_2500", s1, tkr, 0.84, "Midwest", "KXRAIN-26DEC28", 200.0, 100.0
            )
            self.assertIsNone(rej)
            self.assertGreaterEqual(qty, 5)
            self.broker.place_maker_order(
                "acct_v2_2500", s1, tkr, "KXRAIN-26DEC28", city, "no", 0.84, qty, book, 0.0, 0.94, "ASOS Dry", "DRY_NO"
            )

        # 3rd Midwest city (CLE) must be blocked by max_positions_per_region=2
        qty3, rej3 = self.broker.compute_order_qty_v2(
            "acct_v2_2500", s1, "KXRAIN-26DEC28-CLE", 0.84, "Midwest", "KXRAIN-26DEC28", 200.0, 100.0
        )
        self.assertEqual(qty3, 0)
        self.assertEqual(rej3, "REGION_MAX_POSITIONS_EXCEEDED")

        # Trace precip must cancel resting NO order on CMH
        c_trace = self.broker.cancel_stale_or_invalid_orders(
            ticker="KXRAIN-26DEC28-CMH",
            book=book,
            current_fair_yes=0.08,
            station_stale=False,
            asos_has_precip=False,
            asos_has_trace=True,
        )
        self.assertEqual(c_trace, 1)

        # Wetter forecast (rain_p >= 0.30) must cancel resting NO order on SDF
        c_wet = self.broker.cancel_stale_or_invalid_orders(
            ticker="KXRAIN-26DEC28-SDF",
            book=book,
            current_fair_yes=0.35,
            station_stale=False,
            asos_has_precip=False,
            asos_has_trace=False,
        )
        self.assertEqual(c_wet, 1)

    def test_rain_model_has_no_75_floor(self):
        cache = WeatherIntelCacheV2(self.broker)
        tdate = dt.date(2026, 12, 28)
        # 24 UTC hours covering Dec 28 LST for CMH (UTC-5 -> 05:00Z to next day 05:00Z)
        times = [
            (dt.datetime(2026, 12, 28, 5, 0) + dt.timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M")
            for h in range(24)
        ]
        hourly = {"time": times}
        from weather_engine.fair_value import LIVE_MODELS
        for m in LIVE_MODELS:
            hourly[f"temperature_2m_{m}"] = [40.0] * 24
            hourly[f"precipitation_{m}"] = [0.0] * 24
            hourly[f"precipitation_probability_{m}"] = [0.0] * 24
        cache.fcst_cache["CMH"] = {"hourly": hourly}
        _, _, fcst_rain = cache.extract_daily_forecast("CMH", tdate)
        self.assertIsNotNone(fcst_rain)
        self.assertLess(fcst_rain, 0.02, f"Dry forecast should not be floored at 7.5%: got {fcst_rain}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
