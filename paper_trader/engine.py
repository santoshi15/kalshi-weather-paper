#!/usr/bin/env python3
"""
Continuous Live Paper-Trading Engine for Kalshi Weather Markets.

STRICTLY READ-ONLY KALSHI PUBLIC GET API + LOCAL SQLITE PAPER EXECUTION.
NEVER places, modifies, or cancels any real Kalshi order.
"""
from __future__ import annotations

import collections
import datetime as dt
import json
import logging
import math
import os
import random
import re
import signal
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

# Ensure /workspace/kalshi-weather is on sys.path for weather_engine imports
ROOT_DIR = "/workspace/kalshi-weather"
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from weather_engine.fair_value import (
    LIVE_MODELS,
    TempForecastDist,
    condition_high_intraday,
    condition_low_intraday,
    condition_rain_intraday,
    fetch_live_forecasts,
)
from weather_engine.obs import DayObsSummary, get_live_day_summary
from weather_engine.stations import (
    RAIN_SUFFIX_TO_STATION,
    SERIES_TO_STATION,
    STATIONS,
    StationMeta,
    lst_day_window_utc,
)

from paper_trader.paper_broker import (
    OrderBookSnapshot,
    PaperBroker,
    TradePrint,
    utc_now_iso,
)
from paper_trader.strategies_frozen import (
    FROZEN_STRATEGIES,
    PAPER_ACCOUNTS,
    StrategyConfig,
    get_station_region,
    kalshi_taker_fee,
)

BASE_API = "https://api.elections.kalshi.com/trade-api/v2"
PAPER_DIR = os.path.join(ROOT_DIR, "paper_trader")
DB_PATH = os.path.join(PAPER_DIR, "paper_trading.sqlite")
PID_PATH = os.path.join(PAPER_DIR, "paper_trader.pid")
LOG_PATH = os.path.join(PAPER_DIR, "paper_trader.log")

POLL_INTERVAL_SEC = 60.0
WEATHER_REFRESH_SEC = 360.0
STALE_OBS_MAX_MIN = 90.0
MAX_WORKERS = 4

TARGET_SERIES: Dict[str, List[str]] = {
    "KXHIGH": [
        "KXHIGHNY", "KXHIGHLAX", "KXHIGHMIA", "KXHIGHCHI", "KXHIGHTSFO",
        "KXHIGHAUS", "KXHIGHDEN", "KXHIGHTATL", "KXHIGHPHIL", "KXHIGHTDAL",
        "KXHIGHTPHX", "KXHIGHTSEA", "KXHIGHTMIN", "KXHIGHTHOU", "KXHIGHTBOS",
        "KXHIGHTDC", "KXHIGHTOKC", "KXHIGHTLV",
    ],
    "KXLOW": [
        "KXLOWTNYC", "KXLOWTLAX", "KXLOWTMIA", "KXLOWTCHI", "KXLOWTDEN",
        "KXLOWTATL", "KXLOWTPHIL", "KXLOWTDAL", "KXLOWTAUS", "KXLOWTSFO",
    ],
    "KXRAIN": ["KXRAIN", "KXRAINWKND"],
    "KXTEMP": ["KXTEMPNYCHS", "KXTEMPMIAH", "KXTEMPLAXHS", "KXTEMPCHIH"],
}

os.makedirs(PAPER_DIR, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_PATH), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("paper_trader")

RUNNING = True


def _handle_sig(signum, frame):
    global RUNNING
    log.info("Received signal %s, shutting down cleanly...", signum)
    RUNNING = False


signal.signal(signal.SIGTERM, _handle_sig)
signal.signal(signal.SIGINT, _handle_sig)

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}
DATE_RE = re.compile(r"-(d{2})([A-Z]{3})(d{2})")


def parse_target_date(ticker: str) -> Optional[dt.date]:
    m = DATE_RE.search(ticker.upper())
    if not m:
        return None
    yy, mon, dd = int(m.group(1)), MONTH_MAP.get(m.group(2)), int(m.group(3))
    if not mon:
        return None
    try:
        return dt.date(2000 + yy, mon, dd)
    except ValueError:
        return None


def fval(x: Any) -> Optional[float]:
    if x is None:
        return None
    try:
        return float(x)
    except Exception:
        return None


def resolve_station(family: str, series: str, ticker: str) -> Optional[StationMeta]:
    if series in SERIES_TO_STATION:
        return SERIES_TO_STATION[series]
    # For KXRAIN-26DEC21-NYC or similar, check suffix
    parts = ticker.upper().split("-")
    for p in reversed(parts):
        if p in RAIN_SUFFIX_TO_STATION:
            return RAIN_SUFFIX_TO_STATION[p]
        if p in STATIONS:
            return STATIONS[p]
    # Fallback prefix match for KXTEMP series
    for st in STATIONS.values():
        if st.kxtemp_series and series.upper().startswith(st.kxtemp_series[:8]):
            return st
    return None


class ReadOnlyKalshiClient:
    """Strictly READ-ONLY GET client for public Kalshi v2 market data."""

    def __init__(self):
        self.hits_429 = 0
        self.errors = 0

    def get(self, path: str, params: Optional[dict] = None, tries: int = 4) -> Optional[dict]:
        url = BASE_API + path
        if params:
            q = {k: v for k, v in params.items() if v is not None}
            if q:
                url += "?" + urllib.parse.urlencode(q)
        for attempt in range(tries):
            try:
                req = urllib.request.Request(
                    url,
                    method="GET",
                    headers={"User-Agent": "kalshi-weather-paper-trader/1.0 (read-only)"},
                )
                with urllib.request.urlopen(req, timeout=18) as resp:
                    return json.loads(resp.read())
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    return None
                if e.code == 429:
                    self.hits_429 += 1
                    time.sleep(min(20.0, (1.7 ** attempt) + random.uniform(0.3, 1.0)))
                    continue
                if 500 <= e.code < 600:
                    time.sleep(min(15.0, (1.5 ** attempt) + random.uniform(0.2, 0.8)))
                    continue
                self.errors += 1
                return None
            except Exception:
                time.sleep(min(10.0, (1.4 ** attempt) + random.uniform(0.2, 0.6)))
        self.errors += 1
        return None


class WeatherIntelCache:
    """Caches live ASOS/METAR observations and multi-model Open-Meteo forecasts."""

    def __init__(self, broker: PaperBroker):
        self.broker = broker
        self.obs_cache: Dict[Tuple[str, dt.date], DayObsSummary] = {}
        self.fcst_cache: Dict[str, dict] = {}
        self.last_refresh_ts: float = 0.0
        self.stale_map: Dict[str, Tuple[bool, float]] = {}  # station_code -> (is_stale, age_min)

    def refresh_if_due(self, station_dates: List[Tuple[str, dt.date]], force: bool = False) -> int:
        now_ep = time.time()
        if not force and (now_ep - self.last_refresh_ts) < WEATHER_REFRESH_SEC:
            return sum(1 for st_stale, _ in self.stale_map.values() if st_stale)

        now_utc = dt.datetime.now(dt.timezone.utc)
        unique_stations = sorted(set(sc for sc, _ in station_dates))
        # Always include each station's current LST date so station liveness is checked
        # against live METARs even when active markets are all for tomorrow's date.
        all_pairs = set(station_dates)
        for sc in unique_stations:
            st = STATIONS.get(sc)
            if st is not None:
                today_lst = (now_utc + dt.timedelta(hours=st.std_utc_offset)).date()
                all_pairs.add((sc, today_lst))
        unique_pairs = sorted(all_pairs)

        def _fetch_fcst(sc: str):
            st = STATIONS.get(sc)
            if not st:
                return sc, None
            try:
                return sc, fetch_live_forecasts(st)
            except Exception as e:
                log.warning("Forecast fetch failed for %s: %s", sc, e)
                return sc, None

        def _fetch_obs(pair: Tuple[str, dt.date]):
            sc, d = pair
            try:
                return pair, get_live_day_summary(sc, d)
            except Exception as e:
                log.warning("METAR obs fetch failed for %s %s: %s", sc, d, e)
                return pair, None

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for sc, fdata in ex.map(_fetch_fcst, unique_stations):
                if fdata:
                    self.fcst_cache[sc] = fdata
            for pair, summary in ex.map(_fetch_obs, unique_pairs):
                if summary is not None:
                    self.obs_cache[pair] = summary

        # Persist to SQLite weather_cache and update stale_map
        stale_count = 0
        seen_station_stale: Dict[str, Tuple[bool, float]] = {}
        for sc, d in unique_pairs:
            summ = self.obs_cache.get((sc, d))
            fcst_high, fcst_low, fcst_rain = self.extract_daily_forecast(sc, d)
            age_min = 999.0
            latest_iso = None
            is_stale = True
            if summ and summ.latest_obs_utc is not None:
                age_min = max(0.0, (now_utc - summ.latest_obs_utc).total_seconds() / 60.0)
                latest_iso = summ.latest_obs_utc.isoformat()
                is_stale = age_min > STALE_OBS_MAX_MIN

            # Track freshness per station (use today's obs or freshest date)
            prev = seen_station_stale.get(sc)
            if prev is None or age_min < prev[1]:
                seen_station_stale[sc] = (is_stale, age_min)

            self.broker.conn.execute(
                """
                INSERT INTO weather_cache
                (station_code, target_date, updated_utc, latest_obs_utc, obs_age_min, stale,
                 n_obs, latest_temp_f, tgroup_max_f, tgroup_min_f, best_max_f, best_min_f,
                 has_measurable_precip, has_trace_precip, precip_1h_sum_in,
                 fcst_high_f, fcst_low_f, fcst_rain_prob, summary_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(station_code, target_date) DO UPDATE SET
                 updated_utc=excluded.updated_utc,
                 latest_obs_utc=excluded.latest_obs_utc,
                 obs_age_min=excluded.obs_age_min,
                 stale=excluded.stale,
                 n_obs=excluded.n_obs,
                 latest_temp_f=excluded.latest_temp_f,
                 tgroup_max_f=excluded.tgroup_max_f,
                 tgroup_min_f=excluded.tgroup_min_f,
                 best_max_f=excluded.best_max_f,
                 best_min_f=excluded.best_min_f,
                 has_measurable_precip=excluded.has_measurable_precip,
                 has_trace_precip=excluded.has_trace_precip,
                 precip_1h_sum_in=excluded.precip_1h_sum_in,
                 fcst_high_f=excluded.fcst_high_f,
                 fcst_low_f=excluded.fcst_low_f,
                 fcst_rain_prob=excluded.fcst_rain_prob,
                 summary_json=excluded.summary_json
                """,
                (
                    sc,
                    d.isoformat(),
                    utc_now_iso(),
                    latest_iso,
                    round(age_min, 1),
                    1 if is_stale else 0,
                    summ.n_obs if summ else 0,
                    summ.latest_temp_f if summ else None,
                    summ.tgroup_max_f if summ else None,
                    summ.tgroup_min_f if summ else None,
                    summ.best_max_f if summ else None,
                    summ.best_min_f if summ else None,
                    1 if (summ and summ.has_measurable_precip) else 0,
                    1 if (summ and summ.has_trace_precip) else 0,
                    round(summ.precip_1h_sum_in, 3) if summ else 0.0,
                    fcst_high,
                    fcst_low,
                    fcst_rain,
                    json.dumps({"station": sc, "date": d.isoformat()}),
                ),
            )

        self.broker.conn.commit()
        self.stale_map = seen_station_stale
        self.last_refresh_ts = now_ep
        stale_count = sum(1 for is_st, _ in self.stale_map.values() if is_st)
        log.info(
            "Weather cache refreshed: %d stations, %d station-days, %d stale (>%.0fm)",
            len(unique_stations), len(unique_pairs), stale_count, STALE_OBS_MAX_MIN,
        )
        return stale_count

    def is_station_stale(self, station_code: str) -> Tuple[bool, float]:
        return self.stale_map.get(station_code, (True, 999.0))

    def extract_daily_forecast(
        self, station_code: str, target_date: dt.date
    ) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        """Extract multi-model consensus high, low, and rain probability for LST target_date."""
        fdata = self.fcst_cache.get(station_code)
        st = STATIONS.get(station_code)
        if not fdata or not st:
            return None, None, None
        hourly = fdata.get("hourly") or {}
        times = hourly.get("time") or []
        if not times:
            return None, None, None

        day_start, day_end = lst_day_window_utc(st, target_date)
        highs: List[float] = []
        lows: List[float] = []
        rain_votes: List[float] = []

        for model in LIVE_MODELS:
            t_key = f"temperature_2m_{model}"
            p_key = f"precipitation_{model}"
            t_arr = hourly.get(t_key)
            p_arr = hourly.get(p_key)
            if not t_arr:
                continue
            day_temps = []
            day_prcp = 0.0
            for idx, ts_str in enumerate(times):
                try:
                    t_utc = dt.datetime.fromisoformat(ts_str).replace(tzinfo=dt.timezone.utc)
                except Exception:
                    continue
                if day_start <= t_utc < day_end:
                    if idx < len(t_arr) and t_arr[idx] is not None:
                        day_temps.append(float(t_arr[idx]))
                    if p_arr and idx < len(p_arr) and p_arr[idx] is not None:
                        day_prcp += float(p_arr[idx])
            if day_temps:
                highs.append(max(day_temps))
                lows.append(min(day_temps))
            if p_arr:
                rain_votes.append(1.0 if day_prcp >= 0.01 else 0.0)

        fcst_high = round(sum(highs) / len(highs), 2) if highs else None
        fcst_low = round(sum(lows) / len(lows), 2) if lows else None
        if rain_votes:
            # Smoothed model rain probability
            raw_p = sum(rain_votes) / len(rain_votes)
            fcst_rain = round(max(0.03, min(0.97, 0.85 * raw_p + 0.075)), 4)
        else:
            fcst_rain = None
        return fcst_high, fcst_low, fcst_rain

    def get_hourly_maps(
        self, station_code: str, target_date: dt.date
    ) -> Tuple[Dict[int, Dict[str, float]], Dict[int, Dict[str, float]]]:
        fdata = self.fcst_cache.get(station_code)
        st = STATIONS.get(station_code)
        if not fdata or not st:
            return {}, {}
        hourly = fdata.get("hourly") or {}
        times = hourly.get("time") or []
        day_start, day_end = lst_day_window_utc(st, target_date)
        t_map: Dict[int, Dict[str, float]] = {}
        p_map: Dict[int, Dict[str, float]] = {}
        for idx, ts_str in enumerate(times):
            try:
                t_utc = dt.datetime.fromisoformat(ts_str).replace(tzinfo=dt.timezone.utc)
            except Exception:
                continue
            if day_start <= t_utc < day_end:
                lst_h = int((t_utc - day_start).total_seconds() // 3600)
                for model in LIVE_MODELS:
                    tv = (hourly.get(f"temperature_2m_{model}") or [])
                    pv = (hourly.get(f"precipitation_{model}") or [])
                    if idx < len(tv) and tv[idx] is not None:
                        t_map.setdefault(lst_h, {})[model] = float(tv[idx])
                    if idx < len(pv) and pv[idx] is not None:
                        p_map.setdefault(lst_h, {})[model] = float(pv[idx])
        return t_map, p_map

    def compute_fair_yes_and_note(
        self,
        family: str,
        station: StationMeta,
        target_date: dt.date,
        market: dict,
        now_utc: dt.datetime,
    ) -> Tuple[Optional[float], str]:
        """Compute point-in-time fair YES probability and concise weather diagnostic note."""
        summ = self.obs_cache.get((station.code, target_date))
        fcst_high, fcst_low, fcst_rain = self.extract_daily_forecast(station.code, target_date)
        day_start, _ = lst_day_window_utc(station, target_date)
        lst_hour_now = (now_utc - day_start).total_seconds() / 3600.0
        t_map, p_map = self.get_hourly_maps(station.code, target_date)

        strike_type = market.get("strike_type") or ""
        floor_s = fval(market.get("floor_strike"))
        cap_s = fval(market.get("cap_strike"))

        if family == "KXRAIN":
            base_p = fcst_rain if fcst_rain is not None else 0.25
            fair_yes = condition_rain_intraday(base_p, summ, p_map, lst_hour_now)
            if summ and summ.has_measurable_precip:
                note = f"ASOS LOCKIN >=0.01in (1h={summ.precip_1h_sum_in:.2f}in)"
            elif summ and summ.has_trace_precip:
                note = f"ASOS Trace only; fcst_p={base_p*100:.0f}%"
            else:
                note = f"ASOS Dry; fcst_p={base_p*100:.0f}%"
            return fair_yes, note

        if family == "KXHIGH":
            if fcst_high is None and (summ is None or summ.best_max_f is None):
                return None, "No forecast/obs"
            base_mu = fcst_high if fcst_high is not None else float(summ.best_max_f)
            base_sig = 2.6 if lst_hour_now < 0 else 2.0
            dist: TempForecastDist = condition_high_intraday(base_mu, base_sig, summ, t_map, lst_hour_now)
            fair_yes = dist.bracket_prob(strike_type, floor_s, cap_s)
            tg = f"1snTTT={summ.tgroup_max_f:.1f}F" if (summ and summ.tgroup_max_f is not None) else "no-1snTTT"
            bm = f"max={summ.best_max_f:.1f}F" if (summ and summ.best_max_f is not None) else "no-obs"
            return fair_yes, f"{tg}, {bm}, fcst={base_mu:.1f}F"

        if family == "KXLOW":
            if fcst_low is None and (summ is None or summ.best_min_f is None):
                return None, "No forecast/obs"
            base_mu = fcst_low if fcst_low is not None else float(summ.best_min_f)
            base_sig = 2.6 if lst_hour_now < 0 else 2.0
            dist = condition_low_intraday(base_mu, base_sig, summ, t_map, lst_hour_now)
            fair_yes = dist.bracket_prob(strike_type, floor_s, cap_s)
            tg = f"2snTTT={summ.tgroup_min_f:.1f}F" if (summ and summ.tgroup_min_f is not None) else "no-2snTTT"
            bm = f"min={summ.best_min_f:.1f}F" if (summ and summ.best_min_f is not None) else "no-obs"
            return fair_yes, f"{tg}, {bm}, fcst={base_mu:.1f}F"

        if family == "KXTEMP":
            # Hourly temperature bracket anchored to live METAR temp
            if summ and summ.latest_temp_f is not None:
                cur_t = summ.latest_temp_f
                dist = TempForecastDist(kind="high", mu_forecast=cur_t, sigma_forecast=1.1, obs_extreme=None)
                fair_yes = dist.bracket_prob(strike_type, floor_s, cap_s)
                return fair_yes, f"live_T={cur_t:.1f}F (n_obs={summ.n_obs})"
            return None, "No live hourly temp"

        return None, "Unknown family"


class PaperTradingEngine:
    def __init__(self):
        self.broker = PaperBroker(DB_PATH)
        self.api = ReadOnlyKalshiClient()
        self.weather = WeatherIntelCache(self.broker)
        self.cycle_num = 0
        self.rej_dedup: Dict[Tuple[str, str, str, str], float] = {}

    def _should_log_rejection(self, acct_id: str, strat_id: str, ticker: str, reason: str) -> bool:
        key = (acct_id, strat_id, ticker, reason)
        now_ep = time.time()
        last = self.rej_dedup.get(key, 0.0)
        if now_ep - last < 900.0:  # 15-minute dedup for identical rejections
            return False
        self.rej_dedup[key] = now_ep
        return True

    def discover_open_markets(self) -> List[dict]:
        """Fetch active open markets across all target weather series."""
        now_utc = dt.datetime.now(dt.timezone.utc)
        jobs = [(fam, sid) for fam, sids in TARGET_SERIES.items() for sid in sids]

        def _fetch_series(item):
            fam, sid = item
            j = self.api.get("/markets", {"series_ticker": sid, "status": "open", "limit": 200})
            out = []
            for m in (j or {}).get("markets") or []:
                ct = m.get("close_time") or ""
                try:
                    hrs = (dt.datetime.fromisoformat(ct.replace("Z", "+00:00")) - now_utc).total_seconds() / 3600.0
                except Exception:
                    continue
                if hrs < 0.01 or hrs > 48.0:
                    continue
                st = resolve_station(fam, sid, m["ticker"])
                if not st:
                    continue
                tdate = parse_target_date(m.get("event_ticker") or m["ticker"]) or now_utc.date()
                m["_family"] = fam
                m["_series"] = sid
                m["_station"] = st
                m["_target_date"] = tdate
                m["_hrs_to_close"] = hrs
                out.append(m)
            return out

        markets = []
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for batch in ex.map(_fetch_series, jobs):
                markets.extend(batch)
        return markets

    def fetch_book_and_trades(self, ticker: str) -> Tuple[Optional[OrderBookSnapshot], List[TradePrint]]:
        ob_resp = self.api.get(f"/markets/{ticker}/orderbook")
        book = None
        if ob_resp:
            ob = ob_resp.get("orderbook_fp") or {}
            ybids = sorted(
                [(float(p), float(q)) for p, q in (ob.get("yes_dollars") or []) if float(q) > 0],
                key=lambda x: -x[0],
            )
            nbids = sorted(
                [(float(p), float(q)) for p, q in (ob.get("no_dollars") or []) if float(q) > 0],
                key=lambda x: -x[0],
            )
            book = OrderBookSnapshot(ticker=ticker, yes_bids=ybids, no_bids=nbids)

        tr_resp = self.api.get("/markets/trades", {"ticker": ticker, "limit": 60})
        trades: List[TradePrint] = []
        for tr in (tr_resp or {}).get("trades") or []:
            ct = tr.get("created_time") or ""
            try:
                ts_ep = dt.datetime.fromisoformat(ct.replace("Z", "+00:00")).timestamp()
            except Exception:
                continue
            yp = fval(tr.get("yes_price_dollars"))
            if yp is None:
                c_raw = fval(tr.get("yes_price"))
                yp = (c_raw / 100.0) if c_raw is not None else None
            cnt = fval(tr.get("count_fp") or tr.get("count"))
            if yp is None or cnt is None or cnt <= 0:
                continue
            trades.append(
                TradePrint(
                    trade_id=str(tr.get("trade_id") or ""),
                    ts_epoch=ts_ep,
                    yes_price=round(yp, 4),
                    count=cnt,
                    taker_side=str(tr.get("taker_side") or ""),
                )
            )
        return book, trades

    def reconcile_settlements(self) -> int:
        """Poll Kalshi for any active order/position tickers that have finalized/settled."""
        active_tickers = self.broker.get_active_tickers()
        if not active_tickers:
            return 0
        settled_total = 0
        for t in active_tickers:
            m_resp = self.api.get(f"/markets/{t}")
            m = (m_resp or {}).get("market") or {}
            status = (m.get("status") or "").lower()
            result = (m.get("result") or "").lower()
            if status in ("finalized", "settled") and result in ("yes", "no"):
                n = self.broker.settle_market(t, result)
                if n > 0:
                    settled_total += n
                    log.info("SETTLED %s -> %s (%d positions reconciled)", t, result.upper(), n)
        return settled_total

    def evaluate_strategy_candidate(
        self,
        strat: StrategyConfig,
        market: dict,
        book: OrderBookSnapshot,
        fair_yes: Optional[float],
        weather_note: str,
        event_overround: Optional[float],
        now_utc: dt.datetime,
        station_stale: bool,
    ) -> List[Tuple[str, Optional[str], float, float, float, Optional[str], Optional[str]]]:
        """Evaluate a single strategy on a single market.
        Returns list of tuples:
          (side, subtag, exec_price, fair_side, edge_c, reject_reason, visible_qty_note)
        where reject_reason is None if the signal passes strategy gates!
        """
        results = []
        hrs = market["_hrs_to_close"]
        st: StationMeta = market["_station"]
        summ = self.weather.obs_cache.get((st.code, market["_target_date"]))

        # Time-window gate
        if hrs < strat.min_hrs_to_close or hrs > strat.max_hrs_to_close:
            return []

        # Weekend filter (S7_KXTEMP_NO_LATE_v1.0)
        if strat.weekday_only:
            # Check station local weekday using fixed LST offset
            local_dt = now_utc + dt.timedelta(hours=st.std_utc_offset)
            if local_dt.weekday() >= 5:
                results.append(("no", None, 0.90, fair_yes or 0.5, 0.0, "WEEKEND_FILTER", None))
                return results

        # Stale weather data guard
        if station_stale:
            results.append((strat.allowed_sides[0], None, 0.0, fair_yes or 0.5, 0.0, "STATION_STALE", None))
            return results

        # S8 requires explicit ASOS measurable liquid precip lock-in
        if strat.require_asos_precip_lockin:
            if not (summ and summ.has_measurable_precip):
                return []

        for side in strat.allowed_sides:
            if strat.order_type == "maker":
                price = book.best_yes_bid if side == "yes" else book.best_no_bid
            else:
                price = book.best_yes_ask if side == "yes" else book.best_no_ask

            if price is None or price < strat.price_min - 1e-6 or price > strat.price_max + 1e-6:
                continue

            if fair_yes is None:
                results.append((side, None, price, 0.5, 0.0, "NO_WEATHER_FAIR_PROB", None))
                continue

            fair_side = fair_yes if side == "yes" else (1.0 - fair_yes)
            subtag = None

            # Strategy-specific gates
            if strat.strategy_id == "S2_KXRAIN_MKR_95_99_v1.0":
                if side == "yes":
                    if summ and summ.has_measurable_precip:
                        subtag = "LOCKIN_YES"
                    else:
                        results.append((side, "NO_LOCKIN_YES", price, fair_side, (fair_side - price) * 100, "NO_ASOS_PRECIP_LOCKIN", None))
                        continue
                else:
                    if summ and summ.has_measurable_precip:
                        results.append((side, "DRY_NO", price, fair_side, (fair_side - price) * 100, "ASOS_ALREADY_RAINED", None))
                        continue
                    subtag = "DRY_NO"

            if strat.require_overround_min is not None:
                if event_overround is None or event_overround < strat.require_overround_min:
                    results.append((side, subtag, price, fair_side, (fair_side - price) * 100, "OVERROUND_LT_102", None))
                    continue

            if strat.reject_below_confirm_prob is not None and fair_side < strat.reject_below_confirm_prob:
                rej = "FLAGGED_BY_1SNTTT" if strat.family == "KXHIGH" else (
                    "FLAGGED_BY_2SNTTT" if strat.family == "KXLOW" else "FLAGGED_WEATHER_PROB"
                )
                results.append((side, subtag, price, fair_side, (fair_side - price) * 100, rej, None))
                continue

            if strat.min_weather_confirm_prob is not None and fair_side < strat.min_weather_confirm_prob:
                rej = "UNCONFIRMED_1SNTTT" if strat.family == "KXHIGH" else (
                    "UNCONFIRMED_2SNTTT" if strat.family == "KXLOW" else "UNCONFIRMED_WEATHER"
                )
                results.append((side, subtag, price, fair_side, (fair_side - price) * 100, rej, None))
                continue

            # Net-of-fee edge calculation
            if strat.order_type == "taker":
                fee_per_c = kalshi_taker_fee(strat.min_qty, price) / strat.min_qty
                edge_c = (fair_side - price - fee_per_c) * 100.0
            else:
                edge_c = (fair_side - price) * 100.0

            if edge_c < strat.min_edge_cents:
                results.append((side, subtag, price, fair_side, edge_c, "INSUFFICIENT_EDGE", None))
                continue

            results.append((side, subtag, price, fair_side, edge_c, None, weather_note))

        return results

    def run_cycle(self) -> dict:
        t0 = time.time()
        self.cycle_num += 1
        now_utc = dt.datetime.now(dt.timezone.utc)
        hits_429_before = self.api.hits_429
        errors_before = self.api.errors

        # 1. Reconcile any settled markets first
        settlements_count = self.reconcile_settlements()

        # 2. Discover active open weather markets
        markets = self.discover_open_markets()
        station_dates = [(m["_station"].code, m["_target_date"]) for m in markets]
        stale_stations = self.weather.refresh_if_due(station_dates, force=(self.cycle_num == 1))

        # Compute event overround sum(YES mid) for KXHIGH events
        event_yes_sum: Dict[str, float] = collections.defaultdict(float)
        for m in markets:
            if m["_family"] == "KXHIGH":
                yb = fval(m.get("yes_bid_dollars"))
                ya = fval(m.get("yes_ask_dollars"))
                if yb is None and m.get("yes_bid") is not None:
                    yb = float(m["yes_bid"]) / 100.0
                if ya is None and m.get("yes_ask") is not None:
                    ya = float(m["yes_ask"]) / 100.0
                if yb is not None and ya is not None and ya > 0:
                    event_yes_sum[m.get("event_ticker") or ""] += 0.5 * (yb + ya)
                elif yb is not None:
                    event_yes_sum[m.get("event_ticker") or ""] += yb

        # Prioritize markets: always include tickers where we have open orders, plus top active markets
        open_order_tickers = set(
            r[0] for r in self.broker.conn.execute(
                "SELECT DISTINCT ticker FROM orders WHERE status IN ('open', 'partial')"
            ).fetchall()
        )
        # Keep polling light (~65 markets/cycle)
        markets.sort(
            key=lambda m: (
                0 if m["ticker"] in open_order_tickers else 1,
                0 if m["_family"] in ("KXRAIN", "KXTEMP") else 1,
                m["_hrs_to_close"],
            )
        )
        scan_markets = markets[:65]

        # 3. Fetch live L2 orderbooks & recent trade prints in parallel
        books: Dict[str, OrderBookSnapshot] = {}
        trades_map: Dict[str, List[TradePrint]] = {}

        def _poll(m):
            t = m["ticker"]
            return t, self.fetch_book_and_trades(t)

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for t, (bk, trs) in ex.map(_poll, scan_markets):
                if bk is not None:
                    books[t] = bk
                trades_map[t] = trs

        # 4. Process FIFO fills, stale-order cancellations, and evaluate all 8 strategies
        opps_found = 0
        orders_placed = 0
        fills_count = 0
        cancels_count = 0

        for m in scan_markets:
            ticker = m["ticker"]
            book = books.get(ticker)
            if book is None:
                continue
            trades = trades_map.get(ticker, [])
            st: StationMeta = m["_station"]
            fam = m["_family"]
            ev_ticker = m.get("event_ticker") or ticker
            is_stale, _ = self.weather.is_station_stale(st.code)
            fair_yes, weather_note = self.weather.compute_fair_yes_and_note(
                fam, st, m["_target_date"], m, now_utc
            )

            # Advance FIFO queue on existing maker orders first
            fills_count += self.broker.process_fifo_trades(ticker, trades)

            # Check stale jumps (>=3c) and weather invalidations on existing maker orders
            cancels_count += self.broker.check_stale_and_invalidate_orders(
                ticker=ticker,
                book=book,
                current_fair_yes=fair_yes,
                station_stale=is_stale,
                cycle_num=self.cycle_num,
            )

            last_tr_ts = max((tr.ts_epoch for tr in trades), default=time.time())
            ev_overround = event_yes_sum.get(ev_ticker) if fam == "KXHIGH" else None

            # Evaluate matching frozen strategies for this family
            for sid, strat in FROZEN_STRATEGIES.items():
                if strat.family != fam:
                    continue
                candidates = self.evaluate_strategy_candidate(
                    strat=strat,
                    market=m,
                    book=book,
                    fair_yes=fair_yes,
                    weather_note=weather_note,
                    event_overround=ev_overround,
                    now_utc=now_utc,
                    station_stale=is_stale,
                )
                for side, subtag, price, fair_side, edge_c, rej_reason, w_note in candidates:
                    opps_found += 1
                    for aid in PAPER_ACCOUNTS:
                        if rej_reason is not None:
                            if self._should_log_rejection(aid, sid, ticker, rej_reason):
                                self.broker.log_decision(
                                    cycle_num=self.cycle_num,
                                    account_id=aid,
                                    strategy_id=sid,
                                    ticker=ticker,
                                    outcome="rejected",
                                    reason=rej_reason,
                                    subtag=subtag,
                                    station_code=st.code,
                                    family=fam,
                                    side=side,
                                    price=price,
                                    fair_prob=fair_side,
                                    edge_c=round(edge_c, 2),
                                    details={"hrs": round(m["_hrs_to_close"], 2), "note": weather_note},
                                )
                            continue

                        # Skip if account already holds active order or position on this (strategy, ticker)
                        if self.broker.has_active_order_or_position(aid, sid, ticker):
                            continue

                        # Visible liquidity for sizing
                        if strat.order_type == "maker":
                            vis_qty = book.bid_depth_at_or_above(side, price)
                        else:
                            vis_qty = sum(q for _, q in book.ask_depth_at_or_below(side, price))

                        qty, size_rej = self.broker.compute_order_qty(
                            account_id=aid,
                            strategy=strat,
                            price=price,
                            region=get_station_region(st.code),
                            event_ticker=ev_ticker,
                            visible_liquidity_qty=vis_qty,
                        )
                        if size_rej is not None or qty <= 0:
                            r_code = size_rej or "SIZING_REJECTED"
                            if self._should_log_rejection(aid, sid, ticker, r_code):
                                self.broker.log_decision(
                                    cycle_num=self.cycle_num,
                                    account_id=aid,
                                    strategy_id=sid,
                                    ticker=ticker,
                                    outcome="rejected",
                                    reason=r_code,
                                    subtag=subtag,
                                    station_code=st.code,
                                    family=fam,
                                    side=side,
                                    price=price,
                                    fair_prob=fair_side,
                                    edge_c=round(edge_c, 2),
                                    details={"vis_qty": vis_qty},
                                )
                            continue

                        # Place simulated maker or taker order
                        if strat.order_type == "maker":
                            oid = self.broker.place_maker_order(
                                account_id=aid,
                                strategy=strat,
                                ticker=ticker,
                                event_ticker=ev_ticker,
                                station_code=st.code,
                                side=side,
                                limit_price=price,
                                qty=qty,
                                book=book,
                                last_trade_ts_seen=last_tr_ts,
                                fair_prob=fair_side,
                                weather_note=w_note or weather_note,
                                subtag=subtag,
                            )
                            orders_placed += 1
                            self.broker.log_decision(
                                cycle_num=self.cycle_num,
                                account_id=aid,
                                strategy_id=sid,
                                ticker=ticker,
                                outcome="placed",
                                reason="MAKER_ORDER_PLACED",
                                subtag=subtag,
                                station_code=st.code,
                                family=fam,
                                side=side,
                                price=price,
                                fair_prob=fair_side,
                                edge_c=round(edge_c, 2),
                                details={"order_id": oid, "qty": qty, "queue_ahead": book.bid_depth_at_or_above(side, price), "note": weather_note},
                            )
                        else:
                            res = self.broker.execute_taker_order(
                                account_id=aid,
                                strategy=strat,
                                ticker=ticker,
                                event_ticker=ev_ticker,
                                station_code=st.code,
                                side=side,
                                max_price=price,
                                target_qty=qty,
                                book=book,
                                fair_prob=fair_side,
                                weather_note=w_note or weather_note,
                                subtag=subtag,
                            )
                            if res:
                                oid, fqty, avg_p, fee = res
                                orders_placed += 1
                                fills_count += 1
                                self.broker.log_decision(
                                    cycle_num=self.cycle_num,
                                    account_id=aid,
                                    strategy_id=sid,
                                    ticker=ticker,
                                    outcome="filled",
                                    reason="TAKER_SWEEP_FILLED",
                                    subtag=subtag,
                                    station_code=st.code,
                                    family=fam,
                                    side=side,
                                    price=avg_p,
                                    fair_prob=fair_side,
                                    edge_c=round(edge_c, 2),
                                    details={"order_id": oid, "qty": fqty, "fee_usd": fee, "note": weather_note},
                                )

        self.broker.record_equity_snapshots()
        cycle_sec = round(time.time() - t0, 2)
        new_429 = self.api.hits_429 - hits_429_before
        new_err = self.api.errors - errors_before

        self.broker.conn.execute(
            """
            INSERT INTO engine_health
            (ts_utc, cycle_num, pid, cycle_sec, markets_scanned, opportunities_found,
             orders_placed, fills_count, cancels_count, settlements_count, api_errors,
             hits_429, stale_stations, status, details_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                utc_now_iso(),
                self.cycle_num,
                os.getpid(),
                cycle_sec,
                len(scan_markets),
                opps_found,
                orders_placed,
                fills_count,
                cancels_count,
                settlements_count,
                new_err,
                new_429,
                stale_stations,
                "healthy" if new_err == 0 else "degraded",
                json.dumps({"total_open_discovered": len(markets)}),
            ),
        )
        self.broker.conn.commit()

        summary = {
            "cycle": self.cycle_num,
            "sec": cycle_sec,
            "scanned": len(scan_markets),
            "opps": opps_found,
            "placed": orders_placed,
            "fills": fills_count,
            "cancels": cancels_count,
            "settled": settlements_count,
            "errors": new_err,
            "hits_429": new_429,
            "stale_stations": stale_stations,
        }
        log.info(
            "Cycle %d done in %.2fs | scanned=%d opps=%d placed=%d fills=%d cancels=%d settled=%d err=%d 429=%d stale=%d",
            self.cycle_num, cycle_sec, len(scan_markets), opps_found,
            orders_placed, fills_count, cancels_count, settlements_count,
            new_err, new_429, stale_stations,
        )
        return summary

    def run_forever(self) -> None:
        with open(PID_PATH, "w") as f:
            f.write(str(os.getpid()))
        log.info(
            "Paper Trading Engine started (PID=%d, DB=%s, strategies=%d, accounts=%d)",
            os.getpid(), DB_PATH, len(FROZEN_STRATEGIES), len(PAPER_ACCOUNTS),
        )
        try:
            while RUNNING:
                t_start = time.time()
                try:
                    self.run_cycle()
                except Exception as e:
                    log.exception("Unhandled exception in cycle %d: %s", self.cycle_num, e)
                elapsed = time.time() - t_start
                sleep_s = max(5.0, POLL_INTERVAL_SEC - elapsed)
                # Interruptible sleep
                end_t = time.time() + sleep_s
                while RUNNING and time.time() < end_t:
                    time.sleep(min(1.0, end_t - time.time()))
        finally:
            self.broker.close()
            log.info("Paper Trading Engine stopped cleanly.")


if __name__ == "__main__":
    engine = PaperTradingEngine()
    engine.run_forever()
