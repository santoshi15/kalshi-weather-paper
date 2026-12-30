#!/usr/bin/env python3
"""
Continuous Live Paper-Trading Engine v2.1 for Kalshi Weather Markets.

STRICTLY READ-ONLY / PAPER TRADING ONLY:
- Zero live order submission (only public GET requests to Kalshi REST API)
- Runs side-by-side with frozen v1.0 without touching v1.0 DB or daemons
- Covers all 42 KXRAIN cities (batched 3-min AviationWeather.gov METAR refresh)
  + 18 core temp stations (KXHIGH, KXLOW, KXTEMP)
- Exports live_snapshot_v2.json & web-pwa/dist/snapshot_v2.json after each cycle
  so pages-mirror/publish.py automatically surfaces v2.0 on the live mobile PWA.
"""
from __future__ import annotations

import collections
import datetime as dt
import json
import logging
import math
import os
import re
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional, Tuple

import requests

sys.path.insert(0, "/workspace/kalshi-weather")

from paper_trader.paper_broker import OrderBookSnapshot, TradePrint, utc_now_iso
from paper_trader_v2.broker_v2 import SETTLE_META_KEY, PaperBrokerV2
from paper_trader_v2.snapshot_v2 import export_v2_snapshot
from paper_trader_v2.stations_v2 import (
    STATIONS_V2,
    get_station_region_v2,
    resolve_station_v2,
)
from paper_trader_v2.strategies_v2_frozen import (
    ENGINE_VERSION_V2,
    FROZEN_STRATEGIES_V2,
    PAPER_ACCOUNTS_V2,
    UNCAPPED_ACCOUNT_IDS,
    StrategyConfigV2,
    is_uncapped_account,
    kalshi_taker_fee,
)
from weather_engine.fair_value import (
    LIVE_MODELS,
    TempForecastDist,
    condition_high_intraday,
    condition_low_intraday,
    condition_rain_intraday,
    fetch_live_forecasts,
)
from weather_engine.obs import (
    DayObsSummary,
    ParsedMetar,
    fetch_live_metars,
    parse_metar_remarks,
    summarize_point_in_time,
)
from weather_engine.stations import StationMeta, lst_day_window_utc

BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
USER_AGENT = "kalshi-weather-paper-v2/2.0 (read-only research)"
V2_DIR = "/workspace/kalshi-weather/paper_trader_v2"
DB_PATH = os.path.join(V2_DIR, "paper_trading_v2.sqlite")
PID_PATH = os.path.join(V2_DIR, "paper_trader_v2.pid")
LOG_PATH = os.path.join(V2_DIR, "paper_trader_v2.log")

CYCLE_INTERVAL_SEC = 60.0
METAR_REFRESH_SEC = 180.0     # 3-minute batched METAR refresh across all 43 stations!
FORECAST_REFRESH_SEC = 900.0  # 15-minute Open-Meteo multi-model refresh
SNAPSHOT_EXPORT_SEC = 60.0    # Export snapshot_v2.json every 60s
STALE_OBS_MAX_MIN = 90.0
MAX_WORKERS = 6

# Strategy evaluation priority order (highest conviction gets the single slot per ticker)
STRATEGY_PRIORITY = [
    "S8_KXRAIN_ASOS_LOCKIN_v2.1",
    "S2_KXRAIN_MKR_95_98_v2.1",
    "S1_KXRAIN_MKR_NO_70_94_v2.1",
    "S5_KXHIGH_POSTPEAK_95_98_v2.1",
    "S6_KXLOW_POSTLOW_95_98_v2.1",
    "S7_KXTEMP_AFT_EVE_NO_85_98_v2.1",
]

logging.basicConfig(
    level=logging.INFO,
    force=True,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_PATH, mode="a"),
    ],
)
log = logging.getLogger("paper_trader_v2")

_STOP = False


def _handle_sig(signum, frame):
    global _STOP
    log.info("Received signal %d; finishing current cycle and shutting down cleanly.", signum)
    _STOP = True


signal.signal(signal.SIGINT, _handle_sig)
signal.signal(signal.SIGTERM, _handle_sig)

_MONTHS = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}
_DATE_RE = re.compile(r"-(\d{2})([A-Z]{3})(\d{2})")


def parse_target_date(ticker: str, close_time_iso: Optional[str] = None) -> Optional[dt.date]:
    """Strictly fail-closed Kalshi weather ticker target-date parser.
    Matches -YYMMMDD (e.g. -26DEC28). Returns None on any unparseable or invalid date;
    NEVER falls back to close_time_iso or UTC today (which silently shifts US markets +1 day).
    """
    if not ticker or not isinstance(ticker, str):
        return None
    m = _DATE_RE.search(ticker.upper())
    if not m:
        return None
    yy = int(m.group(1))
    mon = _MONTHS.get(m.group(2))
    dd = int(m.group(3))
    if mon is None:
        return None
    try:
        return dt.date(2000 + yy, mon, dd)
    except ValueError:
        return None


def fval(x) -> Optional[float]:
    if x is None or x == "":
        return None
    try:
        return float(x)
    except (ValueError, TypeError):
        return None


class ReadOnlyKalshiClient:
    """Strictly read-only GET-only client for public Kalshi REST endpoints."""

    def __init__(self):
        self.sess = requests.Session()
        self.sess.headers.update({"User-Agent": USER_AGENT})
        self.hits_429 = 0
        self.errors = 0

    def get(self, path: str, params: Optional[dict] = None, timeout: int = 20) -> Optional[dict]:
        url = f"{BASE_URL}{path}"
        backoff = 1.0

    def __init__(self):
        self.sess = requests.Session()
        self.sess.headers.update({"User-Agent": USER_AGENT})
        self.hits_429 = 0
        self.errors = 0

    def get(self, path: str, params: Optional[dict] = None, timeout: int = 20) -> Optional[dict]:
        url = f"{BASE_URL}{path}"
        backoff = 1.0
        for attempt in range(4):
            try:
                r = self.sess.get(url, params=params, timeout=timeout)
                if r.status_code == 429:
                    self.hits_429 += 1
                    time.sleep(backoff)
                    backoff = min(backoff * 2.0, 8.0)
                    continue
                if r.status_code >= 500:
                    self.errors += 1
                    time.sleep(backoff)
                    backoff = min(backoff * 2.0, 8.0)
                    continue
                if r.status_code != 200:
                    self.errors += 1
                    return None
                return r.json()
            except Exception as e:
                self.errors += 1
                if attempt == 3:
                    log.warning("GET %s failed: %s", path, e)
                time.sleep(backoff)
                backoff = min(backoff * 2.0, 8.0)
        return None


def fetch_batched_metars(stations: List[StationMeta], hours: int = 36) -> Dict[str, List[ParsedMetar]]:
    """Fetch METARs for all 43 stations in ONE batched AviationWeather.gov call."""
    by_icao: Dict[str, List[ParsedMetar]] = {st.icao.upper(): [] for st in stations}
    ids = ",".join(sorted(by_icao.keys()))
    url = f"https://aviationweather.gov/api/data/metar?ids={ids}&hours={hours}&format=json"
    try:
        r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=25)
        r.raise_for_status()
        data = r.json()
        for row in data:
            icao = (row.get("icaoId") or "").upper().strip()
            if icao not in by_icao:
                continue
            raw = row.get("rawOb") or ""
            obs_ts = row.get("obsTime")
            if obs_ts is not None:
                obs_utc = dt.datetime.fromtimestamp(int(obs_ts), tz=dt.timezone.utc)
            else:
                rt_str = (row.get("reportTime") or "").replace("Z", "+00:00")
                if not rt_str:
                    continue
                obs_utc = dt.datetime.fromisoformat(rt_str)
            rtype = "FM-16" if raw.startswith("SPECI") else "FM-15"
            by_icao[icao].append(parse_metar_remarks(raw, obs_utc=obs_utc, report_type=rtype))
        for icao in by_icao:
            by_icao[icao].sort(key=lambda x: x.obs_utc)
    except Exception as e:
        log.warning("Batched AviationWeather.gov METAR fetch failed: %s", e)

    # Fallback per-station for any ICAO that came back empty
    missing = [st for st in stations if not by_icao.get(st.icao.upper())]
    if missing:
        def _fb(st: StationMeta):
            try:
                return st.icao.upper(), fetch_live_metars(st, hours=hours)
            except Exception as exc:
                log.warning("Fallback METAR fetch failed for %s (%s): %s", st.code, st.icao, exc)
                return st.icao.upper(), []

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for icao, obs_list in ex.map(_fb, missing):
                if obs_list:
                    by_icao[icao] = obs_list

    return by_icao


def compute_temp_slope_1h(obs_list: List[ParsedMetar], now_utc: dt.datetime) -> Optional[float]:
    """Compute approximate 1-hour temperature change (F): latest_temp_f - temp_f(~45..90m earlier)."""
    pts = [(o.obs_utc, o.temp_f) for o in obs_list if o.temp_f is not None]
    if len(pts) < 2:
        return None
    pts.sort(key=lambda x: x[0])
    latest_ts, latest_t = pts[-1]
    if (now_utc - latest_ts).total_seconds() > 90 * 60:
        return None
    best_prev = None
    best_dist = 999999.0
    for ts, t in reversed(pts[:-1]):
        dt_min = (latest_ts - ts).total_seconds() / 60.0
        if 35.0 <= dt_min <= 110.0:
            dist = abs(dt_min - 60.0)
            if dist < best_dist:
                best_dist = dist
                best_prev = t
    if best_prev is None:
        return None
    return round(latest_t - best_prev, 2)


class WeatherIntelCacheV2:
    """v2.0 Weather Cache: 3-min batched METARs for all 43 stations + 15-min Open-Meteo forecasts."""

    def __init__(self, broker: PaperBrokerV2):
        self.broker = broker
        self.obs_cache: Dict[Tuple[str, dt.date], DayObsSummary] = {}
        self.fcst_cache: Dict[str, dict] = {}
        self.temp_slope_1h: Dict[str, Optional[float]] = {}
        self.last_metar_ts: float = 0.0
        self.last_fcst_ts: float = 0.0
        self.stale_map: Dict[str, Tuple[bool, float]] = {}

    def refresh_if_due(self, station_dates: List[Tuple[str, dt.date]], force: bool = False) -> int:
        now_ep = time.time()
        need_metar = force or (now_ep - self.last_metar_ts) >= METAR_REFRESH_SEC
        need_fcst = force or (now_ep - self.last_fcst_ts) >= FORECAST_REFRESH_SEC
        if not need_metar and not need_fcst:
            return sum(1 for st_stale, _ in self.stale_map.values() if st_stale)

        now_utc = dt.datetime.now(dt.timezone.utc)
        unique_stations = sorted(set(sc for sc, _ in station_dates if sc in STATIONS_V2))
        all_pairs = set((sc, d) for sc, d in station_dates if sc in STATIONS_V2)
        for sc in unique_stations:
            st = STATIONS_V2[sc]
            today_lst = (now_utc + dt.timedelta(hours=st.std_utc_offset)).date()
            all_pairs.add((sc, today_lst))
        unique_pairs = sorted(all_pairs)

        if need_fcst and unique_stations:
            def _fetch_fcst(sc: str):
                st = STATIONS_V2.get(sc)
                if not st:
                    return sc, None
                try:
                    return sc, fetch_live_forecasts(st)
                except Exception as e:
                    log.warning("Forecast fetch failed for %s: %s", sc, e)
                    return sc, None

            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
                for sc, fdata in ex.map(_fetch_fcst, unique_stations):
                    if fdata:
                        self.fcst_cache[sc] = fdata
            self.last_fcst_ts = now_ep

        if need_metar and unique_stations:
            st_objs = [STATIONS_V2[sc] for sc in unique_stations]
            by_icao = fetch_batched_metars(st_objs, hours=36)
            for sc in unique_stations:
                st = STATIONS_V2[sc]
                obs_list = by_icao.get(st.icao.upper(), [])
                self.temp_slope_1h[sc] = compute_temp_slope_1h(obs_list, now_utc)
            for sc, d in unique_pairs:
                st = STATIONS_V2[sc]
                obs_list = by_icao.get(st.icao.upper(), [])
                self.obs_cache[(sc, d)] = summarize_point_in_time(st, d, obs_list, as_of_utc=now_utc)
            self.last_metar_ts = now_ep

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
                    json.dumps({"station": sc, "date": d.isoformat(), "slope_1h_f": self.temp_slope_1h.get(sc)}),
                ),
            )

        self.broker.conn.commit()
        self.stale_map = seen_station_stale
        stale_count = sum(1 for is_st, _ in self.stale_map.values() if is_st)
        log.info(
            "Weather v2 cache refreshed (metar=%s fcst=%s): %d stations, %d station-days, %d stale (>%.0fm)",
            need_metar, need_fcst, len(unique_stations), len(unique_pairs), stale_count, STALE_OBS_MAX_MIN,
        )
        return stale_count

    def is_station_stale(self, station_code: str) -> Tuple[bool, float]:
        return self.stale_map.get(station_code, (True, 999.0))

    def extract_daily_forecast(
        self, station_code: str, target_date: dt.date, min_lst_hour: Optional[int] = None
    ) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        """Extract multi-model daily high, low, and calibrated PoP+continuous precip rain probability.
        When min_lst_hour is provided (0..23), computes rain probability over remaining LST hours only.
        """
        fdata = self.fcst_cache.get(station_code)
        st = STATIONS_V2.get(station_code)
        if not fdata or not st:
            return None, None, None
        hourly = fdata.get("hourly") or {}
        times = hourly.get("time") or []
        if not times:
            return None, None, None

        day_start, day_end = lst_day_window_utc(st, target_date)
        highs: List[float] = []
        lows: List[float] = []
        model_rain_probs: List[float] = []

        for model in LIVE_MODELS:
            t_arr = hourly.get(f"temperature_2m_{model}")
            p_arr = hourly.get(f"precipitation_{model}")
            pop_arr = hourly.get(f"precipitation_probability_{model}")
            if not t_arr and not p_arr and not pop_arr:
                continue
            day_temps = []
            rem_prcp = 0.0
            rem_pops: List[float] = []
            has_prcp_val = False
            for idx, ts_str in enumerate(times):
                try:
                    t_utc = dt.datetime.fromisoformat(ts_str).replace(tzinfo=dt.timezone.utc)
                except Exception:
                    continue
                if day_start <= t_utc < day_end:
                    lst_h = int((t_utc - day_start).total_seconds() // 3600)
                    if t_arr and idx < len(t_arr) and t_arr[idx] is not None:
                        day_temps.append(float(t_arr[idx]))
                    if min_lst_hour is None or lst_h >= min_lst_hour:
                        if p_arr and idx < len(p_arr) and p_arr[idx] is not None:
                            rem_prcp += max(0.0, float(p_arr[idx]))
                            has_prcp_val = True
                        if pop_arr and idx < len(pop_arr) and pop_arr[idx] is not None:
                            rem_pops.append(max(0.0, min(1.0, float(pop_arr[idx]) / 100.0)))
            if day_temps:
                highs.append(max(day_temps))
                lows.append(min(day_temps))
            if has_prcp_val or rem_pops:
                prcp_p = (1.0 - math.exp(-rem_prcp / 0.015)) if rem_prcp > 0.0 else 0.0
                if rem_pops:
                    max_pop = max(rem_pops)
                    m_p = 0.55 * max_pop + 0.45 * prcp_p
                else:
                    m_p = prcp_p
                if rem_prcp >= 0.01:
                    m_p = max(m_p, 0.60)
                model_rain_probs.append(max(0.0, min(1.0, m_p)))

        fcst_high = round(sum(highs) / len(highs), 2) if highs else None
        fcst_low = round(sum(lows) / len(lows), 2) if lows else None
        if model_rain_probs:
            mean_p = sum(model_rain_probs) / len(model_rain_probs)
            fcst_rain = round(max(0.01, min(0.98, mean_p)), 4)
        else:
            fcst_rain = None
        return fcst_high, fcst_low, fcst_rain

    def get_hourly_maps(
        self, station_code: str, target_date: dt.date
    ) -> Tuple[Dict[int, Dict[str, float]], Dict[int, Dict[str, float]]]:
        fdata = self.fcst_cache.get(station_code)
        st = STATIONS_V2.get(station_code)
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
                    tv = hourly.get(f"temperature_2m_{model}") or []
                    pv = hourly.get(f"precipitation_{model}") or []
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
        summ = self.obs_cache.get((station.code, target_date))
        fcst_high, fcst_low, fcst_rain = self.extract_daily_forecast(station.code, target_date)
        day_start, _ = lst_day_window_utc(station, target_date)
        lst_hour_now = (now_utc - day_start).total_seconds() / 3600.0
        t_map, p_map = self.get_hourly_maps(station.code, target_date)

        strike_type = market.get("strike_type") or ""
        floor_s = fval(market.get("floor_strike"))
        cap_s = fval(market.get("cap_strike"))

        if family == "KXRAIN":
            if fcst_rain is None and (summ is None or not summ.has_measurable_precip):
                return None, "No rain forecast"
            base_p = fcst_rain if fcst_rain is not None else 0.25
            if lst_hour_now < 0.0:
                fair_yes = base_p
                note = f"Pre-day (LST {lst_hour_now:+.1f}h); fcst_p={base_p*100:.0f}%"
            elif summ is None or summ.n_obs == 0:
                fair_yes = base_p
                note = f"No ASOS obs; fcst_p={base_p*100:.0f}%"
            elif summ.has_measurable_precip:
                fair_yes = 0.995
                note = f"ASOS LOCKIN >=0.01in (1h={summ.precip_1h_sum_in:.2f}in)"
            else:
                rem_start_h = int(math.ceil(max(0.0, lst_hour_now)))
                if rem_start_h >= 24:
                    p_rem = 0.003
                else:
                    _, _, rem_fcst_p = self.extract_daily_forecast(
                        station.code, target_date, min_lst_hour=rem_start_h
                    )
                    p_rem = rem_fcst_p if rem_fcst_p is not None else condition_rain_intraday(base_p, summ, p_map, lst_hour_now)
                floor = 0.036 if summ.has_trace_precip else 0.0033
                fair_yes = max(0.003, min(0.995, 1.0 - (1.0 - floor) * (1.0 - p_rem)))
                if summ.has_trace_precip:
                    note = f"ASOS Trace (n={summ.n_obs}); rem_p={p_rem*100:.0f}%"
                else:
                    note = f"ASOS Dry (n={summ.n_obs}); rem_p={p_rem*100:.0f}%"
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
            if summ and summ.latest_temp_f is not None:
                cur_t = summ.latest_temp_f
                slope = self.temp_slope_1h.get(station.code)
                dist = TempForecastDist(kind="high", mu_forecast=cur_t, sigma_forecast=1.1, obs_extreme=None)
                fair_yes = dist.bracket_prob(strike_type, floor_s, cap_s)
                s_str = f", slope1h={slope:+.1f}F" if slope is not None else ""
                return fair_yes, f"live_T={cur_t:.1f}F{s_str} (n_obs={summ.n_obs})"
            return None, "No live hourly temp"

        return None, "Unknown family"


def evaluate_strategy_candidate_v2(
    strat: StrategyConfigV2,
    market: dict,
    book: OrderBookSnapshot,
    fair_yes: Optional[float],
    weather_note: str,
    now_utc: dt.datetime,
    station_stale: bool,
    summ: Optional[DayObsSummary],
    temp_slope_1h_f: Optional[float] = None,
) -> List[Tuple[str, Optional[str], float, float, float, Optional[str], Optional[str]]]:
    """Pure v2.0 strategy evaluator (easily unit-testable!).
    Returns list of tuples:
      (side, subtag, exec_price, fair_side, edge_c, reject_reason, weather_note)
    """
    results = []
    hrs = market["_hrs_to_close"]
    st: StationMeta = market["_station"]

    if hrs < strat.min_hrs_to_close or hrs > strat.max_hrs_to_close:
        return []

    local_dt = now_utc + dt.timedelta(hours=st.std_utc_offset)

    # 1. Weekend filter (S7_v2)
    if strat.weekday_only and local_dt.weekday() >= 5:
        results.append(("no", None, 0.90, fair_yes or 0.5, 0.0, "WEEKEND_FILTER", None))
        return results

    # 2. Local hour gate (S7_v2: hard-ban 00:00-11:59 morning warmups!)
    if strat.min_local_hour is not None and local_dt.hour < strat.min_local_hour:
        results.append(("no", None, 0.90, fair_yes or 0.5, 0.0, "MORNING_WARMUP_BANNED", None))
        return results
    if strat.max_local_hour is not None and local_dt.hour > strat.max_local_hour:
        results.append(("no", None, 0.90, fair_yes or 0.5, 0.0, "LOCAL_HOUR_OUT_OF_RANGE", None))
        return results

    # 2b. Same-day-only guard (hard-blocks pre-day entries before LST 00:00)
    tdate: Optional[dt.date] = market.get("_target_date")
    if strat.same_day_only and tdate is not None:
        day_start, _ = lst_day_window_utc(st, tdate)
        lst_hour_now = (now_utc - day_start).total_seconds() / 3600.0
        if lst_hour_now < 0.0:
            results.append((strat.allowed_sides[0], None, 0.0, fair_yes or 0.5, 0.0, "PRE_DAY_BANNED", None))
            return results

    # 3. Stale weather guard
    if station_stale:
        results.append((strat.allowed_sides[0], None, 0.0, fair_yes or 0.5, 0.0, "STATION_STALE", None))
        return results

    # 3b. Hard live-obs guard (blocks entries when target-day ASOS observations are missing)
    if strat.require_live_obs:
        has_obs = bool(summ is not None and summ.n_obs > 0)
        if has_obs and strat.family == "KXHIGH":
            has_obs = summ.best_max_f is not None
        elif has_obs and strat.family == "KXLOW":
            has_obs = summ.best_min_f is not None
        elif has_obs and strat.family == "KXTEMP":
            has_obs = summ.latest_temp_f is not None
        if not has_obs:
            results.append((strat.allowed_sides[0], None, 0.0, fair_yes or 0.5, 0.0, "NO_LIVE_OBS", None))
            return results

    # 4. S8 ASOS measurable liquid precip lock-in gate
    if strat.require_asos_precip_lockin:
        if not (summ and summ.has_measurable_precip):
            return []

    for side in strat.allowed_sides:
        if strat.order_type == "maker":
            price = book.best_yes_bid if side == "yes" else book.best_no_bid
        else:
            price = book.best_yes_ask if side == "yes" else book.best_no_ask

        if price is None:
            continue

        # Hard 99c ban for all maker strategies (explicitly log if 99c encountered in near-lock range)
        if strat.order_type == "maker" and price > 0.98 + 1e-6:
            if strat.price_max >= 0.94:
                results.append((side, None, price, fair_yes or 0.5, 0.0, "PRICE_99C_BANNED", None))
            continue

        if price < strat.price_min - 1e-6 or price > strat.price_max + 1e-6:
            continue

        # Hard queue-ahead filter for all maker strategies (<= 1,500)
        if strat.order_type == "maker" and strat.max_queue_ahead is not None:
            q_ahead = book.bid_depth_at_or_above(side, price)
            if q_ahead > strat.max_queue_ahead:
                results.append((side, None, price, fair_yes or 0.5, 0.0, "QUEUE_AHEAD_GT_1500", None))
                continue

        if fair_yes is None:
            results.append((side, None, price, 0.5, 0.0, "NO_WEATHER_FAIR_PROB", None))
            continue

        fair_side = fair_yes if side == "yes" else (1.0 - fair_yes)
        subtag = None

        # S1: NO-first dry-bias rain maker (never short rain if ASOS printed measurable or trace precip)
        if strat.strategy_id.startswith("S1_KXRAIN_MKR_NO_70_94"):
            if summ and summ.has_measurable_precip:
                results.append((side, "DRY_NO", price, fair_side, (fair_side - price) * 100, "ASOS_ALREADY_RAINED", None))
                continue
            if summ and summ.has_trace_precip:
                results.append((side, "DRY_NO", price, fair_side, (fair_side - price) * 100, "ASOS_TRACE_PRECIP", None))
                continue
            subtag = "DRY_NO"

        # S2: split LOCKIN_YES vs DRY_NO
        if strat.strategy_id.startswith("S2_KXRAIN_MKR_95_98"):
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

        # S7_v2: require >= 2.0F live temperature margin below strike OR falling 1h temp slope
        if strat.min_temp_margin_f is not None and side == "no":
            floor_s = fval(market.get("floor_strike"))
            cap_s = fval(market.get("cap_strike"))
            strike_ref = floor_s if floor_s is not None else cap_s
            live_t = summ.latest_temp_f if summ else None
            if strike_ref is not None and live_t is not None:
                margin_f = abs(strike_ref - live_t)
                falling = (temp_slope_1h_f is not None and temp_slope_1h_f <= -0.1)
                if margin_f < strat.min_temp_margin_f and not falling:
                    results.append((side, None, price, fair_side, (fair_side - price) * 100, "TEMP_MARGIN_LT_2F", None))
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

        if strat.order_type == "taker":
            fee_per_c = kalshi_taker_fee(strat.min_qty, price) / strat.min_qty
            edge_c = (fair_side - price - fee_per_c) * 100.0
        else:
            edge_c = (fair_side - price) * 100.0

        if edge_c < strat.min_edge_cents:
            results.append((side, subtag, price, fair_side, edge_c, "INSUFFICIENT_EDGE", None))
            continue

        if strat.max_edge_cents is not None and edge_c > strat.max_edge_cents:
            results.append((side, subtag, price, fair_side, edge_c, "EDGE_GT_MAX_DISAGREEMENT", None))
            continue

        results.append((side, subtag, price, fair_side, edge_c, None, weather_note))

    return results


MAX_UNCAPPED_MAINT_MARKETS = 20      # per-cycle cap on EXTRA (outside-scan) uncapped polls; never raised
MIN_UNCAPPED_MAINT_MARKETS = 5       # floor: maintenance never stops entirely, whatever the 429 rate
MAINT_BACKOFF_WINDOW_MIN = 15.0      # only engine_health rows this recent count for 429 backoff
# (min 429s per cycle, budget, level), highest first. Thresholds come from observed live counts: every
# recorded cycle has some 429s (avg ~134, recent 121-199, max 238), so "any 429" is NOT a signal.
MAINT_429_TIERS = ((200, MIN_UNCAPPED_MAINT_MARKETS, "heavy"), (100, 10, "reduced"))
TRACKER_SETTLE_BATCH_SIZE = 50       # tracker-only tickers per batched GET /markets?tickers=... request
TRACKER_SETTLE_BATCHES_PER_CYCLE = 1 # batched tracker settlement requests per cycle (any 429 level)
TRACKER_SETTLE_RECHECK_SEC = 600.0   # min seconds between settlement polls of the same tracker ticker


def maint_429_pressure(recent_429: List[int], current_429: int = 0) -> float:
    """429 pressure: mean 429s over the last (up to) 3 cycles, or the count so far this cycle if higher."""
    last3 = [max(0, int(h or 0)) for h in recent_429[:3]]
    avg = (sum(last3) / len(last3)) if last3 else 0.0
    return max(avg, float(max(0, int(current_429 or 0))))


def maint_budget(recent_429: List[int], current_429: int = 0) -> Tuple[int, str]:
    """Extra-poll budget from recent 429 COUNTS (newest first; previous cycles within the backoff window).

    pressure = max(mean of last 3 cycles, so far this cycle)
    normal (20):  pressure < 100
    reduced (10): 100 <= pressure < 200   (typical live load)
    heavy (5):    pressure >= 200
    Never below MIN_UNCAPPED_MAINT_MARKETS. The normal 100-market scan is never affected.
    """
    pressure = maint_429_pressure(recent_429, current_429)
    for threshold, budget, level in MAINT_429_TIERS:
        if pressure >= threshold:
            return max(MIN_UNCAPPED_MAINT_MARKETS, min(budget, MAX_UNCAPPED_MAINT_MARKETS)), level
    return MAX_UNCAPPED_MAINT_MARKETS, "normal"


def maint_tracker_reserve(limit: int) -> int:
    """Slots kept for tracker-only tickers (no resting real uncapped order) so they never starve: 1/4."""
    return max(1, int(limit) // 4) if limit > 0 else 0


def select_scan_markets(
    broker: PaperBrokerV2,
    markets: List[dict],
    maint_limit: int = MAX_UNCAPPED_MAINT_MARKETS,
    plan: Optional[dict] = None,
) -> Tuple[List[dict], List[dict]]:
    """Return (scan_markets, maint_markets).

    scan_markets is computed EXACTLY as before KW-29 but with the "has resting order" priority taken
    from CAPPED accounts only, so the uncapped account's extra resting orders / trackers can never change
    which 100 markets the capped accounts scan or the scan order.

    maint_markets: tickers outside that set where the uncapped account has a resting order or a live
    maker tracker (funded or not) and no capped account has a resting order; they get fills/shadow/cancel
    maintenance only. Tickers inside the scan set reuse the scan's book/tape (no extra request).
    Budget: lim = clamp(maint_limit, MIN_UNCAPPED_MAINT_MARKETS, 20). Tickers with a resting REAL
    uncapped order go first, but maint_tracker_reserve(lim) slots are kept for tracker-only tickers;
    within each group least-recently-POLLED first (failed polls rotate too) so nothing starves. Unpolled
    eligible tickers are reported in plan (skipped_backoff up to 20 - lim, the rest skipped_limit).
    Any failure in the maintenance selection is logged and yields no maintenance markets; the scan
    selection is unaffected.
    """
    unc = tuple(UNCAPPED_ACCOUNT_IDS) or ("__none__",)
    ph = ",".join("?" for _ in unc)
    open_order_tickers = set(
        r[0] for r in broker.conn.execute(
            f"SELECT DISTINCT ticker FROM orders WHERE status IN ('open', 'partial') AND account_id NOT IN ({ph})",
            unc,
        ).fetchall()
    )
    markets.sort(
        key=lambda m: (
            0 if m["ticker"] in open_order_tickers else 1,
            0 if m["_family"] == "KXRAIN" else (1 if m["_family"] in ("KXTEMP", "KXLOW") else 2),
            m["_hrs_to_close"],
        )
    )
    scan_markets = markets[:100]
    try:
        return scan_markets, _select_maint_markets(broker, markets, scan_markets, open_order_tickers,
                                                   maint_limit, plan)
    except Exception as e:
        log.warning("uncapped maintenance selection failed (scan unaffected): %s", e)
        if plan is not None:
            plan["selection_error"] = str(e)
        return scan_markets, []


def _select_maint_markets(
    broker: PaperBrokerV2, markets: List[dict], scan_markets: List[dict], open_order_tickers: set,
    maint_limit: int, plan: Optional[dict],
) -> List[dict]:
    scan_set = {m["ticker"] for m in scan_markets}
    by_ticker = {m["ticker"]: m for m in markets}

    cands = broker.uncapped_maint_candidates()
    last_polled = broker.maint_last_polled()
    in_scan, not_disc, excluded, eligible = [], [], [], []
    for t in sorted(cands):
        if t in scan_set:
            in_scan.append(t)
        elif t not in by_ticker:
            not_disc.append(t)
        elif t in open_order_tickers:
            excluded.append(t)
        else:
            eligible.append(t)
    lru = lambda t: (last_polled.get(t) or "", t)
    resting = sorted((t for t in eligible if cands[t]["resting"]), key=lru)
    trk_only = sorted((t for t in eligible if not cands[t]["resting"]), key=lru)
    base = MAX_UNCAPPED_MAINT_MARKETS
    lim = max(MIN_UNCAPPED_MAINT_MARKETS, min(int(maint_limit), base))
    reserve = min(len(trk_only), maint_tracker_reserve(lim))
    n_rest = min(len(resting), lim - reserve)
    n_trk = min(len(trk_only), lim - n_rest)
    polled = resting[:n_rest] + trk_only[:n_trk]
    # priority order of everything eligible; unpolled ones are reported as skipped
    unpolled = resting[n_rest:] + trk_only[n_trk:]
    n_backoff = base - lim
    if plan is not None:
        plan.update({
            "maint_limit": lim,
            "base_limit": base,
            "reserved_tracker_slots": reserve,
            "candidates": sorted(cands),
            "trackers_by_ticker": {t: max(1, int(v["trackers"])) for t, v in cands.items()},
            "in_scan": in_scan,
            "not_discovered": not_disc,
            "excluded_capped": excluded,
            "polled": polled,
            "skipped_backoff": unpolled[:n_backoff],
            "skipped_limit": unpolled[n_backoff:],
        })
    return [by_ticker[t] for t in polled]


class PaperTradingEngineV2:
    def __init__(self, db_path: str = DB_PATH):
        self.broker = PaperBrokerV2(db_path)
        self.api = ReadOnlyKalshiClient()
        self.weather = WeatherIntelCacheV2(self.broker)
        self.cycle_num = 0
        self._last_reject_log: Dict[Tuple[str, str, str], float] = {}
        self._last_snapshot_ts: float = 0.0

    def _track_uncapped_signal(
        self, strat: StrategyConfigV2, m: dict, ticker: str, ev_ticker: str, station_code: str, side: str,
        price: float, book: OrderBookSnapshot, latest_tr_ts: float, fair_side: float,
    ) -> Dict[str, str]:
        """{uncapped account_id: tracker_id}. Failures are logged and never affect the cycle."""
        out: Dict[str, str] = {}
        for uaid in UNCAPPED_ACCOUNT_IDS:
            try:
                tid, _ = self.broker.track_uncapped_signal(
                    account_id=uaid,
                    strategy=strat,
                    ticker=ticker,
                    event_ticker=ev_ticker,
                    station_code=station_code,
                    side=side,
                    price=price,
                    book=book,
                    last_trade_ts_seen=latest_tr_ts,
                    fair_prob=fair_side,
                    close_time=m.get("close_time") or m.get("expected_expiration_time"),
                    max_price=min(strat.price_max, fair_side - 0.01) if strat.order_type == "taker" else None,
                )
                out[uaid] = tid
            except Exception as e:
                log.warning("uncapped tracker failed for %s %s: %s", ticker, strat.strategy_id, e)
        return out

    def _mark_unfunded(self, trackers: Dict[str, str], aid: str, reason: str) -> None:
        tid = trackers.get(aid)
        if tid and is_uncapped_account(aid):
            try:
                self.broker.mark_tracker_unfunded(tid, reason)
            except Exception as e:
                log.warning("uncapped tracker unfunded mark failed (%s): %s", tid, e)

    def _should_log_rejection(self, strategy_id: str, ticker: str, reason: str) -> bool:
        key = (strategy_id, ticker, reason)
        now = time.time()
        last = self._last_reject_log.get(key, 0.0)
        if now - last >= 600.0:
            self._last_reject_log[key] = now
            return True
        return False

    def discover_open_markets(self) -> List[dict]:
        """Discover active open weather markets across all 42 KXRAIN cities + 18 temp stations."""
        series_list: List[Tuple[str, str]] = [("KXRAIN", "KXRAIN")]
        for st in STATIONS_V2.values():
            if st.kxhigh_series:
                series_list.append(("KXHIGH", st.kxhigh_series))
            if st.kxlow_series:
                series_list.append(("KXLOW", st.kxlow_series))
            if st.kxtemp_series:
                series_list.append(("KXTEMP", st.kxtemp_series))

        now_utc = dt.datetime.now(dt.timezone.utc)
        found: List[dict] = []

        def _fetch_series(item: Tuple[str, str]):
            fam, ser = item
            data = self.api.get("/markets", params={"series_ticker": ser, "status": "open", "limit": 200})
            return fam, ser, (data.get("markets", []) if data else [])

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for fam, ser, mkts in ex.map(_fetch_series, series_list):
                for m in mkts:
                    close_str = m.get("close_time") or m.get("expected_expiration_time")
                    if not close_str:
                        continue
                    try:
                        close_utc = dt.datetime.fromisoformat(close_str.replace("Z", "+00:00"))
                    except Exception:
                        continue
                    hrs = (close_utc - now_utc).total_seconds() / 3600.0
                    if hrs <= 0.0 or hrs > 40.0:
                        continue
                    st = resolve_station_v2(fam, ser, m["ticker"])
                    if st is None:
                        continue
                    m["_family"] = fam
                    m["_series"] = ser
                    m["_station"] = st
                    m["_hrs_to_close"] = hrs
                    tdate = parse_target_date(m["ticker"], close_str)
                    if tdate is None:
                        log.warning("Fail-closed skip: unparseable target date in ticker %s", m["ticker"])
                        continue
                    m["_target_date"] = tdate
                    found.append(m)
        return found

    def fetch_book_and_trades(self, ticker: str) -> Tuple[Optional[OrderBookSnapshot], List[TradePrint]]:
        ob_data = self.api.get(f"/markets/{ticker}/orderbook", params={"depth": 10})
        if not ob_data:
            return None, []
        ob = ob_data.get("orderbook_fp") or ob_data.get("orderbook") or {}
        yes_raw = ob.get("yes_dollars") or ob.get("yes") or []
        no_raw = ob.get("no_dollars") or ob.get("no") or []

        def _parse_lvls(lvls):
            out = []
            for row in lvls:
                if len(row) < 2:
                    continue
                p = float(row[0])
                if p > 1.0:
                    p = p / 100.0
                q = float(row[1])
                if q > 0 and 0.0 < p < 1.0:
                    out.append((round(p, 4), q))
            out.sort(key=lambda x: x[0], reverse=True)
            return out

        book = OrderBookSnapshot(ticker=ticker, yes_bids=_parse_lvls(yes_raw), no_bids=_parse_lvls(no_raw))

        tr_data = self.api.get("/markets/trades", params={"ticker": ticker, "limit": 50})
        trades: List[TradePrint] = []
        if tr_data:
            for t in tr_data.get("trades", []):
                try:
                    ts = dt.datetime.fromisoformat(t["created_time"].replace("Z", "+00:00")).timestamp()
                    yp = fval(t.get("yes_price_dollars"))
                    if yp is None and t.get("yes_price") is not None:
                        yp = float(t["yes_price"]) / 100.0
                    cnt = fval(t.get("count_fp"))
                    if cnt is None:
                        cnt = fval(t.get("count")) or 0.0
                    if yp is not None and cnt > 0:
                        trades.append(TradePrint(
                            trade_id=str(t.get("trade_id", "")),
                            ts_epoch=ts,
                            yes_price=yp,
                            count=cnt,
                            taker_side=(t.get("taker_side") or "yes").lower(),
                        ))
                except Exception:
                    continue
        return book, trades

    def recent_429s(self) -> List[int]:
        """hits_429 of the most recent cycles (newest first) within MAINT_BACKOFF_WINDOW_MIN (persisted)."""
        since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=MAINT_BACKOFF_WINDOW_MIN)).isoformat()
        try:
            return [int(r[0] or 0) for r in self.broker.conn.execute(
                "SELECT hits_429 FROM engine_health WHERE ts_utc >= ? ORDER BY ts_utc DESC LIMIT 3", (since,)
            )]
        except Exception:
            return []

    def reconcile_tracker_settlements(self, requested: set) -> dict:
        """Settle HYPOTHETICAL trackers on tickers with no real open order/position.

        Only tickers whose persisted close time has passed (or is unknown, legacy rows) are considered.
        A yes/no result already in the DB (settled positions / other trackers) is reused without any
        request. The rest are checked in TRACKER_SETTLE_BATCHES_PER_CYCLE batched
        GET /markets?tickers=T1,T2,... requests of up to TRACKER_SETTLE_BATCH_SIZE tickers,
        least-recently-checked first, each ticker re-checked at most every TRACKER_SETTLE_RECHECK_SEC,
        never a ticker already requested this cycle. A failed batch or an omitted ticker stays pending
        (it rotates via the recheck timestamp). Writes uncapped_trackers only.
        """
        now = utc_now_iso()
        recheck_before = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=TRACKER_SETTLE_RECHECK_SEC)).isoformat()
        recent = self.recent_429s()
        _, level = maint_budget(recent)
        size = max(1, int(TRACKER_SETTLE_BATCH_SIZE))
        cap = size * max(1, int(TRACKER_SETTLE_BATCHES_PER_CYCLE))
        stats = {"ts_utc": now, "cycle_num": self.cycle_num, "pending_tickers": 0, "reused_db": 0,
                 "polled": 0, "requests": 0, "failed_requests": 0, "missing": 0, "settled_tickers": 0,
                 "deferred": 0, "poll_cap": cap, "batch_size": size, "backoff_level": level,
                 "recent_429": recent}
        cands = self.broker.tracker_settlement_candidates(now, exclude=requested)
        stats["pending_tickers"] = len(cands)
        to_poll: List[str] = []
        for c in cands:
            t = c["ticker"]
            res = self.broker.db_settlement_result(t)
            if res:
                if self.broker._run_hypothetical("settlement", self.broker.settle_trackers, t, res) is not None:
                    stats["reused_db"] += 1
                    stats["settled_tickers"] += 1
                continue
            if c["last_checked_utc"] and c["last_checked_utc"] > recheck_before:
                continue
            if t in requested or t in to_poll:
                continue
            if len(to_poll) >= cap:
                stats["deferred"] += 1
                continue
            to_poll.append(t)
        for k in range(0, len(to_poll), size):
            chunk = to_poll[k:k + size]
            requested.update(chunk)
            stats["polled"] += len(chunk)
            stats["requests"] += 1
            self.broker.note_tracker_settle_check(chunk, now)  # before the GET: failures rotate too
            data = self.api.get("/markets", params={"tickers": ",".join(chunk), "limit": len(chunk)})
            if not data or not isinstance(data.get("markets"), list):
                stats["failed_requests"] += 1
                continue
            by_t = {m.get("ticker"): m for m in data["markets"] if isinstance(m, dict)}
            for t in chunk:
                m = by_t.get(t)
                if m is None:
                    stats["missing"] += 1
                    continue
                result = (m.get("result") or "").lower().strip()
                if result not in ("yes", "no"):
                    continue
                n = self.broker._run_hypothetical("settlement", self.broker.settle_trackers, t, result)
                if n:
                    stats["settled_tickers"] += 1
                    log.info("SETTLED v2 uncapped trackers %s -> %s (%d hypothetical trackers)", t, result.upper(), n)
        self.broker.set_tracker_meta(SETTLE_META_KEY, stats)
        return stats

    def reconcile_settlements(self) -> int:
        active_tickers = self.broker.get_active_tickers()
        requested: set = set(active_tickers)
        settled_total = 0
        for ticker in active_tickers:
            data = self.api.get(f"/markets/{ticker}")
            if not data:
                continue
            m = data.get("market") or data
            result = (m.get("result") or "").lower().strip()
            status = (m.get("status") or "").lower().strip()
            if result in ("yes", "no") or status in ("settled", "finalized"):
                if result in ("yes", "no"):
                    n = self.broker.settle_market(ticker, result)
                    if n > 0:
                        log.info("SETTLED v2 %s -> %s (%d positions settled)", ticker, result.upper(), n)
                        settled_total += n
        # KW-29b: tracker-only tickers (hypothetical; never affects the real settlement count above).
        if UNCAPPED_ACCOUNT_IDS:
            try:
                self.reconcile_tracker_settlements(requested)
            except Exception as e:
                log.warning("uncapped tracker settlement reconcile failed: %s", e)
        return settled_total

    def run_cycle(self) -> dict:
        t0 = time.time()
        self.cycle_num += 1
        now_utc = dt.datetime.now(dt.timezone.utc)
        hits_429_before = self.api.hits_429
        errors_before = self.api.errors

        settlements_count = self.reconcile_settlements()
        markets = self.discover_open_markets()
        station_dates = [(m["_station"].code, m["_target_date"]) for m in markets]
        stale_stations = self.weather.refresh_if_due(station_dates, force=(self.cycle_num == 1))

        # KW-29b: persist close times on trackers, stop accumulation on closed markets, and size the
        # extra uncapped maintenance polling by recent 429s (the normal scan is unaffected).
        maint_plan: dict = {}
        maint_limit = MAX_UNCAPPED_MAINT_MARKETS
        if UNCAPPED_ACCOUNT_IDS:
            try:
                self.broker.update_tracker_close_times(
                    {m["ticker"]: (m.get("close_time") or m.get("expected_expiration_time")) for m in markets}
                )
                self.broker.end_closed_trackers()
            except Exception as e:
                log.warning("uncapped tracker close-time maintenance failed: %s", e)
            recent = self.recent_429s()
            maint_limit, level = maint_budget(recent, self.api.hits_429 - hits_429_before)
            maint_plan.update({"backoff_level": level, "recent_429": recent})
        scan_markets, maint_markets = select_scan_markets(self.broker, markets, maint_limit, maint_plan)

        books: Dict[str, OrderBookSnapshot] = {}
        trades_map: Dict[str, List[TradePrint]] = {}

        def _poll(m):
            t = m["ticker"]
            return t, self.fetch_book_and_trades(t)

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for t, (bk, trs) in ex.map(_poll, scan_markets + maint_markets):
                if bk is not None:
                    books[t] = bk
                trades_map[t] = trs

        if UNCAPPED_ACCOUNT_IDS:
            try:
                self.broker.record_maint_cycle(
                    self.cycle_num, maint_plan, {m["ticker"]: m["ticker"] in books for m in maint_markets}
                )
            except Exception as e:
                log.warning("uncapped maintenance stats failed: %s", e)

        opps_found = 0
        orders_placed = 0
        fills_count = 0
        cancels_count = self.broker.cancel_disabled_strategy_orders()

        ordered_strats = [FROZEN_STRATEGIES_V2[sid] for sid in STRATEGY_PRIORITY if sid in FROZEN_STRATEGIES_V2]

        # KW-29 maintenance-only markets: tickers where ONLY the uncapped account has a resting order
        # or a live shadow-liquidity tracker and that fell outside the capped scan window. Process FIFO
        # fills/shadow + the same cancels; NO new candidate evaluation/placement (so no account trades
        # outside the unchanged capped scan set). By construction no capped account has a resting
        # order on these tickers, so capped fills/cancels are unaffected.
        for m in maint_markets:
            ticker = m["ticker"]
            book = books.get(ticker)
            if book is None:
                continue
            st_m: StationMeta = m["_station"]
            tdate_m: dt.date = m["_target_date"]
            station_stale_m, _ = self.weather.is_station_stale(st_m.code)
            summ_m = self.weather.obs_cache.get((st_m.code, tdate_m))
            fair_yes_m, _ = self.weather.compute_fair_yes_and_note(m["_family"], st_m, tdate_m, m, now_utc)
            fills_count += self.broker.process_fifo_trades(ticker, trades_map.get(ticker, []))
            cancels_count += self.broker.cancel_stale_or_invalid_orders(
                ticker=ticker,
                book=book,
                current_fair_yes=fair_yes_m,
                station_stale=station_stale_m,
                asos_has_precip=bool(summ_m and summ_m.has_measurable_precip),
                asos_has_trace=bool(summ_m and summ_m.has_trace_precip),
            )

        for m in scan_markets:
            ticker = m["ticker"]
            book = books.get(ticker)
            if book is None:
                continue
            trades = trades_map.get(ticker, [])
            fam = m["_family"]
            st: StationMeta = m["_station"]
            tdate: dt.date = m["_target_date"]
            ev_ticker = m.get("event_ticker") or ticker.rsplit("-", 1)[0]
            region = get_station_region_v2(st.code)
            station_stale, _ = self.weather.is_station_stale(st.code)
            summ = self.weather.obs_cache.get((st.code, tdate))
            asos_precip = bool(summ and summ.has_measurable_precip)
            asos_trace = bool(summ and summ.has_trace_precip)
            slope_1h = self.weather.temp_slope_1h.get(st.code)

            fair_yes, weather_note = self.weather.compute_fair_yes_and_note(fam, st, tdate, m, now_utc)

            fills_count += self.broker.process_fifo_trades(ticker, trades)
            cancels_count += self.broker.cancel_stale_or_invalid_orders(
                ticker=ticker,
                book=book,
                current_fair_yes=fair_yes,
                station_stale=station_stale,
                asos_has_precip=asos_precip,
                asos_has_trace=asos_trace,
            )

            latest_tr_ts = max((tr.ts_epoch for tr in trades), default=time.time())

            for strat in ordered_strats:
                if strat.family != fam:
                    continue
                evals = evaluate_strategy_candidate_v2(
                    strat=strat,
                    market=m,
                    book=book,
                    fair_yes=fair_yes,
                    weather_note=weather_note,
                    now_utc=now_utc,
                    station_stale=station_stale,
                    summ=summ,
                    temp_slope_1h_f=slope_1h,
                )
                for side, subtag, price, fair_side, edge_c, rej_reason, note in evals:
                    if rej_reason is not None:
                        if self._should_log_rejection(strat.strategy_id, ticker, rej_reason):
                            self.broker.log_decision(
                                cycle_num=self.cycle_num,
                                account_id="ALL",
                                strategy_id=strat.strategy_id,
                                ticker=ticker,
                                outcome="REJECTED",
                                reason=rej_reason,
                                subtag=subtag,
                                station_code=st.code,
                                family=fam,
                                side=side,
                                price=price,
                                fair_prob=fair_side,
                                edge_c=round(edge_c, 2),
                                details={"hrs": round(m["_hrs_to_close"], 2)},
                            )
                        continue

                    opps_found += 1
                    # KW-29b: track unlimited-cash capacity for EVERY valid signal, independent of funding,
                    # before any account acts (hypothetical; no cash/orders/decisions touched).
                    trackers = self._track_uncapped_signal(
                        strat, m, ticker, ev_ticker, st.code, side, price, book, latest_tr_ts, fair_side
                    )
                    for aid in PAPER_ACCOUNTS_V2:
                        if self.broker.has_active_order_or_position_any_strategy(aid, ticker):
                            self._mark_unfunded(trackers, aid, "TICKER_ALREADY_ACTIVE")
                            continue

                        if strat.order_type == "maker":
                            vis_qty = book.bid_depth_at_or_above(side, price)
                            q_ahead = vis_qty
                        else:
                            lvls = book.ask_depth_at_or_below(side, min(strat.price_max, fair_side - 0.01))
                            vis_qty = sum(q for _, q in lvls)
                            q_ahead = 0.0

                        qty, cap_rej = self.broker.compute_order_qty_v2(
                            account_id=aid,
                            strategy=strat,
                            ticker=ticker,
                            price=price,
                            region=region,
                            event_ticker=ev_ticker,
                            visible_liquidity_qty=vis_qty,
                            queue_ahead=q_ahead,
                        )
                        if cap_rej is not None or qty <= 0:
                            self._mark_unfunded(trackers, aid, cap_rej or "ZERO_QTY")
                            if self._should_log_rejection(f"{strat.strategy_id}:{aid}", ticker, cap_rej or "ZERO_QTY"):
                                self.broker.log_decision(
                                    cycle_num=self.cycle_num,
                                    account_id=aid,
                                    strategy_id=strat.strategy_id,
                                    ticker=ticker,
                                    outcome="REJECTED",
                                    reason=cap_rej or "ZERO_QTY",
                                    subtag=subtag,
                                    station_code=st.code,
                                    family=fam,
                                    side=side,
                                    price=price,
                                    fair_prob=fair_side,
                                    edge_c=round(edge_c, 2),
                                )
                            continue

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
                                last_trade_ts_seen=latest_tr_ts,
                                fair_prob=fair_side,
                                weather_note=note or weather_note,
                                subtag=subtag,
                            )
                            orders_placed += 1
                            self.broker.log_decision(
                                cycle_num=self.cycle_num,
                                account_id=aid,
                                strategy_id=strat.strategy_id,
                                ticker=ticker,
                                outcome="PLACED_MAKER",
                                reason="PASS_ALL_V2_GATES",
                                subtag=subtag,
                                station_code=st.code,
                                family=fam,
                                side=side,
                                price=price,
                                fair_prob=fair_side,
                                edge_c=round(edge_c, 2),
                                details={"order_id": oid, "qty": qty, "queue_ahead": q_ahead},
                            )
                        else:
                            oid, filled_q, avg_p = self.broker.place_taker_order(
                                account_id=aid,
                                strategy=strat,
                                ticker=ticker,
                                event_ticker=ev_ticker,
                                station_code=st.code,
                                side=side,
                                max_price=min(strat.price_max, fair_side - 0.01),
                                qty=qty,
                                book=book,
                                fair_prob=fair_side,
                                weather_note=note or weather_note,
                                subtag=subtag,
                            )
                            if not (oid and filled_q > 0):
                                self._mark_unfunded(trackers, aid, "TAKER_NOT_FILLED")
                            if oid and filled_q > 0:
                                orders_placed += 1
                                fills_count += 1
                                self.broker.log_decision(
                                    cycle_num=self.cycle_num,
                                    account_id=aid,
                                    strategy_id=strat.strategy_id,
                                    ticker=ticker,
                                    outcome="FILLED_TAKER",
                                    reason="PASS_ALL_V2_GATES",
                                    subtag=subtag,
                                    station_code=st.code,
                                    family=fam,
                                    side=side,
                                    price=avg_p,
                                    fair_prob=fair_side,
                                    edge_c=round(edge_c, 2),
                                    details={"order_id": oid, "qty": filled_q},
                                )

        if self.cycle_num == 1 or self.cycle_num % 5 == 0 or fills_count > 0 or settlements_count > 0:
            self.broker.record_equity_snapshots()

        dur = time.time() - t0
        cycle_429 = self.api.hits_429 - hits_429_before
        cycle_err = self.api.errors - errors_before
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
                round(dur, 2),
                len(scan_markets),
                opps_found,
                orders_placed,
                fills_count,
                cancels_count,
                settlements_count,
                cycle_err,
                cycle_429,
                stale_stations,
                "healthy" if cycle_err == 0 else "degraded",
                json.dumps({"total_open_discovered": len(markets), "version": ENGINE_VERSION_V2}),
            ),
        )
        self.broker.conn.commit()

        now_ep = time.time()
        if self.cycle_num == 1 or (now_ep - self._last_snapshot_ts) >= SNAPSHOT_EXPORT_SEC:
            try:
                export_v2_snapshot(self.broker.db_path)
                self._last_snapshot_ts = now_ep
            except Exception as e:
                log.warning("snapshot_v2 export failed: %s", e)

        summary = {
            "cycle": self.cycle_num,
            "dur_s": round(dur, 2),
            "scanned": len(scan_markets),
            "discovered": len(markets),
            "opps": opps_found,
            "placed": orders_placed,
            "fills": fills_count,
            "cancels": cancels_count,
            "settled": settlements_count,
            "429": cycle_429,
            "err": cycle_err,
            "stale_st": stale_stations,
        }
        log.info(
            "Cycle #%d | %.1fs | scanned=%d/%d | opps=%d placed=%d fills=%d cancels=%d settled=%d | 429=%d err=%d stale=%d",
            summary["cycle"], summary["dur_s"], summary["scanned"], summary["discovered"],
            summary["opps"], summary["placed"], summary["fills"], summary["cancels"],
            summary["settled"], summary["429"], summary["err"], summary["stale_st"],
        )
        return summary

    def run_forever(self, max_cycles: Optional[int] = None) -> None:
        with open(PID_PATH, "w") as f:
            f.write(str(os.getpid()))
        log.info(
            "Kalshi Weather Paper-Trading Engine %s STARTED (PID=%d, DB=%s, strategies=%d, stations=%d)",
            ENGINE_VERSION_V2, os.getpid(), self.broker.db_path, len(FROZEN_STRATEGIES_V2), len(STATIONS_V2),
        )
        try:
            while not _STOP:
                try:
                    self.run_cycle()
                except Exception as e:
                    log.exception("Unhandled error in v2 cycle #%d: %s", self.cycle_num, e)
                if max_cycles is not None and self.cycle_num >= max_cycles:
                    break
                sleep_left = CYCLE_INTERVAL_SEC
                while sleep_left > 0 and not _STOP:
                    step = min(1.0, sleep_left)
                    time.sleep(step)
                    sleep_left -= step
        finally:
            self.broker.close()
            log.info("Kalshi Weather Paper-Trading Engine %s STOPPED cleanly.", ENGINE_VERSION_V2)


if __name__ == "__main__":
    max_c = int(sys.argv[1]) if len(sys.argv) > 1 else None
    engine = PaperTradingEngineV2(DB_PATH)
    engine.run_forever(max_cycles=max_c)
