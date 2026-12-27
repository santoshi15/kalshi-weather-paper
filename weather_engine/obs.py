#!/usr/bin/env python3
"""Real-Time & Historical ASOS/METAR Observation Ingestor for Kalshi Weather Markets.

Ingests:
- Real-time METARs/SPECIs from AviationWeather.gov JSON API (with NWS API fallback)
- Full-year historical ASOS/METAR/SPECI/SOD data from NOAA LCD v2 CSVs (cached locally)

Parses exact METAR remarks:
- TsnTTTsnTTT : 0.1 C precision dry-bulb & dewpoint temperature
- 1snTTT      : 6-hour maximum temperature (captures 1-min between-hour peaks!)
- 2snTTT      : 6-hour minimum temperature (captures 1-min between-hour troughs!)
- 4snTTTsnTTT : 24-hour LST max/min temperature (emitted at local midnight LST)
- Pxxxx       : Hourly liquid precipitation (0.01 in increments; P0000 = Trace)
- 6xxxx       : 3-hour / 6-hour liquid precipitation (60000 = Trace)

Strictly enforces point-in-time (zero look-ahead) filtering and LST day-boundary
containment for 6-hour T-groups and 3/6-hour precipitation groups.
"""
from __future__ import annotations

import csv
import datetime as dt
import math
import os
import re
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

import requests

from .stations import STATIONS, StationMeta, get_station, lst_day_window_utc

CACHE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cache")
USER_AGENT = "kalshi-weather-engine/1.0 (contact: research@kalshi-weather.local)"


def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0


def nws_round_f(temp_f: float) -> int:
    """NWS CLI rounds half-up to nearest integer Fahrenheit."""
    return int(math.floor(temp_f + 0.5))


def _decode_signed_tenths_c(code: str) -> Optional[float]:
    """Decode METAR snTTT (e.g. '0111' -> +11.1 C, '1072' -> -7.2 C)."""
    if len(code) != 4 or not code.isdigit():
        return None
    sign = -1.0 if code[0] == "1" else 1.0
    return sign * (int(code[1:]) / 10.0)


@dataclass
class ParsedMetar:
    obs_utc: dt.datetime
    report_type: str                 # "FM-15" (METAR), "FM-16" (SPECI)
    raw_metar: str
    temp_whole_c: Optional[float] = None
    temp_exact_c: Optional[float] = None   # from TsnTTT
    dewp_exact_c: Optional[float] = None
    max6h_c: Optional[float] = None        # from 1snTTT
    min6h_c: Optional[float] = None        # from 2snTTT
    max24h_c: Optional[float] = None       # from 4snTTTsnTTT
    min24h_c: Optional[float] = None
    precip_1h_in: Optional[float] = None   # Pxxxx (0.0 for P0000 Trace)
    precip_1h_trace: bool = False
    precip_36h_in: Optional[float] = None  # 6xxxx (0.0 for 60000 Trace)
    precip_36h_trace: bool = False

    @property
    def temp_f(self) -> Optional[float]:
        if self.temp_exact_c is not None:
            return c_to_f(self.temp_exact_c)
        if self.temp_whole_c is not None:
            return c_to_f(self.temp_whole_c)
        return None

    @property
    def temp_whole_f(self) -> Optional[float]:
        return c_to_f(self.temp_whole_c) if self.temp_whole_c is not None else None

    @property
    def max6h_f(self) -> Optional[float]:
        return c_to_f(self.max6h_c) if self.max6h_c is not None else None

    @property
    def min6h_f(self) -> Optional[float]:
        return c_to_f(self.min6h_c) if self.min6h_c is not None else None


# Compiled regexes for METAR body and RMK section
_RE_TEMP_DEWP = re.compile(r"(?:^|\s)(M?\d{2})/(M?\d{2})(?:\s|$)")
_RE_TGROUP = re.compile(r"\bT([01]\d{3})([01]\d{3})\b")
_RE_MAX6H = re.compile(r"\b1([01]\d{3})\b")
_RE_MIN6H = re.compile(r"\b2([01]\d{3})\b")
_RE_MAXMIN24H = re.compile(r"\b4([01]\d{3})([01]\d{3})\b")
_RE_P1H = re.compile(r"\bP(\d{4})\b")
_RE_P36H = re.compile(r"\b6(\d{4})\b")


def parse_metar_remarks(raw: str, obs_utc: dt.datetime, report_type: str = "FM-15") -> ParsedMetar:
    """Parse METAR body & RMK groups into a structured ParsedMetar."""
    pm = ParsedMetar(obs_utc=obs_utc, report_type=report_type, raw_metar=raw)
    if not raw:
        return pm

    rmk_idx = raw.find("RMK")
    body = raw[:rmk_idx] if rmk_idx != -1 else raw
    rmk = raw[rmk_idx + 3:] if rmk_idx != -1 else ""

    m_td = _RE_TEMP_DEWP.search(body)
    if m_td:
        t_str = m_td.group(1)
        pm.temp_whole_c = float(-int(t_str[1:]) if t_str.startswith("M") else int(t_str))

    if rmk:
        m_t = _RE_TGROUP.search(rmk)
        if m_t:
            pm.temp_exact_c = _decode_signed_tenths_c(m_t.group(1))
            pm.dewp_exact_c = _decode_signed_tenths_c(m_t.group(2))
            # Per FMH-1 METAR standard, 1snTTT, 2snTTT, and 4snTTTsnTTT ALWAYS follow TsnTTTsnTTT;
            # restricting search to post-T avoids false matches on PK WND dddff/hhmm (e.g. 21030/2141)!
            post_t = rmk[m_t.end():]
        else:
            # Strip PK WND groups if TsnTTT is absent
            post_t = re.sub(r"\bPK\s+WND\s+\S+", "", rmk)

        m_1 = _RE_MAX6H.search(post_t)
        if m_1:
            pm.max6h_c = _decode_signed_tenths_c(m_1.group(1))

        m_2 = _RE_MIN6H.search(post_t)
        if m_2:
            pm.min6h_c = _decode_signed_tenths_c(m_2.group(1))

        m_4 = _RE_MAXMIN24H.search(post_t)
        if m_4:
            pm.max24h_c = _decode_signed_tenths_c(m_4.group(1))
            pm.min24h_c = _decode_signed_tenths_c(m_4.group(2))

        m_p = _RE_P1H.search(rmk)
        if m_p:
            val = int(m_p.group(1))
            if val == 0:
                pm.precip_1h_in = 0.0
                pm.precip_1h_trace = True
            else:
                pm.precip_1h_in = val / 100.0

        m_6 = _RE_P36H.search(rmk)
        if m_6:
            val = int(m_6.group(1))
            if val == 0:
                pm.precip_36h_in = 0.0
                pm.precip_36h_trace = True
            else:
                pm.precip_36h_in = val / 100.0

    return pm


@dataclass
class DayObsSummary:
    station_code: str
    target_date: dt.date
    as_of_utc: dt.datetime
    n_obs: int = 0
    latest_obs_utc: Optional[dt.datetime] = None
    latest_temp_f: Optional[float] = None
    hourly_whole_max_f: Optional[float] = None
    hourly_exact_max_f: Optional[float] = None
    speci_max_f: Optional[float] = None
    tgroup_max_f: Optional[float] = None
    max24h_f: Optional[float] = None
    hourly_whole_min_f: Optional[float] = None
    hourly_exact_min_f: Optional[float] = None
    speci_min_f: Optional[float] = None
    tgroup_min_f: Optional[float] = None
    min24h_f: Optional[float] = None
    precip_1h_sum_in: float = 0.0
    precip_36h_max_in: float = 0.0
    has_measurable_precip: bool = False
    has_trace_precip: bool = False
    first_measurable_precip_utc: Optional[dt.datetime] = None

    @property
    def best_max_f(self) -> Optional[float]:
        vals = [v for v in (self.tgroup_max_f, self.speci_max_f, self.hourly_exact_max_f, self.max24h_f) if v is not None]
        return max(vals) if vals else None

    @property
    def best_min_f(self) -> Optional[float]:
        vals = [v for v in (self.tgroup_min_f, self.speci_min_f, self.hourly_exact_min_f, self.min24h_f) if v is not None]
        return min(vals) if vals else None


def summarize_point_in_time(
    station: StationMeta,
    target_date: dt.date,
    obs_list: List[ParsedMetar],
    as_of_utc: Optional[dt.datetime] = None,
) -> DayObsSummary:
    """Aggregate METARs/SPECIs strictly up to as_of_utc within the station's LST day window."""
    day_start, day_end = lst_day_window_utc(station, target_date)
    if as_of_utc is None:
        as_of_utc = day_end
    cutoff = min(as_of_utc, day_end)

    out = DayObsSummary(station_code=station.code, target_date=target_date, as_of_utc=cutoff)

    h_whole: List[float] = []
    h_exact: List[float] = []
    sp_exact: List[float] = []
    tg_max: List[float] = []
    tg_min: List[float] = []

    for ob in obs_list:
        t = ob.obs_utc
        if t < day_start or t > cutoff:
            continue
        out.n_obs += 1
        if out.latest_obs_utc is None or t > out.latest_obs_utc:
            out.latest_obs_utc = t
            if ob.temp_f is not None:
                out.latest_temp_f = ob.temp_f

        is_hourly = ob.report_type in ("FM-15", "METAR")
        if is_hourly:
            if ob.temp_whole_f is not None:
                h_whole.append(ob.temp_whole_f)
            if ob.temp_f is not None:
                h_exact.append(ob.temp_f)

        if ob.temp_f is not None:
            sp_exact.append(ob.temp_f)
            tg_max.append(ob.temp_f)
            tg_min.append(ob.temp_f)

        # 6-hour T-group containment check: window is [t - 6h, t].
        # Only include if window start >= day_start - 15 min (zero bleed from prior LST day!)
        win6_start = t - dt.timedelta(hours=6)
        if win6_start >= day_start - dt.timedelta(minutes=15):
            if ob.max6h_f is not None:
                tg_max.append(ob.max6h_f)
            if ob.min6h_f is not None:
                tg_min.append(ob.min6h_f)

        # 24-hour 4snTTTsnTTT emitted near local midnight LST (within last 25 min of LST day)
        if ob.max24h_c is not None and t >= day_end - dt.timedelta(minutes=25):
            out.max24h_f = c_to_f(ob.max24h_c)
        if ob.min24h_c is not None and t >= day_end - dt.timedelta(minutes=25):
            out.min24h_f = c_to_f(ob.min24h_c)

        # Hourly precip Pxxxx: strictly inside LST day (t >= day_start + 55 min avoids 23:51-00:00 bleed)
        if ob.precip_1h_trace and t >= day_start + dt.timedelta(minutes=55):
            out.has_trace_precip = True
        if ob.precip_1h_in is not None and ob.precip_1h_in >= 0.01 and t >= day_start + dt.timedelta(minutes=55):
            out.precip_1h_sum_in += ob.precip_1h_in
            if not out.has_measurable_precip:
                out.has_measurable_precip = True
                out.first_measurable_precip_utc = t

        if ob.precip_36h_in is not None or ob.precip_36h_trace:
            syn_hr = (t + dt.timedelta(minutes=15)).hour
            lookback_h = 6 if (syn_hr % 6 == 0) else 3
            if t - dt.timedelta(hours=lookback_h) >= day_start - dt.timedelta(minutes=15):
                if ob.precip_36h_trace:
                    out.has_trace_precip = True
                if ob.precip_36h_in is not None and ob.precip_36h_in >= 0.01:
                    out.precip_36h_max_in = max(out.precip_36h_max_in, ob.precip_36h_in)
                    if not out.has_measurable_precip:
                        out.has_measurable_precip = True
                        out.first_measurable_precip_utc = t

    if h_whole:
        out.hourly_whole_max_f = max(h_whole)
        out.hourly_whole_min_f = min(h_whole)
    if h_exact:
        out.hourly_exact_max_f = max(h_exact)
        out.hourly_exact_min_f = min(h_exact)
    if sp_exact:
        out.speci_max_f = max(sp_exact)
        out.speci_min_f = min(sp_exact)
    if tg_max:
        out.tgroup_max_f = max(tg_max)
    if tg_min:
        out.tgroup_min_f = min(tg_min)
    return out


# ==============================================================================
# HISTORICAL DATA: NOAA LCD v2 (Full Year 2026)
# ==============================================================================

@dataclass
class OfficialDayRecord:
    date: dt.date
    tmax_f: Optional[int]
    tmin_f: Optional[int]
    prcp_in: Optional[float]
    prcp_trace: bool = False


def download_lcd_v2(station: StationMeta, year: int = 2026, force: bool = False) -> str:
    """Download and cache NOAA LCD v2 CSV for a station."""
    os.makedirs(CACHE_DIR, exist_ok=True)
    path = os.path.join(CACHE_DIR, f"LCD_{station.ghcn_id}_{year}.csv")
    if os.path.exists(path) and not force and os.path.getsize(path) > 10000:
        return path
    url = f"https://www.ncei.noaa.gov/oa/local-climatological-data/v2/access/{year}/LCD_{station.ghcn_id}_{year}.csv"
    r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=45)
    r.raise_for_status()
    with open(path, "w", encoding="utf-8") as f:
        f.write(r.text)
    return path


def load_lcd_v2(
    station: StationMeta,
    year: int = 2026,
    start_date: Optional[dt.date] = None,
    end_date: Optional[dt.date] = None,
) -> Tuple[Dict[dt.date, List[ParsedMetar]], Dict[dt.date, OfficialDayRecord]]:
    """Load parsed FM-15/FM-16 METARs (grouped by LST date) and SOD official daily records."""
    path = download_lcd_v2(station, year=year)
    lst_tz = dt.timezone(dt.timedelta(hours=station.std_utc_offset))

    by_date: Dict[dt.date, List[ParsedMetar]] = {}
    sod_by_date: Dict[dt.date, OfficialDayRecord] = {}

    with open(path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.DictReader(f)
        for row in reader:
            d_str = row.get("DATE", "")
            if len(d_str) < 10:
                continue
            try:
                d = dt.date(int(d_str[0:4]), int(d_str[5:7]), int(d_str[8:10]))
            except ValueError:
                continue
            if start_date and d < start_date:
                continue
            if end_date and d > end_date:
                continue

            rt = (row.get("REPORT_TYPE") or "").strip()
            if rt == "SOD":
                tmax_raw = (row.get("DailyMaximumDryBulbTemperature") or "").strip()
                tmin_raw = (row.get("DailyMinimumDryBulbTemperature") or "").strip()
                prcp_raw = (row.get("DailyPrecipitation") or "").strip()
                tmax_f = nws_round_f(c_to_f(float(tmax_raw))) if tmax_raw and tmax_raw not in ("M", "") else None
                tmin_f = nws_round_f(c_to_f(float(tmin_raw))) if tmin_raw and tmin_raw not in ("M", "") else None
                prcp_trace = (prcp_raw == "T")
                if prcp_raw == "T":
                    prcp_in = 0.0
                elif prcp_raw and prcp_raw not in ("M", ""):
                    prcp_in = round(float(prcp_raw) / 25.4, 2)
                else:
                    prcp_in = None
                sod_by_date[d] = OfficialDayRecord(
                    date=d, tmax_f=tmax_f, tmin_f=tmin_f, prcp_in=prcp_in, prcp_trace=prcp_trace
                )
            elif rt in ("FM-15", "FM-16"):
                try:
                    dt_lst = dt.datetime.fromisoformat(d_str).replace(tzinfo=lst_tz)
                    obs_utc = dt_lst.astimezone(dt.timezone.utc)
                except ValueError:
                    continue
                rem = row.get("REM") or ""
                pm = parse_metar_remarks(rem, obs_utc=obs_utc, report_type=rt)
                if pm.temp_exact_c is None and pm.temp_whole_c is None:
                    hdb = (row.get("HourlyDryBulbTemperature") or "").strip()
                    if hdb and hdb not in ("M", ""):
                        try:
                            pm.temp_exact_c = float(hdb)
                        except ValueError:
                            pass
                by_date.setdefault(d, []).append(pm)

    return by_date, sod_by_date


# ==============================================================================
# REAL-TIME DATA: AviationWeather.gov (+ NWS API fallback)
# ==============================================================================

def fetch_live_metars(station: StationMeta, hours: int = 48) -> List[ParsedMetar]:
    """Fetch recent live METARs & SPECIs from AviationWeather.gov (sub-2-min latency)."""
    url = f"https://aviationweather.gov/api/data/metar?ids={station.icao}&hours={hours}&format=json"
    try:
        r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=20)
        r.raise_for_status()
        data = r.json()
        out: List[ParsedMetar] = []
        for row in data:
            raw = row.get("rawOb") or ""
            obs_ts = row.get("obsTime")
            if obs_ts is not None:
                obs_utc = dt.datetime.fromtimestamp(int(obs_ts), tz=dt.timezone.utc)
            else:
                rt_str = row.get("reportTime", "").replace("Z", "+00:00")
                obs_utc = dt.datetime.fromisoformat(rt_str)
            rtype = "FM-16" if raw.startswith("SPECI") else "FM-15"
            out.append(parse_metar_remarks(raw, obs_utc=obs_utc, report_type=rtype))
        out.sort(key=lambda x: x.obs_utc)
        return out
    except Exception:
        url2 = f"https://api.weather.gov/stations/{station.icao}/observations?limit=100"
        r2 = requests.get(url2, headers={"User-Agent": USER_AGENT}, timeout=20)
        r2.raise_for_status()
        out = []
        for feat in r2.json().get("features", []):
            props = feat.get("properties", {})
            raw = props.get("rawMessage") or ""
            ts_str = (props.get("timestamp") or "").replace("Z", "+00:00")
            if not ts_str:
                continue
            obs_utc = dt.datetime.fromisoformat(ts_str).astimezone(dt.timezone.utc)
            rtype = "FM-16" if "SPECI" in raw else "FM-15"
            out.append(parse_metar_remarks(raw, obs_utc=obs_utc, report_type=rtype))
        out.sort(key=lambda x: x.obs_utc)
        return out


def get_live_day_summary(station_key: str, target_date: Optional[dt.date] = None) -> DayObsSummary:
    """Get live point-in-time observation summary for a station's LST day."""
    st = get_station(station_key)
    now_utc = dt.datetime.now(dt.timezone.utc)
    if target_date is None:
        lst_tz = dt.timezone(dt.timedelta(hours=st.std_utc_offset))
        target_date = now_utc.astimezone(lst_tz).date()
    obs = fetch_live_metars(st, hours=48)
    return summarize_point_in_time(st, target_date, obs, as_of_utc=now_utc)


if __name__ == "__main__":
    for code in ("NYC", "MDW", "DEN"):
        s = get_live_day_summary(code)
        lt = f"{s.latest_temp_f:.1f}F" if s.latest_temp_f is not None else "None"
        hm = f"{s.hourly_exact_max_f:.1f}F" if s.hourly_exact_max_f is not None else "None"
        tm = f"{s.tgroup_max_f:.1f}F" if s.tgroup_max_f is not None else "None"
        print(f"{code} ({s.target_date}): n_obs={s.n_obs}, latest={lt}, "
              f"hrly_max={hm}, tgroup_max={tm}, "
              f"precip_meas={s.has_measurable_precip} ({s.precip_1h_sum_in:.2f} in)")
