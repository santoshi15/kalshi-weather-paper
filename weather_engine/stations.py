#!/usr/bin/env python3
"""Station Registry & Exact Settlement Rule Map for Kalshi Weather Markets.

Covers top 18 US Kalshi weather cities with exact ICAO codes, NWS CLI station IDs,
NOAA GHCN / LCD v2 IDs, coordinates, elevation, IANA timezones, fixed Local Standard Time
(LST) UTC offsets for DST-safe Kalshi settlement boundaries, and exact settlement/trace rules.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from typing import Dict, Optional, Tuple


@dataclass(frozen=True)
class StationMeta:
    code: str                   # Short canonical code (e.g., "NYC", "MDW")
    name: str                   # Human-readable station name
    icao: str                   # 4-letter ICAO code (e.g., "KNYC", "KMDW")
    cli_id: str                 # Official NWS CLI product ID (e.g., "CLINYC", "CLIMDW")
    ghcn_id: str                # NOAA GHCN-Daily & LCD v2 station ID (e.g., "USW00094728")
    wfo: str                    # NWS Weather Forecast Office 3-letter code
    lat: float
    lon: float
    elev_ft: float
    iana_tz: str                # Civil timezone (observes DST except PHX)
    std_utc_offset: int         # Fixed Local Standard Time (LST) offset in hours (DST-safe!)
    kxhigh_series: str          # Kalshi daily high temperature series ticker
    kxlow_series: Optional[str] # Kalshi daily low temperature series ticker (if active)
    kxrain_suffix: str          # Suffix in KXRAIN-YYMONDD-{suffix} markets
    kxtemp_series: Optional[str] = None  # Hourly temperature series ticker (Synoptic Data)
    daily_settlement_source: str = "The Weather Company (weather.com/kalshi) / NWS CLI"
    hourly_settlement_source: Optional[str] = None
    notes: str = ""


# Exact Trace Precipitation / Snow Settlement Rules verified from Kalshi rules_primary:
TRACE_RULES: Dict[str, Dict[str, object]] = {
    "KXRAIN": {
        "trace_is_yes": False,
        "threshold_in": 0.01,
        "rule": "Measurable liquid precipitation >= 0.01 inch in LST calendar day; Trace (T) = NO.",
    },
    "KXSNOWDAYS": {
        "trace_is_yes": False,
        "threshold_in": 0.1,
        "rule": "Measurable snowfall >= 0.1 inch; Trace (T) = NO.",
    },
    "KXSNOWCHRISTMAS": {
        "trace_is_yes": True,
        "threshold_in": 0.0,
        "rule": "Any snowfall including Trace (T) = YES.",
    },
    "KXSNOWTHANKSGIVING": {
        "trace_is_yes": True,
        "threshold_in": 0.0,
        "rule": "Any snowfall including Trace (T) = YES.",
    },
}


# Top 18 Kalshi Weather Cities (ordered roughly by 90-day KXHIGH volume)
STATIONS: Dict[str, StationMeta] = {
    "NYC": StationMeta(
        code="NYC", name="New York Central Park", icao="KNYC", cli_id="CLINYC",
        ghcn_id="USW00094728", wfo="OKX", lat=40.7789, lon=-73.9692, elev_ft=154.0,
        iana_tz="America/New_York", std_utc_offset=-5,
        kxhigh_series="KXHIGHNY", kxlow_series="KXLOWTNYC", kxrain_suffix="NYC",
        kxtemp_series="KXTEMPNYCHS",
        hourly_settlement_source="Synoptic Data",
        notes="Urban park site; raw global NWP models exhibit ~2.5-3.4F cold bias.",
    ),
    "LAX": StationMeta(
        code="LAX", name="Los Angeles Intl Airport", icao="KLAX", cli_id="CLILAX",
        ghcn_id="USW00023174", wfo="LOX", lat=33.9425, lon=-118.4081, elev_ft=125.0,
        iana_tz="America/Los_Angeles", std_utc_offset=-8,
        kxhigh_series="KXHIGHLAX", kxlow_series="KXLOWTLAX", kxrain_suffix="LAX",
        kxtemp_series="KXTEMPLAXHS",
        hourly_settlement_source="Synoptic Data",
        notes="Coastal marine-layer site; sharp diurnal sea-breeze cutoff.",
    ),
    "MIA": StationMeta(
        code="MIA", name="Miami Intl Airport", icao="KMIA", cli_id="CLIMIA",
        ghcn_id="USW00012839", wfo="MFL", lat=25.7959, lon=-80.2870, elev_ft=29.0,
        iana_tz="America/New_York", std_utc_offset=-5,
        kxhigh_series="KXHIGHMIA", kxlow_series="KXLOWTMIA", kxrain_suffix="MIA",
        kxtemp_series="KXTEMPMIAH",
        hourly_settlement_source="Synoptic Data",
        notes="Tropical/urban airport; convective afternoon showers cause sharp drops.",
    ),
    "MDW": StationMeta(
        code="MDW", name="Chicago Midway Airport", icao="KMDW", cli_id="CLIMDW",
        ghcn_id="USW00014819", wfo="LOT", lat=41.7868, lon=-87.7522, elev_ft=620.0,
        iana_tz="America/Chicago", std_utc_offset=-6,
        kxhigh_series="KXHIGHCHI", kxlow_series="KXLOWTCHI", kxrain_suffix="CHI",
        kxtemp_series="KXTEMPCHIH",
        hourly_settlement_source="Synoptic Data",
        notes="CRITICAL: Kalshi Chicago settles on Midway (KMDW/CLIMDW), NOT O'Hare (KORD)!",
    ),
    "SFO": StationMeta(
        code="SFO", name="San Francisco Intl Airport", icao="KSFO", cli_id="CLISFO",
        ghcn_id="USW00023234", wfo="MTR", lat=37.6188, lon=-122.3750, elev_ft=13.0,
        iana_tz="America/Los_Angeles", std_utc_offset=-8,
        kxhigh_series="KXHIGHTSFO", kxlow_series="KXLOWTSFO", kxrain_suffix="SFO",
        notes="Bay-adjacent airport; strong microclimate gradient vs downtown SF.",
    ),
    "AUS": StationMeta(
        code="AUS", name="Austin-Bergstrom Intl Airport", icao="KAUS", cli_id="CLIAUS",
        ghcn_id="USW00013904", wfo="EWX", lat=30.1945, lon=-97.6699, elev_ft=542.0,
        iana_tz="America/Chicago", std_utc_offset=-6,
        kxhigh_series="KXHIGHAUS", kxlow_series="KXLOWTAUS", kxrain_suffix="AUS",
        kxtemp_series="KXTEMPAUSH",
        hourly_settlement_source="Synoptic Data",
    ),
    "DEN": StationMeta(
        code="DEN", name="Denver Intl Airport", icao="KDEN", cli_id="CLIDEN",
        ghcn_id="USW00003017", wfo="BOU", lat=39.8561, lon=-104.6737, elev_ft=5434.0,
        iana_tz="America/Denver", std_utc_offset=-7,
        kxhigh_series="KXHIGHDEN", kxlow_series="KXLOWTDEN", kxrain_suffix="DEN",
        notes="High-elevation plains airport; raw global models show warm bias (~+2.8F).",
    ),
    "ATL": StationMeta(
        code="ATL", name="Atlanta Hartsfield-Jackson Intl", icao="KATL", cli_id="CLIATL",
        ghcn_id="USW00013874", wfo="FFC", lat=33.6367, lon=-84.4281, elev_ft=1026.0,
        iana_tz="America/New_York", std_utc_offset=-5,
        kxhigh_series="KXHIGHTATL", kxlow_series="KXLOWTATL", kxrain_suffix="ATL",
    ),
    "PHL": StationMeta(
        code="PHL", name="Philadelphia Intl Airport", icao="KPHL", cli_id="CLIPHL",
        ghcn_id="USW00013739", wfo="PHI", lat=39.8721, lon=-75.2411, elev_ft=36.0,
        iana_tz="America/New_York", std_utc_offset=-5,
        kxhigh_series="KXHIGHPHIL", kxlow_series="KXLOWTPHIL", kxrain_suffix="PHIL",
    ),
    "DFW": StationMeta(
        code="DFW", name="Dallas/Fort Worth Intl Airport", icao="KDFW", cli_id="CLIDFW",
        ghcn_id="USW00003927", wfo="FWD", lat=32.8998, lon=-97.0403, elev_ft=607.0,
        iana_tz="America/Chicago", std_utc_offset=-6,
        kxhigh_series="KXHIGHTDAL", kxlow_series="KXLOWTDAL", kxrain_suffix="DAL",
    ),
    "PHX": StationMeta(
        code="PHX", name="Phoenix Sky Harbor Intl", icao="KPHX", cli_id="CLIPHX",
        ghcn_id="USW00023183", wfo="PSR", lat=33.4343, lon=-112.0116, elev_ft=1135.0,
        iana_tz="America/Phoenix", std_utc_offset=-7,
        kxhigh_series="KXHIGHTPHX", kxlow_series="KXLOWTPHX", kxrain_suffix="PHX",
        notes="Arizona does not observe DST; civil time == MST (UTC-7) year-round.",
    ),
    "SEA": StationMeta(
        code="SEA", name="Seattle-Tacoma Intl Airport", icao="KSEA", cli_id="CLISEA",
        ghcn_id="USW00024233", wfo="SEW", lat=47.4502, lon=-122.3088, elev_ft=433.0,
        iana_tz="America/Los_Angeles", std_utc_offset=-8,
        kxhigh_series="KXHIGHTSEA", kxlow_series="KXLOWTSEA", kxrain_suffix="SEA",
    ),
    "MSP": StationMeta(
        code="MSP", name="Minneapolis-St Paul Intl", icao="KMSP", cli_id="CLIMSP",
        ghcn_id="USW00014922", wfo="MPX", lat=44.8848, lon=-93.2223, elev_ft=841.0,
        iana_tz="America/Chicago", std_utc_offset=-6,
        kxhigh_series="KXHIGHTMIN", kxlow_series="KXLOWTMIN", kxrain_suffix="MSP",
    ),
    "HOU": StationMeta(
        code="HOU", name="Houston Hobby Airport", icao="KHOU", cli_id="CLIHOU",
        ghcn_id="USW00012918", wfo="HGX", lat=29.6454, lon=-95.2789, elev_ft=46.0,
        iana_tz="America/Chicago", std_utc_offset=-6,
        kxhigh_series="KXHIGHTHOU", kxlow_series="KXLOWTHOU", kxrain_suffix="HOU",
        notes="Settles on Houston Hobby (KHOU/CLIHOU), NOT George Bush Intercontinental (KIAH).",
    ),
    "BOS": StationMeta(
        code="BOS", name="Boston Logan Intl Airport", icao="KBOS", cli_id="CLIBOS",
        ghcn_id="USW00014739", wfo="BOX", lat=42.3656, lon=-71.0096, elev_ft=20.0,
        iana_tz="America/New_York", std_utc_offset=-5,
        kxhigh_series="KXHIGHTBOS", kxlow_series="KXLOWTBOS", kxrain_suffix="BOS",
        kxtemp_series="KXTEMPBOSH",
        hourly_settlement_source="Synoptic Data",
    ),
    "DCA": StationMeta(
        code="DCA", name="Washington Reagan National", icao="KDCA", cli_id="CLIDCA",
        ghcn_id="USW00013743", wfo="LWX", lat=38.8512, lon=-77.0402, elev_ft=15.0,
        iana_tz="America/New_York", std_utc_offset=-5,
        kxhigh_series="KXHIGHTDC", kxlow_series="KXLOWTDC", kxrain_suffix="DC",
        kxtemp_series="KXTEMPDCH",
        hourly_settlement_source="Synoptic Data",
    ),
    "OKC": StationMeta(
        code="OKC", name="Oklahoma City Will Rogers World", icao="KOKC", cli_id="CLIOKC",
        ghcn_id="USW00013967", wfo="OUN", lat=35.3931, lon=-97.6007, elev_ft=1295.0,
        iana_tz="America/Chicago", std_utc_offset=-6,
        kxhigh_series="KXHIGHTOKC", kxlow_series="KXLOWTOKC", kxrain_suffix="OKC",
    ),
    "LAS": StationMeta(
        code="LAS", name="Las Vegas Harry Reid Intl", icao="KLAS", cli_id="CLILAS",
        ghcn_id="USW00023169", wfo="VEF", lat=36.0840, lon=-115.1537, elev_ft=2181.0,
        iana_tz="America/Los_Angeles", std_utc_offset=-8,
        kxhigh_series="KXHIGHTLV", kxlow_series="KXLOWTLV", kxrain_suffix="LAS",
    ),
}

# Reverse lookup indices
SERIES_TO_STATION: Dict[str, StationMeta] = {}
ICAO_TO_STATION: Dict[str, StationMeta] = {}
RAIN_SUFFIX_TO_STATION: Dict[str, StationMeta] = {}

for _st in STATIONS.values():
    ICAO_TO_STATION[_st.icao] = _st
    SERIES_TO_STATION[_st.kxhigh_series] = _st
    if _st.kxlow_series:
        SERIES_TO_STATION[_st.kxlow_series] = _st
    if _st.kxtemp_series:
        SERIES_TO_STATION[_st.kxtemp_series] = _st
    RAIN_SUFFIX_TO_STATION[_st.kxrain_suffix] = _st


def get_station(key: str) -> StationMeta:
    """Lookup station by short code (NYC), ICAO (KNYC), series (KXHIGHNY), or rain suffix."""
    k = key.upper().strip()
    if k in STATIONS:
        return STATIONS[k]
    if k in ICAO_TO_STATION:
        return ICAO_TO_STATION[k]
    if k in SERIES_TO_STATION:
        return SERIES_TO_STATION[k]
    if k in RAIN_SUFFIX_TO_STATION:
        return RAIN_SUFFIX_TO_STATION[k]
    raise KeyError(f"Unknown station key: {key!r}")


def get_station_by_series(series_ticker: str) -> Optional[StationMeta]:
    return SERIES_TO_STATION.get(series_ticker.upper().strip())


def lst_day_window_utc(station: StationMeta, target_date: dt.date) -> Tuple[dt.datetime, dt.datetime]:
    """Return exact (start_utc, end_utc) for a station's NWS CLI / Kalshi LST calendar day.

    NWS Daily Climate Reports (CLI) ALWAYS run 00:00:00 to 23:59:59 Local Standard Time (LST),
    even during Daylight Saving Time (i.e. 01:00 to 00:59+1d civil time during DST).
    """
    lst_tz = dt.timezone(dt.timedelta(hours=station.std_utc_offset))
    start_lst = dt.datetime(target_date.year, target_date.month, target_date.day, 0, 0, 0, tzinfo=lst_tz)
    end_lst = start_lst + dt.timedelta(days=1) - dt.timedelta(seconds=1)
    return start_lst.astimezone(dt.timezone.utc), end_lst.astimezone(dt.timezone.utc)


def lst_hour_utc(station: StationMeta, target_date: dt.date, lst_hour: float) -> dt.datetime:
    """Convert a fractional LST hour (0..24) on target_date to UTC datetime."""
    lst_tz = dt.timezone(dt.timedelta(hours=station.std_utc_offset))
    base = dt.datetime(target_date.year, target_date.month, target_date.day, 0, 0, 0, tzinfo=lst_tz)
    return (base + dt.timedelta(hours=lst_hour)).astimezone(dt.timezone.utc)


if __name__ == "__main__":
    print(f"Registered {len(STATIONS)} Kalshi weather stations:")
    for code, st in STATIONS.items():
        s, e = lst_day_window_utc(st, dt.date(2026, 7, 15))
        print(f"  {code:3s} | {st.icao} | {st.cli_id:6s} | {st.ghcn_id} | LST=UTC{st.std_utc_offset:+d} | "
              f"HIGH={st.kxhigh_series:10s} | Jul15_UTC={s.strftime('%H:%M')}Z..{e.strftime('%H:%M')}Z")
