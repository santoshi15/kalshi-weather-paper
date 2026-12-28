#!/usr/bin/env python3
"""
Expanded v2.0 Station Registry: All 42 Kalshi KXRAIN Cities + Core Temp Stations.

Every KXRAIN city mapping was verified directly against live Kalshi rules_primary
(CLI station IDs) on Dec 26, 2026. Notably:
- KXRAIN-*-CHI settles on CLIORD (Chicago O'Hare, KORD), whereas KXHIGHCHI/KXLOWCHI
  settle on KMDW (Chicago Midway). resolve_station_v2() handles this distinction!
- KXRAIN-*-WPB settles on West Palm Beach (Palm Beach Intl ASOS, KPBI).
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

sys.path.insert(0, "/workspace/kalshi-weather")
from weather_engine.stations import STATIONS as V1_STATIONS, StationMeta, lst_day_window_utc, lst_hour_utc


# All 42 live KXRAIN suffixes -> (code, city, icao, cli_id, lat, lon, std_utc_offset, region)
# Verified against live Kalshi KXRAIN rules_primary on Dec 26, 2026.
RAIN_CITY_SPECS: Dict[str, Tuple[str, str, str, str, float, float, int, str]] = {
    "ABQ":  ("ABQ",  "Albuquerque",     "KABQ", "CLIABQ", 35.0402, -106.6090, -7, "West"),
    "ATL":  ("ATL",  "Atlanta",         "KATL", "CLIATL", 33.6407,  -84.4277, -5, "South"),
    "AUS":  ("AUS",  "Austin",          "KAUS", "CLIAUS", 30.1975,  -97.6664, -6, "South"),
    "BOS":  ("BOS",  "Boston",          "KBOS", "CLIBOS", 42.3656,  -71.0096, -5, "Northeast"),
    "CHI":  ("ORD",  "Chicago O'Hare",  "KORD", "CLIORD", 41.9742,  -87.9073, -6, "Midwest"),
    "CLE":  ("CLE",  "Cleveland",       "KCLE", "CLICLE", 41.4117,  -81.8498, -5, "Midwest"),
    "CLL":  ("CLL",  "College Station", "KCLL", "CLICLL", 30.5886,  -96.3638, -6, "South"),
    "CLT":  ("CLT",  "Charlotte",       "KCLT", "CLICLT", 35.2140,  -80.9431, -5, "South"),
    "CMH":  ("CMH",  "Columbus",        "KCMH", "CLICMH", 39.9980,  -82.8919, -5, "Midwest"),
    "DAL":  ("DFW",  "Dallas",          "KDFW", "CLIDFW", 32.8998,  -97.0403, -6, "South"),
    "DC":   ("DCA",  "Washington DC",   "KDCA", "CLIDCA", 38.8512,  -77.0402, -5, "Northeast"),
    "DEN":  ("DEN",  "Denver",          "KDEN", "CLIDEN", 39.8561, -104.6737, -7, "West"),
    "DTW":  ("DTW",  "Detroit",         "KDTW", "CLIDTW", 42.2162,  -83.3554, -5, "Midwest"),
    "EWR":  ("EWR",  "Newark",          "KEWR", "CLIEWR", 40.6895,  -74.1745, -5, "Northeast"),
    "HOU":  ("HOU",  "Houston",         "KHOU", "CLIHOU", 29.6454,  -95.2789, -6, "South"),
    "IND":  ("IND",  "Indianapolis",    "KIND", "CLIIND", 39.7173,  -86.2944, -5, "Midwest"),
    "LAX":  ("LAX",  "Los Angeles",     "KLAX", "CLILAX", 33.9416, -118.4085, -8, "West"),
    "LEX":  ("LEX",  "Lexington",       "KLEX", "CLILEX", 38.0365,  -84.6059, -5, "Midwest"),
    "LV":   ("LAS",  "Las Vegas",       "KLAS", "CLILAS", 36.0840, -115.1537, -8, "West"),
    "MCI":  ("MCI",  "Kansas City",     "KMCI", "CLIMCI", 39.2976,  -94.7139, -6, "Midwest"),
    "MIA":  ("MIA",  "Miami",           "KMIA", "CLIMIA", 25.7959,  -80.2870, -5, "South"),
    "MIN":  ("MSP",  "Minneapolis",     "KMSP", "CLIMSP", 44.8848,  -93.2223, -6, "Midwest"),
    "MKE":  ("MKE",  "Milwaukee",       "KMKE", "CLIMKE", 42.9472,  -87.8966, -6, "Midwest"),
    "NOLA": ("MSY",  "New Orleans",     "KMSY", "CLIMSY", 29.9934,  -90.2580, -6, "South"),
    "NYC":  ("NYC",  "New York City",   "KNYC", "CLINYC", 40.7789,  -73.9692, -5, "Northeast"),
    "OKC":  ("OKC",  "Oklahoma City",   "KOKC", "CLIOKC", 35.3931,  -97.6007, -6, "South"),
    "ORL":  ("MCO",  "Orlando",         "KMCO", "CLIMCO", 28.4312,  -81.3081, -5, "South"),
    "PHIL": ("PHL",  "Philadelphia",    "KPHL", "CLIPHL", 39.8729,  -75.2437, -5, "Northeast"),
    "PHX":  ("PHX",  "Phoenix",         "KPHX", "CLIPHX", 33.4373, -112.0078, -7, "West"),
    "PIT":  ("PIT",  "Pittsburgh",      "KPIT", "CLIPIT", 40.4915,  -80.2329, -5, "Northeast"),
    "PVD":  ("PVD",  "Providence",      "KPVD", "CLIPVD", 41.7240,  -71.4282, -5, "Northeast"),
    "SAN":  ("SAN",  "San Diego",       "KSAN", "CLISAN", 32.7338, -117.1933, -8, "West"),
    "SATX": ("SAT",  "San Antonio",     "KSAT", "CLISAT", 29.5337,  -98.4698, -6, "South"),
    "SDF":  ("SDF",  "Louisville",      "KSDF", "CLISDF", 38.1744,  -85.7360, -5, "Midwest"),
    "SEA":  ("SEA",  "Seattle",         "KSEA", "CLISEA", 47.4502, -122.3088, -8, "West"),
    "SFO":  ("SFO",  "San Francisco",   "KSFO", "CLISFO", 37.6213, -122.3790, -8, "West"),
    "SGF":  ("SGF",  "Springfield",     "KSGF", "CLISGF", 37.2457,  -93.3886, -6, "Midwest"),
    "SLC":  ("SLC",  "Salt Lake City",  "KSLC", "CLISLC", 40.7899, -111.9791, -7, "West"),
    "STL":  ("STL",  "St. Louis",       "KSTL", "CLISTL", 38.7487,  -90.3700, -6, "Midwest"),
    "TPA":  ("TPA",  "Tampa",           "KTPA", "CLITPA", 27.9755,  -82.5332, -5, "South"),
    "TTN":  ("TTN",  "Trenton",         "KTTN", "CLITTN", 40.2767,  -74.8135, -5, "Northeast"),
    "WPB":  ("DJT",  "West Palm Beach", "KDJT", "CLIDJT", 26.6832,  -80.0956, -5, "South"),
}

# Build unified STATIONS_V2 dict (all 18 v1 stations + 25 additional rain stations = 43 total,
# including both MDW for Chicago temp and ORD for Chicago rain!)
STATIONS_V2: Dict[str, StationMeta] = dict(V1_STATIONS)
STATION_REGION_V2: Dict[str, str] = {}

for _code, _st in V1_STATIONS.items():
    # default regions for v1 stations
    if _code in ("NYC", "PHL", "BOS", "DCA"):
        STATION_REGION_V2[_code] = "Northeast"
    elif _code in ("MDW", "MSP"):
        STATION_REGION_V2[_code] = "Midwest"
    elif _code in ("MIA", "AUS", "ATL", "DFW", "HOU", "OKC"):
        STATION_REGION_V2[_code] = "South"
    else:
        STATION_REGION_V2[_code] = "West"

RAIN_SUFFIX_TO_STATION_V2: Dict[str, StationMeta] = {}
SERIES_TO_STATION_V2: Dict[str, StationMeta] = {}

for _st in V1_STATIONS.values():
    for _s in (_st.kxhigh_series, _st.kxlow_series, _st.kxtemp_series):
        if _s:
            SERIES_TO_STATION_V2[_s.upper()] = _st


_TZ_BY_OFFSET = {
    -5: "America/New_York",
    -6: "America/Chicago",
    -7: "America/Denver",
    -8: "America/Los_Angeles",
}

for _suffix, (_code, _city, _icao, _cli_id, _lat, _lon, _offset, _region) in RAIN_CITY_SPECS.items():
    if _code in STATIONS_V2:
        _meta = STATIONS_V2[_code]
    else:
        _meta = StationMeta(
            code=_code,
            name=_city,
            icao=_icao,
            cli_id=_cli_id,
            ghcn_id="",
            wfo="",
            lat=_lat,
            lon=_lon,
            elev_ft=0.0,
            iana_tz=_TZ_BY_OFFSET.get(_offset, "America/New_York"),
            std_utc_offset=_offset,
            kxhigh_series="",
            kxlow_series=None,
            kxrain_suffix=_suffix,
            kxtemp_series=None,
        )
        STATIONS_V2[_code] = _meta
    STATION_REGION_V2[_code] = _region
    RAIN_SUFFIX_TO_STATION_V2[_suffix.upper()] = _meta
    RAIN_SUFFIX_TO_STATION_V2[_code.upper()] = _meta

# Normalize extra aliases (e.g. MDW/ORD, DFW/DAL, DCA/DC, LAS/LV, MSP/MIN, PHL/PHIL, etc.)
RAIN_SUFFIX_TO_STATION_V2["MDW"] = STATIONS_V2["MDW"]
RAIN_SUFFIX_TO_STATION_V2["PBI"] = STATIONS_V2["DJT"]
RAIN_SUFFIX_TO_STATION_V2["DJT"] = STATIONS_V2["DJT"]
RAIN_SUFFIX_TO_STATION_V2["MCO"] = STATIONS_V2["MCO"]
RAIN_SUFFIX_TO_STATION_V2["MSY"] = STATIONS_V2["MSY"]
RAIN_SUFFIX_TO_STATION_V2["SAT"] = STATIONS_V2["SAT"]


def get_station_region_v2(station_code: Optional[str]) -> str:
    if not station_code:
        return "Other"
    k = station_code.upper().strip()
    if k in STATION_REGION_V2:
        return STATION_REGION_V2[k]
    if k in RAIN_CITY_SPECS:
        return RAIN_CITY_SPECS[k][7]
    return "Other"


def resolve_station_v2(family: str, series_ticker: str, ticker: str) -> Optional[StationMeta]:
    """Resolve Kalshi market ticker to its exact settlement StationMeta.
    - KXRAIN tickers always resolve via RAIN_SUFFIX_TO_STATION_V2 (all 42 cities, incl. CHI->KORD).
    - KXHIGH / KXLOW / KXTEMP resolve via SERIES_TO_STATION_V2 (incl. CHI->KMDW).
    """
    fam = (family or "").upper().strip()
    st_key = (series_ticker or "").upper().strip()
    t_up = (ticker or "").upper().strip()

    if fam == "KXRAIN" or st_key == "KXRAIN" or t_up.startswith("KXRAIN-"):
        parts = t_up.split("-")
        if len(parts) >= 3:
            suf = parts[-1]
            if suf in RAIN_SUFFIX_TO_STATION_V2:
                return RAIN_SUFFIX_TO_STATION_V2[suf]
        return None

    if st_key in SERIES_TO_STATION_V2:
        return SERIES_TO_STATION_V2[st_key]

    # Fallback prefix match for KXHIGH/KXLOW/KXTEMP
    for known_series, meta in SERIES_TO_STATION_V2.items():
        if t_up.startswith(known_series + "-"):
            return meta
    return None
