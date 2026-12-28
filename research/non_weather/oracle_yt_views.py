#!/usr/bin/env python3
"""
Free Live YouTube Charts Oracle for Kalshi KXYTVIEWSW & KXYTVIEWSHIGH.
Uses headless Chrome (Playwright) against Kalshi's EXACT official settlement source
(https://charts.youtube.com, Global daily views per artist) with zero paid APIs.
Compares live running-max daily global views against currently open Kalshi strikes.
"""
import json, os, re, sys, time, datetime as dt
import urllib.request, urllib.parse
from playwright.sync_api import sync_playwright

KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"
CHROME_PATH = "/usr/bin/google-chrome"

# Verified Freebase/Knowledge-Graph MIDs for major Kalshi KXYTVIEWS artists
# (also auto-discovered via charts.youtube.com search or TopArtists chart)
KNOWN_MIDS = {
    "justin bieber": "/m/06w2sn5",
    "taylor swift": "/m/0dl567",
    "bad bunny": "/g/11gdq1577_",
    "fuerza regida": "/g/11f66f51c0",
    "the weeknd": "/m/0gjdn4c",
    "bruno mars": "/m/0c0018b",
    "billie eilish": "/g/11f157098_",
    "drake": "/m/05mt_q",
    "sabrina carpenter": "/m/0y62j1d",
    "lady gaga": "/m/0478__m",
    "eminem": "/m/01vs_v8",
    "rihanna": "/m/06mt91",
    "ariana grande": "/m/09t49",
    "shakira": "/m/013_1c",
    "kendrick lamar": "/m/0g9x698",
    "karol g": "/g/11b6_v07_7",
    "peso pluma": "/g/11r_t7p3w6",
    "bts": "/m/0w68qx3",
    "blackpink": "/g/11byzf3gtr",
    "coldplay": "/m/01p3s",
    "ed sheeran": "/m/0g9x598",
    "tate mcrae": "/g/11cs4tyyr8",  # verified 2026-12-27 on charts.youtube.com (28 daily views)
}

def kget(path, params=None):
    url = KALSHI_BASE + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "kalshi-yt-oracle/1.0"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read())

def extract_artist_from_title(title):
    m = re.search(r"Will\s+(.+?)\s+have\s+above", title or "", re.I)
    return m.group(1).strip() if m else None

def parse_window_dates(rules, title):
    txt = f"{rules or ''} {title or ''}"
    months = {
        "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
        "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12
    }
    m = re.search(r"during\s+([A-Za-z]+)\s+(\d{1,2}),\s*(\d{4})\s*-\s*([A-Za-z]+)\s+(\d{1,2}),\s*(\d{4})", txt, re.I)
    if m:
        s = dt.date(int(m.group(3)), months[m.group(1).lower()], int(m.group(2)))
        e = dt.date(int(m.group(6)), months[m.group(4).lower()], int(m.group(5)))
        return s.isoformat(), e.isoformat()
    m2 = re.search(r"during\s+([A-Za-z]+)\s+(\d{4})", txt, re.I)
    if m2:
        y = int(m2.group(2)); mon = months[m2.group(1).lower()]
        s = dt.date(y, mon, 1)
        nxt = dt.date(y + 1, 1, 1) if mon == 12 else dt.date(y, mon + 1, 1)
        e = nxt - dt.timedelta(days=1)
        return s.isoformat(), e.isoformat()
    return None, None

def walk_daily_views(obj, out):
    """Recursively find daily view arrays in YouTube Charts browse JSON."""
    if isinstance(obj, dict):
        # Look for date + views / count pairs
        if "views" in obj and ("date" in obj or "timePeriod" in obj or "timestamp" in obj or "startDate" in obj):
            out.append(obj)
        if "metricValues" in obj or "dataPoints" in obj or "dailyViews" in obj or "viewsPerDay" in obj:
            out.append(obj)
        for v in obj.values():
            walk_daily_views(v, out)
    elif isinstance(obj, list):
        for item in obj:
            walk_daily_views(item, out)

def fetch_yt_charts_artists(artist_names):
    """
    Use one headless Chrome session to:
    1. Load charts.youtube.com/charts/TopArtists/global/weekly to map artist names -> MIDs.
    2. Navigate to each artist's insights page to capture their exact Global daily views JSON.
    """
    results = {}
    mid_map = dict(KNOWN_MIDS)

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            executable_path=(CHROME_PATH if os.path.exists(CHROME_PATH) else None),
            args=["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"]
        )
        ctx = browser.new_context(
            viewport={"width": 1280, "height": 800},
            locale="en-US",
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        )
        try:
            ctx.add_cookies([{"name": "SOCS", "value": "CAESHAgBEhJnd3NfMjAyMzA4MTAtMF9SQzIaAmVuIAEaBgiAo_CmBg", "domain": ".youtube.com", "path": "/"}])
        except Exception:
            pass
        page = ctx.new_page()

        # Step 1: Load weekly top artists to discover MIDs for all top 100 global artists
        top_json = []
        def on_top(resp):
            if "youtubei/v1/browse" in resp.url and resp.status == 200:
                try:
                    top_json.append(resp.json())
                except Exception:
                    pass
        page.on("response", on_top)
        page.goto("https://charts.youtube.com/charts/TopArtists/global/weekly", wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(4500)
        page.remove_listener("response", on_top)

        # Extract artist name -> mid from top_json
        def extract_mids(obj):
            if isinstance(obj, dict):
                if "name" in obj and "mid" in obj and isinstance(obj["name"], str) and isinstance(obj["mid"], str):
                    mid_map[obj["name"].lower().strip()] = obj["mid"]
                for v in obj.values():
                    extract_mids(v)
            elif isinstance(obj, list):
                for x in obj:
                    extract_mids(x)
        for tj in top_json:
            extract_mids(tj)

        print(f"Discovered {len(mid_map)} artist MIDs from YouTube Charts.", file=sys.stderr)

        # Step 2: Fetch each target artist's insights page
        for name in artist_names:
            mid = mid_map.get(name.lower().strip())
            if not mid:
                results[name] = {"error": "mid_not_found"}
                continue
            captured = []
            def on_art(resp):
                if "youtubei/v1/browse" in resp.url and resp.status == 200:
                    try:
                        captured.append(resp.json())
                    except Exception:
                        pass
            page.on("response", on_art)
            enc_mid = urllib.parse.quote(mid, safe="")
            url = f"https://charts.youtube.com/artist/{enc_mid}"
            page.goto(url, wait_until="domcontentloaded", timeout=30000)
            page.wait_for_timeout(4500)
            page.remove_listener("response", on_art)

            daily = {}
            for cj in captured:
                # Parse YouTube Charts insights structure: look for date strings YYYY-MM-DD or YYYYMMDD + numeric views
                s = json.dumps(cj)
                # Pattern for timeSeries / viewCount data points
                # Dump keys on first artist if needed
                def scan_ts(obj):
                    if isinstance(obj, dict):
                        # Common YT Charts daily series: {"date": "2026-12-24", "views": "21543210"} or {"startTime": ..., "views": ...}
                        for dk in ("date", "day", "startDate", "timePeriod"):
                            if dk in obj and isinstance(obj[dk], str) and re.match(r"^\d{4}-?\d{2}-?\d{2}", obj[dk]):
                                for vk in ("views", "viewCount", "count", "value"):
                                    if vk in obj:
                                        try:
                                            v = int(str(obj[vk]).replace(",", ""))
                                            dstr = obj[dk][:10]
                                            if len(dstr) == 8 and "-" not in dstr:
                                                dstr = f"{dstr[:4]}-{dstr[4:6]}-{dstr[6:8]}"
                                            if v > 10000:
                                                daily[dstr] = max(daily.get(dstr, 0), v)
                                        except Exception:
                                            pass
                        # Also handle parallel arrays: dates/labels + values
                        for v in obj.values():
                            scan_ts(v)
                    elif isinstance(obj, list):
                        for x in obj:
                            scan_ts(x)
                scan_ts(cj)

            results[name] = {
                "mid": mid,
                "url": url,
                "captured_responses": len(captured),
                "daily_views": dict(sorted(daily.items())),
                "raw_sample": json.dumps(captured[0])[:600] if (captured and not daily) else ""
            }
        browser.close()
    return results

def scan_live_yt():
    j = kget("/markets", {"series_ticker": "KXYTVIEWSW", "status": "open", "limit": 200})
    mkts = j.get("markets") or []
    by_ev = {}
    for m in mkts:
        ev = m["event_ticker"]
        artist = extract_artist_from_title(m.get("title"))
        if not artist: continue
        ws, we = parse_window_dates(m.get("rules_primary"), m.get("title"))
        by_ev.setdefault(ev, {"artist": artist, "title": m["title"], "close_time": m["close_time"], "w_start": ws, "w_end": we, "markets": []})
        by_ev[ev]["markets"].append(m)

    # Pick top 4 active artists by total market volume
    ev_vols = []
    for ev, info in by_ev.items():
        v = sum(float(m.get("volume_fp") or 0) for m in info["markets"])
        ev_vols.append((v, ev, info))
    ev_vols.sort(reverse=True)
    top_evs = ev_vols[:4]
    artists = list(dict.fromkeys(info["artist"] for _, _, info in top_evs))
    print(f"Querying live YouTube Charts for top active KXYTVIEWSW artists: {artists}")
    oracle = fetch_yt_charts_artists(artists)

    for v, ev, info in top_evs:
        art = info["artist"]
        od = oracle.get(art, {})
        dv = od.get("daily_views") or {}
        ws, we = info["w_start"], info["w_end"]
        in_win = {d: val for d, val in dv.items() if (not ws or d >= ws) and (not we or d <= we)}
        max_so_far = max(in_win.values()) if in_win else 0
        print(f"\n=== {ev} | {art} | window={ws}..{we} | close={info['close_time']} | ev_vol={v:.0f} ===")
        print(f"  Oracle MID={od.get('mid')} captured={od.get('captured_responses')} total_days={len(dv)} in_window_days={len(in_win)} max_so_far={max_so_far:,}")
        if in_win:
            for d, val in sorted(in_win.items()):
                print(f"    {d}: {val:,}")
        elif od.get("raw_sample"):
            print(f"  [DEBUG raw_sample]: {od['raw_sample']}")
        # Compare against active strikes
        if max_so_far > 0:
            for m in sorted(info["markets"], key=lambda x: float(x.get("floor_strike") or 0)):
                k = float(m.get("floor_strike") or 0)
                yb = float(m.get("yes_bid_dollars") or 0)
                ya = float(m.get("yes_ask_dollars") or 1)
                mv = float(m.get("volume_fp") or 0)
                if mv > 0 or (yb > 0.02 and ya < 0.98):
                    locked = "LOCKED YES!" if max_so_far > k else f"need +{k - max_so_far:,.0f}"
                    flag = " <-- LIVE MISPRICING!" if (max_so_far > k and ya <= 0.96) else ""
                    print(f"    {m['ticker']:30s} >{k/1e6:5.2f}M | Bid/Ask={yb*100:4.1f}/{ya*100:4.1f}c | Vol={mv:6.0f} | {locked}{flag}")

if __name__ == "__main__":
    scan_live_yt()
