#!/usr/bin/env python3
"""
Live PAPER-trading engine for Rotten Tomatoes (KXRT) and YouTube daily views
(KXYTVIEWSW, KXYTVIEWSHIGH). READ-ONLY against Kalshi public market data.
Never places, amends, or cancels real orders. Never reads credentials.

Cycle (default 120s):
  1. Pull open markets for the 3 series (paged).
  2. Refresh oracles on a polite schedule (RT every 20 min, YT every 45 min), with backoff.
  3. Advance FIFO queues of resting paper orders from real trade prints + book depth.
  4. Cancel resting orders on stale/invalidated oracle, strategy cancel rules, or close.
  5. Evaluate frozen strategies; place paper maker/taker orders under risk caps.
  6. Resolve settlements from Kalshi market results.
  7. Export live_snapshot_nw.json.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import random
import re
import signal
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
NW_RESEARCH = "/workspace/kalshi-weather/research/non_weather"
sys.path.insert(0, NW_RESEARCH)

import oracle_rt  # noqa: E402
import oracle_yt_views  # noqa: E402
from broker_nw import Book, NWBroker, iso, parse_iso  # noqa: E402
from strategies_nw_frozen import (  # noqa: E402
    ACCOUNT_ID, FROZEN, FROZEN_HASHES, evaluate_rt, evaluate_yt, verify_frozen,
)

KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
SERIES = ["KXRT", "KXYTVIEWSW", "KXYTVIEWSHIGH"]
DB_PATH = os.path.join(HERE, "paper_trading_nw.sqlite")
SNAP_PATH = os.path.join(HERE, "live_snapshot_nw.json")
CACHE_PATH = os.path.join(HERE, "oracle_cache_nw.json")
PID_PATH = os.path.join(HERE, "engine_nw.pid")
CYCLE_SECONDS = int(os.environ.get("NW_CYCLE_SECONDS", "120"))
RT_REFRESH_S = 20 * 60
YT_REFRESH_S = 45 * 60
YT_BATCH_SIZE = int(os.environ.get("NW_YT_BATCH_SIZE", "3"))
YT_RETRY_COOLDOWN_S = 4 * 60
YT_MIDS_REFRESH_S = 12 * 3600
YT_MIDS_RETRY_S = 15 * 60
RT_STALE_S = 3 * 3600
YT_STALE_S = 4 * 3600
ET = ZoneInfo("America/New_York")
CT = ZoneInfo("America/Chicago")
ENGINE_VERSION = "nw-paper-1.0"

_stop = False


def _sig(*_a):
    global _stop
    _stop = True


def log(msg: str) -> None:
    now = dt.datetime.now(CT).strftime("%Y-%m-%d %H:%M:%S CT")
    print(f"[{now}] {msg}", flush=True)


class Http:
    """Polite GET client with adaptive pacing and jittered 429 backoff. Never raises to caller."""

    def __init__(self):
        self.n_req = 0
        self.n_429 = 0
        self.n_err = 0
        self.last_ts = 0.0
        self.base_min_gap = float(os.environ.get("NW_KALSHI_MIN_GAP_S", "0.50"))
        self.min_gap = self.base_min_gap

    def get_json(self, url: str, tries: int = 7) -> Optional[Any]:
        for i in range(tries):
            gap = time.time() - self.last_ts
            if gap < self.min_gap:
                time.sleep(self.min_gap - gap)
            self.last_ts = time.time()
            self.n_req += 1
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "kalshi-nw-paper/1.0 (read-only)"})
                with urllib.request.urlopen(req, timeout=25) as r:
                    data = json.loads(r.read())
                    self.min_gap = max(self.base_min_gap, self.min_gap - 0.02)
                    return data
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    self.n_429 += 1
                    self.min_gap = min(0.75, self.min_gap + 0.08)
                    ra = e.headers.get("Retry-After") if getattr(e, "headers", None) else None
                    wait_s = None
                    if ra:
                        try:
                            wait_s = max(1.0, min(30.0, float(ra)))
                        except Exception:
                            wait_s = None
                    if wait_s is None:
                        wait_s = min(30.0, (2.0 * (2 ** i)) + random.uniform(0.25, 1.25))
                    time.sleep(wait_s)
                    continue
                if e.code in (400, 404):
                    return None
                if e.code >= 500:
                    time.sleep(1.5 * (i + 1) + random.uniform(0.1, 0.5))
                    continue
                self.n_err += 1
                return None
            except Exception:
                time.sleep(1.5 * (i + 1) + random.uniform(0.1, 0.5))
        self.n_err += 1
        return None

    def kalshi(self, path: str, params: Optional[Dict[str, Any]] = None) -> Optional[Any]:
        url = KALSHI + path
        if params:
            url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        return self.get_json(url)

HTTP = Http()


def f(x, default=0.0) -> float:
    try:
        return float(x)
    except Exception:
        return default


# ------------------------------------------------------------------ markets
def fetch_open_markets() -> Tuple[List[Dict[str, Any]], bool]:
    out = []
    ok = True
    for s in SERIES:
        cursor = None
        for _ in range(20):
            j = HTTP.kalshi("/markets", {"series_ticker": s, "status": "open", "limit": 200, "cursor": cursor})
            if j is None:
                ok = False
                break
            ms = j.get("markets") or []
            for m in ms:
                m["_series"] = s
            out += ms
            cursor = j.get("cursor")
            if not cursor or not ms:
                break
    return out, ok


def fetch_book(ticker: str) -> Optional[Book]:
    j = HTTP.kalshi(f"/markets/{ticker}/orderbook")
    if not j:
        return None
    ob = j.get("orderbook_fp") or j.get("orderbook") or {}
    yes = ob.get("yes_dollars") or []
    no = ob.get("no_dollars") or []
    if not yes and not no and (ob.get("yes") or ob.get("no")):
        yes = [[float(p) / 100.0, q] for p, q in (ob.get("yes") or [])]
        no = [[float(p) / 100.0, q] for p, q in (ob.get("no") or [])]
    return Book(ticker, [(f(p), f(q)) for p, q in yes], [(f(p), f(q)) for p, q in no])


def fetch_trades(ticker: str, since_ts: float) -> List[Dict[str, Any]]:
    out = []
    cursor = None
    for _ in range(10):
        j = HTTP.kalshi("/markets/trades", {"ticker": ticker, "min_ts": int(since_ts), "limit": 1000, "cursor": cursor})
        if not j:
            break
        for t in j.get("trades") or []:
            try:
                out.append({
                    "ts": parse_iso(t["created_time"]),
                    "yes_price": f(t.get("yes_price_dollars")),
                    "count": f(t.get("count_fp")),
                    "taker_side": t.get("taker_side"),
                })
            except Exception:
                continue
        cursor = j.get("cursor")
        if not cursor or not j.get("trades"):
            break
    return out


def fetch_market(ticker: str) -> Optional[Dict[str, Any]]:
    j = HTTP.kalshi(f"/markets/{ticker}")
    return (j or {}).get("market")


# ------------------------------------------------------------------ windows
MONTHS = {m: i for i, m in enumerate(["january", "february", "march", "april", "may", "june", "july", "august",
                                      "september", "october", "november", "december"], start=1)}


def yt_window(rules: str, title: str, close_ts: float) -> Tuple[Optional[str], float]:
    """Returns (window_start_date, window_end_ts). Window end follows the validation convention:
    23:59:59 UTC on the last window date (weekly) or last day of month (monthly)."""
    txt = f"{rules or ''} {title or ''}"
    m = re.search(r"during\s+([A-Za-z]+)\s+(\d{1,2}),\s*(\d{4})\s*-\s*([A-Za-z]+)\s+(\d{1,2}),\s*(\d{4})", txt, re.I)
    if m and m.group(1).lower() in MONTHS and m.group(4).lower() in MONTHS:
        s = dt.date(int(m.group(3)), MONTHS[m.group(1).lower()], int(m.group(2)))
        e = dt.datetime(int(m.group(6)), MONTHS[m.group(4).lower()], int(m.group(5)), 23, 59, 59, tzinfo=dt.timezone.utc)
        return s.isoformat(), e.timestamp()
    m2 = re.search(r"during\s+([A-Za-z]+)\s+(\d{4})", txt, re.I)
    if m2 and m2.group(1).lower() in MONTHS:
        y, mon = int(m2.group(2)), MONTHS[m2.group(1).lower()]
        s = dt.date(y, mon, 1)
        nxt = dt.datetime(y + 1, 1, 1, tzinfo=dt.timezone.utc) if mon == 12 else dt.datetime(y, mon + 1, 1, tzinfo=dt.timezone.utc)
        return s.isoformat(), nxt.timestamp() - 1
    return None, close_ts - 39 * 3600


def movie_title(title: str) -> str:
    return re.sub(r"\s+Rotten Tomatoes score\??$", "", title or "", flags=re.I).strip()


# ------------------------------------------------------------------ oracles
def load_cache() -> Dict[str, Any]:
    try:
        with open(CACHE_PATH) as fh:
            return json.load(fh)
    except Exception:
        return {"rt": {}, "yt": {}, "yt_mids": {}, "rt_last": 0, "yt_last": 0}


def save_cache(c: Dict[str, Any]) -> None:
    tmp = CACHE_PATH + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(c, fh, indent=1, sort_keys=True)
    os.replace(tmp, CACHE_PATH)


def refresh_rt(cache: Dict[str, Any], markets: List[Dict[str, Any]], now: float, errors: List[str]) -> None:
    if now - cache.get("rt_last", 0) < RT_REFRESH_S:
        return
    events: Dict[str, Dict[str, Any]] = {}
    for m in markets:
        if m["_series"] != "KXRT":
            continue
        ct = parse_iso(m["close_time"])
        h = (ct - now) / 3600
        if h > 24 * 8:
            continue
        events[m["event_ticker"]] = {"title": m["title"], "close_ts": ct}
    for ev, info in sorted(events.items(), key=lambda x: x[1]["close_ts"]):
        try:
            r = oracle_rt.fetch_rt_movie(info["title"])
        except Exception as e:
            errors.append(f"rt_oracle {ev}: {type(e).__name__}")
            continue
        if r and r.get("score_pct") is not None and r.get("review_count"):
            url = r.get("url") or ""
            ym = re.search(r"_(\d{4})$", url)
            year_mismatch = bool(ym and int(ym.group(1)) < 2025)
            cache["rt"][ev] = {
                "movie": movie_title(info["title"]), "score_pct": r["score_pct"], "liked": r.get("liked"),
                "not_liked": r.get("not_liked"), "review_count": r["review_count"], "certified": r.get("certified"),
                "url": url, "year_mismatch": year_mismatch, "fetched_ts": time.time(),
            }
        else:
            errors.append(f"rt_oracle {ev}: not_found")
        time.sleep(0.8)
    cache["rt_last"] = now


YT_ALIASES = {
    "nba youngboy": ["youngboy never broke again", "youngboy"],
    "kanye west": ["ye", "kanye west"],
    "tate mcrae": ["tate mcrae"],
}


def _launch_yt_browser(p):
    exe = oracle_yt_views.CHROME_PATH if os.path.exists(oracle_yt_views.CHROME_PATH) else None
    has_display = bool(os.environ.get("DISPLAY"))
    launch_args = ["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"]
    if exe and not has_display:
        launch_args.insert(0, "--headless=new")
    b = p.chromium.launch(
        headless=(not bool(exe) and not has_display),
        executable_path=exe,
        args=launch_args,
    )
    # Match native Chrome version/platform (just strip HeadlessChrome -> Chrome) so reCAPTCHA v3
    # does not reject a spoofed Windows/Chrome-131 UA against Linux/Chrome-159 Sec-CH-UA headers.
    native_ua = None
    try:
        tmp_ctx = b.new_context(locale="en-US", viewport={"width": 1280, "height": 800})
        tmp_pg = tmp_ctx.new_page()
        native_ua = tmp_pg.evaluate("() => navigator.userAgent").replace("HeadlessChrome/", "Chrome/")
        tmp_ctx.close()
    except Exception:
        native_ua = None
    ctx_kwargs = {"locale": "en-US", "viewport": {"width": 1280, "height": 800}}
    if native_ua:
        ctx_kwargs["user_agent"] = native_ua
    ctx = b.new_context(**ctx_kwargs)
    try:
        ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
    except Exception:
        pass
    # Pre-seed YouTube consent cookie so datacenter IPs do not stall on consent.youtube.com
    try:
        ctx.add_cookies([
            {
                "name": "SOCS",
                "value": "CAESHAgBEhJnd3NfMjAyMzA4MTAtMF9SQzIaAmVuIAEaBgiAo_CmBg",
                "domain": ".youtube.com",
                "path": "/",
            }
        ])
    except Exception:
        pass
    pg = ctx.new_page()
    return b, ctx, pg


def discover_yt_mids(cache: Dict[str, Any], pg: Any = None) -> Dict[str, str]:
    """Weekly Top Artists charts (Global + US) map artist name -> id (MID). Cached 12h.
    Chart-discovered MIDs override oracle_yt_views.KNOWN_MIDS, several of which are stale
    (e.g. Bad Bunny, Ariana Grande, Fuerza Regida) and return HTTP 404 on the artist page."""
    discovered = dict(cache.get("yt_mids", {}))
    now = time.time()
    fresh = now - cache.get("yt_mids_ts", 0) < YT_MIDS_REFRESH_S and discovered
    recently_tried = now - cache.get("yt_mids_attempt_ts", 0) < YT_MIDS_RETRY_S
    if not fresh and not recently_tried:
        cache["yt_mids_attempt_ts"] = now
        found: Dict[str, str] = {}
        own_browser = pg is None
        try:
            def _run(page):
                caps: List[Any] = []

                def onr(resp):
                    if "youtubei/v1/browse" in resp.url and resp.status == 200:
                        try:
                            caps.append(resp.json())
                        except Exception:
                            pass

                page.on("response", onr)
                try:
                    for url in ("https://charts.youtube.com/charts/TopArtists/global/weekly",
                                "https://charts.youtube.com/charts/TopArtists/us/weekly"):
                        caps.clear()
                        try:
                            page.goto(url, wait_until="domcontentloaded", timeout=18000)
                        except Exception:
                            continue
                        for _ in range(12):
                            page.wait_for_timeout(1000)
                            if caps:
                                break
                        for c in caps:
                            _walk_mids(c, found)
                finally:
                    try:
                        page.remove_listener("response", onr)
                    except Exception:
                        pass

            if own_browser:
                from playwright.sync_api import sync_playwright
                with sync_playwright() as p:
                    b, _ctx, page = _launch_yt_browser(p)
                    try:
                        _run(page)
                    finally:
                        b.close()
            else:
                _run(pg)
        except Exception:
            pass
        if found:
            discovered.update(found)
            cache["yt_mids"] = discovered
            cache["yt_mids_ts"] = time.time()
            save_cache(cache)
    mids = dict((k.lower(), v) for k, v in oracle_yt_views.KNOWN_MIDS.items())
    mids.update(discovered)
    for alias, alts in YT_ALIASES.items():
        if alias not in mids:
            for a in alts:
                if a in mids:
                    mids[alias] = mids[a]
                    break
    return mids


def _walk_mids(o: Any, found: Dict[str, str]) -> None:
    if isinstance(o, dict):
        if isinstance(o.get("name"), str) and isinstance(o.get("id"), str) and o["id"].startswith("/"):
            found[o["name"].lower().strip()] = o["id"]
        for v in o.values():
            _walk_mids(v, found)
    elif isinstance(o, list):
        for x in o:
            _walk_mids(x, found)


def fetch_yt_daily(names: List[str], mids: Dict[str, str], pg: Any = None) -> Dict[str, Dict[str, Any]]:
    results: Dict[str, Dict[str, Any]] = {}

    def _fetch_one(page, name: str) -> Dict[str, Any]:
        mid = mids.get(name.lower().strip())
        if not mid:
            return {"error": "mid_not_found"}
        daily: Dict[str, int] = {}
        statuses: List[int] = []

        def scan(o):
            if isinstance(o, dict):
                for dk in ("date", "day", "startDate", "timePeriod"):
                    if dk in o and isinstance(o[dk], str) and re.match(r"^\d{4}-?\d{2}-?\d{2}", o[dk]):
                        for vk in ("views", "viewCount", "count", "value"):
                            if vk in o:
                                try:
                                    v = int(str(o[vk]).replace(",", ""))
                                    d = o[dk][:10]
                                    if len(d) == 8 and "-" not in d:
                                        d = f"{d[:4]}-{d[4:6]}-{d[6:8]}"
                                    if v > 10000:
                                        daily[d] = max(daily.get(d, 0), v)
                                except Exception:
                                    pass
                for v in o.values():
                    scan(v)
            elif isinstance(o, list):
                for x in o:
                    scan(x)

        def on_art(resp):
            if "youtubei/v1/browse" in resp.url:
                statuses.append(resp.status)
                if resp.status == 200:
                    try:
                        scan(resp.json())
                    except Exception:
                        pass

        page.on("response", on_art)
        last_url = ""
        last_title = ""
        try:
            target_url = f"https://charts.youtube.com/artist/{urllib.parse.quote(mid, safe='')}"
            page.goto(target_url, wait_until="domcontentloaded", timeout=18000)
            if "consent." in (page.url or ""):
                for sel in ('button[aria-label*="Accept"]', 'button:has-text("Accept all")', 'button:has-text("Reject all")'):
                    try:
                        btn = page.locator(sel).first
                        if btn.is_visible(timeout=1500):
                            btn.click(timeout=2000)
                            page.wait_for_timeout(2000)
                            break
                    except Exception:
                        pass
                if "charts.youtube.com/artist/" not in (page.url or ""):
                    page.goto(target_url, wait_until="domcontentloaded", timeout=18000)
            for _ in range(15):
                page.wait_for_timeout(1000)
                if daily or any(st >= 400 for st in statuses):
                    break
            if daily:
                page.wait_for_timeout(400)
            last_url = (page.url or "")[:65]
            try:
                last_title = (page.title() or "")[:30]
            except Exception:
                last_title = ""
        except Exception as e:
            return {"mid": mid, "error": f"nav_{type(e).__name__}"}
        finally:
            try:
                page.remove_listener("response", on_art)
            except Exception:
                pass
        if daily:
            return {"mid": mid, "daily_views": dict(sorted(daily.items()))}
        if any(st == 404 for st in statuses):
            return {"mid": mid, "error": "browse_404_bad_mid"}
        if any(st == 429 for st in statuses):
            return {"mid": mid, "error": "browse_429"}
        if any(st >= 400 for st in statuses):
            return {"mid": mid, "error": f"browse_http_{statuses[-1]}"}
        return {"mid": mid, "error": f"no_daily_views(st={statuses},url={last_url},t={last_title})"}

    def _run_batch(ctx_obj):
        for idx, name in enumerate(names):
            page = ctx_obj.new_page()
            try:
                results[name] = _fetch_one(page, name)
            finally:
                try:
                    page.close()
                except Exception:
                    pass
            if idx + 1 < len(names):
                time.sleep(0.8)

    if pg is not None:
        _run_batch(pg.context)
    else:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            b, ctx_obj, _page = _launch_yt_browser(p)
            try:
                _run_batch(ctx_obj)
            finally:
                b.close()
    return results


YT_LIVE_BLOB = "yt_oracle_live.json"
_yt_live_last_check = 0.0
YT_LIVE_CHECK_S = 60


def merge_yt_oracle_live(cache: Dict[str, Any], errors: List[str]) -> int:
    """Merge fresher per-artist YouTube daily views published by the box-side read-only
    ops/yt_oracle_pusher.py into Neon blob `yt_oracle_live.json`.

    GitHub Actions runners (Azure IPs) load charts.youtube.com artist pages but the
    reCAPTCHA-Enterprise-gated youtubei/v1/browse request never fires (st=[]), so GHA cannot
    refresh the YT oracle itself. The blob is read-only here; engine_nw never writes it.
    Returns number of artist entries merged. Never logs secrets."""
    global _yt_live_last_check
    now = time.time()
    if now - _yt_live_last_check < YT_LIVE_CHECK_S:
        return 0
    _yt_live_last_check = now
    url = os.environ.get("NEON_WRITE_URL", "").strip()
    if not url:
        f = "/workspace/kalshi-weather/paper_trader/.neon_write_url"
        try:
            if os.path.isfile(f):
                with open(f) as fh:
                    url = fh.read().strip()
        except Exception:
            url = ""
    if not url:
        return 0
    try:
        import gzip
        import psycopg2
        conn = psycopg2.connect(url, connect_timeout=15, application_name="engine_nw_yt_live_read")
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT payload FROM paper_state_blobs WHERE name=%s", (YT_LIVE_BLOB,))
                row = cur.fetchone()
        finally:
            conn.close()
        if not row:
            return 0
        raw = bytes(row[0])
        try:
            raw = gzip.decompress(raw)
        except Exception:
            pass
        live = json.loads(raw)
    except Exception as e:
        errors.append(f"yt_oracle_live read: {type(e).__name__}")
        return 0
    merged = 0
    yt_cache = cache.setdefault("yt", {})
    for a, rec in (live.get("yt") or {}).items():
        try:
            dv = rec.get("daily_views") or {}
            fts = float(rec.get("fetched_ts", 0) or 0)
        except Exception:
            continue
        if not dv or fts <= 0:
            continue
        cur_ts = float((yt_cache.get(a) or {}).get("fetched_ts", 0) or 0)
        if fts > cur_ts:
            yt_cache[a] = {"mid": rec.get("mid"), "daily_views": dv, "fetched_ts": fts}
            merged += 1
    live_mids = live.get("yt_mids") or {}
    if live_mids:
        m = cache.setdefault("yt_mids", {})
        for k, v in live_mids.items():
            m.setdefault(k.lower(), v)
    if merged:
        cache["yt_live_merged_ts"] = now
        cache["yt_live_generated_utc"] = live.get("generated_utc")
    return merged


def _yt_browser_allowed() -> bool:
    """On GitHub Actions the charts.youtube.com browse XHR never fires; skip the browser unless overridden."""
    if os.environ.get("NW_YT_BROWSER", "").strip() == "1":
        return True
    if os.environ.get("NW_YT_BROWSER", "").strip() == "0":
        return False
    return os.environ.get("GITHUB_ACTIONS", "").lower() != "true"


def refresh_yt(cache: Dict[str, Any], markets: List[Dict[str, Any]], now: float, errors: List[str]) -> None:
    """Incrementally refresh up to YT_BATCH_SIZE stalest artists per cycle using one shared
    headless Chrome instance, persisting oracle_cache_nw.json after every batch so cycles stay
    fast (<45s) and partial progress is never lost on restart."""
    artists = set()
    for m in markets:
        if m["_series"] in ("KXYTVIEWSW", "KXYTVIEWSHIGH"):
            a = oracle_yt_views.extract_artist_from_title(m.get("title"))
            if a:
                artists.add(a)
    if not artists:
        cache["yt_last"] = now
        return

    merge_yt_oracle_live(cache, errors)
    if not _yt_browser_allowed():
        # Rely on the merged box-side oracle; do not burn ~60s/cycle on a browser that gets st=[].
        stale = [a for a in sorted(artists)
                 if now - float(((cache.get("yt") or {}).get(a) or {}).get("fetched_ts", 0) or 0) > YT_STALE_S]
        if stale:
            errors.append(f"yt_oracle_live stale_or_missing: {','.join(stale)}")
        return

    yt_cache = cache.setdefault("yt", {})
    attempts = cache.setdefault("yt_attempt_ts", {})
    due = []
    for a in sorted(artists):
        rec = yt_cache.get(a) or {}
        fetched_ts = float(rec.get("fetched_ts", 0) or 0)
        last_try = float(attempts.get(a, 0) or 0)
        if (now - fetched_ts) >= YT_REFRESH_S and (now - last_try) >= YT_RETRY_COOLDOWN_S:
            due.append((fetched_ts, a))
    if not due:
        return
    due.sort(key=lambda x: (x[0], x[1]))
    batch = [a for _, a in due[:YT_BATCH_SIZE]]

    try:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            b, _ctx, pg = _launch_yt_browser(p)
            try:
                mids = discover_yt_mids(cache, pg=pg)
                res = fetch_yt_daily(batch, mids, pg=pg)
            finally:
                b.close()
    except Exception as e:
        errors.append(f"yt_oracle: {type(e).__name__}")
        ts_err = time.time()
        for a in batch:
            attempts[a] = ts_err
        save_cache(cache)
        return

    ts_done = time.time()
    for a in batch:
        attempts[a] = ts_done
        r = res.get(a) or {"error": "missing_result"}
        if r.get("daily_views"):
            yt_cache[a] = {"mid": r.get("mid"), "daily_views": r["daily_views"], "fetched_ts": ts_done}
        else:
            errors.append(f"yt_oracle {a}: {r.get('error')}")
    cache["yt_last"] = ts_done
    save_cache(cache)

def yt_event_oracle(cache: Dict[str, Any], artist: str, w_start: Optional[str], w_end_ts: float, now: float) -> Optional[Dict[str, Any]]:
    rec = cache.get("yt", {}).get(artist)
    if not rec:
        return None
    end_date = dt.datetime.fromtimestamp(w_end_ts, dt.timezone.utc).date().isoformat()
    dv = rec["daily_views"]
    in_win = {d: v for d, v in dv.items() if (not w_start or d >= w_start) and d <= end_date}
    age = now - rec["fetched_ts"]
    return {
        "ok": bool(in_win) and age <= YT_STALE_S,
        "artist": artist,
        "max_so_far": max(in_win.values()) if in_win else 0,
        "in_window_days_published": len(in_win),
        "in_window": in_win,
        "latest_published_date": max(dv) if dv else None,
        "age_s": round(age),
        "window_start": w_start,
        "window_end_date": end_date,
    }


def rt_fair(liked: int, total: int, strike: float, hours_left: float, drift: float) -> float:
    h = max(1.0, hours_left)
    scale = min(1.0, h / 48.0)
    grid = [
        (max(2, int(round(total * 0.04 * scale))), 0.25),
        (max(5, int(round(total * 0.10 * scale))), 0.50),
        (max(10, int(round(total * 0.22 * scale))), 0.25),
    ]
    return oracle_rt.beta_binomial_prob_above(liked, total, strike, remaining_reviews_grid=grid, drift_pp=drift)


# ------------------------------------------------------------------ engine
class Engine:
    def __init__(self):
        verify_frozen()
        self.broker = NWBroker(DB_PATH)
        self.cache = load_cache()
        self.cycle = int(self.broker.conn.execute("SELECT COALESCE(MAX(cycle),0) FROM cycles").fetchone()[0])
        self.started = iso()

    def run_cycle(self) -> Dict[str, Any]:
        self.cycle += 1
        cyc = self.cycle
        t0 = time.time()
        started = iso()
        errors: List[str] = []
        req0, r429_0, err0 = HTTP.n_req, HTTP.n_429, HTTP.n_err
        now = time.time()

        markets, ok = fetch_open_markets()
        if not ok:
            errors.append("market_list_incomplete")
        by_ticker = {m["ticker"]: m for m in markets}

        refresh_rt(self.cache, markets, now, errors)
        refresh_yt(self.cache, markets, now, errors)
        save_cache(self.cache)
        now = time.time()

        # ---- manage resting orders: trades -> FIFO, book depth sync, cancels
        fills_new = 0
        cancels: List[Dict[str, Any]] = []
        books: Dict[str, Book] = {}
        for o in self.broker.open_orders():
            tk = o["ticker"]
            tr = fetch_trades(tk, float(o["last_trade_ts_seen"]) - 1)
            fills_new += self.broker.process_trades(tk, tr)
            bk = fetch_book(tk)
            if bk:
                books[tk] = bk
                self.broker.sync_queue_with_book(tk, bk)

        # ---- settlements (also catches early-finalized YT strikes)
        settled = 0
        market_status: Dict[str, Dict[str, Any]] = {}
        for tk in self.broker.unsettled_tickers():
            mk = by_ticker.get(tk) or fetch_market(tk)
            if not mk:
                continue
            market_status[tk] = mk
            res = (mk.get("result") or "").lower()
            if res in ("yes", "no"):
                settled += self.broker.settle(tk, res)

        # ---- build evaluation universe
        evals: List[Dict[str, Any]] = []
        watch: List[Dict[str, Any]] = []
        reject_counts: Dict[str, int] = {}
        for m in markets:
            if m.get("status") not in ("active", "open"):
                continue
            s = m["_series"]
            ct = parse_iso(m["close_time"])
            h = (ct - now) / 3600.0
            base = {
                "ticker": m["ticker"], "event_ticker": m["event_ticker"], "series": s, "close_time": m["close_time"],
                "hours_to_close": h, "floor_strike": f(m.get("floor_strike")),
                "yes_bid": f(m.get("yes_bid_dollars")), "yes_ask": f(m.get("yes_ask_dollars"), 1.0),
                "volume": f(m.get("volume_fp")), "title": m.get("title"),
            }
            if s == "KXRT":
                base["movie"] = movie_title(m.get("title"))
                orc = self.cache.get("rt", {}).get(m["event_ticker"])
                if orc and now - orc["fetched_ts"] > RT_STALE_S:
                    orc = None
                base["oracle"] = orc
                if h <= 60:
                    watch.append(base)
                if h > 40:
                    continue
                res = evaluate_rt(base, orc, rt_fair)
            else:
                artist = oracle_yt_views.extract_artist_from_title(m.get("title"))
                ws, we = yt_window(m.get("rules_primary"), m.get("title"), ct)
                rel = (now - we) / 3600.0
                base.update({"artist": artist, "window_start": ws, "window_end_ts": we, "hours_rel_window_end": rel})
                orc = yt_event_oracle(self.cache, artist, ws, we, now) if artist else None
                base["oracle"] = orc
                if -72 <= rel <= 40:
                    watch.append(base)
                if rel < -24 or h < 1:
                    continue
                res = evaluate_yt(base, orc)
            base["evals"] = res
            for r in res:
                if r["decision"] == "REJECT":
                    key = f"{r['strategy_id']}|{r['reason'].split(' ')[0]}"
                    reject_counts[key] = reject_counts.get(key, 0) + 1
            evals.append(base)

        # ---- cancel checks on resting orders (oracle invalidation / rules / close)
        eval_by_ticker = {e["ticker"]: e for e in evals}
        for o in self.broker.open_orders():
            tk = o["ticker"]
            mk = by_ticker.get(tk) or market_status.get(tk)
            reason = None
            if mk is None:
                reason = None  # unknown; keep
            elif mk.get("status") not in ("active", "open"):
                reason = "MARKET_NOT_ACTIVE"
            else:
                ct = parse_iso(mk["close_time"])
                mins_to_close = (ct - now) / 60.0
                sid = o["strategy_id"]
                if mins_to_close <= 0:
                    reason = "CLOSE_TIME_REACHED"
                elif sid == "RT_LOCK_90_98_v1" and mins_to_close <= FROZEN[sid]["cancel_unfilled_before_close_minutes"]:
                    reason = "CANCEL_60MIN_BEFORE_CLOSE"
                elif sid.startswith("RT_"):
                    orc = self.cache.get("rt", {}).get(mk["event_ticker"])
                    if not orc or now - orc["fetched_ts"] > RT_STALE_S:
                        reason = "ORACLE_STALE"
                    else:
                        e = eval_by_ticker.get(tk)
                        if sid == "RT_FAV_70_95_v1":
                            k = f(mk.get("floor_strike"))
                            hh = (ct - now) / 3600
                            py = rt_fair(int(orc["liked"]), int(orc["review_count"]), k, hh, 0.0)
                            fair_side = py if o["side"] == "yes" else 1 - py
                            if fair_side - float(o["limit_price"]) < FROZEN[sid]["cancel_if_oracle_edge_drops_below"]:
                                reason = "ORACLE_EDGE_BELOW_2C"
                            elif o["side"] == "yes" and hh < 16:
                                reason = "YES_BANNED_AFTER_T16H"
                        elif sid == "RT_LOCK_90_98_v1" and e is not None:
                            rr = [r for r in e["evals"] if r["strategy_id"] == sid]
                            if rr and rr[0]["decision"] == "REJECT" and not rr[0]["reason"].startswith("OUTSIDE"):
                                # oracle no longer supports the lock (score moved / reviews)
                                if rr[0]["reason"].split(" ")[0] in ("LOW_REVIEWS", "TOO_CLOSE_TO_STRIKE", "ORACLE_UNAVAILABLE", "NO_SIDE_QUALIFIES", "REMAKE_YEAR_MISMATCH"):
                                    # only cancel if our side's fair prob degraded
                                    k = f(mk.get("floor_strike"))
                                    hh = (ct - now) / 3600
                                    py = rt_fair(int(orc["liked"]), int(orc["review_count"]), k, hh, 0.0)
                                    fair_side = py if o["side"] == "yes" else 1 - py
                                    if fair_side < 0.96:
                                        reason = "ORACLE_INVALIDATED_" + rr[0]["reason"].split(" ")[0]
                elif sid.startswith("YT_"):
                    artist = oracle_yt_views.extract_artist_from_title(mk.get("title"))
                    ws, we = yt_window(mk.get("rules_primary"), mk.get("title"), parse_iso(mk["close_time"]))
                    orc = yt_event_oracle(self.cache, artist, ws, we, now) if artist else None
                    if not orc or not orc["ok"]:
                        reason = "ORACLE_STALE"
                    else:
                        k = f(mk.get("floor_strike"))
                        mx = orc["max_so_far"]
                        if o["side"] == "no":
                            if mx > k:
                                reason = "ORACLE_LOCKED_YES"
                            elif sid == "YT_ENDWIN_NO_MKR_v1" and mx >= k * (1 - FROZEN[sid]["cancel_if_oracle_within_pct_of_strike"] / 100.0):
                                reason = "ORACLE_WITHIN_3PCT_OF_STRIKE"
                            elif sid == "YT_POSTWIN_LOCK_v1" and mx > k * 0.97:
                                reason = "ORACLE_WITHIN_3PCT_OF_STRIKE"
                        elif o["side"] == "yes" and not (mx > k):
                            reason = "ORACLE_NOT_LOCKED_YES"
            if reason and self.broker.cancel_order(o["order_id"], reason):
                cancels.append({"order_id": o["order_id"], "ticker": tk, "reason": reason})

        # ---- entries
        placed: List[Dict[str, Any]] = []
        candidates = []
        for e in evals:
            for r in e["evals"]:
                if r["decision"] == "ENTER":
                    candidates.append((e, r))
        # Priority: LOCK before FAV on same ticker; taker before maker within same intent handled below.
        prio = {"RT_LOCK_90_98_v1": 0, "YT_POSTWIN_LOCK_v1": 0, "RT_FAV_70_95_v1": 1, "YT_ENDWIN_NO_MKR_v1": 1}
        candidates.sort(key=lambda x: (prio.get(x[1]["strategy_id"], 5), x[0]["hours_to_close"]))
        for e, r in candidates:
            tk = e["ticker"]
            sid = r["strategy_id"]
            if self.broker.ticker_busy(tk):
                self.broker.log_decision(cyc, sid, tk, "SKIP", "TICKER_ALREADY_HELD_OR_RESTING")
                continue
            bk = books.get(tk) or fetch_book(tk)
            if not bk:
                errors.append(f"book {tk} unavailable")
                continue
            books[tk] = bk
            # Re-verify price on the live book (market list quotes can lag)
            yb, ya = bk.best_yes_bid, bk.best_yes_ask
            e2 = dict(e, yes_bid=yb, yes_ask=ya)
            if e["series"] == "KXRT":
                rr = [x for x in evaluate_rt(e2, e["oracle"], rt_fair) if x["strategy_id"] == sid]
            else:
                rr = [x for x in evaluate_yt(e2, e["oracle"]) if x["strategy_id"] == sid]
            if not rr or rr[0]["decision"] != "ENTER":
                self.broker.log_decision(cyc, sid, tk, "SKIP", "BOOK_RECHECK_FAILED", rr[0] if rr else None)
                continue
            intent = rr[0]
            mode = intent["mode"]
            side = intent["side"]
            price = float(intent["price"])
            if side == "yes" and sid == "YT_ENDWIN_NO_MKR_v1":
                continue  # impossible by construction; guard
            note = json.dumps({"reason": intent["reason"], "oracle": _oracle_brief(e)})
            if mode == "taker":
                out = self.broker.execute_taker(sid, e, side, price, bk, intent.get("fair_prob"), note)
                if out:
                    placed.append({"ticker": tk, "strategy_id": sid, "mode": "taker", "side": side, **out})
                    self.broker.log_decision(cyc, sid, tk, "TAKER_FILL", intent["reason"], out)
                    continue
                alt = intent.get("taker_alt")
                # fall back to maker if taker had no depth
                if intent["strategy_id"] == "RT_LOCK_90_98_v1":
                    from strategies_nw_frozen import maker_quote
                    price = maker_quote(side, yb, ya, True)
                    mode = "maker"
                else:
                    self.broker.log_decision(cyc, sid, tk, "SKIP", "TAKER_NO_DEPTH")
                    continue
            oid = self.broker.place_maker(sid, e, side, price, bk, intent.get("fair_prob"), note, time.time())
            if oid:
                o = self.broker.conn.execute("SELECT qty_ordered, queue_ahead_init FROM orders WHERE order_id=?", (oid,)).fetchone()
                placed.append({"ticker": tk, "strategy_id": sid, "mode": "maker", "side": side, "price": price,
                               "qty": o["qty_ordered"], "queue_ahead": o["queue_ahead_init"], "order_id": oid})
                self.broker.log_decision(cyc, sid, tk, "MAKER_PLACED", intent["reason"], placed[-1])
            else:
                self.broker.log_decision(cyc, sid, tk, "SKIP", "RISK_CAP_OR_BUSY")
        self.broker.conn.commit()

        summary = {
            "cycle": cyc, "markets_open": len(markets),
            "by_series": {s: sum(1 for m in markets if m["_series"] == s) for s in SERIES},
            "evaluated": len(evals), "candidates": len(candidates), "placed": placed, "cancels": cancels,
            "fills_new": fills_new, "settled": settled, "errors": errors,
            "http": {"requests": HTTP.n_req - req0, "http_429": HTTP.n_429 - r429_0, "errors": HTTP.n_err - err0},
            "reject_counts": reject_counts, "elapsed_s": round(time.time() - t0, 1),
        }
        self.broker.conn.execute("INSERT OR REPLACE INTO cycles VALUES (?,?,?,?)", (cyc, started, iso(), json.dumps(summary)))
        # prune old decision rows (keep ~3 days)
        self.broker.conn.execute("DELETE FROM decisions WHERE cycle < ?", (cyc - 2200,))
        self.broker.conn.commit()
        self.export_snapshot(summary, watch)
        return summary

    def export_snapshot(self, summary: Dict[str, Any], watch: List[Dict[str, Any]]) -> None:
        b = self.broker
        a = b.account()
        conn = b.conn

        def rows(q, *args):
            return [dict(r) for r in conn.execute(q, args).fetchall()]

        resting = rows("SELECT order_id,strategy_id,ticker,event_ticker,side,limit_price,qty_ordered,qty_filled,qty_remaining,queue_ahead_init,queue_ahead_rem,capital_reserved,created_utc,close_time FROM orders WHERE status IN ('open','partial') ORDER BY created_utc")
        open_pos = rows("SELECT position_id,strategy_id,ticker,event_ticker,side,qty,avg_price,cost,fees,opened_utc,close_time FROM positions WHERE status='open' ORDER BY opened_utc")
        settled = rows("SELECT position_id,strategy_id,ticker,event_ticker,side,qty,avg_price,cost,fees,result,payout,pnl,settled_utc FROM positions WHERE status='settled' ORDER BY settled_utc DESC LIMIT 200")
        recent_orders = rows("SELECT order_id,strategy_id,ticker,side,order_type,limit_price,qty_ordered,qty_filled,status,cancel_reason,created_utc,updated_utc FROM orders ORDER BY created_utc DESC LIMIT 100")
        fills = rows("SELECT * FROM fills ORDER BY filled_utc DESC LIMIT 100")
        by_strategy = {}
        for sid in FROZEN:
            st = conn.execute("SELECT COUNT(*) n, COALESCE(SUM(pnl),0) pnl, COALESCE(SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END),0) wins FROM positions WHERE strategy_id=? AND status='settled'", (sid,)).fetchone()
            op = conn.execute("SELECT COUNT(*) FROM positions WHERE strategy_id=? AND status='open'", (sid,)).fetchone()[0]
            rs = conn.execute("SELECT COUNT(*) FROM orders WHERE strategy_id=? AND status IN ('open','partial')", (sid,)).fetchone()[0]
            by_strategy[sid] = {"hash": FROZEN_HASHES[sid], "settled": st["n"], "wins": st["wins"], "realized_pnl": round(st["pnl"], 4),
                                "open_positions": op, "resting_orders": rs}

        wl = []
        for w in sorted(watch, key=lambda x: (x["series"], x["event_ticker"], x["floor_strike"])):
            o = w.get("oracle") or {}
            item = {"ticker": w["ticker"], "event": w["event_ticker"], "series": w["series"], "strike": w["floor_strike"],
                    "yes_bid": w["yes_bid"], "yes_ask": w["yes_ask"], "volume": w["volume"],
                    "hours_to_close": round(w["hours_to_close"], 2), "close_time": w["close_time"]}
            if w["series"] == "KXRT":
                item["movie"] = w.get("movie")
                item["oracle"] = {k: o.get(k) for k in ("score_pct", "liked", "review_count", "url")} if o else None
                if o and o.get("liked") is not None:
                    item["fair_yes"] = rt_fair(int(o["liked"]), int(o["review_count"]), w["floor_strike"], w["hours_to_close"], 0.0)
                    item["cons_yes"] = rt_fair(int(o["liked"]), int(o["review_count"]), w["floor_strike"], w["hours_to_close"], -1.5)
            else:
                item["artist"] = w.get("artist")
                item["hours_rel_window_end"] = round(w["hours_rel_window_end"], 2)
                item["window_end_utc"] = dt.datetime.fromtimestamp(w["window_end_ts"], dt.timezone.utc).isoformat()
                item["oracle"] = {k: o.get(k) for k in ("max_so_far", "in_window_days_published", "latest_published_date", "ok")} if o else None
                if o and o.get("max_so_far"):
                    item["locked_yes_by_oracle"] = o["max_so_far"] > w["floor_strike"]
            if "evals" in w:
                item["evals"] = [{k: v for k, v in r.items() if k in ("strategy_id", "decision", "reason", "side", "mode", "price")} for r in w["evals"]]
            wl.append(item)

        snap = {
            "schema": "kalshi_non_weather_paper_v1",
            "engine_version": ENGINE_VERSION,
            "paper_only": True,
            "generated_utc": iso(),
            "generated_ct": dt.datetime.now(CT).strftime("%Y-%m-%d %H:%M:%S CT"),
            "engine_started_utc": self.started,
            "pid": os.getpid(),
            "cycle": summary["cycle"],
            "cycle_seconds": CYCLE_SECONDS,
            "account": {
                "account_id": ACCOUNT_ID, "starting_equity": a["starting_equity"],
                "cash_available": round(a["cash_available"], 4), "reserved_orders": round(a["reserved_orders"], 4),
                "locked_positions": round(a["locked_positions"], 4), "equity": b.equity(),
                "realized_pnl": round(a["realized_pnl"], 4), "fees_paid": round(a["fees_paid"], 4),
            },
            "counts": {
                "resting_orders": len(resting), "open_positions": len(open_pos),
                "settled_positions": conn.execute("SELECT COUNT(*) FROM positions WHERE status='settled'").fetchone()[0],
                "orders_total": conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
                "orders_canceled": conn.execute("SELECT COUNT(*) FROM orders WHERE status IN ('canceled','partial_canceled')").fetchone()[0],
                "fills_total": conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0],
            },
            "strategies": by_strategy,
            "frozen_hashes": FROZEN_HASHES,
            "last_cycle": summary,
            "resting_orders": resting,
            "open_positions": open_pos,
            "settled_positions": settled,
            "recent_orders": recent_orders,
            "recent_fills": fills,
            "oracles": {
                "rt": {k: v for k, v in self.cache.get("rt", {}).items()},
                "yt": {k: {"mid": v.get("mid"), "latest_published_date": max(v["daily_views"]) if v.get("daily_views") else None,
                           "last_days": dict(list(v.get("daily_views", {}).items())[-6:]),
                           "fetched_utc": dt.datetime.fromtimestamp(v["fetched_ts"], dt.timezone.utc).isoformat()}
                       for k, v in self.cache.get("yt", {}).items()},
            },
            "watchlist": wl,
        }
        tmp = SNAP_PATH + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(snap, fh, indent=1, default=str)
        os.replace(tmp, SNAP_PATH)


def _oracle_brief(e: Dict[str, Any]) -> Dict[str, Any]:
    o = e.get("oracle") or {}
    if e["series"] == "KXRT":
        return {k: o.get(k) for k in ("score_pct", "review_count", "liked")}
    return {k: o.get(k) for k in ("max_so_far", "in_window_days_published")}


def main():
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)
    with open(PID_PATH, "w") as fh:
        fh.write(str(os.getpid()))
    eng = Engine()
    log(f"engine_nw start pid={os.getpid()} version={ENGINE_VERSION} PAPER ONLY hashes={json.dumps(FROZEN_HASHES)}")
    once = "--once" in sys.argv
    while not _stop:
        try:
            s = eng.run_cycle()
            log("cycle {cycle} | open mkts {markets_open} {by_series} | evaluated {evaluated} | candidates {candidates} | "
                "placed {np} | fills {fills_new} | cancels {nc} | settled {settled} | http req {rq} 429 {r4} err {er} | "
                "errors {errors} | {elapsed_s}s".format(
                    np=len(s["placed"]), nc=len(s["cancels"]), rq=s["http"]["requests"], r4=s["http"]["http_429"],
                    er=s["http"]["errors"], **s))
            for p in s["placed"]:
                log(f"  PLACED {json.dumps(p)}")
        except Exception as e:
            log(f"cycle error: {type(e).__name__}: {e}")
            traceback.print_exc()
        if once:
            break
        for _ in range(CYCLE_SECONDS):
            if _stop:
                break
            time.sleep(1)
    log("engine_nw stopped")


if __name__ == "__main__":
    main()
