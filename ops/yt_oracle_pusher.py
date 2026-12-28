#!/usr/bin/env python3
"""
Read-only YouTube Charts oracle refresher (runs on the box, 0 tokens, $0).

Why: GitHub Actions (Azure datacenter IPs) load charts.youtube.com artist pages but the
reCAPTCHA-Enterprise-gated youtubei/v1/browse request never fires (st=[]), so engine_nw on GHA
cannot refresh KXYTVIEWSW/KXYTVIEWSHIGH daily views. This box CAN fetch them.

What it does every --interval seconds (default 30 min):
  1. Lists active artists from open Kalshi KXYTVIEWSW + KXYTVIEWSHIGH markets (public API).
  2. Fetches each artist's Global daily views from charts.youtube.com with the SAME
     engine_nw Playwright code (_launch_yt_browser / fetch_yt_daily).
  3. Upserts ONE dedicated Neon blob `yt_oracle_live.json` in paper_state_blobs.

It NEVER reads or writes paper_trading*.sqlite, oracle_cache_nw.json, gh-pages, or Kalshi orders.
engine_nw on GitHub Actions merges this blob into its in-memory oracle cache each cycle.
Never prints secrets.
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
import os
import sys
import time
import traceback
import urllib.parse
import urllib.request
from typing import Any, Dict, List

ROOT = os.environ.get("KALSHI_ROOT", "/workspace/kalshi-weather")
REPO = os.environ.get("KW_REPO", "/workspace/kalshi-weather-gh-repo")
sys.path.insert(0, os.path.join(REPO, "paper_trader_non_weather"))
sys.path.insert(0, os.path.join(REPO, "research/non_weather"))
sys.path.insert(0, os.path.join(ROOT, "runner"))

import engine_nw  # noqa: E402
import oracle_yt_views  # noqa: E402
import state_sync  # noqa: E402  (only for Neon URL resolution + connection)

BLOB_NAME = "yt_oracle_live.json"
LOCAL_COPY = os.path.join(ROOT, "ops", "yt_oracle_live.json")
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
SERIES = ["KXYTVIEWSW", "KXYTVIEWSHIGH"]

# Verified charts.youtube.com artist MIDs missing from TopArtists global/US weekly discovery.
EXTRA_MIDS = {
    "tate mcrae": "/g/11cs4tyyr8",  # verified 2026-12-27: 28 daily views, latest 2026-12-26
}
ALIASES = {
    "nba youngboy": ["youngboy never broke again", "youngboy"],
    "kanye west": ["ye", "kanye west"],
}


def log(msg: str) -> None:
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"{ts} [yt_oracle_pusher] {msg}", flush=True)


def kget(path: str, params: Dict[str, Any]) -> Dict[str, Any]:
    url = KALSHI + path + "?" + urllib.parse.urlencode(params)
    for attempt in range(5):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "kalshi-yt-oracle-pusher/1.0"})
            with urllib.request.urlopen(req, timeout=25) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(2.0 * (attempt + 1))
                continue
            raise
        except Exception:
            time.sleep(2.0)
    raise RuntimeError(f"kalshi GET failed: {path}")


def active_artists() -> List[str]:
    artists = set()
    for s in SERIES:
        cursor = None
        for _ in range(10):
            params = {"series_ticker": s, "status": "open", "limit": 1000}
            if cursor:
                params["cursor"] = cursor
            d = kget("/markets", params)
            for m in d.get("markets", []):
                a = oracle_yt_views.extract_artist_from_title(m.get("title"))
                if a:
                    artists.add(a)
            cursor = d.get("cursor")
            if not cursor:
                break
            time.sleep(0.4)
    return sorted(artists)


def read_blob(conn, name: str):
    with conn.cursor() as cur:
        cur.execute("SELECT payload FROM paper_state_blobs WHERE name=%s", (name,))
        row = cur.fetchone()
    if not row:
        return None
    raw = bytes(row[0])
    try:
        raw = gzip.decompress(raw)
    except Exception:
        pass
    return json.loads(raw)


def write_blob(conn, name: str, obj: Dict[str, Any]) -> None:
    raw = json.dumps(obj, sort_keys=True, indent=1).encode()
    sha = hashlib.sha256(raw).hexdigest()
    gz = state_sync.gzip_deterministic(raw)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO paper_state_blobs (name, sha256, size_bytes, updated_at, payload)
            VALUES (%s, %s, %s, NOW(), %s)
            ON CONFLICT (name) DO UPDATE SET sha256=EXCLUDED.sha256, size_bytes=EXCLUDED.size_bytes,
                updated_at=NOW(), payload=EXCLUDED.payload
            """,
            (name, sha, len(gz), __import__("psycopg2").Binary(gz)),
        )


def build_mids(conn) -> Dict[str, str]:
    mids = {k.lower(): v for k, v in oracle_yt_views.KNOWN_MIDS.items()}
    try:
        oc = read_blob(conn, "oracle_cache_nw.json") or {}
        mids.update({k.lower(): v for k, v in (oc.get("yt_mids") or {}).items()})
    except Exception as e:
        log(f"warn: could not read oracle_cache_nw mids: {type(e).__name__}")
    try:
        prev = read_blob(conn, BLOB_NAME) or {}
        mids.update({k.lower(): v for k, v in (prev.get("yt_mids") or {}).items()})
    except Exception:
        pass
    mids.update(EXTRA_MIDS)
    for alias, alts in ALIASES.items():
        if alias not in mids:
            for a in alts:
                if a in mids:
                    mids[alias] = mids[a]
                    break
    return mids


def refresh_once() -> bool:
    t0 = time.time()
    artists = active_artists()
    if not artists:
        log("no active YT artists found; skipping")
        return False
    conn = state_sync.connect_pg()
    try:
        mids = build_mids(conn)
        prev = read_blob(conn, BLOB_NAME) or {}
        results: Dict[str, Dict[str, Any]] = {}
        from playwright.sync_api import sync_playwright
        todo = list(artists)
        for pass_no in range(2):  # one retry pass for failures
            if not todo:
                break
            with sync_playwright() as p:
                b, _ctx, pg = engine_nw._launch_yt_browser(p)
                try:
                    res = engine_nw.fetch_yt_daily(todo, mids, pg=pg)
                finally:
                    b.close()
            failed = []
            for a in todo:
                r = res.get(a) or {"error": "missing_result"}
                if r.get("daily_views"):
                    results[a] = r
                else:
                    failed.append(a)
                    results.setdefault(a, r)
            todo = failed
            if todo and pass_no == 0:
                time.sleep(5)
        now = time.time()
        yt = dict(prev.get("yt") or {})
        ok = []
        errs = {}
        for a in artists:
            r = results.get(a) or {}
            if r.get("daily_views"):
                yt[a] = {"mid": r.get("mid"), "daily_views": r["daily_views"], "fetched_ts": now}
                ok.append(a)
            else:
                errs[a] = r.get("error")
        out = {
            "generated_utc": dt.datetime.fromtimestamp(now, dt.timezone.utc).isoformat(),
            "generated_ts": now,
            "source": "box yt_oracle_pusher (charts.youtube.com Global daily views)",
            "active_artists": artists,
            "ok_artists": ok,
            "errors": errs,
            "yt": yt,
            "yt_mids": {a.lower(): mids[a.lower()] for a in artists if a.lower() in mids},
        }
        if ok:
            write_blob(conn, BLOB_NAME, out)
            tmp = LOCAL_COPY + ".tmp"
            with open(tmp, "w") as fh:
                json.dump(out, fh, indent=1, sort_keys=True)
            os.replace(tmp, LOCAL_COPY)
        latest = {a: max(yt[a]["daily_views"]) for a in ok}
        log(f"active={len(artists)} ok={len(ok)} errors={json.dumps(errs)[:400]} latest={json.dumps(latest, sort_keys=True)} "
            f"elapsed={time.time()-t0:.1f}s blob={'written' if ok else 'NOT written'}")
        return len(ok) == len(artists)
    finally:
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--interval", type=int, default=1800, help="seconds between refreshes")
    args = ap.parse_args()
    while True:
        ok = False
        try:
            ok = refresh_once()
        except Exception as e:
            log(f"refresh failed: {type(e).__name__}: {state_sync.scrub(str(e))[:300]}")
            traceback.print_exc()
        if args.once:
            return 0 if ok else 1
        time.sleep(args.interval if ok else min(args.interval, 600))


if __name__ == "__main__":
    sys.exit(main())
