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

import oracle_yt_views  # noqa: E402  (before engine_nw prepends the box research path)
import engine_nw  # noqa: E402
import state_sync  # noqa: E402  (only for Neon URL resolution + connection)

BLOB_NAME = "yt_oracle_live.json"
LOCAL_COPY = os.path.join(ROOT, "ops", "yt_oracle_live.json")
HEARTBEAT = os.path.join(ROOT, "ops", "yt_pusher_heartbeat.json")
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


def heartbeat(state: str, **extra: Any) -> None:
    """Supervisor liveness file: updated at loop start, after each refresh, and before each sleep."""
    try:
        d = {"pid": os.getpid(), "state": state, "ts": time.time(),
             "utc": dt.datetime.now(dt.timezone.utc).isoformat()}
        d.update(extra)
        tmp = HEARTBEAT + f".{os.getpid()}.tmp"
        with open(tmp, "w") as fh:
            json.dump(d, fh)
        os.replace(tmp, HEARTBEAT)
    except Exception:
        pass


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


LEAN_CHROME_ARGS = [
    "--disable-gpu",
    "--disable-extensions",
    "--disable-background-networking",
    "--disable-background-timer-throttling",
    "--disable-component-update",
    "--disable-default-apps",
    "--disable-sync",
    "--disable-translate",
    "--metrics-recording-only",
    "--no-first-run",
    "--mute-audio",
    "--renderer-process-limit=1",
    "--disk-cache-size=1048576",
    "--media-cache-size=1048576",
]


def _install_lean_browser() -> None:
    """Wrap engine_nw._launch_yt_browser (without editing engine_nw) to add memory-saving Chrome
    flags and block images/media/fonts. charts.youtube.com data comes from the youtubei browse
    JSON response, so dropping images/media/fonts does not change the fetched daily views."""
    orig = engine_nw._launch_yt_browser
    if getattr(orig, "_lean", False):
        return

    def lean(p):
        launch = p.chromium.launch

        def patched_launch(*a, **kw):
            kw["args"] = list(kw.get("args") or []) + LEAN_CHROME_ARGS
            return launch(*a, **kw)

        p.chromium.launch = patched_launch
        try:
            b, ctx, pg = orig(p)
        finally:
            p.chromium.launch = launch
        try:
            ctx.route(
                "**/*",
                lambda route: route.abort()
                if route.request.resource_type in ("image", "media", "font")
                else route.continue_(),
            )
        except Exception as e:
            log(f"warn: could not install resource blocking: {type(e).__name__}")
        return b, ctx, pg

    lean._lean = True
    engine_nw._launch_yt_browser = lean


BACKOFF = os.path.join(ROOT, "ops", "yt_pusher_backoff.json")
BACKOFF_S = 1800


def utc(ts):
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).isoformat()


def save_state(state):
    with open(BACKOFF + ".tmp", "w") as fh:
        json.dump(state, fh)
    os.replace(BACKOFF + ".tmp", BACKOFF)


def is_challenge(result):
    error = str(result.get("error", "")).lower()
    return bool(result.get("challenged") or result.get("challenge") or
                result.get("statuses") == [] or any(marker in error for marker in
                ("no_daily_views", "st=[]", "challenge", "captcha", "browse_429")))


def merge_artist(previous, result, now):
    views = result.get("daily_views")
    if result.get("error") or is_challenge(result) or not isinstance(views, dict) or not views:
        return previous
    for day, value in views.items():
        try:
            if dt.date.fromisoformat(day).isoformat() != day:
                return previous
        except (TypeError, ValueError):
            return previous
        if type(value) not in (int, float) or not 0 < value < float("inf"):
            return previous
    old = previous.get("daily_views") or {}
    if old and (max(views) < max(old) or len(views) < len(old)):
        return previous
    return {"mid": result.get("mid") or previous.get("mid"), "daily_views": views,
            "fetched_ts": now, "source": "charts.youtube.com"}


def fetch_pass(todo, mids, pg, results, challenged):
    consecutive = 0
    for i, artist in enumerate(todo):
        if i:
            time.sleep(0.8)  # preserve engine batch pacing
        try:
            result = engine_nw.fetch_yt_daily([artist], mids, pg=pg).get(artist)
        except Exception as exc:
            result = {"error": type(exc).__name__}
        results[artist] = result or {"error": "missing_result"}
        if is_challenge(results[artist]):
            challenged.append(artist)
            consecutive += 1
            if consecutive == 3:
                for remaining in todo[i + 1:]:
                    results[remaining] = {"error": "skipped_after_challenge"}
                break
        else:
            consecutive = 0


def fetch_results(artists, mids, challenged):
    from playwright.sync_api import sync_playwright
    results = {}
    todo = artists
    for pass_no in range(2):
        try:
            with sync_playwright() as p:
                b, _ctx, pg = engine_nw._launch_yt_browser(p)
                try:
                    fetch_pass(todo, mids, pg, results, challenged)
                finally:
                    b.close()
        except Exception as exc:
            for artist in todo:
                results.setdefault(artist, {"error": f"browser_{type(exc).__name__}"})
            break
        todo = [a for a in todo if not results[a].get("daily_views")]
        if challenged or not todo or pass_no:
            break
        time.sleep(5)
    return results


def refresh_once() -> bool:
    t0 = time.time()
    try:
        with open(BACKOFF) as fh:
            state = json.load(fh)
    except FileNotFoundError:
        state = {}
    deadline = state.get("next_attempt_not_before_ts", 0)
    if t0 < deadline:
        log(f"backoff: skipping attempt until {utc(deadline)}")
        return True
    artists = active_artists()
    if not artists:
        log("no active YT artists found; skipping")
        return False
    conn = state_sync.connect_pg()
    try:
        mids = build_mids(conn)
        prev = read_blob(conn, BLOB_NAME) or {}
        # Reserve the interval before navigation so a crashed browser also backs off.
        save_state({**state, "next_attempt_not_before_ts": t0 + BACKOFF_S})
        challenged = []
        results = fetch_results(artists, mids, challenged)
        challenge = {
            "challenged": bool(challenged),
            "challenged_artists": challenged,
            "last_attempt_ts": t0,
            "last_attempt_utc": utc(t0),
            "last_challenge_ts": t0 if challenged else state.get("last_challenge_ts"),
            "consecutive_challenged_refreshes": (
                state.get("consecutive_challenged_refreshes", 0) + 1 if challenged else 0),
            "next_attempt_not_before_ts": t0 + BACKOFF_S if challenged else 0,
        }
        save_state(challenge)
        now = time.time()
        yt = dict(prev.get("yt") or {})
        ok = []
        errs = {}
        for a in artists:
            r = results.get(a) or {}
            old = yt.get(a) or {}
            merged = merge_artist(old, r, now)
            if merged is old:
                errs[a] = r.get("error") or "invalid_or_older_daily_views"
                if old:
                    yt[a] = {"source": "charts.youtube.com", **old}
            else:
                yt[a] = merged
                ok.append(a)
        out = {
            "challenge": challenge,
            "generated_utc": dt.datetime.fromtimestamp(now, dt.timezone.utc).isoformat(),
            "generated_ts": now,
            "source": "box yt_oracle_pusher (charts.youtube.com Global daily views)",
            "active_artists": artists,
            "ok_artists": ok,
            "errors": errs,
            "yt": yt,
            "yt_mids": {a.lower(): mids[a.lower()] for a in artists if a.lower() in mids},
        }
        try:
            write_blob(conn, BLOB_NAME, out)
        except Exception as e:
            # transient Neon drop (e.g. "SSL SYSCALL error: EOF detected"): reconnect once and retry
            log(f"warn: blob write failed ({type(e).__name__}); reconnecting and retrying once")
            try:
                conn.close()
            except Exception:
                pass
            time.sleep(3)
            conn = state_sync.connect_pg()
            write_blob(conn, BLOB_NAME, out)
        tmp = LOCAL_COPY + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(out, fh, indent=1, sort_keys=True)
        os.replace(tmp, LOCAL_COPY)
        latest = {a: max(yt[a]["daily_views"]) for a in ok}
        log(f"active={len(artists)} ok={len(ok)} errors={json.dumps(errs)[:400]} latest={json.dumps(latest, sort_keys=True)} "
            f"elapsed={time.time()-t0:.1f}s blob=written")
        return len(ok) == len(artists)
    finally:
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--interval", type=int, default=1800, help="seconds between refreshes")
    args = ap.parse_args()
    import signal

    def _term(signum, _frame):
        log(f"received signal {signum}; exiting")
        heartbeat("stopped", signal=signum)
        sys.exit(128 + signum)

    for _s in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        try:
            signal.signal(_s, _term)
        except Exception:
            pass
    log(f"starting pid={os.getpid()} interval={args.interval}s once={args.once} DISPLAY={os.environ.get('DISPLAY', '')}")
    if os.environ.get("YT_LEAN_BROWSER", "0") == "1":
        _install_lean_browser()
    consec_fail = 0
    while True:
        ok = False
        heartbeat("refreshing", consec_fail=consec_fail)
        try:
            ok = refresh_once()
        except Exception as e:
            log(f"refresh failed: {type(e).__name__}: {state_sync.scrub(str(e))[:300]}")
            traceback.print_exc()
        except BaseException as e:  # e.g. SystemExit from a library; log before dying
            log(f"refresh aborted: {type(e).__name__}: {str(e)[:200]}")
            raise
        consec_fail = 0 if ok else consec_fail + 1
        if args.once:
            heartbeat("exited_once", ok=ok)
            return 0 if ok else 1
        # escalate persistent failure: exit so the supervisor relaunches a clean xvfb + browser
        if consec_fail >= 4:
            log(f"{consec_fail} consecutive failed refreshes; exiting for supervisor restart")
            heartbeat("exited_escalation", consec_fail=consec_fail)
            return 3
        nap = args.interval if ok else max(args.interval, BACKOFF_S)
        heartbeat("sleeping", ok=ok, consec_fail=consec_fail, next_refresh_ts=time.time() + nap)
        time.sleep(nap)


if __name__ == "__main__":
    sys.exit(main())
