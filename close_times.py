#!/usr/bin/env python3
"""KW-21: add close_time / expected_expiration_time to open positions and open orders
in the published dashboard snapshots (v1.0, Weather v2.0, RT & YouTube).

Metadata enrichment only: runs inside pages-mirror/publish.py on the copies it publishes.
Never touches engines, brokers, strategy files, or the engines' own snapshot files.

Lookup order per ticker (never hammers Kalshi):
  1. close_time already on the row (RT & YouTube stores it)
  2. permanent cache  data/close_time_cache.json  (ticker -> times)
  3. L2 recorder tape data/l2_live/l2_tape.sqlite (latest close_time seen for the ticker; local, read-only)
  4. public Kalshi GET /markets/{ticker}, once per unknown ticker, 5s timeout, at most
     MAX_FETCH_PER_RUN fetches per publish cycle; failures retried at most every RETRY_SEC.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import urllib.request

ROOT = "/workspace/kalshi-weather"
CACHE = os.path.join(ROOT, "data", "close_time_cache.json")
L2_DB = os.path.join(ROOT, "data", "l2_live", "l2_tape.sqlite")
API = "https://api.elections.kalshi.com/trade-api/v2/markets/"
MAX_FETCH_PER_RUN = 25
RETRY_SEC = 600
OPEN_ORDER_STATUSES = {"open", "partial", "partially_filled", "resting"}

_mem: dict | None = None
_mem_mtime: float = 0.0
_fail_at: dict[str, float] = {}


def _load_cache() -> dict:
    global _mem, _mem_mtime
    try:
        m = os.path.getmtime(CACHE)
    except OSError:
        m = 0.0
    if _mem is None or m != _mem_mtime:
        try:
            with open(CACHE) as f:
                _mem = json.load(f)
            if not isinstance(_mem, dict):
                _mem = {}
        except Exception:
            _mem = {}
        _mem_mtime = m
    return _mem


def _save_cache(c: dict) -> None:
    global _mem_mtime
    tmp = CACHE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(c, f, separators=(",", ":"), sort_keys=True)
    os.replace(tmp, CACHE)
    try:
        _mem_mtime = os.path.getmtime(CACHE)
    except OSError:
        pass


def _from_l2(tickers: list[str]) -> dict[str, dict]:
    out: dict[str, dict] = {}
    if not tickers or not os.path.exists(L2_DB):
        return out
    try:
        conn = sqlite3.connect(f"file:{L2_DB}?mode=ro", uri=True, timeout=5.0)
        try:
            for t in tickers:
                r = conn.execute(
                    "SELECT close_time FROM snapshots WHERE ticker=? AND close_time IS NOT NULL AND close_time<>'' "
                    "ORDER BY ts_epoch DESC LIMIT 1", (t,)).fetchone()
                if r and r[0]:
                    out[t] = {"close_time": r[0], "expected_expiration_time": None, "src": "l2_tape"}
        finally:
            conn.close()
    except Exception:
        pass
    return out


def _from_kalshi(ticker: str) -> dict | None:
    try:
        req = urllib.request.Request(API + urllib.request.quote(ticker), headers={"Accept": "application/json", "User-Agent": "kalshi-paper-dashboard/1.0"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            m = (json.loads(resp.read().decode("utf-8")) or {}).get("market") or {}
        ct = m.get("close_time")
        if not ct:
            return None
        return {"close_time": ct, "expected_expiration_time": m.get("expected_expiration_time"), "src": "kalshi_api"}
    except Exception:
        return None


def resolve(tickers: set[str]) -> dict[str, dict]:
    cache = _load_cache()
    missing = [t for t in sorted(tickers) if t and not (cache.get(t) or {}).get("close_time")]
    changed = False
    if missing:
        for t, v in _from_l2(missing).items():
            cache[t] = v
            changed = True
        missing = [t for t in missing if not (cache.get(t) or {}).get("close_time")]
    fetched = 0
    now = time.time()
    for t in missing:
        if fetched >= MAX_FETCH_PER_RUN:
            break
        if now - _fail_at.get(t, 0) < RETRY_SEC:
            continue
        fetched += 1
        v = _from_kalshi(t)
        if v:
            cache[t] = v
            changed = True
        else:
            _fail_at[t] = now
    if changed:
        try:
            _save_cache(cache)
        except Exception:
            pass
    return cache


def _is_open_order(o: dict) -> bool:
    return str(o.get("status", "")).lower() in OPEN_ORDER_STATUSES


def _is_open_pos(p: dict) -> bool:
    return str(p.get("status", "")).lower() == "open"


def _lists_weather(snap: dict):
    """Yield (list, predicate) of row lists that hold open orders / positions in a v1/v2 snapshot."""
    out = []
    for key, pred in (("all_orders", _is_open_order), ("sample_orders", _is_open_order),
                      ("all_positions", _is_open_pos), ("sample_positions", _is_open_pos)):
        if isinstance(snap.get(key), list):
            out.append((snap[key], pred))
    ovs = []
    if isinstance(snap.get("overview"), dict):
        ovs.append(snap["overview"])
    for v in (snap.get("by_account") or {}).values():
        if isinstance(v, dict) and isinstance(v.get("overview"), dict):
            ovs.append(v["overview"])
    for ov in ovs:
        for key in ("active_orders", "open_positions"):
            if isinstance(ov.get(key), list):
                out.append((ov[key], lambda r: True))  # these lists only contain open rows
    return out


def _lists_nw(snap: dict):
    out = []
    for key in ("resting_orders", "open_positions"):
        if isinstance(snap.get(key), list):
            out.append((snap[key], lambda r: True))
    if isinstance(snap.get("recent_orders"), list):
        out.append((snap["recent_orders"], _is_open_order))
    return out


def enrich(snap: dict, kind: str) -> dict:
    """Mutates and returns snap, adding close_time (+expected_expiration_time) to open rows."""
    try:
        lists = _lists_nw(snap) if kind == "nw" else _lists_weather(snap)
        need = set()
        for rows, pred in lists:
            for r in rows:
                if isinstance(r, dict) and pred(r) and r.get("ticker") and not r.get("close_time"):
                    need.add(r["ticker"])
        cache = resolve(need) if need else _load_cache()
        # Ledger rows for filled-but-unsettled positions come from the order row (status "filled",
        # or "canceled_partial"), so also stamp every order/position row whose ticker still has an
        # open position or resting order. Only cached tickers are used; no extra API calls.
        open_tickers = set()
        for rows, pred in lists:
            for r in rows:
                if isinstance(r, dict) and pred(r) and r.get("ticker"):
                    open_tickers.add(r["ticker"])
        if kind != "nw":
            extra = []
            for key in ("all_orders", "sample_orders", "all_positions", "sample_positions"):
                if isinstance(snap.get(key), list):
                    extra.append((snap[key], lambda r, ot=open_tickers: r.get("ticker") in ot))
            lists = list(lists) + extra
        filled = missing = 0
        counted = set()
        for rows, pred in lists:
            for r in rows:
                if not (isinstance(r, dict) and pred(r) and r.get("ticker")):
                    continue
                c = cache.get(r["ticker"]) or {}
                if not r.get("close_time") and c.get("close_time"):
                    r["close_time"] = c["close_time"]
                if not r.get("expected_expiration_time") and c.get("expected_expiration_time"):
                    r["expected_expiration_time"] = c["expected_expiration_time"]
                if id(r) in counted:
                    continue
                counted.add(id(r))
                if r.get("close_time"):
                    filled += 1
                else:
                    missing += 1
        snap["close_time_enrichment"] = {"open_rows_with_close_time": filled, "open_rows_missing": missing}
    except Exception as e:  # never break publishing
        snap["close_time_enrichment"] = {"error": str(e)[:200]}
    return snap
