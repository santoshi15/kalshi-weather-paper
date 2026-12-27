#!/usr/bin/env python3
"""
Resilient Read-Only Live L2 Order-Book & Trade Tape Collector for Kalshi Weather Markets.
Polls active high-volume KXHIGH, KXLOW, KXRAIN, KXTEMP markets every ~45 seconds,
storing full L2 price levels and incremental trade prints into SQLite (WAL mode).
READ-ONLY public market data only. Never places or cancels orders.
"""
import collections
import datetime as dt
import json
import logging
import os
import random
import signal
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = "https://api.elections.kalshi.com/trade-api/v2"
DATA_DIR = "/workspace/kalshi-weather/data/l2_live"
DB_PATH = os.path.join(DATA_DIR, "l2_tape.sqlite")
STATUS_PATH = os.path.join(DATA_DIR, "collector_status.json")
PID_PATH = "/workspace/kalshi-weather/collector/l2_recorder.pid"
LOG_PATH = "/workspace/kalshi-weather/collector/l2_recorder.log"

POLL_INTERVAL_SEC = 45.0
UNIVERSE_REFRESH_SEC = 900.0
MAX_WORKERS = 4
MAX_MARKETS = 75

TARGET_SERIES = {
    "KXHIGH": [
        "KXHIGHNY", "KXHIGHLAX", "KXHIGHMIA", "KXHIGHCHI", "KXHIGHTSFO",
        "KXHIGHAUS", "KXHIGHDEN", "KXHIGHTATL", "KXHIGHPHIL", "KXHIGHTDAL",
    ],
    "KXLOW": ["KXLOWTNYC", "KXLOWTLAX", "KXLOWTMIA", "KXLOWTCHI", "KXLOWTDEN"],
    "KXRAIN": ["KXRAIN", "KXRAINWKND"],
    "KXTEMP": ["KXTEMPNYCHS", "KXTEMPMIAH"],
}

os.makedirs(DATA_DIR, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_PATH), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("l2_recorder")

RUNNING = True


def handle_sig(signum, frame):
    global RUNNING
    log.info("Received signal %s, shutting down cleanly...", signum)
    RUNNING = False


signal.signal(signal.SIGTERM, handle_sig)
signal.signal(signal.SIGINT, handle_sig)


def fval(x):
    try:
        return float(x)
    except Exception:
        return None


class RateLimiter:
    def __init__(self):
        self.hits_429 = 0

    def get(self, path, params=None, tries=5):
        url = BASE + path
        if params:
            q = {k: v for k, v in params.items() if v is not None}
            if q:
                url += "?" + urllib.parse.urlencode(q)
        for attempt in range(tries):
            try:
                req = urllib.request.Request(
                    url,
                    headers={"User-Agent": "kalshi-weather-l2-collector/1.0 (read-only)"},
                )
                with urllib.request.urlopen(req, timeout=20) as resp:
                    return json.loads(resp.read())
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    return None
                if e.code == 429:
                    self.hits_429 += 1
                    sleep_s = min(30.0, (1.8 ** attempt) + random.uniform(0.3, 1.2))
                    time.sleep(sleep_s)
                    continue
                if 500 <= e.code < 600:
                    sleep_s = min(20.0, (1.6 ** attempt) + random.uniform(0.2, 0.8))
                    time.sleep(sleep_s)
                    continue
                raise
            except Exception:
                sleep_s = min(15.0, (1.5 ** attempt) + random.uniform(0.2, 0.8))
                time.sleep(sleep_s)
        return None


def init_db(db_path):
    conn = sqlite3.connect(db_path, timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_utc TEXT NOT NULL,
            ts_epoch REAL NOT NULL,
            ticker TEXT NOT NULL,
            series TEXT NOT NULL,
            family TEXT NOT NULL,
            event_ticker TEXT,
            close_time TEXT,
            hrs_to_close REAL,
            y_bid REAL,
            y_ask REAL,
            spread REAL,
            mid REAL,
            y_bid_tob_qty REAL,
            y_ask_tob_qty REAL,
            y_bid_2c_usd REAL,
            y_ask_2c_usd REAL,
            n_ask_2c_usd REAL,
            yes_levels_json TEXT,
            no_levels_json TEXT,
            vol REAL,
            oi REAL
        );
        CREATE INDEX IF NOT EXISTS idx_snap_ticker_ts ON snapshots(ticker, ts_epoch);
        CREATE INDEX IF NOT EXISTS idx_snap_fam_ts ON snapshots(family, ts_epoch);

        CREATE TABLE IF NOT EXISTS trades (
            trade_id TEXT PRIMARY KEY,
            ts_utc TEXT NOT NULL,
            ts_epoch REAL NOT NULL,
            ticker TEXT NOT NULL,
            series TEXT NOT NULL,
            family TEXT NOT NULL,
            yes_price REAL NOT NULL,
            count REAL NOT NULL,
            taker_side TEXT NOT NULL,
            recorded_at_utc TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_trades_ticker_ts ON trades(ticker, ts_epoch);

        CREATE TABLE IF NOT EXISTS poll_cycles (
            cycle_id INTEGER PRIMARY KEY AUTOINCREMENT,
            started_utc TEXT NOT NULL,
            finished_utc TEXT NOT NULL,
            duration_sec REAL NOT NULL,
            markets_polled INTEGER NOT NULL,
            snapshots_saved INTEGER NOT NULL,
            new_trades INTEGER NOT NULL,
            errors INTEGER NOT NULL,
            hits_429 INTEGER NOT NULL
        );
        """
    )
    conn.commit()
    return conn


def discover_active_markets(api):
    """Select top active markets across KXHIGH, KXLOW, KXRAIN, KXTEMP."""
    all_mkts = []
    now = dt.datetime.now(dt.timezone.utc)

    def fetch_series(item):
        fam, sid = item
        j = api.get("/markets", {"series_ticker": sid, "status": "open", "limit": 200})
        out = []
        for m in (j or {}).get("markets") or []:
            vol = fval(m.get("volume_fp") or m.get("volume")) or 0.0
            vol24 = fval(m.get("volume_24h_fp")) or 0.0
            oi = fval(m.get("open_interest_fp") or m.get("open_interest")) or 0.0
            ct = m.get("close_time") or ""
            try:
                hrs = (dt.datetime.fromisoformat(ct.replace("Z", "+00:00")) - now).total_seconds() / 3600.0
            except Exception:
                hrs = 999.0
            if hrs < -0.5 or hrs > 120.0:
                continue
            if vol <= 0 and oi <= 0:
                continue
            out.append({
                "ticker": m["ticker"],
                "series": sid,
                "family": fam,
                "event_ticker": m.get("event_ticker"),
                "close_time": ct,
                "hrs_to_close": hrs,
                "vol": vol,
                "vol24": vol24,
                "oi": oi,
            })
        return out

    jobs = [(fam, sid) for fam, sids in TARGET_SERIES.items() for sid in sids]
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        for batch in ex.map(fetch_series, jobs):
            all_mkts.extend(batch)

    # Stratified quotas to ensure balanced L2 coverage across all 4 families
    quotas = {"KXHIGH": 32, "KXLOW": 14, "KXRAIN": 15, "KXTEMP": 14}
    selected = []
    for fam, q in quotas.items():
        sub = [m for m in all_mkts if m["family"] == fam]
        # Prefer near-expiry high-activity markets (today/next 24h) + top volume
        sub.sort(key=lambda m: (0 if m["hrs_to_close"] <= 24 else 1, -(m["vol24"] + 0.5 * m["vol"] + m["oi"])))
        selected.extend(sub[:q])

    selected = selected[:MAX_MARKETS]
    fam_cnt = collections.Counter(m["family"] for m in selected)
    log.info("Universe refreshed: %d markets (%s)", len(selected), dict(fam_cnt))
    return selected


def poll_one_market(api, m, last_trade_ts):
    t = m["ticker"]
    now = dt.datetime.now(dt.timezone.utc)
    now_iso = now.isoformat()
    now_ep = now.timestamp()

    ob_resp = api.get(f"/markets/{t}/orderbook")
    if not ob_resp:
        return None, []
    ob = ob_resp.get("orderbook_fp") or {}
    ybids = sorted([(float(p), float(q)) for p, q in (ob.get("yes_dollars") or [])], key=lambda x: -x[0])
    nbids = sorted([(float(p), float(q)) for p, q in (ob.get("no_dollars") or [])], key=lambda x: -x[0])
    yasks = sorted([(round(1.0 - p, 4), q) for p, q in nbids], key=lambda x: x[0])
    nasks = sorted([(round(1.0 - p, 4), q) for p, q in ybids], key=lambda x: x[0])

    y_bid = ybids[0][0] if ybids else None
    y_ask = yasks[0][0] if yasks else None
    spread = round(y_ask - y_bid, 4) if (y_bid is not None and y_ask is not None) else None
    mid = round((y_bid + y_ask) / 2.0, 4) if spread is not None else (y_ask if y_ask is not None else y_bid)

    y_bid_tob_qty = ybids[0][1] if ybids else 0.0
    y_ask_tob_qty = yasks[0][1] if yasks else 0.0
    y_bid_2c_usd = round(sum(p * q for p, q in ybids if y_bid is not None and p >= y_bid - 0.0201), 2)
    y_ask_2c_usd = round(sum(p * q for p, q in yasks if y_ask is not None and p <= y_ask + 0.0201), 2)
    n_ask_2c_usd = round(sum(p * q for p, q in nasks if nasks and p <= nasks[0][0] + 0.0201), 2)

    try:
        hrs = round((dt.datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")) - now).total_seconds() / 3600.0, 3)
    except Exception:
        hrs = None

    snap = (
        now_iso, now_ep, t, m["series"], m["family"], m["event_ticker"], m["close_time"], hrs,
        y_bid, y_ask, spread, mid, y_bid_tob_qty, y_ask_tob_qty,
        y_bid_2c_usd, y_ask_2c_usd, n_ask_2c_usd,
        json.dumps(ybids), json.dumps(nbids), m["vol"], m["oi"],
    )

    # Incremental trade tape poll
    params = {"ticker": t, "limit": 100}
    if t in last_trade_ts:
        params["min_ts"] = int(last_trade_ts[t]) - 2
    tr_resp = api.get("/markets/trades", params)
    trade_rows = []
    max_ep = last_trade_ts.get(t, now_ep - 3600)
    for tr in (tr_resp or {}).get("trades") or []:
        tid = tr.get("trade_id")
        yp = fval(tr.get("yes_price_dollars"))
        cnt = fval(tr.get("count_fp") or tr.get("count"))
        ts_s = tr.get("created_time")
        tside = tr.get("taker_side")
        if not tid or yp is None or cnt is None or not ts_s or tside not in ("yes", "no"):
            continue
        try:
            tr_ep = dt.datetime.fromisoformat(ts_s.replace("Z", "+00:00")).timestamp()
        except Exception:
            continue
        if tr_ep > max_ep:
            max_ep = tr_ep
        trade_rows.append((tid, ts_s, tr_ep, t, m["series"], m["family"], yp, cnt, tside, now_iso))

    return snap, trade_rows, max_ep


def main():
    with open(PID_PATH, "w") as fh:
        fh.write(str(os.getpid()))
    log.info("Starting Kalshi Weather L2 Recorder (PID=%d, DB=%s)", os.getpid(), DB_PATH)

    conn = init_db(DB_PATH)
    api = RateLimiter()
    universe = []
    last_refresh = 0.0
    last_trade_ts = {}
    cycle_num = 0

    try:
        while RUNNING:
            t0 = time.time()
            started_utc = dt.datetime.now(dt.timezone.utc).isoformat()
            hits_before = api.hits_429

            if not universe or (t0 - last_refresh) >= UNIVERSE_REFRESH_SEC:
                try:
                    universe = discover_active_markets(api)
                    last_refresh = t0
                except Exception as e:
                    log.error("Universe refresh failed: %s", e)

            snaps = []
            trades = []
            errors = 0

            def _worker(m):
                try:
                    return poll_one_market(api, m, last_trade_ts)
                except Exception:
                    return None

            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
                for m, res in zip(universe, ex.map(_worker, universe)):
                    if res is None or res[0] is None:
                        errors += 1
                        continue
                    snap, trows, max_ep = res
                    snaps.append(snap)
                    trades.extend(trows)
                    last_trade_ts[m["ticker"]] = max_ep

            cur = conn.cursor()
            if snaps:
                cur.executemany(
                    """
                    INSERT INTO snapshots (
                        ts_utc, ts_epoch, ticker, series, family, event_ticker, close_time, hrs_to_close,
                        y_bid, y_ask, spread, mid, y_bid_tob_qty, y_ask_tob_qty,
                        y_bid_2c_usd, y_ask_2c_usd, n_ask_2c_usd,
                        yes_levels_json, no_levels_json, vol, oi
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    snaps,
                )
            new_trades = 0
            if trades:
                before_cnt = cur.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
                cur.executemany(
                    """
                    INSERT OR IGNORE INTO trades (
                        trade_id, ts_utc, ts_epoch, ticker, series, family,
                        yes_price, count, taker_side, recorded_at_utc
                    ) VALUES (?,?,?,?,?,?,?,?,?,?)
                    """,
                    trades,
                )
                after_cnt = cur.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
                new_trades = after_cnt - before_cnt

            dur = round(time.time() - t0, 2)
            finished_utc = dt.datetime.now(dt.timezone.utc).isoformat()
            hits_cycle = api.hits_429 - hits_before
            cur.execute(
                """
                INSERT INTO poll_cycles (
                    started_utc, finished_utc, duration_sec, markets_polled,
                    snapshots_saved, new_trades, errors, hits_429
                ) VALUES (?,?,?,?,?,?,?,?)
                """,
                (started_utc, finished_utc, dur, len(universe), len(snaps), new_trades, errors, hits_cycle),
            )
            conn.commit()
            cycle_num += 1

            tot_snaps = cur.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0]
            tot_trades = cur.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
            status = {
                "pid": os.getpid(),
                "updated_utc": finished_utc,
                "cycle": cycle_num,
                "markets_polled": len(universe),
                "last_cycle_sec": dur,
                "last_snaps": len(snaps),
                "last_new_trades": new_trades,
                "last_errors": errors,
                "last_429": hits_cycle,
                "total_snapshots": tot_snaps,
                "total_trades": tot_trades,
                "db_size_mb": round(os.path.getsize(DB_PATH) / 1e6, 3),
            }
            tmp = STATUS_PATH + ".tmp"
            with open(tmp, "w") as fh:
                json.dump(status, fh, indent=2)
            os.replace(tmp, STATUS_PATH)

            log.info(
                "Cycle #%d: %d snaps, %d new trades, %d errs, %d 429s in %.1fs (total: %d snaps, %d trades, %.2fMB)",
                cycle_num, len(snaps), new_trades, errors, hits_cycle, dur, tot_snaps, tot_trades, status["db_size_mb"],
            )

            sleep_for = max(2.0, POLL_INTERVAL_SEC - dur)
            end_sleep = time.time() + sleep_for
            while RUNNING and time.time() < end_sleep:
                time.sleep(1.0)
    finally:
        conn.close()
        log.info("L2 Recorder exited cleanly.")


if __name__ == "__main__":
    main()
