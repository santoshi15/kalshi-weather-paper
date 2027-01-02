"""Independent, public-data-only Tech & Companies maker observation log."""

import argparse
import json
import logging
import math
import random
import re
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path

import requests

logger = logging.getLogger(__name__)
HERE = Path(__file__).resolve().parent
SERIES = [
    "KX" + s
    for s in [
        "LLM1",
        "TOPMODEL",
        "LLMH2H",
        "MODELHIGH",
        "CODINGMODEL",
        "GPT6",
        "GPT5",
        "CLAUDE5",
        "CLAUDE",
        "SPACEXCOUNT",
        "SPACEXSTARSHIP",
        "STARSHIP",
        "STARSHIPLAUNCH",
        "SPACEXREUSE",
        "TSLAEARN",
        "MSFTEARN",
        "METAEARN",
        "AMZNEARN",
        "ORCLEARN",
        "PLTREARN",
        "RDDTEARN",
        "SMCIEARN",
        "CRWVEARN",
        "COINEARN",
        "IPHONEPRICE",
        "AAPLIPHONEREV",
        "OPENAICEO",
        "TSLAENERGYREV",
        "NVDAGUIDREV",
        "MUGUIDREV",
        "ORCLOCIREV",
        "AVGOAISEMIREV",
        "NKEFOOTREV",
        "PROJECTHELIX",
        "VISIONPRO",
        "SUPERBOWLAD",
    ]
]
DAY, END, GRACE = 86400, 21600, 3600
RULE = {
    "series": SERIES,
    "horizon_seconds": DAY,
    "touch_end_seconds_before_close": END,
    "grace_seconds": GRACE,
    "contracts": 100,
    "premium_usd": 100,
    "band": [0.70, 0.95],
    "mark": "Last trade strictly before min(close, expiration) minus 24h, YES wins ties",
    "touch": "100 opposite non-block contracts at or through bid by close minus 6h",
}


def utc(t):
    return datetime.fromtimestamp(t, UTC).isoformat()


def ts(value):
    return datetime.fromisoformat(value).timestamp()


def reference(m):
    return min(ts(m["close_time"]), ts(m.get("expiration_time") or m["close_time"]))


def valid(series, ticker):
    return (
        series in SERIES
        and isinstance(ticker, str)
        and bool(re.fullmatch(series + r"-[A-Z0-9]+(?:[.-][A-Z0-9]+)*", ticker))
    )


class Public:
    def __init__(self):
        self.session = requests.Session()
        self.session.trust_env = False
        self.fees = {}
        self.last_open = {}
        self.carried = set()
        self.min_gap = 0.30
        self.requests = self.http_429 = 0

    def get(self, path, **params):
        for attempt in range(7):
            time.sleep(self.min_gap)
            self.requests += 1
            retry_after = 0
            try:
                r = self.session.get(
                    "https://api.elections.kalshi.com/trade-api/v2/" + path,
                    params=params,
                    timeout=12,
                    allow_redirects=False,
                )
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                if attempt == 6:
                    raise
            else:
                if r.status_code == 429:
                    self.http_429 += 1
                    self.min_gap = min(0.75, self.min_gap + 0.08)
                elif not 500 <= r.status_code < 600:
                    r.raise_for_status()
                    self.min_gap = max(0.30, self.min_gap - 0.02)
                    return r.json()
                if attempt == 6:
                    r.raise_for_status()
                try:
                    delay = float(r.headers.get("Retry-After", 0))
                    if math.isfinite(delay):
                        retry_after = delay
                except (TypeError, ValueError):
                    pass
            backoff = min(30, 2**attempt + random.uniform(0.25, 1.25))
            time.sleep(max(backoff, retry_after))

    def pages(self, path, key, **params):
        while True:
            data = self.get(path, limit=1000, **params)
            yield data[key]
            if not data.get("cursor"):
                return
            params["cursor"] = data["cursor"]

    def discover_series(self, s):
        if s not in self.fees:
            info = self.get("series/" + s)["series"]
            if info["ticker"] != s:
                raise ValueError("series mismatch")
            self.fees[s] = {
                "fee_type": info["fee_type"],
                "fee_multiplier": float(info["fee_multiplier"]),
            }
        rows = {}
        for page in self.pages("markets", "markets", series_ticker=s, status="open"):
            for m in page:
                if not valid(s, m.get("ticker")):
                    logger.warning("Skipped invalid %s ticker %r", s, m.get("ticker"))
                    continue
                rows[m["ticker"]] = dict(m, series=s, **self.fees[s])
        return rows

    def discover(self):
        self.carried.clear()
        remaining = SERIES
        for _ in range(2):
            failed = []
            for s in remaining:
                try:
                    rows = self.discover_series(s)
                except Exception:
                    logger.exception("Discovery failed for %s", s)
                    failed.append(s)
                    continue
                self.last_open[s] = rows
                yield s, rows
            remaining = failed
        for s in remaining:
            if s in self.last_open:
                self.carried.add(s)
                yield s, self.last_open[s]

    def trade_pages(self, ticker, **params):
        for page in self.pages("markets/trades", "trades", ticker=ticker, **params):
            if any(t["ticker"] != ticker for t in page):
                raise ValueError("foreign trade")
            yield page


def upcoming(m):
    price = m.get("last_price_dollars")
    p = float(price) if price and float(m.get("volume_fp") or 0) else None
    return {
        "ticker": m["ticker"],
        "cutoff_utc": utc(reference(m) - DAY),
        "favorite_price": None if p is None else round(max(p, 1 - p), 4),
    }


def dry_run():
    now = time.time()
    counts, soon = {}, []
    for s, rows in Public().discover():
        counts[s] = len(rows)
        soon.extend(upcoming(m) for m in rows.values() if now < reference(m) - DAY <= now + 7 * DAY)
    print(
        json.dumps(
            {
                "as_of": utc(now),
                "counts": counts,
                "total": sum(counts.values()),
                "next_week": sorted(soon, key=lambda x: x["cutoff_utc"]),
            },
            indent=2,
        )
    )


def latest_before(trades, cutoff):
    return max(
        (t for t in trades if ts(t["created_time"]) < cutoff),
        key=lambda t: ts(t["created_time"]),
        default=None,
    )


def favorite(t):
    side = "yes" if float(t["yes_price_dollars"]) >= 0.5 else "no"
    p = float(t[side + "_price_dollars"])
    return side, p, 0.70 <= p <= 0.95


def fee(p, qty, fee_type, mult, maker=True):
    if fee_type not in ("quadratic", "quadratic_with_maker_fees"):
        raise ValueError("Unsupported fee schedule")
    if maker and fee_type == "quadratic":
        return 0
    rate = 0.0175 if maker else 0.07
    return math.ceil(round(rate * mult * qty * p * (1 - p) * 100, 6)) / 100


def filled(volume, ahead, qty):
    return min(qty, max(0, round(volume - ahead, 4)))


def volume(trades, start, end, side, p):
    opposite = "no" if side == "yes" else "yes"
    return round(
        sum(
            float(t["count_fp"])
            for t in trades
            if not t.get("is_block_trade")
            and t["taker_side"] == opposite
            and start <= ts(t["created_time"]) <= end
            and float(t[side + "_price_dollars"]) <= p
        ),
        4,
    )


def book(api, ticker, side, p):
    raw = api.get(f"markets/{ticker}/orderbook", depth=0)["orderbook_fp"]
    b = {"book_utc": utc(time.time())}
    for name in ("yes", "no"):
        levels = [(float(x), float(q)) for x, q in raw[name + "_dollars"]]
        b[name + "_bid"] = max((x for x, q in levels if q), default=None)
        if name == side:
            b.update(
                depth=levels,
                depth_at_price=sum(q for x, q in levels if x == p),
                queue_ahead=sum(q for x, q in levels if x >= p),
            )
    for name, opposite in (("yes", "no"), ("no", "yes")):
        bid = b[opposite + "_bid"]
        b[name + "_ask"] = None if bid is None else round(1 - bid, 4)
    bid, ask = b[side + "_bid"], b[side + "_ask"]
    b.update(
        spread=None if None in (bid, ask) else round(ask - bid, 4),
        would_cross=ask is not None and p >= ask,
    )
    return b


def connect(path):
    db = sqlite3.connect(path)
    db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS meta(shadow_started_utc TEXT);
        CREATE TABLE IF NOT EXISTS markets(ticker TEXT PRIMARY KEY, data TEXT, done INTEGER);
        CREATE TABLE IF NOT EXISTS evaluations(ticker TEXT PRIMARY KEY, cutoff_utc TEXT,
            logged_utc TEXT, reason TEXT, mark TEXT);
        CREATE TABLE IF NOT EXISTS signals(ticker TEXT PRIMARY KEY, data TEXT);
        CREATE TABLE IF NOT EXISTS observations(ticker TEXT, book_utc TEXT, bid REAL,
            below_bid_limit INTEGER, depth_at_price REAL, inferred_cancels REAL, volume REAL);
    """)
    with db:
        db.execute("INSERT INTO meta SELECT ? WHERE NOT EXISTS(SELECT 1 FROM meta)", (utc(time.time()),))
    return db


def evaluate(db, api, m, started, now):
    ticker = m["ticker"]
    cutoff = reference(m) - DAY
    if now < cutoff or cutoff < started:
        return None
    reason, mark, signal = "missed_late", None, None
    if now <= cutoff + GRACE and m["status"] in ("active", "open"):
        # Public trades are newest first. Skip any boundary-second prints.
        for page in api.trade_pages(ticker, max_ts=math.ceil(cutoff)):
            mark = latest_before(page, cutoff)
            if mark:
                break
        reason = "no_mark"
        if mark:
            side, p, qualifies = favorite(mark)
            reason = "out_of_band"
            if qualifies:
                b = book(api, ticker, side, p)
                if time.time() <= cutoff + GRACE:
                    reason = "signal"
                    signal = dict(
                        ticker=ticker,
                        series=m["series"],
                        event_ticker=m["event_ticker"],
                        cutoff_utc=utc(cutoff),
                        reference_close=utc(reference(m)),
                        logged_utc=utc(time.time()),
                        mark_utc=mark["created_time"],
                        mark_yes=float(mark["yes_price_dollars"]),
                        side=side,
                        p=p,
                        fee_type=m["fee_type"],
                        fee_multiplier=m["fee_multiplier"],
                        qty_100usd=math.floor(100 / p),
                        qty_100=100,
                        volume=0,
                        touched=False,
                        filled_100=0,
                        filled_100usd=0,
                        status="open",
                        **b,
                    )
                else:
                    reason = "missed_late"
    db.execute(
        "INSERT INTO evaluations VALUES(?,?,?,?,?)",
        (ticker, utc(cutoff), utc(time.time()), reason, json.dumps(mark)),
    )
    return signal


def track(db, api, m, s):
    ticker, side, p = s["ticker"], s["side"], s["p"]
    start, close = ts(s["cutoff_utc"]), ts(m["close_time"])
    # Observe the book first so the trade query covers the entire depth interval.
    active = m["status"] in ("active", "open") and time.time() < close
    b = book(api, ticker, side, p) if active else None
    pages = api.trade_pages(ticker, min_ts=int(start) - 1, max_ts=math.floor(close) + 1)
    trades = [t for page in pages for t in page]
    total = volume(trades, start, close, side, p)
    proxy = volume(trades, start, ts(s["reference_close"]) - END, side, p)
    s.update(
        volume=total,
        touch_volume=proxy,
        touched=proxy >= 100,
        actual_close=m["close_time"],
        result=m.get("result"),
        status=m["status"],
    )
    if b is not None:
        bid = b[side + "_bid"]
        at_price = volume(
            [t for t in trades if float(t[side + "_price_dollars"]) == p],
            ts(s.get("last_book", s["book_utc"])),
            ts(b["book_utc"]),
            side,
            p,
        )
        inferred = max(0, s.get("last_depth", s["depth_at_price"]) - b["depth_at_price"] - at_price)
        db.execute(
            "INSERT INTO observations VALUES(?,?,?,?,?,?,?)",
            (ticker, b["book_utc"], bid, bid is None or bid < p, b["depth_at_price"], inferred, total),
        )
        s.update(
            last_book=b["book_utc"],
            last_depth=b["depth_at_price"],
            last_bid=bid,
            inferred_cancels=round(s.get("inferred_cancels", 0) + inferred, 4),
        )
    result = s["result"]
    payout = m.get("settlement_value_dollars")
    if payout == "":
        payout = None
    if payout is None and result in ("yes", "no"):
        payout = int(result == "yes")
    s["settlement"] = None if payout is None else float(payout)
    for size in ("100", "100usd"):
        qty = s["qty_" + size]
        n = 0 if s["would_cross"] else filled(total, s["queue_ahead"], qty)
        s["filled_" + size] = n
        for label, count in (("", n), ("full_", qty)):
            cost = fee(p, count, s["fee_type"], s["fee_multiplier"])
            s[label + "maker_fee_" + size] = cost
            s[label + "taker_fee_" + size] = fee(p, count, s["fee_type"], s["fee_multiplier"], False)
            if payout is not None:
                win = float(payout) if side == "yes" else 1 - float(payout)
                s[label + "net_" + size] = round((win - p) * count - cost, 6)
            else:
                s.pop(label + "net_" + size, None)
        if payout is not None:
            s["touch_net_" + size] = s["full_net_" + size] if s["touched"] else 0
    return m["status"] in ("finalized", "settled") and payout is not None


def snapshot(db, started, discovered, rows):
    now = time.time()
    future = sorted((m for m in rows.values() if reference(m) - DAY > now), key=reference)
    signals = [json.loads(r[0]) for r in db.execute("SELECT data FROM signals ORDER BY rowid DESC")]
    settled = [
        s
        for s in signals
        if s["status"] in ("finalized", "settled")
        and s.get("settlement") is not None
        and s["filled_100"] > 0
    ]
    count = sum(s["filled_100"] > 0 for s in signals)
    recent = (
        "ticker",
        "side",
        "p",
        "logged_utc",
        "cutoff_utc",
        "status",
        "would_cross",
        "filled_100",
        "filled_100usd",
        "touched",
        "result",
        "net_100",
        "net_100usd",
    )
    return {
        "generated_at": utc(now),
        "shadow_started_utc": utc(started),
        "rule": RULE,
        "last_discovery_utc": utc(discovered),
        "open_markets": len(rows),
        "tracked": len(future),
        "next_cutoffs": [upcoming(m) for m in future[:10]],
        "evaluations": db.execute("SELECT count(*) FROM evaluations").fetchone()[0],
        "signals_logged": len(signals),
        "would_have_filled": count,
        "touch_proxy": sum(s["touched"] for s in signals),
        "fill_rate": count / len(signals) if signals else 0,
        "wins": sum(s["result"] == s["side"] for s in settled),
        "losses": sum(s["result"] in ("yes", "no") and s["result"] != s["side"] for s in settled),
        "net_100": round(sum(s["net_100"] for s in settled), 2),
        "net_100usd": round(sum(s["net_100usd"] for s in settled), 2),
        "recent_signals": [{k: s.get(k) for k in recent} for s in signals[:20]],
    }


def cycle(db, api):
    started = ts(db.execute("SELECT * FROM meta").fetchone()[0])
    api.requests = api.http_429 = 0
    found = dict(api.discover())
    discovered = time.time()
    rows = {k: m for group in found.values() for k, m in group.items()}
    pending = {
        k: json.loads(data) for k, data in db.execute("SELECT ticker,data FROM markets WHERE NOT done")
    }
    evaluated = {r[0] for r in db.execute("SELECT ticker FROM evaluations")}
    for ticker in dict.fromkeys([*rows, *pending]):
        try:
            old = pending.get(ticker, {})
            m = rows.get(ticker)
            # Cached lists provide coverage, but settlement needs current status.
            if m is None or m["series"] in api.carried:
                series = old["series"] if m is None else m["series"]
                if not valid(series, ticker):
                    continue
                m = api.get("markets/" + ticker)["market"]
                if m["ticker"] != ticker:
                    raise ValueError("foreign market")
                fees = api.fees.get(series, old)
                m.update(series=series, fee_type=fees["fee_type"], fee_multiplier=fees["fee_multiplier"])
            history = old.copy() or {
                "series": m["series"],
                "first_close": m["close_time"],
                "first_seen_utc": utc(discovered),
                "expected_expiration_time": m.get("expected_expiration_time"),
                "scheduled_cutoff": utc(reference(m) - DAY),
                "changes": [],
            }
            if "close_time" in history and ts(history["close_time"]) != ts(m["close_time"]):
                history["changes"].append([utc(discovered), m["close_time"]])
            history.update(
                close_time=m["close_time"],
                expiration_time=m.get("expiration_time"),
                fee_type=m["fee_type"],
                fee_multiplier=m["fee_multiplier"],
            )
            if history != old:
                with db:
                    db.execute(
                        "INSERT OR REPLACE INTO markets VALUES(?,?,0)", (ticker, json.dumps(history))
                    )
            row = db.execute("SELECT data FROM signals WHERE ticker=?", (ticker,)).fetchone()
            with db:
                signal = json.loads(row[0]) if row else None
                if ticker not in evaluated:
                    signal = evaluate(db, api, m, started, time.time())
                done = m["status"] in ("finalized", "settled")
                if signal:
                    if row:
                        done = track(db, api, m, signal)
                    db.execute(
                        """INSERT INTO signals VALUES(?,?) ON CONFLICT(ticker)
                                  DO UPDATE SET data=excluded.data""",
                        (ticker, json.dumps(signal)),
                    )
                if done:
                    db.execute("UPDATE markets SET done=1 WHERE ticker=?", (ticker,))
        except Exception:
            logger.exception("Shadow update failed for %s", ticker)
    snap = snapshot(db, started, discovered, rows)
    missing = set(SERIES) - found.keys()
    snap["missing_series"] = sorted(missing)
    snap["discovery_failed_series"] = [
        {"series": s, "carried": s in api.carried} for s in sorted(missing | api.carried)
    ]
    snap["carry_forward"] = len(api.carried)
    snap["http_429"] = api.http_429
    snap["requests"] = api.requests
    return snap


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Discovery only, no local writes")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.dry_run:
        return dry_run()
    api = Public()
    db = connect(HERE / "paper_trading_shadow.sqlite")
    path = HERE / "live_snapshot_shadow.json"
    while True:
        start = time.monotonic()
        snap = cycle(db, api)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(snap, allow_nan=False))
        tmp.replace(path)
        if args.once:
            return
        time.sleep(max(1, 120 - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
