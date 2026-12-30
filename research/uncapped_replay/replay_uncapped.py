#!/usr/bin/env python3
"""KW-30: HYPOTHETICAL replay of the Weather v2.1 $2,500 account (acct_v2_2500) maker orders as if they had
been sized by available cash ("uncapped"), limited only by real public trade-tape liquidity.

Paper research only. Reads a COPY of the v2 paper DB read-only, fetches public Kalshi trades/markets (cached
raw under --cache-dir for reproducibility) and writes one static JSON (replay_uncapped.json). It never writes
the live DB, orders/fills/positions, Neon or snapshots.

Fill model = PaperBroker.process_fifo_trades / broker_v2.fifo_fill_for_print:
  * recorded queue_ahead_init; side price = yes_price (YES) or 1 - yes_price (NO)
  * side price < limit -> trade-through: queue cleared, fill up to floor(trade count)
  * side price == limit and taker hits our bid (taker_side 'no' for YES, 'yes' for NO): drain queue first,
    floor(excess) fills
  * partial fills, maker fee $0, trade_id de-duplicated
  * only prints strictly after created_utc and at/before the order's window end (and the cutoff)

Usage:
  venv-paper/bin/python research/uncapped_replay/replay_uncapped.py \
      --db /tmp/kw30/before.sqlite --cache-dir /workspace/kalshi-weather/research/uncapped_replay \
      --out research/uncapped_replay/replay_uncapped.json [--offline] [--refresh-markets]
"""
from __future__ import annotations

import argparse
import datetime as dt
import heapq
import json
import math
import os
import shutil
import sqlite3
import statistics
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Tuple

ACCOUNT_ID = "acct_v2_2500"
START_EQUITY = 2500.0
MIN_QTY = 5  # strategy min_qty (all v2.1 strategies) - kept by the live uncapped account
CUTOFF_UTC = "2026-12-30T22:15:39+00:00"  # first cycle of the live acct_v2_2500_uncapped session
API = "https://api.elections.kalshi.com/trade-api/v2"
EPS = 1e-4
INF = float("inf")


# ----------------------------------------------------------------------------------------------------------
# basic types / helpers
# ----------------------------------------------------------------------------------------------------------
def ts(iso: Optional[str]) -> Optional[float]:
    if not iso:
        return None
    d = dt.datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return d.timestamp()


def iso(t: Optional[float]) -> Optional[str]:
    if t is None or t == INF:
        return None
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).isoformat().replace("+00:00", "Z")


def r2(x: float) -> float:
    return round(float(x) + 0.0, 2)


@dataclass(frozen=True)
class Print:
    trade_id: str
    ts: float
    yes_price: float
    count: float
    taker_side: str


@dataclass
class Order:
    order_id: str
    ticker: str
    side: str
    limit: float
    qty_ordered: int
    qty_filled: int
    queue_ahead: float
    status: str  # recorded status at the DB snapshot: filled / canceled / open
    cancel_reason: Optional[str]
    created: float
    updated: float
    strategy_id: str = ""


@dataclass
class Market:
    ticker: str
    close_time: Optional[float]
    status: str
    result: str  # 'yes' / 'no' / '' (undetermined)
    settled_at: Optional[float]  # when the replay may realize it (None = unknown/not settled)
    settled_source: str = ""


def fifo_fill(side: str, limit_p: float, q_ahead: float, tr: Print, qty_rem: float) -> Tuple[int, float]:
    """Per-print rule, identical to broker_v2.fifo_fill_for_print. Returns (fill_now, new_q_ahead)."""
    side_price = tr.yes_price if side == "yes" else round(1.0 - tr.yes_price, 4)
    hits_our_bid = (tr.taker_side == "no") if side == "yes" else (tr.taker_side == "yes")
    if side_price < limit_p - EPS:
        return int(min(qty_rem, math.floor(tr.count))), 0.0
    if abs(side_price - limit_p) <= EPS and hits_our_bid:
        if tr.count <= q_ahead:
            return 0, round(q_ahead - tr.count, 4)
        return int(min(qty_rem, math.floor(tr.count - q_ahead))), 0.0
    return 0, q_ahead


def dedup_sorted(prints: Iterable[Print]) -> List[Print]:
    seen, out = set(), []
    for p in sorted(prints, key=lambda p: p.ts):
        k = p.trade_id or (p.ts, p.yes_price, p.count, p.taker_side)
        if k in seen:
            continue
        seen.add(k)
        out.append(p)
    return out


def simulate_order(order: Order, prints: List[Print], window_end: float, qty: float = INF
                   ) -> List[Tuple[float, int]]:
    """Fill schedule [(ts, contracts)] for one order of size qty over (created, window_end]. prints must be
    de-duplicated and sorted. Prints at/before created_utc are skipped (engine cursor = latest print seen at
    placement); stops once qty is filled."""
    q_ahead = float(order.queue_ahead)
    rem = qty
    out: List[Tuple[float, int]] = []
    for tr in prints:
        if tr.ts <= order.created:
            continue
        if tr.ts > window_end or rem <= 0:
            break
        f, q_ahead = fifo_fill(order.side, order.limit, q_ahead, tr, rem)
        if f > 0:
            out.append((tr.ts, f))
            rem -= f
    return out


# ----------------------------------------------------------------------------------------------------------
# windows
# ----------------------------------------------------------------------------------------------------------
def window_end(order: Order, orders: List[Order], markets: Dict[str, Market], cutoff: float,
               variant: str = "extended") -> Tuple[float, str]:
    """End of the period during which the replay order rests. Returns (ts, reason)."""
    if order.status == "canceled":
        return min(order.updated, cutoff), ("cancel:" + (order.cancel_reason or "?"))
    if order.status == "open":
        return cutoff, "open_at_cutoff"
    # filled
    if variant == "conservative":
        return min(order.updated, cutoff), "recorded_full_fill"
    m = markets.get(order.ticker)
    end, why = cutoff, "cutoff"
    if m and m.close_time is not None and m.close_time < end:
        end, why = m.close_time, "market_close"
    # a later recorded order on the same ticker/account means the strategy had already moved on
    later = [o.created for o in orders if o.ticker == order.ticker and o.created > order.created]
    if later and min(later) < end:
        end, why = min(later), "later_order_same_ticker"
    return end, why


# ----------------------------------------------------------------------------------------------------------
# B1 sequential cash-sized account
# ----------------------------------------------------------------------------------------------------------
@dataclass
class SeqResult:
    rows: List[dict]
    summary: dict


def run_sequential(orders: List[Order], tapes: Dict[str, List[Print]], markets: Dict[str, Market],
                   cutoff: float, variant: str = "extended", start_equity: float = START_EQUITY,
                   min_qty: int = MIN_QTY) -> SeqResult:
    """One $2,500 account; every new order uses 100% of available (unreserved) cash. Discrete-event sim."""
    orders = sorted(orders, key=lambda o: (o.created, o.order_id))
    cash, reserved, locked, realized = float(start_equity), 0.0, 0.0, 0.0
    min_equity, min_equity_ts = start_equity, None
    events: List[tuple] = []  # (ts, prio, seq, kind, payload)  prio: fill 0 < end 1 < settle 2
    seq = 0
    active_ticker: Dict[str, int] = {}  # ticker -> count of live orders + open positions
    pos: Dict[str, dict] = {}  # order_id -> {qty, cost, rem}
    rows: List[dict] = []
    peak_pos_cost, peak_pos_order = 0.0, None

    def push(t, prio, kind, payload):
        nonlocal seq
        seq += 1
        heapq.heappush(events, (t, prio, seq, kind, payload))

    def mark():
        nonlocal min_equity, min_equity_ts
        eq = cash + reserved + locked
        if eq < min_equity - 1e-9:
            min_equity, min_equity_ts = eq, cur_t

    def drain(until: float):
        nonlocal cash, reserved, locked, realized, cur_t, peak_pos_cost, peak_pos_order
        while events and events[0][0] <= until:
            t, _, _, kind, p = heapq.heappop(events)
            cur_t = t
            o, row = p["order"], p["row"]
            st = pos[o.order_id]
            if kind == "fill":
                q = p["qty"]
                reserved -= q * o.limit
                locked += q * o.limit
                st["qty"] += q
                st["rem"] -= q
                st["cost"] += q * o.limit
                if st["cost"] > peak_pos_cost + 1e-9:
                    peak_pos_cost, peak_pos_order = st["cost"], o.order_id
            elif kind == "end":
                cash += st["rem"] * o.limit
                reserved -= st["rem"] * o.limit
                st["rem"] = 0
                if st["qty"] == 0:
                    active_ticker[o.ticker] -= 1
            elif kind == "settle":
                m = markets[o.ticker]
                payout = float(st["qty"]) if m.result == o.side else 0.0
                locked -= st["cost"]
                cash += payout
                pnl = payout - st["cost"]
                realized += pnl
                row.update(settled_utc=iso(t), payout=r2(payout), pnl=r2(pnl), outcome="won" if pnl >= 0 else "lost")
                active_ticker[o.ticker] -= 1
            cash, reserved, locked = round(cash, 6), round(reserved, 6), round(locked, 6)
            assert cash >= -1e-6, "cash went negative"
            mark()

    cur_t = None
    counts = dict(funded=0, skip_no_cash=0, skip_ticker_active=0, full=0, partial=0, none=0)
    for o in orders:
        drain(o.created)
        cur_t = o.created
        row = dict(order_id=o.order_id, ticker=o.ticker, side=o.side, limit=o.limit, created_utc=iso(o.created),
                   recorded_status=o.status)
        rows.append(row)
        if active_ticker.get(o.ticker, 0) > 0:
            row["action"] = "skip_ticker_active"
            counts["skip_ticker_active"] += 1
            continue
        qty = int(math.floor(cash / o.limit)) if o.limit > 0 else 0
        while qty > 0 and round(qty * o.limit, 6) > cash:
            qty -= 1
        if qty < min_qty:
            row.update(action="skip_no_cash", cash_at_placement=r2(cash))
            counts["skip_no_cash"] += 1
            continue
        counts["funded"] += 1
        cash -= qty * o.limit
        reserved += qty * o.limit
        cash, reserved = round(cash, 6), round(reserved, 6)
        active_ticker[o.ticker] = active_ticker.get(o.ticker, 0) + 1
        end, why = window_end(o, orders, markets, cutoff, variant)
        fills = simulate_order(o, tapes.get(o.ticker, []), end, qty)
        filled = sum(f for _, f in fills)
        pos[o.order_id] = dict(qty=0, rem=qty, cost=0.0)
        p = dict(order=o, row=row)
        for ft, fq in fills:
            push(ft, 0, "fill", dict(p, qty=fq))
        last_fill = fills[-1][0] if fills else None
        # unfilled remainder is released at the window end (or at the fill time if it filled fully)
        push(last_fill if filled >= qty else end, 1, "end", p)
        m = markets.get(o.ticker)
        settle_note = None
        if filled > 0:
            active_ticker[o.ticker] += 1  # the position keeps the ticker active until settlement
            if m and m.result in ("yes", "no") and m.settled_at is not None and m.settled_at <= cutoff:
                push(max(m.settled_at, last_fill), 2, "settle", p)
            else:
                settle_note = "open_at_cutoff"
        counts["full" if filled >= qty else ("partial" if filled > 0 else "none")] += 1
        row.update(action="funded", cash_at_placement=r2(cash + qty * o.limit), qty_wanted=qty,
                   qty_filled=filled, cost=r2(filled * o.limit), window_end_utc=iso(end), window_end_reason=why,
                   first_fill_utc=iso(fills[0][0]) if fills else None, last_fill_utc=iso(last_fill))
        if settle_note:
            row.update(outcome="pending", pnl=None)
        elif filled == 0:
            row.update(outcome="no_fill", pnl=0.0)
    drain(cutoff)
    cur_t = cutoff
    open_cost = sum(st["cost"] for oid, st in pos.items() if any(
        r.get("order_id") == oid and r.get("outcome") == "pending" for r in rows))
    ending = cash + reserved + locked
    summary = dict(
        variant=variant, start_equity=start_equity, ending_equity=r2(ending), pnl=r2(realized),
        ending_cash=r2(cash), ending_reserved=r2(reserved), ending_locked_at_cost=r2(locked),
        open_positions_cost=r2(open_cost),
        lowest_equity=r2(min_equity), lowest_equity_utc=iso(min_equity_ts),
        orders_total=len(orders), orders_funded=counts["funded"], skipped_no_cash=counts["skip_no_cash"],
        skipped_ticker_active=counts["skip_ticker_active"], filled_fully=counts["full"],
        filled_partly=counts["partial"], filled_none=counts["none"],
        peak_position_cost=r2(peak_pos_cost), peak_position_order=peak_pos_order,
        settled_bets=sum(1 for r in rows if r.get("outcome") in ("won", "lost")),
        settled_won=sum(1 for r in rows if r.get("outcome") == "won"),
        settled_lost=sum(1 for r in rows if r.get("outcome") == "lost"),
        pending_bets=sum(1 for r in rows if r.get("outcome") == "pending"),
    )
    return SeqResult(rows=rows, summary=summary)


# ----------------------------------------------------------------------------------------------------------
# B2 independent $2,500 per settled filled bet
# ----------------------------------------------------------------------------------------------------------
def run_independent(orders: List[Order], tapes, markets, cutoff, variant="extended", budget=START_EQUITY) -> dict:
    rows = []
    for o in sorted(orders, key=lambda o: o.created):
        if o.status != "filled":
            continue
        m = markets.get(o.ticker)
        if not (m and m.result in ("yes", "no") and m.settled_at is not None and m.settled_at <= cutoff):
            continue
        wanted = int(math.floor(budget / o.limit))
        while wanted > 0 and round(wanted * o.limit, 6) > budget:
            wanted -= 1
        end, why = window_end(o, orders, markets, cutoff, variant)
        fills = simulate_order(o, tapes.get(o.ticker, []), end, wanted)
        got = sum(f for _, f in fills)
        won = m.result == o.side
        pnl = got * (1.0 - o.limit) if won else -got * o.limit
        rows.append(dict(order_id=o.order_id, ticker=o.ticker, side=o.side, limit=o.limit,
                         recorded_qty=o.qty_filled, wanted=wanted, fillable=got,
                         pct_filled=round(100.0 * got / wanted, 1) if wanted else 0.0,
                         dollars_filled=r2(got * o.limit), result=m.result, won=won, pnl=r2(pnl),
                         window_end_utc=iso(end), window_end_reason=why))
    tot_w = sum(r["wanted"] for r in rows)
    return dict(
        variant=variant, bets=len(rows), contracts_wanted=tot_w,
        contracts_fillable=sum(r["fillable"] for r in rows),
        pct_filled=round(100.0 * sum(r["fillable"] for r in rows) / tot_w, 1) if tot_w else 0.0,
        dollars_filled=r2(sum(r["dollars_filled"] for r in rows)), pnl=r2(sum(r["pnl"] for r in rows)),
        fully_filled=sum(1 for r in rows if r["fillable"] >= r["wanted"]),
        zero_fill=[r["ticker"] for r in rows if r["fillable"] == 0],
        partly_filled=[f"{r['ticker']} ({r['pct_filled']}%)" for r in rows if 0 < r["fillable"] < r["wanted"]],
        rows=rows)


# ----------------------------------------------------------------------------------------------------------
# B3 unlimited cash, every order, no double counting of prints
# ----------------------------------------------------------------------------------------------------------
def run_unlimited(orders: List[Order], tapes, markets, cutoff, variant="extended") -> dict:
    orders = sorted(orders, key=lambda o: (o.created, o.order_id))
    ends = {o.order_id: window_end(o, orders, markets, cutoff, variant)[0] for o in orders}
    raw = {o.order_id: sum(f for _, f in simulate_order(o, tapes.get(o.ticker, []), ends[o.order_id]))
           for o in orders}
    # de-duplicated: walk each ticker's tape once; each print's volume is handed out in order priority
    dedup = {o.order_id: 0 for o in orders}
    overlapping = set()
    by_ticker: Dict[str, List[Order]] = {}
    for o in orders:
        by_ticker.setdefault(o.ticker, []).append(o)
    for tk, olist in by_ticker.items():
        for i, a in enumerate(olist):
            for b in olist[i + 1:]:
                if b.created < ends[a.order_id] and a.created < ends[b.order_id]:
                    overlapping.add(tk)
        qa = {o.order_id: float(o.queue_ahead) for o in olist}
        for tr in tapes.get(tk, []):
            left = math.floor(tr.count)
            for o in olist:  # priority = created order
                if not (o.created < tr.ts <= ends[o.order_id]):
                    continue
                f, qa[o.order_id] = fifo_fill(o.side, o.limit, qa[o.order_id], tr, INF)
                take = min(f, left)
                dedup[o.order_id] += take
                left -= take

    def agg(alloc: Dict[str, int], subset: List[Order]) -> dict:
        st = dict(contracts=0, dollars=0.0, settled_contracts=0, settled_dollars=0.0, pnl=0.0,
                  pending_contracts=0, pending_dollars=0.0, won_contracts=0, lost_contracts=0)
        for o in subset:
            q = alloc[o.order_id]
            st["contracts"] += q
            st["dollars"] += q * o.limit
            m = markets.get(o.ticker)
            if q and m and m.result in ("yes", "no") and m.settled_at is not None and m.settled_at <= cutoff:
                st["settled_contracts"] += q
                st["settled_dollars"] += q * o.limit
                if m.result == o.side:
                    st["pnl"] += q * (1.0 - o.limit)
                    st["won_contracts"] += q
                else:
                    st["pnl"] -= q * o.limit
                    st["lost_contracts"] += q
            elif q:
                st["pending_contracts"] += q
                st["pending_dollars"] += q * o.limit
        return {k: (r2(v) if isinstance(v, float) else v) for k, v in st.items()}

    winners = [o for o in orders if o.status == "filled" and (m := markets.get(o.ticker)) and m.result == o.side
               and m.settled_at is not None and m.settled_at <= cutoff]
    rows = []
    for o in orders:
        m = markets.get(o.ticker)
        rows.append(dict(order_id=o.order_id, ticker=o.ticker, side=o.side, limit=o.limit,
                         recorded_status=o.status, raw=raw[o.order_id], dedup=dedup[o.order_id],
                         result=(m.result if m else ""), settled=bool(m and m.settled_at and m.settled_at <= cutoff
                                                                      and m.result in ("yes", "no")),
                         window_end_utc=iso(ends[o.order_id])))
    return dict(variant=variant, all_raw=agg(raw, orders), all_dedup=agg(dedup, orders),
                winners_only_dedup=agg(dedup, winners), winners_only_raw=agg(raw, winners),
                winners_only_orders=len(winners), tickers_overlapping=len(overlapping),
                tickers_overlapping_list=sorted(overlapping), rows=rows)


# ----------------------------------------------------------------------------------------------------------
# validation: recorded qty_ordered vs recorded qty_filled
# ----------------------------------------------------------------------------------------------------------
def run_validation(orders: List[Order], tapes, markets, cutoff) -> dict:
    rows = []
    for o in sorted(orders, key=lambda o: o.created):
        # recorded order lived until updated_utc (full fill / cancel), open ones until the cutoff
        end = cutoff if o.status == "open" else min(o.updated, cutoff)
        ext_end = window_end(o, orders, markets, cutoff, "extended")[0]
        fills = simulate_order(o, tapes.get(o.ticker, []), end, o.qty_ordered)
        fills_ext = simulate_order(o, tapes.get(o.ticker, []), ext_end, o.qty_ordered)
        sim = sum(f for _, f in fills)
        sim_ext = sum(f for _, f in fills_ext)
        rows.append(dict(order_id=o.order_id, ticker=o.ticker, side=o.side, limit=o.limit,
                         queue_ahead_init=o.queue_ahead, qty_ordered=o.qty_ordered,
                         recorded_filled=o.qty_filled, recorded_status=o.status, sim_filled=sim,
                         sim_filled_extended_window=sim_ext, match=sim == o.qty_filled,
                         sim_full_fill_utc=iso(fills[-1][0]) if sim >= o.qty_ordered else None,
                         recorded_updated_utc=iso(o.updated),
                         prints_in_window=sum(1 for t in tapes.get(o.ticker, []) if o.created < t.ts <= end)))
    rec_f = [r for r in rows if r["recorded_status"] == "filled"]
    return dict(
        orders=len(rows), matches=sum(r["match"] for r in rows),
        mismatches=[r for r in rows if not r["match"]],
        recorded_filled_orders=len(rec_f), recorded_filled_contracts=sum(r["recorded_filled"] for r in rows),
        sim_filled_contracts=sum(r["sim_filled"] for r in rows),
        recorded_filled_orders_sim_full=sum(1 for r in rec_f if r["sim_filled"] >= r["qty_ordered"]),
        rows=rows)


# ----------------------------------------------------------------------------------------------------------
# data loading / fetching
# ----------------------------------------------------------------------------------------------------------
def load_orders(db_path: str, account_id: str = ACCOUNT_ID, cutoff: Optional[float] = None) -> List[Order]:
    with tempfile.TemporaryDirectory() as td:  # never touch the input file
        cp = os.path.join(td, "copy.sqlite")
        shutil.copy2(db_path, cp)
        c = sqlite3.connect(cp)
        c.row_factory = sqlite3.Row
        rows = c.execute("SELECT * FROM orders WHERE account_id = ? ORDER BY created_utc", (account_id,)).fetchall()
        c.close()
    out = []
    for r in rows:
        if r["order_type"] != "maker":
            raise SystemExit(f"unexpected non-maker order {r['order_id']}")
        o = Order(order_id=r["order_id"], ticker=r["ticker"], side=r["side"], limit=float(r["limit_price"]),
                  qty_ordered=int(r["qty_ordered"]), qty_filled=int(r["qty_filled"]),
                  queue_ahead=float(r["queue_ahead_init"]), status=r["status"], cancel_reason=r["cancel_reason"],
                  created=ts(r["created_utc"]), updated=ts(r["updated_utc"]), strategy_id=r["strategy_id"])
        if cutoff is None or o.created < cutoff:
            out.append(o)
    return out


def load_db_settlements(db_path: str) -> Dict[str, float]:
    """Earliest settled_utc any v2 paper account recorded per ticker (the engine's actual settlement time)."""
    with tempfile.TemporaryDirectory() as td:
        cp = os.path.join(td, "copy.sqlite")
        shutil.copy2(db_path, cp)
        c = sqlite3.connect(cp)
        rows = c.execute("SELECT ticker, MIN(settled_utc) FROM positions WHERE status = 'settled' "
                         "AND settled_utc IS NOT NULL GROUP BY ticker").fetchall()
        c.close()
    return {t: ts(s) for t, s in rows}


def _get_json(url: str, tries: int = 6) -> dict:
    delay = 2.0
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "kw-replay/1.0"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500:
                time.sleep(delay)
                delay *= 2
                continue
            raise
        except (urllib.error.URLError, TimeoutError):
            time.sleep(delay)
            delay *= 2
    raise RuntimeError(f"giving up on {url}")


def fetch_trades(ticker: str, cache_dir: str, offline: bool = False, sleep_s: float = 0.35) -> List[dict]:
    path = os.path.join(cache_dir, "raw", "trades", f"{ticker}.json")
    if os.path.exists(path):
        with open(path) as f:
            return [t for page in json.load(f)["pages"] for t in page.get("trades", [])]
    if offline:
        raise SystemExit(f"--offline and no cached trades for {ticker}")
    pages, cursor = [], None
    while True:
        q = {"ticker": ticker, "limit": 1000}
        if cursor:
            q["cursor"] = cursor
        page = _get_json(f"{API}/markets/trades?{urllib.parse.urlencode(q)}")
        pages.append(page)
        cursor = page.get("cursor")
        time.sleep(sleep_s)
        if not cursor or not page.get("trades"):
            break
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump({"ticker": ticker, "fetched_utc": iso(time.time()), "pages": pages}, f)
    return [t for page in pages for t in page.get("trades", [])]


def fetch_market(ticker: str, cache_dir: str, offline: bool = False, refresh: bool = False) -> dict:
    path = os.path.join(cache_dir, "raw", "markets", f"{ticker}.json")
    if os.path.exists(path) and not refresh:
        with open(path) as f:
            return json.load(f)
    if offline:
        raise SystemExit(f"--offline and no cached market for {ticker}")
    d = _get_json(f"{API}/markets/{urllib.parse.quote(ticker)}")
    d["_fetched_utc"] = iso(time.time())
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(d, f)
    time.sleep(0.35)
    return d


def parse_prints(raw: List[dict]) -> List[Print]:
    out = []
    for t in raw:
        try:
            yp = t.get("yes_price_dollars")
            yp = float(yp) if yp is not None else float(t["yes_price"]) / 100.0
            cnt = t.get("count_fp")
            cnt = float(cnt) if cnt is not None else float(t.get("count") or 0)
            if cnt > 0:
                out.append(Print(str(t.get("trade_id", "")), ts(t["created_time"]), yp, cnt,
                                 (t.get("taker_side") or "yes").lower()))
        except (KeyError, ValueError, TypeError):
            continue
    return dedup_sorted(out)


def build_market(ticker: str, raw: dict, db_settled: Dict[str, float]) -> Market:
    m = raw.get("market", raw)
    result = (m.get("result") or "").lower()
    st, src = None, ""
    if result in ("yes", "no"):
        if ticker in db_settled:
            st, src = db_settled[ticker], "paper_db_positions.settled_utc"
        elif m.get("settlement_ts"):
            st, src = ts(m["settlement_ts"]), "kalshi_settlement_ts"
    return Market(ticker=ticker, close_time=ts(m.get("close_time")), status=m.get("status", ""),
                  result=result, settled_at=st, settled_source=src)


# ----------------------------------------------------------------------------------------------------------
# report
# ----------------------------------------------------------------------------------------------------------
def build_report(orders, tapes, markets, cutoff) -> dict:
    seq_ext = run_sequential(orders, tapes, markets, cutoff, "extended")
    seq_con = run_sequential(orders, tapes, markets, cutoff, "conservative")
    ind_ext = run_independent(orders, tapes, markets, cutoff, "extended")
    ind_con = run_independent(orders, tapes, markets, cutoff, "conservative")
    unl_ext = run_unlimited(orders, tapes, markets, cutoff, "extended")
    unl_con = run_unlimited(orders, tapes, markets, cutoff, "conservative")
    winners = [o for o in orders if o.status == "filled" and markets[o.ticker].result == o.side
               and markets[o.ticker].settled_at is not None and markets[o.ticker].settled_at <= cutoff]
    seq_win = run_sequential(winners, tapes, markets, cutoff, "extended")
    val = run_validation(orders, tapes, markets, cutoff)

    settled_filled = [o for o in orders if o.status == "filled" and markets[o.ticker].settled_at is not None
                      and markets[o.ticker].settled_at <= cutoff and markets[o.ticker].result in ("yes", "no")]
    med = statistics.median(o.limit for o in settled_filled) if settled_filled else None
    E = seq_ext.summary["ending_equity"]
    deployed = math.floor(E / med) * med if med else 0.0
    peak = seq_ext.summary["peak_position_cost"]
    stress = dict(typical_entry_price=med, basis="median limit price of settled filled orders",
                  sequential_ending_equity=E, full_size_loss=r2(deployed), balance_after_full_size_loss=r2(E - deployed),
                  peak_position_loss=peak, balance_after_peak_position_loss=r2(E - peak),
                  equal_size_wins_to_offset_one_loss=(round(med / (1 - med), 1) if med and med < 1 else None))

    def strip(d):
        return {k: v for k, v in d.items() if k != "rows"}

    status_counts: Dict[str, int] = {}
    for o in orders:
        status_counts[o.status] = status_counts.get(o.status, 0) + 1
    return dict(
        schema="kw30.replay_uncapped.v1",
        label="Replay since Dec 28",
        hypothetical=True,
        generated_utc=iso(time.time()),
        account_source=ACCOUNT_ID,
        replay_start_utc=iso(min(o.created for o in orders)),
        cutoff_utc=iso(cutoff),
        start_equity=START_EQUITY,
        min_qty=MIN_QTY,
        orders=dict(total=len(orders), by_status=status_counts, taker=0),
        headline=dict(
            replay_pnl=seq_ext.summary["pnl"], replay_ending_equity=E,
            replay_pnl_conservative=seq_con.summary["pnl"],
            independent_settled_pnl=ind_ext["pnl"], unlimited_dedup_pnl=unl_ext["all_dedup"]["pnl"],
            replay_plus_live_formula="2500 + replay_pnl + (live uncapped equity - 2500); not compounded",
        ),
        validation=strip(val) | dict(mismatch_rows=val["mismatches"]),
        sequential=dict(extended=seq_ext.summary, conservative=seq_con.summary,
                        winners_only_extended=seq_win.summary),
        independent=dict(extended=strip(ind_ext), conservative=strip(ind_con)),
        unlimited=dict(extended=strip(unl_ext), conservative=strip(unl_con)),
        stress=stress,
        bets=dict(sequential=seq_ext.rows, independent=ind_ext["rows"], unlimited=unl_ext["rows"],
                  validation=val["rows"]),
        markets={t: dict(status=m.status, result=m.result, close_time=iso(m.close_time),
                         settled_at=iso(m.settled_at), settled_source=m.settled_source)
                 for t, m in sorted(markets.items())},
        methodology=[
            "HYPOTHETICAL. Replays every maker order of acct_v2_2500 (filled, canceled, open) created between "
            "2026-12-28T15:15:47Z and the cutoff 2026-12-30T22:15:39Z (start of the live uncapped account).",
            "Fills: public Kalshi trade tape through the recorded FIFO queue_ahead_init, same per-print rule as "
            "process_fifo_trades (trade-through clears queue; at-limit prints where the taker hits our bid drain "
            "the queue first). floor() of fractional counts, maker fee $0, trade_id de-duplicated, prints strictly "
            "after created_utc and at/before the window end.",
            "Windows: canceled orders end at their recorded cancel time; open orders end at the cutoff; filled "
            "orders (extended) rest until the earlier of market close, the cutoff, or a later order on the same "
            "ticker. Conservative variant ends filled orders at their recorded full-fill time. Book/weather "
            "cancel rules (stale jump, fair drop, station stale, precip) cannot be reconstructed without "
            "historical books, so a larger resting order may have been canceled earlier in reality.",
            "Sequential: one $2,500 account, each new order sized floor(available cash / limit), min 5 "
            "contracts, one active order/position per ticker, resting cash reserved and released at window end, "
            "$1 per winning contract at the paper engine's recorded settlement time (else Kalshi settlement_ts).",
            "Positions not settled by the cutoff are pending and excluded from replay P&L; no post-cutoff tape "
            "or settlement is used.",
            "Ignores our own market impact: other participants could have reacted to a much larger bid, and "
            "taking more of each print may change later prints.",
            "Replay + live = $2,500 + replay P&L + live uncapped P&L (live equity - $2,500). Not compounded: "
            "the live account did not start with the replay's ending balance.",
        ],
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default="/tmp/kw30/before.sqlite")
    ap.add_argument("--cache-dir", default="/workspace/kalshi-weather/research/uncapped_replay")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "replay_uncapped.json"))
    ap.add_argument("--also-write", action="append", default=[], help="extra output copies (e.g. built-site)")
    ap.add_argument("--cutoff", default=CUTOFF_UTC)
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--refresh-markets", action="store_true")
    a = ap.parse_args(argv)
    cutoff = ts(a.cutoff)
    orders = load_orders(a.db, ACCOUNT_ID, cutoff)
    db_settled = load_db_settlements(a.db)
    tapes, markets = {}, {}
    for tk in sorted({o.ticker for o in orders}):
        tapes[tk] = [p for p in parse_prints(fetch_trades(tk, a.cache_dir, a.offline)) if p.ts <= cutoff]
        markets[tk] = build_market(tk, fetch_market(tk, a.cache_dir, a.offline, a.refresh_markets), db_settled)
        print(f"{tk}: {len(tapes[tk])} prints <= cutoff, result={markets[tk].result or '-'}", file=sys.stderr)
    rep = build_report(orders, tapes, markets, cutoff)
    for path in [a.out] + a.also_write:
        with open(path, "w") as f:
            json.dump(rep, f, indent=1)
        print("wrote", path, file=sys.stderr)
    return rep


if __name__ == "__main__":
    main()
