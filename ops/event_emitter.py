#!/usr/bin/env python3
"""KW-19: local 0-token win/loss/drawdown event emitter for Kalshi Paper.

Reads the Weather v2.0 and RT/YouTube paper DBs READ-ONLY and POSTs notable events to the
"Kalshi Paper Event Wake" webhook. Runs from ops/watchdog.sh every ~60s. Paper only.

Routine triggers (accounts acct_v2_2500 + acct_nw_2500 only):
  notable_loss    any newly settled position with realized PnL <= -15.00
  notable_win     any newly settled position with realized PnL >= +25.00
  trade_settled   first-ever RT/YouTube settlement, or every 10 newly settled positions combined

Routine triggers accumulate by position in event_state.json. After six hours the next
run posts one trade_review_batch with full totals and up to 50 largest absolute PnLs.
Failed batches stay buffered. Immediate drawdown_alert (combined daily PnL <= -40
once per Chicago day) and daemon_stalled alerts and their retries go first.

KW-29 uncapped account (acct_v2_2500_uncapped) is EXCLUDED from routine batches, milestones and
the combined daily drawdown (load_settled never reads it). It only produces immediate
drawdown_alert events (reason uncapped_equity_threshold) once EVER per threshold: equity
(cash + reserved + locked) <= 50% of its $2,500 start, and equity < $50. Sent markers persist
in state key "uncapped_threshold_alerts_sent"; failed POSTs retry via pending_bodies.

First run (no ops/event_state.json) records every already-settled position as baseline and
sends nothing. --dry-run never POSTs and never writes state.
The webhook secret is read only from env ROUTINE_WEBHOOK_SECRET_D32F631CFC18 and never printed.
"""
import argparse, fcntl, json, os, sqlite3, sys, urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

ROOT = "/workspace/kalshi-weather"
DB_V2 = os.environ.get("EVENT_EMITTER_DB_V2", f"{ROOT}/paper_trader_v2/paper_trading_v2.sqlite")
DB_NW = os.environ.get("EVENT_EMITTER_DB_NW", f"{ROOT}/paper_trader_non_weather/paper_trading_nw.sqlite")
STATE = os.environ.get("EVENT_EMITTER_STATE", f"{ROOT}/ops/event_state.json")  # overrides exist only for offline tests
LOCK = os.environ.get("EVENT_EMITTER_LOCK", "/tmp/kalshi_event_emitter.lock")
WAKE_URL = "https://api2.cursor.sh/automations/webhook/d32f631c-fc18-5764-b08e-6f3a4d5256b7"
SECRET_ENV = "ROUTINE_WEBHOOK_SECRET_D32F631CFC18"
CT = ZoneInfo("America/Chicago")

LOSS_TH = -15.0
WIN_TH = 25.0
DD_TH = -40.0
MILESTONE = 10
BATCH_WAIT = timedelta(hours=6)
BATCH_LIMIT = 50
ROUTINE = {"notable_loss": "loss", "notable_win": "win", "trade_settled": "milestone"}
UNCAPPED_ACCT = "acct_v2_2500_uncapped"
UNCAPPED_LABEL = "v2.1 $2,500 Even split (1/12)"
UNCAPPED_START = 2500.0
# (threshold id, equity predicate, threshold value in USD)
UNCAPPED_THRESHOLDS = (
    ("half_start", lambda eq, start: eq <= 0.5 * start, lambda start: 0.5 * start),
    ("below_50", lambda eq, start: eq < 50.0, lambda start: 50.0),
)


def log(msg):
    print(f"{datetime.now().strftime('%F %T %Z')} {msg}", flush=True)


def ro(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    c.row_factory = sqlite3.Row
    return c


def load_settled():
    out = []
    c = ro(DB_V2)
    for r in c.execute(
        "SELECT position_id, strategy_id, ticker, family, side, qty, realized_pnl, settled_utc "
        "FROM positions WHERE account_id='acct_v2_2500' AND status='settled'"
    ):
        out.append({"key": "v2:" + r["position_id"], "sleeve": "weather_v2", "account": "acct_v2_2500",
                    "strategy_id": r["strategy_id"], "ticker": r["ticker"], "series": r["family"],
                    "side": r["side"], "qty": r["qty"], "pnl": float(r["realized_pnl"] or 0.0),
                    "settled_utc": r["settled_utc"]})
    c.close()
    c = ro(DB_NW)
    for r in c.execute(
        "SELECT position_id, strategy_id, ticker, series, side, qty, pnl, settled_utc "
        "FROM positions WHERE account_id='acct_nw_2500' AND status='settled'"
    ):
        s = r["series"] or ""
        sleeve = "rotten_tomatoes" if s == "KXRT" else ("youtube" if s.startswith("KXYT") else "non_weather")
        out.append({"key": "nw:" + r["position_id"], "sleeve": sleeve, "account": "acct_nw_2500",
                    "strategy_id": r["strategy_id"], "ticker": r["ticker"], "series": s,
                    "side": r["side"], "qty": r["qty"], "pnl": float(r["pnl"] or 0.0),
                    "settled_utc": r["settled_utc"]})
    c.close()
    return out


def load_uncapped_equity():
    """Return (equity, starting_equity, label) for the uncapped account, or None if the DB/account
    does not exist yet or cannot be read. Never raises."""
    try:
        if not os.path.exists(DB_V2):
            return None
        c = ro(DB_V2)
        try:
            r = c.execute(
                "SELECT cash_available, reserved_orders, locked_positions, starting_equity, label "
                "FROM accounts WHERE account_id = ?", (UNCAPPED_ACCT,)
            ).fetchone()
        finally:
            c.close()
        if r is None:
            return None
        eq = round(float(r["cash_available"] or 0) + float(r["reserved_orders"] or 0)
                   + float(r["locked_positions"] or 0), 4)
        return eq, float(r["starting_equity"] or UNCAPPED_START), r["label"] or UNCAPPED_LABEL
    except Exception as e:
        log(f"WARN: uncapped equity check skipped: {type(e).__name__}")
        return None


def uncapped_threshold_events(st, base):
    """Immediate (never batched) drawdown_alert events for uncapped equity thresholds, once ever each."""
    info = load_uncapped_equity()
    if info is None:
        return []
    eq, start, label = info
    sent = st.get("uncapped_threshold_alerts_sent", [])
    out = []
    for tid, hit, th in UNCAPPED_THRESHOLDS:
        if tid in sent or not hit(eq, start):
            continue
        out.append((f"uncapped_dd:{tid}", {
            "event": "drawdown_alert", "reason": "uncapped_equity_threshold",
            "account": UNCAPPED_ACCT, "label": label, "equity": eq,
            "starting_equity": start, "threshold_id": tid, "threshold_usd": round(th(start), 2),
            **base}))
    return out


def parse_ts(s):
    if not s:
        return None
    s = str(s).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        d = datetime.fromisoformat(s)
    except ValueError:
        return None
    return d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d


def ct_date(s):
    d = parse_ts(s)
    return d.astimezone(CT).date().isoformat() if d else None


def brief(t):
    return {k: t[k] for k in ("key", "sleeve", "account", "strategy_id", "ticker", "side", "qty", "pnl", "settled_utc")}


def legacy_key(trade, by_key):
    identity = ("account", "ticker", "settled_utc")
    for key, current in by_key.items():
        if all(current[field] == trade.get(field) for field in identity):
            return key
    return "legacy:" + json.dumps([trade.get(field) for field in identity])


def buffer_routine(buffer, eid, body, by_key, now):
    prefix, _, suffix = eid.partition(":")
    event = body.get("event")
    if prefix not in ("loss", "win", "milestone") and eid != "nw_first" and event not in ROUTINE:
        return False

    reason = body.get("reason") or ROUTINE.get(event, prefix)
    if eid == "nw_first":
        reason = "first_rt_youtube_settlement"
    elif prefix == "milestone":
        reason = eid  # distinguish successive milestones within a single window
    key_hint = suffix if prefix in ("loss", "win") and suffix.startswith(("v2:", "nw:")) else None
    trades = [body["trade"]] if body.get("trade") else body.get("trades", [])
    if not trades and key_hint in by_key:
        trades = [brief(by_key[key_hint])]

    if not trades:
        return True
    checked = parse_ts(body.get("checked_utc")) or now
    start = parse_ts(buffer.get("window_start_utc")) or now
    buffer["window_start_utc"] = min(start, checked).astimezone(timezone.utc).isoformat()
    for trade in trades:
        key = trade.get("key") or key_hint or legacy_key(trade, by_key)
        entry = buffer.setdefault("trades", {}).setdefault(key, {**trade, "key": key, "reasons": []})
        for reasons in (entry["reasons"], buffer.setdefault("reasons", [])):
            if reason not in reasons:
                reasons.append(reason)
    return True


def flush_batch(buffer, now, total, base, dry):
    trades = list(buffer.get("trades", {}).values())
    if not trades or now - parse_ts(buffer["window_start_utc"]) < BATCH_WAIT:
        return
    trades.sort(key=lambda t: (-abs(t["pnl"]), t["key"]))
    body = {**base, "event": "trade_review_batch",
            "window_start_utc": buffer["window_start_utc"], "window_end_utc": now.isoformat(),
            "reasons": buffer["reasons"], "trades": trades[:BATCH_LIMIT],
            "count": len(trades), "net_pnl": round(sum(t["pnl"] for t in trades), 4),
            "new_settled_total": total}
    if post(body, dry):
        buffer.clear()


def save_state(st):
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f, indent=2, sort_keys=True)
    os.replace(tmp, STATE)


def post(body, dry):
    if dry:
        log("DRY-RUN would POST: " + json.dumps(body, sort_keys=True))
        return True
    secret = os.environ.get(SECRET_ENV, "")
    if not secret:
        log(f"WARN: {SECRET_ENV} not set; event not sent: {body.get('event')}")
        return False
    req = urllib.request.Request(
        WAKE_URL, data=json.dumps(body).encode(), method="POST",
        headers={"Authorization": "Bearer " + secret, "Content-Type": "application/json",
                 "User-Agent": "kalshi-paper-event-emitter"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            log(f"POST {body.get('event')} -> http {r.status}")
            return 200 <= r.status < 300
    except Exception as e:
        log(f"WARN: POST {body.get('event')} failed: {type(e).__name__}: {str(e)[:160]}")
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    dry = a.dry_run

    with open(LOCK, "w") as lf:
        return run_locked(lf, dry)


def run_locked(lf, dry):
    try:
        fcntl.flock(lf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("another event_emitter run holds the lock; skipping")
        return 0

    now = datetime.now(timezone.utc)
    settled = load_settled()
    by_key = {t["key"]: t for t in settled}

    if not os.path.exists(STATE):
        st = {
            "initialized_utc": now.isoformat(),
            "seen": sorted(by_key),
            "pending": [],
            "new_settled_total": 0,
            "milestone_sent": 0,
            "nw_first_settled_sent": any(k.startswith("nw:") for k in by_key),
            "drawdown_alert_days": [],
        }
        if dry:
            log(f"DRY-RUN: no state file; would initialize baseline with {len(by_key)} settled positions, send nothing")
        else:
            save_state(st)
            log(f"INITIALIZED baseline with {len(by_key)} already-settled positions; no events sent")
        return 0

    with open(STATE) as f:
        st = json.load(f)
    seen = set(st.get("seen", []))
    pending = set(st.get("pending", []))  # events computed earlier whose POST failed; retried
    new = [t for t in settled if t["key"] not in seen]
    new.sort(key=lambda t: t["settled_utc"] or "")

    events = []  # (event_id, body)
    base = {"checked_utc": now.isoformat(), "paper_only": True}

    for t in new:
        if t["pnl"] <= LOSS_TH:
            events.append(("loss:" + t["key"], {"event": "notable_loss", "trade": brief(t), **base}))
        elif t["pnl"] >= WIN_TH:
            events.append(("win:" + t["key"], {"event": "notable_win", "trade": brief(t), **base}))

    total_after = int(st.get("new_settled_total", 0)) + len(new)
    nw_new = [t for t in new if t["key"].startswith("nw:")]
    if nw_new and not st.get("nw_first_settled_sent", False):
        events.append(("nw_first", {"event": "trade_settled", "reason": "first_rt_youtube_settlement",
                                    "trades": [brief(t) for t in nw_new], **base}))
    ms_after = total_after // MILESTONE
    if ms_after > int(st.get("milestone_sent", 0)):
        events.append((f"milestone:{ms_after}", {"event": "trade_settled", "reason": f"every_{MILESTONE}_settled",
                                                 "new_settled_total": total_after,
                                                 "trades": [brief(t) for t in new], **base}))

    today = now.astimezone(CT).date().isoformat()
    today_pnl = round(sum(t["pnl"] for t in settled if ct_date(t["settled_utc"]) == today), 4)
    if today_pnl <= DD_TH and today not in st.get("drawdown_alert_days", []):
        by_acct = {}
        for t in settled:
            if ct_date(t["settled_utc"]) == today:
                by_acct[t["account"]] = round(by_acct.get(t["account"], 0.0) + t["pnl"], 4)
        events.append((f"dd:{today}", {"event": "drawdown_alert", "ct_date": today,
                                       "today_combined_realized_pnl": today_pnl, "by_account": by_acct,
                                       "threshold": DD_TH, **base}))

    # KW-29: uncapped account equity thresholds (immediate; eid prefix "uncapped_dd" is never routine)
    unc_events = uncapped_threshold_events(st, base)
    events.extend(unc_events)

    # KW-20: daemon_stalled -- only when the local watchdog had to kill/restart the SAME hung daemon
    # more than once within an hour (single self-healed hiccups stay quiet). At most one alert per
    # daemon per hour. Source: ops/stall_restarts.log lines "<epoch> <name> pid=<pid> age=<s>s".
    stall_sent = st.setdefault("stall_alert_sent", {})
    try:
        counts = {}
        with open(os.environ.get("EVENT_EMITTER_STALL_LOG", f"{ROOT}/ops/stall_restarts.log")) as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    try:
                        ts = float(parts[0])
                    except ValueError:
                        continue
                    if now.timestamp() - ts <= 3600:
                        counts[parts[1]] = counts.get(parts[1], 0) + 1
        for name, n in sorted(counts.items()):
            if n > 1 and now.timestamp() - float(stall_sent.get(name, 0)) > 3600:
                hour_key = now.strftime("%Y%m%d%H")
                events.append((f"stall:{name}:{hour_key}", {"event": "daemon_stalled", "daemon": name,
                                                           "stall_restarts_last_hour": n, **base}))
                stall_sent[name] = now.timestamp()
    except FileNotFoundError:
        pass
    except Exception as e:
        log(f"WARN: stall log check failed: {type(e).__name__}")

    # retry previously failed posts
    stored = st.get("pending_bodies", {})
    buffer = st.setdefault("batch_buffer", {})
    todo = []
    for eid in sorted(pending | stored.keys()):
        body = stored.get(eid, {})
        if not buffer_routine(buffer, eid, body, by_key, now) and eid in pending and body:
            todo.append((eid, body))
    for eid, body in events:
        if not buffer_routine(buffer, eid, body, by_key, now):
            todo.append((eid, body))

    sent, failed = [], {}
    for eid, body in todo:
        if post(body, dry):
            sent.append(eid)
        else:
            failed[eid] = body

    flush_batch(buffer, now, total_after, base, dry)

    if dry:
        log(f"DRY-RUN: settled_total={len(settled)} new={len(new)} events={len(todo)} today_ct={today} today_pnl={today_pnl}; state unchanged")
        return 0

    # advance bookkeeping for newly observed settlements regardless of POST result;
    # failed immediate POSTs are kept in pending and retried next run.
    seen.update(t["key"] for t in new)
    st["seen"] = sorted(seen)
    st["new_settled_total"] = total_after
    if nw_new:
        st["nw_first_settled_sent"] = True
    st["milestone_sent"] = max(int(st.get("milestone_sent", 0)), ms_after)
    if any(eid == f"dd:{today}" for eid, _ in events):
        st.setdefault("drawdown_alert_days", []).append(today)
        st["drawdown_alert_days"] = st["drawdown_alert_days"][-60:]
    if unc_events:
        done = st.setdefault("uncapped_threshold_alerts_sent", [])
        for eid, _ in unc_events:
            tid = eid.split(":", 1)[1]
            if tid not in done:
                done.append(tid)
    st["pending"] = sorted(failed)
    st["pending_bodies"] = failed
    st["last_run_utc"] = now.isoformat()
    st["last_today_pnl"] = today_pnl
    save_state(st)
    if new or todo:
        log(f"run: new_settled={len(new)} events={len(todo)} sent={len(sent)} pending={len(failed)} today_pnl={today_pnl}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        log(f"ERROR: {type(e).__name__}: {str(e)[:200]}")
        sys.exit(1)
