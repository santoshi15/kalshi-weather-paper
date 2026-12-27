#!/usr/bin/env python3
"""
Neon snapshot sync daemon for the Kalshi Weather paper-trading PWA dashboard.

Zero AI tokens. Every 120s (and on startup) builds the full dashboard snapshot
from paper_trading.sqlite + l2_tape.sqlite (read-only URI mode) using the exact
builders in dashboard/server.py, writes live_snapshot_export.json atomically,
and upserts the JSON into Neon table paper_snapshots (id = 'latest').

Usage:
  python3 neon_sync.py --once     # one-shot build + push
  python3 neon_sync.py            # loop forever every 120s
Never logs the connection string.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import io
import json
import os
import signal
import sqlite3
import sys
import tempfile
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = "/workspace/kalshi-weather"
VENV_PY = os.path.join(HERE, ".venv", "bin", "python")

try:
    import psycopg2
except ImportError:  # system python lacks psycopg2; re-exec under local venv
    # KW-18: fall back to the durable venv-paper (no leading dot) if the old .venv was wiped
    _cands = [VENV_PY, os.path.join(ROOT, "venv-paper", "bin", "python")]
    _pick = next((c for c in _cands if os.path.exists(c) and os.path.abspath(c) != os.path.abspath(sys.executable)), None)
    if _pick and not os.environ.get('NEON_SYNC_REEXEC'):
        os.environ['NEON_SYNC_REEXEC'] = '1'
        os.execv(_pick, [_pick, os.path.abspath(__file__)] + sys.argv[1:])
    raise

sys.path.insert(0, os.path.join(ROOT, "dashboard"))
with contextlib.redirect_stdout(io.StringIO()):
    import server as dash  # dashboard/server.py (read-only builders)

PAPER_DB = os.path.join(ROOT, "paper_trader", "paper_trading.sqlite")
WRITE_URL_FILE = os.path.join(HERE, ".neon_write_url")
EXPORT_FILE = os.path.join(HERE, "live_snapshot_export.json")
PID_FILE = os.path.join(HERE, "neon_sync.pid")
STATUS_FILE = os.path.join(HERE, "neon_sync_status.json")
INTERVAL_SEC = 120
DEFAULT_ACCOUNT = "acct_2500_dynamic"

UPSERT_SQL = (
    "INSERT INTO paper_snapshots (id, payload, updated_at) VALUES ('latest', %s::jsonb, NOW()) "
    "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = NOW()"
)


def log(msg: str) -> None:
    ts = dt.datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    print(f"{ts} [neon_sync] {msg}", flush=True)


def scrub(text: str) -> str:
    """Remove any connection string / password fragments from error text."""
    try:
        url = os.environ.get("NEON_WRITE_URL", "").strip() or open(WRITE_URL_FILE).read().strip()
        if url:
            text = text.replace(url, "<neon-url>")
            from urllib.parse import urlparse
            pw = urlparse(url).password
            if pw:
                text = text.replace(pw, "<redacted>")
    except Exception:
        pass
    return text


def ro_connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


def read_status() -> dict:
    try:
        with open(STATUS_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


def write_json_atomic(path: str, obj) -> None:
    d = os.path.dirname(path)
    fd, tmp = tempfile.mkstemp(prefix=".tmp_", dir=d)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f, separators=(",", ":"), default=str)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except Exception:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise


def neon_health(prev: dict, mode: str) -> dict:
    return {
        "pid": os.getpid(),
        "alive": True,
        "interval_sec": INTERVAL_SEC,
        "mode": mode,
        "last_success_utc": prev.get("last_success_utc"),
        "consecutive_failures": prev.get("consecutive_failures", 0),
        "sync_count": prev.get("sync_count", 0),
    }


def build_snapshot(mode: str) -> dict:
    conn = ro_connect(PAPER_DB)
    try:
        accounts = [r[0] for r in conn.execute(
            "SELECT account_id FROM accounts ORDER BY starting_equity ASC, account_id ASC")]
        tables = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY rowid")]

        def all_rows(table: str, order: str):
            return [dict(r) for r in conn.execute(f"SELECT * FROM {table} ORDER BY {order}")]

        sample_orders = all_rows("orders", "created_utc DESC")
        sample_fills = all_rows("fills", "filled_utc DESC")
        sample_positions = all_rows("positions", "opened_utc DESC")
        sample_accounts = all_rows("accounts", "starting_equity ASC, account_id ASC")
    finally:
        conn.close()

    overview = dash.build_overview(DEFAULT_ACCOUNT)
    if "error" in overview:
        raise RuntimeError(f"overview error: {overview['error']}")
    decisions = dash.build_decisions(DEFAULT_ACCOUNT, "all", "all", 300)
    health = dash.build_health(DEFAULT_ACCOUNT)

    by_account = {}
    for aid in accounts:
        by_account[aid] = {
            "overview": overview if aid == DEFAULT_ACCOUNT else dash.build_overview(aid),
            "decisions": decisions if aid == DEFAULT_ACCOUNT else dash.build_decisions(aid, "all", "all", 300),
        }

    now_utc = dt.datetime.now(dt.timezone.utc).isoformat()
    prev = read_status()
    health["neon_sync"] = neon_health(prev, mode)

    snap = {
        # exact live_snapshot_export.json schema (dashboard/server.py builders)
        "overview": overview,
        "decisions": decisions,
        "health": health,
        "tables": tables,
        "sample_orders": sample_orders,
        "sample_fills": sample_fills,
        "sample_positions": sample_positions,
        "sample_accounts": sample_accounts,
        # additive convenience keys (ignored by readers of the base schema)
        "generated_at": now_utc,
        "schema_version": 1,
        "by_account": by_account,
        "all_orders": sample_orders,
        "all_fills": sample_fills,
        "all_positions": sample_positions,
    }
    return snap


_pg_conn = None
PUSH_TIMEOUT_SEC = 75  # KW-20: hard wall-clock cap on the Neon upsert (child process is killed past this)


def _push_direct(payload_text: str):
    global _pg_conn
    url = open(WRITE_URL_FILE).read().strip()
    if _pg_conn is None or _pg_conn.closed:
        # KW-20: TCP keepalives + tcp_user_timeout so a connection killed by a VM pause/network drop
        # fails in ~60s instead of blocking forever in poll(); statement_timeout caps server-side work.
        _pg_conn = psycopg2.connect(
            url, connect_timeout=15, application_name="kalshi_weather_neon_sync",
            keepalives=1, keepalives_idle=20, keepalives_interval=10, keepalives_count=3,
            tcp_user_timeout=30000,  # pooler rejects startup options like statement_timeout
        )
        _pg_conn.autocommit = True
    try:
        with _pg_conn.cursor() as cur:
            cur.execute(UPSERT_SQL, (payload_text,))
            cur.execute("SELECT updated_at, octet_length(payload::text) FROM paper_snapshots WHERE id = 'latest'")
            return cur.fetchone()
    except Exception:
        with contextlib.suppress(Exception):
            _pg_conn.close()
        _pg_conn = None
        raise


def push(payload_text: str):
    """KW-20: run the Neon upsert in a child process with a hard timeout.
    Returns (updated_at_iso, size). Raises RuntimeError on timeout/failure (never leaks the URL)."""
    import subprocess
    fd, tmp = tempfile.mkstemp(prefix=".neon_payload_", suffix=".json", dir=HERE)
    try:
        with os.fdopen(fd, "w") as f:
            f.write(payload_text)
        try:
            cp = subprocess.run(
                [sys.executable, os.path.abspath(__file__), "--push-file", tmp],
                capture_output=True, text=True, timeout=PUSH_TIMEOUT_SEC, stdin=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"neon push timed out after {PUSH_TIMEOUT_SEC}s (child killed)")
        if cp.returncode != 0:
            msg = (cp.stderr or cp.stdout or "").strip().splitlines()
            raise RuntimeError("neon push failed: " + scrub(msg[-1] if msg else f"exit {cp.returncode}")[:300])
        out = json.loads(cp.stdout.strip().splitlines()[-1])
        return out["updated_at"], out["size"]
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)


def push_file_main(path: str) -> int:
    try:
        with open(path) as f:
            payload_text = f.read()
        updated_at, size = _push_direct(payload_text)
        print(json.dumps({"updated_at": updated_at.isoformat(), "size": size}))
        return 0
    except Exception as e:
        print(scrub(f"{type(e).__name__}: {e}"), file=sys.stderr)
        return 1
    finally:
        if _pg_conn is not None:
            with contextlib.suppress(Exception):
                _pg_conn.close()


def sync_once(mode: str) -> dict:
    snap = build_snapshot(mode)
    payload_text = json.dumps(snap, separators=(",", ":"), default=str)
    # KW-20: write the local export FIRST so the GitHub Pages v1 snapshot stays fresh even if Neon hangs/fails.
    write_json_atomic(EXPORT_FILE, snap)
    updated_at, size = push(payload_text)
    updated_at = dt.datetime.fromisoformat(updated_at)
    prev = read_status()
    status = {
        "last_success_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "consecutive_failures": 0,
        "sync_count": int(prev.get("sync_count", 0)) + 1,
        "last_payload_bytes": len(payload_text),
        "pid": os.getpid(),
    }
    write_json_atomic(STATUS_FILE, status)
    ov = snap["overview"]
    log(
        f"sync ok #{status['sync_count']}: neon updated_at={updated_at.isoformat()} "
        f"payload_bytes={size} accounts={len(ov.get('accounts', []))} "
        f"orders={len(snap['sample_orders'])} fills={len(snap['sample_fills'])} "
        f"positions={len(snap['sample_positions'])} decisions={len(snap['decisions'].get('decisions', []))}"
    )
    return status


_stop = False


def _handle(signum, frame):
    global _stop
    _stop = True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="build and push one snapshot, then exit")
    ap.add_argument("--interval", type=int, default=INTERVAL_SEC)
    ap.add_argument("--push-file", help=argparse.SUPPRESS)  # KW-20: internal child-process push
    args = ap.parse_args()

    if args.push_file:
        sys.exit(push_file_main(args.push_file))

    if args.once:
        try:
            sync_once("once")
        except Exception as e:
            log("sync FAILED (once): " + scrub(f"{type(e).__name__}: {e}"))
            sys.exit(1)
        return

    with open(PID_FILE, "w") as f:
        f.write(str(os.getpid()))
    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    log(f"daemon started pid={os.getpid()} interval={args.interval}s")

    backoff = 5
    while not _stop:
        started = time.monotonic()
        try:
            sync_once("daemon")
            backoff = 5
            wait = args.interval
        except Exception as e:
            prev = read_status()
            prev["consecutive_failures"] = int(prev.get("consecutive_failures", 0)) + 1
            with contextlib.suppress(Exception):
                write_json_atomic(STATUS_FILE, prev)
            log(f"sync FAILED (#{prev['consecutive_failures']}): " + scrub(f"{type(e).__name__}: {e}")
                + f"; retrying in {backoff}s")
            if os.environ.get("NEON_SYNC_TRACE"):
                log(scrub(traceback.format_exc()))
            wait = backoff
            backoff = min(backoff * 2, args.interval)
        # sleep in small steps so SIGTERM is responsive
        deadline = started + wait
        while not _stop and time.monotonic() < deadline:
            time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    log("daemon stopped")
    with contextlib.suppress(Exception):
        if open(PID_FILE).read().strip() == str(os.getpid()):
            os.unlink(PID_FILE)


if __name__ == "__main__":
    main()
