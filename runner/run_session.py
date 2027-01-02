#!/usr/bin/env python3
"""
Rolling 24/7 GitHub Actions session orchestrator for Kalshi Paper trading stack.

1. Pulls latest SQLite DBs + caches from Neon Postgres via runner/state_sync.py.
2. Initializes pages-mirror/ from origin/gh-pages so publish.py keeps the web-pwa UI intact.
3. Runs all 5 paper-trading daemons as supervised child processes:
     - collector/l2_recorder.py
     - paper_trader/engine.py          (Weather v1.0 control)
     - paper_trader_v2/engine_v2.py    (Weather v2.0 live)
     - paper_trader_non_weather/engine_nw.py (RT + YouTube live)
     - paper_trader_shadow/shadow_tech.py (public observations only)
4. Every 3 minutes (first run at ~90s):
     - paper_trader/neon_sync.py --once
     - runner/state_sync.py push
     - pages-mirror/publish.py --once
     - ops/event_emitter.py followed by a push of just event_emitter_state.json
5. Monitors children every 30s and restarts crashed or stalled (>12m) children.
6. After --duration-minutes (default 320 = 5h 20m) or SIGTERM:
     - Gracefully stops all children (SIGTERM + up to 15s wait)
     - Runs final neon_sync + state_sync push + publish + event_emitter + emitter state push
     - Exits 0 so the next rolling GitHub Actions session takes over seamlessly.

Strictly paper-trading only. Never prints or logs secrets.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

ROOT = os.environ.get("KALSHI_ROOT", "/workspace/kalshi-weather")
PY = sys.executable

DAEMONS = [
    {
        "name": "l2_recorder",
        "script": "collector/l2_recorder.py",
        "cwd": ".",
        "log": "collector/l2_recorder.nohup.out",
        "heartbeats": ["data/l2_live/collector_status.json", "data/l2_live/l2_tape.sqlite"],
    },
    {
        "name": "engine_v1",
        "script": "paper_trader/engine.py",
        "cwd": ".",
        "log": "paper_trader/stdout.log",
        "heartbeats": ["paper_trader/paper_trading.sqlite-wal", "paper_trader/paper_trading.sqlite"],
    },
    {
        "name": "engine_v2",
        "script": "paper_trader_v2/engine_v2.py",
        "cwd": ".",
        "log": "paper_trader_v2/stdout_v2.log",
        "heartbeats": ["paper_trader_v2/live_snapshot_v2.json"],
    },
    {
        "name": "engine_nw",
        "script": "paper_trader_non_weather/engine_nw.py",
        "cwd": "paper_trader_non_weather",
        "log": "paper_trader_non_weather/engine_nw.nohup.out",
        "heartbeats": ["paper_trader_non_weather/live_snapshot_nw.json"],
    },
    {
        "name": "shadow_tech",
        "script": "paper_trader_shadow/shadow_tech.py",
        "cwd": ".",
        "log": "paper_trader_shadow/shadow.log",
        "heartbeats": ["paper_trader_shadow/live_snapshot_shadow.json"],
    },
]

_STOP = False


def _on_signal(signum, frame):
    global _STOP
    _STOP = True
    log(f"received signal {signum}; initiating graceful shutdown")


def log(msg: str) -> None:
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"{ts} [run_session] {msg}", flush=True)


def run_step(name: str, cmd: list[str], cwd: str | None = None, timeout: int = 120) -> bool:
    t0 = time.monotonic()
    try:
        cp = subprocess.run(
            cmd,
            cwd=cwd or ROOT,
            capture_output=True,
            text=True,
            timeout=timeout,
            stdin=subprocess.DEVNULL,
        )
        dt_s = time.monotonic() - t0
        if cp.returncode == 0:
            last = (cp.stdout.strip().splitlines() or ["ok"])[-1][:180]
            log(f"step {name} OK ({dt_s:.1f}s): {last}")
            return True
        err_lines = (cp.stderr.strip() or cp.stdout.strip()).splitlines()
        err = (err_lines[-1] if err_lines else f"exit {cp.returncode}")[:200]
        log(f"step {name} FAILED rc={cp.returncode} ({dt_s:.1f}s): {err}")
        return False
    except subprocess.TimeoutExpired:
        log(f"step {name} TIMEOUT after {timeout}s")
        return False
    except Exception as e:
        log(f"step {name} ERROR: {type(e).__name__}: {str(e)[:200]}")
        return False


def init_pages_mirror() -> bool:
    """Clone origin/gh-pages into pages-mirror/ while keeping our main branch publish.py & close_times.py."""
    pm_dir = os.path.join(ROOT, "pages-mirror")
    os.makedirs(pm_dir, exist_ok=True)
    # Save publish.py and close_times.py from main before syncing gh-pages UI
    saved = {}
    for fname in ("publish.py", "close_times.py"):
        fpath = os.path.join(pm_dir, fname)
        if os.path.isfile(fpath):
            with open(fpath, "rb") as f:
                saved[fname] = f.read()

    repo = os.environ.get("GITHUB_REPOSITORY", "santoshi15/kalshi-weather-paper")
    token = os.environ.get("GITHUB_TOKEN", "").strip()
    if token:
        remote_url = f"https://x-access-token:{token}@github.com/{repo}.git"
    else:
        remote_url = f"https://github.com/{repo}.git"

    tmp_dir = tempfile.mkdtemp(prefix="gh_pages_", dir="/tmp")
    try:
        cp = subprocess.run(
            ["git", "clone", "--depth", "1", "--branch", "gh-pages", remote_url, tmp_dir],
            capture_output=True,
            text=True,
            timeout=90,
        )
        if cp.returncode != 0:
            log(f"init_pages_mirror clone FAILED (rc={cp.returncode})")
            return False

        # Copy all files including .git from gh-pages into pages-mirror/
        for item in os.listdir(tmp_dir):
            if item in ("publish.py", "close_times.py", "publish.log", "publish.nohup.out", "publish.pid", "__pycache__"):
                continue
            src = os.path.join(tmp_dir, item)
            dst = os.path.join(pm_dir, item)
            if os.path.isdir(dst):
                shutil.rmtree(dst)
            elif os.path.exists(dst):
                os.unlink(dst)
            if os.path.isdir(src):
                shutil.copytree(src, dst)
            else:
                shutil.copy2(src, dst)

        # Restore main's publish.py & close_times.py
        for fname, content in saved.items():
            with open(os.path.join(pm_dir, fname), "wb") as f:
                f.write(content)

        # Ensure origin URL uses token for push (without logging token)
        subprocess.run(
            ["git", "remote", "set-url", "origin", remote_url],
            cwd=pm_dir,
            capture_output=True,
            timeout=15,
        )
        log("init_pages_mirror OK: synced UI + .git from gh-pages")
        return True
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def log_db_summary(tag: str) -> None:
    specs = [
        ("v1", "paper_trader/paper_trading.sqlite"),
        ("v2", "paper_trader_v2/paper_trading_v2.sqlite"),
        ("nw", "paper_trader_non_weather/paper_trading_nw.sqlite"),
    ]
    parts = []
    for label, rel in specs:
        p = os.path.join(ROOT, rel)
        if not os.path.isfile(p):
            parts.append(f"{label}=MISSING")
            continue
        try:
            c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=5.0)
            op = c.execute("SELECT COUNT(*) FROM positions WHERE LOWER(status)='open'").fetchone()[0]
            st = c.execute("SELECT COUNT(*) FROM positions WHERE LOWER(status)!='open'").fetchone()[0]
            accts = c.execute("SELECT account_id, ROUND(cash_available, 2), ROUND(realized_pnl, 2) FROM accounts ORDER BY starting_equity DESC LIMIT 1").fetchone()
            c.close()
            acct_s = f"{accts[0]}:cash={accts[1]},pnl={accts[2]}" if accts else "no-acct"
            parts.append(f"{label}(open={op},settled={st},{acct_s})")
        except Exception as e:
            parts.append(f"{label}=ERR({type(e).__name__})")
    log(f"db_summary[{tag}]: " + " | ".join(parts))


def start_daemon(spec: dict) -> dict:
    log_path = os.path.join(ROOT, spec["log"])
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    log_fh = open(log_path, "ab", buffering=0)
    cwd = os.path.join(ROOT, spec["cwd"])
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["KALSHI_ROOT"] = ROOT
    proc = subprocess.Popen(
        [PY, "-u", os.path.join(ROOT, spec["script"])],
        cwd=cwd,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
    )
    log(f"started {spec['name']} pid={proc.pid}")
    return {"spec": spec, "proc": proc, "log_fh": log_fh, "started_at": time.time(), "restarts": 0}


def tail_log(path: str, n: int = 8) -> str:
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 4096))
            lines = f.read().decode("utf-8", "replace").splitlines()[-n:]
        return " | ".join(l.strip()[:140] for l in lines if l.strip())
    except Exception:
        return "(no log)"


def newest_mtime(rel_paths: list[str]) -> float | None:
    best = None
    for rel in rel_paths:
        p = os.path.join(ROOT, rel)
        try:
            mt = os.path.getmtime(p)
            if best is None or mt > best:
                best = mt
        except OSError:
            pass
    return best


def stop_proc(entry: dict, grace_sec: float = 15.0) -> None:
    proc = entry["proc"]
    name = entry["spec"]["name"]
    if proc.poll() is None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGTERM)
        deadline = time.monotonic() + grace_sec
        while proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.25)
        if proc.poll() is None:
            log(f"{name} pid={proc.pid} did not exit in {grace_sec}s; sending SIGKILL")
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            with contextlib.suppress(Exception):
                proc.wait(timeout=5)
    with contextlib.suppress(Exception):
        entry["log_fh"].close()


def run_sync_cycle(force_state: bool = False) -> None:
    run_step("neon_sync", [PY, os.path.join(ROOT, "paper_trader/neon_sync.py"), "--once"], timeout=90)
    push_cmd = [PY, os.path.join(ROOT, "runner/state_sync.py"), "push"]
    if force_state:
        push_cmd.append("--force")
    run_step("state_sync_push", push_cmd, timeout=90)
    run_step("publish", [PY, os.path.join(ROOT, "pages-mirror/publish.py"), "--once"], timeout=120)
    run_step("event_emitter", [PY, os.path.join(ROOT, "ops/event_emitter.py")], timeout=60)
    run_step("event_state_push", [PY, os.path.join(ROOT, "runner/state_sync.py"), "push",
                                  "--only", "event_emitter_state.json"], timeout=90)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration-minutes", type=float, default=320.0)
    ap.add_argument("--sync-interval-sec", type=float, default=180.0)
    ap.add_argument("--first-sync-delay-sec", type=float, default=90.0)
    ap.add_argument("--stall-sec", type=float, default=900.0)
    args = ap.parse_args()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    for d in ("data/l2_live", "ops", "pages-mirror", "paper_trader", "paper_trader_v2", "paper_trader_non_weather"):
        os.makedirs(os.path.join(ROOT, d), exist_ok=True)

    log(f"session starting: duration={args.duration_minutes}m sync_interval={args.sync_interval_sec}s root={ROOT}")

    # 1. Pull durable state from Neon
    if not run_step("state_sync_pull", [PY, os.path.join(ROOT, "runner/state_sync.py"), "pull"], timeout=120):
        log("FATAL: state_sync pull failed; aborting so we never start with empty DBs")
        return 1
    log_db_summary("post-pull")

    # 2. Initialize pages-mirror from gh-pages
    if not init_pages_mirror():
        log("WARN: init_pages_mirror failed; publish.py may fail until gh-pages is reachable")

    # 3. Start all child daemons
    entries = {}
    for spec in DAEMONS:
        entries[spec["name"]] = start_daemon(spec)
        time.sleep(6)

    session_start = time.monotonic()
    session_end = session_start + args.duration_minutes * 60.0
    next_sync = session_start + args.first_sync_delay_sec
    stall_log_path = os.path.join(ROOT, "ops/stall_restarts.log")

    try:
        while not _STOP and time.monotonic() < session_end:
            now_mono = time.monotonic()
            now_wall = time.time()

            # Check child liveness & heartbeat
            for name, entry in list(entries.items()):
                proc = entry["proc"]
                spec = entry["spec"]
                rc = proc.poll()
                if rc is not None:
                    log(f"CRASH: {name} exited rc={rc}; tail: {tail_log(os.path.join(ROOT, spec['log']))}")
                    with contextlib.suppress(Exception):
                        entry["log_fh"].close()
                    new_e = start_daemon(spec)
                    new_e["restarts"] = entry["restarts"] + 1
                    entries[name] = new_e
                    continue

                # Stall check after 3m grace period
                uptime = now_wall - entry["started_at"]
                if uptime > 180:
                    mt = newest_mtime(spec["heartbeats"])
                    if mt is not None and mt > entry["started_at"] - 60:
                        age = now_wall - mt
                    else:
                        age = uptime
                    if age > args.stall_sec:
                        tail = tail_log(os.path.join(ROOT, spec["log"]), n=5)
                        log(f"STALL: {name} pid={proc.pid} heartbeat age={int(age)}s > {int(args.stall_sec)}s; restarting | tail: {tail}")
                        with contextlib.suppress(Exception):
                            with open(stall_log_path, "a") as sf:
                                sf.write(f"{int(now_wall)} {name} pid={proc.pid} age={int(age)}s\n")
                        stop_proc(entry, grace_sec=10.0)
                        new_e = start_daemon(spec)
                        new_e["restarts"] = entry["restarts"] + 1
                        entries[name] = new_e

            # Periodic sync cycle
            if now_mono >= next_sync:
                run_sync_cycle(force_state=False)
                log_db_summary("heartbeat")
                next_sync = time.monotonic() + args.sync_interval_sec

            # Sleep up to 30s in 1s increments for responsive SIGTERM
            sleep_until = min(time.monotonic() + 30.0, session_end)
            while not _STOP and time.monotonic() < sleep_until:
                time.sleep(1.0)
    finally:
        log("shutting down child daemons gracefully...")
        for name, entry in entries.items():
            stop_proc(entry, grace_sec=15.0)
            log(f"stopped {name}")
        log_db_summary("pre-final-push")
        log("running final sync + state push before exit...")
        run_sync_cycle(force_state=True)
        log("session finished cleanly")

    return 0


if __name__ == "__main__":
    sys.exit(main())
