#!/usr/bin/env python3
"""
Neon Postgres durable state persistence for Kalshi Paper trading SQLite DBs & caches.

Creates and syncs table `paper_state_blobs` in Neon Postgres:
  paper_state_blobs (
    name TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    size_bytes INT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload BYTEA NOT NULL
  )

Uses SQLite's online backup API (`conn.backup()`) to take lock-safe hot snapshots
(capturing all WAL transactions cleanly) and gzip-compresses them before upsert.
Never logs or prints DB credentials.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import gzip
import hashlib
import io
import os
import sqlite3
import sys
import tempfile
from urllib.parse import urlparse

import psycopg2

ROOT = os.environ.get("KALSHI_ROOT", "/workspace/kalshi-weather")
WRITE_URL_FILE = os.path.join(ROOT, "paper_trader", ".neon_write_url")

# (blob_name, relative_path_under_ROOT, kind)
BLOBS = [
    ("paper_trading.sqlite", "paper_trader/paper_trading.sqlite", "sqlite"),
    ("paper_trading_v2.sqlite", "paper_trader_v2/paper_trading_v2.sqlite", "sqlite"),
    ("paper_trading_nw.sqlite", "paper_trader_non_weather/paper_trading_nw.sqlite", "sqlite"),
    ("close_time_cache.json", "data/close_time_cache.json", "file"),
    ("event_emitter_state.json", "ops/event_state.json", "file"),
    ("oracle_cache_nw.json", "paper_trader_non_weather/oracle_cache_nw.json", "file"),
    ("paper_trading_shadow.sqlite", "paper_trader_shadow/paper_trading_shadow.sqlite", "sqlite"),
]

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS paper_state_blobs (
    name TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    size_bytes INT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload BYTEA NOT NULL
);
"""


def log(msg: str) -> None:
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"{ts} [state_sync] {msg}", flush=True)


def get_db_url() -> str:
    url = os.environ.get("NEON_WRITE_URL", "").strip()
    if url:
        return url
    if os.path.isfile(WRITE_URL_FILE):
        with open(WRITE_URL_FILE) as f:
            url = f.read().strip()
        if url:
            return url
    raise RuntimeError("NEON_WRITE_URL env var not set and .neon_write_url file not found")


def scrub(text: str) -> str:
    try:
        url = get_db_url()
        text = text.replace(url, "<neon-url>")
        pw = urlparse(url).password
        if pw:
            text = text.replace(pw, "<redacted>")
    except Exception:
        pass
    return text


def connect_pg():
    url = get_db_url()
    conn = psycopg2.connect(
        url,
        connect_timeout=20,
        application_name="kalshi_paper_state_sync",
        keepalives=1,
        keepalives_idle=20,
        keepalives_interval=10,
        keepalives_count=3,
        tcp_user_timeout=30000,
    )
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)
    return conn


def snapshot_sqlite_bytes(src_path: str) -> bytes:
    """Take a lock-safe hot backup of a live SQLite DB (including WAL) into /tmp and return raw bytes."""
    fd, tmp_path = tempfile.mkstemp(prefix="kalshi_bk_", suffix=".sqlite", dir="/tmp")
    os.close(fd)
    src_conn = None
    dst_conn = None
    try:
        src_conn = sqlite3.connect(src_path, timeout=30.0)
        src_conn.execute("PRAGMA busy_timeout = 30000")
        dst_conn = sqlite3.connect(tmp_path)
        src_conn.backup(dst_conn, pages=200, sleep=0.05)
        dst_conn.commit()
        dst_conn.close()
        dst_conn = None
        src_conn.close()
        src_conn = None
        with open(tmp_path, "rb") as f:
            return f.read()
    finally:
        if dst_conn is not None:
            with contextlib.suppress(Exception):
                dst_conn.close()
        if src_conn is not None:
            with contextlib.suppress(Exception):
                src_conn.close()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp_path)


def gzip_deterministic(raw: bytes, level: int = 6) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", compresslevel=level, fileobj=buf, mtime=0) as gz:
        gz.write(raw)
    return buf.getvalue()


@contextlib.contextmanager
def isolate_shadow(name):
    try:
        yield
    except Exception as exc:
        if name != "paper_trading_shadow.sqlite":
            raise
        log(f"Optional shadow state skipped ({type(exc).__name__})")


def cmd_push(force: bool = False, only: str | None = None) -> int:
    conn = connect_pg()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT name, sha256 FROM paper_state_blobs")
            existing = dict(cur.fetchall())

        uploaded = 0
        skipped = 0
        for name, rel_path, kind in BLOBS:
            if only is not None and name != only:
                continue
            with isolate_shadow(name):
                full_path = os.path.join(ROOT, rel_path)
                if not os.path.isfile(full_path):
                    log(f"push skip (missing): {name} ({rel_path})")
                    continue
                if kind == "sqlite":
                    raw = snapshot_sqlite_bytes(full_path)
                else:
                    with open(full_path, "rb") as f:
                        raw = f.read()
                sha = hashlib.sha256(raw).hexdigest()
                if not force and existing.get(name) == sha:
                    skipped += 1
                    log(f"push unchanged: {name} (sha={sha[:12]})")
                    continue
                gz = gzip_deterministic(raw, level=6)
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO paper_state_blobs (name, sha256, size_bytes, updated_at, payload)
                        VALUES (%s, %s, %s, NOW(), %s)
                        ON CONFLICT (name) DO UPDATE SET
                            sha256 = EXCLUDED.sha256,
                            size_bytes = EXCLUDED.size_bytes,
                            updated_at = NOW(),
                            payload = EXCLUDED.payload
                        """,
                        (name, sha, len(gz), psycopg2.Binary(gz)),
                    )
                uploaded += 1
                log(
                    f"push OK: {name} raw={len(raw)/1024/1024:.2f}MB -> gz={len(gz)/1024:.1f}KB "
                    f"(sha={sha[:12]})"
                )
        log(f"push done: uploaded={uploaded} skipped={skipped}")
        return 0
    finally:
        conn.close()


def cmd_pull() -> int:
    conn = connect_pg()
    try:
        blob_map = {name: (rel_path, kind) for name, rel_path, kind in BLOBS}
        with conn.cursor() as cur:
            cur.execute("SELECT name, sha256, size_bytes, updated_at, payload FROM paper_state_blobs")
            rows = cur.fetchall()
        restored = 0
        for name, sha, size_bytes, updated_at, payload in rows:
            if name not in blob_map:
                continue
            with isolate_shadow(name):
                rel_path, kind = blob_map[name]
                dst_path = os.path.join(ROOT, rel_path)
                os.makedirs(os.path.dirname(dst_path), exist_ok=True)
                raw = gzip.decompress(bytes(payload))
                actual_sha = hashlib.sha256(raw).hexdigest()
                if actual_sha != sha:
                    raise RuntimeError(f"sha256 mismatch for {name}: expected {sha[:12]}, got {actual_sha[:12]}")
                fd, tmp_path = tempfile.mkstemp(prefix=".pull_", dir=os.path.dirname(dst_path))
                try:
                    with os.fdopen(fd, "wb") as f:
                        f.write(raw)
                        f.flush()
                        os.fsync(f.fileno())
                    if kind == "sqlite":
                        chk = sqlite3.connect(tmp_path)
                        res = chk.execute("PRAGMA quick_check").fetchone()[0]
                        chk.close()
                        if res != "ok":
                            raise RuntimeError(f"sqlite quick_check failed for {name}: {res}")
                        for suffix in ("-wal", "-shm"):
                            with contextlib.suppress(FileNotFoundError):
                                os.unlink(dst_path + suffix)
                    os.chmod(tmp_path, 0o644)
                    os.replace(tmp_path, dst_path)
                except Exception:
                    with contextlib.suppress(FileNotFoundError):
                        os.unlink(tmp_path)
                    raise
                restored += 1
                log(
                    f"pull OK: {name} -> {rel_path} raw={len(raw)/1024/1024:.2f}MB "
                    f"(gz={size_bytes/1024:.1f}KB, updated={updated_at.isoformat()})"
                )
        log(f"pull done: restored={restored} blobs")
        return 0
    finally:
        conn.close()


def cmd_status() -> int:
    conn = connect_pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT name, sha256, size_bytes, updated_at FROM paper_state_blobs ORDER BY name"
            )
            rows = cur.fetchall()
            cur.execute("SELECT pg_size_pretty(pg_database_size(current_database())), pg_database_size(current_database())")
            pretty, total_bytes = cur.fetchone()
        print(f"Neon DB total size: {pretty} ({total_bytes} bytes)")
        for name, sha, size_bytes, updated_at in rows:
            print(f"  {name:26s} {size_bytes/1024:8.1f} KB  sha={sha[:12]}  updated={updated_at.isoformat()}")
        return 0
    finally:
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Sync Kalshi Paper SQLite DBs & caches with Neon Postgres")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_push = sub.add_parser("push")
    p_push.add_argument("--only", choices=[name for name, _, _ in BLOBS], help="push only this blob")
    p_push.add_argument("--force", action="store_true", help="upload even if sha256 unchanged")
    sub.add_parser("pull")
    sub.add_parser("status")
    args = ap.parse_args()
    try:
        if args.cmd == "push":
            return cmd_push(force=args.force, only=args.only)
        if args.cmd == "pull":
            return cmd_pull()
        if args.cmd == "status":
            return cmd_status()
    except Exception as e:
        log(f"ERROR ({args.cmd}): " + scrub(f"{type(e).__name__}: {e}"))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
