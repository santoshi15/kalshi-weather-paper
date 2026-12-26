#!/usr/bin/env python3
"""Mirror the live paper-trading snapshot to the GitHub Pages dashboard.

Every INTERVAL seconds copies paper_trader/live_snapshot_export.json (written by neon_sync.py)
into snapshot.json and force-pushes a single orphan commit to gh-pages, so history never grows.
Also re-copies the built UI from web-pwa/dist when it changes. Never touches DB credentials.
"""
import hashlib, json, os, shutil, subprocess, sys, time
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "paper_trader", "live_snapshot_export.json")
DIST = os.path.join(HERE, "..", "web-pwa", "dist")
STATUS = os.path.join(HERE, "publish_status.json")
INTERVAL = 120
GIT = ["git", "-c", "user.name=santoshi15", "-c", "user.email=santoshi15@users.noreply.github.com"]


def run(args, check=True):
    return subprocess.run(args, cwd=HERE, check=check, capture_output=True, text=True, timeout=120)


def sync_dist():
    for name in os.listdir(DIST):
        s, d = os.path.join(DIST, name), os.path.join(HERE, name)
        if os.path.isdir(s):
            if os.path.isdir(d):
                shutil.rmtree(d)
            shutil.copytree(s, d)
        else:
            shutil.copy2(s, d)
    # drop stale hashed assets
    assets_src = set(os.listdir(os.path.join(DIST, "assets")))
    for name in os.listdir(os.path.join(HERE, "assets")):
        if name not in assets_src:
            os.remove(os.path.join(HERE, "assets", name))


def once(state):
    sync_dist()
    with open(SRC, "rb") as f:
        raw = f.read()
    snap = json.loads(raw)
    snap["synced_at"] = datetime.now(timezone.utc).isoformat()
    snap["neon_updated_at"] = snap.get("generated_at")
    tmp = os.path.join(HERE, "snapshot.json.tmp")
    with open(tmp, "w") as f:
        json.dump(snap, f, separators=(",", ":"))
    os.replace(tmp, os.path.join(HERE, "snapshot.json"))
    run(GIT + ["add", "-A"])
    tree = run(GIT + ["write-tree"]).stdout.strip()
    if tree == state.get("tree"):
        return False, snap
    commit = subprocess.run(GIT + ["commit-tree", tree, "-m", "snapshot " + str(snap.get("generated_at"))], cwd=HERE, check=True, capture_output=True, text=True).stdout.strip()
    run(GIT + ["push", "-q", "-f", "origin", commit + ":refs/heads/gh-pages"])
    state["tree"] = tree
    return True, snap


def main():
    once_mode = "--once" in sys.argv
    state, failures, pushes = {}, 0, 0
    while True:
        try:
            pushed, snap = once(state)
            failures = 0
            pushes += int(pushed)
            st = {"pid": os.getpid(), "ok": True, "last_success_utc": datetime.now(timezone.utc).isoformat(),
                  "generated_at": snap.get("generated_at"), "pushes": pushes, "consecutive_failures": 0}
        except Exception as e:  # keep running
            failures += 1
            st = {"pid": os.getpid(), "ok": False, "error": str(e)[:300], "consecutive_failures": failures,
                  "at_utc": datetime.now(timezone.utc).isoformat()}
            print(st, flush=True)
        with open(STATUS + ".tmp", "w") as f:
            json.dump(st, f)
        os.replace(STATUS + ".tmp", STATUS)
        if once_mode:
            print(json.dumps(st))
            return
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
