#!/usr/bin/env python3
"""Mirror the live paper-trading snapshot to the GitHub Pages dashboard.

Every INTERVAL seconds copies paper_trader/live_snapshot_export.json (written by neon_sync.py)
into snapshot.json and force-pushes a single orphan commit to gh-pages, so history never grows.
Also re-copies the built UI from web-pwa/dist when it changes. Never touches DB credentials.

KW-15: also publishes paper_trader_non_weather/live_snapshot_nw.json as snapshot_nw.json
(RT & YouTube paper engine). The NW file is read + validated before replacing the published
copy; if it is missing or mid-write/invalid, the last good published copy is kept.
"""
import hashlib, json, os, shutil, subprocess, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
    import close_times  # KW-21: adds close_time to open positions/orders in published snapshots
except Exception:  # never break publishing
    close_times = None
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "paper_trader", "live_snapshot_export.json")
SRC_SHADOW = os.path.join(HERE, "..", "paper_trader_shadow", "live_snapshot_shadow.json")
SRC_NW = os.path.join(HERE, "..", "paper_trader_non_weather", "live_snapshot_nw.json")
DIST = os.path.join(HERE, "..", "web-pwa", "dist")
# KW-18: durable fallback build (no "dist" name, so box replacements never wipe it)
BUILT_SITE = os.path.join(HERE, "..", "web-pwa", "built-site")
SRC_V2 = os.path.join(HERE, "..", "paper_trader_v2", "live_snapshot_v2.json")
STATUS = os.path.join(HERE, "publish_status.json")
INTERVAL = 120
GIT = ["git", "-c", "user.name=santoshi15", "-c", "user.email=santoshi15@users.noreply.github.com"]


def run(args, check=True):
    return subprocess.run(args, cwd=HERE, check=check, capture_output=True, text=True, timeout=120)


def ui_source():
    """KW-18: prefer web-pwa/dist when it exists and is a complete build, else durable built-site.
    Returns None if neither is usable (publisher then keeps the UI already in pages-mirror)."""
    for cand in (DIST, BUILT_SITE):
        if os.path.isfile(os.path.join(cand, "index.html")):
            return cand
    return None


def sync_dist():
    src_root = ui_source()
    if src_root is None:
        return None  # never crash: keep the UI already published in pages-mirror
    for name in os.listdir(src_root):
        if name.startswith("snapshot") and name.endswith(".json"):
            continue  # KW-18: never let a stale bundled snapshot overwrite live snapshot files
        s, d = os.path.join(src_root, name), os.path.join(HERE, name)
        if os.path.isdir(s):
            if os.path.isdir(d):
                shutil.rmtree(d)
            shutil.copytree(s, d)
        else:
            shutil.copy2(s, d)
    # drop stale hashed assets
    assets_src_dir = os.path.join(src_root, "assets")
    if os.path.isdir(assets_src_dir) and os.path.isdir(os.path.join(HERE, "assets")):
        assets_src = set(os.listdir(assets_src_dir))
        for name in os.listdir(os.path.join(HERE, "assets")):
            if name not in assets_src:
                os.remove(os.path.join(HERE, "assets", name))
    return src_root


def sync_v2():
    """KW-18: mirror paper_trader_v2/live_snapshot_v2.json -> snapshot_v2.json directly, so v2 stays
    fresh even when web-pwa/dist was wiped. Keeps last good copy if source missing/invalid."""
    dst = os.path.join(HERE, "snapshot_v2.json")
    try:
        with open(SRC_V2, "rb") as f:
            raw = f.read()
        snap = json.loads(raw)
        if not isinstance(snap, dict):
            raise ValueError("unexpected v2 snapshot shape")
    except FileNotFoundError:
        return os.path.exists(dst), "missing"
    except Exception as e:
        return os.path.exists(dst), "invalid: " + str(e)[:120]
    if close_times is not None:
        close_times.enrich(snap, "v2")
        raw = json.dumps(snap, separators=(",", ":")).encode("utf-8")
    tmp = dst + ".tmp"
    with open(tmp, "wb") as f:
        f.write(raw)
    os.replace(tmp, dst)
    return True, snap.get("generated_at")


def sync_nw():
    """Copy the non-weather snapshot -> snapshot_nw.json. Returns (ok, generated_utc or error)."""
    dst = os.path.join(HERE, "snapshot_nw.json")
    try:
        with open(SRC_NW, "rb") as f:
            raw = f.read()
        snap = json.loads(raw)
        if not isinstance(snap, dict) or "account" not in snap:
            raise ValueError("unexpected NW snapshot shape")
    except FileNotFoundError:
        return os.path.exists(dst), "missing"
    except Exception as e:
        return os.path.exists(dst), "invalid: " + str(e)[:120]
    snap["synced_at"] = datetime.now(timezone.utc).isoformat()
    if close_times is not None:
        close_times.enrich(snap, "nw")
    tmp = dst + ".tmp"
    with open(tmp, "w") as f:
        json.dump(snap, f, separators=(",", ":"))
    os.replace(tmp, dst)
    return True, snap.get("generated_utc")


def sync_shadow():
    """A bad or absent optional sample must never interrupt the main mirror."""
    dst = os.path.join(HERE, "snapshot_shadow.json")
    try:
        with open(SRC_SHADOW) as f:
            snap = json.load(f)
        for key in ("generated_at", "shadow_started_utc", "last_discovery_utc"):
            datetime.fromisoformat(snap[key])
        for key in ("signals_logged", "would_have_filled", "touch_proxy", "evaluations",
                    "wins", "losses", "net_100", "net_100usd", "fill_rate", "open_markets", "tracked"):
            if type(snap[key]) not in (int, float):
                raise ValueError(key)
        if not isinstance(snap["recent_signals"], list) or not isinstance(snap["next_cutoffs"], list):
            raise ValueError("invalid shadow lists")
        for item in snap["next_cutoffs"]:
            datetime.fromisoformat(item["cutoff_utc"])
        with open(dst + ".tmp", "w") as f:
            json.dump(snap, f, allow_nan=False, separators=(",", ":"))
        os.replace(dst + ".tmp", dst)
        return True, snap["generated_at"]
    except FileNotFoundError:
        return os.path.exists(dst), "missing"
    except Exception as exc:
        return os.path.exists(dst), "invalid: " + str(exc)[:120]


def once(state):
    ui_src = sync_dist()
    state["ui_source"] = os.path.basename(ui_src) if ui_src else "pages-mirror (no build found)"
    v2_ok, v2_info = sync_v2()
    state["v2"] = {"ok": v2_ok, "generated_at": v2_info}
    nw_ok, nw_info = sync_nw()
    state["nw"] = {"ok": nw_ok, "info": nw_info}
    shadow_ok, shadow_info = sync_shadow()
    state["shadow"] = {"ok": shadow_ok, "info": shadow_info}
    with open(SRC, "rb") as f:
        raw = f.read()
    snap = json.loads(raw)
    snap["synced_at"] = datetime.now(timezone.utc).isoformat()
    snap["neon_updated_at"] = snap.get("generated_at")
    if close_times is not None:
        close_times.enrich(snap, "v1")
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
    # KW-20: carry last_success_utc across failures (and restarts) so the watchdog can see
    # "no successful publish in >15 min" even while failures keep rewriting publish_status.json.
    last_success = None
    try:
        with open(STATUS) as f:
            last_success = json.load(f).get("last_success_utc")
    except Exception:
        last_success = None
    while True:
        try:
            pushed, snap = once(state)
            failures = 0
            pushes += int(pushed)
            last_success = datetime.now(timezone.utc).isoformat()
            st = {"pid": os.getpid(), "ok": True, "last_success_utc": datetime.now(timezone.utc).isoformat(),
                  "generated_at": snap.get("generated_at"), "pushes": pushes, "consecutive_failures": 0,
                  "snapshot_nw": state.get("nw"),
                  "snapshot_v2": state.get("v2"), "ui_source": state.get("ui_source")}
        except Exception as e:  # keep running
            failures += 1
            st = {"pid": os.getpid(), "ok": False, "error": str(e)[:300], "consecutive_failures": failures,
                  "last_success_utc": last_success,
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
