#!/usr/bin/env bash
# Idempotent, 0-token keeper for the box-side YouTube oracle pusher (read-only; writes only the
# dedicated Neon blob yt_oracle_live.json). Starts it only if it is not already running.
# NOTE: yt_oracle_pusher.py takes --interval SECONDS (no --interval-min flag); 1800s = 30 min.
# Never starts any trading daemon. Never prints secrets.
set -u
ROOT=/workspace/kalshi-weather
PY="$ROOT/venv-paper/bin/python3"
SCRIPT="$ROOT/ops/yt_oracle_pusher.py"
LOG="$ROOT/ops/yt_oracle_pusher.log"
LOCK=/tmp/kalshi_ensure_yt_pusher.lock

exec 7>"$LOCK"
if ! flock -n 7; then
  echo "BUSY: another ensure_yt_pusher.sh is running"
  exit 0
fi

# Match only the python process running the pusher (not shells/editors mentioning the name).
find_pids() {
  local p
  for p in $(pgrep -f "yt_oracle_pusher\.py" 2>/dev/null); do
    [ "$p" = "$$" ] && continue
    if tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null | grep -Eq '(^|/)python[0-9.]* .*yt_oracle_pusher\.py'; then
      echo "$p"
    fi
  done
}

PIDS=$(find_pids | tr '\n' ' ' | sed 's/ *$//')
if [ -n "$PIDS" ]; then
  echo "ALREADY_RUNNING: yt_oracle_pusher.py pid(s) $PIDS"
  exit 0
fi

cd "$ROOT" || { echo "ERROR: cannot cd $ROOT"; exit 1; }
setsid nohup "$PY" "$SCRIPT" --interval 1800 >> "$LOG" 2>&1 < /dev/null 7>&- &
sleep 3
PIDS=$(find_pids | tr '\n' ' ' | sed 's/ *$//')
if [ -n "$PIDS" ]; then
  echo "STARTED: yt_oracle_pusher.py pid(s) $PIDS (log $LOG)"
  exit 0
fi
echo "ERROR: yt_oracle_pusher.py failed to start; see $LOG"
exit 1
