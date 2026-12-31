#!/bin/sh
# Runs at the repo root. Always leaves a verdict.json and exits 0.
set -u
OUT="${PROVE_IT_OUTPUT_DIR:-/tmp/prove-it-output}"
HERE="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
export PROVE_IT_OUTPUT_DIR="$OUT"
rm -f "$OUT/verdict.json"
PID=""
finish() {
  trap - EXIT INT TERM HUP
  if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
    kill -TERM "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
  [ -s "$OUT/verdict.json" ] || python3 "$HERE/run.py" --fallback || true
  exit 0
}
trap finish EXIT INT TERM HUP
python3 "$HERE/run.py" &
PID=$!
wait "$PID" || true
