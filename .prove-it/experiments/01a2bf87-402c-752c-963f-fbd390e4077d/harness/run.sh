#!/bin/sh
# M5 check-in window harness. Runs at the repo root, always writes
# $PROVE_IT_OUTPUT_DIR/verdict.json and exits 0.
set -u

OUT="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
HERE="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
WORK="$(mktemp -d /tmp/prove_it_m5_XXXXXX)"
rm -f "$OUT/verdict.json"
export PROVE_IT_OUTPUT_DIR="$OUT"

# run.py restores the sources and stops PostgreSQL itself; this covers the
# case that it was killed. cp gives restored files a new mtime on purpose:
# cargo must not take the instrumented build for a fresh one.
finish() {
  if [ -d "$WORK/backup" ]; then
    (cd "$WORK/backup" && find . -type f) | while read -r f; do
      cp "$WORK/backup/$f" "$f"
    done
    rm -f pgdog/src/backend/pool/prove_it_m5_window_probe.rs
  fi
  if [ -f "$WORK/pg/data/postmaster.pid" ]; then
    kill -QUIT "$(head -n 1 "$WORK/pg/data/postmaster.pid")" 2>/dev/null || true
  fi
  rm -rf "$WORK"
  if [ ! -s "$OUT/verdict.json" ]; then
    python3 "$HERE/run.py" --fallback || true
  fi
  exit 0
}
trap finish EXIT
trap 'exit 0' INT TERM HUP

python3 "$HERE/run.py" "$WORK" || true
