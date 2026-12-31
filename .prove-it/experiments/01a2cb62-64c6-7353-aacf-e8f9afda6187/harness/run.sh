#!/bin/sh
# Prove-it harness for hypothesis 01a2c961-ff49-73da-a897-31cdd86525ab.
# Runs at the repo root, always writes $PROVE_IT_OUTPUT_DIR/verdict.json,
# and always exits 0.
set -u

OUT="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
HERE="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
WORK="$(mktemp -d /tmp/prove_it_conservation_XXXXXX)"
rm -f "$OUT/verdict.json"
export PROVE_IT_OUTPUT_DIR="$OUT"

# run.py restores sources itself; this trap also restores them if run.py is
# killed, and writes a fallback verdict if no verdict exists.
finish() {
  if [ -d "$WORK/backup" ]; then
    (cd "$WORK/backup" && find . -type f) | while IFS= read -r f; do
      cp "$WORK/backup/$f" "$f" 2>/dev/null || true
    done
  fi
  rm -f pgdog/src/backend/pool/prove_it_conservation_probe.rs 2>/dev/null || true
  rm -rf "$WORK" 2>/dev/null || true
  if [ ! -s "$OUT/verdict.json" ]; then
    python3 "$HERE/run.py" --fallback || true
  fi
  exit 0
}
trap finish EXIT
trap 'exit 0' INT TERM HUP

python3 "$HERE/run.py" "$WORK" || true
