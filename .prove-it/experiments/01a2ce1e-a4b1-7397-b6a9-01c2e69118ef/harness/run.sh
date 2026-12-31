#!/bin/sh
# prove-it harness (M1.2 conservation oracle). Runs at repo root; always exits 0.
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
mkdir -p "$OUT"
export PROVE_IT_OUTPUT_DIR="$(cd "$OUT" && pwd)"
MODRS=pgdog/src/backend/pool/mod.rs
BAK="$(mktemp /tmp/prove_it_m12_modrs.XXXXXX)"
cp "$MODRS" "$BAK" 2>/dev/null || true
PRE_PROBE=0
[ -e pgdog/src/backend/pool/prove_it_m12_probe.rs ] && PRE_PROBE=1
finish() {
  [ -s "$BAK" ] && cp "$BAK" "$MODRS" 2>/dev/null
  [ "$PRE_PROBE" = 0 ] && rm -f pgdog/src/backend/pool/prove_it_m12_probe.rs
  rm -f "$BAK"
  if [ ! -s "$PROVE_IT_OUTPUT_DIR/verdict.json" ]; then
    python3 -I "$HERE/run.py" --fallback || true
  fi
  exit 0
}
trap finish EXIT
trap 'exit 0' INT TERM HUP
python3 -I "$HERE/run.py" || true
