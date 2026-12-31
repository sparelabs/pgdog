#!/bin/sh
set -u
HERE="$(dirname "$0")"
OUT="${PROVE_IT_OUTPUT_DIR:-/tmp/prove-it-output}"
mkdir -p "$OUT" 2>/dev/null || true
BACKUP="$OUT/.waiting.rs.prove_it_backup"
if [ -f "pgdog/src/backend/pool/waiting.rs" ]; then
    cp "pgdog/src/backend/pool/waiting.rs" "$BACKUP" 2>/dev/null || true
fi
cleanup() {
    if [ -f "$BACKUP" ]; then
        cp "$BACKUP" "pgdog/src/backend/pool/waiting.rs" 2>/dev/null || true
        rm -f "$BACKUP" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM HUP
python3 "$HERE/run.py"
cleanup
exit 0
