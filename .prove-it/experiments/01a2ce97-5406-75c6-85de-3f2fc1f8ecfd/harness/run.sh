#!/bin/sh
set -u
HERE="$(dirname "$0")"
OUT="${PROVE_IT_OUTPUT_DIR:-/tmp/prove-it-output}"
mkdir -p "$OUT" 2>/dev/null || true

WAITING="pgdog/src/backend/pool/waiting.rs"
PROBE="pgdog/src/backend/pool/prove_it_immediate_handoff_probe.rs"
BACKUP="$OUT/.waiting.rs.shell_backup"
HAD_PROBE=0
if [ -f "$PROBE" ]; then
    HAD_PROBE=1
fi
if [ -f "$WAITING" ]; then
    cp "$WAITING" "$BACKUP" 2>/dev/null || true
fi

cleanup() {
    if [ -f "$BACKUP" ]; then
        cp "$BACKUP" "$WAITING" 2>/dev/null || true
        rm -f "$BACKUP" 2>/dev/null || true
    fi
    if [ "$HAD_PROBE" -eq 0 ]; then
        rm -f "$PROBE" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM HUP

python3 "$HERE/run.py"
RC=$?

if [ ! -s "$OUT/verdict.json" ]; then
    python3 - "$OUT" "$RC" <<'PY'
import json, os, sys
out, rc = sys.argv[1], sys.argv[2]
v = {"schema_version":1,"mode":"invariant","early_aborted_on_violation":False,
     "trials":[{"trial":1,"outcome":"harness_error","seed":0,"duration_ms":0,
                "summary":"harness exited with rc=%s without verdict" % rc}],
     "failing_seeds":[],"observed_affected_paths":[],
     "evaluated_assumptions":[{"assumption_id":"ppw-a1","status":"unverified",
                               "evidence":"harness exited without verdict"}],
     "findings":None,"artifacts":[]}
open(os.path.join(out, "verdict.json"), "w").write(json.dumps(v))
PY
fi
exit 0
