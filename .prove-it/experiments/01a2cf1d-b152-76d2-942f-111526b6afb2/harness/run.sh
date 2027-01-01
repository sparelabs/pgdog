#!/bin/sh
# Entrypoint: invoked at repo root. Delegates to run.py; guarantees verdict.json and exit 0.
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${PROVE_IT_OUTPUT_DIR:-/tmp/prove-it-out}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
export PROVE_IT_OUTPUT_DIR="$OUT"
export PROVE_IT_TRIAL_SEED="${PROVE_IT_TRIAL_SEED:-1}"
rm -f "$OUT/verdict.json"

RC=0
timeout 1700 python3 -I "$HERE/run.py" >"$OUT/trial_1.log" 2>&1 || RC=$?
if [ ! -s "$OUT/verdict.json" ]; then
  python3 -I - "$OUT" "$RC" <<'EOF' || true
import json, os, sys
out, rc = sys.argv[1], sys.argv[2]
try:
    seed = int(os.environ.get("PROVE_IT_TRIAL_SEED", "1") or "1") % (1 << 64)
except ValueError:
    seed = 0
tail = ""
try:
    tail = open(os.path.join(out, "trial_1.log"), errors="replace").read()[-600:]
except OSError:
    pass
v = {"schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
     "trials": [{"trial": 1, "outcome": "harness_error", "seed": seed, "duration_ms": 0,
                 "summary": f"m2_fenced_primary_refusal: run.py exited rc={rc} without verdict: {tail}"}],
     "failing_seeds": [], "observed_affected_paths": [], "findings": None,
     "artifacts": ["trial_1.log"],
     "evaluated_assumptions": [
         {"assumption_id": "ppw-a3", "status": "unverified", "evidence": "harness ended before evaluation"},
         {"assumption_id": "prm-a3", "status": "unverified", "evidence": "harness ended before evaluation"}]}
open(os.path.join(out, "verdict.json"), "w").write(json.dumps(v))
EOF
fi
exit 0
