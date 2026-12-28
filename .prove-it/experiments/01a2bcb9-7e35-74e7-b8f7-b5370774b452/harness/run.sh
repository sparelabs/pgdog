#!/bin/sh
# Proof-of-It M3 matrix / negative-control invariant harness for hypothesis
# 01a2bc70-bd99-7637-ade9-864f5301341f.
# Runs at repo root; reads PROVE_IT_OUTPUT_DIR and PROVE_IT_TRIAL_SEED;
# always writes $PROVE_IT_OUTPUT_DIR/verdict.json and exits 0.
set -u

OUT="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
SEED="${PROVE_IT_TRIAL_SEED:-0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$OUT"

cleanup() {
  if [ -f "$OUT/.m3_matrix_injected" ]; then
    if [ -f "$OUT/.orig_recovery.rs" ]; then
      cp "$OUT/.orig_recovery.rs" "pgdog/src/backend/pool/recovery.rs" 2>/dev/null || true
    fi
    rm -f "pgdog/src/backend/pool/prove_it_m3_matrix_probe.rs" 2>/dev/null || true
    rm -f "$OUT/.m3_matrix_injected" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

python3 "$HERE/run.py" "$OUT" "$SEED" || true

if [ ! -f "$OUT/verdict.json" ]; then
  python3 - "$OUT" "$SEED" <<'PY' || true
import json, sys
out = sys.argv[1]
try:
    seed = int(sys.argv[2]) % (1 << 64)
except Exception:
    seed = 0
doc = {
    "schema_version": 1,
    "mode": "invariant",
    "early_aborted_on_violation": False,
    "trials": [{"trial": 1, "outcome": "infra_error", "seed": seed,
                "duration_ms": 0,
                "summary": "harness process failed before writing verdict.json"}],
    "failing_seeds": [],
    "observed_affected_paths": ["pgdog/src/backend/pool/recovery.rs"],
    "findings": None,
    "artifacts": [],
}
with open(out + "/verdict.json", "w") as f:
    json.dump(doc, f, indent=2)
PY
fi

cleanup
exit 0
