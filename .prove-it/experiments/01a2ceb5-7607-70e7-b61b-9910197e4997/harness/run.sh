#!/bin/bash
# Prove-it harness: racing waiter drops vs pool wakeups preserve capacity.
# Runs at repo root. Always writes $PROVE_IT_OUTPUT_DIR/verdict.json, exits 0.
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
mkdir -p "$OUT"; OUT="$(cd "$OUT" && pwd)"
SEED_RAW="${PROVE_IT_TRIAL_SEED:-1}"
SEED="$(python3 -c 'import sys
try: print(int(sys.argv[1]) % (1<<64))
except Exception: print(1)' "$SEED_RAW")"
SUT=pgdog/src/backend/pool/waiting.rs
MARK=prove_it_capacity_stress_probe_01a2ceb0
TEST=prove_it_racing_drops_preserve_pool_capacity
LOG="$OUT/trial_1.log"
BK="$(mktemp /tmp/prove_it_waiting_bk_XXXXXX)"
START=$(date +%s%3N)
OUTCOME=harness_error; SUMMARY="harness did not complete"; INJECTED=0

write_verdict() {
  END=$(date +%s%3N)
  python3 - "$OUT" "$OUTCOME" "$SEED" "$((END-START))" "$SUMMARY" <<'PY'
import json, sys
out, outcome, seed, dur, summary = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
v = {"schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
     "trials": [{"trial": 1, "outcome": outcome, "seed": seed, "duration_ms": max(dur, 0), "summary": summary[:1500]}],
     "failing_seeds": [seed] if outcome == "violated" else [],
     "observed_affected_paths": ["pgdog/src/backend/pool/waiting.rs", "pgdog/src/backend/pool/inner.rs"],
     "findings": None, "artifacts": ["trial_1.log"]}
open(f"{out}/verdict.json", "w").write(json.dumps(v))
PY
}
finish() {
  if [ "$INJECTED" = 1 ]; then cp "$BK" "$SUT" 2>/dev/null || true; fi
  rm -f "$BK"
  write_verdict || true
  exit 0
}
trap finish EXIT
trap 'exit 0' INT TERM HUP
: > "$LOG"

if [ ! -f "$SUT" ]; then SUMMARY="$SUT missing"; exit 0; fi
if grep -q "$MARK" "$SUT"; then
  OUTCOME=violated; SUMMARY="INVARIANT VIOLATED: harness marker $MARK already present in SUT (tamper)"; exit 0
fi
# Required API seam: Waiting::new / wait / reclaim-on-drop.
if ! grep -q "impl Drop for Waiting" "$SUT"; then
  OUTCOME=violated; SUMMARY="INVARIANT VIOLATED: Waiting has no Drop impl reclaiming handed-off servers"; exit 0
fi
cp "$SUT" "$BK"; INJECTED=1
cat "$HERE/probe.rs" >> "$SUT"

export PROVE_IT_TRIAL_SEED="$SEED" CARGO_NET_OFFLINE=true
RC=0
timeout 780 cargo test --offline -p pgdog --bin pgdog -- --exact \
  "backend::pool::waiting::$MARK::$TEST" --nocapture --test-threads=1 >"$LOG" 2>&1 || RC=$?

FIRST_ERR="$(grep -m3 -E 'INVARIANT VIOLATED|^error|panicked' "$LOG" | tr '\n' ' ' | cut -c1-600 || true)"
ITERS="$(grep -oE 'PROVE_IT_ITERATIONS=[0-9]+' "$LOG" | tail -1 | cut -d= -f2 || true)"
STATS="$(grep -oE 'PROVE_IT_(BASELINE_CAPACITY|FINAL_CAPACITY|QUEUED_OR_PENDING_DROPS|IMMEDIATE_HANDOFF_DROPS)=[0-9]+' "$LOG" | tr '\n' ' ' || true)"

if [ "$RC" = 124 ] || [ "$RC" = 137 ]; then
  SUMMARY="$TEST: timed out (rc=$RC) $FIRST_ERR"
elif grep -qE 'error\[E[0-9]+\]|could not compile' "$LOG"; then
  SUMMARY="compilation failed: $FIRST_ERR"
elif [ "$RC" = 0 ] && grep -qE 'test result: ok\. [1-9][0-9]* passed' "$LOG" \
     && grep -q "^test backend::pool::waiting::$MARK::$TEST" "$LOG" && [ -n "$ITERS" ] && [ "$ITERS" -ge 100 ]; then
  OUTCOME=held
  SUMMARY="$TEST passed: iterations=$ITERS (>=100) $STATS; conservation created==active+idle+closed held every step, no orphaned waiter/slot, final capacity == baseline"
elif [ "$RC" != 0 ] && grep -q 'INVARIANT VIOLATED' "$LOG" && grep -qE "panicked at .*INVARIANT VIOLATED|^INVARIANT VIOLATED|$TEST.*panicked" "$LOG" && grep -qE "test result: FAILED\. 0 passed; 1 failed" "$LOG"; then
  OUTCOME=violated
  SUMMARY="$TEST FAILED: $FIRST_ERR"
else
  SUMMARY="$TEST: unrecognized result rc=$RC iterations=${ITERS:-none}: $FIRST_ERR $(tail -3 "$LOG" | tr '\n' ' ' | cut -c1-300)"
fi
exit 0
