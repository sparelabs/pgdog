#!/bin/bash
# Always exits 0 and always writes $PROVE_IT_OUTPUT_DIR/verdict.json.
set -u
HDIR="$(cd "$(dirname "$0")" && pwd)"
OUT="${PROVE_IT_OUTPUT_DIR:-/tmp/prove-it-out}"; mkdir -p "$OUT"
SEED_RAW="${PROVE_IT_TRIAL_SEED:-1}"
SEED=$(python3 -c 'import sys
try: print(int(sys.argv[1]) % (1<<64))
except Exception: print(1)' "$SEED_RAW")
LOG="$OUT/trial_1.log"; : > "$LOG"
START_MS=$(python3 -c 'import time;print(int(time.time()*1000))')
TESTMOD=pgdog/src/backend/pool/lb/test/mod.rs
PROBE=pgdog/src/backend/pool/lb/test/prove_it_fence_m2.rs
OUTCOME=harness_error; SUMMARY="harness did not complete"
BACKUP=""
write_verdict() {
  python3 "$HDIR/verdict.py" "$OUT" "$OUTCOME" "$SEED" "$START_MS" "$SUMMARY" || \
    printf '{"schema_version":1,"mode":"invariant","early_aborted_on_violation":false,"trials":[{"trial":1,"outcome":"harness_error","seed":%s,"duration_ms":0,"summary":"verdict.py failed"}],"failing_seeds":[],"observed_affected_paths":[],"findings":null,"artifacts":["trial_1.log"]}' "$SEED" > "$OUT/verdict.json"
}
cleanup() {
  if [ -n "$BACKUP" ] && [ -f "$BACKUP" ]; then cp "$BACKUP" "$TESTMOD"; rm -f "$BACKUP"; fi
  rm -f "$PROBE"
  write_verdict
  exit 0
}
trap cleanup EXIT

# Tamper resistance: probe module must not pre-exist in SUT.
if [ -e "$PROBE" ] || grep -q "prove_it_fence_m2" "$TESTMOD" 2>/dev/null; then
  OUTCOME=violated; SUMMARY="INVARIANT VIOLATED: harness probe module prove_it_fence_m2 already present in SUT before injection"; exit 0
fi

# --- PostgreSQL on 127.0.0.1:5432 with role pgdog/pgdog and db pgdog ---
PGBIN=$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -V | tail -1)
export PATH="$PGBIN:$PATH"
if ! pg_isready -h 127.0.0.1 -p 5432 -q >>"$LOG" 2>&1; then
  PGD=/tmp/prove-it-m2-pg; rm -rf "$PGD"; mkdir -p "$PGD"
  RUNAS=""
  if [ "$(id -u)" = 0 ]; then id postgres >/dev/null 2>&1 || useradd -r -M postgres >>"$LOG" 2>&1; chown postgres "$PGD"; RUNAS="runuser -u postgres --"; fi
  $RUNAS initdb -D "$PGD/data" -A trust -U postgres >>"$LOG" 2>&1
  $RUNAS pg_ctl -D "$PGD/data" -l "$PGD/pg.log" -w -t 60 -o "-c listen_addresses=127.0.0.1 -c port=5432 -c max_connections=500 -k $PGD" start >>"$LOG" 2>&1
fi
if ! pg_isready -h 127.0.0.1 -p 5432 -q; then SUMMARY="harness_error: could not start/reach PostgreSQL on 127.0.0.1:5432"; exit 0; fi
for S in "CREATE ROLE pgdog LOGIN SUPERUSER PASSWORD 'pgdog'" "CREATE DATABASE pgdog OWNER pgdog"; do
  psql -h 127.0.0.1 -U postgres -d postgres -c "$S" >>"$LOG" 2>&1 || PGPASSWORD=pgdog psql -h 127.0.0.1 -U pgdog -d postgres -c "$S" >>"$LOG" 2>&1 || true
done
if ! PGPASSWORD=pgdog psql -h 127.0.0.1 -U pgdog -d pgdog -tAc 'select 1' >>"$LOG" 2>&1; then SUMMARY="harness_error: pgdog role/db not usable on PostgreSQL"; exit 0; fi

# --- inject probe ---
BACKUP=$(mktemp /tmp/prove-it-m2-mod.XXXXXX); cp "$TESTMOD" "$BACKUP"
cp "$HDIR/prove_it_fence_m2.rs" "$PROBE"
printf '\nmod prove_it_fence_m2;\n' >> "$TESTMOD"

TO="${PROVE_IT_CARGO_TIMEOUT:-1500}"
RC=0
PROVE_IT_SEED="$SEED" PROVE_IT_SESSIONS="${PROVE_IT_SESSIONS:-200}" PROVE_IT_FENCE_WINDOW_SECS="${PROVE_IT_FENCE_WINDOW_SECS:-600}" \
  timeout "$TO" cargo test -p pgdog --bin pgdog --offline -- --exact --nocapture --test-threads=1 \
  backend::pool::lb::test::prove_it_fence_m2::prove_it_fenced_primary_refuses_routing >>"$LOG" 2>&1 || RC=$?

PROBES=$(grep -E '^PROBE ' "$LOG" | tr '\n' ' ' | cut -c1-900 || true)
FIRST_ERR=$(grep -m3 -E 'INVARIANT VIOLATED|^error|panicked' "$LOG" | tr '\n' ' ' | cut -c1-500 || true)
T=prove_it_fenced_primary_refuses_routing
if [ "$RC" = 124 ]; then SUMMARY="harness_error: $T timed out after ${TO}s. $PROBES"
elif grep -qE 'failed to select a version|no matching package|location searched: directory source|no library targets found' "$LOG"; then SUMMARY="harness_error: toolchain/offline vendor resolution failed (not a SUT verdict): $(grep -m2 -E '^error|candidate versions' "$LOG" | tr '\n' ' ' | cut -c1-400)"
elif grep -qE '^error\[E[0-9]+\]|could not compile' "$LOG"; then SUMMARY="harness_error: compilation failed: $FIRST_ERR"
elif [ "$RC" = 0 ] && grep -qE 'test result: ok\. [1-9][0-9]* passed' "$LOG" && grep -q "test .*$T \.\.\. ok" "$LOG" && grep -q PROBE_RESULT_HELD "$LOG"; then
  OUTCOME=held; SUMMARY="$T held. $PROBES"
elif [ "$RC" != 0 ] && grep -q "INVARIANT VIOLATED" "$LOG" && grep -q "test .*$T \.\.\. FAILED" "$LOG"; then
  OUTCOME=violated; SUMMARY="$T: $(grep -m1 -o 'INVARIANT VIOLATED[^\"]*' "$LOG" | cut -c1-400). $PROBES"
else SUMMARY="harness_error: unrecognized result rc=$RC for $T: $FIRST_ERR $(tail -3 "$LOG" | tr '\n' ' ' | cut -c1-300)"
fi
exit 0
