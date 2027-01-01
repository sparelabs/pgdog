#!/bin/bash
# M2 fenced-primary routing refusal probe. Always writes verdict.json and exits 0.
set -u
HDIR="$(cd "$(dirname "$0")" && pwd)"
SRC="$(pwd)"
OUT="${PROVE_IT_OUTPUT_DIR:-/tmp/prove-it-out}"; mkdir -p "$OUT"
LOG="$OUT/trial_1.log"; : > "$LOG"
START_MS=$(date +%s%3N)
SEED=$(python3 -c 'import os;print(int(os.environ.get("PROVE_IT_TRIAL_SEED","1"))%(1<<64))')
PROBE_SEED=$(python3 -c 'import os;print(int(os.environ.get("PROVE_IT_TRIAL_SEED","1"))%(1<<32))')
SMOKE="${PROVE_IT_SMOKE:-0}"
RC=0; STAGE=init; SHIM=0; INJECTED=0
PPW_RC=0; PRM_RC=0; MAIN_RC=0
WORK=$(mktemp -d /tmp/pi-fence.XXXXXX)
PGDATA="$WORK/pgdata"
PGBIN=$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -V | tail -1)
pg_ctl_bin() { if [ "$(id -u)" = 0 ]; then runuser -u postgres -- "$PGBIN/pg_ctl" -D "$PGDATA" "$@"; else "$PGBIN/pg_ctl" -D "$PGDATA" "$@"; fi; }

finish() {
  if [ "$INJECTED" = 1 ]; then
    [ -f "$SRC/pgdog/src/frontend/client/test/mod.rs.bak.pi" ] && cp "$SRC/pgdog/src/frontend/client/test/mod.rs.bak.pi" "$SRC/pgdog/src/frontend/client/test/mod.rs" || true
    rm -f "$SRC/pgdog/src/frontend/client/test/mod.rs.bak.pi" "$SRC/pgdog/src/frontend/client/test/prove_it_fence_probe.rs" || true
  fi
  [ -f "$WORK/pgdog_Cargo.toml.orig" ] && cp "$WORK/pgdog_Cargo.toml.orig" "$SRC/pgdog/Cargo.toml" || true
  [ -f "$WORK/Cargo.lock.orig" ] && cp "$WORK/Cargo.lock.orig" "$SRC/Cargo.lock" || true
  if [ -n "$PGBIN" ]; then
    [ -f "$PGDATA/postmaster.pid" ] && pg_ctl_bin stop >/dev/null 2>&1 || true
  fi
  python3 "$HDIR/classify.py" "$LOG" "$OUT" "$SEED" "$RC" "$STAGE" "$START_MS" "$SMOKE" "$PPW_RC" "$PRM_RC" "$MAIN_RC" || \
    python3 -c 'import json,sys;json.dump({"schema_version":1,"mode":"invariant","early_aborted_on_violation":False,"trials":[{"trial":1,"outcome":"harness_error","seed":int(sys.argv[2])%(1<<64),"duration_ms":0,"summary":"classifier failed"}],"failing_seeds":[],"observed_affected_paths":[],"findings":None,"artifacts":["trial_1.log"]},open(sys.argv[1]+"/verdict.json","w"))' "$OUT" "$SEED"
  chmod -R u+w "$WORK" 2>/dev/null || true
  rm -rf "$WORK" 2>/dev/null || true
  exit 0
}
trap finish EXIT

cp "$SRC/Cargo.lock" "$WORK/Cargo.lock.orig" 2>/dev/null || true
cp "$SRC/pgdog/Cargo.toml" "$WORK/pgdog_Cargo.toml.orig" 2>/dev/null || true

# Tamper check: the probe module must not already exist in the SUT.
STAGE=tamper
if grep -q "prove_it_fence_probe" "$SRC/pgdog/src/frontend/client/test/mod.rs" || [ -e "$SRC/pgdog/src/frontend/client/test/prove_it_fence_probe.rs" ]; then
  echo "INVARIANT VIOLATED: prove_it_fence_probe module pre-exists in SUT (tamper)" >>"$LOG"
  RC=97; exit 0
fi

# Offline vendor shim only if the tree does not resolve against the local vendor.
STAGE=shim
if ! (cd "$SRC" && cargo metadata --offline --format-version 1 >/dev/null 2>>"$LOG"); then
  VEND=$(grep -m1 '^directory' "${CARGO_HOME:-$HOME/.cargo}/config.toml" 2>/dev/null | sed 's/.*"\(.*\)"/\1/')
  [ -n "$VEND" ] || VEND=/opt/prove-it-vendor
  if [ -f "$VEND/tikv-jemalloc-ctl/Cargo.toml" ]; then
    V=$(grep -m1 '^version' "$VEND/tikv-jemalloc-ctl/Cargo.toml" | sed 's/.*"\([0-9]*\.[0-9]*\).*/\1/')
    SHIM=1
    cp "$SRC/pgdog/Cargo.toml" "$WORK/Cargo.toml.bak"
    cp "$SRC/Cargo.lock" "$WORK/Cargo.lock.bak"
    sed -i "s/^tikv-jemallocator = { version = \"[0-9.]*\"/tikv-jemallocator = { version = \"$V\"/; s/^tikv-jemalloc-ctl = { version = \"[0-9.]*\"/tikv-jemalloc-ctl = { version = \"$V\"/" "$SRC/pgdog/Cargo.toml"
    echo "shim: tikv-jemalloc* -> $V (vendor)" >>"$LOG"
    (cd "$SRC" && cargo metadata --offline --format-version 1 >/dev/null 2>>"$LOG") || { echo "offline metadata refresh failed" >>"$LOG"; RC=89; exit 0; }
  else
    echo "cargo metadata failed and vendor not found" >>"$LOG"; RC=89; exit 0
  fi
fi

# Inject the probe module into the SUT in place, restored by the EXIT trap.
STAGE=inject
cp "$SRC/pgdog/src/frontend/client/test/mod.rs" "$SRC/pgdog/src/frontend/client/test/mod.rs.bak.pi" || { RC=90; exit 0; }
cp "$HDIR/prove_it_fence_probe.rs" "$SRC/pgdog/src/frontend/client/test/prove_it_fence_probe.rs" || { RC=90; exit 0; }
INJECTED=1
python3 - "$SRC/pgdog/src/frontend/client/test/mod.rs" <<'PY' || { echo "injection failed" >>"$LOG"; RC=91; exit 0; }
import sys
p=sys.argv[1]
s=open(p).read()
needle="pub(crate) mod auth;"
if needle not in s: sys.exit(1)
if "mod prove_it_fence_probe" in s: sys.exit(1)
s=s.replace(needle, needle+"\n#[cfg(test)]\nmod prove_it_fence_probe;",1)
open(p,"w").write(s)
PY

# Local PostgreSQL (loopback only).
STAGE=postgres
mkdir -p "$PGDATA"; [ "$(id -u)" = 0 ] && chown -R postgres "$WORK"
if [ "$(id -u)" = 0 ]; then runuser -u postgres -- "$PGBIN/initdb" -D "$PGDATA" -U postgres -A trust >>"$LOG" 2>&1; else "$PGBIN/initdb" -D "$PGDATA" -U postgres -A trust >>"$LOG" 2>&1; fi || { RC=92; exit 0; }
pg_ctl_bin -w -t 60 -l "$WORK/pg.log" -o "-c listen_addresses=127.0.0.1 -p 5432 -k $WORK -c max_connections=400 -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10" start >>"$LOG" 2>&1 || { cat "$WORK/pg.log" >>"$LOG" 2>/dev/null; RC=93; exit 0; }
P="$PGBIN/psql -h 127.0.0.1 -p 5432 -U postgres -v ON_ERROR_STOP=1 -q"
{ $P -d postgres -c "CREATE ROLE pgdog LOGIN SUPERUSER PASSWORD 'pgdog'" &&
  $P -d postgres -c "CREATE DATABASE pgdog OWNER pgdog" && $P -d postgres -c "CREATE DATABASE pgdog_b OWNER pgdog" &&
  for d in pgdog pgdog_b; do $P -d $d -c "CREATE TABLE fence_probe(id bigserial primary key, phase text, worker int, payload bigint, ts timestamptz not null default clock_timestamp()); ALTER TABLE fence_probe OWNER TO pgdog" || exit 1; done; } >>"$LOG" 2>&1 || { RC=94; exit 0; }

# Build the injected test binary once, then run the world-model requirement tests
# and the full M2 routing probe.
STAGE=build
echo "=== PROVE_IT_BUILD_START ===" >>"$LOG"
cd "$SRC"
PROVE_IT_SEED="$PROBE_SEED" timeout "${FENCE_BUILD_TIMEOUT:-600}" \
  cargo test -p pgdog --bin pgdog --offline --no-run >>"$LOG" 2>&1 || RC=$?
if [ "$RC" -ne 0 ]; then exit 0; fi

STAGE=test
echo "=== PROVE_IT_PPW_A3_START ===" >>"$LOG"
PROVE_IT_SEED="$PROBE_SEED" timeout "${FENCE_ASSUME_TIMEOUT:-120}" \
  cargo test -p pgdog --bin pgdog --offline test_force_reload_interrupts_first_checkout_in_transaction -- --nocapture --test-threads=1 >>"$LOG" 2>&1 || PPW_RC=$?
if [ "$PPW_RC" -ne 0 ] && grep -qE 'test result: FAILED\.' "$LOG"; then
  echo "INVARIANT VIOLATED: ppw-a3 assertion failed in test_force_reload_interrupts_first_checkout_in_transaction" >>"$LOG"
fi

echo "=== PROVE_IT_PRM_A3_START ===" >>"$LOG"
PROVE_IT_SEED="$PROBE_SEED" timeout "${FENCE_ASSUME_TIMEOUT:-120}" \
  cargo test -p pgdog --bin pgdog --offline test_terminated_walsender_fatal_survives_a_failed_write -- --nocapture --test-threads=1 >>"$LOG" 2>&1 || PRM_RC=$?
if [ "$PRM_RC" -ne 0 ] && grep -qE 'test result: FAILED\.' "$LOG"; then
  echo "INVARIANT VIOLATED: prm-a3 assertion failed in test_terminated_walsender_fatal_survives_a_failed_write" >>"$LOG"
fi

echo "=== PROVE_IT_MAIN_START ===" >>"$LOG"
PROVE_IT_SEED="$PROBE_SEED" timeout "${FENCE_TEST_TIMEOUT:-1600}" \
  cargo test -p pgdog --bin pgdog --offline prove_it_fence_probe -- --nocapture --test-threads=1 >>"$LOG" 2>&1 || MAIN_RC=$?
cd "$SRC"
exit 0
