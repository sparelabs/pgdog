#!/bin/bash
# M2 fenced-primary routing refusal probe. Always writes verdict.json and exits 0.
set -u
HDIR="$(cd "$(dirname "$0")" && pwd)"
SRC="$(pwd)"
OUT="${PROVE_IT_OUTPUT_DIR:-/tmp/prove-it-out}"; mkdir -p "$OUT"
SEED="${PROVE_IT_TRIAL_SEED:-1}"
LOG="$OUT/trial_1.log"; : > "$LOG"
START_MS=$(date +%s%3N)
RC=0; STAGE=init
WORK=$(mktemp -d /tmp/pi-fence.XXXXXX)
PGDATA="$WORK/pgdata"
finish() {
  [ -f "$PGDATA/postmaster.pid" ] && pg_ctl_bin stop >/dev/null 2>&1
  python3 "$HDIR/classify.py" "$LOG" "$OUT" "$SEED" "$RC" "$STAGE" "$START_MS" || \
    python3 -c 'import json,sys;json.dump({"schema_version":1,"mode":"invariant","early_aborted_on_violation":False,"trials":[{"trial":1,"outcome":"harness_error","seed":int(sys.argv[2])%(1<<64),"duration_ms":0,"summary":"classifier failed"}],"failing_seeds":[],"observed_affected_paths":[],"findings":None,"artifacts":["trial_1.log"]},open(sys.argv[1]+"/verdict.json","w"))' "$OUT" "$SEED"
  chmod -R u+w "$WORK" 2>/dev/null; rm -rf "$WORK" 2>/dev/null
  exit 0
}
trap finish EXIT
PGBIN=$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -V | tail -1)
pg_ctl_bin() { if [ "$(id -u)" = 0 ]; then runuser -u postgres -- "$PGBIN/pg_ctl" -D "$PGDATA" "$@"; else "$PGBIN/pg_ctl" -D "$PGDATA" "$@"; fi; }

# Tamper check: the probe module must not already exist in the SUT.
STAGE=tamper
if grep -q "prove_it_fence_probe" "$SRC/pgdog/src/frontend/client/test/mod.rs" || [ -e "$SRC/pgdog/src/frontend/client/test/prove_it_fence_probe.rs" ]; then
  echo "TAMPER: prove_it_fence_probe already present in SUT" >>"$LOG"; RC=97; exit 0
fi

# Build copy under /tmp (SUT tree untouched). Environment shim: the offline vendor
# may only carry tikv-jemalloc-* 0.7.x (binary allocator only; not used by lib tests).
STAGE=copy
mkdir -p "$WORK/src"
tar -C "$SRC" --exclude=./target --exclude=./.git --exclude=./.prove-it -cf - . | tar -C "$WORK/src" -xf - 2>>"$LOG" || { RC=90; exit 0; }
cp "$HDIR/prove_it_fence_probe.rs" "$WORK/src/pgdog/src/frontend/client/test/"
sed -i 's/^pub(crate) mod auth;/pub(crate) mod auth;\n#[cfg(test)]\nmod prove_it_fence_probe;/' "$WORK/src/pgdog/src/frontend/client/test/mod.rs"
grep -q "mod prove_it_fence_probe;" "$WORK/src/pgdog/src/frontend/client/test/mod.rs" || { echo "injection failed" >>"$LOG"; RC=91; exit 0; }
VEND=$(grep -m1 '^directory' "${CARGO_HOME:-$HOME/.cargo}/config.toml" 2>/dev/null | sed 's/.*"\(.*\)"/\1/')
if [ -n "$VEND" ] && [ -f "$VEND/tikv-jemalloc-ctl/Cargo.toml" ]; then
  V=$(grep -m1 '^version' "$VEND/tikv-jemalloc-ctl/Cargo.toml" | sed 's/.*"\([0-9]*\.[0-9]*\).*/\1/')
  sed -i "s/^tikv-jemallocator = { version = \"[0-9.]*\"/tikv-jemallocator = { version = \"$V\"/; s/^tikv-jemalloc-ctl = { version = \"[0-9.]*\"/tikv-jemalloc-ctl = { version = \"$V\"/" "$WORK/src/pgdog/Cargo.toml"
  echo "shim: tikv-jemalloc* -> $V (vendor)" >>"$LOG"
  (cd "$WORK/src" && cargo metadata --offline --format-version 1 >/dev/null 2>>"$LOG") || { echo "offline metadata refresh failed" >>"$LOG"; RC=89; exit 0; }
fi

# Local PostgreSQL (loopback only).
STAGE=postgres
mkdir -p "$PGDATA"; [ "$(id -u)" = 0 ] && chown -R postgres "$WORK"
if [ "$(id -u)" = 0 ]; then runuser -u postgres -- "$PGBIN/initdb" -D "$PGDATA" -U postgres -A trust >>"$LOG" 2>&1; else "$PGBIN/initdb" -D "$PGDATA" -U postgres -A trust >>"$LOG" 2>&1; fi || { RC=92; exit 0; }
pg_ctl_bin -w -t 60 -l "$WORK/pg.log" -o "-c listen_addresses=127.0.0.1 -p 5432 -k $WORK -c max_connections=400" start >>"$LOG" 2>&1 || { cat "$WORK/pg.log" >>"$LOG" 2>/dev/null; RC=93; exit 0; }
P="$PGBIN/psql -h 127.0.0.1 -p 5432 -U postgres -v ON_ERROR_STOP=1 -q"
{ $P -d postgres -c "CREATE ROLE pgdog LOGIN SUPERUSER PASSWORD 'pgdog'" &&
  $P -d postgres -c "CREATE DATABASE pgdog OWNER pgdog" && $P -d postgres -c "CREATE DATABASE pgdog_b OWNER pgdog" &&
  for d in pgdog pgdog_b; do $P -d $d -c "CREATE TABLE fence_probe(id bigserial primary key, phase text, worker int, payload bigint, ts timestamptz not null default clock_timestamp()); ALTER TABLE fence_probe OWNER TO pgdog" || exit 1; done; } >>"$LOG" 2>&1 || { RC=94; exit 0; }

STAGE=test
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$WORK/target}"
cd "$WORK/src"
PROVE_IT_SEED=$(( SEED % 4294967296 )) timeout "${FENCE_TEST_TIMEOUT:-1500}" \
  cargo test -p pgdog --bin pgdog --offline prove_it_fence_probe -- --nocapture --test-threads=1 >>"$LOG" 2>&1 || RC=$?
cd "$SRC"
exit 0
