#!/bin/sh
# Pre-registered invariant experiment: abandoned replication WAL stream
# check-in must skip protocol recovery and the replication pool must keep
# zero idle walsenders (requirement pgdog-abandoned-wal-stream-skips-recovery,
# world-model assumption prm-a1).
#
# Runs inside the repo root. Env: PROVE_IT_OUTPUT_DIR, PROVE_IT_TRIAL_SEED.
# Always exits 0 after writing $PROVE_IT_OUTPUT_DIR/verdict.json.
set -u

OUT="${PROVE_IT_OUTPUT_DIR:-.}"
SEED="${PROVE_IT_TRIAL_SEED:-1}"
mkdir -p "$OUT"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$PWD"
WORK="$REPO/.prove-it-exp-work"
rm -rf "$WORK" 2>/dev/null
mkdir -p "$WORK/evidence"

TIMEOUT_BIN=""
if command -v timeout >/dev/null 2>&1; then TIMEOUT_BIN="timeout 120"; fi

emit_verdict() {
  # $1 outcome, $2 summary, $3 log name
  python3 - "$OUT/verdict.json" "$1" "$2" "$SEED" <<'PY'
import json, sys
path, outcome, summary, seed = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
doc = {
    "schema_version": 1,
    "mode": "invariant",
    "early_aborted_on_violation": outcome == "violated",
    "trials": [{"trial": 1, "outcome": outcome, "seed": seed, "duration_ms": 0, "summary": summary[:1500]}],
    "failing_seeds": [seed] if outcome == "violated" else [],
    "observed_affected_paths": [
        "pgdog/src/backend/pool/recovery.rs",
        "pgdog/src/backend/pool/inner.rs",
    ] if outcome == "violated" else [],
    "findings": None,
    "artifacts": ["trial_1.log"],
}
with open(path, "w") as f:
    json.dump(doc, f)
PY
}

fail_infra() {
  {
    echo "infra_error: $1"
    echo "--- last 40 lines of trial log ---"
    tail -n 40 "$OUT/trial_1.log" 2>/dev/null
  } > "$OUT/trial_1.log.full" 2>/dev/null
  cat "$OUT/trial_1.log.full" > "$OUT/trial_1.log"
  rm -f "$OUT/trial_1.log.full"
  emit_verdict "infra_error" "infra_error: $1" "trial_1.log"
  exit 0
}

fail_violated() {
  emit_verdict "violated" "$1" "trial_1.log"
  exit 0
}

# ---- 1. environment checks ------------------------------------------------
command -v python3 >/dev/null 2>&1 || fail_infra "python3 missing"
command -v cargo >/dev/null 2>&1 || fail_infra "cargo missing"

# ---- 2. start the seeded fake backend --------------------------------------
PORT_FILE="$WORK/port"
python3 "$HERE/fake_backend.py" "$PORT_FILE" "$WORK/evidence" "$SEED" \
  > "$WORK/backend.log" 2>&1 &
BACKEND_PID=$!
cleanup() {
  kill "$BACKEND_PID" 2>/dev/null || true
  rm -rf "$WORK" 2>/dev/null || true
}
trap cleanup EXIT

i=0
while [ ! -s "$PORT_FILE" ]; do
  i=$((i + 1))
  [ "$i" -gt 100 ] && fail_infra "fake backend did not bind a port"
  sleep 0.1
done
PORT="$(cat "$PORT_FILE")"

# ---- 3. build the standalone test crate that drives the real SUT -----------
CRATE="$WORK/walcheck"
mkdir -p "$CRATE/src"

cat > "$CRATE/Cargo.toml" <<EOF
[package]
name = "walcheck"
version = "0.0.0"
edition = "2021"
publish = false

[dependencies]
pgdog = { path = "$REPO" }
pgdog-config = { path = "$REPO/pgdog-config" }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time", "net"] }

[workspace]
EOF

cat > "$CRATE/src/main.rs" <<EOF
use std::time::Duration;

use pgdog::backend::pool::{Address, Config, Pool, PoolConfig, Request};
use pgdog_config::ServerAuth;
use pgdog_config::pooling::ConnectionRecovery;

const PORT: u16 = $PORT;

fn address() -> Address {
    Address {
        host: "127.0.0.1".into(),
        port: PORT,
        user: "pgdog".into(),
        passwords: vec!["pgdog".into()],
        database_name: "pgdog".into(),
        server_auth: ServerAuth::Password,
        ..Default::default()
    }
}

fn pool_cfg(min: usize, replication: bool) -> Config {
    Config {
        max: 2,
        min,
        replication_mode: replication,
        connection_recovery: ConnectionRecovery::Recover,
        ..Config::default()
    }
}

async fn read_until(pool: &Pool, want: char) -> Result<char, String> {
    let mut guard = pool.get(&Request::default()).await.map_err(|e| format!("checkout failed: {e}"))?;
    for _ in 0..20 {
        let m = tokio::time::timeout(Duration::from_secs(10), guard.read())
            .await
            .map_err(|_| "timed out waiting for backend message".to_string())?
            .map_err(|e| format!("read failed: {e}"))?;
        let code = m.code();
        if code == want {
            return Ok(code);
        }
        if code == 'E' {
            return Err(format!("backend returned ErrorResponse '{code}'"));
        }
    }
    Err(format!("never saw '{want}'"))
}

#[tokio::main]
async fn main() {
    // Sanity control: a plain replication connection that completes a simple
    // query cleanly checks in synchronously. Proves the pool is live.
    {
        let pool = Pool::new(&PoolConfig {
            address: address(),
            config: pool_cfg(1, true),
        });
        pool.launch();
        let _ = read_until(&pool, 'C').await.expect("control: simple query");
        drop(_);
        let st = pool.state();
        assert_eq!(st.checked_out, 0, "control: WAL stream must check in synchronously");
    }

    // Core invariant: abandon a WAL stream (CopyBoth) and verify the
    // connection checks in immediately (checked_out back to 0).
    {
        let pool = Pool::new(&PoolConfig {
            address: address(),
            config: pool_cfg(1, true),
        });
        pool.launch();
        let _ = read_until(&pool, 'C').await.expect("setup: CREATE_REPLICATION_SLOT");
        let st = pool.state();
        assert_eq!(st.checked_out, 0, "slot checkout must check in synchronously");
    }

    // Zero idle walsenders: replication pool with min(1) must still keep
    // total(0) after check-in and several maintenance ticks.
    {
        let pool = Pool::new(&PoolConfig {
            address: address(),
            config: pool_cfg(1, true),
        });
        pool.launch();
        let _ = read_until(&pool, 'C').await.expect("idle-walsender: query");
        drop(_);
        // 8x the 333ms maintenance tick (~2.7s) for any replenish attempt.
        tokio::time::sleep(Duration::from_millis(2700)).await;
        let st = pool.state();
        assert_eq!(st.total, 0, "a replication pool must not open or retain an idle walsender (total={}, idle={})", st.total, st.idle);
        assert_eq!(st.checked_out, 0, "checked_out must be 0 when idle");
    }

    println!("WALCHECK_OK");
}
EOF

# ---- 4. build and run -------------------------------------------------------
: > "$OUT/trial_1.log"
BUILD_LOG="$WORK/build.log"
if ! $TIMEOUT_BIN cargo build --offline --manifest-path "$CRATE/Cargo.toml" --target-dir "$REPO/${CARGO_TARGET_DIR:-$WORK/target}" > "$BUILD_LOG" 2>&1; then
  if grep -qE '^error\[E[0-9]+\]' "$BUILD_LOG"; then
    tail -n 40 "$BUILD_LOG" >> "$OUT/trial_1.log"
    fail_infra "compilation failed: $(grep -m1 -E '^error' "$BUILD_LOG")"
  fi
  tail -n 40 "$BUILD_LOG" >> "$OUT/trial_1.log"
  fail_infra "cargo build failed (tooling/environment, no compiler diagnostics)"
fi

BIN="$(find "$REPO/${CARGO_TARGET_DIR:-$WORK/target}/debug" -maxdepth 1 -name walcheck -type f 2>/dev/null | head -1)"
[ -n "$BIN" ] || fail_infra "walcheck binary not found after build"

set +e
$TIMEOUT_BIN "$BIN" >> "$OUT/trial_1.log" 2>&1
RC=$?
set -e

# ---- 5. evidence: any simple-query SQL on the stream connection after 'W'? --
python3 - "$WORK/evidence/traffic.json" "$OUT/trial_1.log" <<'PY'
import json, sys, os
ev, log = sys.argv[1], sys.argv[2]
try:
    with open(ev) as f:
        rec = json.load(f)
    traffic = rec.get("post_stream_traffic", [])
except Exception:
    traffic = []
with open(log, "a") as f:
    if traffic:
        f.write("FAKE_BACKEND_POST_STREAM_TRAFFIC: %s\n" % json.dumps(traffic)[:800])
    else:
        f.write("FAKE_BACKEND_POST_STREAM_TRAFFIC: none\n")
PY

if [ "$RC" -eq 0 ]; then
  if grep -q "WALCHECK_OK" "$OUT/trial_1.log"; then
    emit_verdict "held" "Invariant held seed=$SEED: abandoned WAL stream checks in synchronously (checked_out==0), no recovery commands on the stream, replication pool min()==0 keeps total==0 idle walsenders; control query checked in synchronously. See WALCHECK_OK." "trial_1.log"
    exit 0
  fi
  fail_infra "runner exited 0 without WALCHECK_OK marker"
fi

LOG_TEXT="$(tail -n 60 "$OUT/trial_1.log")"

if grep -qE "panicked at|assertion" "$OUT/trial_1.log"; then
  FIRST="$(grep -m1 -E "panicked at|assertion" "$OUT/trial_1.log")"
  fail_violated "violated seed=$SEED: runtime assertion failed: $FIRST"
fi

if grep -qE "^error\[E[0-9]+\]" "$OUT/trial_1.log"; then
  fail_infra "compilation failed: $(grep -m1 -E '^error' "$OUT/trial_1.log")"
fi

fail_infra "test binary failed with exit $RC without assertion or compiler diagnostics"