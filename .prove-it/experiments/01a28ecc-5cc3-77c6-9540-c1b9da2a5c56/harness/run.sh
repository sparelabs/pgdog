#!/bin/bash
# PgDog invariant probe (hypothesis 01a28cce-5adf-752a-87d9-3ace18e76a60,
# requirement pgdog-abandoned-wal-stream-skips-recovery):
#
#   1. Recovery::new must classify a replication (CopyBoth WAL) connection as
#      NOT needing protocol recovery even when the connection is dirty, so
#      check-in runs synchronously inline -- never via a spawned recovery
#      task (the bug mode: recovery commands sent on a dirty WAL stream).
#   2. Check-in of a replication connection must close it immediately:
#      never parked idle, never counted out-of-sync (zero idle walsenders).
#   3. Replication pools enforce effective min() == 0 (prm-a1 sizing half).
#   4. Negative oracles: ordinary pools keep their configured minimum and a
#      dirty non-replication connection still gets the recovery path.
#
# Streamless default servers only: no live PostgreSQL, zero real GCP.
#
# NOTE: the pgdog crate has NO library target; use --bin pgdog, never --lib.
#
# Harness contract: runs at repo root; writes $PROVE_IT_OUTPUT_DIR/verdict.json;
# always exits 0.
set -u

OUT_DIR="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
SEED="${PROVE_IT_TRIAL_SEED:-0}"
mkdir -p "$OUT_DIR"

LOG="$OUT_DIR/trial_1.log"
RECOVERY_FILE="pgdog/src/backend/pool/recovery.rs"
SERVER_FILE="pgdog/src/backend/server.rs"
PROBE_FILE="pgdog/src/backend/pool/prove_it_wal_checkin_probe.rs"
BACKUP_DIR="$(mktemp -d)"
MOD_LINE="mod prove_it_wal_checkin_probe;"
SHIM_MARKER="prove_it_probe_shim"
START_MS=$(date +%s%3N)

cleanup() {
  # Always restore touched SUT files from pristine backups (trap on exit).
  if [ -f "$BACKUP_DIR/recovery.rs" ]; then
    cp "$BACKUP_DIR/recovery.rs" "$RECOVERY_FILE" 2>/dev/null
  fi
  if [ -f "$BACKUP_DIR/server.rs" ]; then
    cp "$BACKUP_DIR/server.rs" "$SERVER_FILE" 2>/dev/null
  fi
  rm -f "$PROBE_FILE" 2>/dev/null
  rm -rf "$BACKUP_DIR" 2>/dev/null
}
trap cleanup EXIT

write_verdict() {
  # $1 outcome, $2 summary -- python3 json guarantees valid JSON.
  python3 - "$OUT_DIR" "$SEED" "$1" "$2" "$START_MS" <<'PY'
import json, os, sys
out, seed, outcome, summary, start = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
try:
    duration_ms = max(0, int(__import__("time").time_ns() // 1000000 - int(start)))
except Exception:
    duration_ms = 0
verdict = {
    "schema_version": 1,
    "mode": "invariant",
    "early_aborted_on_violation": False,
    "trials": [{"trial": 1, "outcome": outcome, "seed": seed,
                "duration_ms": duration_ms, "summary": summary[:900]}],
    "failing_seeds": [seed] if outcome == "violated" else [],
    "observed_affected_paths": [
        "pgdog/src/backend/pool/recovery.rs",
        "pgdog/src/backend/pool/inner.rs",
        "pgdog/src/backend/pool/guard.rs",
        "pgdog/src/backend/server.rs",
    ],
    "findings": None,
    "artifacts": ["trial_1.log"],
}
with open(os.path.join(out, "verdict.json"), "w") as fh:
    json.dump(verdict, fh, indent=2)
PY
}

fail_infra() {
  echo "INFRA: $1" | tee -a "$LOG"
  write_verdict "infra_error" "infra_error: $1"
  exit 0
}

echo "== pgdog abandoned-WAL check-in invariant probe ==" | tee "$LOG"
echo "seed=$SEED" | tee -a "$LOG"
{ rustc --version; cargo --version; } >>"$LOG" 2>&1

# ------------------------------------------------------------ preconditions
for f in "$RECOVERY_FILE" "$SERVER_FILE"; do
  [ -f "$f" ] || fail_infra "precondition missing: $f not found at repo root"
done
# Tamper resistance: if the harness marker already exists in the SUT before
# injection, a bypass is detected.
if grep -q "$MOD_LINE" "$RECOVERY_FILE"; then
  fail_infra "harness marker '$MOD_LINE' already present in $RECOVERY_FILE before injection (bypass detected)"
fi
if grep -q "$SHIM_MARKER" "$SERVER_FILE"; then
  fail_infra "harness shim marker '$SHIM_MARKER' already present in $SERVER_FILE before injection (bypass detected)"
fi
# The invariant gate under test must exist for the probe to be meaningful.
if ! grep -q "!server.replication_mode()" "$RECOVERY_FILE"; then
  fail_infra "invariant seam missing: Recovery::new gate '!server.replication_mode()' not found in $RECOVERY_FILE"
fi

# ------------------------------------------------------ pristine backups
cp "$RECOVERY_FILE" "$BACKUP_DIR/recovery.rs" || fail_infra "backup of $RECOVERY_FILE failed"
cp "$SERVER_FILE" "$BACKUP_DIR/server.rs" || fail_infra "backup of $SERVER_FILE failed"

# ------------------------------------------------------ inject probe module
cat > "$PROBE_FILE" <<'PROBE'
//! TEMPORARY prove-it invariant probe (injected by harness, restored on exit).
//!
//! Requirement: pgdog-abandoned-wal-stream-skips-recovery
//! World model:  pgdog-replication-maintenance-model (assumption prm-a1)
//!
//! All servers are streamless `Server::default()` constructs: no live
//! PostgreSQL backend, zero external calls (zero real GCP boundary).

use std::time::Duration;

use pgdog_config::pooling::ConnectionRecovery;

use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::inner::{Inner, ShouldCreate};
use crate::backend::pool::recovery::Recovery;
use crate::backend::pool::{Address, Config, Pool, PoolConfig};
use crate::net::messages::{BackendKeyData, BackendPid, FrontendPid};

fn probe_pool(replication: bool, min: usize) -> Pool {
    Pool::new(&PoolConfig {
        address: Address::default(),
        config: Config {
            max: 1,
            min,
            replication_mode: replication,
            // Worst case for the bug: recovery must be skipped on replication
            // connections even when the pool is configured to recover.
            connection_recovery: ConnectionRecovery::Recover,
            checkout_timeout: Duration::from_secs(5),
            rollback_timeout: Duration::from_secs(5),
            ..Config::default()
        },
    })
}

/// The `Recovery::new` gate: a replication connection in a dirty state
/// (in-transaction + TransactionError -- worst case for the recovery gate)
/// must be classified as NOT needing recovery, so `recover()` checks in
/// synchronously inline. A mutant that drops `!server.replication_mode()`
/// would mark the connection needed and defer check-in to a spawned
/// recovery task; we would then observe a lingering checkout.
#[test]
fn prove_it_replication_dirty_connection_checks_in_synchronously() {
    let pool = probe_pool(true, 0);

    let mut server = Box::new(crate::backend::server::Server::new_default());
    server.set_replication_mode(true);
    // Drive the `needed` gate inputs: a dirty replication connection.
    server.set_in_transaction(true);
    server.mark_transaction_error();

    let id = server.id();
    let key: BackendKeyData = server.key().clone();

    // Register the checkout through the normal tracking path so the
    // synchronous check-in reaches Inner::maybe_check_in (and its
    // replication close branch) instead of failing as untracked.
    {
        let mut inner = pool.lock();
        inner.online = true;
        inner.taken.take(FrontendPid::new(), id, key);
    }

    // The real gate under test: construct Recovery and run recover().
    Recovery::new(server, pool.clone(), Cleanup::default()).recover();

    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "abandoned WAL stream must check in synchronously; a lingering checkout means a recovery task was spawned instead"
    );
    let inner = pool.lock();
    assert_eq!(
        inner.idle(),
        0,
        "a replication connection must never be parked idle (idle walsender leak)"
    );
    assert_eq!(
        inner.total(),
        0,
        "abandoned replication connection must be closed at check-in, not retained"
    );
    assert_eq!(
        inner.out_of_sync, 0,
        "abandoned WAL check-in must not be reported out-of-sync"
    );
    assert_eq!(
        inner.errors, 0,
        "abandoned WAL check-in must close cleanly without flagging errors"
    );
}

/// prm-a1 sizing half: replication pools enforce effective min() == 0 and
/// never plan new connections on their own, so zero idle walsenders can
/// accumulate regardless of the configured minimum.
#[test]
fn prove_it_replication_pool_enforces_zero_min() {
    for configured_min in [0usize, 1, 3, 7] {
        let inner = Inner {
            config: Config {
                min: configured_min,
                replication_mode: true,
                ..Config::default()
            },
            ..Inner::default()
        };
        assert_eq!(
            inner.min(),
            0,
            "replication pool with configured min={configured_min} must enforce effective min()==0"
        );
        assert!(
            matches!(inner.should_create(), ShouldCreate::No),
            "replication pool with configured min={configured_min} must not plan new connections (zero idle walsenders)"
        );
    }
}

/// Negative oracle: an ordinary non-replication pool must keep its
/// configured minimum -- the replication gate must not over-close.
#[test]
fn prove_it_ordinary_pool_keeps_configured_min() {
    let inner = Inner {
        config: Config {
            min: 3,
            replication_mode: false,
            ..Config::default()
        },
        ..Inner::default()
    };
    assert_eq!(
        inner.min(),
        3,
        "non-replication pool must honor configured min (no over-closing)"
    );
    assert!(
        matches!(inner.should_create(), ShouldCreate::Yes { .. }),
        "non-replication pool below min must plan a new connection"
    );
}

/// Negative oracle for the gate: a dirty NON-replication connection is still
/// classified as needing recovery, so `recover()` takes the spawned-cleanup
/// path and the connection eventually checks back in without errors
/// (the normal protocol-recovery flow must not be broken by the fix).
#[test]
fn prove_it_dirty_ordinary_connection_still_recovers() {
    let pool = probe_pool(false, 0);

    let mut server = Box::new(crate::backend::server::Server::new_default());
    server.set_in_transaction(true);
    server.mark_transaction_error();

    let id = server.id();
    let key: BackendKeyData = server.key().clone();
    {
        let mut inner = pool.lock();
        inner.online = true;
        inner.taken.take(FrontendPid::new(), id, key);
    }

    Recovery::new(server, pool.clone(), Cleanup::default()).recover();

    // A 30s wall-clock wait far exceeds the 5s rollback timeout plus the
    // background cleanup, so this is deterministic without pausing time.
    tokio::time::sleep(Duration::from_secs(30)).await;
    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "ordinary dirty connection must eventually check in via the recovery path"
    );
    assert_eq!(
        st.out_of_sync, 0,
        "ordinary recovery path must not report out-of-sync"
    );
    assert_eq!(
        st.errors, 0,
        "ordinary recovery path must not flag errors"
    );
}
PROBE

# ------------------------------------------------------ inject Server shims
python3 - "$SERVER_FILE" <<'PY' || exit 91
import sys
path = sys.argv[1]
src = open(path).read()
if "prove_it_probe_shim" in src:
    sys.exit("harness defect: shim already present")
anchor = "    impl Server {\n        pub(crate) fn new_error() -> Server {"
if src.count(anchor) != 1:
    sys.exit("harness defect: server.rs shim anchor not unique/found")
# A SIBLING impl Server block at the top level of the cfg(test) test module
# (4-space base indent), inserted immediately BEFORE the existing test impl
# block that contains new_error().
shim_methods = (
    "    // prove_it_probe_shim: streamless test helpers for the WAL check-in invariant probe.\n"
    "    impl Server {\n"
    "        /// prove_it_probe_shim: streamless default test server.\n"
    "        pub(crate) fn new_default() -> Server {\n"
    "            Server::default()\n"
    "        }\n\n"
    "        /// prove_it_probe_shim: flag the server as a replication server.\n"
    "        pub(crate) fn set_replication_mode(&mut self, value: bool) {\n"
    "            self.replication_mode = value;\n"
    "        }\n\n"
    "        /// prove_it_probe_shim: mark the connection as mid-transaction.\n"
    "        pub(crate) fn set_in_transaction(&mut self, value: bool) {\n"
    "            self.in_transaction = value;\n"
    "        }\n\n"
    "        /// prove_it_probe_shim: put the server in a dirty TransactionError state.\n"
    "        pub(crate) fn mark_transaction_error(&mut self) {\n"
    "            self.stats.state(crate::state::State::TransactionError);\n"
    "        }\n"
    "    }\n\n"
)
src = src.replace(anchor, shim_methods + anchor, 1)
open(path, "w").write(src)
PY
if [ $? -ne 0 ]; then
  fail_infra "harness defect: Server shim injection failed"
fi
grep -q "$SHIM_MARKER" "$SERVER_FILE" || fail_infra "harness defect: Server shim did not land in $SERVER_FILE"

# ------------------------------------------------------ declare probe module
python3 - "$RECOVERY_FILE" "$MOD_LINE" <<'PY' || exit 92
import sys
recovery_file, mod_line = sys.argv[1], sys.argv[2]
src = open(recovery_file).read()
if mod_line in src:
    sys.exit("harness defect: mod line already present")
anchor = "mod test {"
if src.count(anchor) != 1:
    sys.exit("harness defect: recovery.rs test module anchor not unique/found")
src = src.replace(anchor, mod_line + "\n\n" + anchor, 1)
open(recovery_file, "w").write(src)
PY
if [ $? -ne 0 ]; then
  fail_infra "harness defect: probe module declaration failed"
fi
# Fail fast if the module declaration did not actually land.
grep -q "$MOD_LINE" "$RECOVERY_FILE" || fail_infra "harness defect: probe module declaration did not land in $RECOVERY_FILE"
[ -f "$PROBE_FILE" ] || fail_infra "harness defect: probe file $PROBE_FILE was not created"

# ------------------------------------------------------ run the probe tests
# The pgdog crate is a single binary target (NO --lib target exists; using
# --lib yields 'error: no library targets found in package pgdog').
# CARGO_INCREMENTAL=0 keeps the debug link step inside the memory budget.
set +e
CARGO_INCREMENTAL=0 timeout 560 cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1 2>&1 | tee -a "$LOG"
RC=${PIPESTATUS[0]}
set -e

# ------------------------------------------------------ classify
python3 - "$OUT_DIR" "$SEED" "$RC" "$LOG" "$START_MS" <<'PY'
import json, os, re, sys, time

out, seed, rc, log_path, start = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], sys.argv[5]
try:
    log = open(log_path, errors="replace").read()
except OSError:
    log = ""

PROBES = [
    "prove_it_replication_dirty_connection_checks_in_synchronously",
    "prove_it_replication_pool_enforces_zero_min",
    "prove_it_ordinary_pool_keeps_configured_min",
    "prove_it_dirty_ordinary_connection_still_recovers",
]

duration_ms = max(0, int(time.time_ns() // 1000000 - int(start)))

if rc in (124, 137):
    outcome = "infra_error"
    summary = "infra_error: timeout/OOM, cargo test exceeded the time budget (rc=%d)" % rc
elif re.search(r"^error\[(E\d+)\]", log, re.M):
    first = [l.strip() for l in log.splitlines() if l.startswith("error")][:3]
    outcome = "infra_error"
    summary = ("compilation failed: " + " | ".join(first)
               + " (compiler diagnostics in harness-injected probe code on the SUT)")
elif re.search(r"^error:", log, re.M) and "test result:" not in log:
    first = [l.strip() for l in log.splitlines() if l.startswith("error")][:3]
    outcome = "infra_error"
    summary = ("cargo/environment error without compiler diagnostics: "
               + " | ".join(first or ["unknown"]))
elif "test result:" not in log:
    outcome = "infra_error"
    summary = "infra_error: no cargo test result line (rc=%d); cargo/env failure, not an invariant violation" % rc
else:
    m = re.search(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored", log)
    if not m:
        outcome = "infra_error"
        summary = "infra_error: unrecognized cargo test output; result line unparseable"
    else:
        passed, failed = int(m.group(2)), int(m.group(3))
        ran = [t for t in PROBES if re.search(r"^test %s \.\.\. " % re.escape(t), log, re.M)]
        failed_tests = [t for t in PROBES if re.search(r"^test %s \.\.\. FAILED$" % re.escape(t), log, re.M)]
        first_err = ""
        lines = log.splitlines()
        for i, l in enumerate(lines):
            if "FAILED" in l or "panicked at" in l:
                seg = [x.strip() for x in lines[i:i + 3] if x.strip()]
                first_err = " | ".join(seg)[:300]
                break
        missing = [t for t in PROBES if t not in ran]
        if passed >= 1 and failed == 0 and rc == 0 and not missing:
            outcome = "held"
            summary = ("abandoned-WAL check-in invariant held: %d/%d probe tests passed "
                       "(dirty replication connection checks in synchronously with zero idle "
                       "walsenders, effective min()==0, ordinary pools unaffected)"
                       % (passed, len(PROBES)))
        elif failed >= 1 and not missing:
            outcome = "violated"
            summary = ("invariant violated: failing test(s): %s; first error: %s"
                       % (", ".join(failed_tests) or "unknown", first_err or "assertion failure"))
        elif passed == 0 and (missing or failed >= 1):
            # zero or partially-missing probe execution is never "held"
            outcome = "violated"
            summary = ("invariant violated: expected probes did not pass/execute "
                       "(missing: %s; failed: %s); first error: %s"
                       % (", ".join(missing) or "none", ", ".join(failed_tests) or "none",
                          first_err or "no probe test executed"))
        else:
            outcome = "infra_error"
            summary = "infra_error: unclassified cargo test outcome: %s (rc=%d)" % (m.group(0), rc)

verdict = {
    "schema_version": 1,
    "mode": "invariant",
    "early_aborted_on_violation": False,
    "trials": [{"trial": 1, "outcome": outcome, "seed": seed,
                "duration_ms": duration_ms, "summary": summary[:900]}],
    "failing_seeds": [seed] if outcome == "violated" else [],
    "observed_affected_paths": [
        "pgdog/src/backend/pool/recovery.rs",
        "pgdog/src/backend/pool/inner.rs",
        "pgdog/src/backend/pool/guard.rs",
        "pgdog/src/backend/server.rs",
    ],
    "findings": None,
    "artifacts": ["trial_1.log"],
}
with open(os.path.join(out, "verdict.json"), "w") as fh:
    json.dump(verdict, fh, indent=2)
print("outcome:", outcome)
print("summary:", summary[:300])
PY

exit 0
