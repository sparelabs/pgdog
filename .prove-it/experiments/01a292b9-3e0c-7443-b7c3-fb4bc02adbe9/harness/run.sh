#!/bin/bash
# PgDog invariant probe (hypothesis 01a28dd6-ef2b-774c-b6bf-bf113af5db90,
# requirement pgdog-abandoned-wal-stream-skips-recovery, world model
# pgdog-replication-maintenance-model assumption prm-a1):
#
#   1. Recovery::new must classify a replication (CopyBoth WAL) connection as
#      NOT needing protocol recovery even when the connection is dirty, so
#      check-in runs synchronously inline -- never via a spawned recovery
#      task (bug mode: recovery commands sent on a dirty WAL stream stall
#      teardown and delay client reconnects).
#   2. Abandoned replication check-in must close the connection immediately:
#      never parked idle, never counted out-of-sync (zero idle walsenders).
#   3. Replication pools enforce effective min() == 0 and never plan new
#      connections (prm-a1 sizing half).
#   4. Negative oracles: ordinary pools keep their configured minimum and
#      ordinary checked-in connections still park idle (no over-closing).
#
# Streamless default-server test constructs only: no live PostgreSQL,
# zero external calls (zero-real-GCP boundary respected).
#
# Prior invalidations addressed:
#   - 01a28ce8: pgdog has NO library target; this harness uses --bin pgdog.
#   - 01a28ecc: E0583 "file not found for module" -- the probe file is created
#     BEFORE the `mod` declaration is injected, and its existence is verified.
#   - 01a28eec: tamperable skip guard -- this harness NEVER skips injection on
#     an existing marker; a pre-existing marker is a bypass and is rejected.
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
INNER_FILE="pgdog/src/backend/pool/inner.rs"
PROBE_FILE="pgdog/src/backend/pool/prove_it_wal_checkin_probe.rs"
SHIM_MARKER="prove_it_probe_shim"
MOD_LINE="mod prove_it_wal_checkin_probe;"
BACKUP_DIR="$(mktemp -d)"
START_MS=$(date +%s%3N)

cleanup() {
  # Always restore touched SUT files from pristine backups (trap on exit).
  if [ -f "$BACKUP_DIR/recovery.rs" ]; then
    cp "$BACKUP_DIR/recovery.rs" "$RECOVERY_FILE" 2>/dev/null
  fi
  if [ -f "$BACKUP_DIR/server.rs" ]; then
    cp "$BACKUP_DIR/server.rs" "$SERVER_FILE" 2>/dev/null
  fi
  if [ -f "$BACKUP_DIR/inner.rs" ]; then
    cp "$BACKUP_DIR/inner.rs" "$INNER_FILE" 2>/dev/null
  fi
  rm -f "$PROBE_FILE" 2>/dev/null
  rm -rf "$BACKUP_DIR" 2>/dev/null
}
trap cleanup EXIT

write_verdict() {
  # $1 outcome, $2 summary -- python3 json.dumps guarantees valid JSON.
  python3 - "$OUT_DIR" "$SEED" "$1" "$2" "$START_MS" <<'PY'
import json, os, sys, time
out, seed, outcome, summary, start = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
try:
    duration_ms = max(0, int(time.time_ns() // 1000000 - int(start)))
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

fail_violated() {
  echo "VIOLATED: $1" | tee -a "$LOG"
  write_verdict "violated" "$1"
  exit 0
}

echo "== pgdog abandoned-WAL check-in invariant probe ==" | tee "$LOG"
echo "seed=$SEED" | tee -a "$LOG"
{ rustc --version; cargo --version; } >>"$LOG" 2>&1

# ------------------------------------------------------------ preconditions
for f in "$RECOVERY_FILE" "$SERVER_FILE" "$INNER_FILE"; do
  [ -f "$f" ] || fail_infra "precondition missing: $f not found at repo root"
done
# Tamper resistance: NEVER skip injection on an existing marker. If the
# harness marker/module already exists in a SUT file before injection, a Fix
# PR may be defining a colliding module name to bypass the probe: reject.
if grep -q "prove_it_wal_checkin_probe" "$RECOVERY_FILE"; then
  fail_violated "invariant violated: harness marker 'prove_it_wal_checkin_probe' already present in $RECOVERY_FILE before injection (bypass detected)"
fi
if [ -e "$PROBE_FILE" ]; then
  fail_violated "invariant violated: probe file $PROBE_FILE already exists before injection (bypass detected)"
fi
if grep -q "$SHIM_MARKER" "$SERVER_FILE"; then
  fail_violated "invariant violated: harness shim marker '$SHIM_MARKER' already present in $SERVER_FILE before injection (bypass detected)"
fi
if grep -q "$SHIM_MARKER" "$INNER_FILE"; then
  fail_violated "invariant violated: harness shim marker '$SHIM_MARKER' already present in $INNER_FILE before injection (bypass detected)"
fi
# The invariant gate under test must exist for the probe to be meaningful.
if ! grep -q "!server.replication_mode()" "$RECOVERY_FILE"; then
  fail_violated "invariant violated: Recovery::new gate '!server.replication_mode()' missing from $RECOVERY_FILE -- abandoned WAL streams would take the recovery path"
fi

# ------------------------------------------------------ pristine backups
cp "$RECOVERY_FILE" "$BACKUP_DIR/recovery.rs" || fail_infra "backup of $RECOVERY_FILE failed"
cp "$SERVER_FILE" "$BACKUP_DIR/server.rs" || fail_infra "backup of $SERVER_FILE failed"
cp "$INNER_FILE" "$BACKUP_DIR/inner.rs" || fail_infra "backup of $INNER_FILE failed"

# -------------------------------------- inject probe module FILE (first!)
cat > "$PROBE_FILE" <<'PROBE'
//! TEMPORARY prove-it invariant probe -- injected by harness/run.sh, restored
//! by trap on exit. Never ship this file.
//!
//! Requirement: pgdog-abandoned-wal-stream-skips-recovery
//! World model:  pgdog-replication-maintenance-model (assumption prm-a1)
//!
//! All servers are streamless `Server::default()` test constructs reached via
//! injected cfg(test) shims: no live PostgreSQL backend, zero external calls
//! (zero-real-GCP boundary respected).

use std::time::Duration;

use pgdog_config::pooling::ConnectionRecovery;
use tokio::time::Instant;

use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::inner::{Inner, ShouldCreate};
use crate::backend::pool::recovery::Recovery;
use crate::backend::pool::{Address, Config, Pool, PoolConfig};
use crate::backend::stats::Counts as BackendCounts;
use crate::net::messages::{BackendKeyData, FrontendPid};

fn probe_pool(replication: bool) -> Pool {
    let pool = Pool::new(&PoolConfig {
        address: Address::default(),
        config: Config {
            max: 1,
            min: 0,
            replication_mode: replication,
            // Worst case for the bug: the pool is configured to run protocol
            // recovery, so a mutant that drops the replication gate would
            // spawn recovery commands on a dirty WAL stream.
            connection_recovery: ConnectionRecovery::Recover,
            checkout_timeout: Duration::from_secs(5),
            rollback_timeout: Duration::from_secs(5),
            ..Config::default()
        },
    });
    pool.launch();
    pool
}

/// The real gate under test. A dirty replication (CopyBoth WAL) connection
/// must be classified as NOT needing protocol recovery, so `recover()`
/// checks in synchronously inline -- never via a spawned recovery task
/// (the bug mode: recovery commands sent on a dirty WAL stream stall
/// teardown and delay client reconnects).
#[tokio::test]
async fn prove_it_replication_dirty_connection_checks_in_synchronously() {
    let pool = probe_pool(true);

    let mut server = Box::new(crate::backend::server::Server::prove_it_shim_server());
    server.set_replication_mode(true);
    // Drive the `needed` gate inputs to their worst case: mid-transaction.
    server.set_in_transaction(true);

    let id = server.id();
    let key: BackendKeyData = server.key().clone();

    // Register the checkout through the normal tracking path so the
    // synchronous check-in reaches Inner::maybe_check_in (and its
    // replication-close branch) instead of failing as untracked.
    {
        let mut inner = pool.lock();
        inner.online = true;
        inner.prove_it_track_checkout(FrontendPid::new(), id, key);
    }

    // The gate under test: construct Recovery and run recover().
    Recovery::new(server, pool.clone(), Cleanup::default()).recover();

    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "abandoned WAL stream must check in synchronously; a lingering checkout means a recovery task was spawned instead"
    );
    assert_eq!(
        st.idle, 0,
        "a replication connection must never be parked idle (idle walsender leak, prm-a1)"
    );
    assert_eq!(
        st.total, 0,
        "abandoned replication connection must be closed at check-in, not retained"
    );
    assert_eq!(
        st.out_of_sync, 0,
        "abandoned WAL check-in must not be reported out-of-sync"
    );
    assert_eq!(
        st.errors, 0,
        "abandoned WAL check-in must close cleanly without flagging errors"
    );
}

/// prm-a1 sizing half: replication pools enforce effective min() == 0 and
/// never plan new connections on their own, so zero idle walsenders can
/// accumulate regardless of the configured minimum.
#[test]
fn prove_it_replication_pool_enforces_zero_min() {
    for configured_min in [0usize, 1, 3, 7] {
        let mut inner = Inner::default();
        let min = configured_min;
        inner.prove_it_mutate(|inner| {
            inner.config.min = min;
            inner.config.replication_mode = true;
            // Online, unpaused, below max: maintenance is ON, so the only
            // thing keeping should_create() at No is the zero effective min.
            inner.online = true;
        });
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
    let mut inner = Inner::default();
    inner.prove_it_mutate(|inner| {
        inner.config.min = 3;
        inner.config.max = 5;
        inner.config.replication_mode = false;
        inner.online = true;
    });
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

/// Negative oracle for the check-in branch: a checked-in NON-replication
/// connection is still parked idle for reuse (the replication close branch
/// must not over-trigger and starve ordinary pools).
#[tokio::test]
async fn prove_it_ordinary_connection_still_parks_idle() {
    let pool = probe_pool(false);
    let server = Box::new(crate::backend::server::Server::prove_it_shim_server());

    let id = server.id();
    let key: BackendKeyData = server.key().clone();
    {
        let mut inner = pool.lock();
        inner.online = true;
        inner.prove_it_track_checkout(FrontendPid::new(), id, key);
    }

    let result = pool
        .lock()
        .maybe_check_in(server, Instant::now(), BackendCounts::default(), false)
        .expect("check-in should succeed");
    assert!(!result.server_error, "clean check-in must not flag errors");
    let inner = pool.lock();
    assert_eq!(
        inner.idle(),
        1,
        "ordinary connection must be parked idle for reuse"
    );
    assert_eq!(inner.total(), 1);
    assert_eq!(inner.out_of_sync, 0);
    assert_eq!(inner.errors, 0);
}
PROBE

[ -f "$PROBE_FILE" ] || fail_infra "harness defect: probe file $PROBE_FILE was not created"

# ------------------------------------------------------ inject Server shims
python3 - "$SERVER_FILE" <<'PY'
import sys
path = sys.argv[1]
src = open(path).read()
if "prove_it_probe_shim" in src:
    sys.exit("harness defect: shim marker already present")
anchor = "        pub(crate) fn new_error() -> Server {"
if src.count(anchor) != 1:
    sys.exit("harness defect: server.rs shim anchor not unique/found")
# Sibling methods inside the existing cfg(test) `impl Server` block (which
# already defines new_error()). Streamless helpers for the invariant probe.
shim_methods = (
    "        /// prove_it_probe_shim: streamless default test server for the\n"
    "        /// abandoned-WAL check-in invariant probe.\n"
    "        pub(crate) fn prove_it_shim_server() -> Server {\n"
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
)
src = src.replace(anchor, shim_methods + anchor, 1)
open(path, "w").write(src)
PY
if [ $? -ne 0 ]; then
  fail_infra "harness defect: Server shim injection failed"
fi
grep -q "$SHIM_MARKER" "$SERVER_FILE" || fail_infra "harness defect: Server shim did not land in $SERVER_FILE"

# -------------------------------------- inject Inner checkout-tracking shim
# `Inner::taken` is a private field; the probe lives in a sibling module and
# cannot reach it. Add a cfg(test)-module shim method on Inner inside
# inner.rs's own test module so the probe can register a tracked checkout
# exactly the way Inner::take does.
python3 - "$INNER_FILE" <<'INNERPY'
import sys
path = sys.argv[1]
src = open(path).read()
if "prove_it_probe_shim" in src:
    sys.exit("harness defect: inner.rs shim marker already present")
anchor = "    #[test]\n    fn test_default_state() {"
if src.count(anchor) != 1:
    sys.exit("harness defect: inner.rs test anchor not unique/found")
shim = (
    "    // prove_it_probe_shim: sibling-module checkout tracking for the\n"
    "    // abandoned-WAL check-in invariant probe (mirrors Inner::take).\n"
    "    impl Inner {\n"
    "        pub(crate) fn prove_it_track_checkout(&mut self, frontend: FrontendPid, backend: BackendPid, key: BackendKeyData) {\n"
    "            self.taken.take(frontend, backend, key);\n"
    "        }\n\n"
    "        pub(crate) fn prove_it_mutate(&mut self, f: impl FnOnce(&mut Inner)) {\n"
    "            f(self);\n"
    "        }\n"
    "    }\n\n"
)
src = src.replace(anchor, shim + anchor, 1)
open(path, "w").write(src)
INNERPY
if [ $? -ne 0 ]; then
  fail_infra "harness defect: Inner shim injection failed"
fi
grep -q "$SHIM_MARKER" "$INNER_FILE" || fail_infra "harness defect: Inner shim did not land in $INNER_FILE"

# -------------------------------------- declare probe module IN recovery.rs
python3 - "$RECOVERY_FILE" "$MOD_LINE" <<'PY'
import sys
recovery_file, mod_line = sys.argv[1], sys.argv[2]
src = open(recovery_file).read()
if mod_line in src:
    sys.exit("harness defect: mod line already present")
anchor = "#[cfg(test)]\nmod test {"
if src.count(anchor) != 1:
    sys.exit("harness defect: recovery.rs test module anchor not unique/found")
# recovery.rs is a FILE module (pgdog/src/backend/pool/recovery.rs), so a
# file-sibling `mod prove_it_wal_checkin_probe;` resolves to
# pool/recovery/prove_it_wal_checkin_probe.rs (E0583). Use an explicit
# #[path] on a declaration (not inline braces, where #[path] is ignored).
decl = ("#[cfg(test)]\n"
        "#[path = \"prove_it_wal_checkin_probe.rs\"]\n"
        "mod prove_it_wal_checkin_probe;\n\n")
# Insert the probe module declaration immediately BEFORE the test block's
# #[cfg(test)] attribute line.
idx = src.rfind(anchor)
if idx == -1:
    sys.exit("harness defect: test module anchor not found")
src = src[:idx] + decl + src[idx:]
open(recovery_file, "w").write(src)
PY
if [ $? -ne 0 ]; then
  fail_infra "harness defect: probe module declaration failed"
fi
grep -q "$MOD_LINE" "$RECOVERY_FILE" || fail_infra "harness defect: probe module declaration did not land in $RECOVERY_FILE"

# ------------------------------------------------------ run the probe tests
# The pgdog crate is a single binary target (NO --lib target exists; using
# --lib yields 'error: no library targets found in package pgdog').
# CARGO_INCREMENTAL=0 keeps the debug link step inside the memory budget.
set +e
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=1 timeout 560 cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1 2>&1 | tee -a "$LOG"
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
    "prove_it_ordinary_connection_still_parks_idle",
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
        ran = [t for t in PROBES if re.search(r"^test \S*%s \.\.\. " % re.escape(t), log, re.M)]
        failed_tests = [t for t in PROBES if re.search(r"^test \S*%s \.\.\. FAILED$" % re.escape(t), log, re.M)]
        first_err = ""
        lines = log.splitlines()
        for i, l in enumerate(lines):
            if "panicked at" in l:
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
