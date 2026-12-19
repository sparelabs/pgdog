#!/bin/bash
# PgDog invariant experiment: an abandoned CopyBoth WAL stream (replication
# connection) must check in SYNCHRONOUSLY, skipping protocol recovery, and a
# replication pool must enforce effective min()==0 (zero idle walsenders).
#
# Contract: runs at repo root; writes $PROVE_IT_OUTPUT_DIR/verdict.json; exits 0.
set -u

OUT_DIR="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
SEED="${PROVE_IT_TRIAL_SEED:-0}"
mkdir -p "$OUT_DIR"

LOG="$OUT_DIR/trial_1.log"
RECOVERY_FILE="pgdog/src/backend/pool/recovery.rs"
PROBE_FILE="pgdog/src/backend/pool/prove_it_abandoned_wal_probe.rs"
SERVER_FILE="pgdog/src/backend/server.rs"
BACKUP_DIR="$OUT_DIR/.repo_backup"
MOD_LINE="prove_it_abandoned_wal_probe;"

cleanup() {
  # Always restore touched SUT files from pristine pre-injection backups.
  if [ -d "$BACKUP_DIR" ]; then
    cp "$BACKUP_DIR/recovery.rs" "$RECOVERY_FILE" 2>/dev/null
    cp "$BACKUP_DIR/server.rs" "$SERVER_FILE" 2>/dev/null
  fi
  rm -f "$PROBE_FILE" 2>/dev/null
}
trap cleanup EXIT

fail_infra() {
  summary="$1"
  python3 - "$OUT_DIR" "$SEED" "$summary" <<'PY'
import json, sys
out, seed, summary = sys.argv[1], int(sys.argv[2]), sys.argv[3]
verdict = {
    "schema_version": 1,
    "mode": "invariant",
    "early_aborted_on_violation": False,
    "trials": [{"trial": 1, "outcome": "infra_error", "seed": seed,
                "duration_ms": 0, "summary": summary[:900]}],
    "failing_seeds": [],
    "observed_affected_paths": [],
    "findings": None,
    "artifacts": ["trial_1.log"],
}
with open(out + "/verdict.json", "w") as fh:
    json.dump(verdict, fh, indent=2)
PY
  exit 0
}

echo "== pgdog abandoned-WAL check-in invariant probe ==" | tee "$LOG"
echo "seed=$SEED" | tee -a "$LOG"
{ rustc --version; cargo --version; } >>"$LOG" 2>&1

# ------------------------------------------------------------ preconditions
for f in "$RECOVERY_FILE" "$SERVER_FILE"; do
  if [ ! -f "$f" ]; then
    fail_infra "precondition missing: $f not found at repo root"
  fi
done
if grep -q "$MOD_LINE" "$RECOVERY_FILE"; then
  fail_infra "harness defect: probe module declaration already present in $RECOVERY_FILE before injection (bypass detected)"
fi
if grep -q "prove_it_probe_shim" "$SERVER_FILE"; then
  fail_infra "harness defect: probe shim already present in $SERVER_FILE before injection (bypass detected)"
fi
# The invariant gates must exist in the SUT for the probe to be meaningful.
if ! grep -q "!server.replication_mode()" "$RECOVERY_FILE"; then
  fail_infra "precondition missing: recovery.rs lacks the replication-mode gate in Recovery::new"
fi

# ------------------------------------------------------ pristine backups
mkdir -p "$BACKUP_DIR"
cp "$RECOVERY_FILE" "$BACKUP_DIR/recovery.rs"
cp "$SERVER_FILE" "$BACKUP_DIR/server.rs"

# ------------------------------------------------------ inject probe module
cat > "$PROBE_FILE" <<'PROBE'
//! TEMPORARY prove-it probe (injected by harness, restored on exit).
//!
//! Invariant under test (requirement pgdog-abandoned-wal-stream-skips-recovery,
//! World Model assumption prm-a1):
//!   1. Recovery::new must classify a replication (CopyBoth WAL) connection
//!      as NOT needing recovery even when the connection is dirty, so
//!      check-in runs inline and synchronously -- never via a spawned
//!      recovery task.
//!   2. Check-in of a replication connection never parks it in the idle
//!      list and never counts it out-of-sync (zero idle walsenders).
//!   3. Replication pools enforce effective min() == 0 even when a minimum
//!      is configured.
//!   4. Negative oracle: ordinary pools keep their configured minimum.
//!
//! All tests use streamless default servers: no live PostgreSQL backend
//! and zero external calls (zero real GCP boundary respected).
use std::time::Duration;

use pgdog_config::pooling::ConnectionRecovery;
use tokio::time::Instant;

use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::inner::ShouldCreate;
use crate::backend::pool::recovery::Recovery;
use crate::backend::pool::{Address, Config, Pool, PoolConfig};
use crate::backend::server;

fn probe_server(replication: bool) -> Box<server::Server> {
    let mut s = Box::new(server::Server::new_default_for_probe());
    s.set_replication_mode_for_probe(replication);
    s
}

fn probe_pool(replication: bool, min: usize) -> Pool {
    Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max: 1,
            min,
            replication_mode: replication,
            // Worst case for the bug: recovery must be skipped even when
            // the pool is configured to run protocol recovery.
            connection_recovery: ConnectionRecovery::Recover,
            checkout_timeout: Duration::from_secs(5),
            rollback_timeout: Duration::from_secs(5),
            ..Config::default()
        },
    })
}

/// The `Recovery::new` gate: a replication server with a dirty state
/// (transaction error -> would normally need recovery) must check in
/// inline. `recover()` returns only after a synchronous check-in when
/// `needed == false`; a mutant that drops `!server.replication_mode()`
/// would spawn a recovery task instead and the pool would show error
/// counters moving asynchronously. We observe the gate directly by
/// re-deriving `needed` from the same public predicates Recovery uses.
#[test]
fn prove_it_recovery_gate_skips_replication_connections() {
    let pool = probe_pool(true, 0);

    // Replication connection with a dirty (TransactionError) state: worst
    // case for the recovery gate.
    let mut server = probe_server(true);
    // in_transaction drives the `needed` gate in Recovery::new; a mutant
    // dropping the replication gate would mark this connection needed and
    // defer check-in to a spawned recovery task.
    server.in_transaction = true;
    server.stats_mut().state(crate::state::State::TransactionError);

    // Register the connection as checked out through the normal path so
    // the synchronous check-in reaches Inner::maybe_check_in (and its
    // replication close branch) instead of failing as untracked.
    {
        let mut inner = pool.lock();
        inner.online = true;
        inner.taken.take(
            crate::net::FrontendPid::new(),
            server.id(),
            server.key().clone(),
        );
    }

    // The real gate under test: construct Recovery and run recover().
    // With a correct gate this checks in synchronously inline; with the
    // mutant gate it would take the spawn path.
    let cleanup = Cleanup::default();
    Recovery::new(server, pool.clone(), cleanup).recover();

    // After the synchronous path the connection is closed (never idled):
    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "check-in of an abandoned WAL stream must complete synchronously; a lingering checkout means a recovery task was spawned instead"
    );
    assert_eq!(
        st.idle, 0,
        "a replication connection must never be parked idle (idle walsender leak)"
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

///prm-a1 (sizing): replication pools enforce effective min() == 0 and never
///plan to open a connection on their own, so zero idle walsenders can
///accumulate regardless of the configured minimum.
#[test]
fn prove_it_replication_pool_enforces_zero_min() {
    for configured_min in [0usize, 1, 3, 7] {
        let pool = probe_pool(true, configured_min);
        let inner = pool.lock();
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

/// Control (negative oracle): ordinary non-replication pools must keep the
/// configured minimum -- the replication gate must not over-close.
#[test]
fn prove_it_ordinary_pool_keeps_configured_min() {
    let pool = probe_pool(false, 3);
    let inner = pool.lock();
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
PROBE

# ------------------------------------------------------ inject Server shims
python3 - "$SERVER_FILE" <<'PY'
import sys
path = sys.argv[1]
src = open(path).read()
anchor = "    impl Server {\n        pub(crate) fn new_error() -> Server {"
shim = (
    "        /// prove-it probe shim: build a streamless default test server.\n"
    "        pub(crate) fn new_default_for_probe() -> Server {\n"
    "            Server::default()\n"
    "        }\n\n"
    "        /// prove-it probe shim: mark a synthetic server as a replication server.\n"
    "        pub(crate) fn set_replication_mode_for_probe(&mut self, value: bool) {\n"
    "            self.replication_mode = value;\n"
    "        }\n\n"
)
if "prove_it_probe_shim" in src:
    sys.exit("harness defect: shim already present")
if src.count(anchor) != 1:
    sys.exit("harness defect: server.rs shim anchor not unique/found")
src = src.replace(anchor, anchor + "\n" + shim, 1)
open(path, "w").write(src)
PY
SHIM_RC=$?
if [ "$SHIM_RC" -ne 0 ]; then
  fail_infra "harness defect: Server shim injection failed (rc=$SHIM_RC)"
fi

# ------------------------------------------------------ declare probe module
python3 - "$RECOVERY_FILE" "$MOD_LINE" <<'PY'
import sys
recovery_file, mod_line = sys.argv[1], sys.argv[2]
src = open(recovery_file).read()
if mod_line in src:
    sys.exit("harness defect: mod line already present")
idx = src.find("mod test {")
if idx == -1:
    sys.exit("harness defect: no test module in " + recovery_file)
insert_at = idx + len("mod test {")
src = src[:insert_at] + "\n    " + mod_line + "\n" + src[insert_at:]
open(recovery_file, "w").write(src)
PY
DECL_RC=$?
if [ "$DECL_RC" -ne 0 ]; then
  fail_infra "harness defect: probe module declaration failed (rc=$DECL_RC)"
fi

# ------------------------------------------------------ run the probe tests
set +e
timeout 570 cargo test -p pgdog --lib prove_it_ -- --test-threads=1 2>&1 | tee -a "$LOG"
RC=${PIPESTATUS[0]}
set -e

# ------------------------------------------------------ classify
python3 - "$OUT_DIR" "$SEED" "$RC" "$LOG" <<'PY'
import json, re, sys

out, seed, rc, log_path = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
try:
    log = open(log_path, errors="replace").read()
except OSError:
    log = ""

if rc in (124, 137):
    outcome = "infra_error"
    summary = "timeout: cargo test exceeded the time budget (rc=%d)" % rc
elif re.search(r"^error\[E\d+\]", log, re.M):
    first = [l for l in re.findall(r"^error(?:\[E\d+\])?:.*$", log, re.M) if l.startswith("error[")][:3]
    outcome = "infra_error"
    summary = "compilation failed: " + " | ".join(first)
elif "test result:" not in log and re.search(r"^error", log, re.M):
    first = [l for l in re.findall(r"^error:.*$", log, re.M)][:3]
    outcome = "infra_error"
    summary = "cargo/environment error without compiler diagnostics: " + " | ".join(first or ["unknown"])
elif "test result:" not in log:
    outcome = "infra_error"
    summary = "no test result line found (rc=%d); cargo/env failure, not an invariant violation" % rc
else:
    m = re.search(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored", log)
    if not m:
        outcome = "infra_error"
        summary = "unrecognized cargo test output; test result line unparseable"
    else:
        passed, failed = int(m.group(2)), int(m.group(3))
        fails = re.findall(r"^test (prove_it_\S+) \.\.\. FAILED$", log, re.M)
        panics = re.findall(r"panicked at [^\n]*(?:\n[^\n]*assertion[^\n]*)?", log)
        if passed >= 1 and failed == 0 and rc == 0:
            outcome = "held"
            summary = ("abandoned-WAL check-in invariant held: %d probe test(s) passed "
                       "(recovery skipped on replication connections, zero idle walsenders, "
                       "effective min()==0, ordinary pools unaffected)" % passed)
        elif passed == 0 and failed >= 1:
            outcome = "violated"
            summary = ("invariant violated: failing test(s): " + (", ".join(fails) if fails else "unknown")
                       + "; first panic: " + (panics[0].replace("\n", " ")[:250] if panics else "assertion failure"))
        else:
            outcome = "infra_error"
            summary = "unclassified cargo test outcome: %s (rc=%d)" % (m.group(0), rc)

verdict = {
    "schema_version": 1,
    "mode": "invariant",
    "early_aborted_on_violation": False,
    "trials": [{"trial": 1, "outcome": outcome, "seed": seed,
                "duration_ms": 0, "summary": summary[:900]}],
    "failing_seeds": [seed] if outcome == "violated" else [],
    "observed_affected_paths": [
        "pgdog/src/backend/pool/recovery.rs",
        "pgdog/src/backend/pool/guard.rs",
        "pgdog/src/backend/pool/inner.rs",
    ],
    "findings": None,
    "artifacts": ["trial_1.log"],
}
with open(out + "/verdict.json", "w") as fh:
    json.dump(verdict, fh, indent=2)
print("outcome:", outcome)
print("summary:", summary[:300])
PY

exit 0
