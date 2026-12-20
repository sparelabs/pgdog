#!/bin/bash
# PgDog invariant experiment (hypothesis 01a28f09-41fa-7248-ab56-fe0ae95b7f4a,
# requirement pgdog-abandoned-wal-stream-skips-recovery, World Model
# pgdog-replication-maintenance-model / assumption prm-a1):
#
#   An abandoned CopyBoth WAL stream must check in SYNCHRONOUSLY, skipping
#   protocol recovery, closing immediately (never parked idle, never deferred
#   to a spawned recovery task), and a replication pool must enforce
#   effective min() == 0 (zero idle walsenders) while ordinary pools keep
#   their configured minimum.
#
# Contract: runs at repo root (cwd); env PROVE_IT_OUTPUT_DIR and
# PROVE_IT_TRIAL_SEED; writes $PROVE_IT_OUTPUT_DIR/verdict.json; always exits 0.
set -u

OUT_DIR="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
SEED="${PROVE_IT_TRIAL_SEED:-0}"
mkdir -p "$OUT_DIR"

LOG="$OUT_DIR/trial_1.log"
RECOVERY_FILE="pgdog/src/backend/pool/recovery.rs"
INNER_FILE="pgdog/src/backend/pool/inner.rs"
SERVER_FILE="pgdog/src/backend/server.rs"
POOL_FILE="pgdog/src/backend/pool/pool_impl.rs"
PROBE_FILE="pgdog/src/backend/pool/prove_it_abandoned_wal_probe.rs"
BACKUP_DIR="$OUT_DIR/.repo_backup"
PROBE_MARKER="prove_it_abandoned_wal_probe"
SHIM_MARKER="prove_it_make_dirty_replication_for_probe"
POOL_SHIM_MARKER="prove_it_set_online_for_probe"
PRIMARY_TEST="backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery"
# The sandbox (~3 GB RAM) OOM-kills the pgdog test link step under default
# settings; the fast runner image has 8 GB + a warm build (config.yaml).
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
CARGO_TIMEOUT=110
PROBE_TIMEOUT=90

: > "$LOG"

cleanup() {
  # Always restore every touched SUT file from the pristine pre-injection backup.
  [ -f "$BACKUP_DIR/recovery.rs" ] && cp "$BACKUP_DIR/recovery.rs" "$RECOVERY_FILE" 2>/dev/null
  [ -f "$BACKUP_DIR/inner.rs" ] && cp "$BACKUP_DIR/inner.rs" "$INNER_FILE" 2>/dev/null
  [ -f "$BACKUP_DIR/server.rs" ] && cp "$BACKUP_DIR/server.rs" "$SERVER_FILE" 2>/dev/null
  [ -f "$BACKUP_DIR/pool_impl.rs" ] && cp "$BACKUP_DIR/pool_impl.rs" "$POOL_FILE" 2>/dev/null
  rm -f "$PROBE_FILE" 2>/dev/null
}
trap cleanup EXIT

# emit_verdict <outcome> <duration_ms> <summary>
emit_verdict() {
  outcome="$1"
  duration_ms="$2"
  summary="$3"
  python3 - "$OUT_DIR" "$SEED" "$outcome" "$duration_ms" "$summary" <<'PY'
import json, sys

out, seed, outcome, duration_ms, summary = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), sys.argv[5]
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
    ],
    "findings": None,
    "artifacts": ["trial_1.log"],
}
with open(out + "/verdict.json", "w") as fh:
    json.dump(verdict, fh, indent=2)
PY
  exit 0
}

# fail <outcome> <message>: emit a terminal verdict and exit 0.
fail() {
  outcome="$1"
  message="$2"
  echo "$outcome: $message" | tee -a "$LOG"
  emit_verdict "$outcome" "$(elapsed_ms)" "$message"
}

START_MS=$(date +%s%3N 2>/dev/null || echo 0)
elapsed_ms() {
  end=$(date +%s%3N 2>/dev/null || echo 0)
  echo $((end - START_MS))
}

echo "== pgdog abandoned-WAL synchronous check-in invariant (seed=$SEED) ==" | tee "$LOG"
{ rustc --version; cargo --version; } >>"$LOG" 2>&1

# ------------------------------------------------------------ preconditions
for f in "$RECOVERY_FILE" "$INNER_FILE" "$SERVER_FILE" "$POOL_FILE"; do
  if [ ! -f "$f" ]; then
    fail infra_error "precondition missing: $f not found at repo root"
  fi
done
# Tamper-resistance: no probe marker or shim may already exist in the SUT
# before injection (a Fix PR defining colliding names must not bypass us).
if grep -q "$PROBE_MARKER" "$RECOVERY_FILE" || [ -f "$PROBE_FILE" ]; then
  fail infra_error "harness bypass detected: probe marker '$PROBE_MARKER' already present before injection"
fi
if grep -q "$SHIM_MARKER" "$SERVER_FILE"; then
  fail infra_error "harness bypass detected: probe shim '$SHIM_MARKER' already present in $SERVER_FILE before injection"
fi
if grep -q "prove_it_track_checkout_for_probe" "$INNER_FILE"; then
  fail infra_error "harness bypass detected: probe shim 'prove_it_track_checkout_for_probe' already present in $INNER_FILE before injection"
fi
if grep -q "$POOL_SHIM_MARKER" "$POOL_FILE"; then
  fail infra_error "harness bypass detected: probe shim '$POOL_SHIM_MARKER' already present in $POOL_FILE before injection"
fi
# The invariant gate under test: a replication server must make Recovery take
# the synchronous path. A SUT that no longer references replication_mode at
# all in recovery.rs has had the gate removed -- that IS the invariant
# violation, not a harness/environment problem. Emit `violated` (the
# precondition check cannot distinguish a refactor from removal, so the
# streamless probes below are skipped and the mutation is reported directly).
if ! grep -q "replication_mode" "$RECOVERY_FILE"; then
  fail violated "Recovery::new no longer references replication_mode in recovery.rs -- the synchronous check-in gate for abandoned WAL streams has been removed"
fi
# The spec-named primary test must exist in the SUT; a missing spec symbol
# is an invariant violation, not an environment problem.
if ! grep -q "test_abandoned_wal_stream_skips_recovery" "$RECOVERY_FILE"; then
  fail violated "spec-required primary test test_abandoned_wal_stream_skips_recovery is missing from $RECOVERY_FILE"
fi

# ------------------------------------------------------ pristine backups
mkdir -p "$BACKUP_DIR"
cp "$RECOVERY_FILE" "$BACKUP_DIR/recovery.rs" || fail infra_error "could not back up $RECOVERY_FILE"
cp "$INNER_FILE" "$BACKUP_DIR/inner.rs" || fail infra_error "could not back up $INNER_FILE"
cp "$SERVER_FILE" "$BACKUP_DIR/server.rs" || fail infra_error "could not back up $SERVER_FILE"
cp "$POOL_FILE" "$BACKUP_DIR/pool_impl.rs" || fail infra_error "could not back up $POOL_FILE"

# ------------------------------------------------------ write probe test module
cat > "$PROBE_FILE" <<'PROBE'
// TEMPORARY prove-it probe (injected by harness/run.sh, restored on exit).
//
// Invariant (requirement pgdog-abandoned-wal-stream-skips-recovery,
// World Model prm-a1): a replication (CopyBoth WAL) connection must be
// classified as NOT needing protocol recovery even when dirty, so
// Recovery::recover() checks it in inline and synchronously (closing it --
// never parking it idle, never spawning a recovery task). Replication pools
// enforce effective min() == 0 (zero idle walsenders); ordinary pools keep
// their configured minimum (negative oracle against over-closing).
//
// Streamless default servers only: no live PostgreSQL backend, zero
// external calls (zero real GCP boundary respected).
use std::time::Duration;

use pgdog_config::pooling::ConnectionRecovery;

use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::inner::ShouldCreate;
use crate::backend::pool::recovery::Recovery;
use crate::backend::pool::{Address, Config, Pool, PoolConfig};
use crate::backend::server;

fn probe_pool(replication: bool, min: usize) -> Pool {
    let pool = Pool::new(&PoolConfig {
        address: Address::new_test(),
        config: Config {
            max: 8,
            min,
            replication_mode: replication,
            // Worst case for the bug: recovery must be skipped even when the
            // pool is configured to run protocol recovery.
            connection_recovery: ConnectionRecovery::Recover,
            checkout_timeout: Duration::from_secs(5),
            rollback_timeout: Duration::from_secs(5),
            ..Config::default()
        },
    });
    // Bring the pool online WITHOUT spawning the maintenance loop (Monitor
    // would connect to real backends, which this harness must not need).
    pool.prove_it_set_online_for_probe(true);
    pool
}

// Streamless dirty replication server via the #[cfg(test)] shim the harness
// injects into server.rs (private fields are not reachable from here).
fn probe_dirty_replication_server() -> Box<server::Server> {
    let mut s = Box::new(server::Server::default());
    s.prove_it_make_dirty_replication_for_probe();
    s
}

// The Recovery::new gate: a replication server with an in-flight transaction
// (would normally need recovery) must check in inline. `recover()` returns
// only after a synchronous check-in when `needed == false`; a mutant dropping
// `!server.replication_mode()` would spawn a recovery task instead and the
// checkout would linger asynchronously.
#[test]
fn prove_it_recovery_gate_skips_replication_connections() {
    let pool = probe_pool(true, 0);
    let server = probe_dirty_replication_server();

    // Register the checkout through the normal tracking path so the
    // synchronous check-in reaches Inner::maybe_check_in (and its
    // replication close branch) instead of failing as untracked.
    pool.lock().prove_it_track_checkout_for_probe(&server);

    // The real gate under test: construct Recovery and run recover().
    Recovery::new(server, pool.clone(), Cleanup::default()).recover();

    // After the synchronous path the connection must be closed (never idled):
    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "abandoned WAL stream must check in synchronously; a lingering checkout means a recovery task was spawned instead"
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

// prm-a1 (sizing): replication pools enforce effective min() == 0 and never
// plan new connections on their own, so zero idle walsenders can accumulate
// regardless of the configured minimum.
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

// Negative oracle: ordinary non-replication pools must keep the configured
// minimum -- the replication gate must not over-close.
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

# ------------------------------------------------------ inject Server shim
cat > "$OUT_DIR/inject_server_shim.py" <<'PYEOF'
import sys
path = sys.argv[1]
src = open(path).read()
anchor = "    pub(crate) fn replication_mode(&self) -> bool {\n        self.replication_mode\n    }\n"
if src.count(anchor) != 1:
    sys.exit("harness defect: server.rs replication_mode anchor not found/unique")
shim = (
    "\n"
    "    /// prove-it probe shim: stamp this server as a dirty replication\n"
    "    /// (CopyBoth WAL) connection -- the worst case for the recovery gate.\n"
    "    #[cfg(test)]\n"
    "    pub(crate) fn prove_it_make_dirty_replication_for_probe(&mut self) {\n"
    "        self.replication_mode = true;\n"
    "        self.in_transaction = true;\n"
    "        self.stats_mut().state(crate::state::State::TransactionError);\n"
    "    }\n"
)
src = src.replace(anchor, anchor + shim, 1)
open(path, "w").write(src)
PYEOF
python3 "$OUT_DIR/inject_server_shim.py" "$SERVER_FILE"
SHIM_RC=$?
if [ "$SHIM_RC" -ne 0 ]; then
  fail infra_error "harness defect: Server shim injection failed (rc=$SHIM_RC)"
fi

# ------------------------------------------------------ inject Inner shim
cat > "$OUT_DIR/inject_inner_shim.py" <<'PYEOF'
import sys
path = sys.argv[1]
src = open(path).read()
anchor = "    /// Check a connection back into the pool if it's ok to do so.\n"
if src.count(anchor) != 1:
    sys.exit("harness defect: inner.rs maybe_check_in anchor not found/unique")
shim = (
    "    /// prove-it probe shim: register a synthetic checkout through the\n"
    "    /// normal tracking path so a synchronous check-in is tracked.\n"
    "    #[cfg(test)]\n"
    "    pub(super) fn prove_it_track_checkout_for_probe(&mut self, server: &Server) {\n"
    "        self.taken\n"
    "            .take(crate::net::FrontendPid::new(), server.id(), server.key().clone());\n"
    "    }\n\n"
)
src = src.replace(anchor, shim + anchor, 1)
open(path, "w").write(src)
PYEOF
python3 "$OUT_DIR/inject_inner_shim.py" "$INNER_FILE"
INNER_SHIM_RC=$?
if [ "$INNER_SHIM_RC" -ne 0 ]; then
  fail infra_error "harness defect: Inner shim injection failed (rc=$INNER_SHIM_RC)"
fi

# ------------------------------------------------------ inject Pool online shim
cat > "$OUT_DIR/inject_pool_shim.py" <<'PYEOF'
import sys
path = sys.argv[1]
src = open(path).read()
anchor = "    /// Pool state.\n    pub(crate) fn state(&self) -> State {"
if src.count(anchor) != 1:
    sys.exit("harness defect: pool_impl.rs state anchor not found/unique")
shim = (
    "    /// prove-it probe shim: bring the pool online without spawning the\n"
    "    /// maintenance loop (no real backend connections needed).\n"
    "    #[cfg(test)]\n"
    "    pub(crate) fn prove_it_set_online_for_probe(&self, online: bool) {\n"
    "        self.lock().online = online;\n"
    "    }\n\n"
)
src = src.replace(anchor, shim + anchor, 1)
open(path, "w").write(src)
PYEOF
python3 "$OUT_DIR/inject_pool_shim.py" "$POOL_FILE"
POOL_SHIM_RC=$?
if [ "$POOL_SHIM_RC" -ne 0 ]; then
  fail infra_error "harness defect: Pool online shim injection failed (rc=$POOL_SHIM_RC)"
fi

# ------------------------------------------------------ declare probe module
cat > "$OUT_DIR/inject_probe_mod.py" <<'PYEOF'
import sys
recovery_file, marker = sys.argv[1], sys.argv[2]
src = open(recovery_file).read()
mod_line = "mod %s;" % marker
if mod_line in src:
    sys.exit("harness defect: mod line already present")
idx = src.find("mod test {")
if idx == -1:
    sys.exit("harness defect: no test module in " + recovery_file)
insert_at = idx + len("mod test {")
# include! resolves via CARGO_MANIFEST_DIR at compile time (backend/pool/).
decl = ('\n    mod %s {\n'
        '        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/backend/pool/%s.rs"));\n'
        '    }\n') % (marker, marker)
src = src[:insert_at] + decl + src[insert_at:]
open(recovery_file, "w").write(src)
PYEOF
python3 "$OUT_DIR/inject_probe_mod.py" "$RECOVERY_FILE" "$PROBE_MARKER"
DECL_RC=$?
if [ "$DECL_RC" -ne 0 ]; then
  fail infra_error "harness defect: probe module declaration failed (rc=$DECL_RC)"
fi

# ------------------------------------------------------ link warm-up
# The pgdog test binary link step is memory-hungry; a throwaway --no-run
# pass after injection lets a retry absorb a sandbox OOM-kill (SIGKILL)
# without misclassifying it as an environment failure.
echo "-- link warm-up: cargo test -p pgdog --bin pgdog --no-run" | tee -a "$LOG"
timeout "$CARGO_TIMEOUT" cargo test -p pgdog --bin pgdog --no-run >>"$LOG" 2>&1
WARM_RC=$?
if [ "$WARM_RC" -ne 0 ]; then
  if grep -qE "^error\[E[0-9]+\]" "$LOG"; then
    FIRST=$(grep -E "^error(\[E[0-9]+\])?:.*" "$LOG" | head -3 | tr '\n' '|')
    emit_verdict "infra_error" "$(elapsed_ms)" "compilation failed: $FIRST"
  fi
  echo "-- warm-up failed (rc=$WARM_RC); retrying once" | tee -a "$LOG"
  timeout "$CARGO_TIMEOUT" cargo test -p pgdog --bin pgdog --no-run >>"$LOG" 2>&1
  WARM_RC=$?
  if [ "$WARM_RC" -ne 0 ]; then
    if grep -qE "^error\[E[0-9]+\]" "$LOG"; then
      FIRST=$(grep -E "^error(\[E[0-9]+\])?:.*" "$LOG" | head -3 | tr '\n' '|')
      emit_verdict "infra_error" "$(elapsed_ms)" "compilation failed: $FIRST"
    fi
    fail infra_error "cargo warm build failed without SUT compiler diagnostics (rc=$WARM_RC); cargo/environment failure, not an invariant violation"
  fi
fi

# ------------------------------------------------------ run tests (single pass)
# The spec-named primary test requires a live PostgreSQL backend at
# 127.0.0.1:5432 (test_server() -> Server::connect); probe whether the runner
# provides one. No backend available is an environment limitation
# (infra_error), never an invariant violation.
PRIMARY_ENV_ISSUE=0
if ! timeout 3 bash -c 'exec 3<>/dev/tcp/127.0.0.1/5432' 2>/dev/null; then
  PRIMARY_ENV_ISSUE=1
  echo "-- primary: SKIPPED (no PostgreSQL backend on 127.0.0.1:5432; environment limitation)" | tee -a "$LOG"
fi
echo "-- tests: prove_it_* (+ primary when a backend is available)" | tee -a "$LOG"
timeout "$PROBE_TIMEOUT" cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1 2>&1 | tee -a "$LOG"
PROBE_RC=${PIPESTATUS[0]}

if [ "$PRIMARY_ENV_ISSUE" -eq 0 ]; then
  echo "-- primary: $PRIMARY_TEST" | tee -a "$LOG"
  timeout "$PROBE_TIMEOUT" cargo test -p pgdog --bin pgdog -- "$PRIMARY_TEST" --exact --test-threads=1 2>&1 | tee -a "$LOG"
  PRIMARY_RC=${PIPESTATUS[0]}
else
  PRIMARY_RC=0
fi

# ------------------------------------------------------ classify (python)
cat > "$OUT_DIR/classify.py" <<'PYEOF'
import json, re, sys

out, seed, p_rc, b_rc, log_path, duration_ms, primary_env_issue = (
    sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]),
    sys.argv[5], int(sys.argv[6]), sys.argv[7] == "1")
try:
    log = open(log_path, errors="replace").read()
except OSError:
    log = ""

def emit(outcome, summary):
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
        ],
        "findings": None,
        "artifacts": ["trial_1.log"],
    }
    with open(out + "/verdict.json", "w") as fh:
        json.dump(verdict, fh, indent=2)
    print("outcome:", outcome)
    print("summary:", summary[:300])

# 1) Timeout on either cargo run -> infra_error.
if p_rc in (124, 137) or b_rc in (124, 137):
    emit("infra_error", "timeout: cargo test exceeded the time budget (primary_rc=%d probe_rc=%d)" % (p_rc, b_rc))
    sys.exit(0)

# 2) Compiler diagnostics (SUT or injected probe) = injection/harness defect
#    or SUT compile break; never a runtime invariant violation.
if re.search(r"^error\[E\d+\]", log, re.M):
    first = [l for l in re.findall(r"^error(?:\[E\d+\])?:.*$", log, re.M)][:3]
    emit("infra_error", "compilation failed: " + " | ".join(first))
    sys.exit(0)

# 3) Cargo/environment failures without compiler diagnostics or test results.
if not re.search(r"test result:", log):
    first = [l for l in re.findall(r"^error:.*$", log, re.M)][:3]
    emit("infra_error", "cargo/environment failure without test results (primary_rc=%d probe_rc=%d): %s"
         % (p_rc, b_rc, " | ".join(first) if first else "no diagnostics"))
    sys.exit(0)

# 4) Parse per-run cargo test summaries. When no PostgreSQL backend exists the
#    primary run is skipped (one result line only): that is an environment
#    limitation -> infra_error, never held/violated on the primary.
results = re.findall(
    r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured",
    log)
expected_results = 1 if primary_env_issue else 2
if len(results) < expected_results:
    emit("infra_error", "unrecognized cargo test output: expected %d test result line(s), found %d (primary_rc=%d probe_rc=%d primary_env_issue=%s)"
         % (expected_results, len(results), p_rc, b_rc, primary_env_issue))
    sys.exit(0)
b_ok, b_pass, b_fail = results[-1][0], int(results[-1][1]), int(results[-1][2])
p_ok, p_pass, p_fail = (("ok", 0, 0) if primary_env_issue
                        else (results[0][0], int(results[0][1]), int(results[0][2])))

def first_panic():
    panics = re.findall(r"panicked at ([^\n]*)\n?([^\n]*)", log)
    for loc, msg in panics:
        if "assertion" in msg or "left ==" in msg or "must" in msg:
            return ("%s: %s" % (loc.strip(), msg.strip()))[:250]
    if panics:
        return ("%s: %s" % (panics[0][0].strip(), panics[0][1].strip()))[:250]
    return "assertion failure (see trial_1.log)"

def failed_names():
    return re.findall(r"^test (\S+) \.\.\. FAILED$", log, re.M)

# 5) Primary test: must exist and pass (>=1 executed).
primary_ok = (p_pass >= 1 and p_fail == 0 and p_rc == 0
              and re.search(r"test %s \.\.\. ok$" % re.escape("backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery"), log))

# 6) Probe tests: all three must execute and pass.
expected_probe = [
    "prove_it_recovery_gate_skips_replication_connections",
    "prove_it_replication_pool_enforces_zero_min",
    "prove_it_ordinary_pool_keeps_configured_min",
]
probes_ok = (b_pass >= len(expected_probe) and b_fail == 0 and b_rc == 0
             and all(re.search(r"^test \S*%s \.\.\. ok$" % re.escape(n), log, re.M)
                     for n in expected_probe))

if primary_env_issue and probes_ok:
    emit("infra_error", "primary test test_abandoned_wal_stream_skips_recovery could not run: no "
         "PostgreSQL backend on 127.0.0.1:5432 in this environment (environment limitation, not an "
         "invariant signal); %d/%d streamless probe tests passed (synchronous check-in gate, zero "
         "idle walsenders, effective min()==0, ordinary pools unaffected)" % (b_pass, len(expected_probe)))
elif primary_ok and probes_ok:
    emit("held", "abandoned-WAL check-in invariant held: primary test "
         "test_abandoned_wal_stream_skips_recovery passed plus %d probe test(s): synchronous "
         "check-in with recovery skipped, zero idle walsenders, effective min()==0, ordinary "
         "pools unaffected" % b_pass)
elif primary_ok and not probes_ok:
    fails = failed_names()
    # 0 probes ran despite the filter = missing test/symbol -> violated.
    emit("violated", "invariant violated: failing probe test(s): %s; first panic: %s"
         % (", ".join(fails) if fails else ("0 of %d probe tests executed" % len(expected_probe)),
            first_panic()))
elif primary_env_issue:
    # Probes failed but the primary could not run: probes failing IS an
    # invariant signal, report as violated.
    fails = failed_names()
    emit("violated", "invariant violated (streamless probes; primary test not runnable without a "
         "PostgreSQL backend): failing probe test(s): %s; first panic: %s"
         % (", ".join(fails) if fails else "unknown", first_panic()))
else:
    fails = failed_names()
    if p_pass == 0 and p_fail == 0:
        emit("violated", "invariant violated: primary test test_abandoned_wal_stream_skips_recovery "
             "did not execute (missing spec symbol?); failing tests: %s"
             % (", ".join(fails) if fails else "none"))
    else:
        emit("violated", "invariant violated: failing test(s): %s; first panic: %s"
             % (", ".join(fails) if fails else "unknown", first_panic()))
PYEOF
python3 "$OUT_DIR/classify.py" "$OUT_DIR" "$SEED" "$PRIMARY_RC" "$PROBE_RC" "$LOG" "$(elapsed_ms)" "$PRIMARY_ENV_ISSUE"

exit 0