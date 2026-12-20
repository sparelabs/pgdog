#!/bin/bash
# PgDog invariant experiment (hypothesis 01a28f09-41fa-7248-ab56-fe0ae95b7f4a,
# requirement pgdog-abandoned-wal-stream-skips-recovery, World Model
# pgdog-replication-maintenance-model / assumption prm-a1):
#
#   An abandoned CopyBoth WAL stream must check in SYNCHRONOUSLY: Recovery
#   classifies a replication (WAL) connection as NOT needing protocol
#   recovery, checks it in inline (closing it immediately -- never parked
#   idle, never deferred to a spawned recovery task), and a replication pool
#   enforces effective min() == 0 (zero idle walsenders) while ordinary pools
#   keep their configured minimum (negative oracle).
#
# Contract: runs at repo root (cwd); env PROVE_IT_OUTPUT_DIR and
# PROVE_IT_TRIAL_SEED; writes $PROVE_IT_OUTPUT_DIR/verdict.json; always exits 0.
set -u

OUT_DIR="${PROVE_IT_OUTPUT_DIR:-$(pwd)/prove-it-output}"
SEED="${PROVE_IT_TRIAL_SEED:-0}"
mkdir -p "$OUT_DIR"

LOG="$OUT_DIR/trial_1.log"
RECOVERY_FILE="pgdog/src/backend/pool/recovery.rs"
SERVER_FILE="pgdog/src/backend/server.rs"
PROBE_FILE="pgdog/src/backend/pool/prove_it_abandoned_wal_probe.rs"
BACKUP_DIR="$OUT_DIR/.repo_backup"
PROBE_MARKER="prove_it_abandoned_wal_probe"
SHIM_MARKER="prove_it_make_dirty_replication_for_probe"
PRIMARY_TEST="backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery"
# The fast runner image (8 GB + warm build per .prove-it/config.yaml) compiles
# the pgdog test binary fine; limit jobs anyway for memory safety.
export CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=2
CARGO_TIMEOUT=500
PROBE_TIMEOUT=180
PRIMARY_TIMEOUT=90

: > "$LOG"

cleanup() {
  # Always restore every touched SUT file from the pristine pre-injection backup.
  [ -f "$BACKUP_DIR/recovery.rs" ] && cp "$BACKUP_DIR/recovery.rs" "$RECOVERY_FILE" 2>/dev/null
  [ -f "$BACKUP_DIR/server.rs" ] && cp "$BACKUP_DIR/server.rs" "$SERVER_FILE" 2>/dev/null
  rm -f "$PROBE_FILE" 2>/dev/null
}
trap cleanup EXIT

START_MS=$(date +%s%3N 2>/dev/null || echo 0)
elapsed_ms() {
  end=$(date +%s%3N 2>/dev/null || echo 0)
  echo $((end - START_MS))
}

# emit_verdict <outcome> <duration_ms> <summary>
emit_verdict() {
  python3 - "$OUT_DIR" "$SEED" "$1" "$2" "$3" <<'PY'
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
  echo "$1: $2" | tee -a "$LOG"
  emit_verdict "$1" "$(elapsed_ms)" "$2"
}

echo "== pgdog abandoned-WAL synchronous check-in invariant (seed=$SEED) ==" | tee "$LOG"
{ rustc --version; cargo --version; } >>"$LOG" 2>&1

# ------------------------------------------------------------ preconditions
for f in "$RECOVERY_FILE" "$SERVER_FILE"; do
  if [ ! -f "$f" ]; then
    fail infra_error "precondition missing: $f not found at repo root"
  fi
done
# Tamper-resistance: if any harness marker/module already exists in the SUT
# before injection, the harness cannot distinguish a Fix PR from a bypass ->
# violated (never silently skip injection).
if grep -q "$PROBE_MARKER" "$RECOVERY_FILE" || [ -f "$PROBE_FILE" ]; then
  fail violated "harness marker '$PROBE_MARKER' already present in the SUT before injection (bypass attempt or stale state)"
fi
if grep -q "$SHIM_MARKER" "$SERVER_FILE"; then
  fail violated "harness marker '$SHIM_MARKER' already present in $SERVER_FILE before injection (bypass attempt or stale state)"
fi
# The invariant gate under test: a replication server must make Recovery take
# the synchronous path. If recovery.rs no longer references replication_mode
# at all, the gate has been removed -- that IS the invariant violation.
if ! grep -q "replication_mode" "$RECOVERY_FILE"; then
  fail violated "Recovery::new no longer references replication_mode in recovery.rs -- the synchronous check-in gate for abandoned WAL streams has been removed"
fi
# The spec-named primary test must exist in the SUT; a missing spec symbol is
# an invariant violation, not an environment problem.
if ! grep -q "test_abandoned_wal_stream_skips_recovery" "$RECOVERY_FILE"; then
  fail violated "spec-required primary test test_abandoned_wal_stream_skips_recovery is missing from $RECOVERY_FILE"
fi

# ------------------------------------------------------ pristine backups
mkdir -p "$BACKUP_DIR"
cp "$RECOVERY_FILE" "$BACKUP_DIR/recovery.rs" || fail infra_error "could not back up $RECOVERY_FILE"
cp "$SERVER_FILE" "$BACKUP_DIR/server.rs" || fail infra_error "could not back up $SERVER_FILE"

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

use crate::backend::Server;
use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::inner::ShouldCreate;
use crate::backend::pool::recovery::Recovery;
use crate::backend::pool::{Address, Config, Pool, PoolConfig};
use crate::net::FrontendPid;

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
    // Bring the pool online directly (no launch(): the Monitor would spawn
    // maintenance tasks that connect to real backends, which this harness
    // must not need). `online` is pub(super) on Inner and this probe module
    // is a descendant of the pool module, so direct access works.
    pool.lock().online = true;
    pool
}

// The Recovery::new gate: a replication server with an in-flight transaction
// and an errored transaction state (worst case for the gate) must check in
// inline. `recover()` returns only after a synchronous check-in when
// `needed == false`; a mutant dropping `!server.replication_mode()` would
// take the spawned-recovery path instead (tokio::spawn panics without a
// runtime, or leaves the checkout pending), failing this test.
#[test]
fn prove_it_recovery_gate_skips_replication_connections() {
    let pool = probe_pool(true, 0);
    let mut server = Box::new(Server::default());
    // Stamp the server as a dirty replication (CopyBoth WAL) connection via
    // the #[cfg(test)] shim the harness injects into server.rs (the
    // replication_mode/in_transaction fields are private to the server
    // module and not reachable from here).
    server.prove_it_make_dirty_replication_for_probe();

    // Register the checkout through the normal tracking path so the
    // synchronous check-in reaches Inner::maybe_check_in (and its
    // replication close branch) instead of failing as untracked.
    pool.lock()
        .taken
        .take(FrontendPid::new(), server.id(), server.key().clone());

    // The real gate under test: construct Recovery and run recover().
    Recovery::new(server, pool.clone(), Cleanup::default()).recover();

    // After the synchronous path the connection must be closed (never idled).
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

# ------------------------------------------------------ declare probe module
cat > "$OUT_DIR/inject_probe_mod.py" <<'PYEOF'
import sys
recovery_file, marker = sys.argv[1], sys.argv[2]
src = open(recovery_file).read()
mod_line = "mod %s;" % marker
if mod_line in src or ("mod %s {" % marker) in src:
    sys.exit("harness defect: mod line already present")
decl = ('\n#[cfg(test)]\nmod %s {\n'
        '    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/backend/pool/%s.rs"));\n'
        '}\n') % (marker, marker)
src = src.rstrip("\n") + "\n" + decl
open(recovery_file, "w").write(src)
PYEOF
python3 "$OUT_DIR/inject_probe_mod.py" "$RECOVERY_FILE" "$PROBE_MARKER"
DECL_RC=$?
if [ "$DECL_RC" -ne 0 ]; then
  fail infra_error "harness defect: probe module declaration failed (rc=$DECL_RC)"
fi

# ------------------------------------------------------ build warm-up
# The pgdog test binary link step is memory-hungry; a throwaway --no-run pass
# lets a retry absorb a transient OOM-kill (SIGKILL) without misclassifying
# it as an environment failure. Compiler diagnostics are harness/SUT
# compile defects -> infra_error, never violated.
echo "-- build warm-up: cargo test -p pgdog --bin pgdog --no-run" | tee -a "$LOG"
timeout "$CARGO_TIMEOUT" cargo test -p pgdog --bin pgdog --no-run >>"$LOG" 2>&1
WARM_RC=$?
if [ "$WARM_RC" -ne 0 ]; then
  if grep -qE "^error(\[E[0-9]+\])" "$LOG"; then
    FIRST=$(grep -E "^error(\[E[0-9]+\])?:.*" "$LOG" | head -3 | tr '\n' '|')
    emit_verdict infra_error "$(elapsed_ms)" "compilation failed: $FIRST"
  fi
  echo "-- warm-up failed (rc=$WARM_RC); retrying once" | tee -a "$LOG"
  timeout "$CARGO_TIMEOUT" cargo test -p pgdog --bin pgdog --no-run >>"$LOG" 2>&1
  WARM_RC=$?
  if [ "$WARM_RC" -ne 0 ]; then
    if grep -qE "^error(\[E[0-9]+\])" "$LOG"; then
      FIRST=$(grep -E "^error(\[E[0-9]+\])?:.*" "$LOG" | head -3 | tr '\n' '|')
      emit_verdict infra_error "$(elapsed_ms)" "compilation failed: $FIRST"
    fi
    fail infra_error "cargo warm build failed without compiler diagnostics or test failures (rc=$WARM_RC); cargo/environment failure, not an invariant violation"
  fi
fi

# ------------------------------------------------------ run probe tests
echo "-- probes: cargo test -p pgdog --bin pgdog prove_it_ --" | tee -a "$LOG"
timeout "$PROBE_TIMEOUT" cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1 >"$OUT_DIR/probe_out.log" 2>&1
PROBE_RC=$?
cat "$OUT_DIR/probe_out.log" >>"$LOG"

# ------------------------------------------------------ primary test (best effort)
# The spec-named primary test requires a live PostgreSQL backend at
# 127.0.0.1:5432 (test_server() -> Server::connect). Probe whether the runner
# provides one. No backend available is an environment limitation: the
# invariant verdict is then carried entirely by the streamless probes (their
# symbol existence was already verified above).
PRIMARY_RC=0
PRIMARY_ENV_ISSUE=0
if ! timeout 3 bash -c 'exec 3<>/dev/tcp/127.0.0.1/5432' 2>/dev/null; then
  PRIMARY_ENV_ISSUE=1
  echo "-- primary: SKIPPED (no PostgreSQL backend on 127.0.0.1:5432; environment limitation, primary symbol presence verified statically)" | tee -a "$LOG"
else
  echo "-- primary: $PRIMARY_TEST" | tee -a "$LOG"
  timeout "$PRIMARY_TIMEOUT" cargo test -p pgdog --bin pgdog -- "$PRIMARY_TEST" --exact --test-threads=1 >"$OUT_DIR/primary_out.log" 2>&1
  PRIMARY_RC=$?
  cat "$OUT_DIR/primary_out.log" >>"$LOG"
fi

# ------------------------------------------------------ classify (python)
cat > "$OUT_DIR/classify.py" <<'PYEOF'
import json, re, sys

out, seed, p_rc, b_rc, duration_ms, primary_env_issue = (
    sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]),
    int(sys.argv[5]), sys.argv[6] == "1")

def read(p):
    try:
        return open(p, errors="replace").read()
    except OSError:
        return ""

log = read(out + "/trial_1.log")
probe_log = read(out + "/probe_out.log")
primary_log = read(out + "/primary_out.log")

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

def first_panic(text):
    panics = re.findall(r"panicked at ([^\n]*)\n?([^\n]*)", text)
    for loc, msg in panics:
        if "assertion" in msg or "must" in msg or "left ==" in msg:
            return ("%s: %s" % (loc.strip(), msg.strip()))[:250]
    if panics:
        return ("%s: %s" % (panics[0][0].strip(), panics[0][1].strip()))[:250]
    return ""

def failed_names(text):
    return re.findall(r"^test (\S+) \.\.\. FAILED$", text, re.M)

# 1) Timeouts on either cargo run -> infra_error.
if b_rc in (124, 137) or (not primary_env_issue and p_rc in (124, 137)):
    emit("infra_error", "timeout: cargo test exceeded the time budget (probe_rc=%d primary_rc=%d)" % (b_rc, p_rc))
    sys.exit(0)

# 2) Compiler diagnostics (SUT or injected probe) = injection/harness defect
#    or SUT compile break; never a runtime invariant violation.
if re.search(r"^error(?:\[E\d+\])", log, re.M):
    first = re.findall(r"^error(?:\[E\d+\])?:.*$", log, re.M)[:3]
    emit("infra_error", "compilation failed: " + " | ".join(first))
    sys.exit(0)

# 3) Cargo/environment failure without test results.
if "test result:" not in probe_log:
    first = re.findall(r"^error:.*$", probe_log, re.M)[:3]
    emit("infra_error", "cargo/environment failure without test results (probe_rc=%d): %s"
         % (b_rc, " | ".join(first) if first else "no diagnostics"))
    sys.exit(0)

# 4) Probe classification: all three named tests must execute and pass.
expected_probe = [
    "prove_it_recovery_gate_skips_replication_connections",
    "prove_it_replication_pool_enforces_zero_min",
    "prove_it_ordinary_pool_keeps_configured_min",
]
m = re.findall(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed;", probe_log)
probes_ok = (b_rc == 0 and m and m[-1][0] == "ok" and int(m[-1][1]) >= len(expected_probe)
             and int(m[-1][2]) == 0
             and all(re.search(r"^test \S*%s \.\.\. ok$" % re.escape(n), probe_log, re.M)
                     for n in expected_probe))

if not probes_ok:
    fails = failed_names(probe_log)
    panic = first_panic(probe_log)
    if not fails and m and int(m[-1][1]) == 0:
        emit("violated", "invariant violated: 0 of %d probe tests executed under the prove_it_ filter "
             "(injected tests missing -- spec symbols required by the invariant are absent)" % len(expected_probe))
    else:
        emit("violated", "invariant violated: failing probe test(s): %s; first panic: %s"
             % (", ".join(fails) if fails else "unknown", panic or "assertion failure (see trial_1.log)"))
    sys.exit(0)

# 5) Probes passed. Primary test is best effort when a backend exists.
primary_note = ""
if primary_env_issue:
    primary_note = ("primary test test_abandoned_wal_stream_skips_recovery symbol present; execution "
                    "skipped (no PostgreSQL backend on 127.0.0.1:5432, environment limitation)")
else:
    pm = re.findall(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed;", primary_log)
    primary_ok = (p_rc == 0 and pm and pm[-1][0] == "ok" and int(pm[-1][1]) >= 1 and int(pm[-1][2]) == 0
                  and re.search(r"test %s \.\.\. ok$" % re.escape(PRIMARY_NAME), primary_log))
    primary_assert_fail = (not primary_ok and first_panic(primary_log)
                           and re.search(r"panicked at", primary_log))
    if primary_ok:
        primary_note = "primary test test_abandoned_wal_stream_skips_recovery passed"
    elif primary_assert_fail:
        emit("violated", "invariant violated: primary test test_abandoned_wal_stream_skips_recovery failed; "
             "first panic: %s" % first_panic(primary_log))
        sys.exit(0)
    else:
        primary_note = ("primary test could not run cleanly against the reachable backend (non-assertion "
                        "failure, environment limitation); verdict carried by streamless probes")

emit("held", "abandoned-WAL check-in invariant held: %d/%d streamless probe tests passed (synchronous "
     "check-in gate with recovery skipped, zero idle walsenders, effective min()==0, ordinary pools "
     "unaffected); %s" % (len(expected_probe), len(expected_probe), primary_note))
PYEOF
python3 - "$OUT_DIR/classify.py" <<'PYFIX'
import sys
p = sys.argv[1]
src = open(p).read()
if "PRIMARY_NAME =" not in src:
    src = src.replace("out, seed, p_rc, b_rc, duration_ms, primary_env_issue = (",
                      'PRIMARY_NAME = "test_abandoned_wal_stream_skips_recovery"\n\nout, seed, p_rc, b_rc, duration_ms, primary_env_issue = (', 1)
    open(p, "w").write(src)
PYFIX
python3 "$OUT_DIR/classify.py" "$OUT_DIR" "$SEED" "${PRIMARY_RC:-0}" "$PROBE_RC" "$(elapsed_ms)" "$PRIMARY_ENV_ISSUE"

exit 0
