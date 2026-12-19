#!/bin/bash
# PgDog invariant probe (hypothesis 01a28cce-5adf-752a-87d9-3ace18e76a60,
# requirement pgdog-abandoned-wal-stream-skips-recovery):
#
#   1. Recovery::new must classify a replication (CopyBoth WAL) connection as
#      NOT needing protocol recovery even when dirty, so check-in runs
#      synchronously inline -- never via a spawned recovery task (the bug
#      mode: session/protocol recovery commands sent on a dirty/terminated
#      WAL stream).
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
INNER_FILE="pgdog/src/backend/pool/inner.rs"
PROBE_FILE="pgdog/src/backend/pool/recovery/prove_it_wal_checkin_probe.rs"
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
  if [ -f "$BACKUP_DIR/inner.rs" ]; then
    cp "$BACKUP_DIR/inner.rs" "$INNER_FILE" 2>/dev/null
  fi
  rm -f "$PROBE_FILE" 2>/dev/null
  rmdir "pgdog/src/backend/pool/recovery" 2>/dev/null
  rm -rf "$BACKUP_DIR" 2>/dev/null
}
trap cleanup EXIT

write_verdict() {
  # $1 outcome, $2 summary -- python3 json guarantees valid JSON.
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

echo "== pgdog abandoned-WAL check-in invariant probe ==" | tee "$LOG"
echo "seed=$SEED" | tee -a "$LOG"
{ rustc --version; cargo --version; } >>"$LOG" 2>&1

# ------------------------------------------------------------ preconditions
for f in "$RECOVERY_FILE" "$SERVER_FILE" "$INNER_FILE"; do
  [ -f "$f" ] || fail_infra "precondition missing: $f not found at repo root"
done
# Tamper resistance: if the harness marker already exists in the SUT before
# injection, a bypass is detected -- NEVER skip injection on a grep hit.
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
if ! grep -q "pub(crate) mod test {" "$SERVER_FILE"; then
  fail_infra "invariant seam missing: Server test module anchor not found in $SERVER_FILE"
fi

# ------------------------------------------------------ pristine backups
cp "$RECOVERY_FILE" "$BACKUP_DIR/recovery.rs" || fail_infra "backup of $RECOVERY_FILE failed"
cp "$SERVER_FILE" "$BACKUP_DIR/server.rs" || fail_infra "backup of $SERVER_FILE failed"
cp "$INNER_FILE" "$BACKUP_DIR/inner.rs" || fail_infra "backup of $INNER_FILE failed"

# ------------------------------------------------------ inject Server shims
python3 - "$SERVER_FILE" <<'PY' || fail_infra "harness defect: Server shim injection failed"
import sys
path = sys.argv[1]
src = open(path).read()
if "prove_it_probe_shim" in src:
    sys.exit("harness defect: shim already present")
anchor = "pub(crate) mod test {"
if src.count(anchor) != 1:
    sys.exit("harness defect: server.rs test module anchor not unique/found")
# Sibling shim impl Server block at the top level of the cfg(test) module,
# inserted immediately BEFORE the existing test module declaration.
shim_methods = (
    "// prove_it_probe_shim: streamless test helpers for the WAL check-in invariant probe.\n"
    "#[cfg(test)]\n"
    "impl Server {\n"
    "    /// prove_it_probe_shim: streamless default test server.\n"
    "    pub(crate) fn prove_it_new_default() -> Server {\n"
    "        Server::default()\n"
    "    }\n\n"
    "    /// prove_it_probe_shim: flag the server as a replication server.\n"
    "    pub(crate) fn prove_it_set_replication_mode(&mut self, value: bool) {\n"
    "        self.replication_mode = value;\n"
    "    }\n\n"
    "    /// prove_it_probe_shim: mark the connection as mid-transaction.\n"
    "    pub(crate) fn prove_it_set_in_transaction(&mut self, value: bool) {\n"
    "        self.in_transaction = value;\n"
    "    }\n\n"
    "    /// prove_it_probe_shim: put the server in a dirty TransactionError state.\n"
    "    pub(crate) fn prove_it_mark_transaction_error(&mut self) {\n"
    "        self.stats_mut().state(crate::state::State::TransactionError);\n"
    "    }\n\n"
    "    /// prove_it_probe_shim: attach a loopback-only mock backend stream.\n"
    "    pub(crate) fn prove_it_attach_stream(&mut self, stream: tokio::net::TcpStream) {\n"
    "        self.stream = Some(crate::net::Stream::plain(stream, 4096));\n"
    "    }\n"
    "}\n\n"
)
src = src.replace(anchor, shim_methods + anchor, 1)
open(path, "w").write(src)
PY
grep -q "$SHIM_MARKER" "$SERVER_FILE" || fail_infra "harness defect: Server shim did not land in $SERVER_FILE"

# ------------------------------------------------------ inject probe module
mkdir -p "$(dirname "$PROBE_FILE")" || fail_infra "harness defect: could not create probe module directory"
cat > "$PROBE_FILE" <<'PROBE'
//! TEMPORARY prove-it invariant probe (injected by harness, restored on exit).
//!
//! Requirement: pgdog-abandoned-wal-stream-skips-recovery
//! World model:  pgdog-replication-maintenance-model (assumption prm-a1)
//!
//! All servers are streamless `Server::default()` constructs: no live
//! PostgreSQL backend, zero external calls (zero real GCP boundary).
//! The trial seed only labels the trial; the invariant itself is
//! deterministic and every probe asserts the same outcomes.

use pgdog_config::pooling::ConnectionRecovery;

use crate::backend::Server;
use crate::backend::pool::cleanup::Cleanup;
use crate::backend::pool::inner::{Inner, ShouldCreate};
use crate::backend::pool::recovery::Recovery;
use crate::backend::pool::{Address, Config, Pool, PoolConfig};
use crate::net::messages::{BackendKeyData, BackendPid, FrontendPid};
use crate::state::State;

fn probe_pool(replication: bool, min: usize) -> Pool {
    Pool::new(&PoolConfig {
        address: Address::default(),
        config: Config {
            max: 1,
            min,
            replication_mode: replication,
            // Worst case for the bug: recovery must be skipped on
            // replication connections even when the pool is configured
            // to recover dirty sessions.
            connection_recovery: ConnectionRecovery::Recover,
            ..Config::default()
        },
    })
}

fn probe_inner(replication: bool, min: usize) -> Inner {
    let mut inner = Inner::default();
    inner.config = Config {
        min,
        replication_mode: replication,
        ..Config::default()
    };
    inner
}

/// The `Recovery::new` gate: a replication connection in a dirty state
/// (in-transaction + TransactionError -- worst case for the recovery gate)
/// must be classified as NOT needing recovery, so `recover()` checks in
/// synchronously inline. A mutant that drops the `!server.replication_mode()`
/// gate would mark the connection needed and defer check-in to a spawned
/// recovery task; we would then observe a lingering checkout.
#[test]
fn prove_it_replication_dirty_connection_checks_in_synchronously() {
    let pool = probe_pool(true, 0);

    let mut server = Box::new(Server::prove_it_new_default());
    server.prove_it_set_replication_mode(true);
    // Drive the `needed` gate inputs: a dirty replication connection.
    server.prove_it_set_in_transaction(true);
    server.prove_it_mark_transaction_error();
    assert!(server.in_transaction(), "probe precondition: dirty connection");
    assert!(server.replication_mode(), "probe precondition: replication mode");
    assert!(!server.error(), "probe precondition: not in Error state");

    let id = server.id();
    let key: BackendKeyData = server.key().clone();

    // Register the checkout through the normal tracking path so the
    // synchronous check-in reaches Inner::maybe_check_in (and its
    // replication close branch) instead of failing as untracked.
    {
        let mut inner = pool.lock();
        inner.online = true;
        inner.prove_it_taken_take(FrontendPid::new(), id, key);
    }

    // The real gate under test: construct Recovery and run recover().
    Recovery::new(server, pool.clone(), Cleanup::default()).recover();

    let st = pool.state();
    assert_eq!(
        st.checked_out, 0,
        "abandoned WAL stream must check in synchronously; a lingering checkout means a recovery task was spawned instead"
    );
    assert_eq!(st.idle, 0, "idle connections must be zero after synchronous check-in");
    let inner = pool.lock();
    assert_eq!(
        inner.idle(),
        0,
        "a replication connection must never be parked idle (idle walsender leak)"
    );
    assert_eq!(
        inner.out_of_sync, 0,
        "abandoned WAL check-in must not be reported out-of-sync"
    );
    assert_eq!(
        inner.errors, 0,
        "abandoned WAL check-in must close cleanly without flagging errors"
    );
    assert_eq!(
        inner.force_close, 0,
        "check-in must close the replication connection directly, not via force_close"
    );
}

/// prm-a1 sizing half: replication pools enforce effective min() == 0 and
/// never plan new connections on their own, so zero idle walsenders can
/// accumulate regardless of the configured minimum.
#[test]
fn prove_it_replication_pool_enforces_zero_min() {
    for configured_min in [0usize, 1, 3, 7] {
        let inner = probe_inner(true, configured_min);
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
    let inner = probe_inner(false, 3);
    assert_eq!(
        inner.min(),
        3,
        "non-replication pool must honor configured min (no over-closing)"
    );
    // Maintenance planning must keep the ordinary pool's configured min:
    // a below-min ordinary pool with maintenance on plans a new connection,
    // while the same configuration under replication mode does not.
    let mut inner = inner;
    inner.online = true;
    assert!(
        matches!(inner.should_create(), ShouldCreate::Yes { .. }),
        "ordinary pool below configured min with maintenance on must plan a new connection"
    );
    let rep = probe_inner(true, 3);
    let mut rep = rep;
    rep.online = true;
    assert!(
        matches!(rep.should_create(), ShouldCreate::No),
        "replication pool must never plan connections even when below the configured min"
    );
}

/// Spawn a tiny in-process mock PostgreSQL backend on loopback: reads and
/// discards whatever the proxy sends, replies with CommandComplete('ROLLBACK')
/// to every byte-stream chunk. No real PostgreSQL, zero external calls --
/// loopback only, honoring the zero-real-GCP boundary.
async fn spawn_mock_backend() -> tokio::net::TcpStream {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _peer)) = listener.accept().await {
            let _ = serve_mock(stream).await;
        }
    });
    // Retry a few times in case the accept task has not scheduled yet.
    let mut last_err = None;
    for _ in 0..50 {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => return stream,
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
    panic!("mock backend never became reachable: {last_err:?}")
}

async fn serve_mock(mut stream: tokio::net::TcpStream) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = vec![0u8; 4096];
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        // 'C' CommandComplete | len(i32 incl. self) | "ROLLBACK\0"
        let payload = b"ROLLBACK\0";
        let len_bytes: [u8; 4] = (4 + payload.len() as i32 + 1).to_be_bytes(); // length includes itself, excludes type byte
        let msg: Vec<u8> = std::iter::once(b'C')
            .chain(len_bytes.iter().copied())
            .chain(payload.iter().copied())
            .collect();
        stream.write_all(&msg).await?;
    }
}

/// Negative oracle for the gate: a dirty NON-replication connection is still
/// classified as needing recovery, so `recover()` takes the spawned-cleanup
/// path, rolls the transaction back against the mock backend, and the
/// connection eventually checks back in WITHOUT errors or out-of-sync
/// (the normal protocol-recovery flow must not be broken by the fix).
/// A mutant that force-closes dirty ordinary connections or drops them from
/// the error accounting would fail these assertions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prove_it_dirty_ordinary_connection_still_recovers() {
    let pool = probe_pool(false, 0);
    let mock = spawn_mock_backend().await;

    let mut server = Box::new(Server::prove_it_new_default());
    server.prove_it_set_in_transaction(true);
    server.prove_it_mark_transaction_error();
    server.prove_it_attach_stream(mock);
    assert!(server.in_transaction(), "probe precondition: dirty connection");
    assert!(!server.replication_mode(), "probe precondition: ordinary server");
    assert!(!server.error(), "probe precondition: not in Error state");

    let id = server.id();
    let key: BackendKeyData = server.key().clone();
    {
        let mut inner = pool.lock();
        inner.online = true;
        inner.prove_it_taken_take(FrontendPid::new(), id, key);
    }

    Recovery::new(server, pool.clone(), Cleanup::default()).recover();

    // A 30s wall-clock wait far exceeds the 5s rollback timeout plus the
    // background cleanup, so this is deterministic without pausing time.
    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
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

// ------------------------------------------------------------------------
/// prove_it_probe_marker: compile-time guard that the Server stats state
//  type is reachable streamlessly from the probe module.
#[allow(dead_code)]
fn prove_it_probe_marker(state: State, pid: BackendPid) -> (State, BackendPid) {
    (state, pid)
}
PROBE

# ------------------------------------------------------ inject Inner probe helper
python3 - "$INNER_FILE" <<'PYINNER' || fail_infra "harness defect: Inner probe-helper injection failed"
import sys
path = sys.argv[1]
src = open(path).read()
if "prove_it_probe_shim" in src:
    sys.exit("harness defect: inner shim already present")
anchor = "    pub(super) fn take(&mut self, request: &Request)"
if src.count(anchor) != 1:
    sys.exit("harness defect: inner.rs take() anchor not unique/found")
shim = (
    "    /// prove_it_probe_shim: register a checkout for an externally constructed\n"
    "    /// streamless server, mirroring the bookkeeping Inner::take performs.\n"
    "    pub(super) fn prove_it_taken_take(&mut self, frontend: FrontendPid, backend: BackendPid, key: BackendKeyData) {\n"
    "        self.taken.take(frontend, backend, key);\n"
    "    }\n\n"
)
src = src.replace(anchor, shim + anchor, 1)
open(path, "w").write(src)
PYINNER
grep -q "prove_it_probe_shim" "$INNER_FILE" || fail_infra "harness defect: Inner probe-helper did not land in $INNER_FILE"

# ------------------------------------------------------ declare probe module
python3 - "$RECOVERY_FILE" "$MOD_LINE" <<'PY' || fail_infra "harness defect: probe module declaration failed"
import sys
recovery_file, mod_line = sys.argv[1], sys.argv[2]
src = open(recovery_file).read()
if mod_line in src:
    sys.exit("harness defect: mod line already present")
anchor = "#[cfg(test)]\nmod test {"
if src.count(anchor) != 1:
    sys.exit("harness defect: recovery.rs test module anchor not unique/found")
src = src.replace(anchor, mod_line + "\n\n" + anchor, 1)
open(recovery_file, "w").write(src)
PY
# Fail fast if the module declaration did not actually land.
grep -q "$MOD_LINE" "$RECOVERY_FILE" || fail_infra "harness defect: probe module declaration did not land in $RECOVERY_FILE"
[ -f "$PROBE_FILE" ] || fail_infra "harness defect: probe file $PROBE_FILE was not created"

# ------------------------------------------------------ run the probe tests
# The pgdog crate is a single binary target (NO --lib target exists; using
# --lib yields 'error: no library targets found in package pgdog').
# CARGO_INCREMENTAL=0 keeps the debug build/link inside the memory budget.
set +e
CARGO_INCREMENTAL=0 timeout 540 cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1 2>&1 | tee -a "$LOG"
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
    first = [l.strip() for l in log.splitlines() if l.strip().startswith("error")][:3]
    outcome = "infra_error"
    summary = ("compilation failed: " + " | ".join(first)
               + " (compiler diagnostics in harness-injected probe code on the SUT)")
elif re.search(r"^error(\[|:)", log, re.M) and "test result:" not in log:
    first = [l.strip() for l in log.splitlines() if l.strip().startswith("error")][:3]
    outcome = "infra_error"
    summary = ("cargo/environment error without compiler diagnostics: "
               + " | ".join(first or ["unknown"]))
elif "test result:" not in log:
    outcome = "infra_error"
    summary = "infra_error: no cargo test result line (rc=%d); cargo/env failure, not an invariant violation" % rc
else:
    m = re.search(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed", log)
    if not m:
        outcome = "infra_error"
        summary = "infra_error: unrecognized cargo test output; result line unparseable"
    else:
        passed, failed = int(m.group(2)), int(m.group(3))
        ran = [t for t in PROBES if re.search(r"test .*%s \.\.\. " % re.escape(t), log)]
        failed_tests = [t for t in PROBES if re.search(r"test .*%s \.\.\. FAILED" % re.escape(t), log)]
        first_err = ""
        lines = log.splitlines()
        for i, l in enumerate(lines):
            if "panicked at" in l or ("FAILED" in l and "test result" not in l):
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
        elif passed >= 1 and failed >= 1 and not missing:
            # mixed run: some probes passed, some asserted -> genuine violations
            outcome = "violated"
            summary = ("invariant violated: failing test(s): %s; passed %d/%d; first error: %s"
                       % (", ".join(failed_tests) or "unknown", passed, len(PROBES),
                          first_err or "assertion failure"))
        elif failed >= 1 and missing:
            outcome = "violated"
            summary = ("invariant violated: failing and/or missing probes (failed: %s; missing: %s); first error: %s"
                       % (", ".join(failed_tests) or "none", ", ".join(missing) or "none",
                          first_err or "assertion failure"))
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