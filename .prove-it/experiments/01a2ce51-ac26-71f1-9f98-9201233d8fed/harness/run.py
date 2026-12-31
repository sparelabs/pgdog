#!/usr/bin/env python3
"""Pre-registered invariant harness for cancellation-after-assignment check-in."""
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

OUT = os.environ.get("PROVE_IT_OUTPUT_DIR", os.path.abspath("prove-it-output"))
HERE = os.path.dirname(os.path.abspath(__file__))
SUT = "pgdog/src/backend/pool/waiting.rs"
SUT_FILES = [
    "pgdog/src/backend/pool/waiting.rs",
    "pgdog/src/backend/pool/inner.rs",
    "pgdog/src/backend/pool/pool_impl.rs",
]
MARKER = "prove_it_cancellation_checkin_probe"
PRIMARY_TEST = (
    "backend::pool::waiting::tests::"
    "test_cancellation_checks_in_an_assigned_server"
)
PROBE_TEST = (
    "backend::pool::waiting::" + MARKER + "::"
    "prove_it_repeated_cancel_after_assignment_conservation"
)
CMD_TIMEOUT = 300
CYCLES = 100
START = time.monotonic()

try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except (TypeError, ValueError):
    HOST_SEED = 0
TRIAL_SEED = (HOST_SEED % (1 << 32)) * 1_000_003 + 1

BACKUP_PATH = None


def restore_sut():
    global BACKUP_PATH
    if BACKUP_PATH and os.path.exists(BACKUP_PATH):
        try:
            shutil.copyfile(BACKUP_PATH, SUT)
        except OSError:
            pass
        try:
            os.remove(BACKUP_PATH)
        except OSError:
            pass
        BACKUP_PATH = None


def sig_handler(signum, frame):
    restore_sut()
    sys.exit(0)


signal.signal(signal.SIGTERM, sig_handler)
signal.signal(signal.SIGINT, sig_handler)

PROBE_SOURCE = r'''
#[cfg(test)]
mod prove_it_cancellation_checkin_probe {
    use super::*;
    use crate::backend::pool::{Address, Config, PoolConfig};
    use crate::net::messages::FrontendPid;

    #[tokio::test]
    async fn prove_it_repeated_cancel_after_assignment_conservation() {
        const CYCLES: usize = 100;
        let pool = Pool::new(&PoolConfig {
            address: Address::new_test(),
            config: Config {
                max: 1,
                min: 0,
                ..Config::default()
            },
        });
        {
            let mut inner = pool.lock();
            inner.online = true;
            inner.put(Box::new(Server::default()), Instant::now());
        }
        let mut previous_total = 1usize;
        for cycle in 0..CYCLES {
            let holder = {
                let mut inner = pool.lock();
                let server = inner
                    .take(&Request::default())
                    .expect("take mock server")
                    .expect("mock server available");
                Guard::new(pool.clone(), server, Instant::now())
            };
            let request = Request::unrouted(FrontendPid::new());
            let mut waiting = Waiting::new(pool.clone(), &request).expect("enqueue checkout");
            let mut receive = Box::pin(waiting.wait());
            if !futures::poll!(receive.as_mut()).is_pending() {
                eprintln!(
                    "INVARIANT VIOLATED: cycle {} wait completed before assignment",
                    cycle
                );
                panic!("wait unexpectedly ready before assignment");
            }
            drop(holder);
            let assigned = pool.state().checked_out;
            if assigned != 1 {
                eprintln!(
                    "INVARIANT VIOLATED: cycle {} expected checked_out=1 after assignment, got {}",
                    cycle, assigned
                );
                panic!("assigned server not observed");
            }
            drop(receive);
            drop(waiting);
            let state = pool.state();
            let total = pool.lock().total();
            let idle_plus_active = state.checked_out + state.idle;
            if state.checked_out != 0
                || state.idle != 1
                || state.waiting != 0
                || total != idle_plus_active
                || total != 1
                || total > previous_total
            {
                eprintln!(
                    "INVARIANT VIOLATED: cycle {} conservation failed: checked_out={} idle={} waiting={} total={} idle_plus_active={} previous_total={}",
                    cycle,
                    state.checked_out,
                    state.idle,
                    state.waiting,
                    total,
                    idle_plus_active,
                    previous_total
                );
                panic!("pool conservation invariant failed");
            }
            previous_total = total;
        }
        let final_state = pool.state();
        let final_total = pool.lock().total();
        eprintln!("PROBE_CYCLES={}", CYCLES);
        eprintln!(
            "PROBE_CONSERVATION_OK created={} active={} idle={} closed=0",
            final_total, final_state.checked_out, final_state.idle
        );
    }
}
'''


def now_ms(start):
    return int((time.monotonic() - start) * 1000)


def write_verdict(outcome, summary, started=None, artifacts=()):
    os.makedirs(OUT, exist_ok=True)
    duration = now_ms(started or START)
    status = {"held": "held", "violated": "falsified"}.get(outcome, "unverified")
    doc = {
        "schema_version": 1,
        "mode": "invariant",
        "early_aborted_on_violation": False,
        "trials": [
            {
                "trial": 1,
                "outcome": outcome,
                "seed": TRIAL_SEED,
                "duration_ms": duration,
                "summary": summary[:1800],
            }
        ],
        "failing_seeds": [TRIAL_SEED] if outcome == "violated" else [],
        "observed_affected_paths": SUT_FILES,
        "findings": None,
        "artifacts": sorted(set(artifacts)),
        "evaluated_assumptions": [
            {
                "assumption_id": "ppw-a1",
                "status": status,
                "evidence": summary[:1800],
            }
        ],
    }
    tmp = os.path.join(OUT, ".verdict.tmp")
    with open(tmp, "w") as f:
        f.write(json.dumps(doc, indent=2))
    os.replace(tmp, os.path.join(OUT, "verdict.json"))


def run_cmd(cmd, log_name):
    env = dict(os.environ)
    env["CARGO_NET_OFFLINE"] = "true"
    env.setdefault("RUST_MIN_STACK", "4194304")
    env["PROVE_IT_TRIAL_SEED"] = str(TRIAL_SEED)
    os.makedirs(OUT, exist_ok=True)
    log_path = os.path.join(OUT, log_name)
    try:
        p = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            env=env,
            timeout=CMD_TIMEOUT,
        )
        out = p.stdout or ""
        rc = p.returncode
        timed_out = False
    except subprocess.TimeoutExpired as e:
        out = e.stdout or ""
        if isinstance(out, bytes):
            out = out.decode("utf-8", "replace")
        rc = None
        timed_out = True
    with open(log_path, "w") as f:
        f.write("$ " + " ".join(cmd) + "\nexit=" + str(rc) + "\n" + out)
    return rc, out, timed_out, log_name


def compile_error_line(out):
    for line in out.splitlines():
        s = line.strip()
        if re.search(r"error\[E\d+\]", s) or re.search(
            r"error: (could not compile|aborting due to|failed to compile)", s
        ):
            return s[:400]
    return None


def first_matching_line(out, patterns):
    for line in out.splitlines():
        s = line.strip()
        if any(re.search(p, s) for p in patterns):
            return s[:400]
    return ""


def classify_primary(rc, out, timed_out):
    cerr = compile_error_line(out)
    if cerr:
        return "infra_error", "compilation failed: " + cerr
    if timed_out:
        return "infra_error", "primary test cargo command timed out"
    if rc == 0:
        ran = re.search(
            r"^test " + re.escape(PRIMARY_TEST) + r" \.\.\. ok$", out, re.M
        )
        passed = re.search(r"^test result: ok\. [1-9][0-9]* passed;", out, re.M)
        if ran and passed:
            return "held", passed.group(0)
        return (
            "infra_error",
            "primary test output did not show exactly the named passing test: "
            + first_matching_line(
                out, [r"test result:", r"test .* \.\.\.", r"error:"]
            ),
        )
    failed = re.search(
        r"^test " + re.escape(PRIMARY_TEST) + r" \.\.\. FAILED$", out, re.M
    )
    panic_line = first_matching_line(
        out, [r"panicked at", r"assertion", r"left == right", r"left:"]
    )
    if failed and panic_line:
        return (
            "violated",
            "INVARIANT VIOLATED: primary test "
            + PRIMARY_TEST
            + " failed: "
            + panic_line,
        )
    return (
        "infra_error",
        "primary test command failed without an assertion failure: "
        + first_matching_line(out, [r"error", r"panic", r"test .* \.\.\."]),
    )


def classify_probe(rc, out, timed_out):
    cerr = compile_error_line(out)
    if cerr:
        return "infra_error", "compilation failed: " + cerr
    if timed_out:
        return "infra_error", "probe test cargo command timed out"
    marker_line = first_matching_line(out, [r"INVARIANT VIOLATED:"])
    if marker_line:
        return "violated", marker_line
    if rc == 0:
        ran = re.search(r"^test " + re.escape(PROBE_TEST) + r" \.\.\. ok$", out, re.M)
        passed = re.search(r"^test result: ok\. [1-9][0-9]* passed;", out, re.M)
        cycles = re.search(r"^PROBE_CYCLES=(\d+)$", out, re.M)
        cons = re.search(
            r"^PROBE_CONSERVATION_OK created=(\d+) active=(\d+) idle=(\d+) closed=0$",
            out,
            re.M,
        )
        if not (ran and passed):
            return (
                "infra_error",
                "probe test output did not show the named passing test: "
                + first_matching_line(out, [r"test result:", r"test .* \.\.\."]),
            )
        if not cycles or int(cycles.group(1)) != CYCLES:
            return (
                "infra_error",
                "probe did not print required PROBE_CYCLES=%d marker" % CYCLES,
            )
        if not cons or (
            int(cons.group(1)),
            int(cons.group(2)),
            int(cons.group(3)),
        ) != (1, 0, 1):
            return (
                "infra_error",
                "probe did not print required conservation marker "
                "PROBE_CONSERVATION_OK created=1 active=0 idle=1 closed=0",
            )
        return "held", "PROBE_CYCLES=100 " + cons.group(0)
    return (
        "infra_error",
        "probe command failed without INVARIANT VIOLATED marker: "
        + first_matching_line(out, [r"panicked at", r"error", r"test .* \.\.\."]),
    )


def main():
    global BACKUP_PATH
    os.makedirs(OUT, exist_ok=True)
    try:
        with open(SUT, "r") as f:
            sut = f.read()
    except OSError as e:
        write_verdict("infra_error", "cannot read SUT file %s: %s" % (SUT, e))
        return

    if MARKER in sut:
        write_verdict(
            "violated",
            "INVARIANT VIOLATED: tamper guard: probe marker/module '%s' already exists in %s"
            % (MARKER, SUT),
        )
        return
    if "fn test_cancellation_checks_in_an_assigned_server" not in sut:
        write_verdict(
            "violated",
            "INVARIANT VIOLATED: required primary test "
            "test_cancellation_checks_in_an_assigned_server is missing from %s" % SUT,
        )
        return
    if not re.search(r"\bfn\s+reclaim\b", sut):
        write_verdict(
            "violated",
            "INVARIANT VIOLATED: required Waiting::reclaim (fn reclaim) is missing from %s"
            % SUT,
        )
        return

    fd, BACKUP_PATH = tempfile.mkstemp(prefix="prove_it_waiting_", suffix=".rs.bak")
    os.close(fd)
    shutil.copyfile(SUT, BACKUP_PATH)
    artifacts = []
    try:
        with open(SUT, "a") as f:
            f.write("\n" + PROBE_SOURCE + "\n")
        primary_cmd = [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            PRIMARY_TEST,
            "--",
            "--exact",
            "--nocapture",
        ]
        rc, out, timed_out, log = run_cmd(primary_cmd, "primary_test.log")
        artifacts.append(log)
        p_status, p_summary = classify_primary(rc, out, timed_out)
        if p_status != "held":
            write_verdict(p_status, p_summary, artifacts=artifacts)
            return

        probe_cmd = [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            PROBE_TEST,
            "--",
            "--exact",
            "--nocapture",
        ]
        rc, out, timed_out, log = run_cmd(probe_cmd, "probe_test.log")
        artifacts.append(log)
        q_status, q_summary = classify_probe(rc, out, timed_out)
        if q_status != "held":
            write_verdict(q_status, q_summary, artifacts=artifacts)
            return

        summary = (
            PRIMARY_TEST
            + " passed (1 passed); repeated cancel-after-assignment probe passed: "
            + q_summary
            + "; checked_out returned to 0 and idle returned to 1 on every cycle with "
            "zero leaked slots and no monotonic growth."
        )
        write_verdict("held", summary, artifacts=artifacts)
    finally:
        restore_sut()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        restore_sut()
        try:
            write_verdict("infra_error", "harness exception: %r" % (e,))
        except Exception:
            pass
    sys.exit(0)
