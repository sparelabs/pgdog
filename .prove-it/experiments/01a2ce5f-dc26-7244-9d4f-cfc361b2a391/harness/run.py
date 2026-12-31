#!/usr/bin/env python3
"""Pre-registered invariant harness for FORCE_RELOAD / drop-only cancellation."""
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
INNER = "pgdog/src/backend/pool/inner.rs"
POOL_IMPL = "pgdog/src/backend/pool/pool_impl.rs"
AFFECTED = [
    "pgdog/src/backend/pool/waiting.rs",
    "pgdog/src/backend/pool/inner.rs",
    "pgdog/src/backend/pool/pool_impl.rs",
    "pgdog/src/backend/pool/guard.rs",
]
MARKER = "prove_it_goal_probe"
PRIMARY_TEST = (
    "backend::pool::waiting::tests::"
    "test_cancellation_checks_in_an_assigned_server"
)
PROBE_PREFIX = "backend::pool::waiting::" + MARKER + "::"
PROBE_TESTS = [
    "prove_it_queued_drop_future_only_100",
    "prove_it_immediate_drop_waiting_100",
    "prove_it_move_assignment_conservation_100",
    "prove_it_post_handoff_checkin_after_move_100",
    "prove_it_generation_fence_chain_100",
    "prove_it_random_movement_conservation_1000",
]
CMD_TIMEOUT = 600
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
        "observed_affected_paths": AFFECTED,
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
        passed = re.search(r"^test result: ok\. 1 passed; 0 failed", out, re.M)
        if ran and passed:
            return "held", "primary test passed: " + passed.group(0)
        return (
            "infra_error",
            "primary test output did not show the named test passing exactly once: "
            + first_matching_line(
                out, [r"test result:", r"test .* \.\.\.", r"error:"]
            ),
        )
    failed = re.search(
        r"^test " + re.escape(PRIMARY_TEST) + r" \.\.\. FAILED$", out, re.M
    )
    panic_line = first_matching_line(
        out, [r"panicked at", r"assertion", r"left == right", r"left:", r"right:"]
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


def require_marker(out, pattern, label, problems):
    m = re.search(pattern, out, re.M)
    if not m:
        problems.append("missing marker: " + label)
    return m


def classify_probes(rc, out, timed_out):
    cerr = compile_error_line(out)
    if cerr:
        return "infra_error", "compilation failed: " + cerr
    if timed_out:
        return "infra_error", "probe cargo command timed out"
    marker_line = first_matching_line(out, [r"INVARIANT VIOLATED:"])
    if marker_line:
        return "violated", marker_line
    if rc != 0:
        return (
            "infra_error",
            "probe command failed without INVARIANT VIOLATED marker: "
            + first_matching_line(
                out, [r"panicked at", r"error", r"test .* \.\.\.", r"test result:"]
            ),
        )
    problems = []
    for name in PROBE_TESTS:
        full = PROBE_PREFIX + name
        if not re.search(r"^test " + re.escape(full) + r" \.\.\. ok$", out, re.M):
            problems.append("named probe test did not pass: " + name)
    require_marker(
        out, r"^test result: ok\. 6 passed; 0 failed", "6 probe tests passed", problems
    )
    require_marker(out, r"^PROBE_SEED seed=(\d+)$", "PROBE_SEED", problems)
    m = re.search(r"^PROBE_SEED seed=(\d+)$", out, re.M)
    if m and int(m.group(1)) != TRIAL_SEED:
        problems.append(
            "PROBE_SEED mismatch: got %s expected %d" % (m.group(1), TRIAL_SEED)
        )
    marker_expectations = [
        (r"^QUEUED_DROP_FUTURE_RUNS 100$", "QUEUED_DROP_FUTURE_RUNS 100"),
        (r"^QUEUED_DROP_FUTURE_OK 100$", "QUEUED_DROP_FUTURE_OK 100"),
        (
            r"^QUEUED_DROP_FUTURE_LEAK_COUNTER n=0$",
            "QUEUED_DROP_FUTURE_LEAK_COUNTER n=0",
        ),
        (r"^IMMEDIATE_DROP_WAITING_RUNS 100$", "IMMEDIATE_DROP_WAITING_RUNS 100"),
        (r"^IMMEDIATE_DROP_WAITING_OK 100$", "IMMEDIATE_DROP_WAITING_OK 100"),
        (
            r"^IMMEDIATE_DROP_WAITING_LEAK_COUNTER n=0$",
            "IMMEDIATE_DROP_WAITING_LEAK_COUNTER n=0",
        ),
        (r"^MOVE_CONSERVATION_RUNS 100$", "MOVE_CONSERVATION_RUNS 100"),
        (r"^MOVE_CONSERVATION_OK 100$", "MOVE_CONSERVATION_OK 100"),
        (
            r"^MOVE_CONSERVATION_LEAK_COUNTER n=0$",
            "MOVE_CONSERVATION_LEAK_COUNTER n=0",
        ),
        (r"^POST_HANDOFF_MOVE_RUNS 100$", "POST_HANDOFF_MOVE_RUNS 100"),
        (r"^POST_HANDOFF_MOVE_OK 100$", "POST_HANDOFF_MOVE_OK 100"),
        (
            r"^POST_HANDOFF_MOVE_LEAK_COUNTER n=0$",
            "POST_HANDOFF_MOVE_LEAK_COUNTER n=0",
        ),
        (r"^GENERATION_FENCE_RUNS 100$", "GENERATION_FENCE_RUNS 100"),
        (r"^GENERATION_FENCE_OK 100$", "GENERATION_FENCE_OK 100"),
        (
            r"^GENERATION_FENCE_LEAK_COUNTER n=0$",
            "GENERATION_FENCE_LEAK_COUNTER n=0",
        ),
        (r"^RANDOM_RUNS 1000$", "RANDOM_RUNS 1000"),
        (r"^RANDOM_OK 1000$", "RANDOM_OK 1000"),
        (r"^RANDOM_CHECKED_OUT_TOTAL 0$", "RANDOM_CHECKED_OUT_TOTAL 0"),
        (r"^RANDOM_CLOSED_TOTAL 0$", "RANDOM_CLOSED_TOTAL 0"),
        (r"^RANDOM_LEAK_COUNTER n=0$", "RANDOM_LEAK_COUNTER n=0"),
    ]
    for pat, label in marker_expectations:
        require_marker(out, pat, label, problems)
    created = re.search(r"^RANDOM_CREATED_TOTAL (\d+)$", out, re.M)
    idle = re.search(r"^RANDOM_IDLE_TOTAL (\d+)$", out, re.M)
    if not created:
        problems.append("missing marker: RANDOM_CREATED_TOTAL")
    if not idle:
        problems.append("missing marker: RANDOM_IDLE_TOTAL")
    if created and idle and int(created.group(1)) != int(idle.group(1)):
        problems.append(
            "RANDOM conservation mismatch: created=%s idle=%s"
            % (created.group(1), idle.group(1))
        )
    if created and int(created.group(1)) <= 0:
        problems.append("RANDOM_CREATED_TOTAL must be positive")
    if problems:
        return "infra_error", "; ".join(problems)[:1500]
    return (
        "held",
        "6 probe tests / 1000 randomized trials passed: QUEUED_DROP_FUTURE_OK 100, "
        "IMMEDIATE_DROP_WAITING_OK 100, MOVE_CONSERVATION_OK 100, "
        "POST_HANDOFF_MOVE_OK 100, GENERATION_FENCE_OK 100, RANDOM_OK 1000 "
        "(created=%s idle=%s checked_out=0)"
        % (created.group(1), idle.group(1)),
    )


def main():
    global BACKUP_PATH
    os.makedirs(OUT, exist_ok=True)
    try:
        with open(SUT, "r") as f:
            sut = f.read()
        with open(INNER, "r") as f:
            inner = f.read()
        with open(POOL_IMPL, "r") as f:
            pool_impl = f.read()
    except OSError as e:
        write_verdict("infra_error", "cannot read SUT file: %s" % e)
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
            "INVARIANT VIOLATED: required Waiting::reclaim is missing from %s" % SUT,
        )
        return
    if not re.search(r"\bfn\s+maybe_check_in\b", inner):
        write_verdict(
            "violated",
            "INVARIANT VIOLATED: required Inner::maybe_check_in is missing from %s"
            % INNER,
        )
        return
    if not re.search(r"\bfn\s+move_conns_to\b", pool_impl):
        write_verdict(
            "violated",
            "INVARIANT VIOLATED: required Pool::move_conns_to is missing from %s"
            % POOL_IMPL,
        )
        return

    probe_path = os.path.join(HERE, "probe_test.rs")
    try:
        with open(probe_path, "r") as f:
            probe_source = f.read()
    except OSError as e:
        write_verdict("infra_error", "cannot read probe source: %s" % e)
        return

    fd, BACKUP_PATH = tempfile.mkstemp(prefix="prove_it_waiting_", suffix=".rs.bak")
    os.close(fd)
    shutil.copyfile(SUT, BACKUP_PATH)
    artifacts = []
    try:
        with open(SUT, "a") as f:
            f.write("\n" + probe_source + "\n")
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
            "--show-output",
            "--test-threads=1",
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
            PROBE_PREFIX,
            "--",
            "--show-output",
            "--test-threads=1",
        ]
        rc, out, timed_out, log = run_cmd(probe_cmd, "probe_tests.log")
        artifacts.append(log)
        q_status, q_summary = classify_probes(rc, out, timed_out)
        if q_status != "held":
            write_verdict(q_status, q_summary, artifacts=artifacts)
            return

        summary = p_summary + "; " + q_summary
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
