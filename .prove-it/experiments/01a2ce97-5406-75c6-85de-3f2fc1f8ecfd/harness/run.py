#!/usr/bin/env python3
"""Invariant harness for goal 01a2c961-93ab-74e3-8097-eeba2c137bec.

Always writes $PROVE_IT_OUTPUT_DIR/verdict.json and exits 0.
Outcomes: held | violated | harness_error.
"""
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time

OUT = os.environ.get("PROVE_IT_OUTPUT_DIR", os.path.abspath("prove-it-output"))
HERE = os.path.dirname(os.path.abspath(__file__))
START = time.monotonic()

WAITING = "pgdog/src/backend/pool/waiting.rs"
INNER = "pgdog/src/backend/pool/inner.rs"
POOL_IMPL = "pgdog/src/backend/pool/pool_impl.rs"
PROBE = "pgdog/src/backend/pool/prove_it_immediate_handoff_probe.rs"
MARKER = "prove_it_immediate_handoff_probe"

PRIMARY_IMMEDIATE = (
    "backend::pool::waiting::tests::"
    "test_dropped_waiter_after_immediate_hand_off_checks_in_server"
)
PRIMARY_QUEUED = (
    "backend::pool::waiting::tests::"
    "test_dropped_waiter_after_hand_off_checks_in_server"
)
PROBE_PREFIX = "backend::pool::waiting::" + MARKER + "::"
PROBE_TESTS = [
    "prove_it_immediate_handoff_drop_exact_server_conservation",
    "prove_it_queued_drop_cancel_and_handoff_conservation",
    "prove_it_queued_wait_future_drop_reclaims_exact_server",
]

AFFECTED = [
    "pgdog/src/backend/pool/waiting.rs",
    "pgdog/src/backend/pool/inner.rs",
    "pgdog/src/backend/pool/pool_impl.rs",
    "pgdog/src/backend/pool/state.rs",
    "pgdog/src/backend/pool/guard.rs",
]

try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except (TypeError, ValueError):
    HOST_SEED = 0
SEED = (HOST_SEED % (1 << 32)) * 1_000_003 + 1

BACKUP = None
RESTORED = False


def restore():
    global RESTORED
    if RESTORED:
        return
    RESTORED = True
    if BACKUP and os.path.exists(BACKUP):
        try:
            shutil.copyfile(BACKUP, WAITING)
        except OSError:
            pass
    try:
        if os.path.exists(PROBE):
            os.remove(PROBE)
    except OSError:
        pass


def write_verdict(outcome, summary, artifacts=()):
    duration = int((time.monotonic() - START) * 1000)
    verdict = {
        "schema_version": 1,
        "mode": "invariant",
        "early_aborted_on_violation": False,
        "trials": [{
            "trial": 1,
            "outcome": outcome,
            "seed": SEED,
            "duration_ms": duration,
            "summary": str(summary)[:1800],
        }],
        "failing_seeds": [SEED] if outcome == "violated" else [],
        "observed_affected_paths": AFFECTED,
        "findings": None,
        "artifacts": list(artifacts),
        "evaluated_assumptions": [{
            "assumption_id": "ppw-a1",
            "status": {"held": "held", "violated": "falsified"}.get(outcome, "unverified"),
            "evidence": str(summary)[:600],
        }],
    }
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "verdict.json"), "w") as fh:
        json.dump(verdict, fh, indent=2)
    print("outcome:", outcome)
    print("summary:", str(summary)[:600])


def sig_handler(signum, frame):
    restore()
    write_verdict(
        "harness_error",
        "harness terminated by signal %d before completion" % signum,
    )
    sys.exit(0)


signal.signal(signal.SIGTERM, sig_handler)
signal.signal(signal.SIGINT, sig_handler)


def first_error_line(text):
    for line in text.splitlines():
        s = line.strip()
        if "INVARIANT VIOLATED:" in s:
            return s[:350]
    for line in text.splitlines():
        s = line.strip()
        if any(k in s for k in ("panicked at", "assertion", "FAILED")):
            return s[:350]
    lines = [l.strip() for l in text.splitlines() if l.strip()]
    return lines[-1][:350] if lines else "no output"


def parse_conservation(text, label):
    m = re.search(
        r"^%s created=(\d+) active=(\d+) idle=(\d+) closed=(\d+) drift=(-?\d+)$"
        % re.escape(label),
        text,
        re.M,
    )
    if not m:
        return None, "missing %s marker" % label
    created, active, idle, closed, drift = [int(x) for x in m.groups()]
    if created <= 0:
        return None, "%s created count is not positive" % label
    if closed != 0:
        return None, "%s expected closed=0, got %d" % (label, closed)
    if drift != 0:
        return None, "%s drift=%d" % (label, drift)
    if created != active + idle + closed:
        return None, (
            "%s conservation mismatch: created=%d active=%d idle=%d closed=%d"
            % (label, created, active, idle, closed)
        )
    return (created, active, idle, closed, drift), None


def main():
    global BACKUP
    log_path = os.path.join(OUT, "trial_1.log")
    os.makedirs(OUT, exist_ok=True)
    with open(log_path, "w") as fh:
        fh.write("== goal dropped waiter after immediate hand-off (seed=%d) ==\n" % SEED)
    artifacts = ["trial_1.log"]

    if not all(os.path.exists(p) for p in (WAITING, INNER, POOL_IMPL)):
        write_verdict(
            "harness_error",
            "precondition missing: waiting.rs, inner.rs, or pool_impl.rs not found at repo root",
            artifacts,
        )
        return

    src = open(WAITING, errors="replace").read()
    if MARKER in src or os.path.exists(PROBE):
        write_verdict(
            "violated",
            "tamper guard: harness marker/module '%s' already present before injection" % MARKER,
            artifacts,
        )
        return

    if "fn test_dropped_waiter_after_immediate_hand_off_checks_in_server(" not in src:
        write_verdict(
            "violated",
            "spec-required primary test test_dropped_waiter_after_immediate_hand_off_checks_in_server is missing",
            artifacts,
        )
        return
    if "fn test_dropped_waiter_after_hand_off_checks_in_server(" not in src:
        write_verdict(
            "violated",
            "spec-required primary test test_dropped_waiter_after_hand_off_checks_in_server is missing",
            artifacts,
        )
        return

    inner_src = open(INNER, errors="replace").read()
    if "fn remove_waiter(" not in inner_src:
        write_verdict(
            "violated",
            "spec-required symbol Inner::remove_waiter is missing",
            artifacts,
        )
        return
    if "fn put(" not in inner_src:
        write_verdict("violated", "spec-required symbol Inner::put is missing", artifacts)
        return
    pool_src = open(POOL_IMPL, errors="replace").read()
    if "fn checkin(" not in pool_src:
        write_verdict("violated", "spec-required symbol Pool::checkin is missing", artifacts)
        return

    BACKUP = os.path.join(OUT, ".waiting.rs.pristine")
    shutil.copyfile(WAITING, BACKUP)
    try:
        # Inject the probe as a child module of waiting.rs and always restore.
        shutil.copyfile(os.path.join(HERE, "probe_test.rs"), PROBE)
        with open(WAITING, "a") as fh:
            fh.write(
                "\n#[cfg(test)]\nmod %s {\n"
                "    include!(concat!(env!(\"CARGO_MANIFEST_DIR\"), "
                "\"/src/backend/pool/prove_it_immediate_handoff_probe.rs\"));\n}\n"
                % MARKER
            )

        env_build = dict(os.environ)
        env_build["CARGO_NET_OFFLINE"] = "true"
        env_build["RUST_MIN_STACK"] = "4194304"
        cmd = [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            "--no-run",
            "--offline",
            "--message-format=json-render-diagnostics",
        ]
        try:
            p = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                errors="replace",
                env=env_build,
                timeout=600,
            )
        except subprocess.TimeoutExpired:
            write_verdict("harness_error", "timeout: cargo test build exceeded 600s", artifacts)
            return

        build_out = p.stdout or ""
        with open(log_path, "a") as fh:
            fh.write("=== BUILD rc=%d ===\n%s\n" % (p.returncode, build_out[-12000:]))

        test_bin = None
        for line in build_out.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                msg = json.loads(line)
            except Exception:
                continue
            if msg.get("reason") == "compiler-artifact":
                exe = msg.get("executable")
                tgt = (msg.get("target") or {}).get("name")
                if exe and tgt == "pgdog":
                    test_bin = exe

        if p.returncode != 0 or not test_bin:
            errs = re.findall(r"error(?:\[E\d+\])?:.*", build_out)
            if re.search(r"error\[E\d+\]", build_out) or errs:
                write_verdict(
                    "harness_error",
                    "compilation failed: " + " | ".join(errs[:3]),
                    artifacts,
                )
            else:
                write_verdict(
                    "harness_error",
                    "cargo build failed without compiler diagnostics (rc=%d)" % p.returncode,
                    artifacts,
                )
            return

        def test_env():
            e = dict(os.environ)
            e["PROVE_IT_TRIAL_SEED"] = str(SEED)
            return e

        log_chunks = []

        def run_named_test(full_name, label):
            """Run one exact test; return ('ok', out) | ('failed', detail) | ('error', detail)."""
            try:
                proc = subprocess.run(
                    [test_bin, "--exact", full_name, "--show-output", "--test-threads=1"],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    errors="replace",
                    env=test_env(),
                    timeout=120,
                )
            except subprocess.TimeoutExpired:
                return "error", "timeout: %s exceeded 120s" % label
            out = proc.stdout or ""
            log_chunks.append("\n=== %s rc=%d ===\n%s\n" % (label, proc.returncode, out))
            ok_line = re.search(r"^test %s \.\.\. ok$" % re.escape(full_name), out, re.M)
            fail_line = re.search(r"^test %s \.\.\. FAILED$" % re.escape(full_name), out, re.M)
            result_line = re.search(
                r"^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed", out, re.M
            )
            if proc.returncode == 0 and ok_line and result_line:
                if result_line.group(1) != "ok":
                    return "error", "%s unrecognized result line: %s" % (
                        label, result_line.group(0)
                    )
                if int(result_line.group(2)) < 1 or int(result_line.group(3)) != 0:
                    return "error", "%s did not execute exactly one passing test: %s" % (
                        label, result_line.group(0)
                    )
                return "ok", out
            if fail_line and (
                "INVARIANT VIOLATED:" in out or "assertion" in out or "panicked at" in out
            ):
                return "failed", "failing test %s: %s" % (full_name, first_error_line(out))
            if proc.returncode != 0 or not result_line:
                return "error", "%s did not execute/pass cleanly (rc=%d): %s" % (
                    label, proc.returncode, first_error_line(out)
                )
            return "error", "zero executed tests for %s: %s" % (label, first_error_line(out))

        # 1. Named primary immediate hand-off test, three consecutive runs.
        for run_idx in range(3):
            status, detail = run_named_test(PRIMARY_IMMEDIATE, "PRIMARY_IMMEDIATE_%d" % (run_idx + 1))
            if status == "failed":
                with open(log_path, "a") as fh:
                    fh.write("".join(log_chunks))
                write_verdict("violated", detail, artifacts)
                return
            if status != "ok":
                with open(log_path, "a") as fh:
                    fh.write("".join(log_chunks))
                write_verdict("harness_error", detail, artifacts)
                return

        # 2. Sibling queued hand-off primary test (requirement names both).
        status, detail = run_named_test(PRIMARY_QUEUED, "PRIMARY_QUEUED")
        if status == "failed":
            with open(log_path, "a") as fh:
                fh.write("".join(log_chunks))
            write_verdict("violated", detail, artifacts)
            return
        if status != "ok":
            with open(log_path, "a") as fh:
                fh.write("".join(log_chunks))
            write_verdict("harness_error", detail, artifacts)
            return

        # 3. Injected probes, each run exactly once with --exact.
        probe_outputs = []
        for name in PROBE_TESTS:
            full_name = PROBE_PREFIX + name
            status, detail = run_named_test(full_name, "PROBE_" + name)
            if status == "failed":
                with open(log_path, "a") as fh:
                    fh.write("".join(log_chunks))
                write_verdict("violated", detail, artifacts)
                return
            if status != "ok":
                with open(log_path, "a") as fh:
                    fh.write("".join(log_chunks))
                write_verdict("harness_error", detail, artifacts)
                return
            probe_outputs.append(detail)

        with open(log_path, "a") as fh:
            fh.write("".join(log_chunks))

        combined = "\n".join(probe_outputs)
        if ("PROBE_SEED seed=%d" % SEED) not in combined:
            write_verdict(
                "harness_error",
                "probe output lacks PROBE_SEED matching trial seed %d" % SEED,
                artifacts,
            )
            return

        required_markers = [
            "IMMEDIATE_DROP_TRIALS 100",
            "IMMEDIATE_DROP_OK 100",
            "IMMEDIATE_DROP_LEAK_COUNTER n=0",
            "QUEUED_CANCEL_TRIALS 25",
            "QUEUED_HANDOFF_TRIALS 25",
            "QUEUED_DROP_OK 50",
            "QUEUED_DROP_LEAK_COUNTER n=0",
            "QUEUED_WAIT_FUTURE_TRIALS 25",
            "QUEUED_WAIT_FUTURE_OK 25",
            "QUEUED_WAIT_FUTURE_LEAK_COUNTER n=0",
        ]
        missing_markers = [mk for mk in required_markers if mk not in combined]
        if missing_markers:
            write_verdict(
                "harness_error",
                "required probe markers missing: %s" % ", ".join(missing_markers),
                artifacts,
            )
            return

        for label in (
            "CONSERVATION_IMMEDIATE",
            "CONSERVATION_QUEUED",
            "CONSERVATION_WAIT_FUTURE",
        ):
            parsed, err = parse_conservation(combined, label)
            if err:
                write_verdict("harness_error", err, artifacts)
                return

        write_verdict(
            "held",
            "invariant held: primary test %s passed 3/3 and sibling queued hand-off test passed; "
            "all 3 injected probes passed: 100 immediate hand-off drops restored the exact "
            "handed-off server to idle with active returning to pre-checkout value, empty waiter "
            "queue and created==active+idle+closed drift=0; 25 queued cancellations + 25 queued "
            "hand-off drops conserved exact servers with drift=0; 25 wait-future drops with "
            "Waiting alive reclaimed exact servers with drift=0" % PRIMARY_IMMEDIATE,
            artifacts,
        )
    except Exception as exc:
        write_verdict("harness_error", "harness exception: %s: %s" % (type(exc).__name__, exc))
    finally:
        restore()


if __name__ == "__main__":
    try:
        main()
    finally:
        restore()
    if not os.path.exists(os.path.join(OUT, "verdict.json")):
        write_verdict("harness_error", "harness exited without writing verdict")
    sys.exit(0)
