#!/usr/bin/env python3
"""Invariant harness for goal 01a2ce4a-5238-70cd-9b59-a30ef9480eb0.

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
PROBE = "pgdog/src/backend/pool/prove_it_waiter_invariant_probe.rs"
MARKER = "prove_it_waiter_invariant_probe"
PRIMARY = "backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server"
PROBE_PREFIX = "backend::pool::waiting::" + MARKER + "::"
PROBE_TESTS = [
    "prove_it_wait_future_drop_reclaims_while_waiting_alive",
    "prove_it_concurrent_cancel_put_conservation",
    "prove_it_remove_waiter_identity_duplicate_reused",
    "prove_it_checkin_validation_failure_closed_conservation",
    "prove_it_accounting_not_inflated_after_cancel_checkin",
]
AFFECTED = [
    "pgdog/src/backend/pool/waiting.rs",
    "pgdog/src/backend/pool/inner.rs",
    "pgdog/src/backend/pool/pool_impl.rs",
    "pgdog/src/backend/pool/taken.rs",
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
    print("summary:", str(summary)[:500])


def sig_handler(signum, frame):
    restore()
    write_verdict("harness_error", "harness terminated by signal %d before completion" % signum)
    sys.exit(0)


signal.signal(signal.SIGTERM, sig_handler)
signal.signal(signal.SIGINT, sig_handler)


def first_error_line(text):
    for line in text.splitlines():
        s = line.strip()
        if any(k in s for k in ("INVARIANT VIOLATED", "panicked at", "assertion", "FAILED")):
            return s[:300]
    lines = [l.strip() for l in text.splitlines() if l.strip()]
    return lines[-1][:300] if lines else "no output"


def main():
    global BACKUP
    log_path = os.path.join(OUT, "trial_1.log")
    os.makedirs(OUT, exist_ok=True)
    with open(log_path, "w") as f:
        f.write("== goal waiter/concurrency/accounting/local-CI invariant (seed=%d) ==\n" % SEED)
    artifacts = ["trial_1.log"]

    if not os.path.exists(WAITING) or not os.path.exists(INNER):
        write_verdict("harness_error", "precondition missing: %s or %s not found at repo root" %
                      (WAITING, INNER))
        return
    src = open(WAITING, errors="replace").read()
    if MARKER in src or os.path.exists(PROBE):
        write_verdict("violated",
                      "harness marker/module '%s' already present before injection (bypass attempt)" %
                      MARKER)
        return
    if "test_cancellation_checks_in_an_assigned_server" not in src:
        write_verdict("violated",
                      "spec-required primary test test_cancellation_checks_in_an_assigned_server is missing")
        return
    if "fn remove_waiter(" not in open(INNER, errors="replace").read():
        write_verdict("violated", "spec-required symbol Inner::remove_waiter is missing")
        return
    if "fn reclaim(" not in src:
        write_verdict("violated", "spec-required symbol Waiting::reclaim is missing")
        return

    BACKUP = os.path.join(OUT, ".waiting.rs.pristine")
    shutil.copyfile(WAITING, BACKUP)
    try:
        # Build egress guard + negative helper.
        work = os.path.join(OUT, ".work")
        os.makedirs(work, exist_ok=True)
        guard_so = os.path.join(work, "libegress_guard.so")
        neg = os.path.join(work, "egress_negative")
        cc = shutil.which("cc") or shutil.which("gcc") or shutil.which("clang")
        if not cc:
            write_verdict("harness_error", "no C compiler available for egress guard", artifacts)
            return
        for cmd, what in [
            ([cc, "-shared", "-fPIC", "-O2", "-o", guard_so,
              os.path.join(HERE, "egress_guard.c"), "-ldl"], "egress guard build"),
            ([cc, "-O2", "-o", neg, os.path.join(HERE, "egress_negative.c")], "egress negative build"),
        ]:
            p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               text=True, timeout=60)
            if p.returncode != 0:
                write_verdict("harness_error", "compilation failed: %s: %s" %
                              (what, p.stdout.strip()[:400]), artifacts)
                return

        # Inject probe as a child module of waiting.rs.
        shutil.copyfile(os.path.join(HERE, "probe_test.rs"), PROBE)
        with open(WAITING, "a") as f:
            f.write("\n#[cfg(test)]\nmod %s {\n"
                    "    include!(concat!(env!(\"CARGO_MANIFEST_DIR\"), "
                    "\"/src/backend/pool/prove_it_waiter_invariant_probe.rs\"));\n}\n" % MARKER)

        env_build = dict(os.environ)
        env_build["CARGO_INCREMENTAL"] = "0"
        env_build["CARGO_NET_OFFLINE"] = "true"
        cmd = ["cargo", "test", "-p", "pgdog", "--bin", "pgdog", "--no-run",
               "--offline", "--message-format=json-render-diagnostics"]
        try:
            p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               text=True, errors="replace", env=env_build, timeout=420)
        except subprocess.TimeoutExpired:
            write_verdict("harness_error", "timeout: cargo test build exceeded 420s", artifacts)
            return
        build_out = p.stdout or ""
        with open(log_path, "a") as f:
            f.write("=== BUILD rc=%d ===\n%s\n" % (p.returncode, build_out[-8000:]))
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
                write_verdict("harness_error", "compilation failed: " +
                              " | ".join(errs[:3]), artifacts)
            else:
                write_verdict("harness_error",
                              "cargo build failed without compiler diagnostics (rc=%d)" % p.returncode,
                              artifacts)
            return

        audit = os.path.join(work, "egress_clean.log")
        armed = os.path.join(work, "armed_clean.log")
        for f in (audit, armed):
            if os.path.exists(f):
                os.remove(f)

        def test_env():
            e = dict(os.environ)
            e["PROVE_IT_TRIAL_SEED"] = str(SEED)
            e["LD_PRELOAD"] = guard_so
            e["PROVE_IT_EGRESS_LOG"] = audit
            e["PROVE_IT_EGRESS_ARMED_LOG"] = armed
            return e

        all_out = ""
        processes = 0
        # Named primary test, 5 consecutive runs under armed egress guard.
        for i in range(5):
            try:
                p = subprocess.run([test_bin, "--exact", PRIMARY, "--nocapture",
                                    "--test-threads=1"], stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, text=True, errors="replace",
                                   env=test_env(), timeout=90)
            except subprocess.TimeoutExpired:
                write_verdict("harness_error", "timeout: primary test exceeded 90s", artifacts)
                return
            processes += 1
            all_out += "\n=== PRIMARY RUN %d rc=%d ===\n%s\n" % (i + 1, p.returncode, p.stdout)
            passed = re.search(r"^test %s \.\.\. ok$" % re.escape(PRIMARY), p.stdout, re.M)
            if p.returncode != 0 or not passed:
                with open(log_path, "a") as f:
                    f.write(all_out)
                if re.search(r"^test %s \.\.\. FAILED$" % re.escape(PRIMARY), p.stdout, re.M) \
                        and ("panicked at" in p.stdout or "assertion" in p.stdout):
                    write_verdict("violated",
                                  "primary test %s FAILED: %s" %
                                  (PRIMARY, first_error_line(p.stdout)), artifacts)
                else:
                    write_verdict("harness_error",
                                  "primary test %s did not execute/pass cleanly (rc=%d)" %
                                  (PRIMARY, p.returncode), artifacts)
                return

        # Probe suite (all five named tests), one process.
        try:
            p = subprocess.run([test_bin, PROBE_PREFIX, "--nocapture", "--test-threads=1"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               text=True, errors="replace", env=test_env(), timeout=180)
        except subprocess.TimeoutExpired:
            write_verdict("harness_error", "timeout: probe tests exceeded 180s", artifacts)
            return
        processes += 1
        all_out += "\n=== PROBES rc=%d ===\n%s\n" % (p.returncode, p.stdout)
        with open(log_path, "a") as f:
            f.write(all_out)

        # Egress checks.
        audit_text = open(audit, errors="replace").read() if os.path.exists(audit) else ""
        armed_lines = 0
        if os.path.exists(armed):
            armed_lines = sum(1 for l in open(armed, errors="replace") if "EGRESS_GUARD_ARMED" in l)
        if armed_lines < processes:
            write_verdict("harness_error",
                          "egress guard not armed in all test processes (armed=%d expected>=%d)" %
                          (armed_lines, processes), artifacts)
            return
        if audit_text.strip():
            write_verdict("violated",
                          "external egress attempted during local verification: %s" %
                          audit_text.strip().splitlines()[0][:300], artifacts)
            return

        # Negative egress control: guard must block simulated external calls.
        neg_audit = os.path.join(work, "egress_negative.log")
        if os.path.exists(neg_audit):
            os.remove(neg_audit)
        ne = dict(os.environ)
        ne["LD_PRELOAD"] = guard_so
        ne["PROVE_IT_EGRESS_LOG"] = neg_audit
        try:
            pn = subprocess.run([neg], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, errors="replace", env=ne, timeout=30)
        except subprocess.TimeoutExpired:
            write_verdict("harness_error", "timeout: egress negative helper exceeded 30s", artifacts)
            return
        neg_log = open(neg_audit, errors="replace").read() if os.path.exists(neg_audit) else ""
        if pn.returncode != 0 or "connect_rc=-1" not in pn.stdout or \
                "getaddrinfo_rc=0" in pn.stdout or "kind=connect" not in neg_log or \
                "kind=getaddrinfo" not in neg_log:
            write_verdict("harness_error",
                          "egress guard self-test failed (did not block simulated external calls): %s | %s" %
                          (pn.stdout.strip()[:200], neg_log.strip()[:200]), artifacts)
            return

        out = p.stdout
        failed = re.findall(r"^test (\S+) \.\.\. FAILED$", out, re.M)
        if not failed:
            # With --nocapture, libtest interleaves test stdout before the
            # trailing FAILED line; panic headers still name the test thread.
            failed = list(dict.fromkeys(
                re.findall(r"^thread '([^']+)'.*panicked at", out, re.M)))
        started = re.findall(
            r"^test (backend::pool::waiting::prove_it_waiter_invariant_probe::\S+) \.\.\.",
            out, re.M)
        m = re.search(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed", out)
        if "INVARIANT VIOLATED:" in out and (failed or p.returncode != 0):
            inv = [l.strip() for l in out.splitlines() if "INVARIANT VIOLATED:" in l][:2]
            write_verdict("violated", "failing test(s): %s; %s" %
                          (", ".join(failed) or "probe suite", " | ".join(inv)), artifacts)
            return
        if p.returncode != 0 or not m:
            write_verdict("harness_error",
                          "probe run failed without invariant marker (rc=%d): %s" %
                          (p.returncode, first_error_line(out)), artifacts)
            return
        if m.group(1) != "ok" or int(m.group(2)) < len(PROBE_TESTS) or int(m.group(3)) != 0:
            write_verdict("harness_error",
                          "unrecognized probe test result: %s" % m.group(0), artifacts)
            return
        missing = [n for n in PROBE_TESTS
                   if not any(t.endswith("::" + n) for t in started)]
        if missing:
            write_verdict("harness_error",
                          "probe tests did not execute: %s" % ", ".join(missing), artifacts)
            return
        if "PROBE_SEED seed=%d" % SEED not in out:
            write_verdict("harness_error", "probe output lacks PROBE_SEED matching trial seed", artifacts)
            return
        required_markers = [
            "WAIT_FUTURE_DROP_ITERATIONS 100",
            "WAIT_FUTURE_DROP_IMMEDIATE 25",
            "RACE_TRIALS 200",
            "RACE_LEAK_COUNTER n=0",
            "REMOVE_WAITER_CASES ok=5",
            "VALIDATION_FAILURE_OBSERVED 100",
            "CONSERVATION created=100 active=0 idle=0 closed=100 drift=0",
            "CONSERVATION_LEAK_COUNTER n=0",
            "ACCOUNTING_OK ",
        ]
        missing_markers = [mk for mk in required_markers if mk not in out]
        if missing_markers:
            write_verdict("harness_error",
                          "required probe markers missing: %s" % ", ".join(missing_markers),
                          artifacts)
            return

        write_verdict("held",
                      "invariant held: primary test %s passed 5/5; 5/5 probes passed "
                      "(100 wait-future-drop reclaims with Waiting alive, 25 immediate hand-offs, "
                      "200 concurrent cancel/put races, remove_waiter duplicate/reused identity, "
                      "100 check-in validation failures closed with conservation drift=0, "
                      "accounting not inflated); local-only egress audit empty, negative egress blocked" %
                      PRIMARY, artifacts)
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
