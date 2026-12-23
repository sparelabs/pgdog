#!/bin/sh
# Proof-of-It harness: falsify hypothesis 01a2a2aa-abd0-755e-b576-66604c903711
# (ppw-a1: cancelled/dropped waiters check assigned servers back in; pool conservation).
set -u

OUT="${PROVE_IT_OUTPUT_DIR:-.}"
export PROVE_IT_OUTPUT_DIR="$OUT"
HOST_SEED="${PROVE_IT_TRIAL_SEED:-0}"
export HOST_SEED
HERE="$(dirname "$0")"
export HERE

mkdir -p "$OUT"

python3 - <<'PY'
import json, os, re, shutil, subprocess, sys, time

OUT = os.environ["PROVE_IT_OUTPUT_DIR"]
HOST_SEED = int(os.environ.get("HOST_SEED", "0"))
HERE = os.environ["HERE"]
MARKER = "prove_it_cancellation_checkin"
SUT = "pgdog/src/backend/pool/mod.rs"
PROBE_DIR = "pgdog/src/backend/pool/" + MARKER
TRIALS = 3

AFFECTED = ["pgdog/src/backend/pool/waiting.rs", "pgdog/src/backend/pool/inner.rs"]

def write_verdict(trials, failing_seeds, artifacts):
    data = {
        "schema_version": 1,
        "mode": "invariant",
        "early_aborted_on_violation": False,
        "trials": trials,
        "failing_seeds": failing_seeds,
        "observed_affected_paths": AFFECTED,
        "findings": None,
        "artifacts": artifacts,
    }
    with open(os.path.join(OUT, "verdict.json"), "w") as f:
        json.dump(data, f, indent=2)

def infra_trial(i, seed, msg, started):
    return {"trial": i, "outcome": "infra_error", "seed": seed,
            "duration_ms": int((time.time() - started) * 1000), "summary": msg}

def first_err_line(text):
    for line in text.splitlines():
        if re.search(r"error(\[E\d+\])?:", line) or "panicked at" in line or "assertion" in line:
            return line.strip()[:300]
    for line in text.splitlines():
        if line.strip():
            return line.strip()[:300]
    return "no output"

def run_cmd(cmd, logfile):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    out = (p.stdout or "") + "\n" + (p.stderr or "")
    with open(logfile, "w") as f:
        f.write("$ " + " ".join(cmd) + "\nexit=" + str(p.returncode) + "\n" + out)
    return p.returncode, out

def classify(rc, out):
    # Returns (status, detail). status in held|violated|infra_error
    m = re.search(r"test result: ok\. ([0-9]+) passed", out)
    if rc == 0 and m and int(m.group(1)) >= 1:
        return "held", ""
    if "test result: FAILED" in out or re.search(r"test result: ok\. 0 passed", out):
        if "test result: ok. 0 passed" in out and "FAILED" not in out:
            return "violated", "0 tests executed for filter (test/symbol missing): " + first_err_line(out)
        return "violated", first_err_line(out)
    if re.search(r"error\[E\d+\]|error: could not compile|error: expected|cannot find", out):
        return "infra_error", "compilation failed: " + first_err_line(out)
    if rc != 0:
        return "infra_error", "cargo/test command failed without compiler diagnostics or test failures: " + first_err_line(out)
    return "infra_error", "unrecognized cargo test output: " + first_err_line(out)

def main():
    # Tamper guard: marker must not pre-exist in the SUT file.
    try:
        with open(SUT) as f:
            sut = f.read()
    except OSError as e:
        trials = [infra_trial(1, 0, "cannot read SUT file %s: %s" % (SUT, e), time.time())]
        write_verdict(trials, [], [])
        return
    if MARKER in sut:
        trials = [{"trial": 1, "outcome": "violated", "seed": HOST_SEED,
                   "duration_ms": 0,
                   "summary": "harness marker '%s' already present in %s before injection (tamper guard)" % (MARKER, SUT)}]
        write_verdict(trials, [HOST_SEED], [])
        return

    backup = SUT + ".prove-it-backup"
    shutil.copyfile(SUT, backup)
    trials, failing, artifacts = [], [], []
    try:
        # Inject probe module.
        os.makedirs(PROBE_DIR, exist_ok=True)
        shutil.copyfile(os.path.join(HERE, MARKER + "_test.rs"),
                        os.path.join(PROBE_DIR, "mod.rs"))
        with open(SUT, "a") as f:
            f.write("\n#[cfg(test)]\nmod %s;\n" % MARKER)

        # Build once; classify build failures.
        t0 = time.time()
        rc, out = run_cmd(["cargo", "test", "-p", "pgdog", "--bin", "pgdog", "--no-run"],
                          os.path.join(OUT, "build.log"))
        artifacts.append("build.log")
        if rc != 0:
            status, detail = classify(rc, out)
            msg = detail if status == "infra_error" else "compilation failed: " + detail
            for i in range(1, TRIALS + 1):
                seed = (HOST_SEED % (1 << 32)) * 1_000_003 + i
                trials.append(infra_trial(i, seed, msg, t0))
                if status == "violated":
                    failing.append(seed)
            write_verdict(trials, failing, artifacts)
            return

        primary = ["cargo", "test", "-p", "pgdog", "--bin", "pgdog", "--",
                   "backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server",
                   "--exact"]
        probe = ["cargo", "test", "-p", "pgdog", "--bin", "pgdog", "--",
                 "backend::pool::" + MARKER]

        for i in range(1, TRIALS + 1):
            t0 = time.time()
            seed = (HOST_SEED % (1 << 32)) * 1_000_003 + i
            log = "trial_%d.log" % i
            artifacts.append(log)
            statuses, details = [], []
            for cmd in (primary, probe):
                try:
                    rc, out = run_cmd(cmd, os.path.join(OUT, log))
                except subprocess.TimeoutExpired:
                    statuses.append("infra_error")
                    details.append("timeout running: " + " ".join(cmd))
                    continue
                s, d = classify(rc, out)
                statuses.append(s)
                details.append(d)
            if "infra_error" in statuses:
                outcome = "infra_error"
                summary = "infra_error: " + "; ".join([d for s, d in zip(statuses, details) if s == "infra_error"])
            elif "violated" in statuses:
                outcome = "violated"
                failing.append(seed)
                summary = "invariant violated: " + "; ".join([d for s, d in zip(statuses, details) if s == "violated"])
            else:
                outcome = "held"
                summary = "primary test test_cancellation_checks_in_an_assigned_server passed (1 test) and injected probe %s passed (1 test): cancelled waiter checked assigned server back in, checked_out=0 idle=1" % MARKER
            trials.append({"trial": i, "outcome": outcome, "seed": seed,
                           "duration_ms": int((time.time() - t0) * 1000),
                           "summary": summary[:500]})
        write_verdict(trials, failing, artifacts)
    except Exception as e:  # never leave without a valid verdict
        trials = [infra_trial(1, HOST_SEED, "harness error: %s" % e, time.time())]
        write_verdict(trials, [], artifacts)
    finally:
        # Restore SUT and remove injected probe.
        if os.path.exists(backup):
            shutil.move(backup, SUT)
        if os.path.isdir(PROBE_DIR):
            shutil.rmtree(PROBE_DIR, ignore_errors=True)

main()
PY

exit 0
