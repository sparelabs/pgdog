#!/usr/bin/env python3
"""Prove-it harness: ppw-a1 / pgdog-cancellation-checks-in-assigned-server.

Runs at the repository root.  Before injecting any probe, it builds the
unmodified pgdog test binary and runs the exact repository primary test
`test_cancellation_checks_in_an_assigned_server` 20 consecutive times to
capture the pre-instrumentation reference outcome.  It then injects a
temporary oracle probe module into pgdog/src/backend/pool/mod.rs, builds the
probe test binary, and per trial (3 trials):
  * runs the repository primary test 20 consecutive times on the unmodified
    clean binary;
  * runs 1000 randomized occupy/release conservation trials on mock servers;
  * runs 100 max=1 dropped-waiter-future check-in scenarios;
  * runs 100 max=1 wait-future-only drop scenarios (keeping `Waiting` alive)
    that isolate WaitCancellationGuard::drop from Waiting::drop.
If all clean trials hold, builds once more with the cancellation check-in
removed and requires both drop oracles to emit non-zero leak counters.
Source files are restored on every exit path and the waiting.rs sha256 is
checked before/after (plus `git diff` when .git metadata is available).
Always writes result_record.json and $PROVE_IT_OUTPUT_DIR/verdict.json.
"""

import hashlib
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
BUDGET = 1740  # seconds; trial_timeout_seconds is 1800
TRIALS = 3

POOL = "pgdog/src/backend/pool"
MOD = f"{POOL}/mod.rs"
WAITING = f"{POOL}/waiting.rs"
INNER = f"{POOL}/inner.rs"
PROBE_MOD = "prove_it_cancellation_reference_probe"
PROBE = f"{POOL}/{PROBE_MOD}.rs"

PRIMARY_TEST = (
    "backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server"
)
ORACLE_TEST = f"backend::pool::{PROBE_MOD}::prove_it_oracle_conservation_1000"
DROP_TEST = f"backend::pool::{PROBE_MOD}::prove_it_drop_100_max1"
WAIT_FUTURE_TEST = (
    f"backend::pool::{PROBE_MOD}::prove_it_wait_future_only_drop_100"
)

COMMIT_SHA = "e51f3d6caa34a75537b860e289af6cd63d48af8e"
SOURCE_COMMIT = "20c05dde"
IMAGE_DIGEST = (
    "sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7"
)
IMAGE_REF = (
    "registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@"
    + IMAGE_DIGEST
)

AFFECTED = [
    WAITING,
    INNER,
    f"{POOL}/pool_impl.rs",
    f"{POOL}/guard.rs",
    MOD,
]
EGRESS_LOG = os.path.join(OUT, "egress_audit.log")
EGRESS_SO = None

try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except ValueError:
    HOST_SEED = 0


class Infra(Exception):
    pass


class Violation(Exception):
    pass


def trial_seed(i):
    return (HOST_SEED % (1 << 32)) * 1_000_003 + i


def trial(i, outcome, summary, started=None):
    ms = int((time.monotonic() - started) * 1000) if started else 0
    return {
        "trial": i,
        "outcome": outcome,
        "seed": trial_seed(i),
        "duration_ms": ms,
        "summary": summary[:1800],
    }


def read(path):
    with open(path, "r", errors="replace") as f:
        return f.read()


def write(path, text):
    with open(path, "w") as f:
        f.write(text)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def git_state(relpath):
    """Return git diff status for relpath, or available=False without .git."""
    if not os.path.exists(".git") or not shutil.which("git"):
        return {"available": False, "diff_empty": None, "diff": ""}
    rc, out = run(["git", "diff", "--", relpath], 30)
    if rc is None or rc not in (0, 1):
        return {"available": False, "diff_empty": None, "diff": ""}
    text = out[:1200]
    return {"available": True, "diff_empty": text.strip() == "", "diff": text}


def source_integrity_report(before_sha, before_git):
    after_sha = sha256_file(WAITING) if os.path.exists(WAITING) else None
    after_git = git_state(WAITING)
    return {
        "waiting_rs_path": WAITING,
        "sha256_before": before_sha,
        "sha256_after": after_sha,
        "sha256_unchanged": before_sha is not None and after_sha == before_sha,
        "git_available": after_git["available"],
        "git_diff_before": before_git,
        "git_diff_after": after_git,
        "git_diff_empty": (
            after_git["diff_empty"] if after_git["available"] else None
        ),
    }


def first_line(text, limit=300):
    for line in text.splitlines():
        if line.strip():
            return line.strip()[:limit]
    return "no output"


def run(cmd, limit, env=None, cwd=None):
    """Run cmd with a time limit. Returns (rc, output); rc is None on timeout."""
    limit = min(limit, BUDGET - (time.monotonic() - START))
    if limit <= 0:
        raise Infra("harness time budget used up before: " + " ".join(cmd)[:200])
    p = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
        env=env,
        cwd=cwd,
        start_new_session=True,
    )
    try:
        out, _ = p.communicate(timeout=limit)
        return p.returncode, out
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        out, _ = p.communicate()
        return None, out


def need(pattern, out, what):
    m = re.search(pattern, out, re.M)
    if not m:
        raise Infra(f"passing output lacks {what}")
    return m


def write_verdict(trials, artifacts=()):
    outcomes = [t["outcome"] for t in trials] if trials else ["infra_error"]
    if "violated" in outcomes:
        status = "falsified"
        evidence = next(t["summary"] for t in trials if t["outcome"] == "violated")
    elif all(o == "held" for o in outcomes):
        status = "held"
        evidence = trials[0]["summary"]
    else:
        status = "unverified"
        evidence = next(
            (t["summary"] for t in trials if t["outcome"] == "infra_error"),
            outcomes[0],
        )
    doc = {
        "schema_version": 1,
        "mode": "invariant",
        "early_aborted_on_violation": False,
        "trials": trials,
        "failing_seeds": [t["seed"] for t in trials if t["outcome"] == "violated"],
        "observed_affected_paths": AFFECTED,
        "findings": None,
        "artifacts": sorted(set(artifacts)),
        "evaluated_assumptions": [
            {
                "assumption_id": "ppw-a1",
                "status": status,
                "evidence": str(evidence)[:1800],
            }
        ],
    }
    tmp = os.path.join(OUT, ".verdict.tmp")
    with open(tmp, "w") as f:
        f.write(json.dumps(doc, indent=2))
    os.replace(tmp, os.path.join(OUT, "verdict.json"))


def write_result_record(
    passed,
    trials,
    poll_traces,
    counts,
    neg_leak,
    pre_instrumentation=None,
    source_integrity=None,
):
    if isinstance(neg_leak, dict):
        neg_combined = int(neg_leak.get("combined_drop", 0))
        neg_future = int(neg_leak.get("wait_future_only_drop", 0))
    else:
        neg_combined = int(neg_leak)
        neg_future = 0
    record = {
        "schema_version": 1,
        "kind": "pgdog_cancellation_checkin_reference_result",
        "baseline": {
            "repository": "cloudnative-pg/pgdog",
            "commit_sha": COMMIT_SHA,
            "source_commit": SOURCE_COMMIT,
            "image_digest": IMAGE_DIGEST,
            "image_ref": IMAGE_REF,
            "provenance_mapping": {
                "source_commit": SOURCE_COMMIT,
                "rebased_commit": COMMIT_SHA,
            },
        },
        "pass": bool(passed),
        "pre_instrumentation_reference": pre_instrumentation
        or {"status": "not_run"},
        "source_integrity": source_integrity or {},
        "trials": trials,
        "counts": {
            "primary_runs_per_trial": 20,
            "primary_passed_per_trial": 20,
            "pre_instrumentation_primary_runs": 20,
            "pre_instrumentation_primary_passed": (
                (pre_instrumentation or {}).get("passed", 0)
            ),
            "oracle_trials_per_trial": 1000,
            "drop_runs_per_trial": 100,
            "wait_future_only_runs_per_trial": 100,
            "primary_runs": counts.get("primary_runs", 0),
            "primary_passed": counts.get("primary_passed", 0),
            "oracle_trials": counts.get("oracle_trials", 0),
            "oracle_checks": counts.get("oracle_checks", 0),
            "oracle_drift": counts.get("oracle_drift", 0),
            "oracle_created": counts.get("oracle_created", 0),
            "oracle_closed": counts.get("oracle_closed", 0),
            "drop_runs": counts.get("drop_runs", 0),
            "drop_ok": counts.get("drop_ok", 0),
            "wait_future_only_runs": counts.get("wait_future_only_runs", 0),
            "wait_future_only_ok": counts.get("wait_future_only_ok", 0),
            "negative_control_leak_counter": neg_combined + neg_future,
            "negative_control_combined_drop_leak_counter": neg_combined,
            "negative_control_wait_future_only_leak_counter": neg_future,
        },
        "poll_traces": poll_traces,
        "egress_audit": {
            "log": "egress_audit.log",
            "external_calls": 0 if os.path.getsize(EGRESS_LOG) == 0 else -1,
            "empty": os.path.getsize(EGRESS_LOG) == 0,
        },
    }
    assert record["baseline"]["commit_sha"] == COMMIT_SHA
    assert record["baseline"]["source_commit"] == SOURCE_COMMIT
    assert record["baseline"]["image_digest"] == IMAGE_DIGEST
    path = os.path.join(OUT, "result_record.json")
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(json.dumps(record, indent=2))
    os.replace(tmp, path)
    # Verify the artifact is valid JSON and carries the exact pinned strings.
    loaded = json.loads(read(path))
    if loaded["baseline"]["commit_sha"] != COMMIT_SHA:
        raise Infra("result_record.json lost commit sha")
    if loaded["baseline"]["source_commit"] != SOURCE_COMMIT:
        raise Infra("result_record.json lost source commit")
    if loaded["baseline"]["image_digest"] != IMAGE_DIGEST:
        raise Infra("result_record.json lost image digest")
    if "pre_instrumentation_reference" not in loaded:
        raise Infra("result_record.json lost pre-instrumentation reference")
    return "result_record.json"


def compile_egress_guard(work):
    global EGRESS_SO
    c_src = os.path.join(HERE, "egress_guard.c")
    if not os.path.exists(c_src):
        raise Infra("egress guard source missing: " + c_src)
    out_so = os.path.join(work, "egress_guard.so")
    chosen = None
    for cc in ("cc", "clang", "gcc"):
        if shutil.which(cc):
            chosen = cc
            break
    if not chosen:
        raise Infra("no C compiler available to build the egress audit guard")
    rc, out = run(
        [chosen, "-shared", "-fPIC", "-O2", "-o", out_so, c_src, "-ldl"], 60
    )
    if rc != 0 or not os.path.exists(out_so):
        raise Infra("egress guard compilation failed: " + first_line(out))
    EGRESS_SO = out_so


def check_egress(where):
    if os.path.getsize(EGRESS_LOG) != 0:
        text = read(EGRESS_LOG)[:300].replace("\n", " | ")
        raise Infra(f"egress audit log not empty after {where}: {text}")


def inject(work):
    backup = os.path.join(work, "backup")
    for path in (MOD, WAITING):
        dst = os.path.join(backup, path)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copyfile(path, dst)
    shutil.copyfile(os.path.join(HERE, "probe_test.rs"), PROBE)
    write(MOD, read(MOD) + f"\n#[cfg(test)]\nmod {PROBE_MOD};\n")


def restore(work):
    backup = os.path.join(work, "backup")
    if os.path.isdir(backup):
        for path in (MOD, WAITING):
            src = os.path.join(backup, path)
            if os.path.exists(src):
                shutil.copyfile(src, path)
    if os.path.exists(PROBE):
        try:
            os.remove(PROBE)
        except OSError:
            pass


def build(name, limit):
    env = dict(os.environ)
    env["CARGO_INCREMENTAL"] = "0"
    env["CARGO_BUILD_JOBS"] = "4"
    env["CARGO_NET_OFFLINE"] = "true"
    env["RUST_MIN_STACK"] = "4194304"
    rc, out = run(
        [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            "--no-run",
            "--message-format=json-render-diagnostics",
        ],
        limit,
        env,
    )
    plain = []
    executable = None
    for line in out.splitlines():
        if line.startswith("{"):
            try:
                msg = json.loads(line)
            except ValueError:
                plain.append(line)
                continue
            reason = msg.get("reason")
            if (
                reason == "compiler-artifact"
                and msg.get("executable")
                and (msg.get("target") or {}).get("name") == "pgdog"
                and (msg.get("profile") or {}).get("test")
            ):
                executable = msg["executable"]
            elif reason == "compiler-message":
                rendered = (msg.get("message") or {}).get("rendered")
                if rendered:
                    plain.append(rendered)
        else:
            plain.append(line)
    log = "\n".join(plain)
    write(os.path.join(OUT, name + ".log"), log)
    if rc is None:
        raise Infra(f"{name}: cargo build timed out")
    if rc != 0:
        errlines = [
            l.strip() for l in log.splitlines() if l.lstrip().startswith("error")
        ]
        if any("error[E" in l or "could not compile" in l for l in errlines) or (
            "error[E" in log or "could not compile" in log
        ):
            raise Infra(
                f"compilation failed: {name}: "
                + " | ".join(errlines[:3] or [first_line(log)])
            )
        raise Infra(
            f"cargo failed: {name}: "
            + " | ".join(errlines[:3] or [first_line(log)])
        )
    if not executable:
        raise Infra(f"{name}: cargo reported no pgdog test executable")
    return executable


def run_test(binary, test, seed, logname, probe=True):
    env = dict(os.environ)
    env.update(
        {
            "PROVE_IT_TRIAL_SEED": str(seed),
            "RUST_MIN_STACK": "4194304",
            "RUST_BACKTRACE": "0",
            "CARGO_MANIFEST_DIR": os.path.abspath("pgdog"),
            "PROVE_IT_EGRESS_LOG": EGRESS_LOG,
        }
    )
    if EGRESS_SO:
        env["LD_PRELOAD"] = EGRESS_SO
    rc, out = run(
        [binary, test, "--exact", "--test-threads=1", "--nocapture"],
        120,
        env,
        "pgdog",
    )
    short = test.split("::")[-1]
    with open(os.path.join(OUT, logname), "a") as f:
        f.write(f"=== {short} seed={seed} rc={rc}\n{out}\n")
    if rc is None:
        raise Infra(f"{short}: timed out")
    if rc == 0 and re.search(r"^test result: ok\. 1 passed; 0 failed", out, re.M):
        return "pass", out, ""
    if re.search(r"^test result: ok\. 0 passed", out, re.M):
        raise Infra(f"{short}: filter matched 0 tests")
    marker_line = next(
        (l.strip() for l in out.splitlines() if "INVARIANT VIOLATED:" in l), None
    )
    if marker_line:
        return "fail", out, f"{short}: {marker_line}"
    if not probe and "test result: FAILED" in out:
        lines = out.splitlines()
        panic_line = ""
        for idx, line in enumerate(lines):
            if "panicked at" in line:
                parts = [line.strip()]
                for nxt in lines[idx + 1 : idx + 3]:
                    if nxt.strip() and not nxt.strip().startswith("note:"):
                        parts.append(nxt.strip())
                panic_line = "; ".join(parts)
                break
        assertion = next(
            (
                l.strip()
                for l in lines
                if "assertion" in l.lower() and "failed" in l.lower()
            ),
            "",
        )
        diag = panic_line or assertion
        if "assertion" not in diag.lower():
            raise Infra(
                f"{short}: test failed without an invariant assertion diagnostic: "
                + (diag or first_line(out))
            )
        return "fail", out, f"{short}: {diag}"
    if probe and "test result: FAILED" in out:
        raise Infra(
            f"{short}: probe test failed without INVARIANT VIOLATED marker: "
            + first_line(out)
        )
    raise Infra(f"{short}: unrecognized output rc={rc}: {first_line(out)}")


def run_primary_20(clean_binary, seed, logname, where):
    """Run the unmodified repository primary test 20 consecutive times."""
    for k in range(1, 21):
        status, out, msg = run_test(
            clean_binary, PRIMARY_TEST, seed, logname, probe=False
        )
        if status == "fail":
            raise Violation(
                f"primary test test_cancellation_checks_in_an_assigned_server "
                f"run {k}/20 failed ({where}): {msg}"
            )
        if status != "pass":
            raise Infra(f"primary test run {k}/20 unexpected status {status}")
    check_egress(logname + " " + where)


def clean_trial(probe_binary, clean_binary, i):
    seed = trial_seed(i)
    logname = f"trial_{i}.log"

    # Condition 1: the named primary test passes 20/20 consecutive runs on
    # the unmodified clean binary.
    run_primary_20(clean_binary, seed, logname, f"trial {i}")

    # Condition 2: 1000 randomized occupy/release conservation trials.
    status, out, msg = run_test(probe_binary, ORACLE_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    if f"PROBE_SEED seed={seed}" not in out:
        raise Infra("oracle output lacks the trial seed")
    need(r"^ORACLE_TRIALS 1000$", out, "1000 oracle trials")
    need(r"^ORACLE_DRIFT 0$", out, "zero oracle drift")
    m = need(
        r"^ORACLE_CONSERVATION created=(\d+) active=(\d+) idle=(\d+) closed=(\d+)$",
        out,
        "oracle conservation totals",
    )
    created, active, idle, closed = map(int, m.groups())
    if created != active + idle + closed:
        raise Infra(
            f"oracle conservation totals inconsistent: created={created} active={active} idle={idle} closed={closed}"
        )
    checks = int(
        need(r"^ORACLE_CHECKS (\d+)$", out, "oracle check count").group(1)
    )
    if checks < 1000:
        raise Infra(f"oracle ran only {checks} checks (<1000)")
    need(r"^ORACLE_LEAK_COUNTER n=0$", out, "zero oracle leak counter")
    check_egress(logname + " oracle")

    # Condition 3: 100/100 max=1 dropped-future check-in runs.
    status, out, msg = run_test(probe_binary, DROP_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    if f"PROBE_SEED seed={seed}" not in out:
        raise Infra("drop oracle output lacks the trial seed")
    need(r"^DROP_RUNS 100$", out, "100 drop runs")
    need(r"^DROP_OK 100/100 checked_out=0 idle=1$", out, "100/100 drop check-in")
    need(r"^DROP_LEAK_COUNTER n=0$", out, "zero drop leak counter")
    trace_rows = re.findall(
        r"^POLL_TRACE run=(\d+) poll_before_drop=pending "
        r"checked_out_handoff=(\d+) waiting_handoff=(\d+) "
        r"checked_out_drop=(\d+) idle_drop=(\d+) total_drop=(\d+)$",
        out,
        re.M,
    )
    if [int(r[0]) for r in trace_rows] != list(range(1, 101)):
        raise Infra(f"expected 100 ordered POLL_TRACE rows, got {len(trace_rows)}")
    traces = []
    for r in trace_rows:
        if (
            int(r[3]) != 0
            or int(r[4]) != 1
            or int(r[5]) != 1
            or int(r[1]) != 1
        ):
            raise Infra(f"unexpected drop state in POLL_TRACE: {r}")
        traces.append(
            {
                "trial": i,
                "run": int(r[0]),
                "poll_before_drop": "pending",
                "checked_out_handoff": int(r[1]),
                "waiting_handoff": int(r[2]),
                "checked_out_drop": int(r[3]),
                "idle_drop": int(r[4]),
                "total_drop": int(r[5]),
            }
        )
    check_egress(logname + " drop")

    # Condition 3b: 100/100 max=1 wait-future-only drops (Waiting kept alive)
    # directly exercise WaitCancellationGuard::drop.
    status, out, msg = run_test(probe_binary, WAIT_FUTURE_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    if f"PROBE_SEED seed={seed}" not in out:
        raise Infra("wait-future-only oracle output lacks the trial seed")
    need(r"^WAIT_FUTURE_RUNS 100$", out, "100 wait-future-only runs")
    need(
        r"^WAIT_FUTURE_OK 100/100 checked_out=0 idle=1$",
        out,
        "100/100 wait-future-only check-in",
    )
    need(
        r"^WAIT_FUTURE_LEAK_COUNTER n=0$",
        out,
        "zero wait-future-only leak counter",
    )
    wf_rows = re.findall(
        r"^WAIT_FUTURE_TRACE run=(\d+) poll_before_drop=pending "
        r"checked_out_handoff=(\d+) waiting_handoff=(\d+) "
        r"checked_out_future_drop=(\d+) idle_future_drop=(\d+) "
        r"total_future_drop=(\d+) checked_out_after_waiting_drop=(\d+) "
        r"idle_after_waiting_drop=(\d+) total_after_waiting_drop=(\d+)$",
        out,
        re.M,
    )
    if [int(r[0]) for r in wf_rows] != list(range(1, 101)):
        raise Infra(
            f"expected 100 ordered WAIT_FUTURE_TRACE rows, got {len(wf_rows)}"
        )
    for r in wf_rows:
        vals = [int(x) for x in r]
        if (
            vals[1] != 1
            or vals[3] != 0
            or vals[4] != 1
            or vals[5] != 1
            or vals[6] != 0
            or vals[7] != 1
            or vals[8] != 1
        ):
            raise Infra(f"unexpected wait-future-only state in trace: {r}")
        traces.append(
            {
                "trial": i,
                "kind": "wait_future_only_drop",
                "run": vals[0],
                "poll_before_drop": "pending",
                "checked_out_handoff": vals[1],
                "waiting_handoff": vals[2],
                "checked_out_future_drop": vals[3],
                "idle_future_drop": vals[4],
                "total_future_drop": vals[5],
                "checked_out_after_waiting_drop": vals[6],
                "idle_after_waiting_drop": vals[7],
                "total_after_waiting_drop": vals[8],
            }
        )
    check_egress(logname + " wait-future-only")

    summary = (
        f"primary test test_cancellation_checks_in_an_assigned_server 20/20 runs passed; "
        f"oracle ORACLE_TRIALS=1000 ORACLE_CHECKS={checks} ORACLE_DRIFT=0 "
        f"ORACLE_CONSERVATION created={created} active={active} idle={idle} closed={closed} "
        f"and |Taken|==active; "
        f"drop DROP_RUNS=100 DROP_OK=100/100 checked_out=0 idle=1; "
        f"wait-future-only WAIT_FUTURE_RUNS=100 WAIT_FUTURE_OK=100/100 "
        f"checked_out=0 idle=1 (Waiting kept alive); "
        f"egress_external_calls=0; PROVE_IT_TRIAL_SEED={seed}"
    )
    counts = {
        "oracle_checks": checks,
        "oracle_created": created,
        "oracle_closed": closed,
    }
    return summary, traces, counts


def negative_control(work):
    """Condition 4: reverted build with cancellation check-in removed must
    make both drop oracles emit non-zero leak counters."""
    seed = trial_seed(1)
    logname = "negative_control.log"
    original = read(WAITING)
    pattern = re.compile(r"&& let Err\(err\) = pool\.checkin\(server\)")
    replacement = "&& let Err(err) = { let _leaked = server; Ok::<(), Error>(()) }"
    mutated, n = pattern.subn(lambda _m: replacement, original)
    if n != 1:
        raise Infra(
            f"negative-control mutation anchor found {n} times in {WAITING}"
        )
    write(WAITING, mutated)
    try:
        built = build("build_negative_control", 500)
        mut_bin = os.path.join(work, "pgdog_negative_control")
        shutil.copyfile(built, mut_bin)
        os.chmod(mut_bin, 0o755)
    finally:
        shutil.copyfile(os.path.join(work, "backup", WAITING), WAITING)
    leaks = {}
    for label, test in (
        ("combined_drop", DROP_TEST),
        ("wait_future_only_drop", WAIT_FUTURE_TEST),
    ):
        status, out, msg = run_test(mut_bin, test, seed, logname, probe=True)
        if status != "fail":
            raise Infra(
                f"negative control survived on {label}: build with check-in removed passed the oracle"
            )
        m = re.search(r"^LEAK_COUNTER n=(\d+)", out, re.M)
        if not m or int(m.group(1)) <= 0:
            raise Infra(
                f"negative control {label} failed without a non-zero LEAK_COUNTER: {msg}"
            )
        leaks[label] = int(m.group(1))
    check_egress(logname)
    return leaks, "combined_drop=" + str(leaks["combined_drop"]) + "; wait_future_only_drop=" + str(leaks["wait_future_only_drop"])


def list_artifacts():
    wanted = [
        "build_clean_preinstrumentation.log",
        "build_probe.log",
        "build_negative_control.log",
        "result_record.json",
        "egress_audit.log",
        "pre_instrumentation.log",
    ]
    names = set()
    for name in os.listdir(OUT):
        if name in wanted or re.fullmatch(
            r"(trial_\d+|negative_control)\.log", name
        ):
            names.add(name)
    return sorted(names)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--fallback":
        write_verdict(
            [trial(1, "infra_error", "harness ended before it wrote a verdict")], []
        )
        return

    work = sys.argv[1] if len(sys.argv) > 1 else os.path.abspath(".")
    os.makedirs(OUT, exist_ok=True)
    open(EGRESS_LOG, "w").close()
    write_verdict(
        [trial(1, "infra_error", "harness was stopped before it finished")], []
    )

    trials = []
    all_traces = []
    counts = {}
    neg_leak = {}
    pre_instrumentation = {
        "status": "not_run",
        "pass": False,
        "test": PRIMARY_TEST,
        "runs": 0,
        "passed": 0,
    }
    before_sha = sha256_file(WAITING) if os.path.exists(WAITING) else None
    before_git = git_state(WAITING)

    try:
        for path in (MOD, WAITING, INNER):
            if not os.path.exists(path):
                raise Infra(f"precondition missing: {path} not found at repo root")
        # Tamper guard: a Fix PR must not pre-define the probe module.
        if PROBE_MOD in read(MOD) or os.path.exists(PROBE):
            raise Violation(
                f"tamper guard: probe marker '{PROBE_MOD}' already exists in the SUT before injection"
            )
        if not re.search(
            r"fn\s+test_cancellation_checks_in_an_assigned_server\s*\(",
            read(WAITING),
        ):
            raise Violation(
                "required primary test test_cancellation_checks_in_an_assigned_server is missing from "
                + WAITING
            )

        compile_egress_guard(work)

        # Phase 0: unmodified clean build, before any probe injection.
        built_clean = build("build_clean_preinstrumentation", 900)
        clean_bin = os.path.join(work, "pgdog_clean")
        shutil.copyfile(built_clean, clean_bin)
        os.chmod(clean_bin, 0o755)

        pre_seed = trial_seed(1)
        try:
            run_primary_20(
                clean_bin,
                pre_seed,
                "pre_instrumentation.log",
                "pre-instrumentation",
            )
            pre_instrumentation = {
                "status": "pass",
                "pass": True,
                "test": PRIMARY_TEST,
                "runs": 20,
                "passed": 20,
                "seed": pre_seed,
                "binary": "unmodified_clean_build",
                "log": "pre_instrumentation.log",
                "commit_sha": COMMIT_SHA,
                "source_commit": SOURCE_COMMIT,
                "image_digest": IMAGE_DIGEST,
                "egress_external_calls": 0,
            }
        except Violation as e:
            pre_instrumentation = {
                "status": "fail",
                "pass": False,
                "test": PRIMARY_TEST,
                "runs": 20,
                "passed": 0,
                "seed": pre_seed,
                "binary": "unmodified_clean_build",
                "log": "pre_instrumentation.log",
                "commit_sha": COMMIT_SHA,
                "source_commit": SOURCE_COMMIT,
                "image_digest": IMAGE_DIGEST,
                "error": str(e)[:800],
            }
            raise

        # Phase 1: inject temporary probe module and build probe binary.
        inject(work)
        built_probe = build("build_probe", 900)
        probe_bin = os.path.join(work, "pgdog_probe")
        shutil.copyfile(built_probe, probe_bin)
        os.chmod(probe_bin, 0o755)

        for i in range(1, TRIALS + 1):
            started = time.monotonic()
            try:
                summary, traces, tcounts = clean_trial(probe_bin, clean_bin, i)
                trials.append(trial(i, "held", summary, started))
                all_traces.extend(traces)
                counts["oracle_checks"] = counts.get(
                    "oracle_checks", 0
                ) + tcounts.get("oracle_checks", 0)
                counts["oracle_created"] = counts.get(
                    "oracle_created", 0
                ) + tcounts.get("oracle_created", 0)
                counts["oracle_closed"] = counts.get(
                    "oracle_closed", 0
                ) + tcounts.get("oracle_closed", 0)
                counts["primary_runs"] = counts.get("primary_runs", 0) + 20
                counts["primary_passed"] = counts.get("primary_passed", 0) + 20
                counts["oracle_trials"] = counts.get("oracle_trials", 0) + 1000
                counts["drop_runs"] = counts.get("drop_runs", 0) + 100
                counts["drop_ok"] = counts.get("drop_ok", 0) + 100
                counts["wait_future_only_runs"] = (
                    counts.get("wait_future_only_runs", 0) + 100
                )
                counts["wait_future_only_ok"] = (
                    counts.get("wait_future_only_ok", 0) + 100
                )
            except Violation as e:
                trials.append(trial(i, "violated", str(e), started))
            except Infra as e:
                trials.append(trial(i, "infra_error", str(e), started))

        counts.setdefault("oracle_drift", 0)
        if all(t["outcome"] == "held" for t in trials):
            try:
                neg_leak, neg_msg = negative_control(work)
                note = (
                    f"; negative control: build with cancellation check-in removed "
                    f"emitted non-zero LEAK_COUNTER ({neg_msg}) on both drop oracles"
                )
                for t in trials:
                    t["summary"] = (t["summary"] + note)[:1800]
            except Violation as e:
                trials = [
                    trial(i, "infra_error", f"negative control failed: {e}")
                    for i in range(1, TRIALS + 1)
                ]
            except Infra as e:
                trials = [
                    trial(i, "infra_error", f"mutation proof: {e}")
                    for i in range(1, TRIALS + 1)
                ]

        # Restore injected/backed-up SUT files before final integrity checks.
        restore(work)
        source_integrity = source_integrity_report(before_sha, before_git)
        if not source_integrity["sha256_unchanged"]:
            raise Infra(
                "waiting.rs sha256 changed during harness execution: "
                f"{before_sha} -> {source_integrity['sha256_after']}"
            )
        if source_integrity.get("git_diff_empty") is False:
            raise Infra(
                "git diff for waiting.rs is not empty after harness restore: "
                + source_integrity["git_diff_after"].get("diff", "")[:300]
            )

        passed = len(trials) == TRIALS and all(
            t["outcome"] == "held" for t in trials
        )
        write_result_record(
            passed,
            trials,
            all_traces,
            counts,
            neg_leak,
            pre_instrumentation,
            source_integrity,
        )
        write_verdict(trials, list_artifacts())
    except Violation as e:
        restore(work)
        source_integrity = (
            source_integrity_report(before_sha, before_git)
            if before_sha
            else {}
        )
        write_result_record(
            False,
            trials,
            all_traces,
            counts,
            neg_leak,
            pre_instrumentation,
            source_integrity,
        )
        write_verdict([trial(1, "violated", str(e), START)], list_artifacts())
    except Infra as e:
        restore(work)
        source_integrity = (
            source_integrity_report(before_sha, before_git)
            if before_sha
            else {}
        )
        write_result_record(
            False,
            trials,
            all_traces,
            counts,
            neg_leak,
            pre_instrumentation,
            source_integrity,
        )
        write_verdict([trial(1, "infra_error", str(e), START)], list_artifacts())
    except Exception as e:  # never leave without a verdict
        msg = f"harness error: {type(e).__name__}: {e}"
        try:
            restore(work)
            source_integrity = (
                source_integrity_report(before_sha, before_git)
                if before_sha
                else {}
            )
            write_result_record(
                False,
                trials,
                all_traces,
                counts,
                neg_leak,
                pre_instrumentation,
                source_integrity,
            )
        except Exception:
            pass
        write_verdict([trial(1, "infra_error", msg, START)], list_artifacts())
    finally:
        restore(work)


main()
