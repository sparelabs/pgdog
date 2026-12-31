#!/usr/bin/env python3
"""Prove-it harness: baseline harness and pool slot-conservation oracle.

Runs at the repository root. Injects a temporary oracle probe module into
pgdog/src/backend/pool/mod.rs, builds the pgdog test binary, and per trial:
  * runs both repository primary dropped-waiter tests (5 consecutive runs each);
  * executes the in-process negative-control fixture, proving the conservation
    predicate `created == active + idle + closed` rejects a deliberately
    leaked server;
  * runs 100 queued hand-off waiter-drop scenarios and 100 immediate hand-off
    waiter-drop scenarios, evaluating and reporting conservation counts before
    and after every scenario;
  * audits egress via an LD_PRELOAD connect() guard.
If all clean trials hold, rebuilds with Waiting::reclaim's check-in removed and
requires both waiter-drop conservation tests to fail with INVARIANT VIOLATED and
non-zero LEAK_COUNTER values.
Always writes result_record.json and $PROVE_IT_OUTPUT_DIR/verdict.json.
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
BUDGET = 1740  # seconds; trial_timeout_seconds is 1800
TRIALS = 3
PRIMARY_REPEATS = 5

POOL = "pgdog/src/backend/pool"
MOD = f"{POOL}/mod.rs"
WAITING = f"{POOL}/waiting.rs"
INNER = f"{POOL}/inner.rs"
PROBE_MOD = "prove_it_conservation_probe"
PROBE = f"{POOL}/{PROBE_MOD}.rs"

PRIMARY_QUEUED = (
    "backend::pool::waiting::tests::test_dropped_waiter_after_hand_off_checks_in_server"
)
PRIMARY_IMMEDIATE = (
    "backend::pool::waiting::tests::"
    "test_dropped_waiter_after_immediate_hand_off_checks_in_server"
)
QUEUED_TEST = (
    f"backend::pool::{PROBE_MOD}::prove_it_conservation_queued_handoff_drop"
)
IMMEDIATE_TEST = (
    f"backend::pool::{PROBE_MOD}::prove_it_conservation_immediate_handoff_drop"
)
NEG_TEST = f"backend::pool::{PROBE_MOD}::prove_it_oracle_negative_control"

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
    f"{POOL}/state.rs",
    MOD,
]
EGRESS_LOG = os.path.join(OUT, "egress_audit.log")
EGRESS_SO = None

try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except ValueError:
    HOST_SEED = 0

CONS_RE = re.compile(
    r"^CONSERVATION scenario=(queued_handoff_drop|immediate_handoff_drop) "
    r"phase=(before|after) run=(\d+) created=(\d+) active=(\d+) idle=(\d+) "
    r"closed=(\d+) checked_out=(\d+) total=(\d+)$",
    re.M,
)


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


def egress_size():
    try:
        return os.path.getsize(EGRESS_LOG)
    except OSError:
        return 0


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


def write_result_record(passed, trials, counts, neg_leak):
    if isinstance(neg_leak, dict):
        neg_queued = int(neg_leak.get("queued_handoff_drop", 0))
        neg_immediate = int(neg_leak.get("immediate_handoff_drop", 0))
    else:
        neg_queued = int(neg_leak)
        neg_immediate = 0
    record = {
        "schema_version": 1,
        "kind": "pgdog_pool_conservation_baseline_result",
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
        "trials": trials,
        "counts": {
            "primary_runs_per_trial_each": PRIMARY_REPEATS,
            "primary_runs": counts.get("primary_runs", 0),
            "primary_passed": counts.get("primary_passed", 0),
            "queued_scenarios": counts.get("queued_scenarios", 0),
            "immediate_scenarios": counts.get("immediate_scenarios", 0),
            "conservation_rows": counts.get("conservation_rows", 0),
            "conservation_created_total": counts.get(
                "conservation_created_total", 0
            ),
            "negative_control_in_process_triggered": counts.get(
                "negative_control_in_process_triggered", 0
            ),
            "negative_control_queued_leak_counter": neg_queued,
            "negative_control_immediate_leak_counter": neg_immediate,
            "negative_control_total_leak_counter": neg_queued + neg_immediate,
            "egress_external_calls": 0 if egress_size() == 0 else -1,
        },
        "egress_audit": {
            "log": "egress_audit.log",
            "external_calls": 0 if egress_size() == 0 else -1,
            "empty": egress_size() == 0,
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
    loaded = json.loads(read(path))
    if loaded["baseline"]["commit_sha"] != COMMIT_SHA:
        raise Infra("result_record.json lost commit sha")
    if loaded["baseline"]["image_digest"] != IMAGE_DIGEST:
        raise Infra("result_record.json lost image digest")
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
    if egress_size() != 0:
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
            "--offline",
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
        if "error[E" in log or "could not compile" in log:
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
        return "fail", out, f"{short}: {panic_line or assertion or 'test failed'}"
    if probe and "test result: FAILED" in out:
        raise Infra(
            f"{short}: probe test failed without INVARIANT VIOLATED marker: "
            + first_line(out)
        )
    raise Infra(f"{short}: unrecognized output rc={rc}: {first_line(out)}")


def parse_conservation(out, scenario):
    rows = []
    for m in CONS_RE.finditer(out):
        if m.group(1) != scenario:
            continue
        phase = m.group(2)
        run_no = int(m.group(3))
        created, active, idle, closed, checked_out, total = map(
            int, m.groups()[3:]
        )
        rhs = active + idle + closed
        if created != rhs or checked_out != active or total != active + idle:
            raise Infra(
                "harness observed inconsistent CONSERVATION row: " + m.group(0)
            )
        if phase == "before":
            if scenario == "queued_handoff_drop":
                ok = active == created and idle == 0 and closed == 0
            else:
                ok = active == 0 and idle == created and closed == 0
        else:
            if scenario == "queued_handoff_drop":
                ok = idle == 1 and closed == 0 and active + 1 == created
            else:
                ok = active == 0 and idle == created and closed == 0
        if not ok:
            raise Infra(
                "unexpected scenario counts in CONSERVATION row: " + m.group(0)
            )
        rows.append(
            {
                "scenario": scenario,
                "phase": phase,
                "run": run_no,
                "created": created,
                "active": active,
                "idle": idle,
                "closed": closed,
                "checked_out": checked_out,
                "total": total,
            }
        )
    return rows


def check_conservation_test(out, scenario, seed):
    if f"PROBE_SEED seed={seed}" not in out:
        raise Infra(f"{scenario} output lacks the trial seed")
    need(r"^CONSERVATION_RUNS 100$", out, f"{scenario} 100 runs")
    need(r"^CONSERVATION_ROWS 200$", out, f"{scenario} 200 conservation rows")
    need(
        r"^CONSERVATION_LEAK_COUNTER n=0$",
        out,
        f"{scenario} zero leak counter",
    )
    rows = parse_conservation(out, scenario)
    if len(rows) != 200:
        raise Infra(
            f"{scenario}: expected 200 CONSERVATION rows, got {len(rows)}"
        )
    seen = {(r["run"], r["phase"]) for r in rows}
    expected = {
        (run_no, phase)
        for run_no in range(1, 101)
        for phase in ("before", "after")
    }
    if seen != expected:
        raise Infra(f"{scenario}: CONSERVATION rows are not 100 before+after pairs")
    created_total = 0
    by_run = {}
    for r in rows:
        by_run.setdefault(r["run"], {})[r["phase"]] = r
    for run_no in range(1, 101):
        b = by_run[run_no]["before"]
        a = by_run[run_no]["after"]
        if b["created"] != a["created"]:
            raise Infra(f"{scenario}: created changed within run {run_no}")
        if scenario == "queued_handoff_drop":
            if a["active"] + 1 != b["active"]:
                raise Infra(
                    f"{scenario}: active not reduced by one in run {run_no}"
                )
        elif a["active"] != b["active"] or a["idle"] != b["idle"]:
            raise Infra(
                f"{scenario}: immediate drop did not restore counts in run {run_no}"
            )
        created_total += b["created"]
    return created_total


def clean_trial(binary, i):
    seed = trial_seed(i)
    logname = f"trial_{i}.log"

    # Condition 1: both named primary tests compile and run.
    for test, label in (
        (PRIMARY_QUEUED, "queued primary"),
        (PRIMARY_IMMEDIATE, "immediate primary"),
    ):
        for k in range(1, PRIMARY_REPEATS + 1):
            status, out, msg = run_test(binary, test, seed, logname, probe=False)
            if status == "fail":
                raise Violation(f"{label} test run {k}/{PRIMARY_REPEATS} failed: {msg}")
    check_egress(logname + " primary tests")

    # Condition 3a: in-process negative-control fixture proves oracle sees a leak.
    status, out, msg = run_test(binary, NEG_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    if f"PROBE_SEED seed={seed}" not in out:
        raise Infra("negative-control probe output lacks the trial seed")
    need(
        r"^NEGATIVE_CONTROL created=1 active=0 idle=0 closed=0 checked_out=1$",
        out,
        "negative-control conservation counts",
    )
    need(
        r"^NEGATIVE_CONTROL_ORACLE_TRIGGERED leak_counter=1$",
        out,
        "negative-control oracle trigger",
    )
    check_egress(logname + " in-process negative control")

    # Condition 2a: queued hand-off waiter-drop conservation before/after.
    status, out, msg = run_test(binary, QUEUED_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    queued_created = check_conservation_test(out, "queued_handoff_drop", seed)
    check_egress(logname + " queued hand-off drop")

    # Condition 2b: immediate hand-off waiter-drop conservation before/after.
    status, out, msg = run_test(binary, IMMEDIATE_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    immediate_created = check_conservation_test(out, "immediate_handoff_drop", seed)
    check_egress(logname + " immediate hand-off drop")

    summary = (
        f"primary test test_dropped_waiter_after_hand_off_checks_in_server "
        f"{PRIMARY_REPEATS}/{PRIMARY_REPEATS} passed; "
        f"primary test test_dropped_waiter_after_immediate_hand_off_checks_in_server "
        f"{PRIMARY_REPEATS}/{PRIMARY_REPEATS} passed; "
        f"queued_handoff_drop 100/100 before+after conservation rows=200 "
        f"created={queued_created}; "
        f"immediate_handoff_drop 100/100 before+after conservation rows=200 "
        f"created={immediate_created}; "
        f"conservation_predicate=created==active+idle+closed held; "
        f"negative_control in-process leaked server triggered oracle leak_counter=1; "
        f"egress_external_calls=0; PROVE_IT_TRIAL_SEED={seed}"
    )
    info = {
        "primary_runs": PRIMARY_REPEATS * 2,
        "primary_passed": PRIMARY_REPEATS * 2,
        "queued_scenarios": 100,
        "immediate_scenarios": 100,
        "conservation_rows": 400,
        "conservation_created_total": queued_created + immediate_created,
        "negative_control_in_process_triggered": 1,
    }
    return summary, info


def negative_control(work):
    """Condition 3b: rebuild with Waiting::reclaim check-in removed. Both
    waiter-drop conservation tests must fail on INVARIANT VIOLATED with a
    non-zero LEAK_COUNTER."""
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
        ("queued_handoff_drop", QUEUED_TEST),
        ("immediate_handoff_drop", IMMEDIATE_TEST),
    ):
        status, out, msg = run_test(mut_bin, test, seed, logname, probe=True)
        if status != "fail":
            raise Infra(
                f"negative control survived on {label}: build with check-in "
                "removed passed the conservation oracle (oracle is vacuous)"
            )
        m = re.search(r"^LEAK_COUNTER n=(\d+)", out, re.M)
        if not m or int(m.group(1)) <= 0:
            raise Infra(
                f"negative control {label} failed without a non-zero "
                f"LEAK_COUNTER: {msg}"
            )
        leaks[label] = int(m.group(1))
    check_egress(logname)
    return (
        leaks,
        f"queued_handoff_drop={leaks['queued_handoff_drop']}; "
        f"immediate_handoff_drop={leaks['immediate_handoff_drop']}",
    )


def list_artifacts():
    wanted = {
        "build_clean.log",
        "build_negative_control.log",
        "result_record.json",
        "egress_audit.log",
    }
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
    counts = {}
    neg_leak = {}
    try:
        for path in (MOD, WAITING, INNER):
            if not os.path.exists(path):
                raise Infra(
                    f"precondition missing: {path} not found at repo root"
                )
        # Tamper guard: a Fix PR must not pre-define the probe module.
        if PROBE_MOD in read(MOD) or os.path.exists(PROBE):
            raise Violation(
                f"tamper guard: probe marker '{PROBE_MOD}' already exists in "
                "the SUT before injection"
            )
        waiting_src = read(WAITING)
        for fn_name in (
            "test_dropped_waiter_after_hand_off_checks_in_server",
            "test_dropped_waiter_after_immediate_hand_off_checks_in_server",
        ):
            if not re.search(rf"fn\s+{fn_name}\s*\(", waiting_src):
                raise Violation(
                    f"required primary test {fn_name} is missing from {WAITING}"
                )

        compile_egress_guard(work)
        inject(work)
        built = build("build_clean", 900)
        clean_bin = os.path.join(work, "pgdog_clean")
        shutil.copyfile(built, clean_bin)
        os.chmod(clean_bin, 0o755)

        for i in range(1, TRIALS + 1):
            started = time.monotonic()
            try:
                summary, info = clean_trial(clean_bin, i)
                trials.append(trial(i, "held", summary, started))
                for key, value in info.items():
                    counts[key] = counts.get(key, 0) + value
            except Violation as e:
                trials.append(trial(i, "violated", str(e), started))
            except Infra as e:
                trials.append(trial(i, "infra_error", str(e), started))

        if all(t["outcome"] == "held" for t in trials):
            try:
                neg_leak, neg_msg = negative_control(work)
                note = (
                    f"; negative control: build with Waiting::reclaim check-in "
                    f"removed emitted non-zero LEAK_COUNTER ({neg_msg}) on both "
                    "waiter-drop conservation tests"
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
                    trial(i, "infra_error", f"negative control: {e}")
                    for i in range(1, TRIALS + 1)
                ]

        passed = len(trials) == TRIALS and all(
            t["outcome"] == "held" for t in trials
        )
        write_result_record(passed, trials, counts, neg_leak)
        write_verdict(trials, list_artifacts())
    except Violation as e:
        write_result_record(False, trials, counts, neg_leak)
        write_verdict([trial(1, "violated", str(e), START)], list_artifacts())
    except Infra as e:
        write_result_record(False, trials, counts, neg_leak)
        write_verdict([trial(1, "infra_error", str(e), START)], list_artifacts())
    except Exception as e:  # never leave without a verdict
        msg = f"harness error: {type(e).__name__}: {e}"
        try:
            write_result_record(False, trials, counts, neg_leak)
        except Exception:
            pass
        write_verdict([trial(1, "infra_error", msg, START)], list_artifacts())
    finally:
        restore(work)


main()
