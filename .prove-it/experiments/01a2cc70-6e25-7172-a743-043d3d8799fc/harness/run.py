#!/usr/bin/env python3
"""Prove-it harness: dropped waiter hand-off server check-in invariant."""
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
BUDGET = 1050
TRIALS = 3
PRIMARY_REPEATS = 5

POOL = "pgdog/src/backend/pool"
MOD = f"{POOL}/mod.rs"
WAITING = f"{POOL}/waiting.rs"
PROBE_MOD = "prove_it_dropped_waiter_probe"
PROBE = f"{POOL}/{PROBE_MOD}.rs"

PRIMARY_QUEUED = (
    "backend::pool::waiting::tests::test_dropped_waiter_after_hand_off_checks_in_server"
)
PRIMARY_IMMEDIATE = (
    "backend::pool::waiting::tests::"
    "test_dropped_waiter_after_immediate_hand_off_checks_in_server"
)
QUEUED_DRIFT_TEST = (
    f"backend::pool::{PROBE_MOD}::"
    "prove_it_queued_handoff_drop_exact_server_and_zero_drift"
)
QUEUED_RANDOM_TEST = (
    f"backend::pool::{PROBE_MOD}::"
    "prove_it_queued_handoff_drop_random_scenarios"
)
IMMEDIATE_RANDOM_TEST = (
    f"backend::pool::{PROBE_MOD}::"
    "prove_it_immediate_handoff_drop_random_scenarios"
)
PRE_HANDOFF_TEST = (
    f"backend::pool::{PROBE_MOD}::"
    "prove_it_pre_handoff_cancellation_removes_waiter"
)

AFFECTED = [
    WAITING,
    f"{POOL}/inner.rs",
    MOD,
]

try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except ValueError:
    HOST_SEED = 0

CONS_RE = re.compile(
    r"^CONSERVATION scenario=(queued_drift|queued_random|immediate_random|pre_handoff_cancel) "
    r"phase=(before|after|after_drop) run=(\d+) created=(\d+) active=(\d+) idle=(\d+) "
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
    if not re.search(pattern, out, re.M):
        raise Infra(f"passing output lacks {what}")


def write_verdict(trials, artifacts=()):
    outcomes = [t["outcome"] for t in trials] if trials else ["infra_error"]
    if "violated" in outcomes:
        status = "falsified"
        evidence = next(t["summary"] for t in trials if t["outcome"] == "violated")
    elif all(o == "held" for o in outcomes) and outcomes:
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


def inject(work):
    backup = os.path.join(work, "backup")
    dst = os.path.join(backup, MOD)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    shutil.copyfile(MOD, dst)
    shutil.copyfile(os.path.join(HERE, "probe_test.rs"), PROBE)
    write(MOD, read(MOD) + f"\n#[cfg(test)]\nmod {PROBE_MOD};\n")


def restore(work):
    backup = os.path.join(work, "backup")
    src = os.path.join(backup, MOD)
    if os.path.exists(src):
        shutil.copyfile(src, MOD)
    if os.path.exists(PROBE):
        try:
            os.remove(PROBE)
        except OSError:
            pass


def build(name, limit):
    env = dict(os.environ)
    env["CARGO_NET_OFFLINE"] = "true"
    env.setdefault("RUST_MIN_STACK", "4194304")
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
        }
    )
    rc, out = run(
        [binary, test, "--exact", "--test-threads=1", "--nocapture"],
        90,
        env,
        "pgdog",
    )
    short = test.split("::")[-1]
    logpath = os.path.join(OUT, logname)
    with open(logpath, "a") as f:
        f.write(f"=== {short} seed={seed} rc={rc}\n{out}\n")
    if rc is None:
        raise Infra(f"{short}: timed out")
    if rc == 0 and re.search(r"^test result: ok\. 1 passed; 0 failed", out, re.M):
        return "pass", out, ""
    if re.search(r"^test result: ok\. 0 passed", out, re.M):
        raise Infra(f"{short}: filter matched 0 tests")
    if re.search(r"^test result: FAILED", out, re.M):
        marker_line = next(
            (l.strip() for l in out.splitlines() if "INVARIANT VIOLATED:" in l),
            None,
        )
        if marker_line:
            return "fail", out, f"{short}: {marker_line}"
        if probe:
            raise Infra(
                f"{short}: probe test failed without INVARIANT VIOLATED marker: "
                + first_line(out)
            )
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
        if not (panic_line or assertion):
            raise Infra(f"{short}: failed without recognizable assertion: {first_line(out)}")
        return "fail", out, f"{short}: {panic_line or assertion}"
    if "panicked at" in out or "ERROR" in out:
        raise Infra(f"{short}: panic/crash outside assertion: {first_line(out)}")
    raise Infra(f"{short}: unrecognized output rc={rc}: {first_line(out)}")


def parse_conservation(out, scenario, rows, created_values):
    parsed = []
    for m in CONS_RE.finditer(out):
        if m.group(1) != scenario:
            continue
        phase = m.group(2)
        run_no = int(m.group(3))
        created, active, idle, closed, checked_out, total = map(int, m.groups()[3:])
        if created != active + idle + closed:
            raise Infra("harness observed inconsistent conservation row: " + m.group(0))
        if checked_out != active or total != active + idle:
            raise Infra("harness observed inconsistent pool counts: " + m.group(0))
        if closed != 0:
            raise Infra("unexpected closed count in conservation row: " + m.group(0))
        if created not in created_values:
            raise Infra("unexpected created count in conservation row: " + m.group(0))
        if scenario == "queued_drift":
            if phase == "before" and not (active == 1 and idle == 0):
                raise Infra("unexpected queued_drift before row: " + m.group(0))
            if phase == "after" and not (active == 0 and idle == 1):
                raise Infra("unexpected queued_drift after row: " + m.group(0))
        elif scenario == "queued_random":
            if phase == "before" and not (active == created and idle == 0):
                raise Infra("unexpected queued_random before row: " + m.group(0))
            if phase == "after" and not (active == created - 1 and idle == 1):
                raise Infra("unexpected queued_random after row: " + m.group(0))
        elif scenario == "immediate_random":
            if not (active == 0 and idle == created):
                raise Infra("unexpected immediate_random row: " + m.group(0))
        else:
            if phase == "before" and not (active == created and idle == 0):
                raise Infra("unexpected pre_handoff_cancel before row: " + m.group(0))
            if phase == "after_drop" and not (active == created and idle == 0):
                raise Infra("unexpected pre_handoff_cancel after_drop row: " + m.group(0))
            if phase == "after" and not (active == 0 and idle == created):
                raise Infra("unexpected pre_handoff_cancel after row: " + m.group(0))
        parsed.append((phase, run_no))
    if len(parsed) != rows:
        raise Infra(f"{scenario}: expected {rows} conservation rows, got {len(parsed)}")
    phases = {p for p, _ in parsed}
    runs = rows // (len(phases) or 1)
    expected = {
        (phase, run_no)
        for phase in phases
        for run_no in range(1, runs + 1)
    }
    if set(parsed) != expected:
        raise Infra(f"{scenario}: conservation rows are not complete before/after pairs")
    return len(parsed)


def check_probe(out, seed, scenario, expected_counts, rows, created_values):
    if f"PROBE_SEED seed={seed}" not in out:
        raise Infra(f"{scenario}: output lacks trial seed {seed}")
    for tag, value in expected_counts:
        need(rf"^{tag} {value}$", out, f"{scenario} {tag} {value}")
    need(r"^CONSERVATION_LEAK_COUNTER n=0$", out, f"{scenario} zero leak counter")
    return parse_conservation(out, scenario, rows, created_values)


def clean_trial(binary, i):
    seed = trial_seed(i)
    logname = f"trial_{i}.log"

    for test, label in (
        (PRIMARY_QUEUED, "queued primary"),
        (PRIMARY_IMMEDIATE, "immediate primary"),
    ):
        for k in range(1, PRIMARY_REPEATS + 1):
            status, out, msg = run_test(binary, test, seed, logname, probe=False)
            if status == "fail":
                raise Violation(
                    f"{label} test run {k}/{PRIMARY_REPEATS} failed: {msg}"
                )

    status, out, msg = run_test(binary, QUEUED_DRIFT_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    check_probe(
        out,
        seed,
        "queued_drift",
        [
            ("QUEUED_DRIFT_ITERATIONS", 100),
            ("QUEUED_DRIFT_ZERO_NET", 1),
            ("QUEUED_DRIFT_EXACT_MATCHES", 100),
            ("QUEUED_DRIFT_WAITER_EMPTY", 100),
        ],
        200,
        {1},
    )

    status, out, msg = run_test(binary, QUEUED_RANDOM_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    check_probe(
        out,
        seed,
        "queued_random",
        [
            ("QUEUED_RANDOM_SCENARIOS", 50),
            ("QUEUED_RANDOM_EXACT_MATCHES", 50),
            ("QUEUED_RANDOM_WAITER_EMPTY", 50),
        ],
        100,
        {1, 2, 3},
    )

    status, out, msg = run_test(binary, IMMEDIATE_RANDOM_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    check_probe(
        out,
        seed,
        "immediate_random",
        [
            ("IMMEDIATE_RANDOM_SCENARIOS", 50),
            ("IMMEDIATE_RANDOM_EXACT_MATCHES", 50),
            ("IMMEDIATE_RANDOM_WAITER_EMPTY", 50),
        ],
        100,
        {1, 2, 3},
    )

    status, out, msg = run_test(binary, PRE_HANDOFF_TEST, seed, logname, probe=True)
    if status == "fail":
        raise Violation(msg)
    check_probe(
        out,
        seed,
        "pre_handoff_cancel",
        [
            ("PRE_HANDOFF_SCENARIOS", 50),
            ("PRE_HANDOFF_STALE_FREE", 50),
        ],
        150,
        {2, 3},
    )

    summary = (
        f"primary test test_dropped_waiter_after_hand_off_checks_in_server "
        f"{PRIMARY_REPEATS}/{PRIMARY_REPEATS} passed; "
        f"primary test test_dropped_waiter_after_immediate_hand_off_checks_in_server "
        f"{PRIMARY_REPEATS}/{PRIMARY_REPEATS} passed; "
        f"queued_drift 100/100 iterations exact server returned to idle, "
        f"active=0 waiter=0, conservation created=1==active+idle+closed, "
        f"net_slot_drift=0; queued_random 50/50 exact handed-off server idle "
        f"once with conservation; immediate_random 50/50 exact handed-off "
        f"server idle once with conservation; pre_handoff_cancel 50/50 stale "
        f"waiter cleanup and conservation; CONSERVATION_LEAK_COUNTER n=0; "
        f"PROVE_IT_TRIAL_SEED={seed}"
    )
    return summary


def list_artifacts():
    names = set()
    for name in os.listdir(OUT):
        if re.fullmatch(r"(trial_\d+|build_clean)\.log", name):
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
    write_verdict(
        [trial(1, "infra_error", "harness was stopped before it finished")], []
    )

    trials = []
    try:
        for path in (MOD, WAITING):
            if not os.path.exists(path):
                raise Infra(f"precondition missing: {path} not found at repo root")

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

        inject(work)
        built = build("build_clean", 900)
        clean_bin = os.path.join(work, "pgdog_clean")
        shutil.copyfile(built, clean_bin)
        os.chmod(clean_bin, 0o755)
        restore(work)

        for i in range(1, TRIALS + 1):
            started = time.monotonic()
            try:
                summary = clean_trial(clean_bin, i)
                trials.append(trial(i, "held", summary, started))
            except Violation as e:
                trials.append(trial(i, "violated", str(e), started))
            except Infra as e:
                trials.append(trial(i, "infra_error", str(e), started))

        write_verdict(trials, list_artifacts())
    except Violation as e:
        write_verdict([trial(1, "violated", str(e), START)], list_artifacts())
    except Infra as e:
        write_verdict([trial(1, "infra_error", str(e), START)], list_artifacts())
    except Exception as e:
        msg = f"harness error: {type(e).__name__}: {e}"
        write_verdict([trial(1, "infra_error", msg, START)], list_artifacts())
    finally:
        restore(work)


main()
