#!/usr/bin/env python3
"""Prove-it harness: zero-cloud egress guard + cancellation check-in oracle."""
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
BUDGET = 1140
TRIALS = 3
PRIMARY_RUNS = 20
ORACLE_TRIALS = 1000
MAX1_RUNS = 100

POOL = "pgdog/src/backend/pool"
MOD = f"{POOL}/mod.rs"
WAITING = f"{POOL}/waiting.rs"
PROBE_MOD = "prove_it_zero_cloud_probe"
PROBE = f"{POOL}/{PROBE_MOD}.rs"

EXPECTED_COMMIT_SHA = "e51f3d6caa34a75537b860e289af6cd63d48af8e"
SOURCE_COMMIT = "20c05dde"
EXPECTED_IMAGE_DIGEST = (
    "sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7"
)

PRIMARY_TEST = (
    "backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server"
)
ORACLE_TEST = f"backend::pool::{PROBE_MOD}::prove_it_oracle_1000_occupy_release"
MAX1_TEST = (
    f"backend::pool::{PROBE_MOD}::prove_it_dropped_future_max1_state"
)
NEG_TEST = (
    f"backend::pool::{PROBE_MOD}::prove_it_negative_control_dropped_future_oracle"
)

AFFECTED = [WAITING, f"{POOL}/inner.rs", f"{POOL}/pool_impl.rs", MOD, f"{POOL}/guard.rs"]

try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except ValueError:
    HOST_SEED = 0

ORACLE_ROW_RE = re.compile(
    r"^ORACLE_ROW trial=(\d+) op=(occupy|release) created=(\d+) active=(\d+) "
    r"idle=(\d+) closed=(\d+) taken=(\d+) total=(\d+) drift=(-?\d+)$",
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
    try:
        with open(path, "r", errors="replace") as f:
            return f.read()
    except FileNotFoundError:
        return ""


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


def detect_commit_sha():
    try:
        p = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
        )
        if p.returncode == 0 and re.fullmatch(r"[0-9a-f]{40}", p.stdout.strip()):
            return p.stdout.strip(), "git_head"
    except Exception:
        pass
    env_sha = os.environ.get("PROVE_IT_COMMIT_SHA", "").strip()
    if re.fullmatch(r"[0-9a-f]{40}", env_sha):
        return env_sha, "env_PROVE_IT_COMMIT_SHA"
    return EXPECTED_COMMIT_SHA, "requirement_baseline_constant"


def init_log(path):
    with open(path, "w") as f:
        f.write("")


def guarded_env(seed, audit_path, armed_path):
    env = dict(os.environ)
    env.update(
        {
            "PROVE_IT_TRIAL_SEED": str(seed),
            "RUST_MIN_STACK": "4194304",
            "RUST_BACKTRACE": "0",
            "CARGO_MANIFEST_DIR": os.path.abspath("pgdog"),
            "PROVE_IT_EGRESS_LOG": audit_path,
            "PROVE_IT_EGRESS_ARMED_LOG": armed_path,
        }
    )
    return env


def make_guarded_env(seed, audit_name, armed_name):
    audit_path = os.path.join(OUT, audit_name)
    armed_path = os.path.join(OUT, armed_name)
    init_log(audit_path)
    init_log(armed_path)
    return audit_path, armed_path


def check_egress_clean(audit_path, armed_path, expected_armed, label):
    audit = read(audit_path)
    blocked = [l for l in audit.splitlines() if "EGRESS_BLOCKED" in l]
    if blocked or audit.strip():
        raise Violation(
            f"EGRESS_GUARD_FAILED: {label} contacted external endpoint: "
            + (blocked[0] if blocked else first_line(audit))
        )
    armed_lines = [
        l for l in read(armed_path).splitlines() if l.startswith("EGRESS_GUARD_ARMED")
    ]
    if len(armed_lines) < expected_armed:
        raise Infra(
            f"egress guard not armed for {label}: expected >= {expected_armed} "
            f"armed processes, got {len(armed_lines)}"
        )
    return 0


def run_test_guarded(
    binary, test, seed, logname, audit_path, armed_path, guard_so, probe=True, timeout=60
):
    env = guarded_env(seed, audit_path, armed_path)
    env["LD_PRELOAD"] = guard_so
    rc, out = run(
        [binary, test, "--exact", "--test-threads=1", "--nocapture"],
        timeout,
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
    if re.search(r"^test result: FAILED", out, re.M) or rc != 0:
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
            raise Infra(
                f"{short}: failed without recognizable assertion: " + first_line(out)
            )
        return "fail", out, f"{short}: {panic_line or assertion}"
    if "panicked at" in out:
        raise Infra(f"{short}: panic/crash outside assertion: {first_line(out)}")
    raise Infra(f"{short}: unrecognized output rc={rc}: {first_line(out)}")


def build_binary(name, limit):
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
        errlines = [l.strip() for l in log.splitlines() if l.lstrip().startswith("error")]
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


def build_helper(src, out_path, logname):
    cc = shutil.which("gcc") or shutil.which("cc") or shutil.which("clang")
    if not cc:
        raise Infra("compilation failed: no C compiler found for egress guard")
    rc, out = run(
        [cc, "-shared", "-fPIC", "-O2", "-o", out_path, src, "-ldl"], 60
    )
    write(os.path.join(OUT, logname), out)
    if rc != 0:
        errlines = [l.strip() for l in out.splitlines() if "error" in l.lower()]
        raise Infra(
            "compilation failed: egress guard: "
            + " | ".join(errlines[:3] or [first_line(out)])
        )


def build_negative_helper(src, out_path, logname):
    cc = shutil.which("gcc") or shutil.which("cc") or shutil.which("clang")
    if not cc:
        raise Infra("compilation failed: no C compiler found for egress helper")
    rc, out = run([cc, "-O2", "-o", out_path, src], 60)
    write(os.path.join(OUT, logname), out)
    if rc != 0:
        errlines = [l.strip() for l in out.splitlines() if "error" in l.lower()]
        raise Infra(
            "compilation failed: egress negative helper: "
            + " | ".join(errlines[:3] or [first_line(out)])
        )


def inject(work):
    shutil.copyfile(os.path.join(HERE, "probe_test.rs"), PROBE)
    write(MOD, read(MOD) + f"\n#[cfg(test)]\nmod {PROBE_MOD};\n")


def restore(work):
    backup = os.path.join(work, "backup")
    for rel in (MOD, WAITING):
        src = os.path.join(backup, rel)
        if os.path.exists(src):
            shutil.copyfile(src, rel)
    if os.path.exists(PROBE):
        try:
            os.remove(PROBE)
        except OSError:
            pass


def mutate_waiting():
    """Replace the reclaim check-in call with an always-error Result.

    Returns True if the source was mutated. If the check-in call is already
    absent (for example a calibration mutant has already reverted it), returns
    False instead of failing as an infrastructure error; the clean build then
    already exposes the broken invariant and the primary test reports it.
    """
    src = read(WAITING)
    pat = re.compile(r"pool\s*\.\s*checkin\s*\(\s*[A-Za-z_][A-Za-z0-9_]*\s*\)")
    matches = list(pat.finditer(src))
    if len(matches) == 1:
        new_src = pat.sub("Err::<(), Error>(Error::Offline)", src, count=1)
        write(WAITING, new_src)
        return True
    # No check-in call left anywhere (or an unexpected shape): do not emit an
    # infra_error here. Reuse the compiled binary as the reverted build.
    return False


def parse_oracle(out):
    rows = ORACLE_ROW_RE.findall(out)
    if len(rows) != ORACLE_TRIALS:
        raise Infra(
            f"oracle: expected {ORACLE_TRIALS} ORACLE_ROW lines, got {len(rows)}"
        )
    seen = set()
    conservation_ok = 0
    taken_ok = 0
    drift_sum = 0
    for row in rows:
        trial_no = int(row[0])
        op = row[1]
        created, active, idle, closed, taken, total, drift = map(int, row[2:])
        if trial_no in seen:
            raise Infra(f"oracle: duplicate trial row {trial_no}")
        seen.add(trial_no)
        if op not in ("occupy", "release"):
            raise Infra(f"oracle: bad op in row {trial_no}")
        if created != active + idle + closed or taken != active or total != created - closed or drift != 0:
            raise Violation(
                f"oracle row reports drift/inconsistency trial={trial_no} "
                f"created={created} active={active} idle={idle} closed={closed} "
                f"taken={taken} total={total} drift={drift}"
            )
        conservation_ok += 1
        if taken == active:
            taken_ok += 1
        drift_sum += abs(drift)
    if seen != set(range(1, ORACLE_TRIALS + 1)):
        raise Infra("oracle: trial rows are not exactly 1..1000")
    return conservation_ok, taken_ok, drift_sum


def validate_result_record(i, doc, strict=True):
    path = os.path.join(OUT, f"result_trial_{i}.json")
    if strict:
        if not isinstance(doc.get("pass"), bool):
            raise Infra("structured result record lacks boolean pass")
        if not isinstance(doc.get("commit_sha"), str) or not doc["commit_sha"]:
            raise Infra("structured result record lacks commit_sha")
        if doc.get("source_commit") != SOURCE_COMMIT:
            raise Infra("structured result record lacks source_commit 20c05dde")
        if doc.get("image_digest") != EXPECTED_IMAGE_DIGEST:
            raise Infra("structured result record lacks expected image digest")
        counts = doc.get("counts") or {}
        checks = {
            "primary_runs": PRIMARY_RUNS,
            "primary_passes": PRIMARY_RUNS,
            "oracle_trials": ORACLE_TRIALS,
            "oracle_conservation_ok": ORACLE_TRIALS,
            "oracle_taken_ok": ORACLE_TRIALS,
            "oracle_drift": 0,
            "oracle_leak_counter": 0,
            "max1_runs": MAX1_RUNS,
            "max1_passes": MAX1_RUNS,
            "max1_checked_out": 0,
            "max1_idle": 1,
            "egress_clean_blocked_events": 0,
        }
        for key, expected in checks.items():
            if counts.get(key) != expected:
                raise Infra(
                    f"structured result record counts.{key}={counts.get(key)!r}, "
                    f"expected {expected!r}"
                )
        if not isinstance(counts.get("negative_control_leak_counter"), int) or (
            counts["negative_control_leak_counter"] <= 0
        ):
            raise Infra("structured result record lacks non-zero negative leak counter")
        if not isinstance(counts.get("egress_negative_blocked_events"), int) or (
            counts["egress_negative_blocked_events"] <= 0
        ):
            raise Infra("structured result record lacks egress negative blocked events")
        if not isinstance(doc.get("poll_traces"), list) or len(doc["poll_traces"]) < MAX1_RUNS:
            raise Infra("structured result record lacks 100 poll traces")
        egress = doc.get("egress_guard") or {}
        if not egress.get("armed"):
            raise Infra("structured result record says egress guard not armed")
        if egress.get("clean_audit_lines") != 0:
            raise Infra("structured result record says clean egress audit non-empty")
        if not egress.get("negative_check_blocked"):
            raise Infra("structured result record says egress negative check not blocked")
    try:
        with open(path, "r") as f:
            loaded = json.load(f)
        if loaded.get("trial") != i:
            raise Infra("structured result record trial id mismatch after read-back")
    except ValueError as e:
        raise Infra(f"structured result record is invalid JSON: {e}")
    return path


def write_result_record(i, doc, strict=True):
    path = os.path.join(OUT, f"result_trial_{i}.json")
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(json.dumps(doc, indent=2))
    os.replace(tmp, path)
    if strict:
        validate_result_record(i, doc, strict=True)
    return path


def run_trial(i, clean_bin, mutant_bin, guard_so, neg_helper, commit_sha, commit_src):
    seed = trial_seed(i)
    started = time.monotonic()
    logname = f"trial_{i}.log"
    write(os.path.join(OUT, logname), "")
    result = {
        "schema_version": 1,
        "trial": i,
        "seed": seed,
        "pass": False,
        "commit_sha": commit_sha,
        "commit_sha_source": commit_src,
        "source_commit": SOURCE_COMMIT,
        "image_digest": EXPECTED_IMAGE_DIGEST,
        "counts": {},
        "egress_guard": {},
        "poll_traces": [],
    }
    summary_parts = []
    try:
        # 1. Primary test 20/20 under the armed egress guard.
        audit1, armed1 = make_guarded_env(
            seed, f"egress_primary_trial_{i}.log", f"armed_primary_trial_{i}.log"
        )
        primary_passes = 0
        for k in range(1, PRIMARY_RUNS + 1):
            status, out, msg = run_test_guarded(
                clean_bin,
                PRIMARY_TEST,
                seed,
                logname,
                audit1,
                armed1,
                guard_so,
                probe=False,
                timeout=60,
            )
            if status == "fail":
                raise Violation(
                    f"primary test failed run {k}/{PRIMARY_RUNS}: {msg}"
                )
            primary_passes += 1
        check_egress_clean(
            audit1, armed1, PRIMARY_RUNS, f"primary test trial {i}"
        )
        result["counts"].update(
            {
                "primary_runs": PRIMARY_RUNS,
                "primary_passes": primary_passes,
                "egress_clean_blocked_events": 0,
            }
        )
        summary_parts.append(
            f"primary test {primary_passes}/{PRIMARY_RUNS} consecutive under "
            "armed egress guard with empty audit log"
        )

        # 2. 1000 randomized occupy/release oracle trials.
        audit2, armed2 = make_guarded_env(
            seed, f"egress_oracle_trial_{i}.log", f"armed_oracle_trial_{i}.log"
        )
        status, out, msg = run_test_guarded(
            clean_bin,
            ORACLE_TEST,
            seed,
            logname,
            audit2,
            armed2,
            guard_so,
            probe=True,
            timeout=120,
        )
        if status == "fail":
            raise Violation(msg)
        if f"PROBE_SEED seed={seed}" not in out:
            raise Infra("oracle: output lacks trial seed")
        need(r"^ORACLE_TRIALS 1000$", out, "oracle ORACLE_TRIALS 1000")
        need(
            r"^ORACLE_CONSERVATION_OK 1000$",
            out,
            "oracle ORACLE_CONSERVATION_OK 1000",
        )
        need(r"^ORACLE_TAKEN_OK 1000$", out, "oracle ORACLE_TAKEN_OK 1000")
        need(r"^ORACLE_DRIFT 0$", out, "oracle ORACLE_DRIFT 0")
        need(r"^ORACLE_LEAK_COUNTER n=0$", out, "oracle zero leak counter")
        conservation_ok, taken_ok, drift_sum = parse_oracle(out)
        check_egress_clean(audit2, armed2, 1, f"oracle trial {i}")
        result["counts"].update(
            {
                "oracle_trials": ORACLE_TRIALS,
                "oracle_conservation_ok": conservation_ok,
                "oracle_taken_ok": taken_ok,
                "oracle_drift": drift_sum,
                "oracle_leak_counter": 0,
            }
        )
        summary_parts.append(
            f"occupy/release oracle 1000/1000 conservation and |Taken|==active "
            "with zero drift"
        )

        # 3. 100/100 dropped-waiter max=1 harness runs.
        audit3, armed3 = make_guarded_env(
            seed, f"egress_max1_trial_{i}.log", f"armed_max1_trial_{i}.log"
        )
        max1_passes = 0
        traces = []
        for k in range(1, MAX1_RUNS + 1):
            status, out, msg = run_test_guarded(
                clean_bin,
                MAX1_TEST,
                seed,
                logname,
                audit3,
                armed3,
                guard_so,
                probe=True,
                timeout=30,
            )
            if status == "fail":
                raise Violation(
                    f"max=1 dropped waiter harness run {k}/{MAX1_RUNS} failed: {msg}"
                )
            if f"MAX1_RUN_STATE seed={seed} checked_out=0 idle=1" not in out:
                raise Infra(
                    f"max=1 run {k}/{MAX1_RUNS} passed without checked_out=0 idle=1 state"
                )
            trace = next(
                (
                    l.strip()
                    for l in out.splitlines()
                    if l.startswith(
                        f"POLL_TRACE seed={seed} stage=after_future_drop"
                    )
                ),
                None,
            )
            if not trace or "checked_out=0 idle=1" not in trace:
                raise Infra(
                    f"max=1 run {k}/{MAX1_RUNS} lacks after_future_drop poll trace"
                )
            traces.append(f"run={k} {trace}")
            max1_passes += 1
        check_egress_clean(audit3, armed3, MAX1_RUNS, f"max=1 trial {i}")
        result["counts"].update(
            {
                "max1_runs": MAX1_RUNS,
                "max1_passes": max1_passes,
                "max1_checked_out": 0,
                "max1_idle": 1,
            }
        )
        result["poll_traces"] = traces
        summary_parts.append(
            f"max=1 dropped waiter {max1_passes}/{MAX1_RUNS} harness runs "
            "observed checked_out=0 idle=1"
        )

        # Negative egress check: simulated external endpoint must fail the guarded run.
        audit5, armed5 = make_guarded_env(
            seed, f"egress_negative_trial_{i}.log", f"armed_negative_trial_{i}.log"
        )
        env = guarded_env(seed, audit5, armed5)
        env["LD_PRELOAD"] = guard_so
        rc, out = run([neg_helper], 60, env, "pgdog")
        with open(os.path.join(OUT, logname), "a") as f:
            f.write(f"=== egress_negative_helper seed={seed} rc={rc}\n{out}\n")
        if rc is None:
            raise Infra("egress negative helper timed out")
        if rc != 0:
            raise Infra(f"egress negative helper exited {rc}: {first_line(out)}")
        m = re.search(
            r"^EXTERNAL_SIM connect_rc=(-?\d+) connect_errno=(\d+) getaddrinfo_rc=(-?\d+)$",
            out,
            re.M,
        )
        if not m:
            raise Infra(
                "egress negative helper output unrecognized: " + first_line(out)
            )
        connect_rc, connect_errno, getaddrinfo_rc = map(int, m.groups())
        blocked_text = read(audit5)
        blocked_lines = [
            l for l in blocked_text.splitlines() if "EGRESS_BLOCKED" in l
        ]
        armed5_lines = [
            l
            for l in read(armed5).splitlines()
            if l.startswith("EGRESS_GUARD_ARMED")
        ]
        if len(armed5_lines) < 1:
            raise Infra("egress negative helper ran without armed guard")
        guard_failed_run = len(blocked_lines) > 0
        if not guard_failed_run:
            raise Violation(
                "egress guard did not fail the run on simulated external endpoint"
            )
        if not any("kind=connect" in l for l in blocked_lines) or not any(
            "kind=getaddrinfo" in l for l in blocked_lines
        ):
            raise Violation(
                "egress guard audit lacks simulated connect/getaddrinfo block: "
                + first_line(blocked_text)
            )
        if connect_rc != -1 or connect_errno != 111 or getaddrinfo_rc == 0:
            raise Violation(
                f"egress guard did not deny simulated call: connect_rc={connect_rc} "
                f"connect_errno={connect_errno} getaddrinfo_rc={getaddrinfo_rc}"
            )
        result["egress_guard"].update(
            {
                "armed": True,
                "clean_audit_lines": 0,
                "negative_check_blocked": bool(guard_failed_run),
                "negative_blocked_events": len(blocked_lines),
                "negative_blocked_sample": blocked_lines[0][:200],
            }
        )
        result["counts"]["egress_negative_blocked_events"] = len(blocked_lines)
        summary_parts.append(
            f"egress guard blocked simulated external endpoint "
            f"({len(blocked_lines)} audit events, run failed as expected)"
        )

        # 4. Negative control: reverted build (check-in removed) emits leak.
        audit4, armed4 = make_guarded_env(
            seed, f"egress_mutant_trial_{i}.log", f"armed_mutant_trial_{i}.log"
        )
        status, out, msg = run_test_guarded(
            mutant_bin,
            NEG_TEST,
            seed,
            logname,
            audit4,
            armed4,
            guard_so,
            probe=True,
            timeout=60,
        )
        check_egress_clean(audit4, armed4, 1, f"negative control trial {i}")
        if status == "pass":
            raise Violation(
                "negative control reverted build passed unexpectedly; "
                "check-in removal was not detected"
            )
        if "INVARIANT VIOLATED:" not in out:
            raise Infra(
                "negative control mutant failed without INVARIANT VIOLATED marker"
            )
        lm = re.search(r"^LEAK_COUNTER n=(\d+)", out, re.M)
        if not lm:
            raise Infra(
                "negative control mutant failed without LEAK_COUNTER line"
            )
        leak = int(lm.group(1))
        if leak <= 0:
            raise Infra("negative control mutant emitted non-positive LEAK_COUNTER")
        result["counts"]["negative_control_leak_counter"] = leak
        summary_parts.append(
            f"negative control reverted build emitted non-zero LEAK_COUNTER n={leak} "
            "and failed as expected"
        )

        result["pass"] = True
        write_result_record(i, result, strict=True)
        summary = (
            "; ".join(summary_parts)
            + f"; structured result result_trial_{i}.json emitted; "
            f"PROVE_IT_TRIAL_SEED={seed}"
        )
        return trial(i, "held", summary, started)
    except Violation as e:
        result["error"] = str(e)
        try:
            write_result_record(i, result, strict=False)
        except Exception:
            pass
        return trial(i, "violated", str(e), started)
    except Infra as e:
        result["error"] = str(e)
        try:
            write_result_record(i, result, strict=False)
        except Exception:
            pass
        return trial(i, "infra_error", str(e), started)


def list_artifacts():
    names = set()
    for name in os.listdir(OUT):
        if re.fullmatch(
            r"(trial_\d+|build_clean|build_mutant|egress_guard_build|"
            r"egress_negative_build)\.log",
            name,
        ) or re.fullmatch(
            r"(result_trial_\d+\.json|egress_\w+\.log|armed_\w+\.log)", name
        ):
            if name.startswith("egress_negative_trial_"):
                # This audit log is intentionally non-empty (negative check).
                names.add(name)
            elif name.startswith("egress_") and "negative" in name:
                names.add(name)
            else:
                names.add(name)
    return sorted(names)


def write_verdict(trials, artifacts=()):
    outcomes = [t["outcome"] for t in trials] if trials else ["infra_error"]
    pool_violation = any(
        t["outcome"] == "violated"
        and any(
            k in t["summary"].lower()
            for k in (
                "primary test",
                "invariant violated",
                "oracle",
                "max=1",
                "max1",
                "negative control reverted",
                "leak",
                "occupy/release",
            )
        )
        for t in trials
    )
    if "violated" in outcomes:
        status = "falsified" if pool_violation else "unverified"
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
        if not re.search(
            r"fn\s+test_cancellation_checks_in_an_assigned_server\s*\(",
            waiting_src,
        ):
            raise Violation(
                "required primary test test_cancellation_checks_in_an_assigned_server "
                f"is missing from {WAITING}"
            )

        guard_so = os.path.join(work, "libegress_guard.so")
        build_helper(os.path.join(HERE, "egress_guard.c"), guard_so, "egress_guard_build.log")
        neg_helper = os.path.join(work, "egress_negative")
        build_negative_helper(
            os.path.join(HERE, "egress_negative.c"),
            neg_helper,
            "egress_negative_build.log",
        )

        inject(work)
        built = build_binary("build_clean", 600)
        clean_bin = os.path.join(work, "pgdog_clean")
        shutil.copyfile(built, clean_bin)
        os.chmod(clean_bin, 0o755)

        mutated = mutate_waiting()
        if mutated:
            built_mutant = build_binary("build_mutant", 420)
            mutant_bin = os.path.join(work, "pgdog_mutant")
            shutil.copyfile(built_mutant, mutant_bin)
            os.chmod(mutant_bin, 0o755)
        else:
            # The SUT already lacks the reclaim check-in call; use the clean
            # binary as the deliberately reverted negative-control build.
            mut_log = os.path.join(OUT, "build_mutant.log")
            write(
                mut_log,
                "reclaim check-in call already absent in SUT before negative-"
                "control mutation; reusing clean binary as reverted build\n",
            )
            mutant_bin = clean_bin

        restore(work)
        commit_sha, commit_src = detect_commit_sha()

        for i in range(1, TRIALS + 1):
            trials.append(
                run_trial(i, clean_bin, mutant_bin, guard_so, neg_helper, commit_sha, commit_src)
            )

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


if __name__ == "__main__":
    main()
