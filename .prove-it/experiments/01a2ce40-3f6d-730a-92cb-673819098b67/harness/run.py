#!/usr/bin/env python3
"""Prove-it M1.3 harness: deterministic cancellation window + conservation
oracle + structured record. Always writes $PROVE_IT_OUTPUT_DIR/verdict.json."""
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

PRIMARY_RUNS = 20
ORACLE_TRIALS = 1000
WINDOW_RUNS = 100

POOL = "pgdog/src/backend/pool"
MOD = f"{POOL}/mod.rs"
WAITING = f"{POOL}/waiting.rs"
PROBE_MOD = "prove_it_m13_probe"
PROBE = f"{POOL}/{PROBE_MOD}.rs"

EXPECTED_COMMIT_SHA = "e51f3d6caa34a75537b860e289af6cd63d48af8e"
SOURCE_COMMIT = "20c05dde"
EXPECTED_IMAGE_DIGEST = (
    "sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7"
)
WORLD_MODEL = "pgdog-pool-waiter-checkin-model"

PRIMARY_TEST = (
    "backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server"
)
ORACLE_TEST = f"backend::pool::{PROBE_MOD}::prove_it_m13_oracle"
WINDOW_TEST = f"backend::pool::{PROBE_MOD}::prove_it_m13_window"

AFFECTED = [
    WAITING,
    f"{POOL}/inner.rs",
    f"{POOL}/pool_impl.rs",
    f"{POOL}/guard.rs",
    MOD,
]

try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except ValueError:
    HOST_SEED = 0
SEED = (HOST_SEED % (1 << 32)) * 1_000_003 + 1

ORACLE_ROW_RE = re.compile(
    r"^ORACLE_ROW trial=(\d+) op=(occupy|release) created=(\d+) active=(\d+) "
    r"idle=(\d+) closed=(\d+) taken=(\d+) total=(\d+) drift=(-?\d+)$",
    re.M,
)


class Infra(Exception):
    pass


class Violation(Exception):
    pass


def trial(i, outcome, summary, started=None):
    ms = int((time.monotonic() - started) * 1000) if started else 0
    return {
        "trial": i,
        "outcome": outcome,
        "seed": SEED,
        "duration_ms": ms,
        "summary": str(summary)[:1800],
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


def guarded_env(seed, audit_path, armed_path, extra=None):
    env = dict(os.environ)
    env.update(
        {
            "PROVE_IT_TRIAL_SEED": str(seed),
            "PROVE_IT_COMMIT_SHA": os.environ.get("PROVE_IT_COMMIT_SHA", EXPECTED_COMMIT_SHA),
            "PROVE_IT_SOURCE_COMMIT": SOURCE_COMMIT,
            "PROVE_IT_IMAGE_DIGEST": EXPECTED_IMAGE_DIGEST,
            "RUST_MIN_STACK": "4194304",
            "RUST_BACKTRACE": "0",
            "CARGO_MANIFEST_DIR": os.path.abspath("pgdog"),
            "PROVE_IT_EGRESS_LOG": audit_path,
            "PROVE_IT_EGRESS_ARMED_LOG": armed_path,
        }
    )
    if extra:
        env.update(extra)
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
    binary,
    test,
    seed,
    logpath,
    audit_path,
    armed_path,
    guard_so,
    probe=True,
    timeout=60,
    extra=None,
):
    env = guarded_env(seed, audit_path, armed_path, extra)
    env["LD_PRELOAD"] = guard_so
    rc, out = run(
        [binary, test, "--exact", "--test-threads=1", "--nocapture"],
        timeout,
        env,
        "pgdog",
    )
    short = test.split("::")[-1]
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
        if probe:
            if marker_line:
                return "fail", out, f"{short}: {marker_line}"
            raise Infra(
                f"{short}: probe test failed without INVARIANT VIOLATED marker: "
                + first_line(out)
            )
        lines = out.splitlines()
        panic_line = ""
        for idx, line in enumerate(lines):
            if "panicked at" in line and "waiting.rs" in line:
                panic_line = line.strip()
                break
        assertion = next(
            (
                l.strip()
                for l in lines
                if "assertion" in l.lower() and "failed" in l.lower()
            ),
            "",
        )
        if not ((panic_line and "waiting.rs" in panic_line) or (assertion and "waiting.rs" in out)):
            raise Infra(
                f"{short}: failed outside its waiting.rs assertions: "
                + (panic_line or first_line(out))
            )
        detail = panic_line or assertion
        if assertion and assertion not in detail:
            detail = detail + "; " + assertion
        return "fail", out, f"{short}: {detail}"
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


def build_helper(src, out_path, logname, shared=True):
    cc = shutil.which("gcc") or shutil.which("cc") or shutil.which("clang")
    if not cc:
        raise Infra("compilation failed: no C compiler found for egress helper")
    cmd = [cc, "-O2", "-o", out_path, src]
    if shared:
        cmd = [cc, "-shared", "-fPIC", "-O2", "-o", out_path, src, "-ldl"]
    rc, out = run(cmd, 60)
    write(os.path.join(OUT, logname), out)
    if rc != 0:
        errlines = [l.strip() for l in out.splitlines() if "error" in l.lower()]
        raise Infra(
            "compilation failed: egress helper: "
            + " | ".join(errlines[:3] or [first_line(out)])
        )


def inject():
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
    src = read(WAITING)
    pat = re.compile(r"pool\s*\.\s*checkin\s*\(\s*[A-Za-z_][A-Za-z0-9_]*\s*\)")
    matches = list(pat.finditer(src))
    if len(matches) == 1:
        write(WAITING, pat.sub("Err::<(), Error>(Error::Offline)", src, count=1))
        return True
    return False


def schema_of(obj):
    if isinstance(obj, dict):
        return {
            "type": "object",
            "keys": sorted({k: schema_of(v) for k, v in obj.items()}.items()),
        }
    if isinstance(obj, list):
        return {"type": "array", "item": schema_of(obj[0]) if obj else None}
    if isinstance(obj, bool):
        return {"type": "bool"}
    if isinstance(obj, int):
        return {"type": "int"}
    if isinstance(obj, float):
        return {"type": "float"}
    if isinstance(obj, str):
        return {"type": "str"}
    if obj is None:
        return {"type": "null"}
    return {"type": type(obj).__name__}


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
        if (
            created != active + idle + closed
            or taken != active
            or total != created - closed
            or drift != 0
        ):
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


def validate_window_record(rec, run_no):
    def bad(msg):
        raise Violation(f"INVARIANT VIOLATED: m13 window run={run_no} {msg}")

    if not isinstance(rec, dict):
        raise Infra(f"window run {run_no}: record is not a JSON object")
    required_top = [
        "schema_version",
        "seed",
        "pass",
        "world_model",
        "commit_sha",
        "source_commit",
        "image_digest",
        "counts",
        "taken_backend_set_before_drop",
        "taken_backend_set_after_drop",
        "taken_backend_set_after_waiting_drop",
        "leak_counter_before_drop",
        "leak_counter_after_drop",
        "leak_counter_after_waiting_drop",
        "window_state",
        "poll_trace",
        "wall_clock",
    ]
    missing = [k for k in required_top if k not in rec]
    if missing:
        raise Infra(f"window run {run_no}: record missing fields {missing}")
    if rec.get("seed") != SEED:
        raise Infra(f"window run {run_no}: record seed {rec.get('seed')} != {SEED}")
    if rec.get("world_model") != WORLD_MODEL:
        raise Infra(f"window run {run_no}: record lacks world model link")
    if rec.get("source_commit") != SOURCE_COMMIT:
        raise Infra(f"window run {run_no}: record lacks source commit")
    if rec.get("image_digest") != EXPECTED_IMAGE_DIGEST:
        raise Infra(f"window run {run_no}: record lacks image digest")
    if not rec.get("commit_sha"):
        raise Infra(f"window run {run_no}: record lacks commit_sha")
    if rec.get("pass") is not True:
        bad("record pass is not true")
    counts = rec.get("counts") or {}
    expected_counts = {
        "created": 1,
        "active_guards": 0,
        "idle": 1,
        "closed": 0,
        "taken_before_drop": 1,
        "taken_after_drop": 0,
        "taken_after_waiting_drop": 0,
        "leak_counter_before_drop": 1,
        "leak_counter_after_drop": 0,
        "leak_counter_after_waiting_drop": 0,
    }
    for k, v in expected_counts.items():
        if counts.get(k) != v:
            bad(f"counts.{k}={counts.get(k)!r} expected {v}")
    if rec.get("leak_counter_before_drop") != 1:
        bad(f"leak_counter_before_drop={rec.get('leak_counter_before_drop')!r} expected 1")
    if rec.get("leak_counter_after_drop") != 0:
        bad(f"leak_counter_after_drop={rec.get('leak_counter_after_drop')!r} expected 0")
    if rec.get("leak_counter_after_waiting_drop") != 0:
        bad(f"leak_counter_after_waiting_drop={rec.get('leak_counter_after_waiting_drop')!r} expected 0")
    tb = rec.get("taken_backend_set_before_drop")
    ta = rec.get("taken_backend_set_after_drop")
    tw = rec.get("taken_backend_set_after_waiting_drop")
    if not isinstance(tb, list) or len(tb) != 1:
        bad(f"taken_backend_set_before_drop={tb!r} expected one backend")
    if not isinstance(ta, list) or len(ta) != 0:
        bad(f"taken_backend_set_after_drop={ta!r} expected empty")
    if not isinstance(tw, list) or len(tw) != 0:
        bad(f"taken_backend_set_after_waiting_drop={tw!r} expected empty")
    ws = rec.get("window_state") or {}
    occ = ws.get("occupied_max1") or {}
    enq = ws.get("waiter_enqueued_via_add_waiter") or {}
    pre = ws.get("pre_drop") or {}
    post = ws.get("post_drop") or {}
    post_waiting = ws.get("after_waiting_drop") or {}
    if (occ.get("checked_out"), occ.get("idle"), occ.get("waiting"), occ.get("total")) != (
        1,
        0,
        0,
        1,
    ):
        bad(f"occupied_max1 state invalid: {occ}")
    if (enq.get("waiting"), enq.get("checked_out"), enq.get("idle")) != (1, 1, 0):
        bad(f"waiter_enqueued_via_add_waiter state invalid: {enq}")
    if (
        pre.get("checked_out"),
        pre.get("idle"),
        pre.get("waiting"),
        pre.get("backend_in_taken"),
        pre.get("active_guards"),
        pre.get("leak_counter"),
        pre.get("polls"),
    ) != (1, 0, 0, True, 0, 1, 1):
        bad(f"pre_drop window state invalid: {pre}")
    if pre.get("taken_count") != 1 or pre.get("taken_set") != tb:
        bad(f"pre_drop taken set invalid: {pre}")
    if (
        post.get("checked_out"),
        post.get("idle"),
        post.get("waiting"),
        post.get("taken_count"),
        post.get("leak_counter"),
        post.get("waiting_owner_alive"),
    ) != (0, 1, 0, 0, 0, True):
        bad(f"post_drop (after wait() future dropped, Waiting alive) window state invalid: {post}")
    if (
        post_waiting.get("checked_out"),
        post_waiting.get("idle"),
        post_waiting.get("waiting"),
        post_waiting.get("taken_count"),
        post_waiting.get("leak_counter"),
    ) != (0, 1, 0, 0, 0):
        bad(f"after_waiting_drop window state invalid: {post_waiting}")
    trace = rec.get("poll_trace")
    if not isinstance(trace, list) or len(trace) < 6:
        raise Infra(f"window run {run_no}: poll_trace missing/too short")
    by_event = {}
    for ev in trace:
        if not isinstance(ev, dict) or "event" not in ev or "seq" not in ev:
            raise Infra(f"window run {run_no}: malformed poll_trace event")
        if not isinstance(ev.get("elapsed_ns"), int) or not isinstance(
            ev.get("wall_unix_ns"), int
        ):
            raise Infra(f"window run {run_no}: trace lacks wall-clock fields")
        by_event.setdefault(ev["event"], []).append(ev)
    starts = by_event.get("POLL_START", [])
    ends = by_event.get("POLL_END", [])
    wakes = by_event.get("WAKE", [])
    if len(starts) != 1 or len(ends) != 1:
        bad(f"expected one poll start/end, got starts={len(starts)} ends={len(ends)}")
    if (ends[0].get("detail") or {}).get("pending") is not True:
        bad("first wait future poll did not return Pending")
    if not wakes:
        bad("no wakeup recorded for wait future after assignment")
    if pre.get("wakeups", 0) < 1:
        bad("pre_drop window state recorded no wakeups")
    for name in (
        "HANDOFF_DROP_HOLDER",
        "DROP_FUTURE",
        "OBSERVE_AFTER_FUTURE_DROP",
        "OBSERVE_AFTER_WAITING_DROP",
        "WINDOW_STATE_PRE_DROP",
    ):
        if name not in by_event:
            bad(f"poll_trace lacks {name}")
    after_future_evs = by_event.get("OBSERVE_AFTER_FUTURE_DROP", [])
    if len(after_future_evs) != 1:
        bad(f"expected one OBSERVE_AFTER_FUTURE_DROP event, got {len(after_future_evs)}")
    af_state = after_future_evs[0].get("state") or {}
    af_detail = after_future_evs[0].get("detail") or {}
    if (
        af_state.get("checked_out"),
        af_state.get("idle"),
        af_state.get("taken_count"),
    ) != (0, 1, 0) or af_detail.get("waiting_owner_alive") is not True:
        bad(f"OBSERVE_AFTER_FUTURE_DROP state invalid: {af_state} detail={af_detail}")
    handoff_seq = by_event["HANDOFF_DROP_HOLDER"][0]["seq"]
    drop_seq = by_event["DROP_FUTURE"][0]["seq"]
    wake_seqs = [w["seq"] for w in wakes]
    if not any(handoff_seq < s < drop_seq for s in wake_seqs):
        bad("wakeup trace not between handoff and future drop")
    if any(s["seq"] > drop_seq for s in starts):
        bad("wait future was polled after drop point")
    wall = rec.get("wall_clock") or {}
    if (
        not isinstance(wall.get("start_unix_ns"), int)
        or wall["start_unix_ns"] <= 0
        or not isinstance(wall.get("duration_ns"), int)
        or wall["duration_ns"] < 0
    ):
        bad(f"wall_clock trace invalid: {wall}")
    return {
        "window_state_schema": json.dumps(ws, sort_keys=True, separators=(",", ":")),
        "record_schema": json.dumps(schema_of(rec), sort_keys=True, separators=(",", ":")),
    }


def validate_result_record(doc):
    if doc.get("pass") is not True:
        raise Infra("structured result record lacks pass=true")
    if doc.get("world_model") != WORLD_MODEL:
        raise Infra("structured result record lacks world model link")
    base = doc.get("baseline") or {}
    if base.get("commit_sha") != EXPECTED_COMMIT_SHA and not re.fullmatch(
        r"[0-9a-f]{40}", str(base.get("commit_sha", ""))
    ):
        raise Infra("structured result record lacks commit_sha")
    if base.get("source_commit") != SOURCE_COMMIT:
        raise Infra("structured result record lacks source commit 20c05dde")
    if base.get("image_digest") != EXPECTED_IMAGE_DIGEST:
        raise Infra("structured result record lacks expected image digest")
    manifest = base.get("baseline_manifest") or {}
    if (
        manifest.get("commit_sha") != EXPECTED_COMMIT_SHA
        or manifest.get("image_digest") != EXPECTED_IMAGE_DIGEST
    ):
        raise Infra("structured result record lacks M1.1 baseline manifest sha+digest")
    counts = doc.get("counts") or {}
    checks = {
        "primary_runs": PRIMARY_RUNS,
        "primary_passes": PRIMARY_RUNS,
        "oracle_trials": ORACLE_TRIALS,
        "oracle_conservation_ok": ORACLE_TRIALS,
        "oracle_taken_ok": ORACLE_TRIALS,
        "oracle_drift": 0,
        "oracle_leak_counter": 0,
        "max1_runs": WINDOW_RUNS,
        "max1_passes": WINDOW_RUNS,
        "max1_checked_out": 0,
        "max1_idle": 1,
        "window_determinism_n": WINDOW_RUNS,
        "window_distinct_states": 1,
        "window_distinct_schemas": 1,
        "leak_counter_before_drop": 1,
        "leak_counter_after_drop": 0,
        "egress_clean_blocked_events": 0,
    }
    for k, expected in checks.items():
        if counts.get(k) != expected:
            raise Infra(
                f"structured result record counts.{k}={counts.get(k)!r}, "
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
    if not isinstance(doc.get("poll_traces"), list) or len(doc["poll_traces"]) < WINDOW_RUNS:
        raise Infra("structured result record lacks 100 poll traces")
    det = doc.get("determinism") or {}
    if (
        det.get("n") != WINDOW_RUNS
        or det.get("identical_window_state_assertions") is not True
        or det.get("identical_record_schema") is not True
    ):
        raise Infra("structured result record lacks determinism verification")
    egress = doc.get("egress_guard") or {}
    if not egress.get("armed"):
        raise Infra("structured result record says egress guard not armed")
    if egress.get("clean_audit_lines") != 0:
        raise Infra("structured result record says clean egress audit non-empty")
    if not egress.get("negative_check_blocked"):
        raise Infra("structured result record says egress negative check not blocked")


def write_result_record(doc):
    path = os.path.join(OUT, "result_record.json")
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(json.dumps(doc, indent=2, sort_keys=True))
    os.replace(tmp, path)
    try:
        with open(path, "r") as f:
            loaded = json.load(f)
    except ValueError as e:
        raise Infra(f"structured result record is invalid JSON: {e}")
    validate_result_record(loaded)
    return path


def list_artifacts():
    names = []
    for name in sorted(os.listdir(OUT)):
        if name == "verdict.json" or name.startswith("."):
            continue
        if re.fullmatch(r".+\.(log|json|jsonl)", name):
            names.append(name)
    return names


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
                "window",
                "negative control",
                "leak",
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
        write_verdict([trial(1, "infra_error", "harness ended before it wrote a verdict")], [])
        return

    work = sys.argv[1] if len(sys.argv) > 1 else os.path.abspath(".")
    os.makedirs(OUT, exist_ok=True)
    write_verdict(
        [trial(1, "infra_error", "harness was stopped before it finished")], []
    )
    started = time.monotonic()
    result = {
        "schema_version": 1,
        "pass": False,
        "world_model": WORLD_MODEL,
        "baseline": {
            "source_commit": SOURCE_COMMIT,
            "image_digest": EXPECTED_IMAGE_DIGEST,
            "baseline_manifest": {
                "commit_sha": EXPECTED_COMMIT_SHA,
                "source_commit": SOURCE_COMMIT,
                "image_digest": EXPECTED_IMAGE_DIGEST,
            },
        },
        "counts": {},
        "leak_counter": {},
        "window_state": {},
        "taken_backend_set": [],
        "taken_backend_set_after_drop": [],
        "poll_traces": [],
        "determinism": {},
        "primary": {},
        "oracle": {},
        "negative_control": {},
        "egress_guard": {},
    }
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
        if "add_waiter" not in waiting_src:
            raise Violation(
                f"waiter enqueue via Inner::add_waiter is missing from {WAITING}"
            )

        guard_so = os.path.join(work, "libegress_guard.so")
        build_helper(
            os.path.join(HERE, "egress_guard.c"),
            guard_so,
            "egress_guard_build.log",
            shared=True,
        )
        neg_helper = os.path.join(work, "egress_negative")
        build_helper(
            os.path.join(HERE, "egress_negative.c"),
            neg_helper,
            "egress_negative_build.log",
            shared=False,
        )

        inject()
        built = build_binary("build_clean", 500)
        clean_bin = os.path.join(work, "pgdog_clean")
        shutil.copyfile(built, clean_bin)
        os.chmod(clean_bin, 0o755)

        mutated = mutate_waiting()
        if mutated:
            built_mutant = build_binary("build_mutant", 400)
            mutant_bin = os.path.join(work, "pgdog_mutant")
            shutil.copyfile(built_mutant, mutant_bin)
            os.chmod(mutant_bin, 0o755)
        else:
            write(
                os.path.join(OUT, "build_mutant.log"),
                "reclaim check-in call already absent in SUT before negative-"
                "control mutation; reusing clean binary as reverted build\n",
            )
            mutant_bin = clean_bin

        restore(work)
        commit_sha, commit_src = detect_commit_sha()
        result["baseline"]["commit_sha"] = commit_sha
        result["baseline"]["commit_sha_source"] = commit_src
        result["baseline"]["image"] = (
            "registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@"
            + EXPECTED_IMAGE_DIGEST
        )

        trial_log = os.path.join(OUT, "trial_1.log")
        write(trial_log, "")
        summary_parts = []

        # 1. Primary test 20/20 consecutive under armed zero-cloud egress guard.
        audit1, armed1 = make_guarded_env(
            SEED, "egress_primary.log", "armed_primary.log"
        )
        primary_passes = 0
        for k in range(1, PRIMARY_RUNS + 1):
            status, out, msg = run_test_guarded(
                clean_bin,
                PRIMARY_TEST,
                SEED,
                trial_log,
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
        check_egress_clean(audit1, armed1, PRIMARY_RUNS, "primary test")
        result["primary"] = {
            "test": PRIMARY_TEST,
            "runs": PRIMARY_RUNS,
            "passes": primary_passes,
        }
        result["counts"].update(
            {
                "primary_runs": PRIMARY_RUNS,
                "primary_passes": primary_passes,
                "egress_clean_blocked_events": 0,
            }
        )
        summary_parts.append(
            f"{PRIMARY_TEST} passed {primary_passes}/{PRIMARY_RUNS} consecutive "
            "runs under armed egress guard with empty audit log"
        )

        # 2. 1000 randomized occupy/release oracle trials.
        audit2, armed2 = make_guarded_env(SEED, "egress_oracle.log", "armed_oracle.log")
        status, out, msg = run_test_guarded(
            clean_bin,
            ORACLE_TEST,
            SEED,
            trial_log,
            audit2,
            armed2,
            guard_so,
            probe=True,
            timeout=120,
        )
        if status == "fail":
            raise Violation(msg)
        if f"PROBE_SEED seed={SEED}" not in out:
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
        check_egress_clean(audit2, armed2, 1, "oracle")
        result["oracle"] = {
            "trials": ORACLE_TRIALS,
            "conservation_ok": conservation_ok,
            "taken_ok": taken_ok,
            "drift": drift_sum,
            "leak_counter": 0,
        }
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
            "oracle 1000/1000 occupy/release trials conservation and |Taken|==active "
            "with zero drift and leak_counter=0"
        )

        # 3. 100/100 max=1 dropped-assigned-waiter window runs with traces +
        # determinism of window-state assertions and record schema (N=100 >= 5).
        audit3, armed3 = make_guarded_env(
            SEED, "egress_window.log", "armed_window.log"
        )
        window_log = os.path.join(OUT, "window_runs.log")
        write(window_log, "")
        window_jsonl = os.path.join(OUT, "window_records.jsonl")
        write(window_jsonl, "")
        window_schemas = set()
        state_schemas = set()
        records = []
        window_passes = 0
        for k in range(1, WINDOW_RUNS + 1):
            status, out, msg = run_test_guarded(
                clean_bin,
                WINDOW_TEST,
                SEED,
                window_log,
                audit3,
                armed3,
                guard_so,
                probe=True,
                timeout=30,
                extra={"PROVE_IT_RUN_INDEX": str(k)},
            )
            if status == "fail":
                raise Violation(
                    f"max=1 window harness run {k}/{WINDOW_RUNS} failed: {msg}"
                )
            if f"PROBE_SEED seed={SEED}" not in out:
                raise Infra(f"window run {k}: output lacks trial seed")
            lines = [
                l.split("M13_RECORD_JSON ", 1)[1]
                for l in out.splitlines()
                if l.startswith("M13_RECORD_JSON ")
            ]
            if len(lines) != 1:
                raise Infra(
                    f"window run {k}: expected one M13_RECORD_JSON line, got {len(lines)}"
                )
            try:
                rec = json.loads(lines[0])
            except ValueError as e:
                raise Infra(f"window run {k}: record is not valid JSON: {e}")
            rec["run"] = k
            schemas = validate_window_record(rec, k)
            window_schemas.add(schemas["record_schema"])
            state_schemas.add(schemas["window_state_schema"])
            if f"WINDOW_RESULT seed={SEED} run={k} checked_out=0 idle=1" not in out:
                raise Violation(
                    f"INVARIANT VIOLATED: max=1 run {k}/{WINDOW_RUNS} lacks expected "
                    "WINDOW_RESULT checked_out=0 idle=1 after wait() future drop"
                )
            if (
                f"WINDOW_RESULT_AFTER_WAITING seed={SEED} run={k} checked_out=0 idle=1"
                not in out
            ):
                raise Violation(
                    f"INVARIANT VIOLATED: max=1 run {k}/{WINDOW_RUNS} lacks expected "
                    "WINDOW_RESULT_AFTER_WAITING checked_out=0 idle=1"
                )
            records.append(rec)
            with open(window_jsonl, "a") as f:
                f.write(json.dumps(rec, sort_keys=True) + "\n")
            window_passes += 1
        check_egress_clean(audit3, armed3, WINDOW_RUNS, "max=1 window runs")
        if len(state_schemas) != 1:
            raise Violation(
                "INVARIANT VIOLATED: window-state assertions differ across "
                f"{WINDOW_RUNS} deterministic runs ({len(state_schemas)} variants)"
            )
        if len(window_schemas) != 1:
            raise Violation(
                "INVARIANT VIOLATED: emitted record schema not byte-stable across "
                f"{WINDOW_RUNS} repeated runs ({len(window_schemas)} variants)"
            )
        result["counts"].update(
            {
                "max1_runs": WINDOW_RUNS,
                "max1_passes": window_passes,
                "max1_checked_out": 0,
                "max1_idle": 1,
                "window_determinism_n": WINDOW_RUNS,
                "window_distinct_states": len(state_schemas),
                "window_distinct_schemas": len(window_schemas),
                "leak_counter_before_drop": 1,
                "leak_counter_after_drop": 0,
            }
        )
        result["determinism"] = {
            "n": WINDOW_RUNS,
            "identical_window_state_assertions": len(state_schemas) == 1,
            "identical_record_schema": len(window_schemas) == 1,
            "distinct_window_state_variants": len(state_schemas),
            "distinct_record_schema_variants": len(window_schemas),
        }
        first = records[0]
        result["window_state"] = first["window_state"]
        result["taken_backend_set"] = first["taken_backend_set_before_drop"]
        result["taken_backend_set_after_drop"] = first["taken_backend_set_after_drop"]
        result["leak_counter"] = {
            "before_drop": first["leak_counter_before_drop"],
            "after_drop": first["leak_counter_after_drop"],
        }
        result["poll_traces"] = [
            {
                "run": idx + 1,
                "poll_trace": r["poll_trace"],
                "wall_clock": r["wall_clock"],
            }
            for idx, r in enumerate(records)
        ]
        summary_parts.append(
            f"max=1 dropped waiter {window_passes}/{WINDOW_RUNS} runs observed "
            "checked_out=0 idle=1 with pre-drop taken=1 leak_counter=1 and "
            "trace-verified post-assignment/pre-next-poll drop; deterministic "
            f"window state and record schema across {WINDOW_RUNS} runs"
        )

        # 4. Negative control: reverted build (check-in removed) must leak.
        audit4, armed4 = make_guarded_env(
            SEED, "egress_negative_control.log", "armed_negative_control.log"
        )
        neg_log = os.path.join(OUT, "negative_control.log")
        write(neg_log, "")
        status, out, msg = run_test_guarded(
            mutant_bin,
            WINDOW_TEST,
            SEED,
            neg_log,
            audit4,
            armed4,
            guard_so,
            probe=True,
            timeout=60,
            extra={"PROVE_IT_RUN_INDEX": "999"},
        )
        check_egress_clean(audit4, armed4, 1, "negative control")
        if status == "pass":
            raise Violation(
                "negative control reverted build passed unexpectedly; check-in "
                "removal was not detected and the oracle failed to emit a leak"
            )
        if "INVARIANT VIOLATED:" not in out:
            raise Infra("negative control mutant failed without INVARIANT VIOLATED marker")
        lm = re.search(r"^LEAK_COUNTER n=(\d+)", out, re.M)
        if not lm:
            raise Infra("negative control mutant failed without LEAK_COUNTER line")
        leak = int(lm.group(1))
        if leak <= 0:
            raise Infra("negative control mutant emitted non-positive LEAK_COUNTER")
        result["negative_control"] = {
            "mutated_check_in_removed": bool(mutated),
            "failed_as_expected": True,
            "leak_counter": leak,
            "detail": first_line(
                next(
                    (
                        l
                        for l in out.splitlines()
                        if "INVARIANT VIOLATED:" in l or l.startswith("LEAK_COUNTER")
                    ),
                    "",
                )
            ),
        }
        result["counts"]["negative_control_leak_counter"] = leak
        summary_parts.append(
            f"negative control reverted build (check-in removed) emitted non-zero "
            f"LEAK_COUNTER n={leak} and failed with INVARIANT VIOLATED"
        )

        # 5. Negative egress check: guard must block a simulated external call.
        audit5, armed5 = make_guarded_env(
            SEED, "egress_negative_check.log", "armed_negative_check.log"
        )
        env = guarded_env(SEED, audit5, armed5)
        env["LD_PRELOAD"] = guard_so
        rc, out = run([neg_helper], 60, env, "pgdog")
        with open(trial_log, "a") as f:
            f.write(f"=== egress_negative_helper seed={SEED} rc={rc}\n{out}\n")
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
            raise Infra("egress negative helper output unrecognized: " + first_line(out))
        connect_rc, connect_errno, getaddrinfo_rc = map(int, m.groups())
        blocked_lines = [
            l for l in read(audit5).splitlines() if "EGRESS_BLOCKED" in l
        ]
        armed5_lines = [
            l
            for l in read(armed5).splitlines()
            if l.startswith("EGRESS_GUARD_ARMED")
        ]
        if len(armed5_lines) < 1:
            raise Infra("egress negative helper ran without armed guard")
        if not blocked_lines:
            raise Violation(
                "egress guard did not fail the run on simulated external endpoint"
            )
        if not any("kind=connect" in l for l in blocked_lines) or not any(
            "kind=getaddrinfo" in l for l in blocked_lines
        ):
            raise Violation(
                "egress guard audit lacks simulated connect/getaddrinfo block: "
                + first_line("\n".join(blocked_lines))
            )
        if connect_rc != -1 or connect_errno != 111 or getaddrinfo_rc == 0:
            raise Violation(
                f"egress guard did not deny simulated call: connect_rc={connect_rc} "
                f"connect_errno={connect_errno} getaddrinfo_rc={getaddrinfo_rc}"
            )
        result["egress_guard"] = {
            "armed": True,
            "clean_audit_lines": 0,
            "negative_check_blocked": True,
            "negative_blocked_events": len(blocked_lines),
            "negative_blocked_sample": blocked_lines[0][:200],
        }
        result["counts"]["egress_negative_blocked_events"] = len(blocked_lines)
        summary_parts.append(
            "egress guard blocked simulated external endpoint "
            f"({len(blocked_lines)} audit events, zero clean-run egress)"
        )

        # 6. Emit and validate the single structured machine-readable record.
        result["pass"] = True
        result["verdict_summary"] = "; ".join(summary_parts)
        write_result_record(result)
        summary = (
            "held: "
            + "; ".join(summary_parts)
            + f"; structured result_record.json emitted (world_model={WORLD_MODEL}, "
            f"baseline_manifest sha={EXPECTED_COMMIT_SHA}, digest={EXPECTED_IMAGE_DIGEST}); "
            f"seed={SEED}"
        )
        write_verdict([trial(1, "held", summary, started)], list_artifacts())
    except Violation as e:
        result["error"] = str(e)
        try:
            with open(os.path.join(OUT, "result_record.json"), "w") as f:
                f.write(json.dumps(result, indent=2, sort_keys=True))
        except Exception:
            pass
        write_verdict([trial(1, "violated", str(e), started)], list_artifacts())
    except Infra as e:
        result["error"] = str(e)
        try:
            with open(os.path.join(OUT, "result_record.json"), "w") as f:
                f.write(json.dumps(result, indent=2, sort_keys=True))
        except Exception:
            pass
        write_verdict([trial(1, "infra_error", str(e), started)], list_artifacts())
    except Exception as e:
        msg = f"harness error: {type(e).__name__}: {e}"
        write_verdict([trial(1, "infra_error", msg, started)], list_artifacts())
    finally:
        try:
            restore(work)
        except Exception:
            pass


if __name__ == "__main__":
    main()
