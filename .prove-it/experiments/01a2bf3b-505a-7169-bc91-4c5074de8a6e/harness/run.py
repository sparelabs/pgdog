#!/usr/bin/env python3
"""M4 harness: prm-a1, zero idle walsenders and min() == 0 in replication mode.

1. Build the unmodified PgDog sources plus the probe module; run the probe and
   the repository's own related tests for three seeds.
2. Build once more with switchable faults and check that each fault makes the
   probe fail, and that the same build passes with all faults off.
"""

import glob
import json
import os
import pwd
import re
import shutil
import signal
import socket
import subprocess
import sys
import time

OUT = os.environ["PROVE_IT_OUTPUT_DIR"]
START = time.monotonic()
BUDGET = 840  # seconds; trial_timeout_seconds is 900
TRIALS = 3
CYCLES_MIN, CYCLES_MAX = 20, 50
CYCLES_SAMPLES_MIN = 20
CYCLES_SAMPLES_MAX = 30
QUIESCENCE_SAMPLES = 10

POOL = "pgdog/src/backend/pool"
MOD, INNER, RECOVERY = (f"{POOL}/{f}.rs" for f in ("mod", "inner", "recovery"))
POOL_TEST = f"{POOL}/test/mod.rs"
PROBE_MOD = "prove_it_m4_churn_probe"
PROBE = f"{POOL}/{PROBE_MOD}.rs"
CASES = ".prove-it/models/pgdog-replication-maintenance-model/cases/visible"
CASES_ABS = os.path.abspath(CASES)
ADVERSARIAL = "adversarial-new-cmd-bypass-and-idle-walsender"
# Used only if the visible cases directory is absent (e.g. a stripped checkout).
FALLBACK_CASE = {
    "case_id": ADVERSARIAL,
    "inputs": {
        "configured_min_pool_size": 2,
        "bug_keep_min_pool_size": True,
        "maintenance_on": True,
        "streaming_copy_both": False,
        "abandoned_wal_stream": True,
        "bug_run_recovery_on_abandoned_wal": True,
        "commands": [{"type": "new_replication_command", "bug_bypass_maintenance": True}],
        "simulate_walsender_epipe": True,
        "bug_return_broken_pipe": True,
    },
}

T_MIN, T_CONTRACT, T_CHURN, T_CASES = (
    f"backend::pool::{PROBE_MOD}::prove_it_m4_{n}"
    for n in ("min_is_zero", "checkin_contract", "churn_cycles", "model_cases")
)
PRIMARY = "test_abandoned_wal_stream_skips_recovery"
# Repository test -> text of its own assertion about the invariant.
REPO_TESTS = {
    f"backend::pool::recovery::test::{PRIMARY}": "a WAL stream must check in synchronously",
    "backend::pool::test::test_replication_pool_keeps_no_idle_walsender":
        "a replication pool must not keep an idle WAL sender",
    "backend::pool::inner::test::test_replication_mode_keeps_no_minimum":
        "assertion `left == right` failed",
}

ENV_CHECK = 'std::env::var("PROVE_IT_M4_MUTANT").as_deref() == Ok("%s")'
# (file, anchor, code put after the anchor)
MUTATIONS = [
    (INNER, r"fn min\(&self\)\s*->\s*usize\s*\{",
     "if " + ENV_CHECK % "min" + " { return self.config.min; }"),
    (INNER, r"fn maybe_check_in\([^{]*\{",
     "if (" + ENV_CHECK % "retain" + " && server.replication_mode()) || ("
     + ENV_CHECK % "order" + " && server.can_check_in()) {"
     " self.taken.check_in(server.id())?; self.put(server, now);"
     " return Ok(CheckInResult { server_error: false, replenish: false }); }"),
    (RECOVERY, r"\bif needed(?= \{)", " || " + ENV_CHECK % "recovery"),
]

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


def write_verdict(trials, artifacts=()):
    outcomes = [t["outcome"] for t in trials]
    if "violated" in outcomes:
        status = "falsified"
        evidence = next(t["summary"] for t in trials if t["outcome"] == "violated")
    elif all(o == "held" for o in outcomes):
        status, evidence = "held", trials[0]["summary"]
    else:
        status = "unverified"
        evidence = next(t["summary"] for t in trials if t["outcome"] == "infra_error")
    doc = {
        "schema_version": 1,
        "mode": "invariant",
        "early_aborted_on_violation": False,
        "trials": trials,
        "failing_seeds": [t["seed"] for t in trials if t["outcome"] == "violated"],
        "observed_affected_paths": [
            INNER,
            RECOVERY,
            f"{POOL}/guard.rs",
            f"{POOL}/state.rs",
            f"{POOL}/pool_impl.rs",
            "pgdog/src/backend/server.rs",
        ],
        "findings": None,
        "artifacts": list(artifacts),
        "evaluated_assumptions": [
            {"assumption_id": "prm-a1", "status": status, "evidence": evidence}
        ],
    }
    tmp = os.path.join(OUT, ".verdict.tmp")
    with open(tmp, "w") as f:
        f.write(json.dumps(doc, indent=2))
    os.replace(tmp, os.path.join(OUT, "verdict.json"))


def trial(i, outcome, summary, started=None):
    ms = int((time.monotonic() - started) * 1000) if started else 0
    return {"trial": i, "outcome": outcome, "seed": trial_seed(i),
            "duration_ms": ms, "summary": summary[:1800]}


def run(cmd, limit, env=None, cwd=None):
    """Run cmd with a time limit. Returns (rc, output); rc None on timeout."""
    limit = min(limit, BUDGET - (time.monotonic() - START))
    if limit <= 0:
        raise Infra("harness time budget used up before: " + " ".join(cmd)[:200])
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, errors="replace", env=env, cwd=cwd,
                         start_new_session=True)
    try:
        out, _ = p.communicate(timeout=limit)
        return p.returncode, out
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        out, _ = p.communicate()
        return None, out


# ---- PostgreSQL ------------------------------------------------------------

def start_postgres(work):
    bins = sorted(glob.glob("/usr/lib/postgresql/*/bin"), reverse=True)
    if shutil.which("initdb"):
        bins.insert(0, os.path.dirname(os.path.realpath(shutil.which("initdb"))))
    bins = [b for b in bins if os.path.exists(b + "/initdb")]
    if not bins:
        raise Infra("PostgreSQL server binaries not found")
    with socket.socket() as s:
        s.settimeout(1)
        if s.connect_ex(("127.0.0.1", 5432)) == 0:
            raise Infra("127.0.0.1:5432 is in use; the harness needs its own PostgreSQL "
                        "there, so that every walsender in it belongs to PgDog")
    pg = os.path.join(work, "pg")
    os.makedirs(pg)
    env, wrap = dict(os.environ, HOME=pg), []
    if os.geteuid() == 0:
        for name in ("postgres", "nobody"):
            try:
                user = pwd.getpwnam(name)
                break
            except KeyError:
                continue
        else:
            raise Infra("running as root without a postgres or nobody user")
        os.chown(pg, user.pw_uid, user.pw_gid)
        os.chmod(work, 0o755)
        wrap = ["setpriv", "--reuid", str(user.pw_uid), "--regid", str(user.pw_gid),
                "--clear-groups"]
    rc, out = run(wrap + [bins[0] + "/initdb", "-D", pg + "/data", "-U", "pgdog",
                          "--auth=trust", "--no-locale", "-E", "UTF8"], 60, env, pg)
    if rc != 0:
        raise Infra("initdb failed: " + out[-300:])
    opts = (f"-k {pg} -h 127.0.0.1 -p 5432 -c wal_level=logical -c max_wal_senders=50 "
            "-c max_replication_slots=50 -c max_connections=100 -c fsync=off")
    rc, out = run(wrap + [bins[0] + "/pg_ctl", "-D", pg + "/data", "-l", pg + "/log",
                          "-w", "-t", "40", "-o", opts, "start"], 60, env, pg)
    if rc != 0:
        raise Infra("PostgreSQL start failed: " + out[-300:])
    psql = [bins[0] + "/psql", "-h", "127.0.0.1", "-U", "pgdog", "-d", "postgres",
            "-v", "ON_ERROR_STOP=1", "-Atc"]
    for sql in ("ALTER USER pgdog PASSWORD 'pgdog'", "CREATE DATABASE pgdog", "SELECT version()"):
        rc, out = run(psql + [sql], 20, env, pg)
        if rc != 0:
            raise Infra("PostgreSQL setup failed: " + out[-300:])
    return lambda: run(wrap + [bins[0] + "/pg_ctl", "-D", pg + "/data", "-m", "immediate",
                               "stop"], 20, env, pg), out.strip()


# ---- sources and builds ----------------------------------------------------

def read(path):
    with open(path) as f:
        return f.read()


def write(path, text):
    with open(path, "w") as f:
        f.write(text)


def inject(work):
    for path in (MOD, INNER, RECOVERY):
        copy = os.path.join(work, "backup.tmp", path)
        os.makedirs(os.path.dirname(copy), exist_ok=True)
        shutil.copyfile(path, copy)
    os.rename(os.path.join(work, "backup.tmp"), os.path.join(work, "backup"))
    here = os.path.dirname(os.path.abspath(__file__))
    shutil.copyfile(os.path.join(here, "probe_test.rs"), PROBE)
    write(MOD, read(MOD) + f"\n#[cfg(test)]\nmod {PROBE_MOD};\n")


def restore(work):
    backup = os.path.join(work, "backup")
    if os.path.isdir(backup):
        for path in (MOD, INNER, RECOVERY):
            shutil.copyfile(os.path.join(backup, path), path)
        if os.path.exists(PROBE):
            os.remove(PROBE)


def mutate():
    for path, anchor, code in MUTATIONS:
        text, n = re.subn(anchor, lambda m: m.group(0) + code, read(path))
        if n != 1:
            raise Infra(f"mutation build: anchor {anchor!r} found {n} times in {path}")
        write(path, text)


def build(name, limit):
    """Build the pgdog test binary and return its path."""
    rc, out = run(["cargo", "test", "-p", "pgdog", "--bin", "pgdog", "--no-run",
                   "--message-format=json-render-diagnostics"], limit)
    log = "\n".join(l for l in out.splitlines() if not l.startswith("{"))
    write(os.path.join(OUT, name + ".log"), log)
    if rc is None:
        raise Infra(f"{name}: cargo timed out")
    if rc != 0:
        errors = [l for l in log.splitlines() if l.startswith("error")]
        kind = "compilation failed" if any(
            l.startswith("error[E") or "could not compile" in l for l in errors
        ) else "cargo failed"
        raise Infra(f"{kind}: {name}: " + " | ".join(errors[:3] or [log[-300:]]))
    for line in out.splitlines():
        if line.startswith("{"):
            msg = json.loads(line)
            if (msg.get("reason") == "compiler-artifact" and msg.get("executable")
                    and msg["target"]["name"] == "pgdog" and msg["profile"]["test"]):
                return msg["executable"]
    raise Infra(f"{name}: cargo reported no test executable")


# ---- running tests ---------------------------------------------------------

def run_test(binary, test, seed, log, mutant=None, case=None):
    """Run one test by its exact name.

    Returns ("pass" | "fail", output, assertion message). "fail" means that the
    test's own assertion about the invariant failed. All else raises Infra.
    """
    env = dict(os.environ, PROVE_IT_TRIAL_SEED=str(seed), RUST_MIN_STACK="4194304",
               PROVE_IT_M4_CASES_DIR=CASES_ABS, RUST_BACKTRACE="0",
               CARGO_MANIFEST_DIR=os.path.abspath("pgdog"))
    for key, value in (("PROVE_IT_M4_MUTANT", mutant), ("PROVE_IT_M4_CASE", case)):
        env.pop(key, None)
        if value:
            env[key] = value
    rc, out = run([binary, test, "--exact", "--test-threads=1", "--nocapture"],
                  120, env, "pgdog")
    short = test.split("::")[-1]
    with open(os.path.join(OUT, log), "a") as f:
        f.write(f"=== {short} seed={seed} mutant={mutant} case={case} rc={rc}\n{out}\n")
    if rc is None:
        raise Infra(f"{short}: timed out")
    if rc == 0 and re.search(r"^test result: ok\. 1 passed; 0 failed", out, re.M):
        return "pass", out, ""
    if rc == 0 and re.search(r"^test result: ok\. 0 passed", out, re.M):
        raise Infra(f"{short}: no such test, 0 tests ran")
    marker = REPO_TESTS.get(test, "INVARIANT VIOLATED:")
    message = next((l.strip() for l in out.splitlines() if marker in l), None)
    if rc == 101 and message and re.search(r"^test result: FAILED\. 0 passed; 1 failed", out, re.M):
        return "fail", out, f"{short}: {message}"
    hint = re.search(r"^.*(?:CONTROL FAILED|SETUP FAILED|panicked at)[^\n]*(?:\n[^\n]*)?", out, re.M)
    raise Infra(f"{short}: rc={rc}: " + (hint.group(0) if hint else out[-300:]).replace("\n", " "))


def need(pattern, out, what):
    m = re.search(pattern, out, re.M)
    if not m:
        raise Infra(f"passing output lacks {what}")
    return m


def clean_trial(binary, i, cases):
    log, seed = f"trial_{i}.log", trial_seed(i)

    def passes(test):
        result, out, message = run_test(binary, test, seed, log)
        if result == "fail":
            raise Violation(message)
        return out

    need(r"\bM4_MIN checks=15 controls=15$", passes(T_MIN), "15 min() checks and 15 controls")
    need(r"\bM4_CONTRACT reusable=closed stream=closed reason=ReplicationMode "
         r"idle_walsenders=0 checked_out=0 idle_list=0 idle_returns=0 "
         r"closed_replication_mode=2 control_idle=1$",
         passes(T_CONTRACT), "the check-in contract result")

    out = passes(T_CHURN)
    need(rf"\bM4_SEED seed={seed}$", out, "the seed")
    cfg = need(r"\bM4_CYCLES_CONFIG cycles=(\d+) configured_min=([1-9]\d*)$",
               out, "the cycles config")
    cycles, minimum = int(cfg.group(1)), int(cfg.group(2))
    if not CYCLES_SAMPLES_MIN <= cycles <= CYCLES_SAMPLES_MAX or not (
            CYCLES_MIN <= cycles <= CYCLES_MAX):
        raise Infra(f"cycle count {cycles} outside 20-50 / seeded 20-30 range")
    obs_pattern = re.compile(
        r"^M4_OBS cycle=(\d+) seed=(\d+) delay_ms=(\d+) idle_walsenders=(\d+) "
        r"pg_walsenders=(\d+) checked_out=(\d+) idle_list=(\d+) min=(\d+) "
        r"configured_min=(\d+) connect_count=(\d+) opened=(\d+) "
        r"closed_replication_mode=(\d+) idle_returns=(\d+)$", re.M)
    obs = obs_pattern.findall(out)
    if len(obs) != cycles:
        raise Infra(f"expected {cycles} cycle observations, got {len(obs)}")
    for idx, row in enumerate(obs, 1):
        cycle, oseed, _delay, iw, pgw, co, il, mn, cfgmin, cc, opened, closed, ret = (
            int(x) for x in row)
        if cycle != idx or oseed != seed or cfgmin != minimum:
            raise Infra(f"cycle observation {idx} has wrong cycle/seed/min: {row}")
        if any((iw, pgw, co, il, mn, ret)) or cc != idx or opened != idx or closed != idx:
            raise Infra(f"cycle observation {idx} violates quiescent counters: {row}")
    need(rf"\bM4_QUIESCENCE samples={QUIESCENCE_SAMPLES} idle_walsenders=0 "
         r"pg_walsenders=0 checked_out=0 idle_list=0 min=0$",
         out, "the quiescence samples")
    expected_churn = (
        f"M4_CHURN cycles={cycles} abandoned_copyboth={cycles} clients={cycles} "
        f"opens={cycles} connect_count={cycles} fresh_walsenders_per_client=1.00 "
        f"idle_walsenders=0 checked_out=0 idle_list=0 idle_returns=0 "
        f"closed_replication_mode={cycles} pg_walsenders=0 "
        f"samples={QUIESCENCE_SAMPLES} configured_min={minimum}")
    need(re.escape(expected_churn) + r"$", out, "the churn summary")

    out = passes(T_CASES)
    case_pattern = re.compile(
        r"^M4_CASE id=(\S+) configured_min=(\d+) idle_walsenders=0 pg_walsenders=0 "
        r"checked_out=0 idle_list=0 idle_returns=0 closed_replication_mode=1 "
        r"recovery=none$", re.M)
    ran = case_pattern.findall(out)
    if sorted(cid for cid, _ in ran) != sorted(cases):
        raise Infra(f"expected model cases {sorted(cases)}, ran {ran}")
    for cid, cfgmin in ran:
        expected_min = cases[cid]["inputs"]["configured_min_pool_size"]
        if int(cfgmin) != int(expected_min):
            raise Infra(f"model case {cid} ran configured_min={cfgmin}, expected {expected_min}")
    need(rf"\bM4_CASES ran={len(cases)}$", out, "the number of model cases run")

    for test in REPO_TESTS:
        passes(test)
    return (f"min()==0 for 15 configs (15 non-replication controls returned configured "
            f"non-zero mins); check-in contract closed reusable+stream with "
            f"ReplicationMode, idle_returns=0; {cycles} sequential abandoned CopyBoth "
            f"streams (configured min={minimum}): idle_walsenders=0 checked_out=0 "
            f"idle_list=0 pg_walsenders=0 at every observation, {cycles} fresh "
            f"walsenders ({cycles} opens, connect_count={cycles}, "
            f"fresh_walsenders_per_client=1.00), {cycles}/{cycles} closed as "
            f"ReplicationMode; {QUIESCENCE_SAMPLES} quiescence samples all zero; "
            f"model cases passed: {len(ran)}; {PRIMARY}, "
            f"test_replication_pool_keeps_no_idle_walsender and "
            f"test_replication_mode_keeps_no_minimum passed")


def mutation_proof(mutation_case):
    """Every fault must fail its test with the expected observation."""
    mutate()
    binary = build("build_mutated", 400)
    seed, log = trial_seed(1), "mutation.log"

    for test, case in ((T_CASES, mutation_case), (T_CONTRACT, None)):
        result, _, message = run_test(binary, test, seed, log, None, case)
        if result != "pass":
            raise Infra("mutated build fails with all faults off: " + message)
    runs = [
        ("retain", T_CASES, mutation_case, r"idle replication connections == [1-9]"),
        ("min", T_CASES, mutation_case, r"PoolInner::min\(\) == [1-9]"),
        ("recovery", T_CASES, mutation_case, r"recovery started on an abandoned WAL"),
        ("retain", T_CHURN, None, r"idle replication connections == [1-9]"),
        ("order", T_CONTRACT, None, r"idle replication connections == [1-9]"),
    ]
    killed = []
    for mutant, test, case, expected in runs:
        name = f"{mutant}/{test.split('prove_it_m4_')[-1]}"
        result, _, message = run_test(binary, test, seed, log, mutant, case)
        if result != "fail":
            raise Infra(f"mutant {name} survived: the probe can't detect this fault")
        if not re.search(expected, message):
            raise Infra(f"mutant {name} failed for another reason: {message}")
        killed.append(name)
    return f"mutants killed {len(killed)}/{len(runs)}: " + ", ".join(killed)


def experiment(work):
    # Checks that need no build.
    if re.search(rf"\bmod\s+{PROBE_MOD}\b", read(MOD)) or os.path.exists(PROBE):
        raise Violation(f"tamper guard: {PROBE_MOD} already exists in the sources")
    inner = read(INNER)
    if not re.search(r"\bfn\s+min\s*\(\s*&self\s*\)\s*->\s*usize\b", inner):
        raise Violation("required symbol Inner::min() is missing from " + INNER)
    if not re.search(r"\bfn\s+maybe_check_in\s*\(", inner):
        raise Violation("required symbol PoolInner::maybe_check_in is missing from " + INNER)
    if "DisconnectReason::ReplicationMode" not in inner:
        raise Violation("required DisconnectReason::ReplicationMode branch is missing from " + INNER)
    if not re.search(rf"fn\s+{PRIMARY}\s*\(", read(RECOVERY)):
        raise Violation(f"required test {PRIMARY} is missing from {RECOVERY}")
    if not re.search(r"fn\s+test_replication_pool_keeps_no_idle_walsender\s*\(",
                     read(POOL_TEST)):
        raise Violation(f"required test test_replication_pool_keeps_no_idle_walsender "
                        f"is missing from {POOL_TEST}")
    if not re.search(r"fn\s+test_replication_mode_keeps_no_minimum\s*\(", inner):
        raise Violation(f"required test test_replication_mode_keeps_no_minimum "
                        f"is missing from {INNER}")
    global CASES_ABS
    cases = {}
    for path in sorted(glob.glob(CASES + "/*.json")):
        case = json.loads(read(path))
        if case.get("inputs", {}).get("abandoned_wal_stream") is True:
            cases[case["case_id"]] = case
    cases_source = "visible"
    if not cases:
        cases = {FALLBACK_CASE["case_id"]: FALLBACK_CASE}
        cases_source = "embedded-fallback"
        fallback_dir = os.path.join(work, "cases_fallback")
        os.makedirs(fallback_dir, exist_ok=True)
        write(os.path.join(fallback_dir, ADVERSARIAL + ".json"),
              json.dumps(FALLBACK_CASE, indent=2))
        CASES_ABS = fallback_dir
    mutation_case = None
    for case_id, case in cases.items():
        inputs = case.get("inputs", {})
        if (inputs.get("abandoned_wal_stream") is True
                and isinstance(inputs.get("configured_min_pool_size"), int)
                and inputs["configured_min_pool_size"] >= 1):
            if case_id == ADVERSARIAL:
                mutation_case = case_id
                break
            mutation_case = mutation_case or case_id
    if mutation_case is None:
        raise Infra(f"no visible prm-a1 model case found in {CASES}")

    stop, version = start_postgres(work)
    try:
        inject(work)
        built = build("build_clean", 600)
        # The mutated build overwrites cargo's file.
        binary = os.path.join(work, "pgdog_clean")
        shutil.copy(built, binary)

        trials = []
        for i in range(1, TRIALS + 1):
            started = time.monotonic()
            try:
                trials.append(trial(i, "held",
                                    clean_trial(binary, i, cases) +
                                    f"; model_cases_source={cases_source}; mutation_case={mutation_case}",
                                    started))
            except Violation as e:
                trials.append(trial(i, "violated", str(e), started))
            except Infra as e:
                trials.append(trial(i, "infra_error", str(e), started))
        if all(t["outcome"] == "held" for t in trials):
            try:
                proof = mutation_proof(mutation_case)
                for t in trials:
                    t["summary"] += f"; {proof}; {version.split(' on ')[0]}"
            except Infra as e:
                trials = [trial(i, "infra_error", f"mutation proof: {e}")
                          for i in range(1, TRIALS + 1)]
        return trials
    finally:
        restore(work)
        try:
            stop()
        except Infra:
            pass  # run.sh kills it


def main():
    if sys.argv[1] == "--fallback":
        write_verdict([trial(1, "infra_error", "harness ended before it wrote a verdict")])
        return
    # Written first, so that a killed harness still leaves a verdict.
    write_verdict([trial(1, "infra_error", "harness was stopped before it finished")])
    try:
        trials = experiment(sys.argv[1])
    except Violation as e:
        trials = [trial(1, "violated", str(e), START)]
    except Infra as e:
        trials = [trial(1, "infra_error", str(e), START)]
    except Exception as e:
        trials = [trial(1, "infra_error", f"harness error: {type(e).__name__}: {e}", START)]
    logs = [n for n in sorted(os.listdir(OUT))
            if re.fullmatch(r"(trial_\d+|mutation|build_\w+)\.log", n)]
    write_verdict(trials, logs)


main()
