#!/usr/bin/env python3
"""M5 harness: the unlocked window from Guard::cleanup to maybe_check_in.

Starts a private PostgreSQL, puts the probe module and four hook calls into the
PgDog sources, builds the test binary once and runs the probe for three seeds.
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
FIXED, REPEATS, RANDOM_RUNS = 23, 3, 200

POOL = "pgdog/src/backend/pool"
MOD, GUARD, RECOVERY, INNER, POOL_IMPL = (
    f"{POOL}/{f}.rs" for f in ("mod", "guard", "recovery", "inner", "pool_impl"))
SERVER, STREAM = "pgdog/src/backend/server.rs", "pgdog/src/net/stream.rs"
PROBE_MOD = "prove_it_m5_window_probe"
PROBE = f"{POOL}/{PROBE_MOD}.rs"
CALL = f"#[cfg(test)] super::{PROBE_MOD}::"
AT = f"super::{PROBE_MOD}::Point::"

T_WINDOW = f"backend::pool::{PROBE_MOD}::prove_it_m5_checkin_window"
PRIMARY = "test_abandoned_wal_stream_skips_recovery"
T_PRIMARY = f"backend::pool::recovery::test::{PRIMARY}"
# Repository test -> text of its own assertion about the invariant.
REPO_TESTS = {T_PRIMARY: "a WAL stream must check in synchronously"}

# (file, anchor that must match once, text put before it, text put after it)
HOOKS = [
    (GUARD, r"let cleanup = Cleanup::new\(self, &mut server\);",
     f"{CALL}hook({AT}Enter, &mut server);\n", ""),
    (RECOVERY, r"let needed\s*=[^;]*;",
     f"{CALL}hook({AT}BeforeSnapshot, &mut server);\n",
     f"\n{CALL}snapshot(&server, needed);\n{CALL}hook({AT}AfterSnapshot, &mut server);\n"),
    (RECOVERY, r"fn checkin\(pool: &Pool, (?:mut )?server: Box<Server>\)[^{]*\{", "",
     f"\n#[cfg(test)] let mut server = server;\n{CALL}hook({AT}BeforeCheckin, &mut server);\n"),
    (RECOVERY, r"async fn cleanup_internal\([^{]*\{", "",
     f"\n{CALL}recovery_started(server);\n"),
]
APPEND = {
    MOD: f"\n#[cfg(test)]\nmod {PROBE_MOD};\n",
    STREAM: """
#[cfg(test)]
impl Stream {
    pub(crate) fn prove_it_set_io_in_progress(&mut self, on: bool) {
        self.io_in_progress = on;
    }
}
""",
    SERVER: """
#[cfg(test)]
impl Server {
    pub(crate) fn prove_it_set_io_in_progress(&mut self, on: bool) {
        self.stream.as_mut().unwrap().prove_it_set_io_in_progress(on);
    }
    /// true: CopyBoth is open. false: it ended and ReadyForQuery was read.
    pub(crate) fn prove_it_set_streaming(&mut self, on: bool) {
        self.streaming = on;
        self.stats_mut().state(if on { State::ReceivingData } else { State::Idle });
    }
    pub(crate) fn prove_it_set_in_transaction(&mut self) {
        self.in_transaction = true;
    }
}
""",
}
FILES = (MOD, GUARD, RECOVERY, SERVER, STREAM)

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


def write_verdict(trials, artifacts=(), assumption=("unverified", "no complete run")):
    status, evidence = assumption
    doc = {
        "schema_version": 1,
        "mode": "invariant",
        "early_aborted_on_violation": False,
        "trials": trials,
        "failing_seeds": [t["seed"] for t in trials if t["outcome"] == "violated"],
        "observed_affected_paths": [
            GUARD, RECOVERY, INNER, POOL_IMPL, SERVER, STREAM,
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
                        "there, so that all backends in it are its own")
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
    texts = {path: read(path) for path in FILES}
    for path, anchor, before, after in HOOKS:
        texts[path], n = re.subn(
            anchor, lambda m: before + m.group(0) + after, texts[path])
        if n != 1:
            raise Infra(f"hook anchor {anchor!r} found {n} times in {path}")
    for path in FILES:
        copy = os.path.join(work, "backup.tmp", path)
        os.makedirs(os.path.dirname(copy), exist_ok=True)
        shutil.copyfile(path, copy)
    os.rename(os.path.join(work, "backup.tmp"), os.path.join(work, "backup"))
    here = os.path.dirname(os.path.abspath(__file__))
    shutil.copyfile(os.path.join(here, "probe_test.rs"), PROBE)
    for path in FILES:
        write(path, texts[path] + APPEND.get(path, ""))


def restore(work):
    backup = os.path.join(work, "backup")
    if os.path.isdir(backup):
        for path in FILES:
            shutil.copyfile(os.path.join(backup, path), path)
        if os.path.exists(PROBE):
            os.remove(PROBE)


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

def run_test(binary, test, seed, log):
    """Run one test by its exact name. Returns (output, violations).

    No violations means that the test ran and passed. Violations are the test's
    own assertion lines. All else raises Infra.
    """
    env = dict(os.environ, PROVE_IT_TRIAL_SEED=str(seed), RUST_MIN_STACK="4194304",
               RUST_BACKTRACE="0", CARGO_MANIFEST_DIR=os.path.abspath("pgdog"))
    rc, out = run([binary, test, "--exact", "--test-threads=1", "--nocapture"],
                  200, env, "pgdog")
    short = test.split("::")[-1]
    with open(os.path.join(OUT, log), "a") as f:
        f.write(f"=== {short} seed={seed} rc={rc}\n{out}\n")
    if rc is None:
        raise Infra(f"{short}: timed out")
    if rc == 0 and re.search(r"^test result: ok\. 1 passed; 0 failed", out, re.M):
        return out, []
    if rc == 0 and re.search(r"^test result: ok\. 0 passed", out, re.M):
        raise Infra(f"{short}: no such test, 0 tests ran")
    marker = REPO_TESTS.get(test, "INVARIANT VIOLATED: ")
    found = [l.strip() for l in out.splitlines() if marker in l]
    if rc == 101 and found and re.search(r"^test result: FAILED\. 0 passed; 1 failed", out, re.M):
        return out, found
    hint = re.search(r"^.*(?:CONTROL FAILED|SETUP FAILED|panicked at)[^\n]*(?:\n[^\n]*)?", out, re.M)
    raise Infra(f"{short}: rc={rc}: " + (hint.group(0) if hint else out[-300:]).replace("\n", " "))


SUMMARY = re.compile(
    r"^M5_SUMMARY fixed=(\d+) repeats=(\d+) random_runs=(\d+) distinct_seeds=(\d+) "
    r"replayed=(\d+) replay_mismatches=(\d+) runs=(\d+) recovery_spawns=(\d+) "
    r"idle_retentions=(\d+) violations=(\d+)$", re.M)


def one_trial(binary, i):
    """Returns (outcome, summary, prm-a1 status)."""
    log, seed = f"trial_{i}.log", trial_seed(i)
    out, violations = run_test(binary, T_WINDOW, seed, log)
    _, primary = run_test(binary, T_PRIMARY, seed, log)
    if not re.search(rf"\bM5_SEED seed={seed}$", out, re.M):
        raise Infra("the test did not print its seed")
    if not re.search(r"^M5_CONTROL needed=true recoveries=1 checked_out=1 idle=1 closes=0$",
                     out, re.M):
        raise Infra("the test did not print the control result")
    m = SUMMARY.search(out)
    if not m:
        if violations:  # stopped at an assertion before the summary
            return "violated", f"prove_it_m5_checkin_window: {violations[0]}", "unverified"
        raise Infra("passing output lacks the summary")
    fixed, repeats, rand, distinct, replayed, differ, runs, spawns, idle, bad = map(int, m.groups())
    counts = (f"{fixed} fixed interleavings x{repeats}, {rand} random seeds each replayed "
              f"({replayed}), {runs} runs: recovery_spawns={spawns} idle_retentions={idle} "
              f"replay_mismatches={differ}")
    complete = (fixed, repeats, rand, distinct, replayed, runs) == (
        FIXED, REPEATS, RANDOM_RUNS, RANDOM_RUNS, RANDOM_RUNS,
        FIXED * REPEATS + 2 * RANDOM_RUNS)
    prm = "falsified" if spawns or idle or primary else "held" if complete else "unverified"
    if violations or primary:
        names = [v.split("INVARIANT VIOLATED: ")[-1] for v in violations
                 if "violations in total" not in v]
        text = "; ".join(([f"{PRIMARY}: {primary[0]}"] if primary else []) + names[:8])
        return "violated", (f"prove_it_m5_checkin_window: {len(names)} violations: {text} "
                            f"[{counts}]"), prm
    lines = [len(re.findall(p, out, re.M)) for p in (
        r"^M5_FIXED name=\S+ needed=false ", r"^M5_RANDOM run=\d+ seed=\d+ .* needed=false ")]
    if not complete or lines != [FIXED, RANDOM_RUNS] or spawns or idle or differ or bad:
        raise Infra(f"incomplete or inconsistent passing run: {m.group(0)}, lines={lines}")
    return "held", f"prove_it_m5_checkin_window and {PRIMARY} passed; {counts}", prm


def experiment(work):
    # Checks that need no build.
    if os.path.exists(PROBE) or any("prove_it_" in read(path) for path in FILES):
        raise Violation("tamper guard: names of the harness already exist in the sources")
    if not re.search(rf"fn\s+{PRIMARY}\s*\(", read(RECOVERY)):
        raise Violation(f"required test {PRIMARY} is missing from {RECOVERY}")

    stop, version = start_postgres(work)
    try:
        inject(work)
        binary = build("build", 600)
        trials, statuses = [], []
        for i in range(1, TRIALS + 1):
            started = time.monotonic()
            try:
                outcome, summary, prm = one_trial(binary, i)
                summary += "; " + version.split(" on ")[0]
            except Infra as e:
                outcome, summary, prm = "infra_error", str(e), "unverified"
            trials.append(trial(i, outcome, summary, started))
            statuses.append(prm)
        status = next((s for s in ("falsified", "unverified") if s in statuses), "held")
        return trials, (status, trials[0]["summary"])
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
    assumption = ("unverified", "no complete run")
    try:
        trials, assumption = experiment(sys.argv[1])
    except Violation as e:
        trials = [trial(1, "violated", str(e), START)]
    except Infra as e:
        trials = [trial(1, "infra_error", str(e), START)]
    except Exception as e:
        trials = [trial(1, "infra_error", f"harness error: {type(e).__name__}: {e}", START)]
    logs = [n for n in sorted(os.listdir(OUT)) if re.fullmatch(r"(trial_\d+|build)\.log", n)]
    write_verdict(trials, logs, assumption)


main()
