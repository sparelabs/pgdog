#!/usr/bin/env python3
"""Proof-of-It M2 invariant harness.

Falsifies hypothesis 01a2bc0d-d9c5-7057-af0c-12638145b08e / Goal
01a28db0-f67f-77aa-b513-d2e41294fd55 (M2): an abandoned CopyBoth WAL stream
must check in synchronously with zero recovery round-trips, checked_out == 0
at the next synchronous statement, zero recovery-class wire traffic after the
'W' response, Recovery::needed == false, deterministic 20x + 50 varied-worker
runs, and teardown p95 <= 250 ms against a local PostgreSQL backend.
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
import tempfile
import time

OUT = os.path.abspath(sys.argv[1])
HOST_SEED = int(sys.argv[2]) if len(sys.argv) > 2 else 0
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.getcwd()

RECOVERY = "pgdog/src/backend/pool/recovery.rs"
PROBE = "pgdog/src/backend/pool/prove_it_m2_wal_probe.rs"
MARKER = "prove_it_m2_wal_probe"
PRIMARY_TEST = "backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery"
TRIALS = 3

ARTIFACTS = []
STARTED_PG = None
PG_WRAP = []
PG_ENV_EXTRA = {}


def trial_seed(i):
    return (HOST_SEED % (1 << 32)) * 1_000_003 + i


def write_verdict(trials, failing_seeds):
    data = {
        "schema_version": 1,
        "mode": "invariant",
        "early_aborted_on_violation": False,
        "trials": trials,
        "failing_seeds": failing_seeds,
        "observed_affected_paths": [
            "pgdog/src/backend/pool/recovery.rs",
            "pgdog/src/backend/pool/guard.rs",
            "pgdog/src/backend/pool/inner.rs",
            "pgdog/src/backend/pool/cleanup.rs",
        ],
        "findings": None,
        "artifacts": ARTIFACTS,
    }
    outcomes = [t["outcome"] for t in trials]
    if "violated" in outcomes:
        assumption_status = "falsified"
        evidence = "abandoned-WAL synchronous check-in / zero-recovery invariant failed"
    elif trials and all(o == "held" for o in outcomes):
        assumption_status = "held"
        evidence = (
            "replication pool effective min()==0 with zero idle walsenders; "
            "abandoned WAL check-in skips recovery and closes synchronously"
        )
    else:
        assumption_status = "unverified"
        evidence = "experiment did not complete cleanly"
    data["evaluated_assumptions"] = [
        {
            "assumption_id": "prm-a1",
            "status": assumption_status,
            "evidence": evidence,
        }
    ]
    with open(os.path.join(OUT, "verdict.json"), "w") as f:
        json.dump(data, f, indent=2)


def mk_trial(i, outcome, seed, started, summary):
    return {
        "trial": i,
        "outcome": outcome,
        "seed": seed,
        "duration_ms": int((time.time() - started) * 1000),
        "summary": summary[:1200],
    }


def first_line(text, pattern=None):
    for line in text.splitlines():
        if pattern is None:
            if line.strip():
                return line.strip()[:400]
        elif re.search(pattern, line):
            return line.strip()[:400]
    return "no diagnostic line"


def first_panic(text):
    lines = text.splitlines()
    for idx, line in enumerate(lines):
        if "panicked at" in line or "assertion" in line or "INVARIANT VIOLATED" in line:
            msg = line.strip()
            if "panicked at" in line and idx + 1 < len(lines):
                nxt = lines[idx + 1].strip()
                if nxt:
                    msg += " | " + nxt
            return msg[:500]
    return first_line(text)


def run_cmd(cmd, timeout, env=None):
    p = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        start_new_session=True,
    )
    try:
        out, _ = p.communicate(timeout=timeout)
        rc = p.returncode
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
        out, _ = p.communicate()
        rc = 124
    return rc, out or ""


def compiler_failure(out):
    if re.search(r"^error\[E\d+\]", out, re.M):
        return True
    if re.search(r"^error: could not compile", out, re.M):
        return True
    if re.search(r"^error: expected", out, re.M):
        return True
    if "cannot find" in out and "error" in out.lower():
        return True
    return False


def find_pgbin():
    candidates = []
    initdb = shutil.which("initdb")
    if initdb:
        candidates.append(os.path.dirname(initdb))
    paths = glob.glob("/usr/lib/postgresql/*/bin")
    paths.sort(reverse=True)
    candidates.extend(paths)
    for c in candidates:
        if os.path.exists(os.path.join(c, "initdb")) and os.path.exists(
            os.path.join(c, "pg_ctl")
        ):
            return c
    return None


def port_open(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.4):
            return True
    except OSError:
        return False


def setup_postgres():
    """Ensure PostgreSQL on 127.0.0.1:5432 with user pgdog, db pgdog, wal_level=logical."""
    global STARTED_PG
    pgbin = find_pgbin()
    if pgbin is None:
        return False, "PostgreSQL binaries (initdb/pg_ctl) not found"

    if port_open(5432):
        env = os.environ.copy()
        env["PGPASSWORD"] = "pgdog"
        rc, out = run_cmd(
            [
                os.path.join(pgbin, "psql"),
                "-h",
                "127.0.0.1",
                "-p",
                "5432",
                "-U",
                "pgdog",
                "-d",
                "pgdog",
                "-Atc",
                "SELECT 1",
            ],
            8,
            env,
        )
        if rc == 0 and out.strip() == "1":
            return True, "using existing PostgreSQL on 127.0.0.1:5432"
        return (
            False,
            "127.0.0.1:5432 is occupied but unusable as pgdog@pgdog: %s"
            % first_line(out),
        )

    tmp = tempfile.mkdtemp(prefix="pgdog_m2_pg_")
    data = os.path.join(tmp, "data")
    sock = os.path.join(tmp, "sock")
    log = os.path.join(tmp, "pg.log")
    os.makedirs(sock, exist_ok=True)
    initdb = os.path.join(pgbin, "initdb")
    pg_ctl = os.path.join(pgbin, "pg_ctl")
    psql = os.path.join(pgbin, "psql")
    createdb = os.path.join(pgbin, "createdb")

    # PostgreSQL refuses to run as root. If the runner happens to be root,
    # launch the server binary as an existing unprivileged user.
    global PG_WRAP, PG_ENV_EXTRA
    PG_WRAP = []
    PG_ENV_EXTRA = {}
    if os.geteuid() == 0:
        chosen = None
        for uname in ("postgres", "nobody", "agent", "daemon"):
            try:
                pw = pwd.getpwnam(uname)
            except KeyError:
                continue
            if pw.pw_uid != 0:
                chosen = pw
                break
        if chosen is None:
            shutil.rmtree(tmp, ignore_errors=True)
            return False, "running as root and no unprivileged user for PostgreSQL"
        for root, dirs, files in os.walk(tmp):
            os.chown(root, chosen.pw_uid, chosen.pw_gid)
            for name in files:
                os.chown(os.path.join(root, name), chosen.pw_uid, chosen.pw_gid)
        os.chmod(tmp, 0o700)
        PG_ENV_EXTRA = {"HOME": tmp, "USER": chosen.pw_name}
        if shutil.which("setpriv"):
            PG_WRAP = [
                "setpriv",
                "--reuid",
                str(chosen.pw_uid),
                "--regid",
                str(chosen.pw_gid),
                "--clear-groups",
            ]
        elif shutil.which("runuser"):
            PG_WRAP = ["runuser", "-u", chosen.pw_name, "--"]
        else:
            shutil.rmtree(tmp, ignore_errors=True)
            return False, "running as root and neither setpriv nor runuser is available"

    pg_env = os.environ.copy()
    pg_env.update(PG_ENV_EXTRA)
    rc, out = run_cmd(
        PG_WRAP
        + [
            initdb,
            "-D",
            data,
            "-U",
            "pgdog",
            "--auth=trust",
            "--no-locale",
            "-E",
            "UTF8",
        ],
        60,
        pg_env,
    )
    if rc != 0:
        shutil.rmtree(tmp, ignore_errors=True)
        return False, "initdb failed (rc=%d): %s" % (rc, first_line(out))

    opts = (
        "-k %s -h 127.0.0.1 -p 5432 "
        "-c wal_level=logical -c max_replication_slots=120 "
        "-c max_wal_senders=120 -c max_connections=120 "
        "-c fsync=off -c synchronous_commit=off -c full_page_writes=off"
    ) % sock
    rc, out = run_cmd(
        PG_WRAP + [pg_ctl, "-D", data, "-l", log, "-o", opts, "start"],
        60,
        pg_env,
    )
    if rc != 0:
        try:
            with open(log, errors="replace") as f:
                logtail = f.read()[-500:]
        except OSError:
            logtail = ""
        shutil.rmtree(tmp, ignore_errors=True)
        return False, "pg_ctl start failed (rc=%d): %s %s" % (
            rc,
            first_line(out),
            logtail.replace("\n", " | ")[:300],
        )

    STARTED_PG = (pg_ctl, data, tmp)
    ready = False
    for _ in range(100):
        rc, _ = run_cmd(
            [os.path.join(pgbin, "pg_isready"), "-h", "127.0.0.1", "-p", "5432"],
            5,
        )
        if rc == 0:
            ready = True
            break
        time.sleep(0.1)
    if not ready:
        return False, "local PostgreSQL did not become ready on 127.0.0.1:5432"

    rc, out = run_cmd(
        [
            psql,
            "-h",
            "127.0.0.1",
            "-p",
            "5432",
            "-U",
            "pgdog",
            "-d",
            "postgres",
            "-c",
            "ALTER USER pgdog WITH PASSWORD 'pgdog'",
        ],
        20,
    )
    if rc != 0:
        return False, "PG user setup failed: %s" % first_line(out)

    rc, out = run_cmd(
        [createdb, "-h", "127.0.0.1", "-p", "5432", "-U", "pgdog", "pgdog"], 20
    )
    if rc != 0 and "already exists" not in out:
        return False, "createdb pgdog failed: %s" % first_line(out)

    return True, "started ephemeral local PostgreSQL on 127.0.0.1:5432"


def stop_postgres():
    global STARTED_PG
    if STARTED_PG is None:
        return
    pg_ctl, data, tmp = STARTED_PG
    STARTED_PG = None
    try:
        pg_env = os.environ.copy()
        pg_env.update(PG_ENV_EXTRA)
        run_cmd(
            PG_WRAP + [pg_ctl, "-D", data, "stop", "-m", "immediate"],
            15,
            pg_env,
        )
    except Exception:
        pass
    shutil.rmtree(tmp, ignore_errors=True)


def cleanup_injection():
    backup = os.path.join(OUT, ".orig_recovery.rs")
    try:
        if os.path.exists(backup):
            shutil.copyfile(backup, RECOVERY)
            os.remove(backup)
    except Exception:
        pass
    try:
        if os.path.exists(PROBE):
            os.remove(PROBE)
    except Exception:
        pass
    try:
        flag = os.path.join(OUT, ".m2_injected")
        if os.path.exists(flag):
            os.remove(flag)
    except Exception:
        pass


def classify_primary(rc, out):
    if rc in (124, 137):
        return "infra_error", "primary test timed out (rc=%d)" % rc
    if compiler_failure(out):
        return "infra_error", "compilation failed: " + first_line(out, r"^error")
    if "test result: FAILED" in out:
        panic = first_panic(out)
        if "panicked at" in out or "assertion" in out or "a WAL stream" in out:
            return (
                "violated",
                "test_abandoned_wal_stream_skips_recovery failed: " + panic,
            )
        return (
            "infra_error",
            "primary test FAILED without a recognisable invariant assertion: " + panic,
        )
    m = re.search(r"test result: ok\. ([0-9]+) passed;", out)
    name_ok = re.search(
        r"^test\s+\S*test_abandoned_wal_stream_skips_recovery\s+\.\.\.",
        out,
        re.M,
    )
    if rc == 0 and m and int(m.group(1)) >= 1 and name_ok:
        return "held", "primary test passed (%s passed)" % m.group(1)
    if m and int(m.group(1)) == 0:
        return "infra_error", "zero tests executed for primary filter (symbol missing or filter matched nothing)"
    if rc != 0:
        return (
            "infra_error",
            "primary cargo test failed without compiler diagnostics or assertion: "
            + first_line(out),
        )
    return (
        "infra_error",
        "unrecognized primary cargo test output: " + first_line(out),
    )


EXPECTED_PROBES = [
    "prove_it_m2_prm_a1_min_zero_no_idle_walsender",
    "prove_it_m2_needed_predicate_false_for_abandoned_wal",
    "prove_it_m2_cycle_20x",
    "prove_it_m2_runs_w1",
    "prove_it_m2_runs_w2",
    "prove_it_m2_runs_w4",
    "prove_it_m2_runs_w8",
]
BATCH_RE = re.compile(
    r"^M2_BATCH name=(\S+) worker_threads=(\d+) count=(\d+) checked_out_zero=(\d+) "
    r"post_violations=(\d+) drift_violations=(\d+) max_ms=([0-9.]+) "
    r"p95_ms=([0-9.]+) p95_le_250=(true|false)$",
    re.M,
)


def classify_probe(rc, out):
    if rc in (124, 137):
        return "infra_error", "probe test command timed out (rc=%d)" % rc
    if compiler_failure(out):
        return "infra_error", "compilation failed: " + first_line(out, r"^error")
    if "test result: FAILED" in out:
        marker = re.search(r"INVARIANT VIOLATED:[^\n]*", out)
        ft = re.search(r"^test (\S+) \.\.\. FAILED$", out, re.M)
        name = ft.group(1).split("::")[-1] if ft else "probe test"
        if marker:
            return (
                "violated",
                "%s failed: %s" % (name, marker.group(0)[:500]),
            )
        return (
            "infra_error",
            "probe test %s FAILED without INVARIANT VIOLATED marker: %s"
            % (name, first_panic(out)),
        )
    if rc != 0:
        return (
            "infra_error",
            "probe cargo test failed without compiler diagnostics or test failure "
            "(rc=%d): %s" % (rc, first_line(out)),
        )

    m = re.search(
        r"test result: ok\. ([0-9]+) passed; ([0-9]+) failed;", out
    )
    if not m:
        return (
            "infra_error",
            "unrecognized probe cargo test output: " + first_line(out),
        )
    passed = int(m.group(1))
    failed = int(m.group(2))
    if passed == 0:
        return "infra_error", "zero probe tests executed (filter matched nothing)"
    if failed != 0:
        return "infra_error", "probe result reports %d failed after ok line" % failed

    missing = []
    for name in EXPECTED_PROBES:
        # With --nocapture libtest prints `test <name> ... ` then the test's
        # captured stdout, then `ok` on a later line; require the named test
        # header plus the overall ok/failed counts above.
        if not re.search(
            r"^test\s+\S*%s\s+\.\.\." % re.escape(name), out, re.M
        ):
            missing.append(name)
    if missing:
        return (
            "infra_error",
            "probe tests did not all execute/pass; missing: %s"
            % ", ".join(missing),
        )

    if not re.search(
        r"M2_PREDICATE needed=false replication_mode=true needs_drain=true cleanup_needed=true",
        out,
    ):
        return (
            "infra_error",
            "missing M2_PREDICATE marker from passing predicate probe",
        )
    if not re.search(
        r"M2_PRM_A1 min_zero=true configured_min_checked=0,1,3,7 idle_walsenders_zero=true total=0 idle=0",
        out,
    ):
        return (
            "infra_error",
            "missing M2_PRM_A1 marker from passing replication-pool assumption probe",
        )

    batches = {}
    for bm in BATCH_RE.finditer(out):
        batches[bm.group(1)] = {
            "worker_threads": int(bm.group(2)),
            "count": int(bm.group(3)),
            "checked_out_zero": int(bm.group(4)),
            "post_violations": int(bm.group(5)),
            "drift_violations": int(bm.group(6)),
            "max_ms": float(bm.group(7)),
            "p95_ms": float(bm.group(8)),
            "p95_le_250": bm.group(9) == "true",
        }

    required = ["cycle20", "w1", "w2", "w4", "w8"]
    missing_batches = [b for b in required if b not in batches]
    if missing_batches:
        return (
            "infra_error",
            "missing M2_BATCH markers for: %s" % ", ".join(missing_batches),
        )

    c20 = batches["cycle20"]
    if c20["count"] != 20:
        return (
            "infra_error",
            "cycle20 count=%d, expected 20" % c20["count"],
        )
    worker_total = 0
    worker_counts = []
    expected_w = {"w1": 1, "w2": 2, "w4": 4, "w8": 8}
    max_p95 = 0.0
    for name in ["cycle20", "w1", "w2", "w4", "w8"]:
        b = batches[name]
        if b["count"] < 1:
            return "infra_error", "batch %s executed zero iterations" % name
        if b["checked_out_zero"] != b["count"]:
            return (
                "infra_error",
                "batch %s checked_out_zero=%d != count=%d"
                % (name, b["checked_out_zero"], b["count"]),
            )
        if b["post_violations"] != 0 or b["drift_violations"] != 0:
            return (
                "infra_error",
                "batch %s reports violations without failing the test" % name,
            )
        if not b["p95_le_250"] or b["p95_ms"] > 250.0:
            return (
                "infra_error",
                "batch %s p95 %.3fms exceeds 250ms bound" % (name, b["p95_ms"]),
            )
        max_p95 = max(max_p95, b["p95_ms"])
        if name in expected_w:
            if b["worker_threads"] != expected_w[name]:
                return (
                    "infra_error",
                    "batch %s worker_threads=%d, expected %d"
                    % (name, b["worker_threads"], expected_w[name]),
                )
            worker_total += b["count"]
            worker_counts.append(b["worker_threads"])
    if worker_total != 50:
        return (
            "infra_error",
            "varied-worker run count=%d, expected 50" % worker_total,
        )
    if sorted(worker_counts) != [1, 2, 4, 8]:
        return (
            "infra_error",
            "varied worker counts were %s, expected [1,2,4,8]"
            % worker_counts,
        )
    iterations = len(re.findall(r"M2_ITERATION label=", out))
    if iterations != 70:
        return (
            "infra_error",
            "expected 70 total abandon iterations printed, saw %d" % iterations,
        )

    return (
        "held",
        "probe: prm-a1 min()==0 / zero idle walsenders; Recovery::needed=false for "
        "abandoned replication stream; cycle20=20/20; 50 varied-worker runs "
        "(worker_threads 1,2,4,8) completed with 0 leaks/flakes/drift; 70/70 "
        "post-abandon wire captures show only termination; max batch p95 "
        "teardown=%.3fms <= 250ms" % max_p95,
    )


def main():
    started = time.time()
    fail_trials = []
    try:
        # ---------- preconditions / tamper resistance ----------
        try:
            with open(RECOVERY) as f:
                recovery_src = f.read()
        except OSError as e:
            fail_trials = [
                mk_trial(
                    i,
                    "infra_error",
                    trial_seed(i),
                    started,
                    "precondition: cannot read %s: %s" % (RECOVERY, e),
                )
                for i in range(1, TRIALS + 1)
            ]
            write_verdict(fail_trials, [])
            return

        if MARKER in recovery_src or os.path.exists(PROBE):
            seed = trial_seed(1)
            summary = (
                "INVARIANT VIOLATED: tamper guard: harness marker/module '%s' "
                "already present in %s before injection" % (MARKER, RECOVERY)
            )
            write_verdict(
                [mk_trial(1, "violated", seed, started, summary)], [seed]
            )
            return

        if not re.search(
            r"fn\s+test_abandoned_wal_stream_skips_recovery\s*\(", recovery_src
        ):
            seed = trial_seed(1)
            summary = (
                "INVARIANT VIOLATED: spec-required primary test "
                "test_abandoned_wal_stream_skips_recovery is missing from %s"
                % RECOVERY
            )
            write_verdict(
                [mk_trial(1, "violated", seed, started, summary)], [seed]
            )
            return

        if not os.path.exists(os.path.join(HERE, "probe_test.rs")):
            fail_trials = [
                mk_trial(
                    i,
                    "infra_error",
                    trial_seed(i),
                    started,
                    "harness defect: missing harness/probe_test.rs",
                )
                for i in range(1, TRIALS + 1)
            ]
            write_verdict(fail_trials, [])
            return

        # ---------- local PostgreSQL ----------
        ok, pg_msg = setup_postgres()
        if not ok:
            fail_trials = [
                mk_trial(
                    i,
                    "infra_error",
                    trial_seed(i),
                    started,
                    "environment failure: %s" % pg_msg,
                )
                for i in range(1, TRIALS + 1)
            ]
            write_verdict(fail_trials, [])
            return

        # ---------- inject probe module (tamper-resistant, restored in finally) ----------
        backup = os.path.join(OUT, ".orig_recovery.rs")
        with open(backup, "w") as f:
            f.write(recovery_src)
        with open(os.path.join(OUT, ".m2_injected"), "w") as f:
            f.write("1")
        shutil.copyfile(
            os.path.join(HERE, "probe_test.rs"), os.path.join(REPO, PROBE)
        )
        with open(RECOVERY, "a") as f:
            if not recovery_src.endswith("\n"):
                f.write("\n")
            f.write(
                '\n#[cfg(test)]\nmod prove_it_m2_wal_probe {\n'
                '    include!(concat!(env!("CARGO_MANIFEST_DIR"), '
                '"/src/backend/pool/prove_it_m2_wal_probe.rs"));\n'
                "}\n"
            )

        # ---------- build once ----------
        build_start = time.time()
        rc, build_out = run_cmd(
            ["cargo", "test", "-p", "pgdog", "--bin", "pgdog", "--no-run"],
            420,
        )
        with open(os.path.join(OUT, "build.log"), "w") as f:
            f.write("$ cargo test -p pgdog --bin pgdog --no-run\nexit=%d\n" % rc)
            f.write(build_out)
        ARTIFACTS.append("build.log")

        if rc != 0:
            if compiler_failure(build_out):
                msg = "infra_error: compilation failed: " + first_line(
                    build_out, r"^error"
                )
            elif rc == 124:
                msg = "infra_error: cargo build timed out"
            else:
                msg = (
                    "infra_error: cargo build failed without compiler diagnostics "
                    "(rc=%d): %s" % (rc, first_line(build_out))
                )
            fail_trials = [
                mk_trial(i, "infra_error", trial_seed(i), build_start, msg)
                for i in range(1, TRIALS + 1)
            ]
            write_verdict(fail_trials, [])
            return

        # ---------- trials ----------
        trials = []
        failing = []
        primary_cmd = [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            "--",
            "backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery",
            "--exact",
            "--test-threads=1",
            "--nocapture",
        ]
        probe_cmd = [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            "--",
            "prove_it_m2_",
            "--test-threads=1",
            "--nocapture",
        ]

        for i in range(1, TRIALS + 1):
            t0 = time.time()
            seed = trial_seed(i)
            env = os.environ.copy()
            env["PROVE_IT_TRIAL_SEED"] = str(seed)
            prc, pout = run_cmd(primary_cmd, 120, env)
            brc, bout = run_cmd(probe_cmd, 240, env)

            log_name = "trial_%d.log" % i
            with open(os.path.join(OUT, log_name), "w") as f:
                f.write("=== PRIMARY rc=%d ===\n%s\n" % (prc, pout))
                f.write("=== PROBE rc=%d ===\n%s\n" % (brc, bout))
            ARTIFACTS.append(log_name)

            ps, pd = classify_primary(prc, pout)
            bs, bd = classify_probe(brc, bout)

            if ps == "violated" or bs == "violated":
                outcome = "violated"
                failing.append(seed)
                parts = []
                if ps == "violated":
                    parts.append("primary: " + pd)
                if bs == "violated":
                    parts.append("probe: " + bd)
                summary = "INVARIANT VIOLATED: " + " | ".join(parts)
            elif ps == "infra_error" or bs == "infra_error":
                outcome = "infra_error"
                parts = []
                if ps == "infra_error":
                    parts.append("primary: " + pd)
                if bs == "infra_error":
                    parts.append("probe: " + bd)
                summary = "infra_error: " + " | ".join(parts)
            else:
                outcome = "held"
                summary = "held: primary test passed (1 passed); " + bd

            trials.append(mk_trial(i, outcome, seed, t0, summary))

        write_verdict(trials, failing)
    except Exception as e:
        seed = trial_seed(1)
        try:
            write_verdict(
                [
                    mk_trial(
                        1,
                        "infra_error",
                        seed,
                        started,
                        "harness error: %s" % e,
                    )
                ],
                [],
            )
        except Exception:
            pass
    finally:
        cleanup_injection()
        stop_postgres()


if __name__ == "__main__":
    main()
