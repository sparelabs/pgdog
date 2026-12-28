#!/usr/bin/env python3
"""Proof-of-It M3 matrix / negative-control harness.

Hypothesis 01a2bc70-bd99-7637-ade9-864f5301341f, Goal
01a28db0-f67f-77aa-b513-d2e5609c8be4 (M3), requirement
pgdog-abandoned-wal-stream-skips-recovery, World Model assumption prm-a1.

Injects four mock-backend tests into pgdog/src/backend/pool/recovery.rs:
  1. Recovery::new needed-predicate matrix over all 16 trigger combinations
     with replication_mode == true: needed == false for all 16.
  2. Non-replication negative control: needed == true for the 15 triggered
     combos, and recovery emits ROLLBACK / cleanup SQL / prepared-statement
     sync / Sync protocol messages on the wire.
  3. is_force_close() == true yields needed == false for all 16 trigger
     combinations (with replication_mode == false).
  4. A mock backend answering with CopyBoth 'W' records zero post-'W'
     protocol statements on the replication connection across all 16 combos.

Also runs the regression gate: all tests in backend::pool::recovery::test::
(the touched recovery module, including the spec-named primary test
test_abandoned_wal_stream_skips_recovery) against a local ephemeral
PostgreSQL on 127.0.0.1:5432. Zero external network/GCP is used.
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
try:
    HOST_SEED = int(sys.argv[2]) % (1 << 64)
except Exception:
    HOST_SEED = 0
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.getcwd()

RECOVERY = "pgdog/src/backend/pool/recovery.rs"
PROBE = "pgdog/src/backend/pool/prove_it_m3_matrix_probe.rs"
MARKER = "prove_it_m3_matrix_probe"
PRIMARY_TEST = "backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery"
TRIALS = 3

EXPECTED_PROBES = [
    "prove_it_m3_recovery_needed_matrix_replication_true",
    "prove_it_m3_non_replication_negative_control",
    "prove_it_m3_force_close_matrix",
    "prove_it_m3_mock_zero_post_w_across_matrix",
]

REGRESSION_TESTS = [
    "test_abandoned_wal_stream_skips_recovery",
    "test_resynchronize_after_flush_reuses_connection",
    "test_recovery_rolls_back_execute_without_sync",
    "test_resynchronize_after_flush_respects_rollback_policy",
    "test_resynchronize_with_unread_responses_respects_recovery_policy",
    "test_draining_ready_for_query_does_not_count_as_resynchronization",
]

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
            "pgdog/src/backend/pool/cleanup.rs",
            "pgdog/src/backend/pool/guard.rs",
        ],
        "findings": None,
        "artifacts": ARTIFACTS,
    }
    outcomes = [t["outcome"] for t in trials]
    if "violated" in outcomes:
        assumption_status = "falsified"
        evidence = (
            "replication-scoped recovery-skip matrix / negative-control wire "
            "oracle failed"
        )
    elif trials and all(o == "held" for o in outcomes):
        assumption_status = "held"
        evidence = (
            "all 16 replication_mode=true recovery combos had needed=false; "
            "all 15 triggered non-replication combos had needed=true with "
            "ROLLBACK/cleanup/statements/Sync recovery wire messages; "
            "is_force_close yielded needed=false for all 16 combos; mock "
            "backend recorded zero post-'W' protocol statements across the "
            "full replication matrix; recovery module regression tests passed"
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
        "summary": summary[:1500],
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
        if "panicked at" in line or "INVARIANT VIOLATED" in line:
            msg = line.strip()
            if "panicked at" in line and idx + 1 < len(lines):
                nxt = lines[idx + 1].strip()
                if nxt:
                    msg += " | " + nxt
            return msg[:600]
    for line in lines:
        if "assertion" in line:
            return line.strip()[:600]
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
    """Ensure local PostgreSQL on 127.0.0.1:5432 with user/db pgdog, logical WAL."""
    global STARTED_PG, PG_WRAP, PG_ENV_EXTRA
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
            "127.0.0.1:5432 occupied but unusable as pgdog@pgdog: %s"
            % first_line(out),
        )

    tmp = tempfile.mkdtemp(prefix="pgdog_m3_matrix_pg_")
    data = os.path.join(tmp, "data")
    sock = os.path.join(tmp, "sock")
    log = os.path.join(tmp, "pg.log")
    os.makedirs(sock, exist_ok=True)
    initdb = os.path.join(pgbin, "initdb")
    pg_ctl = os.path.join(pgbin, "pg_ctl")
    psql = os.path.join(pgbin, "psql")
    createdb = os.path.join(pgbin, "createdb")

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
            return False, "running as root and neither setpriv nor runuser available"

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
        flag = os.path.join(OUT, ".m3_matrix_injected")
        if os.path.exists(flag):
            os.remove(flag)
    except Exception:
        pass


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
            return "violated", "%s failed: %s" % (name, marker.group(0)[:600])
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

    m = re.search(r"test result: ok\. ([0-9]+) passed; ([0-9]+) failed;", out)
    if not m:
        return "infra_error", "unrecognized probe cargo test output: " + first_line(out)
    passed = int(m.group(1))
    failed = int(m.group(2))
    if passed < len(EXPECTED_PROBES):
        return (
            "infra_error",
            "probe tests did not all execute: %d passed, expected %d"
            % (passed, len(EXPECTED_PROBES)),
        )
    if failed != 0:
        return "infra_error", "probe result reports %d failed" % failed

    missing = []
    for name in EXPECTED_PROBES:
        if not re.search(r"^test\s+\S*%s\s+\.\.\." % re.escape(name), out, re.M):
            missing.append(name)
    if missing:
        return (
            "infra_error",
            "probe tests missing from passing output: %s" % ", ".join(missing),
        )

    repl = re.search(
        r"M3_REPL_MATRIX combos=16 needed_false=16 replication_true=true", out
    )
    neg = re.search(
        r"M3_NEG_MATRIX combos=16 triggered=15 needed_true=15 needed_false=1 "
        r"rollback_cases=8 cleanup_cases=8 sync_cases=8 prepared_cases=8",
        out,
    )
    fc = re.search(
        r"M3_FORCE_CLOSE_MATRIX combos=16 needed_false=16 force_close=true", out
    )
    wm = re.search(
        r"M3_MOCK_POST_W combos=16 w_observed=16 post_w_statements=0 "
        r"post_w_terminate=([0-9]+)",
        out,
    )
    missing_markers = []
    if not repl:
        missing_markers.append("M3_REPL_MATRIX")
    if not neg:
        missing_markers.append("M3_NEG_MATRIX")
    if not fc:
        missing_markers.append("M3_FORCE_CLOSE_MATRIX")
    if not wm:
        missing_markers.append("M3_MOCK_POST_W")
    if missing_markers:
        return (
            "infra_error",
            "missing required passing markers: %s" % ", ".join(missing_markers),
        )
    return (
        "held",
        "probe: replication matrix 16/16 needed=false; non-replication negative "
        "control 15 triggered needed=true with rollback/cleanup/sync/prepared "
        "wire messages (8 cases each) + 1 needed=false; force_close 16/16 "
        "needed=false; mock backend observed W on 16/16 and recorded 0 post-W "
        "protocol statements (terminate=%s)" % wm.group(1),
    )


def classify_regression(rc, out):
    if rc in (124, 137):
        return "infra_error", "recovery regression command timed out (rc=%d)" % rc
    if compiler_failure(out):
        return "infra_error", "compilation failed: " + first_line(out, r"^error")
    if "test result: FAILED" in out:
        primary_failed = re.search(
            r"^test\s+\S*test_abandoned_wal_stream_skips_recovery\s+\.\.\.\s+FAILED$",
            out,
            re.M,
        )
        if primary_failed:
            return (
                "violated",
                "primary test test_abandoned_wal_stream_skips_recovery failed: "
                + first_panic(out),
            )
        return (
            "infra_error",
            "recovery module regression tests FAILED (non-primary): "
            + first_panic(out),
        )
    if rc != 0:
        return (
            "infra_error",
            "recovery regression cargo test failed without diagnostics (rc=%d): %s"
            % (rc, first_line(out)),
        )
    m = re.search(r"test result: ok\. ([0-9]+) passed; ([0-9]+) failed;", out)
    if not m:
        return "infra_error", "unrecognized regression output: " + first_line(out)
    passed = int(m.group(1))
    failed = int(m.group(2))
    if failed != 0:
        return "infra_error", "regression result reports %d failed" % failed
    if passed < len(REGRESSION_TESTS):
        return (
            "infra_error",
            "regression gate executed only %d tests, expected >= %d"
            % (passed, len(REGRESSION_TESTS)),
        )
    missing = []
    for name in REGRESSION_TESTS:
        if not re.search(
            r"^test\s+\S*::%s\s+\.\.\.\s+ok$" % re.escape(name), out, re.M
        ):
            missing.append(name)
    if missing:
        return (
            "infra_error",
            "regression tests missing from passing output: %s" % ", ".join(missing),
        )
    return (
        "held",
        "recovery module regression gate passed (%d passed; primary test ok)"
        % passed,
    )


def main():
    started = time.time()
    try:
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
            write_verdict([mk_trial(1, "violated", seed, started, summary)], [seed])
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
            write_verdict([mk_trial(1, "violated", seed, started, summary)], [seed])
            return

        probe_source = os.path.join(HERE, "probe_test.rs")
        if not os.path.exists(probe_source):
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

        backup = os.path.join(OUT, ".orig_recovery.rs")
        with open(backup, "w") as f:
            f.write(recovery_src)
        with open(os.path.join(OUT, ".m3_matrix_injected"), "w") as f:
            f.write("1")
        shutil.copyfile(probe_source, os.path.join(REPO, PROBE))
        with open(RECOVERY, "a") as f:
            if not recovery_src.endswith("\n"):
                f.write("\n")
            f.write(
                "\n#[cfg(test)]\nmod prove_it_m3_matrix_probe {\n"
                '    include!(concat!(env!("CARGO_MANIFEST_DIR"), '
                '"/src/backend/pool/prove_it_m3_matrix_probe.rs"));\n'
                "}\n"
            )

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

        probe_cmd = [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            "--",
            "prove_it_m3_",
            "--test-threads=1",
            "--nocapture",
        ]
        regression_cmd = [
            "cargo",
            "test",
            "-p",
            "pgdog",
            "--bin",
            "pgdog",
            "--",
            "backend::pool::recovery::test::",
            "--test-threads=1",
            "--nocapture",
        ]

        trials = []
        failing = []
        for i in range(1, TRIALS + 1):
            t0 = time.time()
            seed = trial_seed(i)
            env = os.environ.copy()
            env["PROVE_IT_TRIAL_SEED"] = str(seed)

            prc, pout = run_cmd(probe_cmd, 120, env)
            probe_log = "trial_%d_probe.log" % i
            with open(os.path.join(OUT, probe_log), "w") as f:
                f.write("$ %s\nPROVE_IT_TRIAL_SEED=%d\nexit=%d\n" % (
                    " ".join(probe_cmd),
                    seed,
                    prc,
                ))
                f.write(pout)
            ARTIFACTS.append(probe_log)

            ps, pd = classify_probe(prc, pout)
            if ps == "violated":
                outcome = "violated"
                summary = "INVARIANT VIOLATED: " + pd
                failing.append(seed)
                trials.append(mk_trial(i, outcome, seed, t0, summary))
                continue

            rrc, rout = run_cmd(regression_cmd, 120, env)
            reg_log = "trial_%d_regression.log" % i
            with open(os.path.join(OUT, reg_log), "w") as f:
                f.write("$ %s\nPROVE_IT_TRIAL_SEED=%d\nexit=%d\n" % (
                    " ".join(regression_cmd),
                    seed,
                    rrc,
                ))
                f.write(rout)
            ARTIFACTS.append(reg_log)

            rs, rd = classify_regression(rrc, rout)
            if ps == "infra_error" or rs == "infra_error":
                outcome = "infra_error"
                parts = []
                if ps == "infra_error":
                    parts.append("probe: " + pd)
                if rs == "infra_error":
                    parts.append("regression: " + rd)
                summary = "infra_error: " + " | ".join(parts)
            elif ps == "violated" or rs == "violated":
                outcome = "violated"
                failing.append(seed)
                parts = []
                if ps == "violated":
                    parts.append("probe: " + pd)
                if rs == "violated":
                    parts.append("regression: " + rd)
                summary = "INVARIANT VIOLATED: " + " | ".join(parts)
            elif ps == "held" and rs == "held":
                outcome = "held"
                summary = pd + " | " + rd
            else:
                outcome = "infra_error"
                summary = "unrecognized classification: probe=%s regression=%s" % (
                    ps,
                    rs,
                )
            trials.append(mk_trial(i, outcome, seed, t0, summary))

        write_verdict(trials, failing)
    except Exception as exc:
        fail_trials = [
            mk_trial(
                i,
                "infra_error",
                trial_seed(i),
                started,
                "harness exception: %r" % (exc,),
            )
            for i in range(1, TRIALS + 1)
        ]
        write_verdict(fail_trials, [])
    finally:
        try:
            cleanup_injection()
        finally:
            stop_postgres()


if __name__ == "__main__":
    main()
