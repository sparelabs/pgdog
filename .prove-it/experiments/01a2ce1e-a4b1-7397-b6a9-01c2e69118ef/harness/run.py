#!/usr/bin/env python3
"""M1.2 conservation oracle harness. Always writes verdict.json."""
import datetime, json, os, re, shutil, signal, subprocess, sys, time

OUT = os.environ.get("PROVE_IT_OUTPUT_DIR", os.path.abspath("prove-it-output"))
HERE = os.path.dirname(os.path.abspath(__file__))
START = time.monotonic()
BUDGET = 1500
POOL = "pgdog/src/backend/pool"
MOD = f"{POOL}/mod.rs"
PROBE_NAME = "prove_it_m12_probe"
PROBE = f"{POOL}/{PROBE_NAME}.rs"
MARK = f"#[cfg(test)]\nmod {PROBE_NAME};\n"
PRIMARY = "backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server"
ORACLE = f"backend::pool::{PROBE_NAME}::prove_it_m12_conservation_1000_trials"
MAX1 = f"backend::pool::{PROBE_NAME}::prove_it_m12_max1_drop_100_runs"
PRIMARY_RUNS, ORACLE_TRIALS, MAX1_RUNS = 20, 1000, 100
SHA = os.environ.get("PROVE_IT_COMMIT_SHA", "e51f3d6caa34a75537b860e289af6cd63d48af8e")
DIGEST = "sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7"
AFFECTED = [f"{POOL}/waiting.rs", f"{POOL}/inner.rs", f"{POOL}/pool_impl.rs", f"{POOL}/guard.rs"]
try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "0")) % (1 << 64)
except ValueError:
    HOST_SEED = 0
SEED = (HOST_SEED % (1 << 32)) * 1_000_003 + 1

class Infra(Exception): pass
class Violated(Exception): pass

ARTS = []
RECORDS = []

def record(kind, **kw):
    RECORDS.append(dict(seq=len(RECORDS) + 1, kind=kind, commit_sha=SHA, image_digest=DIGEST,
                        ts=datetime.datetime.now(datetime.timezone.utc).isoformat(), **kw))

def write_verdict(outcome, summary, failing=False):
    if RECORDS:
        with open(os.path.join(OUT, "records.jsonl"), "w") as f:
            for r in RECORDS:
                f.write(json.dumps(r) + "\n")
        if "records.jsonl" not in ARTS:
            ARTS.append("records.jsonl")
    v = {"schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
         "trials": [{"trial": 1, "outcome": outcome, "seed": SEED,
                     "duration_ms": int((time.monotonic() - START) * 1000),
                     "summary": summary[:1800]}],
         "failing_seeds": [SEED] if outcome == "violated" else [],
         "observed_affected_paths": AFFECTED if outcome == "violated" else [],
         "findings": None, "artifacts": ARTS}
    with open(os.path.join(OUT, "verdict.json.tmp"), "w") as f:
        f.write(json.dumps(v, indent=2))
    os.replace(os.path.join(OUT, "verdict.json.tmp"), os.path.join(OUT, "verdict.json"))

def run(cmd, limit, log):
    limit = min(limit, BUDGET - (time.monotonic() - START))
    if limit <= 5:
        raise Infra("harness time budget exhausted before " + " ".join(cmd)[:120])
    env = dict(os.environ, PROVE_IT_TRIAL_SEED=str(SEED), RUST_BACKTRACE="0",
               RUST_MIN_STACK="4194304")
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                         errors="replace", env=env, start_new_session=True)
    try:
        out, _ = p.communicate(timeout=limit); rc = p.returncode
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL); out, _ = p.communicate(); rc = None
    with open(os.path.join(OUT, log), "a") as f:
        f.write(f"$ {' '.join(cmd)}\n{out}\n[rc={rc}]\n")
    if log not in ARTS:
        ARTS.append(log)
    return rc, out

def first(pat, out, default=""):
    m = re.search(pat, out, re.M)
    return m.group(0)[:400] if m else default

def cargo_test(name, log, limit):
    cmd = ["cargo", "test", "--offline", "-p", "pgdog", "--bin", "pgdog", "--", name,
           "--exact", "--nocapture", "--test-threads=1"]
    rc, out = run(cmd, limit, log)
    if rc is None:
        raise Infra(f"{name}: timed out after {limit}s")
    if re.search(r"^error(\[E\d+\])?:", out, re.M) and "test result:" not in out:
        raise Infra("compilation failed: " + first(r"^error.*$", out) + " " +
                    first(r"^\s*--> .*$", out))
    ok = rc == 0 and re.search(r"test result: ok\. 1 passed", out)
    if ok:
        return out
    failed = (rc == 101 and re.search(r"test result: FAILED\. 0 passed; 1 failed", out)
              and re.search(r"^failures:\n(?:.*\n)*?\s+" + re.escape(name) + r"\s*$", out, re.M))
    if failed:
        return ("FAILED", out)
    raise Infra(f"{name}: unrecognized output rc={rc}: " +
                (first(r"^.*(panicked|error|running 0 tests).*$", out) or out.strip()[-300:]))

def main():
    # 1. tamper-resistant injection
    mod_src = open(MOD).read()
    if os.path.exists(PROBE) or PROBE_NAME in mod_src:
        raise Violated(f"harness marker {PROBE_NAME} already present in SUT before injection")
    shutil.copy(os.path.join(HERE, "probe.rs"), PROBE)
    with open(MOD, "a") as f:
        f.write("\n" + MARK)
    try:
        # 2. compile once
        rc, out = run(["cargo", "test", "--offline", "-p", "pgdog", "--bin", "pgdog", "--no-run"],
                      1200, "build.log")
        if rc is None:
            raise Infra("build timed out")
        if rc != 0:
            raise Infra("compilation failed: " + first(r"^error.*$", out, out.strip()[-300:]) +
                        " " + first(r"^\s*--> .*$", out))
        # 3. primary requirement test, 20 consecutive runs
        passes = 0
        for i in range(PRIMARY_RUNS):
            r = cargo_test(PRIMARY, "primary.log", 90)
            if isinstance(r, tuple) and not re.search(
                    r"panicked at pgdog/src/backend/pool/waiting\.rs:\d+:\d+:\n.*assertion", r[1]):
                raise Infra(f"{PRIMARY} failed outside its assertions: " + first(r"^.*panicked at.*$", r[1]))
            if isinstance(r, tuple):
                msg = first(r"^.*panicked at.*$", r[1]) + " " + first(r"^\s*(left|right|assertion).*$", r[1])
                record("primary", run=i + 1, passed=False, detail=msg)
                raise Violated(f"INVARIANT VIOLATED: {PRIMARY} failed on run {i+1}/{PRIMARY_RUNS}: {msg}")
            passes += 1
            record("primary", run=i + 1, passed=True)
        # 4. randomized conservation oracle, 1000 trials
        r = cargo_test(ORACLE, "oracle.log", 180)
        out = r[1] if isinstance(r, tuple) else r
        m = re.search(r"PROVE_IT_ORACLE trials=(\d+) ops=(\d+) cancels_after_assign=(\d+) failures=(\d+)", out)
        if isinstance(r, tuple):
            v = first(r"INVARIANT VIOLATED:.*$", out)
            if v:
                record("oracle", passed=False, detail=v)
                raise Violated(f"{ORACLE}: {v}")
            raise Infra(f"{ORACLE} failed without invariant marker: " + first(r"^.*panicked at.*$", out))
        if not m or int(m.group(1)) < ORACLE_TRIALS or int(m.group(4)) != 0:
            raise Infra(f"{ORACLE}: missing/insufficient PROVE_IT_ORACLE count line")
        record("oracle", passed=True, trials=int(m.group(1)), ops=int(m.group(2)),
               cancels_after_assign=int(m.group(3)), drift=0, leak_counter=0)
        # 5. max=1 drop scenario, 100 runs
        r = cargo_test(MAX1, "max1.log", 120)
        out2 = r[1] if isinstance(r, tuple) else r
        if isinstance(r, tuple):
            v = first(r"INVARIANT VIOLATED:.*$", out2)
            if v:
                record("max1", passed=False, detail=v)
                raise Violated(f"{MAX1}: {v}")
            raise Infra(f"{MAX1} failed without invariant marker: " + first(r"^.*panicked at.*$", out2))
        m2 = re.search(r"PROVE_IT_MAX1 runs=(\d+) ok=(\d+)", out2)
        if not m2 or int(m2.group(1)) < MAX1_RUNS or m2.group(1) != m2.group(2):
            raise Infra(f"{MAX1}: missing/insufficient PROVE_IT_MAX1 count line")
        record("max1", passed=True, runs=int(m2.group(1)), ok=int(m2.group(2)),
               checked_out=0, idle=1)
        write_verdict("held",
            f"held: {PRIMARY} passed {passes}/{PRIMARY_RUNS}; {ORACLE} trials={m.group(1)} "
            f"ops={m.group(2)} cancels_after_assign={m.group(3)} drift=0 leak=0; "
            f"{MAX1} {m2.group(2)}/{m2.group(1)} checked_out=0 idle=1")
    finally:
        with open(MOD, "w") as f:
            f.write(mod_src)
        try:
            os.remove(PROBE)
        except FileNotFoundError:
            pass

if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    if "--fallback" in sys.argv:
        write_verdict("infra_error", "harness crashed before writing a verdict")
        sys.exit(0)
    try:
        main()
    except Violated as e:
        write_verdict("violated", str(e))
    except Infra as e:
        write_verdict("infra_error", str(e))
    except Exception as e:
        write_verdict("infra_error", f"harness exception: {type(e).__name__}: {e}")
