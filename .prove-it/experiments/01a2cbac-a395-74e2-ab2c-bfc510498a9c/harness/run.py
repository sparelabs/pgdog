#!/usr/bin/env python3
"""M1 substrate experiment. See experiment.md. Never edits the repository."""
import asyncio
import contextlib
import hashlib
import json
import os
import random
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.dont_write_bytecode = True
import sqlstate_oracle as oracle  # noqa: E402

ROOT = os.getcwd()
OUT = os.environ["PROVE_IT_OUTPUT_DIR"]
SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED") or "1") % (1 << 64)
TRIALS, AUDIT_RUNS, BLOCKED_RUNS = 3, 20, 2
CASES_PER_CLASS = 16
DEADLINE = time.monotonic() + 1680
PG = "/usr/lib/postgresql/18/bin"
GOAL = ".prove-it/goals/01a28db4-f3d6-75f2-a5e0-e3f50f2697a7.md"
PINS = {
    "image_digest": "sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7",
    "baseline_commit": "e51f3d6caa34a75537b860e289af6cd63d48af8e",
    "dispatch_commit": "2d3404e2c5ef47fe62e3d45215c28a12aa5e13e0",
}
UNIT_SRC = "pgdog/src/frontend/client/test/mod.rs"
INTEG_SRC = "integration/rust/tests/integration/maintenance_mode.rs"
UNIT_PREFIX = "frontend::client::test::"
INTEG_PREFIX = "integration::maintenance_mode::"
WALSENDER = "backend::server::test::test_terminated_walsender_fatal_survives_a_failed_write"
# Inventory of the baseline: a target that loses one of these is not the target.
UNIT_TESTS = """test_multiple_async test_abrupt_disconnect
test_force_reload_preserves_split_extended_request
test_force_reload_interrupts_first_checkout_in_transaction
test_maintenance_mode_forwards_replication_feedback
test_maintenance_mode_holds_new_replication_command_outside_stream
test_client_idle_timeout test_parse_describe_flush_bind_execute_close_sync
test_flush_after_bind_keeps_portal test_flush_portal_paging_stays_pinned
test_flush_portal_released_on_terminate test_client_login_timeout
test_statement_mode test_client_login_timeout_does_not_affect_queries
test_anon_prepared_statements test_anon_prepared_statements_extended
test_query_timeout test_query_size_limit_block test_query_size_limit_warn""".split()
INTEG_TESTS = """test_maintenance_mode_client_queries
test_maintenance_mode_admin_connections test_maintenance_mode_multiple_cycles
test_maintenance_mode_parsing test_maintenance_mode_concurrent_operations
test_maintenance_mode_single_database test_maintenance_mode_transaction_behavior
test_force_reload_preserves_unbound_maintenance_wait""".split()

LOG = None
PROCS = []


class Violated(Exception):
    pass


class Infra(Exception):
    pass


def say(text):
    line = f"{time.strftime('%H:%M:%S')} {text}"
    print(line, flush=True)
    if LOG:
        LOG.write(line + "\n")
        LOG.flush()


def dump(name, value):
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(value, f, indent=1, sort_keys=True)
        f.write("\n")


def verdict(trials, assumptions=(), findings=None):
    known = ["run.log", "build.log", "failures.log", "run_metadata.json", "outcomes.json",
             "egress_attestation.json", "oracle_results.json", "sqlstate_oracle.py",
             "pgdog-main.log", "pgdog-mock.log", "pg.log"]
    doc = {
        "schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
        "trials": trials,
        "failing_seeds": sorted({t["seed"] for t in trials if t["outcome"] == "violated"}),
        "observed_affected_paths": [], "findings": findings,
        "artifacts": [a for a in known if os.path.exists(os.path.join(OUT, a))],
    }
    if assumptions:
        doc["evaluated_assumptions"] = list(assumptions)
    tmp = os.path.join(OUT, ".verdict.tmp")
    with open(tmp, "w") as f:
        f.write(json.dumps(doc, indent=1))
    os.replace(tmp, os.path.join(OUT, "verdict.json"))


def trial_seed(i):
    return (SEED % (1 << 32)) * 1_000_003 + i


def remaining(limit):
    left = DEADLINE - time.monotonic()
    if left <= 1:
        raise Infra("harness time budget exhausted")
    return min(limit, left)


# ---------------------------------------------------------------- static checks
def check_inventory():
    for src, names in ((UNIT_SRC, UNIT_TESTS), (INTEG_SRC, INTEG_TESTS)):
        if not os.path.isfile(src):
            raise Violated(f"primary target {src} is missing")
        text = open(src).read()
        for name in names:
            if not re.search(rf"^async fn {name}\(\)", text, re.M):
                raise Violated(f"primary test {name} is missing from {src}")
        if re.search(r"^\s*#\[ignore", text, re.M):
            raise Violated(f"{src} contains an #[ignore]d test")


def source_fingerprint():
    h = hashlib.sha256()
    for top in ("Cargo.toml", "Cargo.lock", "pgdog", "pgdog-config", "pgdog-macros", "pgdog-plugin",
                "pgdog-postgres-types", "pgdog-stats", "pgdog-vector", "integration/rust"):
        files = [top] if os.path.isfile(top) else sorted(
            os.path.join(d, f) for d, _, fs in os.walk(top) for f in fs
            if "/target/" not in d + "/" and f.endswith((".rs", ".toml", ".sql")))
        for path in files:
            with open(path, "rb") as f:
                h.update(path.encode() + b"\0" + hashlib.sha256(f.read()).digest())
    return h.hexdigest()


def metadata():
    """Records the pins. Says for each one if the guest could observe it."""
    goal = open(GOAL).read() if os.path.isfile(GOAL) else None
    if goal is None:
        raise Infra(f"{GOAL} is missing; cannot cross-check the recorded pins")
    wrong = [k for k, v in PINS.items() if v not in goal]
    if wrong:
        raise Infra(f"recorded pins differ from the Goal text: {wrong}")
    git = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
    head = git.stdout.strip() if git.returncode == 0 else None
    ancestor = None
    if head:
        ancestor = subprocess.run(["git", "merge-base", "--is-ancestor", PINS["baseline_commit"], head],
                                  capture_output=True).returncode
    if ancestor == 1:
        raise Violated(f"checkout {head} does not descend from baseline {PINS['baseline_commit']}")
    doc = {
        "recorded": PINS, "recorded_equals_goal_text": True,
        "observed": {"git_head": head, "baseline_is_ancestor": None if ancestor is None else ancestor == 0,
                     "image_digest": None, "dispatch_commit": None,
                     "source_sha256": source_fingerprint(),
                     "hypervisor": read("/sys/class/dmi/id/product_name"), "kernel": os.uname().release},
        "unverified": ["image_digest", "dispatch_commit"] + ([] if ancestor == 0 else ["baseline_commit"]),
        "note": "Entries in `unverified` are declared pins. No registry, image or commit object is "
                "reachable in the guest, so they were NOT compared with an observed value.",
    }
    dump("run_metadata.json", doc)
    return doc


def read(path):
    try:
        return open(path).read().strip()
    except OSError:
        return None


# ------------------------------------------------------------------------ build
def build():
    env = dict(os.environ, CARGO_NET_OFFLINE="true")
    found = {}
    with open(os.path.join(OUT, "build.log"), "w") as log:
        for key, args in (
            ("pgdog", ["build", "-p", "pgdog", "--bin", "pgdog"]),
            ("unit", ["test", "--no-run", "-p", "pgdog", "--bin", "pgdog"]),
            ("integration", ["test", "--no-run", "-p", "integration_tests_rust", "--test", "mod"]),
        ):
            say(f"build {key}")
            try:
                p = subprocess.run(["cargo", *args, "--offline", "--locked",
                                    "--message-format=json-render-diagnostics"],
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
                                   timeout=remaining(900))
            except subprocess.TimeoutExpired:
                raise Infra(f"build of {key} timed out")
            log.write(p.stderr)
            log.flush()
            if p.returncode:
                first = next((ln for ln in p.stderr.splitlines() if ln.startswith("error")), "no diagnostic")
                raise Infra(f"compilation failed: {key}: {first[:300]}")
            for line in p.stdout.splitlines():
                with contextlib.suppress(ValueError):
                    m = json.loads(line)
                    if m.get("reason") == "compiler-artifact" and m.get("executable"):
                        if m["target"]["name"] == ("mod" if key == "integration" else "pgdog"):
                            found[key] = m["executable"]
            if key not in found:
                raise Infra(f"cargo reported no executable for {key}")
    return found


# --------------------------------------------------------------------- services
def port_open(port):
    with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", port), 1):
        return True
    return False


def wait_port(port, proc, what):
    end = time.monotonic() + 40
    while time.monotonic() < end:
        if proc and proc.poll() is not None:
            raise Infra(f"{what} exited with {proc.returncode} before it was ready")
        if port_open(port):
            return
        time.sleep(0.05)
    raise Infra(f"{what} did not open port {port}")


def stop(proc):
    if proc.poll() is None:
        proc.kill()
        proc.wait()
    if proc in PROCS:
        PROCS.remove(proc)


def psql(sql, db="postgres", user="app", check=True):
    p = subprocess.run([f"{PG}/psql", "-X", "-q", "-At", "-v", f"ON_ERROR_STOP={int(check)}", "-h", "127.0.0.1",
                        "-U", user, "-d", db], input=sql, capture_output=True, text=True,
                       timeout=60, env=dict(os.environ, PGPASSWORD="pgdog"))
    if check and p.returncode:
        raise Infra(f"psql failed: {p.stderr[:300]}")
    return p.stdout.strip()


def start_postgres(work, env):
    data = os.path.join(work, "pg")
    p = subprocess.run([f"{PG}/initdb", "-D", data, "-U", "app", "-A", "trust", "-N", "--locale=C", "-E", "UTF8"],
                       capture_output=True, text=True, timeout=120)
    if p.returncode:
        raise Infra(f"initdb failed: {p.stderr[-300:]}")
    settings = {"listen_addresses": "127.0.0.1", "port": 5432, "unix_socket_directories": work,
                "dynamic_shared_memory_type": "mmap", "fsync": "off", "wal_level": "logical",
                "max_connections": 500, "max_prepared_transactions": 500, "max_wal_senders": 32,
                "max_replication_slots": 32, "max_worker_processes": 32}
    args = [x for k, v in settings.items() for x in ("-c", f"{k}={v}")]
    proc = subprocess.Popen([f"{PG}/postgres", "-D", data, *args], env=env,
                            stdout=open(os.path.join(work, "pg.log"), "w"), stderr=subprocess.STDOUT)
    PROCS.append(proc)
    wait_port(5432, proc, "postgres")
    for _ in range(100):
        if subprocess.run([f"{PG}/pg_isready", "-h", "127.0.0.1", "-q"]).returncode == 0:
            break
        time.sleep(0.1)
    # Same fixtures as integration/setup.sh, without its toxiproxy download.
    for user in ("pgdog", "pgdog1", "pgdog2", "pgdog3"):
        psql(f"CREATE USER {user} LOGIN SUPERUSER PASSWORD 'pgdog'; ")
        psql(f"CREATE DATABASE {user}")
    for db in ("testing", "shard_0", "shard_1", "shard_2", "shard_3"):
        psql(f"CREATE DATABASE {db}")
    schema = open("pgdog/src/backend/schema/setup.sql").read()
    for db in ("testing", "pgdog", "shard_0", "shard_1", "shard_2", "shard_3"):
        sql = "".join(
            f"CREATE TABLE {t} (id BIGINT PRIMARY KEY, value TEXT, created_at TIMESTAMPTZ DEFAULT NOW(),"
            "enabled BOOLEAN DEFAULT false, user_id BIGINT, region_id INTEGER DEFAULT 10,"
            "country_id SMALLINT DEFAULT 5, options JSONB DEFAULT '{}'::jsonb);" for t in ("sharded", "sharded_omni"))
        psql(sql, db, "pgdog")
        psql(schema, db, "pgdog", check=False)
    psql("CREATE TABLE prove_it_fence (id BIGINT)", "pgdog", "pgdog")
    return proc


class Loop(threading.Thread):
    """TCP relays 5435-5438 -> 5432 (in place of toxiproxy) and the mock backend."""

    def __init__(self):
        super().__init__(daemon=True)
        self.loop = asyncio.new_event_loop()
        self.cases = {}
        self.ready = threading.Event()
        self.error = None

    def run(self):
        asyncio.set_event_loop(self.loop)

        async def boot():
            try:
                for port in (5435, 5436, 5437, 5438):
                    await asyncio.start_server(self.relay, "127.0.0.1", port)
                await asyncio.start_server(self.mock, "127.0.0.1", 15999)
            except OSError as e:
                self.error = e
            self.ready.set()

        self.loop.create_task(boot())
        self.loop.run_forever()

    async def relay(self, r, w):
        try:
            r2, w2 = await asyncio.open_connection("127.0.0.1", 5432)
        except OSError:
            w.close()
            return

        async def pump(a, b):
            with contextlib.suppress(OSError):
                while data := await a.read(65536):
                    b.write(data)
                    await b.drain()
            b.close()

        await asyncio.gather(pump(r, w2), pump(r2, w))

    async def mock(self, r, w):
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            while True:
                size = struct.unpack("!I", await r.readexactly(4))[0]
                body = await r.readexactly(size - 4)
                code = struct.unpack("!I", body[:4])[0]
                if code in (80877103, 80877104):  # SSLRequest, GSSENCRequest
                    w.write(b"N")
                    continue
                if code == 80877102:  # CancelRequest
                    return w.close()
                break
            params = b"".join(msg("S", k + b"\0" + v + b"\0") for k, v in (
                (b"server_version", b"18.7"), (b"client_encoding", b"UTF8"), (b"server_encoding", b"UTF8"),
                (b"standard_conforming_strings", b"on")))
            w.write(msg("R", struct.pack("!I", 0)) + params + msg("K", struct.pack("!II", 7, 7)) + msg("Z", b"I"))
            while True:
                tag = await r.readexactly(1)
                size = struct.unpack("!I", await r.readexactly(4))[0]
                body = await r.readexactly(size - 4)
                if tag == b"X":
                    break
                if tag != b"Q":
                    continue
                m = re.search(rb"prove_it_case_(\d+)", body)
                if not m:
                    empty = body.strip(b"\0; \n") == b""
                    w.write((msg("I", b"") if empty else msg("C", b"SET\0")) + msg("Z", b"I"))
                    continue
                case = self.cases[int(m.group(1))]
                w.write(case["frame"])
                if case["terminal"]:
                    await w.drain()
                    break
                w.write(msg("Z", b"I"))
        w.close()


def msg(tag, body):
    return tag.encode() + struct.pack("!I", len(body) + 4) + body


def start_pgdog(binary, config, users, port, env, work, tag):
    proc = subprocess.Popen([binary, "--config", config, "--users", users],
                            env=dict(env, NODE_ID="pgdog-dev-1"), cwd=ROOT,
                            stdout=open(os.path.join(work, f"pgdog-{tag}.log"), "w"), stderr=subprocess.STDOUT)
    PROCS.append(proc)
    wait_port(port, proc, f"pgdog ({tag})")
    return proc


# ---------------------------------------------------------------- primary tests
def list_tests(binary, prefix, names, src):
    def listing(*extra):
        p = subprocess.run([binary, "--list", "--format", "terse", *extra], capture_output=True, text=True, timeout=60)
        if p.returncode:
            raise Infra(f"cannot list tests of {src}")
        rest = [ln[:-6] for ln in p.stdout.splitlines() if ln.endswith(": test")]
        return sorted(t for t in rest if re.fullmatch(re.escape(prefix) + r"\w+", t))
    tests, ignored = listing(), listing("--ignored")
    if ignored:
        raise Violated(f"ignored tests in {src}: {ignored}")
    missing = sorted(set(names) - {t[len(prefix):] for t in tests})
    if missing:
        raise Violated(f"compiled {src} does not contain {missing}")
    return tests


def run_test(binary, test, src, env):
    """'pass', or a failure of the test's own checks. Anything else is Infra."""
    try:
        p = subprocess.run([binary, "--exact", test, "--test-threads=1", "--nocapture"], env=env, text=True,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, errors="replace",
                           timeout=remaining(60), cwd=os.path.join(ROOT, src.split("/src/")[0].split("/tests/")[0]))
    except subprocess.TimeoutExpired:
        raise Infra(f"{test} ran out of time")
    if p.returncode == 0 and re.search(r"^test result: ok\. 1 passed; 0 failed; 0 ignored;", p.stdout, re.M):
        return "pass", ""
    with open(os.path.join(OUT, "failures.log"), "a") as f:
        f.write(f"===== {test} rc={p.returncode}\n{p.stdout[-6000:]}\n")
    m = re.search(rf"panicked at (?:\S*/)?{re.escape(src.split('/', 1)[1] if src.startswith('pgdog/') else 'tests/' + src.split('/tests/')[1])}:\d+:\d+:\n(.*)", p.stdout)
    if p.returncode == 101 and m and "test result: FAILED. 0 passed; 1 failed" in p.stdout:
        return "fail", m.group(0)[:300].replace("\n", " ")
    raise Infra(f"{test} ended with rc={p.returncode} outside its own assertions; see failures.log")


def wait_query(db):
    end = time.monotonic() + 20
    while True:
        p = subprocess.run([f"{PG}/psql", "-X", "-At", "-h", "127.0.0.1", "-p", "6432", "-U", "pgdog", "-d", db,
                            "-c", "SELECT 1"], capture_output=True, text=True, timeout=30,
                           env=dict(os.environ, PGPASSWORD="pgdog"))
        if p.stdout.strip() == "1":
            return
        if time.monotonic() > end:
            raise Infra(f"pgdog fixture is not serving {db}: {p.stderr.strip()[:200]}")
        time.sleep(0.1)


def one_run(ctx, blocked, first_error):
    env = ctx["env_blocked"] if blocked else ctx["env"]
    result = {}
    dog = start_pgdog(ctx["bin"]["pgdog"], ctx["config"], ctx["users"], 6432, env, ctx["work"], "main")
    try:
        for db in ("pgdog", "pgdog_sharded", "failover"):
            wait_query(db)
        for test in ctx["integration"]:
            result[test], err = run_test(ctx["bin"]["integration"], test, INTEG_SRC, env)
            if err:
                first_error.append(f"{test}: {err}")
        if dog.poll() is not None:
            raise Infra("pgdog died during the maintenance_mode tests")
    finally:
        stop(dog)
    for test in ctx["unit"]:
        result[test], err = run_test(ctx["bin"]["unit"], test, UNIT_SRC, env)
        if err:
            first_error.append(f"{test}: {err}")
    return json.dumps(result, sort_keys=True).encode()


# --------------------------------------------------------------- SQLSTATE oracle
def make_cases(seed):
    """Labels come from the generator, never from the oracle."""
    rng = random.Random(seed)
    texts = ["terminating connection due to administrator command", "Broken pipe (os error 32)",
             "server closed the connection unexpectedly", "internal error: 57P01 58000 08006 XX000",
             "SQLSTATE 57P01", "C58000", "unexpected 08006 from peer", "XX000", "", "arr\u00eat demand\u00e9 \u2713"]
    kinds = [(c, c, True) for c in oracle.TARGETS for _ in range(CASES_PER_CLASS)]
    others = ["57P02", "57P03", "57P05", "08000", "08003", "08P01", "53300", "28000", "XX001", "58030", "3D000", "25P03"]
    kinds += [("other", c, True) for c in others]
    kinds += [("non_terminal", c, False) for c in oracle.TARGETS + ("42601", "23505")]
    rng.shuffle(kinds)
    cases = []
    for i, (label, code, terminal) in enumerate(kinds):
        sev = rng.choice(["FATAL", "FATAL", "PANIC"]) if terminal else "ERROR"
        parts = [("S", sev), ("V", sev), ("C", code), ("M", rng.choice(texts) + f" #{rng.randrange(1 << 32)}")]
        for tag in "DHWFLR":
            if rng.random() < 0.4:
                parts.append((tag, rng.choice(texts) or "x"))
        if rng.random() < 0.3:
            rng.shuffle(parts)
        body = b"".join(t.encode() + v.encode() + b"\0" for t, v in parts) + b"\0"
        cases.append({"id": i, "label": label, "code": code, "terminal": terminal, "severity": sev,
                      "message": dict(parts)["M"], "frame": msg("E", body)})
    return cases


class Wire:
    def __init__(self, port, database, user="pgdog"):
        self.s = socket.create_connection(("127.0.0.1", port), 5)
        self.s.settimeout(8)
        body = struct.pack("!I", 196608) + b"".join(
            x.encode() + b"\0" for x in ("user", user, "database", database)) + b"\0"
        self.s.sendall(struct.pack("!I", len(body) + 4) + body)
        data, eof = self.collect()
        if eof or oracle.classify(data, eof)["class"] != "no_error":
            raise Infra(f"cannot log in to {database}: {data[:200]!r}")

    def collect(self):
        """Reads up to ReadyForQuery or the end of the connection."""
        data = b""
        while True:
            pos = 0
            while pos + 5 <= len(data):
                size = struct.unpack_from("!I", data, pos + 1)[0]
                if pos + 1 + size > len(data):
                    break
                if data[pos:pos + 1] == b"Z":
                    return data[:pos + 1 + size], False
                pos += 1 + size
            try:
                more = self.s.recv(65536)
            except ConnectionError:
                more = b""
            except TimeoutError:
                raise Infra("no answer from pgdog within 8 s")
            if not more:
                return data, True
            data += more

    def query(self, sql):
        try:
            self.s.sendall(msg("Q", sql.encode() + b"\0"))
        except ConnectionError:
            pass
        return self.collect()

    def close(self):
        self.s.close()


def score(pairs):
    table = {}
    for c in oracle.TARGETS + ("other", "non_terminal"):
        tp = sum(e == c and g == c for e, g in pairs)
        fp = sum(e != c and g == c for e, g in pairs)
        fn = sum(e == c and g != c for e, g in pairs)
        table[c] = {"tp": tp, "fp": fp, "fn": fn,
                    "precision": tp / (tp + fp) if tp + fp else 0.0, "recall": tp / (tp + fn) if tp + fn else 0.0}
    return table


def naive(case):
    """Negative control: a classifier that searches the message text."""
    return next((c for c in oracle.TARGETS if c in case["message"]), "other")


def oracle_trial(ctx, seed):
    cases = make_cases(seed)
    direct = [(c["label"], oracle.classify(c["frame"] + (b"" if c["terminal"] else msg("Z", b"I")),
                                           c["terminal"])["class"]) for c in cases]
    ctx["net"].cases = {c["id"]: c for c in cases}
    dog = start_pgdog(ctx["bin"]["pgdog"], ctx["mock_config"], ctx["mock_users"], 16432, ctx["env"], ctx["work"], "mock")
    rows = []
    try:
        for c in cases:
            w = Wire(16432, "mock")
            data, eof = w.query(f"SELECT 'prove_it_case_{c['id']}'")
            w.close()
            got = oracle.classify(data, eof)
            rows.append({"id": c["id"], "expected": c["label"], "injected_sqlstate": c["code"],
                         "severity": c["severity"], "client_bytes": data.hex(), "eof": eof, **got})
        fence = fence_probe(random.Random(seed + 7))
    finally:
        stop(dog)
    relayed = [(r["expected"], r["class"]) for r in rows]
    target = sum(c["label"] in oracle.TARGETS for c in cases)
    result = {"seed": seed, "synthetic_target_cases": target, "all_cases": len(cases),
              "direct": score(direct), "through_pgdog": score(relayed),
              "naive_control_errors": sum(naive(c) != c["label"] for c in cases), "rows": rows, "fence": fence}
    ctx["oracle_results"].append(result)
    dump("oracle_results.json", ctx["oracle_results"])
    say(f"ORACLE_CASES target={target} all={len(cases)} direct_errors={sum(e != g for e, g in direct)} "
        f"relayed_errors={sum(e != g for e, g in relayed)} naive_errors={result['naive_control_errors']}")
    if target < 50:
        raise Infra("fewer than 50 synthetic terminal-error cases")
    if not result["naive_control_errors"]:
        raise Infra("cases do not discriminate: the message-text control made no error")
    for where, pairs in (("on injected frames", direct), ("on errors relayed by PgDog", relayed)):
        bad = [(cases[i]["code"], e, g) for i, (e, g) in enumerate(pairs) if e != g]
        if bad:
            raise Violated(f"SQLSTATE classification {where}: {len(bad)}/{len(pairs)} wrong, "
                           f"first injected={bad[0][0]} expected={bad[0][1]} got={bad[0][2]}")
    lost = [r for r in rows if r["sqlstate"] != r["injected_sqlstate"]]
    if lost:
        raise Violated(f"PgDog changed SQLSTATE {lost[0]['injected_sqlstate']} to {lost[0]['sqlstate']}")
    bad = [f for f in fence if f["class"] != "57P01" or f["rows_from_retired_generation"] or not f["replacement_serves"]]
    if bad:
        raise Violated(f"FORCE_RELOAD during a write transaction: {json.dumps(bad[0])}")
    return result


def fence_probe(rng):
    """FORCE_RELOAD with an open write transaction on the retired generation."""
    out = []
    for _ in range(5):
        marker = rng.randrange(1, 1 << 62)
        w, admin = Wire(16432, "real"), Wire(16432, "admin", "admin")
        for sql in ("BEGIN", f"INSERT INTO prove_it_fence VALUES ({marker})"):
            data, eof = w.query(sql)
            if eof or oracle.classify(data, eof)["class"] != "no_error":
                raise Infra(f"fence probe setup failed at {sql[:20]}: {data[:200]!r}")
        data, eof = admin.query("FORCE_RELOAD")
        if eof or oracle.classify(data, eof)["class"] != "no_error":
            raise Infra(f"FORCE_RELOAD was refused: {data[:200]!r}")
        data, eof = w.query(f"INSERT INTO prove_it_fence VALUES ({marker}); COMMIT")
        got = oracle.classify(data, eof)
        w.close()
        admin.close()
        w = Wire(16432, "real")
        data, eof = w.query(f"INSERT INTO prove_it_fence VALUES ({-marker})")
        w.close()
        served = not eof and oracle.classify(data, eof)["class"] == "no_error"
        time.sleep(0.1)
        rows = int(psql(f"SELECT count(*) FROM prove_it_fence WHERE id = {marker}", "pgdog", "pgdog"))
        out.append({**got, "rows_from_retired_generation": rows, "replacement_serves": served})
    return out


# ----------------------------------------------------------------------- egress
def kernel_no_route():
    v4 = [ln.split() for ln in open("/proc/net/snmp") if ln.startswith("Ip:")]
    v6 = dict(ln.split() for ln in open("/proc/net/snmp6"))
    return int(dict(zip(v4[0], v4[1]))["OutNoRoutes"]) + int(v6.get("Ip6OutNoRoutes", 0))


def boundary():
    up = [i for i in os.listdir("/sys/class/net")
          if i != "lo" and int(read(f"/sys/class/net/{i}/flags") or "0", 16) & 1]
    routes = [ln for ln in (read("/proc/net/route") or "").splitlines()[1:] if ln.strip()]
    return {"non_loopback_interfaces_up": up, "ipv4_routes": len(routes)}


def egress_controls(ctx):
    """The two instruments must see a deliberate external attempt."""
    code = ("import socket\nfor f,a in ((socket.AF_INET,'203.0.113.1'),(socket.AF_INET6,'2001:db8::1')):\n"
            " s=socket.socket(f);s.settimeout(1)\n try: s.connect((a,443))\n except OSError: pass\n"
            "try: socket.getaddrinfo('storage.googleapis.com',443)\nexcept OSError: pass\n")
    seen = {}
    for arm, env in (("audit", ctx["env"]), ("blocked", ctx["env_blocked"])):
        log = os.path.join(ctx["work"], f"control-{arm}")
        before = kernel_no_route()
        subprocess.run([sys.executable, "-I", "-c", code], env=dict(env, EGRESS_LOG=log), timeout=60)
        lines = (read(log) or "").splitlines()
        seen[arm] = {"external_logged": sum(ln.startswith("EXTERNAL") for ln in lines),
                     "kernel_no_route": kernel_no_route() - before}
    if seen["audit"]["external_logged"] < 3 or seen["blocked"]["external_logged"] < 3:
        raise Infra(f"egress audit missed its positive control: {seen}")
    if seen["audit"]["kernel_no_route"] < 2 or seen["blocked"]["kernel_no_route"] != 0:
        raise Infra(f"kernel counter or block arm failed its control: {seen}")
    return seen


def egress_check(ctx, base):
    lines = (read(ctx["env"]["EGRESS_LOG"]) or "").splitlines()
    external = [ln for ln in lines if not ln.startswith("LOOPBACK")]
    doc = {"allowlist_in_guest": "loopback only (stricter than the Goal's)", "boundary": boundary(),
           "loopback_calls": len(lines) - len(external), "external_calls": len(external),
           "external_first": external[:20], "kernel_no_route_delta": kernel_no_route() - base,
           "positive_controls": ctx["controls"],
           "loopback_ports": sorted({int(ln.split()[3]) for ln in lines if ln.startswith("LOOPBACK")
                                     and int(ln.split()[3]) < 32768})}
    dump("egress_attestation.json", doc)
    if not doc["loopback_calls"]:
        raise Infra("egress audit is empty: the interposer was not active")
    if external or doc["kernel_no_route_delta"]:
        raise Violated(f"non-allowlisted egress: {len(external)} calls, first {external[:1]}, "
                       f"kernel no-route delta {doc['kernel_no_route_delta']}")
    return doc


# ------------------------------------------------------------------------- main
def prepare(ctx):
    work = ctx["work"]
    say("preflight")
    hv = (read("/sys/class/dmi/id/product_name") or "").lower()
    if "cloud-hypervisor" not in hv:
        raise Infra(f"not a cloud-hypervisor guest: {hv!r}")
    b = boundary()
    if b["non_loopback_interfaces_up"] or b["ipv4_routes"]:
        raise Infra(f"egress is not hard-blocked at the VM boundary: {b}")
    check_inventory()
    ctx["meta"] = metadata()
    for port in (5432, 5435, 5436, 5437, 5438, 6432, 8080, 9090, 15999, 16432):
        if port_open(port):
            raise Infra(f"port {port} is already in use")
    ctx["bin"] = build()
    lib = os.path.join(work, "guard.so")
    p = subprocess.run(["cc", "-shared", "-fPIC", "-O1", "-o", lib, os.path.join(HERE, "egress_guard.c"), "-ldl"],
                       capture_output=True, text=True)
    if p.returncode:
        raise Infra(f"compilation failed: egress_guard.c: {p.stderr[:300]}")
    ctx["env"] = dict(os.environ, LD_PRELOAD=lib, EGRESS_LOG=os.path.join(work, "egress.log"))
    ctx["env"].pop("RUST_LOG", None)
    ctx["env"]["RUST_MIN_STACK"] = "4194304"
    ctx["env_blocked"] = dict(ctx["env"], EGRESS_BLOCK="1")
    ctx["controls"] = egress_controls(ctx)
    ctx["net_base"] = kernel_no_route()
    ctx["net"] = Loop()
    ctx["net"].start()
    ctx["net"].ready.wait(10)
    if ctx["net"].error:
        raise Infra(f"local relay: {ctx['net'].error}")
    start_postgres(work, ctx["env"])
    # The guest's /etc/hosts is empty, so "localhost" has no address there.
    text = open("integration/pgdog.toml").read().replace('host = "localhost"', 'host = "127.0.0.1"')
    ctx["config"], ctx["users"] = os.path.join(work, "pgdog.toml"), os.path.join(work, "users.toml")
    # PgDog panics if dns_ttl is set and resolv.conf has no nameserver (dns_cache.rs, DnsCache::new).
    text, removed = re.subn(r"(?m)^dns_ttl = .*\n", "", text)
    ctx["dns_ttl_removed"] = removed
    open(ctx["config"], "w").write(text)
    shutil.copy("integration/users.toml", ctx["users"])
    ctx["mock_config"], ctx["mock_users"] = os.path.join(work, "mock.toml"), os.path.join(work, "mock_users.toml")
    open(ctx["mock_config"], "w").write(
        '[general]\nhost = "127.0.0.1"\nport = 16432\nauth_type = "trust"\nmin_pool_size = 0\nworkers = 2\n'
        '[admin]\nname = "admin"\nuser = "admin"\npassword = "pgdog"\n'
        '[[databases]]\nname = "mock"\nhost = "127.0.0.1"\nport = 15999\n'
        '[[databases]]\nname = "real"\nhost = "127.0.0.1"\nport = 5432\ndatabase_name = "pgdog"\n')
    open(ctx["mock_users"], "w").write("".join(
        f'[[users]]\nname = "pgdog"\ndatabase = "{d}"\npassword = "pgdog"\n' for d in ("mock", "real")))
    ctx["unit"] = list_tests(ctx["bin"]["unit"], UNIT_PREFIX, UNIT_TESTS, UNIT_SRC)
    ctx["integration"] = list_tests(ctx["bin"]["integration"], INTEG_PREFIX, INTEG_TESTS, INTEG_SRC)
    shutil.copy(os.path.join(HERE, "sqlstate_oracle.py"), os.path.join(OUT, "sqlstate_oracle.py"))
    ctx["oracle_results"], ctx["outcomes"] = [], []


def trial(ctx, i):
    seed = trial_seed(i)
    record = {"trial": i, "seed": seed, "audit_sha256": [], "blocked_sha256": [], "tests_per_run": 0}
    ctx["outcomes"].append(record)
    o = oracle_trial(ctx, seed)
    state, err = run_test(ctx["bin"]["unit"], WALSENDER, "pgdog/src/backend/server.rs", ctx["env"])
    ctx["walsender"] = state
    if state != "pass":
        raise Violated(f"{WALSENDER}: {err}")
    reference = None
    for n in range(AUDIT_RUNS + BLOCKED_RUNS):
        blocked = n >= AUDIT_RUNS
        errors = []
        t0 = time.monotonic()
        got = one_run(ctx, blocked, errors)
        record["blocked_sha256" if blocked else "audit_sha256"].append(hashlib.sha256(got).hexdigest())
        record["tests_per_run"] = len(json.loads(got))
        record["reference"] = json.loads(reference or got)
        dump("outcomes.json", ctx["outcomes"])
        say(f"RUN trial={i} n={n + 1} arm={'blocked' if blocked else 'audit'} tests={record['tests_per_run']} "
            f"failed={len(errors)} seconds={time.monotonic() - t0:.1f}")
        if errors:
            raise Violated(f"run {n + 1}: primary test failed: {errors[0]}")
        if reference is not None and got != reference:
            raise Violated(f"run {n + 1}: outcome bytes differ from run 1")
        reference = got
    e = egress_check(ctx, ctx["net_base"])
    return (f"{AUDIT_RUNS} consecutive runs x {record['tests_per_run']} primary tests, 0 failed, 0 ignored, 1 outcome set; "
            f"{BLOCKED_RUNS} deny-arm runs byte-identical; external calls 0 (loopback {e['loopback_calls']}), kernel no-route 0; "
            f"oracle {o['synthetic_target_cases']} target + {o['all_cases'] - o['synthetic_target_cases']} other cases, "
            f"precision=recall=1.0 through PgDog; NOT VERIFIED in guest, only recorded: {', '.join(ctx['meta']['unverified'])}")


def main():
    global LOG
    LOG = open(os.path.join(OUT, "run.log"), "w")
    for stale in ("failures.log",):
        with contextlib.suppress(FileNotFoundError):
            os.remove(os.path.join(OUT, stale))
    ctx = {"work": tempfile.mkdtemp(prefix="m1-", dir="/tmp")}
    trials, i, t0 = [], 1, time.monotonic()

    def quit_(*_):
        raise Infra("harness was told to stop")
    signal.signal(signal.SIGTERM, quit_)
    try:
        try:
            prepare(ctx)
            for i in range(1, TRIALS + 1):
                t0 = time.monotonic()
                text = trial(ctx, i)
                trials.append(entry(i, "held", t0, text))
                say(f"trial {i} held: {text}")
        except Violated as e:
            say(f"INVARIANT VIOLATED: {e}")
            trials.append(entry(i, "violated", t0, f"INVARIANT VIOLATED: {e}"))
        except Infra as e:
            say(f"infra_error: {e}")
            trials.append(entry(i, "infra_error", t0, str(e)))
        except Exception as e:  # noqa: BLE001
            say(f"infra_error: {type(e).__name__}: {e}")
            trials.append(entry(i, "infra_error", t0, f"harness error {type(e).__name__}: {e}"))
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        for proc in list(PROCS):
            stop(proc)
        for name in ("pgdog-main.log", "pgdog-mock.log", "pg.log"):
            with contextlib.suppress(OSError):
                with open(os.path.join(ctx["work"], name), errors="replace") as f:
                    text = f.read()[-20000:]
                with open(os.path.join(OUT, name), "w") as f:
                    f.write(text)
        shutil.rmtree(ctx["work"], ignore_errors=True)
    fences = [f for r in ctx.get("oracle_results", []) for f in r["fence"]]
    ok = [f["class"] == "57P01" and not f["rows_from_retired_generation"] for f in fences]
    held = all(t["outcome"] == "held" for t in trials)
    walsender = ctx.get("walsender")
    findings = None
    if ctx.get("meta"):
        findings = ("Recorded but not verified against an observed value: " + ", ".join(ctx["meta"]["unverified"])
                    + ". A held verdict does not establish the Goal's zero-digest-mismatch condition for these.")
        if ctx.get("dns_ttl_removed"):
            findings += (" The shipped integration/pgdog.toml was not usable as is: dns_ttl was removed from the "
                         "harness copy because PgDog panics when dns_ttl is set and resolv.conf has no nameserver.")
    verdict(trials, [
        {"assumption_id": "ppw-a3", "status": "falsified" if not all(ok) else "held" if ok and held else "unverified",
         "evidence": f"{sum(ok)}/{len(ok)} FORCE_RELOADs in an open write transaction ended in 57P01 with 0 rows committed"},
        {"assumption_id": "prm-a3",
         "status": {"pass": "held", "fail": "falsified"}.get(walsender, "unverified"),
         "evidence": f"{WALSENDER}: {walsender or 'not run'}"},
    ], findings)


def entry(i, outcome, t0, text):
    return {"trial": i, "outcome": outcome, "seed": trial_seed(i),
            "duration_ms": int((time.monotonic() - t0) * 1000), "summary": text[:1500]}


if __name__ == "__main__":
    if "--fallback" in sys.argv:
        verdict([entry(1, "infra_error", time.monotonic(), "harness ended without a verdict")])
    else:
        main()
