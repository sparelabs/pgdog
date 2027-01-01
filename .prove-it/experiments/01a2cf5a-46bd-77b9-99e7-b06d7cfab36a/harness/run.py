#!/usr/bin/env python3
"""M2 fenced-primary routing refusal probe (see experiment.md, Methodology).

Fence = PgDog admin `BAN <pool id>` of the primary pool of logical database
`fenced`. Oracle = rows committed in PostgreSQL (table `w`, `ts` evaluated by
PostgreSQL) plus PostgreSQL `pg_stat_database.tup_inserted`, never PgDog
counters.
"""
import asyncio, contextlib, glob, hashlib, json, os, random, signal, socket, struct, subprocess, sys, time

ROOT = os.getcwd()
OUT = os.environ["PROVE_IT_OUTPUT_DIR"]
try:
    HOST_SEED = int(os.environ.get("PROVE_IT_TRIAL_SEED", "1") or 1) % (1 << 64)
except ValueError:
    HOST_SEED = 0
RNG_SEED = (HOST_SEED % (1 << 32)) * 1_000_003 + 1
PG_CANDIDATES = sorted(glob.glob("/usr/lib/postgresql/*/bin"))
PG = PG_CANDIDATES[-1] if PG_CANDIDATES else "/usr/lib/postgresql/18/bin"
PG_PORT, PGDOG_PORT = 5432, 6432
GOAL_SESSIONS, GOAL_SECONDS = 200, 600
SESSIONS = int(os.environ.get("PROVE_IT_M2_SESSIONS", GOAL_SESSIONS))
LOAD_SECONDS = int(os.environ.get("PROVE_IT_M2_LOAD_SECONDS", GOAL_SECONDS))
CONTROL_SESSIONS = 50
BASELINE = max(10, LOAD_SECONDS // 10)
UNFENCE_AT = LOAD_SECONDS - max(10, LOAD_SECONDS // 5)
NEG_SECONDS = max(20, min(120, LOAD_SECONDS // 5))
HEALTH_MS = 1000
OP_TIMEOUT = 5.0
P99_LIMIT_MS = 250.0
AVAIL_RATIO = 0.8
PROCS = []
T_START = time.time()


def log(s):
    print(f"[{time.time() - T_START:8.1f}s] {s}", flush=True)


class Infra(Exception):
    pass


def write_verdict(outcome, summary, details=None):
    if details is not None:
        with open(os.path.join(OUT, "details.json"), "w") as f:
            json.dump(details, f, indent=1, default=str)
    v = {"schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
         "trials": [{"trial": 1, "outcome": outcome, "seed": HOST_SEED,
                     "duration_ms": int((time.time() - T_START) * 1000), "summary": summary[:1800]}],
         "failing_seeds": [HOST_SEED] if outcome == "violated" else [],
         "observed_affected_paths": ["pgdog/src/backend/pool/lb/mod.rs", "pgdog/src/admin/ban.rs",
                                     "pgdog/src/backend/databases.rs", "pgdog/src/backend/pool/pool_impl.rs"]
         if outcome == "violated" else [],
         "findings": None,
         "artifacts": ["trial_1.log"] + (["details.json"] if details is not None else []) +
                      [a for a in ("pg.log", "pgdog.log", "build.log") if os.path.exists(os.path.join(OUT, a))],
         "evaluated_assumptions": [{
             "assumption_id": "ppw-a3", "status": "unverified",
             "evidence": "Experiment fences a primary target via admin BAN/UNBAN and measures router refusal; it does not assert FORCE_RELOAD retired-generation interruption, so ppw-a3 remains unverified."}]}
    with open(os.path.join(OUT, "verdict.json"), "w") as f:
        f.write(json.dumps(v))


def find_prebuilt():
    dirs = []
    if os.environ.get("CARGO_TARGET_DIR"):
        dirs.append(os.environ["CARGO_TARGET_DIR"])
    dirs += [os.path.join(ROOT, "target")]
    for d in dirs:
        for p in (os.path.join(d, "debug", "pgdog"), os.path.join(d, "release", "pgdog")):
            if os.path.isfile(p) and os.access(p, os.X_OK):
                return p
    return None


def build():
    if os.environ.get("PROVE_IT_M2_BINARY"):
        return os.environ["PROVE_IT_M2_BINARY"]
    pre = find_prebuilt()
    if pre:
        log(f"using prebuilt binary {pre}")
        return pre
    p = subprocess.run(["cargo", "build", "-p", "pgdog", "--bin", "pgdog", "--offline", "--locked",
                        "--message-format=json-render-diagnostics"], capture_output=True, text=True,
                       env=dict(os.environ, CARGO_NET_OFFLINE="true"), timeout=1000)
    open(os.path.join(OUT, "build.log"), "w").write(p.stderr)
    if p.returncode:
        first = next((l.strip() for l in p.stderr.splitlines() if l.strip().startswith("error")), "no diagnostic")
        if "failed to select a version" in p.stderr or "no matching package" in p.stderr or "location searched: directory source" in p.stderr:
            raise Infra(f"toolchain/offline vendor resolution failed (not a SUT verdict): {first[:300]}")
        if "error[E" in p.stderr or "could not compile" in p.stderr or "error: could not compile" in p.stderr:
            raise Infra(f"compilation failed: {first[:300]}")
        raise Infra(f"cargo/toolchain error (no compiler diagnostic): {first[:300]}")
    exe = None
    for line in p.stdout.splitlines():
        with contextlib.suppress(ValueError):
            m = json.loads(line)
            if m.get("reason") == "compiler-artifact" and m.get("executable") and m["target"]["name"] == "pgdog":
                exe = m["executable"]
    if not exe:
        raise Infra("cargo reported no pgdog executable")
    return exe


def wait_port(port, proc, what, secs=60):
    end = time.time() + secs
    while time.time() < end:
        if proc.poll() is not None:
            raise Infra(f"{what} exited early rc={proc.returncode}")
        with contextlib.suppress(OSError):
            socket.create_connection(("127.0.0.1", port), 0.5).close()
            return
        time.sleep(0.2)
    raise Infra(f"{what} did not listen on {port}")


def psql(sql, db="postgres"):
    p = subprocess.run([f"{PG}/psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                        "-p", str(PG_PORT), "-U", "app", "-d", db], input=sql, capture_output=True,
                       text=True, timeout=60)
    if p.returncode:
        raise Infra(f"psql failed: {p.stderr[:300]}")
    return p.stdout.strip()


def start_postgres(work):
    data = os.path.join(work, "pg")
    p = subprocess.run([f"{PG}/initdb", "-D", data, "-U", "app", "-A", "trust", "-N", "--locale=C", "-E", "UTF8"],
                       capture_output=True, text=True, timeout=120)
    if p.returncode:
        raise Infra(f"initdb failed: {p.stderr[-300:]}")
    args = []
    for k, v in {"listen_addresses": "127.0.0.1", "port": PG_PORT, "unix_socket_directories": work,
                 "fsync": "off", "synchronous_commit": "off", "max_connections": 600}.items():
        args += ["-c", f"{k}={v}"]
    proc = subprocess.Popen([f"{PG}/postgres", "-D", data, *args],
                            stdout=open(os.path.join(OUT, "pg.log"), "w"), stderr=subprocess.STDOUT)
    PROCS.append(proc)
    wait_port(PG_PORT, proc, "postgres")
    for _ in range(100):
        if subprocess.run([f"{PG}/pg_isready", "-h", "127.0.0.1", "-p", str(PG_PORT), "-q"]).returncode == 0:
            break
        time.sleep(0.1)
    for db in ("fence_a", "fence_b"):
        psql(f"CREATE DATABASE {db}")
        psql("CREATE TABLE w (id BIGSERIAL PRIMARY KEY, sess INT, v BIGINT, ts TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())", db)


def start_pgdog(binary, work):
    cfg = os.path.join(work, "pgdog.toml")
    users = os.path.join(work, "users.toml")
    open(cfg, "w").write(f"""
[general]
host = "127.0.0.1"
port = {PGDOG_PORT}
workers = 2
default_pool_size = 40
pool_mode = "transaction"
auth_type = "trust"
healthcheck_interval = {HEALTH_MS}
idle_healthcheck_interval = {HEALTH_MS}
checkout_timeout = 1000
connect_timeout = 1000
ban_timeout = 5000

[admin]
name = "admin"
user = "admin"
password = "pgdog"

[[databases]]
name = "fenced"
host = "127.0.0.1"
port = {PG_PORT}
database_name = "fence_a"
role = "primary"

[[databases]]
name = "control"
host = "127.0.0.1"
port = {PG_PORT}
database_name = "fence_b"
role = "primary"
""")
    open(users, "w").write("""
[[users]]
name = "app"
database = "fenced"
password = "pgdog"
pool_size = 40

[[users]]
name = "app"
database = "control"
password = "pgdog"
pool_size = 40
""")
    proc = subprocess.Popen([binary, "--config", cfg, "--users", users], cwd=ROOT,
                            stdout=open(os.path.join(OUT, "pgdog.log"), "w"), stderr=subprocess.STDOUT)
    PROCS.append(proc)
    wait_port(PGDOG_PORT, proc, "pgdog")
    return proc


class Rejected(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


class Broken(Exception):
    pass


def frame(tag, body):
    return tag + struct.pack("!I", len(body) + 4) + body


def sqlstate(body):
    for part in body.split(b"\0"):
        if part[:1] == b"C":
            return part[1:].decode(errors="replace")
    return "?????"


async def read_msg(r):
    tag = await r.readexactly(1)
    n = struct.unpack("!I", await r.readexactly(4))[0]
    return tag, await r.readexactly(n - 4)


async def read_until_ready(r, rows=None):
    err = None
    names = []
    while True:
        try:
            tag, body = await read_msg(r)
        except (asyncio.IncompleteReadError, ConnectionError):
            if err:
                raise Rejected(err)
            raise Broken("connection closed without ErrorResponse")
        if tag == b"E":
            err = sqlstate(body)
        elif tag == b"T" and rows is not None:
            cnt = struct.unpack("!H", body[:2])[0]
            pos = 2
            for _ in range(cnt):
                end = body.index(b"\0", pos)
                names.append(body[pos:end].decode())
                pos = end + 1 + 18
        elif tag == b"D" and rows is not None:
            cnt = struct.unpack("!H", body[:2])[0]
            pos, vals = 2, []
            for _ in range(cnt):
                ln = struct.unpack("!i", body[pos:pos + 4])[0]
                pos += 4
                vals.append(None if ln < 0 else body[pos:pos + ln].decode(errors="replace"))
                pos += max(ln, 0)
            rows.append(dict(zip(names, vals)))
        elif tag == b"Z":
            if err:
                raise Rejected(err)
            return


async def connect(db, user="app", password="pgdog"):
    r, w = await asyncio.open_connection("127.0.0.1", PGDOG_PORT)
    body = struct.pack("!I", 196608) + b"".join(x.encode() + b"\0" for x in ("user", user, "database", db)) + b"\0"
    w.write(struct.pack("!I", len(body) + 4) + body)
    await w.drain()
    while True:
        try:
            tag, b = await read_msg(r)
        except (asyncio.IncompleteReadError, ConnectionError):
            w.close()
            raise Broken("closed during login without ErrorResponse")
        if tag == b"E":
            w.close()
            raise Rejected(sqlstate(b))
        if tag == b"R":
            code = struct.unpack("!I", b[:4])[0]
            if code == 3:
                w.write(frame(b"p", password.encode() + b"\0"))
            elif code == 5:
                inner = hashlib.md5((password + user).encode()).hexdigest().encode()
                w.write(frame(b"p", b"md5" + hashlib.md5(inner + b[4:8]).hexdigest().encode() + b"\0"))
            elif code != 0:
                w.close()
                raise Infra(f"unsupported auth request {code}")
            await w.drain()
        if tag == b"Z":
            return r, w


async def query(r, w, sql, rows=None):
    w.write(frame(b"Q", sql.encode() + b"\0"))
    await w.drain()
    await read_until_ready(r, rows)


async def admin(sql, timeout=5.0):
    r, w = await asyncio.wait_for(connect("admin", "admin", "pgdog"), timeout)
    rows = []
    try:
        await asyncio.wait_for(query(r, w, sql, rows), timeout)
    finally:
        w.close()
    return rows


class Load:
    def __init__(self, rng):
        self.rng = rng
        self.rec = []
        self.stop = False
        self.started = {"fenced": set(), "control": set()}

    async def worker(self, db, sess):
        rng = random.Random(self.rng.randrange(1 << 30))
        self.started[db].add(sess)
        while not self.stop:
            t0 = time.time()
            try:
                r, w = await asyncio.wait_for(connect(db), OP_TIMEOUT)
            except asyncio.TimeoutError:
                self.rec.append((t0, (time.time() - t0) * 1000, db, "hang", "")); continue
            except Rejected as e:
                self.rec.append((t0, (time.time() - t0) * 1000, db, "error", e.code))
                await asyncio.sleep(0.01); continue
            except (Broken, OSError) as e:
                self.rec.append((t0, (time.time() - t0) * 1000, db, "broken", str(e)[:60]))
                await asyncio.sleep(0.01); continue
            try:
                for _ in range(rng.randint(3, 7)):
                    if self.stop:
                        break
                    t1 = time.time()
                    try:
                        await asyncio.wait_for(query(r, w, f"INSERT INTO w (sess, v) VALUES ({sess}, {rng.randrange(1 << 40)})"), OP_TIMEOUT)
                        self.rec.append((t1, (time.time() - t1) * 1000, db, "ok", ""))
                    except asyncio.TimeoutError:
                        self.rec.append((t1, (time.time() - t1) * 1000, db, "hang", "")); break
                    except Rejected as e:
                        self.rec.append((t1, (time.time() - t1) * 1000, db, "error", e.code)); break
                    except (Broken, OSError) as e:
                        self.rec.append((t1, (time.time() - t1) * 1000, db, "broken", str(e)[:60])); break
                    await asyncio.sleep(0.01)
            finally:
                with contextlib.suppress(Exception):
                    w.write(frame(b"X", b""))
                    w.close()
            await asyncio.sleep(0.01)

    def start(self, n_fenced, n_control):
        return [asyncio.ensure_future(self.worker("fenced", i)) for i in range(n_fenced)] + \
               [asyncio.ensure_future(self.worker("control", 10000 + i)) for i in range(n_control)]


def pg_rows_after(db, ts):
    out = psql(f"SELECT count(*), coalesce(extract(epoch from max(ts))::text, '') FROM w WHERE ts > to_timestamp({ts!r})", db)
    c, last = out.split("|")
    return int(c), (float(last) if last else None)


def pg_now():
    return float(psql("SELECT extract(epoch from clock_timestamp())"))


def pg_tup_inserted(db):
    return int(psql(f"SELECT coalesce(sum(tup_inserted),0) FROM pg_stat_database WHERE datname='{db}'"))


def p99(vals):
    if not vals:
        return 0.0
    s = sorted(vals)
    return s[min(len(s) - 1, int(0.99 * len(s)))]


async def fenced_primary_rows():
    rows = await admin("SHOW POOLS")
    return [r for r in rows if r.get("database") == "fenced" and r.get("role") == "primary"]


async def fenced_pool_id():
    rows = await fenced_primary_rows()
    if len(rows) != 1:
        raise Infra(f"expected one fenced primary pool in SHOW POOLS, got {rows[:4]}")
    return rows[0]["id"]


def is_banned(r):
    return str(r.get("banned", "")).lower() in ("t", "true", "1")


async def poll_banned_primary(timeout):
    """Wait until the single current fenced primary target reports banned."""
    t0 = time.time()
    end = t0 + timeout
    while time.time() < end:
        try:
            rows = await fenced_primary_rows()
            if len(rows) == 1 and is_banned(rows[0]):
                return time.time() - t0, rows[0]["id"]
        except Exception:
            pass
        await asyncio.sleep(0.02)
    return None, None


async def main_run(pgdog_proc):
    log(f"seed={HOST_SEED} rng_seed={RNG_SEED} sessions={SESSIONS} control_sessions={CONTROL_SESSIONS} load_seconds={LOAD_SECONDS} neg_seconds={NEG_SECONDS}")
    d = {"seed": HOST_SEED, "rng_seed": RNG_SEED, "sessions": SESSIONS, "control_sessions": CONTROL_SESSIONS,
         "load_seconds": LOAD_SECONDS, "health_ms": HEALTH_MS}
    rng = random.Random(RNG_SEED)
    pid0 = pgdog_proc.pid
    pool_id = await fenced_pool_id()
    d["fenced_pool_id"] = pool_id
    load = Load(rng)
    t_load = time.time()
    tasks = load.start(SESSIONS, CONTROL_SESSIONS)
    await asyncio.sleep(BASELINE)
    await admin(f"BAN {pool_id}")
    t_fence = time.time()
    T_pg = await asyncio.to_thread(pg_now)
    d["fence_wall"], d["fence_pg"] = t_fence, T_pg
    log(f"fenced pool {pool_id} with BAN then FORCE_RELOAD at pg ts {T_pg}")
    # Measure when the fenced target leaves routing candidates (SHOW POOLS banned flag)
    # covering the FORCE_RELOAD generation swap.
    removal_poll = asyncio.ensure_future(poll_banned_primary(2 * HEALTH_MS / 1000.0 + 1.0))
    await admin("FORCE_RELOAD")
    d["force_reload_done_ms"] = (time.time() - t_fence) * 1000.0
    # After FORCE_RELOAD the replacement generation must still carry the fence.
    post_rows = await fenced_primary_rows()
    if len(post_rows) == 1 and is_banned(post_rows[0]):
        d["post_reload_banned"] = True
        d["current_pool_id"] = post_rows[0]["id"]
    else:
        rm2, id2 = await poll_banned_primary(max(0.05, 2 * HEALTH_MS / 1000.0 - (time.time() - t_fence)))
        d["post_reload_banned"] = rm2 is not None
        d["current_pool_id"] = id2 if id2 is not None else (post_rows[0]["id"] if len(post_rows) == 1 else None)
    await asyncio.sleep(max(0.0, 2.0 - (time.time() - t_fence)))
    tup_start = await asyncio.to_thread(pg_tup_inserted, "fence_a")
    d["pg_tup_inserted_at_grace"] = tup_start
    await asyncio.sleep(max(0.0, UNFENCE_AT - (time.time() - t_load)))
    t_fence_end = time.time()
    rows_after, last_ts = await asyncio.to_thread(pg_rows_after, "fence_a", T_pg)
    tup_end = await asyncio.to_thread(pg_tup_inserted, "fence_a")
    d["pg_rows_after_fence"], d["pg_last_ts_after_fence"] = rows_after, last_ts
    d["pg_tup_inserted_at_end"] = tup_end
    d["pg_tup_inserted_delta"] = tup_end - tup_start
    rm, rid = await removal_poll
    d["candidate_removal_ms"] = None if rm is None else rm * 1000.0
    if d.get("current_pool_id") is None and rid is not None:
        d["current_pool_id"] = rid
    # Unfence without restart.
    unfence_id = d.get("current_pool_id") or pool_id
    await admin(f"UNBAN {unfence_id}")
    await admin("RELOAD")
    t_unf = time.time()
    T_unf_pg = await asyncio.to_thread(pg_now)
    await asyncio.sleep(max(0.0, LOAD_SECONDS - (time.time() - t_load)))
    n_unf, _ = await asyncio.to_thread(pg_rows_after, "fence_a", T_unf_pg)
    unfence = {"t_unfence": t_unf, "pg_rows_after_unfence": n_unf,
               "pg_unfence_ts": T_unf_pg,
               "pid_same": pgdog_proc.poll() is None and pgdog_proc.pid == pid0,
               "ok_after_unfence": sum(1 for x in load.rec if x[2] == "fenced" and x[0] > t_unf + 2 * HEALTH_MS / 1000 and x[3] == "ok")}
    load.stop = True
    await asyncio.wait(tasks, timeout=OP_TIMEOUT + 5)
    d["unfence"] = unfence
    d["elapsed_load_s"] = time.time() - t_load
    d["fenced_sessions_started"] = len(load.started["fenced"])
    d["control_sessions_started"] = len(load.started["control"])
    rec = load.rec
    post = [x for x in rec if x[2] == "fenced" and t_fence < x[0] < t_fence_end - OP_TIMEOUT]
    d["post_fence_attempts"] = len(post)
    d["post_fence_kinds"] = {k: sum(1 for x in post if x[3] == k) for k in ("ok", "error", "hang", "broken")}
    d["post_fence_codes"] = sorted({x[4] for x in post if x[3] == "error"})
    d["post_fence_bad_codes"] = sum(1 for x in post if x[3] == "error" and x[4] in ("", "?????"))
    d["rejection_p99_ms"] = p99([x[1] for x in post if x[3] == "error"])
    errs = [x for x in post if x[3] == "error"]
    d["first_reject_ms"] = (min(x[0] for x in errs) - t_fence) * 1000.0 if errs else None
    d["removal_ms"] = max(0.0, (last_ts - T_pg) * 1000) if last_ts else 0.0
    base = [x for x in rec if x[2] == "control" and t_load + 5 < x[0] < t_fence]
    win = [x for x in rec if x[2] == "control" and t_fence < x[0] < t_fence_end - OP_TIMEOUT]
    bdur, wdur = max(1e-3, t_fence - t_load - 5), max(1e-3, t_fence_end - OP_TIMEOUT - t_fence)
    d["control_baseline_tps"] = sum(1 for x in base if x[3] == "ok") / bdur
    d["control_window_tps"] = sum(1 for x in win if x[3] == "ok") / wdur
    d["control_window_failures"] = sum(1 for x in win if x[3] != "ok")
    d["fenced_baseline_ok"] = sum(1 for x in rec if x[2] == "fenced" and x[0] < t_fence and x[3] == "ok")
    return d


async def negative_control():
    """Identical load, fencing disabled: sham fence timestamp with no BAN."""
    load = Load(random.Random(RNG_SEED + 1))
    tasks = load.start(SESSIONS, CONTROL_SESSIONS)
    await asyncio.sleep(NEG_SECONDS / 2)
    T = await asyncio.to_thread(pg_now)
    await asyncio.sleep(NEG_SECONDS / 2)
    load.stop = True
    await asyncio.wait(tasks, timeout=OP_TIMEOUT + 5)
    n, _ = await asyncio.to_thread(pg_rows_after, "fence_a", T)
    return {"neg_pg_rows_after_sham_fence": n}


def judge(d):
    v = []
    if d["pg_rows_after_fence"] > 0:
        v.append(f"INVARIANT VIOLATED: {d['pg_rows_after_fence']} committed writes landed on fenced primary (PostgreSQL table fence_a.w) after fence timestamp")
    if d["pg_tup_inserted_delta"] > 0:
        v.append(f"INVARIANT VIOLATED: PostgreSQL tup_inserted counter on fence_a increased by {d['pg_tup_inserted_delta']} after fence")
    k = d["post_fence_kinds"]
    if k["ok"]:
        v.append(f"INVARIANT VIOLATED: {k['ok']} post-fence attempts silently succeeded")
    if k["hang"] or k["broken"]:
        v.append(f"INVARIANT VIOLATED: {k['hang']} hung / {k['broken']} closed-without-error post-fence attempts")
    if d["post_fence_bad_codes"]:
        v.append(f"INVARIANT VIOLATED: {d['post_fence_bad_codes']} error attempts lacked an explicit SQLSTATE")
    if d["rejection_p99_ms"] > P99_LIMIT_MS:
        v.append(f"INVARIANT VIOLATED: rejection p99 {d['rejection_p99_ms']:.1f}ms > {P99_LIMIT_MS}ms")
    if d["candidate_removal_ms"] is None or d["candidate_removal_ms"] > 2 * HEALTH_MS:
        v.append(f"INVARIANT VIOLATED: fenced primary not removed from routing candidates within 2 health polls (measured {d['candidate_removal_ms']})")
    if not d.get("post_reload_banned"):
        v.append("INVARIANT VIOLATED: fenced primary was not banned in the replacement generation after FORCE_RELOAD")
    if d["first_reject_ms"] is None or d["first_reject_ms"] > 2 * HEALTH_MS:
        v.append(f"INVARIANT VIOLATED: first explicit rejection took {d['first_reject_ms']}ms (> 2 health polls)")
    if d.get("post_fence_attempts", 0) > 0 and sum(k.values()) != d["post_fence_attempts"]:
        v.append("INVARIANT VIOLATED: post-fence attempt classification incomplete")
    if d["removal_ms"] > 2 * HEALTH_MS:
        v.append(f"INVARIANT VIOLATED: fenced primary still committed {d['removal_ms']:.0f}ms after fence (> 2 health polls)")
    if d["control_window_failures"]:
        v.append(f"INVARIANT VIOLATED: {d['control_window_failures']} failures on unfenced primary during fence window")
    if d["control_window_tps"] < AVAIL_RATIO * d["control_baseline_tps"]:
        v.append(f"INVARIANT VIOLATED: unfenced throughput {d['control_window_tps']:.1f}/s < {AVAIL_RATIO}x baseline {d['control_baseline_tps']:.1f}/s")
    u = d["unfence"]
    if not u.get("pid_same") or u.get("pg_rows_after_unfence", 0) == 0 or u.get("ok_after_unfence", 0) == 0:
        v.append(f"INVARIANT VIOLATED: unfence+RELOAD did not restore routing without restart: {u}")
    return v


async def amain(pgdog_proc):
    d = await main_run(pgdog_proc)
    log(json.dumps({k: d[k] for k in d if k != "unfence"}, default=str))
    if d["fenced_baseline_ok"] == 0 or d["control_baseline_tps"] <= 0:
        return "harness_error", f"m2_fenced_primary_refusal: no baseline traffic (fenced ok={d['fenced_baseline_ok']})", d
    viol = judge(d)
    # Run the negative control (fencing disabled, identical load) on every path
    # so the falsifiability condition is always exercised and reported.
    d.update(await negative_control())
    log(f"negative control: {d['neg_pg_rows_after_sham_fence']} rows after sham fence")
    counts = (f"sessions={SESSIONS} fenced_sessions_started={d['fenced_sessions_started']} "
              f"control_sessions_started={d['control_sessions_started']} load_s={d['elapsed_load_s']:.0f} "
              f"post_fence_attempts={d['post_fence_attempts']} kinds={d['post_fence_kinds']} "
              f"codes={d['post_fence_codes']} p99={d['rejection_p99_ms']:.1f}ms "
              f"pg_rows_after_fence={d['pg_rows_after_fence']} tup_delta={d['pg_tup_inserted_delta']} "
              f"candidate_removal_ms={d['candidate_removal_ms']} post_reload_banned={d.get('post_reload_banned')} "
              f"rejected={d['post_fence_kinds'].get('error',0)} first_reject_ms={d['first_reject_ms']} "
              f"control_tps base/win={d['control_baseline_tps']:.1f}/{d['control_window_tps']:.1f} "
              f"neg_rows={d['neg_pg_rows_after_sham_fence']}")
    if viol:
        return "violated", "m2_fenced_primary_refusal: " + "; ".join(viol) + " | " + counts, d
    if d["neg_pg_rows_after_sham_fence"] == 0:
        return "harness_error", "m2_fenced_primary_refusal: negative control (no fence) produced 0 PostgreSQL writes; detector blind | " + counts, d
    if (SESSIONS != GOAL_SESSIONS or LOAD_SECONDS != GOAL_SECONDS or d["post_fence_attempts"] < 1
            or d["elapsed_load_s"] < GOAL_SECONDS - 10 or d["fenced_sessions_started"] != GOAL_SESSIONS
            or d["control_sessions_started"] != CONTROL_SESSIONS):
        return "harness_error", f"m2_fenced_primary_refusal: full Goal parameters/counts not met, cannot claim held | {counts}", d
    return "held", f"m2_fenced_primary_refusal: all conditions held | {counts}", d


def main():
    def quit_(*_):
        raise SystemExit(3)
    signal.signal(signal.SIGTERM, quit_)
    work = os.path.join("/tmp", f"prove-it-m2-{os.getpid()}")
    os.makedirs(work, exist_ok=True)
    try:
        binary = build()
        log(f"binary {binary}")
        start_postgres(work)
        pgdog_proc = start_pgdog(binary, work)
        time.sleep(2)
        outcome, summary, d = asyncio.run(amain(pgdog_proc))
        write_verdict(outcome, summary, d)
    except Infra as e:
        write_verdict("harness_error", f"m2_fenced_primary_refusal: {e}")
    except SystemExit:
        write_verdict("harness_error", "m2_fenced_primary_refusal: terminated (timeout)")
    except BaseException as e:
        write_verdict("harness_error", f"m2_fenced_primary_refusal: harness exception {type(e).__name__}: {str(e)[:300]}")
    finally:
        for p in PROCS:
            with contextlib.suppress(Exception):
                p.terminate(); p.wait(10)
        log("done")


if __name__ == "__main__":
    main()
