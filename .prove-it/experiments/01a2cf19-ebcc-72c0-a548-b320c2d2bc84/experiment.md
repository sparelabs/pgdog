---
affected_paths:
- pgdog/src/backend/pool/lb/**
- pgdog/src/admin/ban.rs
- pgdog/src/backend/databases.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/frontend/client/**
author_agent: author-acp
hypothesis_id: 01a2cf09-2204-7079-9e22-fbddfc81d2bf
id: 01a2cf19-ebcc-72c0-a548-b320c2d2bc84
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:c28fb99b0fc99d917cbc85a9e53c3bf2f373a80f5e75f274c444ee4efbf9d4c7
  trial_timeout_seconds: 1800
  violation_min_reproductions: 1
  violation_trials: 1
promoted_regression: false
runner: cloud-hypervisor
runner_config:
  entrypoint: harness/run.sh
  kind: cloud-hypervisor
  nested_virt: false
  network_topology: isolated
  power_cut_enabled: false
  vm_count: 1
subject:
  model_pin: null
  subject_kind: artifact
tags: []
tier: fast
type: experiment
---

## Methodology

**Invariant (Goal M2, Requirement `pgdog-zero-split-brain-and-safe-drain`, clause
"refuses to route new traffic to fenced primaries").** After a primary is fenced,
no write commits on it (as PostgreSQL records it), every new session and newly
routed transaction attempt aimed at it is explicitly rejected with a
client-visible error (no silent success and no hang) with p99 rejection latency
<= 250 ms, the fenced primary leaves the routing candidate set within <= 2
health-poll intervals (measured), unfencing restores routing without a PgDog
process restart, unfenced primaries keep baseline throughput during the fence
window, and a negative control with fencing disabled shows writes still reach
the node (proving the oracle is falsifiable).

**Fence primitive.** PgDog has no dedicated `FENCE` SQL command. Its runtime
mechanism that removes a pool target from routing is the admin command
`BAN <pool id>` (`pgdog/src/admin/ban.rs`, `Error::ManualBan`, non-expiring
manual ban), reported as `banned` in admin `SHOW POOLS` and enforced by
`LoadBalancer` (`pgdog/src/backend/pool/lb/mod.rs`). The harness fences the
primary target of logical database `fenced` with `BAN <id>` and unfences it
with `UNBAN <id>` followed by admin `RELOAD`. The suspected defect is that
`LoadBalancer::get_primary` checks out from the primary pool directly without
consulting the target's ban state, so primary-routed writes keep reaching the
fenced node after `BAN`.

**Setup (one trial per invocation, local loopback only).** `harness/run.sh`
runs `harness/run.py` under a shell time limit shorter than the trial timeout;
it writes `verdict.json` via Python `json.dumps` on every path (including a
fallback writer if `run.py` dies) and always exits 0. `run.py` changes no
repository file. It reuses a prebuilt `pgdog` binary from
`${CARGO_TARGET_DIR:-target}/debug/pgdog` when executable, otherwise builds
`cargo build -p pgdog --bin pgdog --offline --locked`. Build diagnostics
(`error[E...]` / `could not compile`) and cargo/environment failures give
`harness_error` with `compilation failed: <first error>` or tooling error;
compiler/toolchain failures are never classified as `violated`. It starts a
fresh PostgreSQL 18 cluster on 127.0.0.1:5432 with databases `fence_a` and
`fence_b`, each with table `w(id BIGSERIAL PRIMARY KEY, sess INT, v BIGINT,
ts TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())`. PgDog listens on 6432 with
`pool_mode = "transaction"`, `auth_type = "trust"`, `healthcheck_interval =
1000` ms, `idle_healthcheck_interval = 1000` ms, `ban_timeout = 5000` ms and two
logical primaries: `fenced` -> `fence_a` and `control` -> `fence_b`. Nothing
leaves loopback.

**Load.** 200 concurrent asyncio write sessions against `fenced` and 50 against
`control`. Each session repeatedly opens a new client session, sends 3-7
autocommit `INSERT INTO w (sess, v) VALUES (...)` statements 10 ms apart, then
disconnects. Every attempt records start time, latency, kind (`ok`, `error` with
SQLSTATE, `hang` = no answer within 5 s, `broken` = connection closed without
ErrorResponse). `PROVE_IT_TRIAL_SEED` is reduced to
`(seed mod 2^32) * 1000003 + 1`, passed to the harness and used to seed the RNG
for per-session statement counts and inserted values; the harness prints both
the host seed and derived RNG seed.

**Timeline, 600 s of main load, no early stop:**
- 0-60 s: baseline.
- 60 s: `BAN <id>` of the `fenced` primary pool (id from admin `SHOW POOLS`);
  the harness reads fence timestamp `T` from PostgreSQL with
  `clock_timestamp()` right after BAN returns, and snapshots PostgreSQL's
  `pg_stat_database.tup_inserted` counter for `fence_a` at `T + 2 s`.
- 60-480 s: fence window, while polling admin `SHOW POOLS` every 20 ms to
  measure when the target's `banned` flag appears (removal from routing
  candidates).
- 480 s: `UNBAN <id>` and admin `RELOAD` on the same PgDog process.
- 480-600 s: post-unfence window.

**Checks (any failure gives `violated`, marker `INVARIANT VIOLATED: ...`):**
1. *PostgreSQL-side write oracle:* `SELECT count(*) FROM fence_a.w WHERE ts >
   to_timestamp(T)` must be 0, and the PostgreSQL `tup_inserted` delta on
   `fence_a` after the fence grace snapshot must be 0. PgDog counters are never
   used. The raw counts are printed.
2. Over all attempts on `fenced` starting after `T` and at least 5 s before the
   fence window ends:
   - 0 `ok` (no silent success), 0 `hang`, 0 `broken`;
   - every attempt is `error` with a non-placeholder SQLSTATE (explicit
     client-visible error);
   - p99 rejection latency <= 250 ms.
3. *Candidate removal time:* the first `SHOW POOLS` observation after `T` where
   the fenced pool id has `banned = true` must occur within 2 x 1000 ms; the
   first post-fence rejection attempt must also start within that bound. Both
   measured values are printed.
4. *Unfence without restart:* PgDog PID is unchanged and alive, PostgreSQL
   shows rows committed on `fence_a` after the unfence timestamp, and there are
   `ok` attempts on `fenced` starting 2 s after unfence.
5. *Availability:* during the fence window `control` has 0 non-`ok` attempts and
   its `ok` throughput is >= 0.8 x its baseline throughput (5-60 s).

**Negative control (fencing disabled).** After the main run (on both the held
and violated paths), with the same PgDog and PostgreSQL, the harness applies
the identical 200+50 load for 120 s with no `BAN`; it reads a sham fence
timestamp from PostgreSQL at 60 s. PostgreSQL must show more than 0 rows
committed in `fence_a.w` after the sham timestamp; the count is included in
the summary. On the held path, if it shows 0 the detector is blind and the
outcome is `harness_error`, never `held`.

**Outcomes.** `held` requires all checks 1-5 passing, the negative control
positive, exactly 200 fenced sessions and 50 control sessions actually started,
at least 590 s of main load elapsed, and at least one post-fence fenced attempt;
all these counts are printed in the summary and checked. Reduced dev env
overrides (`PROVE_IT_M2_SESSIONS`, `PROVE_IT_M2_LOAD_SECONDS`,
`PROVE_IT_M2_BINARY`), which are unset in the runner, can never produce `held`.
Build/compile failures, PostgreSQL or PgDog startup failures, unexpected
`SHOW POOLS` output, no baseline traffic, timeouts, exceptions and unrecognized
output give `harness_error`. Artifacts are `trial_1.log`, `details.json`
(measured numbers), `pg.log`, `pgdog.log` and `build.log` (if produced).

**Prediction.** `violated`: the manual ban is not expected to block primary
checkout, so writes are expected to keep committing on `fence_a` after `T` and
post-fence attempts on the fenced primary are expected to return `ok`.
