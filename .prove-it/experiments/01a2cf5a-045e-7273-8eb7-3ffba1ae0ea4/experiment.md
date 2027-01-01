---
affected_paths:
- pgdog/src/backend/pool/lb/**
- pgdog/src/admin/ban.rs
- pgdog/src/backend/databases.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/frontend/client/**
author_agent: author-acp
hypothesis_id: 01a2cf36-2c42-709a-8e6b-f64fd9531e58
id: 01a2cf5a-045e-7273-8eb7-3ffba1ae0ea4
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:344614ea7143ddb6a3a8f78c59d97911858850333722f61a86731c65cfc75cec
  trial_timeout_seconds: 2000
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
"refuses to route new traffic to fenced primaries").** After a primary is fenced
by `BAN <pool-id>` followed by the `FORCE_RELOAD` generation swap, PostgreSQL
must record zero committed writes on that primary after the fence timestamp;
100% of new session/transaction attempts targeting it must be rejected with an
explicit client-visible SQLSTATE error (no silent success, no hang), with p99
rejection latency <= 250 ms; the fenced target must leave the routing candidate
set within <= 2 health-poll intervals (measured); unfencing it followed by
`RELOAD` must restore routing in the same PgDog process (no restart); unfenced
primaries must keep serving at baseline throughput during the fence window; and
a negative control with fencing disabled must show writes still reaching the
node, proving the PostgreSQL-side oracle is falsifiable.

**Fence primitive.** PgDog has no SQL `FENCE` command. Its runtime target
exclusion primitive is the admin command `BAN <pool-id>`
(`pgdog/src/admin/ban.rs`, `Error::ManualBan`), whose state is carried across
pool replacement by `Ban::carry_manual_ban`
(`pgdog/src/backend/pool/lb/ban.rs`, `LoadBalancer::move_conns_to`). The
harness reads the `fenced` primary's pool id from admin `SHOW POOLS`, sends
`BAN <id>`, captures the PostgreSQL `clock_timestamp()` fence timestamp, and
immediately sends admin `FORCE_RELOAD` so the ban must survive the replacement
generation. It unfences with `UNBAN <current-id>` and admin `RELOAD`. The
suspected defect is that `LoadBalancer::get_primary`
(`pgdog/src/backend/pool/lb/mod.rs`) checks a connection out of the primary
pool directly without consulting the target's ban state, so primary-routed
writes keep reaching the fenced backend.

**Setup (one trial per invocation, local loopback only).** `harness/run.sh`
runs `harness/run.py` under a shell time limit shorter than the trial timeout;
it writes `verdict.json` with Python `json.dumps` on every path (including a
fallback writer if `run.py` exits without one) and always exits 0. `run.py`
changes no repository file. It reuses an executable prebuilt `pgdog` binary
from `${CARGO_TARGET_DIR:-target}` when present, otherwise runs
`cargo build -p pgdog --bin pgdog --offline --locked`. Compiler diagnostics
(`error[E...]`, `could not compile`) or non-diagnostic cargo/toolchain/offline
resolution failures emit `harness_error`, never `violated`; an offline vendor
resolution failure is reported as a toolchain error, not a SUT verdict. It
starts a fresh PostgreSQL 18 cluster on 127.0.0.1:5432 with databases `fence_a`
and `fence_b`, each with table
`w(id BIGSERIAL PRIMARY KEY, sess INT, v BIGINT, ts TIMESTAMPTZ NOT NULL
DEFAULT clock_timestamp())`, and PgDog on 127.0.0.1:6432 with
`pool_mode = "transaction"`, `auth_type = "trust"`, `healthcheck_interval =
1000` ms, `idle_healthcheck_interval = 1000` ms, `idle_healthcheck_delay =
100` ms, `ban_timeout = 5000` ms and two logical primaries: `fenced` ->
`fence_a` and `control` -> `fence_b`. Nothing leaves loopback.

**Load.** 200 concurrent asyncio write sessions against `fenced` and 50 against
`control`. Each session repeatedly opens a new client session, sends 3-7
autocommit `INSERT INTO w (sess, v) VALUES (...)` statements 10 ms apart, then
disconnects. Every attempt records its start time, latency in ms, and one of:
`ok`; `error` with the SQLSTATE parsed from the ErrorResponse; `hang` (no reply
within 5 s); `broken` (connection closed without an ErrorResponse).
`PROVE_IT_TRIAL_SEED` is read by the harness, reduced to
`(seed mod 2^32) * 1_000_003 + 1`, printed with the host seed, and seeds the RNG
for per-session statement counts, inter-statement timing and inserted values, so
another run with the same seed repeats the same inputs. The trial seed is
stored as a plain decimal JSON integer in `verdict.json`.

**Timeline (one trial, 600 s main load, no early stop):**
- 0-60 s: baseline traffic (`fenced` and `control`).
- 60 s: `BAN <id>` of the `fenced` primary pool; PostgreSQL fence timestamp `T`
  is read with `clock_timestamp()` right after BAN returns; `FORCE_RELOAD` is
  issued; `SHOW POOLS` is polled every 20 ms to measure when the current fenced
  primary target reports `banned = true` (candidate removal), and the replacement
  generation is required to still be banned. PostgreSQL
  `pg_stat_database.tup_inserted` for `fence_a` is snapshotted at `T + 2 s`.
- 60-460 s: fence window under the full 200+50 concurrent load.
- 460 s: `UNBAN <current-id>` and admin `RELOAD` on the same PgDog process.
- 460-600 s: post-unfence window.
- Then a negative control with fencing disabled: the identical 200+50 workload
  runs for 120 s with no `BAN`/`FORCE_RELOAD`; a sham fence timestamp is taken
  from PostgreSQL at 60 s and PostgreSQL must count > 0 rows inserted into
  `fence_a.w` after it.

**Oracle and checks (never PgDog counters).** PostgreSQL-side table rows in
`fence_a.w` with `ts > to_timestamp(T)` are the authoritative write oracle,
cross-checked with the PostgreSQL `tup_inserted` delta on `fence_a`. Any failed
check prints `INVARIANT VIOLATED: ...` and yields `outcome: "violated"`:
1. PostgreSQL rows committed on `fence_a.w` after `T` == 0 and
   `pg_stat_database.tup_inserted` delta after the grace snapshot == 0.
2. Over fenced-database attempts starting after `T` and at least 5 s before the
   fence window ends: 0 `ok` (no silent success), 0 `hang`, 0 `broken`; every
   attempt is `error` with a non-placeholder SQLSTATE; p99 rejection latency <=
   250 ms.
3. The current fenced primary target reports `banned = true` in `SHOW POOLS`
   within <= 2 x 1000 ms of `T`, the replacement generation after
   `FORCE_RELOAD` is still banned, and the first explicit rejection starts
   within <= 2000 ms of `T`.
4. Unfence + `RELOAD` restores routing with the same PgDog PID alive:
   PostgreSQL shows rows committed on `fence_a.w` after the unfence timestamp
   and there are `ok` attempts on `fenced` starting 2 s after unfence.
5. Availability: during the fence window the unfenced `control` primary has 0
   non-`ok` attempts and its `ok` throughput is >= 0.8 x its 0-60 s baseline.

**Outcomes and counts.** `held` requires all checks 1-5 passing, the negative
control positive, exactly 200 fenced sessions and 50 control sessions actually
started, at least 590 s of main load elapsed, and at least one post-fence fenced
attempt; all counts (sessions, attempts, rejection kinds/SQLSTATEs, p99,
candidate-removal ms, PostgreSQL row/counter deltas, unfence rows, control
throughput, negative-control rows) are printed and checked. `violated` requires
an `INVARIANT VIOLATED` assertion from the named harness check. Build/compile
failures, offline vendor/toolchain resolution failures, PostgreSQL or PgDog
startup failures, unexpected `SHOW POOLS` output, no baseline traffic, timeouts,
exceptions, zero matched/executed checks and any unrecognized output yield
`harness_error`. Reduced dev env overrides (`PROVE_IT_M2_SESSIONS`,
`PROVE_IT_M2_LOAD_SECONDS`, `PROVE_IT_M2_BINARY`), which are unset in the
runner, can never produce `held`. Artifacts are `trial_1.log`, `details.json`
(measured numbers), `pg.log`, `pgdog.log`, and `build.log` when produced; all
artifact and observed-path entries are normalized relative paths. Evaluated
assumption `ppw-a3` is recorded as `unverified` because this experiment does not
explicitly assert 57P01 interruption of an in-transaction first checkout on the
retired generation.

**Prediction.** `violated`: `LoadBalancer::get_primary` is expected not to
consult the primary target's ban, so after `BAN` + `FORCE_RELOAD` writes are
expected to keep committing on `fence_a` and post-fence attempts on the fenced
primary are expected to return `ok`.
