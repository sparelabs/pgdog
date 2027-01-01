---
affected_paths:
- pgdog/src/backend/pool/lb/mod.rs
- pgdog/src/backend/pool/lb/**
- pgdog/src/admin/ban.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/databases.rs
- pgdog/src/frontend/client/**
author_agent: author-acp
hypothesis_id: 01a2cf1a-a77b-764e-838a-05439fdc6305
id: 01a2cf1d-fcd5-7501-b34c-d7f30eb6cec0
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:9ed2b3038788d27903b8c6125b9f8e0785d48d34004289722c7ca5b3d110aca6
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
zero writes commit on that primary in PostgreSQL, every new session/transaction
attempt aimed at it is rejected with an explicit client-visible error (no silent
success, no hang), the fenced primary leaves the routing candidate set within
<= 2 health-poll intervals (measured), unfencing followed by reload restores
routing without restarting PgDog, unfenced primaries keep baseline throughput,
and the same load with fencing disabled does write to the node (negative
control).

**Fence primitive.** PgDog has no SQL `FENCE` command. Its runtime target
exclusion primitive is the admin command `BAN <pool id>`
(`pgdog/src/admin/ban.rs`, `Error::ManualBan`), reported as `banned` in admin
`SHOW POOLS` and carried by manual-ban carry-over across pool replacement
(`pgdog/src/backend/pool/lb/mod.rs`). The harness fences with `BAN <id>` of the
`fenced` primary followed immediately by `FORCE_RELOAD` (the Goal's stated
fence event), so the ban must survive the replacement generation. It unfences
with `UNBAN <current id>` on the new generation followed by `RELOAD`. The
suspected defect is `LoadBalancer::get_primary` checking out directly from the
primary pool without consulting the target's ban state, so primary-routed
writes keep reaching the fenced backend.

**Setup (one trial per invocation, loopback only).** `harness/run.sh` runs
`harness/run.py` under `timeout 1700`; it writes `verdict.json` via Python
`json.dumps` on every path (including a fallback writer if `run.py` exits
without one) and always exits 0. `run.py` changes no repository file. It uses
an executable prebuilt `pgdog` binary from `${CARGO_TARGET_DIR:-target}` when
present, otherwise runs
`cargo build -p pgdog --bin pgdog --offline --locked`. Compiler diagnostics
(`error[E...]`, `could not compile`) or non-diagnostic cargo/toolchain/offline
resolution failures emit `harness_error`, never `violated`. It starts a fresh
PostgreSQL 18 cluster on 127.0.0.1:5432 with databases `fence_a` and `fence_b`,
each with table `w(id BIGSERIAL PRIMARY KEY, sess INT, v BIGINT, ts TIMESTAMPTZ
NOT NULL DEFAULT clock_timestamp())`, and PgDog on 127.0.0.1:6432 with
`pool_mode = "transaction"`, `auth_type = "trust"`, `healthcheck_interval =
1000` ms, `idle_healthcheck_interval = 1000` ms, `idle_healthcheck_delay =
100` ms, `ban_timeout = 5000` ms and two logical primaries: `fenced` -> `fence_a`
and `control` -> `fence_b`. Nothing leaves loopback.

**Seeding.** `PROVE_IT_TRIAL_SEED` is read from the environment. The plain
decimal `u64` trial seed is the host seed modulo 2^64; the workload RNG seed is
`(host_seed mod 2^32) * 1_000_003 + 1` and is printed in the summary/details.
That RNG seeds per-session statement counts (3-7) and inserted values for both
the main load and the negative control. The seed is emitted as a plain decimal
integer in `verdict.json`.

**Load and timeline (full Goal parameters; 710 s of load in total).**
- 200 concurrent asyncio write sessions against `fenced` and 50 against
  `control`. Each session repeatedly opens a new client session, sends 3-7
  autocommit `INSERT INTO w (sess, v) VALUES (...)` statements 10 ms apart,
  then disconnects. Every attempt records its start time, latency, target,
  kind (`ok`, `error` with SQLSTATE, `hang` = no answer within 5 s, `broken` =
  connection closed without ErrorResponse), and session id.
- 0-60 s: baseline.
- 60 s: fence event: `BAN <old primary pool id>` (id from `SHOW POOLS`) then
  `FORCE_RELOAD`; the harness records PostgreSQL `clock_timestamp()` as the
  event time, then polls `SHOW POOLS` every 20 ms from the command start to
  measure when the fenced primary reports `banned = true` (removal from the
  routing candidate set).
- 60-482 s: 2 s settle window, then the authoritative fence timestamp `T` is
  read from PostgreSQL with `clock_timestamp()` and PostgreSQL's
  `pg_stat_database.tup_inserted` for `fence_a` is snapshotted.
- 62-480 s: fence window.
- 480 s: unfence with `UNBAN <current primary pool id>` then `RELOAD`, on the
  same PgDog process; PostgreSQL unfence timestamp is read after the commands
  return.
- 480-600 s: post-unfence window.

**Checks (any failure emits `INVARIANT VIOLATED: ...` and `violated`):**
1. *PostgreSQL-side write oracle:* `SELECT count(*) FROM fence_a.w WHERE ts >
   to_timestamp(T)` must be 0, and the `pg_stat_database.tup_inserted` delta on
   `fence_a` after `T` must be 0. PgDog counters are never used. Raw counts are
   printed; rows written between the event and the 2 s settle timestamp are
   reported separately as diagnostics only.
2. Over all attempts on `fenced` starting after `T` and at least 5 s before the
   fence window ends: 0 `ok` (no silent success), 0 `hang`, 0 `broken`, every
   attempt is `error` with a non-placeholder SQLSTATE, and p99 rejection
   latency <= 250 ms. Attempt counts and p99 are printed.
3. *Candidate removal:* the first `SHOW POOLS` observation of `banned = true`
   for the fenced primary after the BAN+FORCE_RELOAD command starts must occur
   within 2 x 1000 ms; the measured value is printed.
4. *Unfence without restart:* PgDog PID is unchanged and alive, PostgreSQL
   shows rows committed on `fence_a` after the unfence timestamp, and there are
   `ok` attempts on `fenced` starting 2 s after unfence.
5. *Availability:* during the fence window `control` has 0 non-`ok` attempts and
   its `ok` throughput is >= 0.8 x its baseline throughput (5-60 s); both rates
   and failure count are printed.

**Negative control.** On every path, the harness applies the identical 200+50
load for 120 s with fencing disabled (no BAN/FORCE_RELOAD), reads a sham fence
timestamp from PostgreSQL at half-time, and requires PostgreSQL to show > 0
rows committed in `fence_a.w` after that timestamp; the count is printed. If it
shows 0 on an otherwise clean run, the detector is blind and the outcome is
`harness_error`, never `held`.

**Outcomes.** `held` requires all checks 1-5 passing, the negative control
positive, exactly 200 fenced and 50 control sessions started, at least 590 s of
main load elapsed, at least 1 post-fence fenced attempt, and full Goal
parameters (`SESSIONS == 200`, `LOAD_SECONDS == 600`, `NEG_SECONDS == 120`).
Dev-only env overrides `PROVE_IT_M2_SESSIONS`, `PROVE_IT_M2_LOAD_SECONDS` and
`PROVE_IT_M2_BINARY` are unset in the runner and can never produce `held`.
Build/compile failures, PostgreSQL/PgDog startup failures, missing/unexpected
`SHOW POOLS` rows, no baseline traffic, exceptions, timeouts and unrecognized
output give `harness_error`. Artifacts are `trial_1.log`, `details.json`,
`pg.log`, `pgdog.log` and `build.log` (when produced).

**World Model assumptions.** `ppw-a3` and `prm-a3` are reported `unverified`:
this experiment fences a primary with BAN+FORCE_RELOAD and measures
PostgreSQL-side writes and router refusal, but does not explicitly assert the
in-transaction first-checkout 57P01 interruption criterion of `ppw-a3`, and it
does not exercise replication/walsender paths of `prm-a3`.

**Prediction.** `violated`: the manual ban is not expected to block primary
checkout in `LoadBalancer::get_primary`, so writes are expected to keep
committing on `fence_a` after `T` and post-fence attempts on the fenced primary
are expected to return `ok`.
