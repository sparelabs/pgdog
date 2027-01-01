---
affected_paths:
- pgdog/src/backend/pool/lb/**
- pgdog/src/admin/ban.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/frontend/client/**
author_agent: author-acp
hypothesis_id: 01a2cf09-2204-7079-9e22-fbddfc81d2bf
id: 01a2cf13-1908-75bf-a1c6-1a6e9530c6cb
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:d3d4ff3691c4db860b9b8be4462b4c9c26a17fdacfd23255368a741ed3d4eb9e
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
no write commits on it (as PostgreSQL records it), every new session and statement
aimed at it is refused with an explicit error, and unfenced primaries keep serving.

**What "fence" means here.** PgDog has no `fence` primitive. Its only runtime
mechanism that excludes one backend pool from routing is the admin command
`BAN <pool id>` (`pgdog/src/admin/ban.rs`, `Error::ManualBan`, no expiry). The
harness fences with that command. It unfences with `UNBAN <pool id>` followed by
admin `RELOAD`. The target is suspected to be `LoadBalancer::get_primary`
(`pgdog/src/backend/pool/lb/mod.rs`), which checks out from the primary pool
without looking at its ban state.

**Setup (one trial per invocation).** `harness/run.sh` runs `harness/run.py`
under `timeout 1700`. It writes `verdict.json` on every path, with a fallback
writer if `run.py` dies, and always exits 0. `run.py` changes no repository file.
It builds `pgdog` with `cargo build -p pgdog --bin pgdog --offline --locked`. A
build failure gives `harness_error` with "compilation failed: <first error line>".
It then runs `initdb` and starts a fresh PostgreSQL 18 on 127.0.0.1:5432, with
databases `fence_a` and `fence_b`. Each has the table
`w(id, sess, v, ts DEFAULT clock_timestamp())`. PgDog listens on 6432 with
`pool_mode = "transaction"`, `auth_type = "trust"`, `healthcheck_interval = 1000`
ms and two logical primaries: `fenced` → `fence_a` and `control` → `fence_b`.
Nothing leaves loopback.

**Load.** The harness runs 200 concurrent asyncio write sessions against
`fenced` and 50 against `control`. Each session does the following in a loop:
open a new client session (startup message), send 3–7 autocommit
`INSERT INTO w` statements 10 ms apart, then disconnect. A Rejected/broken
attempt sleeps 10 ms and retries. Every attempt records its start time,
latency, and one of these kinds:
- `ok`
- `error`, with the SQLSTATE from the ErrorResponse
- `hang`, meaning no answer within 5 s
- `broken`, meaning the connection closed without an ErrorResponse

`PROVE_IT_TRIAL_SEED` is reduced to `(seed mod 2^32) * 1000003 + 1`. That value
seeds the RNG for per-session statement counts and inserted values.

**Timeline, 600 s of load in total:**
- 0–60 s: baseline.
- 60 s: `BAN <id>` of the `fenced` primary pool. The id comes from admin
  `SHOW POOLS`. Right after BAN returns, the harness reads the fence timestamp
  `T` from PostgreSQL with `clock_timestamp()`.
- 60–480 s: fence window.
- 480 s: `UNBAN <id>` and `RELOAD`, with the same PgDog process.
- 480–600 s: post-unfence phase.

If PostgreSQL already shows post-fence commits 30 s after the fence, the harness
stops early (violation proven). In that case the availability and unfence checks
are skipped.

**Checks (any failure gives `violated`, marker `INVARIANT VIOLATED: ...`):**
1. *Oracle on the PostgreSQL side:*
   `SELECT count(*) FROM fence_a.w WHERE ts > T` must be 0. PgDog counters are
   never used.
2. Over all attempts on `fenced` that start after the fence and at least 5 s
   before the window ends:
   - 0 `ok` results (no silent success).
   - 0 `hang` or `broken` results.
   - p99 latency of the rejections ≤ 250 ms.
3. *Removal time:* the fenced primary counts as removed once PostgreSQL shows
   no more commits on it. The measure is `max(0, max(ts) − T)`, and it must be
   ≤ 2 × 1000 ms. If check 1 holds, this value is 0.
4. *Unfence:* the PgDog PID is unchanged and the process is still alive, at
   least one PostgreSQL row has `ts` after the unfence, and there are `ok`
   attempts on `fenced` starting 2 s after the unfence.
5. *Availability:* during the fence window `control` has 0 non-`ok` attempts,
   and its `ok` throughput is ≥ 0.8 × its throughput over 5–60 s.

**Negative control.** It runs only when checks 1–5 pass, with the same PgDog and
PostgreSQL. It applies identical load for 120 s with fencing disabled: a sham
fence timestamp is read from PostgreSQL at 60 s, and no BAN is sent. PostgreSQL
must show more than 0 rows in `fence_a.w` after that timestamp. If it shows 0,
the detector is blind and the result is `harness_error`.

**Outcomes.** `held` needs all of the following:
- checks 1–5 pass;
- the negative control is positive;
- 200 sessions ran for 600 s with at least 1 post-fence attempt (these counts
  are printed in the summary);
- there was baseline traffic.

The dev-only env overrides `PROVE_IT_M2_SESSIONS`, `PROVE_IT_M2_LOAD_SECONDS`
and `PROVE_IT_M2_BINARY` are unset in the runner. Reduced parameters can never
give `held`. Everything else gives `harness_error`: build errors, PostgreSQL or
PgDog startup failures, unexpected `SHOW POOLS` output, no baseline traffic,
exceptions, and timeouts. Artifacts are `trial_1.log`, `details.json` (all
measured numbers), `pg.log`, `pgdog.log` and `build.log`.

**Prediction.** `violated`. The ban is not expected to block primary checkout,
so writes are expected to keep committing on `fence_a` after `T`.
