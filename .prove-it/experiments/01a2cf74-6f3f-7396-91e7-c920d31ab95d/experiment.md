---
affected_paths:
- pgdog/src/backend/pool/lb/**
- pgdog/src/backend/pool/shard/**
- pgdog/src/backend/databases.rs
- pgdog/src/frontend/client/**
author_agent: author-acp
hypothesis_id: 01a2cf5a-c96e-7762-b221-6e9467161c05
id: 01a2cf74-6f3f-7396-91e7-c920d31ab95d
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:69cd0da56bc8936027483cfcff26e795d1bc9bc191a06658d70654a5ece70453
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

**Invariant (Goal M2, Requirement `pgdog-zero-split-brain-and-safe-drain`, clause "refuses to route new traffic to fenced primaries").** After a primary is fenced and `FORCE_RELOAD` runs, PostgreSQL must show 0 committed writes on that primary after the fence timestamp. Every new session or transaction attempt routed to it must get an explicit `ErrorResponse`: no commit, no hang, no silent close. p99 rejection latency must be <= 250 ms. The fenced target must leave the candidate set within 2 health-poll intervals. Unfencing followed by `RELOAD` must restore routing in the same process. An unfenced primary must keep at least 80% of its baseline commit rate with 0 failures.

**Fence primitive.** PgDog has no `FENCE` command. The harness uses PgDog's runtime exclusion primitive, the manual ban. This is the same operation as admin `BAN` (`pgdog/src/admin/ban.rs`): `ban.ban(Error::ManualBan, Duration::MAX)`, applied to every `Role::Primary` target of cluster `(pgdog, pgdog)`. After the ban, the harness calls `replace_databases(from_config(&config()), PoolReplacement::ForceReload)`, which is the FORCE_RELOAD path. Unfencing calls `ban.unban(false, UnbanReason::Manual)` and then `PoolReplacement::Reload`.

**Harness (`harness/run.sh`, one trial).**
1. Tamper check: if `prove_it_fence_probe` already appears in `pgdog/src/frontend/client/test/mod.rs`, or the probe file already exists in the SUT, the trial reports `violated`.
2. The harness copies the repo, without `target`, `.git` and `.prove-it`, to `/tmp`. The SUT tree is never modified. It injects `harness/prove_it_fence_probe.rs` as a `#[cfg(test)]` submodule of `frontend/client/test`.
3. Environment shim: the offline vendor dir only carries `tikv-jemalloc-*` 0.7.x while `Cargo.lock` pins 0.8. This is the cause of the earlier build invalidations. In the copy only, the harness rewrites those two binary-allocator dependency versions to the vendored minor version. They are unused by the tested code.
4. It starts a fresh local PostgreSQL (`/usr/lib/postgresql/*/bin`) on 127.0.0.1:5432 (trust auth, `max_connections=400`). It creates role `pgdog`/`pgdog`, databases `pgdog` (to be fenced) and `pgdog_b` (unfenced control), and in each a table `fence_probe(ts timestamptz default clock_timestamp())`.
5. It runs `timeout 1500 cargo test -p pgdog --bin pgdog --offline prove_it_fence_probe -- --nocapture --test-threads=1`. `PROVE_IT_SEED = PROVE_IT_TRIAL_SEED mod 2^32` is passed to the test. The seed drives each worker's LCG, which sets the insert payloads and the 0–15 ms think time between attempts.

**Probe (`prove_it_fence_probe`).** Every attempt opens a new frontend session: a real `Client` over loopback TCP, with the frontend loop `spawn_internal` running. It sends one simple-protocol `INSERT`, then classifies the reply within 5 s as committed, rejected (with SQLSTATE and latency), hang, or silent close. Both databases run in transaction mode with `pool_size=20`. Defaults: `FENCE_WORKERS=200` concurrent sessions on the fenced database, `FENCE_OTHER_WORKERS=20` on `pgdog_b`, `FENCE_WINDOW_SECS=600` (the 10-minute fence window) and `FENCE_PHASE_SECS=20` for the other phases. Phases:
1. **Baseline:** both databases under load. Each must commit more than 0, otherwise the run stops with a `HARNESS SETUP` panic, which is classified `harness_error`. This records the baseline rate of `pgdog_b`.
2. **Negative control (fencing disabled):** `FORCE_RELOAD` with no ban, then the same 200-session load. The PostgreSQL row count with `ts` after the phase start must be greater than 0, otherwise the run ends with `harness_error`. This shows the oracle can see writes landing.
3. **Fence:** apply the ban and record the fence timestamp from PostgreSQL `clock_timestamp()`, then run `FORCE_RELOAD`. The probe then polls every 5 ms until every primary target in the **current** generation reports `banned()`. The elapsed time must be <= 2 × `general.healthcheck_interval`. Then 200 sessions hit `pgdog` and 20 hit `pgdog_b` for the fence window. Checks:
   - the PostgreSQL rows in `pgdog.fence_probe` between the fence and unfence timestamps must be exactly 0 (the authoritative oracle is PostgreSQL, not PgDog counters);
   - fenced attempts must be >= 1, and `rejected == attempts` with 0 commits, 0 hangs and 0 silent closes;
   - p99 rejection latency must be <= 250 ms;
   - `pgdog_b` must have 0 failures and a commit rate >= 0.8 × its baseline.
4. **Unfence:** remove the ban, run `RELOAD`, then run 200 sessions. Commits must be greater than 0 and PostgreSQL must hold more than 0 rows with `phase='unfenced'`, in the same process.

Each failed check prints `INVARIANT VIOLATED: <what>`. The test then panics from its final `assert!`, whose message also starts with that marker. Counts are printed as `PROVE_IT_STAT` lines: attempts, commits, rejections, hangs, p99, rates, PostgreSQL row counts, removal time and poll interval.

**Classification (`harness/classify.py`, `verdict.json` via `json.dumps`, written from an `EXIT` trap on every path, exit 0).**
- `held`: exit code 0, the probe name in the output, `test result: ok. N passed` with N >= 1, the `PROVE_IT_PROBE_OK` marker, and `fenced_attempts >= 1`.
- `violated`: exit code non-zero, `test result: FAILED. 0 passed; 1 failed`, a panic located in `prove_it_fence_probe.rs` immediately followed by `INVARIANT VIOLATED:`, and at least one marker line. A pre-existing probe module (tamper) is also `violated`.
- `harness_error`: everything else, including compile errors (`error[E…]`, `could not compile`, reported as "compilation failed: …"), timeouts (exit 124), setup-stage failures (copy, PostgreSQL, tables), `HARNESS SETUP` panics, zero tests run, and any unrecognized output.

The summary carries the test name, the marker lines and the last `PROVE_IT_STAT` lines. Artifact: `trial_1.log`.

**Pre-run observation (in-session, reduced scale: 50 workers, 5 s window, 3 s phases).** The clean tree gave `violated`. The ban was visible on the new generation at once (removal 0 ms), yet all 25,501 fenced-phase sessions committed: PostgreSQL holds 25,501 rows after the fence timestamp and 0 rejections were seen. The negative control (15,567 rows), the availability phase and the unfence phase all behaved as expected. This fits `LoadBalancer::get_primary` (`pgdog/src/backend/pool/lb/mod.rs`) checking out from the primary pool without consulting its ban state. A fix that makes primary routing honor the fence with an explicit error would make the same harness report `held`.
