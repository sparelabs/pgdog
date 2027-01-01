---
affected_paths:
- pgdog/src/backend/pool/lb/**
- pgdog/src/backend/pool/shard/**
- pgdog/src/backend/databases.rs
- pgdog/src/frontend/client/**
author_agent: author-acp
hypothesis_id: 01a2cf7b-d67a-74a2-8c73-24cf096b61c3
id: 01a2cf88-9d5a-7119-a399-dfd148ec00a9
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:9380d8e003180347c4171be47eec7499f9ed6982b59b4e09729b92de2f23e731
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

**Invariant (Goal M2, Requirement `pgdog-zero-split-brain-and-safe-drain`, clause "refuses to route new traffic to fenced primaries").**
After a primary is fenced and `FORCE_RELOAD` runs, PostgreSQL must record 0 committed writes on that primary after the fence timestamp; 100% of new frontend session attempts targeting it must receive an explicit client-visible `ErrorResponse` (no silent success, no hang, no silent close) with p99 rejection latency <= 250 ms; the fenced target must be removed from the routing candidate set within <= 2 health-poll intervals (measured); unfencing after `RELOAD` must restore routing in the same PgDog process; an unfenced control primary must keep serving the same load with 0 failures and commit rate >= 0.8 x its baseline; and a negative control with fencing disabled must show writes reaching PostgreSQL through the identical load path, proving the oracle is falsifiable.

**Fence primitive.** PgDog has no SQL `FENCE` command. The harness uses the manual ban primitive behind admin `BAN <id>` (`pgdog/src/backend/pool/lb/ban.rs`, `Error::ManualBan`), applied to every `Role::Primary` target of cluster `(pgdog, pgdog)`. For `FORCE_RELOAD` it invokes `replace_databases(from_config(&config()), PoolReplacement::ForceReload)`, which builds the replacement generation and carries the manual ban over (`Ban::carry_manual_ban`). Unfencing calls `ban.unban(false, UnbanReason::Manual)` and `PoolReplacement::Reload`. The probe drives the real frontend client loop (`parallel_test_client_with_params` + `Client::spawn_internal`, the same seam as `pgdog/src/frontend/client/test/mod.rs`) over loopback TCP; writes are observed only by querying PostgreSQL directly (`test_server` + `SELECT count(*)` / `clock_timestamp()`), never by PgDog counters.

**Harness (`harness/run.sh`, one trial).**
1. Tamper check: if `prove_it_fence_probe` already appears in `pgdog/src/frontend/client/test/mod.rs` or the probe file already exists in the SUT, the trial reports `violated`. The SUT tree is never modified in place: the harness copies it (excluding `target`, `.git`, `.prove-it`) to a temporary directory under `/tmp` and injects `harness/prove_it_fence_probe.rs` as a `#[cfg(test)]` submodule of `frontend/client/test/mod.rs` in that copy only.
2. Offline vendor shim in the copy only: the VM's `/opt/prove-it-vendor` carries `tikv-jemalloc-*` 0.7.x while this tree's `pgdog/Cargo.toml` and `Cargo.lock` request 0.8. The harness rewrites the two allocator dependency minor versions in the copied `pgdog/Cargo.toml` to the vendored minor version and refreshes the copied `Cargo.lock` with `cargo metadata --offline`; the original tree and lockfile are untouched. A failure of this offline resolution step is a setup failure (`harness_error`), never a SUT verdict.
3. Fresh local PostgreSQL 18 on 127.0.0.1:5432 (trust auth, `max_connections=400`), role `pgdog`/`pgdog`, databases `pgdog` (fenced target) and `pgdog_b` (unfenced control), each with table `fence_probe(id bigserial, phase text, worker int, payload bigint, ts timestamptz default clock_timestamp())`.
4. Runs `timeout 1500 cargo test -p pgdog --bin pgdog --offline prove_it_fence_probe -- --nocapture --test-threads=1`. `PROVE_IT_SEED = PROVE_IT_TRIAL_SEED mod 2^32` is passed in the environment and drives each worker's seeded LCG for insert payloads and the 0-15 ms inter-attempt jitter, so a repeated seed repeats the same inputs.

**Probe (`prove_it_fence_probe`).** Every attempt opens a new frontend session (loopback TCP `Client` with `spawn_internal` running), sends one simple-protocol `INSERT`, and classifies the reply within 5 s as committed, rejected (with SQLSTATE and latency), hang, or silent close. Both databases run in transaction pool mode with `pool_size=20`. Defaults: `FENCE_WORKERS=200` concurrent sessions on the fenced database, `FENCE_OTHER_WORKERS=20` on `pgdog_b`, `FENCE_WINDOW_SECS=600` (the 10-minute fence window), `FENCE_PHASE_SECS=20` for baseline, negative-control and unfence phases. Phases:
1. **Baseline:** both databases under load. Each must commit > 0 (otherwise `HARNESS SETUP` panic -> `harness_error`). Records baseline commit rate of `pgdog_b`.
2. **Negative control (fencing disabled):** `FORCE_RELOAD` with no ban, then the identical 200-session INSERT workload for 20 s. PostgreSQL rows with `ts` after the control start must be > 0, otherwise `harness_error`; this proves the PostgreSQL-side oracle can see writes.
3. **Fence:** apply the ban, record PostgreSQL `clock_timestamp()` as the fence timestamp, then run `FORCE_RELOAD`. Polling every 5 ms measures when every primary target in the current generation reports `banned()`. The elapsed time must be <= 2 x `general.healthcheck_interval`. Then 200 sessions hit `pgdog` and 20 hit `pgdog_b` for the 600 s fence window. Checks:
   - PostgreSQL rows in `pgdog.fence_probe` between the fence and unfence timestamps == 0 (authoritative oracle);
   - fenced attempts >= number of concurrent sessions (200 in the full run), and `rejected == attempts` with 0 commits, 0 hangs, 0 silent closes;
   - p99 rejection latency <= 250 ms;
   - `pgdog_b` has 0 failures and commit rate >= 0.8 x its baseline.
4. **Unfence:** remove the ban, run `RELOAD`, then run 200 sessions for 20 s. Commits must be > 0 and PostgreSQL must hold > 0 rows with `phase='unfenced'`, in the same process.

Each failed check prints `INVARIANT VIOLATED: <what>`; the test then panics from its final `assert!` with a message starting with that marker. Counts are printed as `PROVE_IT_STAT` lines (seed, workers, window, attempts, commits, rejections, hangs, silent closes, p99, rates, PostgreSQL row counts, removal time, poll interval).

**Classification (`harness/classify.py`, writes `verdict.json` via `json.dumps` from an `EXIT` trap on every path, exits 0).**
- `held`: exit code 0, the named test really ran (`test result: ok. N passed`, N >= 1, probe name present), `PROVE_IT_PROBE_OK`, `fenced_attempts >= 1`, and the printed scale shows `workers >= 200` and `window_secs >= 600`.
- `violated`: non-zero exit, `test result: FAILED. 0 passed; 1 failed`, a panic located in `prove_it_fence_probe.rs` followed by `INVARIANT VIOLATED:`, and at least one marker line. A pre-existing probe module (tamper) is also `violated`.
- `harness_error`: everything else, including compile errors (`error[E...]` / `could not compile`, reported as "compilation failed: ..."), timeouts (exit 124), setup failures (copy, offline metadata refresh, PostgreSQL, tables), `HARNESS SETUP` panics, zero tests run, offline vendor/toolchain resolution failures, and any unrecognized output.

The summary carries the test name, marker lines and the last `PROVE_IT_STAT` lines. Artifact: `trial_1.log`. The evaluated World Model assumption `ppw-a3` is recorded as `unverified` because this probe does not assert in-transaction first-checkout interruption on a retired generation.

**Prediction.** `violated`: `LoadBalancer::get_primary` checks out from the primary pool without consulting the target's ban, so after ban + `FORCE_RELOAD` writes are expected to keep committing on `pgdog` and fenced attempts are expected to return committed rather than explicit errors.

**Runner precondition (outside this harness).** `.prove-it/config.yaml` sets `warm_build_command: cargo test --workspace --no-run`, which runs on the unmodified tree before the harness and currently fails offline because `/opt/prove-it-vendor` carries `tikv-jemalloc-*` 0.7.x while `Cargo.lock` pins 0.8.0. That failure (which invalidated experiments 01a2cf3f, 01a2cf74, 01a2cf7b-8c47) happens before this harness runs. The vendor set must be refreshed, or the warm build must apply the same shim, for calibration to reach this harness.
