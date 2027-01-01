---
affected_paths:
- pgdog/src/backend/pool/lb/**
- pgdog/src/backend/pool/shard/**
- pgdog/src/backend/databases.rs
- pgdog/src/frontend/client/**
author_agent: author-acp
hypothesis_id: 01a2cf98-2a1e-75a2-a888-e0ef26fede15
id: 01a2d009-9454-772c-8411-47f72a7477d6
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:a3e978ff51bf5017f71df2bb0fae0a0ce4986a3307244128322a1af7c6af565b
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
Under 200 concurrent write sessions for a measured 600 s fence window, after fencing the primary of database `pgdog` and issuing `FORCE_RELOAD`: PostgreSQL must record 0 committed writes on the fenced primary after the fence timestamp (checked with PostgreSQL-side `fence_probe` rows timestamped by `clock_timestamp()` and `pg_stat_database.tup_inserted` delta, never PgDog counters); 100% of new session/transaction attempts targeting it must receive an explicit client-visible `ErrorResponse` (no committed success, no hang, no silent close) with p99 rejection latency <= 250 ms; a fresh primary checkout (the write routing decision) must stop routing to the primary within <= 2 configured health-poll intervals (interval set to 1000 ms, measured by polling `Shard::primary` every 5 ms); unfencing and `RELOAD` must restore commits in the same PgDog process; an unfenced control primary (`pgdog_b`) must keep serving the same 20-session workload with 0 failures and commit rate >= 0.8x its baseline; and a negative control with fencing disabled must produce PostgreSQL-side writes under the identical 200-session load path.

**Fence primitive.** PgDog has no SQL `FENCE` command. The harness uses the manual ban primitive behind admin `BAN` (`Ban::ban(Error::ManualBan, Duration::MAX)`) on every `Role::Primary` target of cluster `(pgdog, pgdog)`, then `replace_databases(from_config(&config()), PoolReplacement::ForceReload)`, which carries the manual ban over (`Ban::carry_manual_ban`). Unfencing calls `ban.unban(false, UnbanReason::Manual)` followed by `PoolReplacement::Reload`. The probe drives the real frontend client loop (`parallel_test_client_with_params` + `Client::spawn_internal`, the seam used by `pgdog/src/frontend/client/test/mod.rs`) over loopback TCP.

**Harness (`harness/run.sh`, one trial).**
1. Tamper check: if `prove_it_fence_probe` already appears in `pgdog/src/frontend/client/test/mod.rs` or the probe file already exists, the trial reports `violated` without injecting.
2. If `cargo metadata --offline` does not resolve against the local vendor, the harness temporarily rewrites the two `tikv-jemalloc*` dependency minor versions in `pgdog/Cargo.toml` to the vendored version and refreshes `Cargo.lock`; original files are restored by the `EXIT` trap. The probe is injected as a `#[cfg(test)]` submodule of `frontend/client/test/mod.rs` and all injected/backup files are restored by the same trap.
3. Fresh local PostgreSQL on 127.0.0.1:5432 (trust auth, `max_connections=400`), role `pgdog`/`pgdog`, databases `pgdog` (fenced target) and `pgdog_b` (unfenced control), each with `fence_probe(id bigserial, phase text, worker int, payload bigint, ts timestamptz default clock_timestamp())`.
4. Runs `timeout 1700 cargo test -p pgdog --bin pgdog --offline prove_it_fence_probe -- --nocapture --test-threads=1`. `PROVE_IT_SEED = PROVE_IT_TRIAL_SEED mod 2^32` drives each worker's seeded LCG payload and 0-15 ms inter-attempt jitter, so the same seed repeats the same inputs.

**Probe (`prove_it_fence_probe`).** Every attempt opens a new frontend session, sends one simple-protocol `INSERT`, and within 5 s classifies the reply as committed, rejected (SQLSTATE + latency), hang, or silent close. Both databases run in transaction pool mode with `pool_size=20`. Defaults: `FENCE_WORKERS=200`, `FENCE_OTHER_WORKERS=20`, `FENCE_WINDOW_SECS=600`, `FENCE_PHASE_SECS=20`.
Phases:
1. **Baseline:** both databases under load; each must commit > 0 (else `HARNESS SETUP` panic -> `harness_error`). Records baseline commit rate of `pgdog_b`.
2. **Negative control (fencing disabled):** `FORCE_RELOAD` with no ban, then the identical 200-session INSERT workload; PostgreSQL rows with `ts` after control start must be > 0 (else `harness_error`), proving the PostgreSQL-side oracle sees writes.
3. **Fence:** apply manual ban to the `pgdog` primary, record PostgreSQL timestamp and `tup_inserted`, then `FORCE_RELOAD`. Poll fresh primary checkout every 5 ms up to 2 health-poll intervals (2000 ms) to measure routing candidate removal. Then run 200 sessions on `pgdog` and 20 on `pgdog_b` for the measured 600 s window. Checks: 0 PostgreSQL rows and 0 `tup_inserted` delta on `pgdog` between fence and unfence timestamps; `rejected == attempts`, 0 committed/hang/silent, attempts >= 200; p99 <= 250 ms; `pgdog_b` 0 failures and rate >= 0.8x baseline.
4. **Unfence:** remove ban, `RELOAD`, run 200 sessions; commits and PostgreSQL `phase='unfenced'` rows must be > 0 in the same process.

Each failed check prints `INVARIANT VIOLATED: <what>` and the final assertion panics with that marker. Counts are printed as `PROVE_IT_STAT` lines (seed, scale, health poll, attempts, commits, rejections, hangs, silent closes, p99, rates, PostgreSQL row counts and `tup_inserted` delta, removal time, fence-window elapsed ms).

**Classification (`harness/classify.py`, writes `verdict.json` via `json.dumps` from an `EXIT` trap on every path, exits 0).**
- `held`: exit code 0, `test result: ok. <N> passed` (N >= 1), probe name, `PROVE_IT_PROBE_OK`, and full-scale output: `workers >= 200`, `window_secs >= 600`, `fenced_attempts >= 200`, `fenced_window_elapsed_ms >= 600000`. (A test-only `PROVE_IT_SMOKE=1` mode relaxes only the scale check for local self-verification; the harness never sets it.)
- `violated`: non-zero exit, `test result: FAILED.`, panic in `prove_it_fence_probe.rs` followed by at least one `INVARIANT VIOLATED:` marker; or a pre-existing probe module (tamper).
- `harness_error`: everything else, including compile errors (`error[E...]` / `could not compile` / `failed to select` reported as "compilation failed: ..."), timeouts, setup failures, `HARNESS SETUP` panics, zero tests run, and unrecognized output.

The summary includes the test name, marker lines and last `PROVE_IT_STAT` lines. Artifact: `trial_1.log`. World Model assumptions `ppw-a3` and `prm-a3` are recorded as `unverified` because this probe does not assert retired-generation in-transaction first-checkout interruption or replication EPIPE behavior.

**Prediction.** `violated`: `LoadBalancer::get_primary` checks out from `self.primary()` without consulting the primary target's `Ban`, so after manual ban + `FORCE_RELOAD` new writes are expected to keep committing on the fenced primary and be routed to it.

**In-session self-verification (re-run for this experiment at commit 754fc6b, smoke scale `PROVE_IT_SMOKE=1`, `FENCE_WORKERS=20`, `FENCE_WINDOW_SECS=5`, `FENCE_PHASE_SECS=3`, seed 42, cold build).** Clean tree: `violated` (10430/10430 post-fence INSERTs committed on the banned primary, `tup_inserted` delta 8966, 0 rejections, `removal_ms=None`). Broken-to-fixed mutant (temporary patch making `LoadBalancer::get_primary` return the primary target's ban error, restored afterwards): `held` (11285/11285 rejected with SQLSTATE `58000`, p99 1.1 ms, 0 PostgreSQL rows and 0 `tup_inserted` delta after fence, removal 0 ms, control database 10462/10462 committed at about 2092/s, unfence restored 6264 commits in the same process). SUT files were restored byte-for-byte by the `EXIT` trap in both runs. A cold build plus full-scale phases (20+20+600+20 s) takes about 1300 s, so the test command limit is 1700 s and `trial_timeout_seconds` is 1800.

**Environment blocker (operator action needed).** The previous experiment (`01a2cfa7-...`) and at least 11 sibling experiments were invalidated with `[9JCD4T]` before any harness ran. The runner's `warm_build_command` (`cargo test --workspace --no-run`) fails because `/opt/prove-it-vendor` provides only `tikv-jemalloc-ctl`/`tikv-jemallocator` 0.7.0, while `pgdog/Cargo.toml` and `Cargo.lock` at this commit require 0.8.0. No experiment harness can work around this, because it fails before the harness starts. Re-vendoring 0.8.0 (or making the warm build tolerate the mismatch) is required. Inside the harness, the temporary vendor shim handles the mismatch for the trial's own build.
