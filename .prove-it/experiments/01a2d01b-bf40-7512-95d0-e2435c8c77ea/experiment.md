---
affected_paths:
- pgdog/src/frontend/client/**
- pgdog/src/backend/pool/**
- pgdog/src/backend/databases.rs
- pgdog/src/backend/server.rs
author_agent: author-acp
hypothesis_id: 01a2cf98-2a1e-75a2-a888-e0ef26fede15
id: 01a2d01b-bf40-7512-95d0-e2435c8c77ea
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:770126e0206fb70da94542ecfaac79ba5a201d8d401452b0cb524c70279b10ed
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

**Invariant (Goal M2, Requirement `pgdog-zero-split-brain-and-safe-drain`, clause "refuses to route new traffic to fenced primaries", plus active World Model assumptions `ppw-a3` and `prm-a3`).**
After a primary is fenced and `FORCE_RELOAD` is issued: (1) PostgreSQL itself must record 0 committed writes on the fenced primary after the fence timestamp, measured with PostgreSQL-side rows timestamped by `clock_timestamp()` and the `pg_stat_database.tup_inserted` delta rather than PgDog counters; (2) 100% of new frontend session/transaction attempts targeting the fenced primary must receive an explicit client-visible `ErrorResponse` (0 committed, 0 hangs, 0 silent closes), with p99 rejection latency <= 250 ms; (3) the fenced primary must be removed from the routing candidate set within <= 2 configured health-poll intervals (interval set to 1000 ms and measured by polling a fresh `Shard::primary` checkout every 5 ms); (4) unfencing plus `RELOAD` must restore routing without restarting the PgDog process; (5) the negative control with fencing disabled must produce PostgreSQL-side writes under the identical 200-session load path, proving the oracle is falsifiable; and (6) an unfenced control primary (`pgdog_b`) must keep serving traffic at >= 0.8x its baseline commit rate with 0 failures during the fence window. In addition, the harness runs the repository's named requirement tests for World Model assumptions `ppw-a3` (`test_force_reload_interrupts_first_checkout_in_transaction`, asserting 57P01 interruption and no retired-generation checkout) and `prm-a3` (`test_terminated_walsender_fatal_survives_a_failed_write`, asserting FATAL 57P01 survives a racing EPIPE).

**Fence primitive.** PgDog has no SQL `FENCE` command. The harness uses the operator ban primitive behind admin `BAN` (`Ban::ban(Error::ManualBan, Duration::MAX)`) on every `Role::Primary` target of cluster `(pgdog, pgdog)`, followed by `replace_databases(from_config(&config()), PoolReplacement::ForceReload)`, which carries the manual ban over to the replacement generation (`Ban::carry_manual_ban`). Unfencing calls `ban.unban(false, UnbanReason::Manual)` followed by `PoolReplacement::Reload`. The probe drives the real frontend client loop (`parallel_test_client_with_params` + `Client::spawn_internal`, the seam used by `pgdog/src/frontend/client/test/mod.rs`) over loopback TCP.

**Harness (`harness/run.sh`, one trial).**
1. Tamper check: if `prove_it_fence_probe` already appears in `pgdog/src/frontend/client/test/mod.rs` or the probe file already exists, the trial reports `violated` without injecting. The SUT test file and copied probe are restored by the `EXIT` trap on every path; `Cargo.lock` and `pgdog/Cargo.toml` are also restored.
2. If `cargo metadata --offline` does not resolve against the local vendor, the harness temporarily rewrites the two `tikv-jemalloc*` dependency minor versions in `pgdog/Cargo.toml` to the vendored version and refreshes the lockfile; a resolution failure is a setup error (`harness_error`), never a SUT verdict.
3. Injects `harness/prove_it_fence_probe.rs` as a `#[cfg(test)]` submodule of `frontend/client/test/mod.rs` in place (restored by the trap).
4. Starts a fresh local PostgreSQL on 127.0.0.1:5432 (trust auth, `max_connections=400`), role `pgdog`/`pgdog`, databases `pgdog` (fenced target) and `pgdog_b` (unfenced control), each with table `fence_probe(id bigserial, phase text, worker int, payload bigint, ts timestamptz default clock_timestamp())`.
5. Builds once with `cargo test -p pgdog --bin pgdog --offline --no-run` (limit 600 s), then runs `test_force_reload_interrupts_first_checkout_in_transaction` and `test_terminated_walsender_fatal_survives_a_failed_write` (each limit 120 s) and `prove_it_fence_probe` (`--nocapture --test-threads=1`, limit 1600 s) against that binary.
6. Passes `PROVE_IT_SEED = PROVE_IT_TRIAL_SEED mod 2^32` into the probe process; each worker derives a seeded LCG for insert payloads and 0-15 ms inter-attempt jitter, so the same trial seed repeats the same inputs.

**Probe (`prove_it_fence_probe`).** Every attempt opens a new frontend session, sends one simple-protocol `INSERT`, and within 5 s classifies the reply as committed, rejected (with SQLSTATE and latency), hang, or silent close. Both databases run in transaction pool mode with `pool_size=20`. Defaults: `FENCE_WORKERS=200`, `FENCE_OTHER_WORKERS=20`, `FENCE_WINDOW_SECS=600` (10-minute fence window), `FENCE_PHASE_SECS=20` for baseline, negative-control and unfence phases.
Phases:
1. **Baseline:** both databases under load; each must commit > 0 (else `HARNESS SETUP` panic -> `harness_error`). Records baseline commit rate of `pgdog_b`.
2. **Negative control (fencing disabled):** `FORCE_RELOAD` with no ban, then the identical 200-session INSERT workload for 20 s. PostgreSQL rows timestamped after control start must be > 0, otherwise `harness_error`, proving the PostgreSQL-side oracle sees writes.
3. **Fence:** apply the manual ban, record PostgreSQL `clock_timestamp()` and `tup_inserted`, then `FORCE_RELOAD`. Poll fresh primary checkout every 5 ms up to 2000 ms to measure routing-candidate removal. Then 200 sessions hit `pgdog` and 20 hit `pgdog_b` for the 600 s fence window. Checks: PostgreSQL rows in `pgdog.fence_probe` between the fence and unfence timestamps == 0 and `tup_inserted` delta == 0; fenced attempts >= 200; `rejected == attempts` with 0 commits, 0 hangs, 0 silent closes; p99 <= 250 ms; `pgdog_b` has 0 failures and commit rate >= 0.8x baseline.
4. **Unfence:** remove the ban, run `RELOAD`, then run 200 sessions for 20 s. Commits must be > 0 and PostgreSQL must hold > 0 rows with `phase='unfenced'`, in the same process.

Each failed check prints `INVARIANT VIOLATED: <what>` and the final assertion panics with that marker. Counts are printed as `PROVE_IT_STAT` lines (seed, scale, health poll, attempts, commits, rejections, hangs, silent closes, p99, rates, PostgreSQL row counts and `tup_inserted` delta, removal time, fence-window elapsed ms).

**Classification (`harness/classify.py`, writes `verdict.json` via `json.dumps` from an `EXIT` trap on every path, exits 0).**
- `held`: build and all three named tests passed (exit 0, each named test shown `... ok`, `test result: ok. N passed` with N >= 1), `PROVE_IT_PROBE_OK` printed, scale output matches the trial probe seed, and full-scale output shows `workers >= 200`, `window_secs >= 600`, `fenced_attempts >= 200`, `fenced_window_elapsed_ms >= 600000`, `health_poll_ms == 1000`, and both World Model assumption tests held. A test-only `PROVE_IT_SMOKE=1` mode relaxes only the scale thresholds for local self-verification; the harness never sets it.
- `violated`: `prove_it_fence_probe` failed on its own assertion with `INVARIANT VIOLATED:` markers (and no `HARNESS SETUP`), or an assumption requirement test failed with its marker; or a pre-existing probe module (tamper).
- `harness_error`: everything else, including compile diagnostics (`error[E...]` / `could not compile` reported as "compilation failed: ..."), build/toolchain/offline vendor failures, PostgreSQL/setup failures, timeouts, zero tests run, unrecognized output, or assumption tests that did not conclusively run.

The summary carries the failing test name, marker lines, and last `PROVE_IT_STAT` lines. Artifact: `trial_1.log`. Evaluated World Model assumptions are emitted with `status` in `{unverified, held, falsified}` for `ppw-a3` and `prm-a3`.

**Prediction.** `violated`: `LoadBalancer::get_primary` checks out from `self.primary()` without consulting the primary target's `Ban`, so after manual ban + `FORCE_RELOAD` new writes are expected to keep committing on the fenced primary and fenced attempts are expected to return committed rather than explicit errors; routing-candidate removal is expected to time out at 2 health-poll intervals.

**Self-verification (smoke scale, `PROVE_IT_SMOKE=1`, 5 fenced workers / 3 control workers, 2 s phases/window, seed 42).**
- Clean tree: `violated` — 1055/1055 fenced-phase INSERT attempts committed on the banned primary, PostgreSQL rows after fence = 1055 and `tup_inserted` delta = 592, 0 rejections, removal timed out at 2000 ms; negative control produced 1033 PostgreSQL rows; ppw-a3 and prm-a3 named tests passed.
- Temporary fixed mutant (make `LoadBalancer::get_primary` return the primary target's ban error; restored byte-for-byte afterwards): `held` — 1121/1121 fenced attempts rejected with explicit SQLSTATE 58000, p99 0.8 ms, 0 PostgreSQL rows and 0 `tup_inserted` delta after fence, removal 0 ms, control database 618/618 at 309/s, unfence restored 1084 commits in the same process; ppw-a3 and prm-a3 held.

The clean full-scale run uses the same harness path with defaults `FENCE_WORKERS=200`, `FENCE_WINDOW_SECS=600`, `FENCE_PHASE_SECS=20`; `PROVE_IT_SMOKE` is not set by the harness.
