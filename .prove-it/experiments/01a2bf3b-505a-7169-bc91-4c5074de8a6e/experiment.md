---
affected_paths:
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/recovery.rs
- pgdog/src/backend/pool/guard.rs
- pgdog/src/backend/pool/state.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/mod.rs
- pgdog/src/backend/server.rs
author_agent: qwen4-author-acp
hypothesis_id: 01a2bf2e-0eee-7441-a337-0b2c7de75a30
id: 01a2bf3b-505a-7169-bc91-4c5074de8a6e
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:40fb29a7f4caff8c085a401ad8d53fba12b1ab8848fc672bf9095c3ead06f1a1
  trial_timeout_seconds: 900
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

**Invariant under test.** Goal `01a28db0-f67f-77aa-b513-d2e698769ac7`
(M4, "Zero idle walsenders"), hypothesis `01a2bf2e-0eee-7441-a337-0b2c7de75a30`,
requirement `pgdog-abandoned-wal-stream-skips-recovery` (plus its sibling
requirements `pgdog-replication-pool-no-idle-walsender` and
`pgdog-replication-mode-no-minimum`), and World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`: in replication mode
`Inner::min()` returns `0`, every checked-in replication connection is closed
through the `DisconnectReason::ReplicationMode` branch instead of returning to
the idle list, and abandoned WAL streams do not cause recovery or lingering
walsenders.

**Environment (local-only, zero external network/GCP).** The harness starts its
own ephemeral PostgreSQL from the locally installed `initdb`/`pg_ctl` binaries
in a temporary directory on `127.0.0.1:5432` with `wal_level=logical`,
`max_wal_senders=50`, `max_replication_slots=50`, creates user and database
`pgdog`, and stops/removes the cluster on exit. If port 5432 is already in use
the result is `infra_error`. Every walsender observed in this cluster therefore
belongs to the test, and the probe additionally filters by
`application_name = 'PgDog'`.

**SUT injection and tamper resistance.** `harness/run.sh` invokes
`harness/run.py`. Before injection, `run.py` verifies that the probe module
marker `prove_it_m4_churn_probe` and file
`pgdog/src/backend/pool/prove_it_m4_churn_probe.rs` do not already exist
(pre-existing marker/module or file => `violated` tamper guard), and that the
required SUT symbols exist: `Inner::min()`, `PoolInner::maybe_check_in`,
`DisconnectReason::ReplicationMode` in `pgdog/src/backend/pool/inner.rs`, and
the three spec-named primary tests
`test_abandoned_wal_stream_skips_recovery` (in `recovery.rs`),
`test_replication_pool_keeps_no_idle_walsender` (in `pool/test/mod.rs`), and
`test_replication_mode_keeps_no_minimum` (in `inner.rs`); any missing symbol is
reported as `violated` from this pre-build check, never as a compile error. It
backs up `pgdog/src/backend/pool/{mod,inner,recovery}.rs`, adds the probe module
file, appends `#[cfg(test)] mod prove_it_m4_churn_probe;` to `pool/mod.rs`, and
restores all modified files and removes the probe in both Python `finally` and
shell `trap ... EXIT` handlers. It then builds the repository's single binary
test target with `cargo test -p pgdog --bin pgdog --no-run` (there is no library
target; the probe is compiled into the running `pgdog` test binary). Compiler
diagnostics in the build are classified as `infra_error`
(`compilation failed: ...`), never `violated`.

**Seed and observation points.** Per-trial seed is
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + trial` (a plain bounded `u64`),
exported as `PROVE_IT_TRIAL_SEED` to every test process. The probe reads it to
choose the number of sequential abandoned `CopyBoth` streams (20 to 30), the
configured minimum (1 to 4), and how long each stream stays open before
abandonment (0 to 30 ms). Each trial runs the tests below one at a time by exact
name on a current-thread Tokio runtime. Quiescent observation points are: before
each stream checkout, immediately after each guard drop (before any asynchronous
recovery task can run), after a 450 ms settle (longer than the pool's 333 ms
maintenance tick), and 10 final quiescence samples 10 ms apart. At every
quiescent observation point the probe asserts `idle_walsenders == 0` (idle
replication-mode entries in the pool's idle list), `pg_walsenders == 0`
(backend `pg_stat_activity` rows with `backend_type = 'walsender'` and
`application_name = 'PgDog'`), `pool.state().checked_out == 0`, `idle_list == 0`,
and `min() == 0`; these values are printed in each per-cycle `M4_OBS` line, the
test summaries, and the final quiescence line. During an open stream, the probe
checks the active backend walsender row is visible in `pg_stat_activity` as a
positive control.

**Tests run per trial.**

1. `prove_it_m4_min_is_zero` — asserts `Inner::min() == 0` through the
   pool-state probe in the running binary for all 15 combinations of configured
   minimum 1..=5, role (`Primary`, `Replica`, `Auto`) and role-specific minimums
   while the pool's configured `min` remains non-zero. Control: the same 15
   configurations without replication mode return the exact configured non-zero
   role-specific minimum. Prints `M4_MIN checks=15 controls=15`.
2. `prove_it_m4_checkin_contract` — checks in a reusable replication connection
   (`can_check_in() == true`) and an abandoned WAL-stream connection
   (`needs_drain()`), and requires both to be logged closed with
   `DisconnectReason::ReplicationMode` and `reason=in replication mode`, with
   `idle_walsenders == 0`, `checked_out == 0`, `idle_list == 0`, zero check-ins
   returning to idle, and the backend walsender row gone from
   `pg_stat_activity`. Control: an ordinary non-replication pool returns the
   same reusable state to idle. Prints `M4_CONTRACT ...`.
3. `prove_it_m4_churn_cycles` — runs `N` seeded sequential abandoned `CopyBoth`
   streams (N in 20..=30) on one replication-mode pool configured with a
   non-zero minimum. Each cycle checks out a connection, opens a temporary
   logical slot, sends `START_REPLICATION`, reads the CopyBoth `'W'` response,
   verifies the active backend is a `PgDog` walsender in `pg_stat_activity`,
   waits a seeded 0..=30 ms, and drops the guard to abandon the stream. Every
   cycle asserts the quiescent invariants at the observation points above, waits
   for the backend pid to leave `pg_stat_activity` within 5 s, and requires the
   trace log to show exactly one opened connection per cycle,
   `connect_count == cycle` from the pool connection-open counter, and every
   connection closed with `DisconnectReason::ReplicationMode` (count of
   replications check-ins returning to idle is 0). Each cycle prints
   `M4_OBS ...`; the test ends with `M4_QUIESCENCE samples=10 ...` and
   `M4_CHURN cycles=N abandoned_copyboth=N clients=N opens=N connect_count=N
   fresh_walsenders_per_client=1.00 idle_walsenders=0 ... closed_replication_mode=N
   pg_walsenders=0 ...`, making the fresh-walsender-per-client churn (one fresh
   walsender per client, zero idle retained) explicit.
4. `prove_it_m4_model_cases` — replays the `prm-a1` inputs
   (`configured_min_pool_size`, `abandoned_wal_stream`) of every JSON case in
   `.prove-it/models/pgdog-replication-maintenance-model/cases/visible`
   (falling back to an embedded copy of
   `adversarial-new-cmd-bypass-and-idle-walsender` if the directory is absent;
   the chosen source is recorded in the summary). For each case it asserts
   `min() == 0`, 0 pre-opened walsenders before any client, no recovery after
   abandoning the stream, zero idle list/walsenders at quiescence, backend
   close with `DisconnectReason::ReplicationMode`, and 0 walsenders in
   `pg_stat_activity`. Prints `M4_CASE ...` per case and `M4_CASES ran=<n>`.
5. The repository's own tests `test_abandoned_wal_stream_skips_recovery`,
   `test_replication_pool_keeps_no_idle_walsender`, and
   `test_replication_mode_keeps_no_minimum`.

**Mutation detection.** If all three trials hold, the harness builds PgDog once
more with four environment-switchable faults injected into the SUT sources
(`min`: `min()` returns the configured minimum; `retain`: replication check-in
puts the connection in the idle set; `order`: `can_check_in()` idle reuse is
decided before the replication-mode close; `recovery`: abandoned WAL check-in
always runs recovery). With all faults off this build must pass the selected
model case and `prove_it_m4_checkin_contract`. Then each of five runs must fail
with the expected assertion marker: `retain` on the model case, `min` on the
model case, `recovery` on the model case, `retain` on
`prove_it_m4_churn_cycles`, and `order` on `prove_it_m4_checkin_contract`. A
surviving fault makes the result `infra_error`, because the probe then proves
nothing. This runs once with the seed of trial 1.

**Held/violated/infra classification.** `held` requires exit code 0, a
`test result: ok. <N> passed;` line with `N >= 1` for every named test, all
expected markers/counts above (including `checks=15 controls=15`, 20..=50
`M4_OBS` cycles with `idle_walsenders=0 checked_out=0 idle_list=0
pg_walsenders=0`, 10 quiescence samples, matching opens/closes and
`fresh_walsenders_per_client=1.00`), and all five mutation runs failing with the
expected assertion marker. `violated` is emitted only for a runtime assertion
marked `INVARIANT VIOLATED: ...` (or a repository test's own invariant
assertion), the tamper guard, or a missing required symbol/test. Compile errors
(`error[E...]` / `could not compile`), generic cargo/toolchain failures,
timeouts, zero executed tests, PostgreSQL setup failures, failed controls, and
any unrecognized output are `infra_error` — never `violated` and never `held`.

**Assumption report.** `verdict.json` reports `evaluated_assumptions` for
`prm-a1` with mandatory `status`: `held` (all trials held and all five mutation
runs killed the faults), `falsified` (a trial assertion failed, with the
triggering observation as evidence), or `unverified` (infra_error), plus the
trial summary as evidence.

## Limits

- The model's evaluator (`runtime/eval.py`) is absent from the repository and
  is not invoked. Visible case files have no expected output; the harness
  replays only their `prm-a1` inputs (`configured_min_pool_size`,
  `abandoned_wal_stream`) against PgDog itself; maintenance-mode, command and
  EPIPE inputs belong to `prm-a2`/`prm-a3` and are not replayed.
- Pools are driven through PgDog's internal API and the injected probe in the
  compiled `pgdog` test binary, not by a client over the wire.
- The churn streams are abandoned after START_REPLICATION carries no row
  changes; bytes sent after the drop and recovery wire traffic are not
  captured. The LSN monitor is disabled in the churn/contract/model-case pools
  (`lsn_check_delay = MAX_DURATION`) so connection counts are attributable to
  client checkouts only.
