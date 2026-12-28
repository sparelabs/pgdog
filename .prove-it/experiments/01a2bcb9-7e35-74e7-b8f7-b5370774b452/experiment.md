---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a2bc70-bd99-7637-ade9-864f5301341f
id: 01a2bcb9-7e35-74e7-b8f7-b5370774b452
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:6acccc2082ff75922d98203948c2b9077be3b0864b1cf01f87302463700ee7f7
  trial_timeout_seconds: 600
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

**Invariant under test** (Goal `01a28db0-f67f-77aa-b513-d2e5609c8be4` M3,
requirement `pgdog-abandoned-wal-stream-skips-recovery`, hypothesis
`01a2bc70-bd99-7637-ade9-864f5301341f`, World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`): `Recovery::new`
must skip protocol recovery narrowly for replication-mode connections, not
disable recovery globally.

**Subject and seams (inspected pre-registration).** The artifact is the Rust
`pgdog` crate (single binary test target; tests run with
`cargo test -p pgdog --bin pgdog`). The gate under test is
`pgdog/src/backend/pool/recovery.rs::Recovery::new`, which computes `needed`
from `server.replication_mode()`, `server.is_force_close()`, and the four
triggers `in_transaction()`, `cleanup.needed()`, `sync_prepared()`, and
`needs_drain()`. `needed == false` selects the synchronous check-in/close path;
`needed == true` spawns the cleanup/recovery task
(`Recovery::cleanup_internal`: resynchronize, rollback, cleanup queries,
prepared-statement resync).

**SUT injection and tamper resistance.** `harness/run.sh` invokes
`harness/run.py`. Before injection the harness requires that the probe module
marker `prove_it_m3_matrix_probe` and probe file do not already exist in the
SUT (pre-existing marker/module => `violated` tamper guard), and that the
spec-named primary test function `test_abandoned_wal_stream_skips_recovery`
exists in `pgdog/src/backend/pool/recovery.rs` (missing => `violated`). It
backs up `recovery.rs`, appends a `#[cfg(test)] mod prove_it_m3_matrix_probe`
that `include!`s the temporary probe file
`pgdog/src/backend/pool/prove_it_m3_matrix_probe.rs`, and restores the
original file and removes the probe in both Python `finally` and shell
`trap ... EXIT` handlers. It builds the test binary with
`cargo test -p pgdog --bin pgdog --no-run` (timeout 420 s); compiler
diagnostics (`error[E...]` / `error: could not compile`) are classified as
`infra_error` (`compilation failed: ...`), never `violated`.

**Mock backend.** The injected probe starts an in-process loopback TCP mock
PostgreSQL backend per test. It performs the startup handshake
(`AuthenticationOk`, `BackendKeyData`, `ReadyForQuery('I')`), parses and
records every frontend protocol message, answers simple queries with
`CommandComplete` + `ReadyForQuery` (BEGIN => status `T`; PREPARE => tag
`PREPARE`; ROLLBACK/cleanup/SELECT => status `I`), answers extended-protocol
messages enough for cleanup, answers `START_REPLICATION` with a CopyBoth
`W` response (optionally followed by a server->client `ReadyForQuery` to set
`in_transaction`/`needs_drain` states without any client statement), and
records all client->server messages received after the `W` response. All
traffic is loopback; no external network or GCP is used.

**Four probe tests per trial (run sequentially with `--test-threads=1`):**

1. `prove_it_m3_recovery_needed_matrix_replication_true` — for all 16
   combinations of `{in_transaction, cleanup.needed(), sync_prepared(),
   needs_drain()} ∈ {true,false}^4` on a `replication_mode == true` server
   (constructed through `Server::connect` with `ServerOptions::new_replication`
   and driven into each state via the mock backend), asserts the trigger flags
   match the requested combination and `Recovery::new(...).needed == false`.
   Prints `M3_REPL_MATRIX combos=16 needed_false=16 replication_true=true`.
2. `prove_it_m3_non_replication_negative_control` — for all 16 combinations
   on a `replication_mode == false` server, asserts `needed == true` for every
   combo with any of the four triggers true (15/16) and `needed == false` for
   the all-false combo; for each triggered combo calls `Recovery::recover()`
   and asserts the mock recorded the expected recovery wire traffic:
   `ROLLBACK` for all 8 `in_transaction` combos, a cleanup SQL query
   (`DISCARD ALL` / `RESET ALL` / `SET SESSION AUTHORIZATION` /
   `pg_advisory_unlock_all` / `DEALLOCATE ALL`) for all 8 `cleanup.needed()`
   combos, a `SELECT ... pg_prepared_statements` recovery query for all 8
   `sync_prepared` combos, and extended-protocol `Sync` (`'S'`) for all 8
   `needs_drain` combos, plus at least one recovery message for every
   triggered combo. Prints
   `M3_NEG_MATRIX combos=16 triggered=15 needed_true=15 needed_false=1
   rollback_cases=8 cleanup_cases=8 sync_cases=8 prepared_cases=8`.
3. `prove_it_m3_force_close_matrix` — for all 16 trigger combinations on a
   non-replication server with `server.force_close()` called (so
   `is_force_close() == true`), asserts `Recovery::new(...).needed == false`.
   Prints `M3_FORCE_CLOSE_MATRIX combos=16 needed_false=16 force_close=true`.
4. `prove_it_m3_mock_zero_post_w_across_matrix` — for all 16 combinations on
   a replication-mode server, sends `START_REPLICATION` to the mock backend,
   reads and asserts the `'W'` CopyBoth response (and for `needs_drain ==
   false` the server->client ReadyForQuery), asserts the requested trigger
   flags and `needed == false`, calls `recovery.recover()`, waits for the
   connection to close, and asserts the mock recorded zero post-`'W'`
   client->server protocol statements (only at most one `Terminate` `'X'` per
   connection is permitted; any `Q`/`P`/`B`/`D`/`E`/`S`/`H`/other message
   after `W` fails). Prints
   `M3_MOCK_POST_W combos=16 w_observed=16 post_w_statements=0
   post_w_terminate=<n>`.

**Regression gate (per trial).** The harness starts (or reuses) a local
ephemeral PostgreSQL on `127.0.0.1:5432` with `wal_level=logical` and runs
`cargo test -p pgdog --bin pgdog -- backend::pool::recovery::test::
--test-threads=1 --nocapture` (timeout 120 s). `held` requires exit 0, a
`test result: ok. <N> passed` line with `N >= 6`, and all six existing tests
in the touched `recovery` module passing, explicitly including the spec
primary test `test_abandoned_wal_stream_skips_recovery` against real
PostgreSQL. This fast trial executes the full touched-module regression gate;
the entire workspace unit suite and all integration language suites are not
executed inside this trial harness.

**Three seeded trials.** The harness runs three trials. Per-trial seed is
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + trial` (plain decimal `u64`)
and is passed to both test commands as `PROVE_IT_TRIAL_SEED`; the probe reads
it for slot identifiers and prints `M3_SEED seed=<seed>`. A trial is `held`
only when the probe command exits 0 with `test result: ok. 4 passed; 0 failed`
and all four named probe tests executed/passed with the exact markers above,
AND the regression command exits 0 with all six named recovery tests passing.
`violated` is emitted only for a runtime assertion marked
`INVARIANT VIOLATED: ...` in a probe test, the primary test's own assertion
failure, the tamper guard, or the missing spec-required primary test symbol.
Compiler diagnostics, timeouts, zero executed tests, PostgreSQL/environment
failures, missing markers, or any unrecognized output are always
`infra_error` — never `violated` and never `held`. `verdict.json` is written
via Python `json.dumps` on every path with normalized relative artifact paths,
plain decimal `u64` seeds, failing seed list, and an `evaluated_assumptions`
entry for `prm-a1` carrying mandatory `status` `held`/`falsified`/`unverified`.
