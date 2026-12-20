---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a28f09-41fa-7248-ab56-fe0ae95b7f4a
id: 01a294a3-0cb5-7099-9130-43908052ff39
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:b4998b7f7d004a6b2b98497af058db5f92e48311ffe080d081c43eee25c91576
  trial_timeout_seconds: 120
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

**Invariant under test** (requirement `pgdog-abandoned-wal-stream-skips-recovery`,
hypothesis `01a28f09-41fa-7248-ab56-fe0ae95b7f4a`, World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`): when a client
abandons a replication WAL stream (`CopyBoth`), PgDog must classify the
connection as NOT needing session/protocol recovery and check it in
synchronously — closing it immediately, never parking it idle and never
deferring it to a spawned recovery task. A replication pool must enforce
effective `min() == 0` so zero idle walsenders can accumulate, while ordinary
(non-replication) pools must keep their configured minimum (negative oracle —
the replication gate must not over-close).

**Subject.** The `pgdog` crate at repo root (Rust). The package is a binary
crate, so unit tests run via `cargo test -p pgdog --bin pgdog`. SUT seams
inspected pre-registration:

- `pgdog/src/backend/pool/recovery.rs` — `Recovery::new` computes
  `needed = !server.replication_mode() && !server.is_force_close() && (in_transaction || cleanup.needed() || sync_prepared || needs_drain)`;
  `needed == false` makes `recover()` check in **inline/synchronously** (the
  "close immediately" path), while `needed == true` spawns a background
  recovery task via `tokio::spawn` — the exact bug mode this hypothesis
  falsifies (protocol commands on a dirty WAL stream stalling teardown).
- `pgdog/src/backend/pool/inner.rs` — `Inner::min()` returns `0` in
  replication mode; `Inner::maybe_check_in` closes replication connections
  with `DisconnectReason::ReplicationMode` instead of parking them idle;
  `Inner::should_create()` gates maintenance connection planning.
- `pgdog/src/backend/pool/guard.rs` — the real abandonment path:
  `Guard::drop -> cleanup -> Recovery::new(...).recover()`.
- `pgdog/src/backend/server.rs` — the private `replication_mode` /
  `in_transaction` fields (prior invalidation `01a29417` proved direct field
  access from an injected module fails with `error[E0616]`; the harness
  therefore injects a tiny `#[cfg(test)]` setter shim instead of touching
  private fields from probe code).

**Probe design.** `harness/run.sh`:

1. Verifies preconditions and tamper-resistance: the probe module marker
   (`prove_it_abandoned_wal_probe`) and the shim marker
   (`prove_it_make_dirty_replication_for_probe`) must NOT already exist
   anywhere in the SUT before injection — a marker collision emits
   `violated`, never a silent skip (a Fix PR cannot bypass the harness by
   defining colliding names). The replication-mode gate `replication_mode`
   must exist in `recovery.rs` (its removal IS the invariant violation), and
   the spec-named primary test `test_abandoned_wal_stream_skips_recovery`
   must exist (its absence is `violated`, a missing spec symbol).
2. Backs up every touched SUT file and restores all of them via `trap` on
   exit; the injected probe file is always deleted.
3. Warms the test-binary link once (`cargo test -p pgdog --bin pgdog
   --no-run`, retried once). Compiler diagnostics (`error[E...]`) in the SUT
   or injected probe/shim code are classified `infra_error`
   ("compilation failed: ...") — never `violated`; generic
   Cargo/offline/tooling failures without compiler diagnostics or test
   results are also `infra_error`.
4. Injects a temporary test module (`prove_it_abandoned_wal_probe.rs`,
   declared as a top-level `#[cfg(test)] mod` in `recovery.rs` via
   `include!`) plus one `#[cfg(test)]` shim in `server.rs`
   (`prove_it_make_dirty_replication_for_probe` stamping
   `replication_mode = true`, `in_transaction = true`, and
   `TransactionError` state — the worst case for the gate) so the probe
   never touches private fields and never spawns the maintenance loop (no
   real backend connections needed; `pool.lock().online = true` directly).
5. Runs three streamless probe tests (zero external calls — zero-real-GCP
   boundary respected):
   - `prove_it_recovery_gate_skips_replication_connections` — a synthetic
     dirty replication server (in-transaction + error state) is handed
     through `Recovery::new(server, pool, Cleanup::default()).recover()`.
     Asserts `checked_out == 0` immediately after (synchronous check-in; a
     mutant dropping `!server.replication_mode()` takes the `tokio::spawn`
     path, which aborts the test outside a runtime — verified by mutation
     — or leaves the checkout pending), `idle == 0` (never idled),
     `total == 0` (closed via the `ReplicationMode` check-in branch, not
     retained), `out_of_sync == 0` and `errors == 0` (clean close, no
     error-report corruption).
   - `prove_it_replication_pool_enforces_zero_min` — for configured
     `min ∈ {0,1,3,7}` with `replication_mode: true`, asserts effective
     `min() == 0` and `should_create()` plans no new connection (prm-a1
     sizing: zero idle walsenders cannot accumulate).
   - `prove_it_ordinary_pool_keeps_configured_min` — negative oracle: a
     non-replication pool with `min = 3` still honors `min()` and plans a
     connection, so the replication gate does not over-close.
6. Runs the spec-named primary test
   `backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery`
   as a best-effort when a PostgreSQL backend is reachable at
   `127.0.0.1:5432` (that test performs a real
   `CREATE_REPLICATION_SLOT`/`START_REPLICATION` round-trip via
   `test_server()`). Absence of the backend is probed with a TCP check; the
   primary being unrunnable is an environment limitation only — its symbol
   presence is verified statically in step 1 — and the streamless probes
   carry the full verdict on the invariant gate, zero-idle-walsender
   sizing, and the negative oracle. This directly fixes the prior
   calibration invalidation (`01a28f7b`): the primary is no longer a hard
   `held` precondition gated on external infrastructure, while all runtime
   invariant checks are backend-free and deterministic.

**Mutation coverage.** Every unkilled defect from the prior reviews is
covered and mutation-verified against the baseline commit: the `held`
verdict requires the synchronous-gate probe (removing
`!server.replication_mode()` from `Recovery::new` makes the probe panic —
verified: `violated` with "no reactor running" from the spawned-recovery
path), the zero-min probe (kills a mutant removing the `replication_mode`
early-return in `Inner::min()`), the `ReplicationMode` close-branch behavior
in `maybe_check_in` (asserted via `idle == 0 && total == 0` after
check-in), and the negative oracle (kills a mutant that over-closes ordinary
pools). The prior harness defect (`error[E0616]` on the private `Inner.taken`
field) is fixed: the probe no longer touches `Inner::taken` or any private
field; the dirty-replication server is stamped through the injected
`#[cfg(test)]` shim inside `server.rs` itself, where the fields are visible.
Failing runtime assertions or missing spec symbols emit `violated`; zero
executed tests under the filter emit `violated`, never `held`.

**Execution model.** `stochastic` with `violation_trials: 1`,
`violation_min_reproductions: 1`, `fix_min_clean_trials: 3`; the seed is
recorded in the verdict for provenance (the probe logic itself is
deterministic pool bookkeeping).

**Verdict classification.** `held` requires all three probe tests to actually
execute and pass (`test result: ok. <N> passed` with `N >= 3` plus per-test
`... ok` lines, exit code `0`) and, when a backend is reachable, the primary
test to pass too. `violated` is emitted only for failing runtime assertions
(probe or primary), the missing spec-required primary test symbol, or a
pre-injection harness-marker collision. Compiler diagnostics (`error[E...]`)
in the SUT or injected probe/shim code, generic Cargo/offline/tooling
failures, timeouts, and unparseable output are always `infra_error` (never
`violated`). `verdict.json` is emitted via `python3 json.dumps` with the
failing test name and first panic line embedded directly in each trial's
`summary`; all `artifacts`/`observed_affected_paths` entries are normalized
relative paths.