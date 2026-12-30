---
id: 01a28f7b-b9df-76e2-a098-f1dc675182e3
type: experiment
hypothesis_id: 01a28f09-41fa-7248-ab56-fe0ae95b7f4a
author_agent: qwen4-author-acp
tier: fast
promoted_regression: false
tags: []
affected_paths: []
runner: cloud-hypervisor
preregistration:
  mode: invariant
  execution_model: stochastic
  violation_min_reproductions: 1
  violation_trials: 1
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  oracle_pattern: assertion
  max_infra_error_trials: 0
  trial_timeout_seconds: 300
  fidelity_rules: []
  runner_template_digest: null
  spec_sha256: sha256:fee2b95d3ca6728f90fe91792e61f1e242c5befcfd9c9fd3905d5fe729a3b1f4
runner_config:
  kind: cloud-hypervisor
  entrypoint: harness/run.sh
  vm_count: 1
  nested_virt: false
  network_topology: isolated
  power_cut_enabled: false
subject:
  subject_kind: artifact
  model_pin: null
---

## Methodology

**Invariant under test** (requirement `pgdog-abandoned-wal-stream-skips-recovery`,
hypothesis `01a28f09-41fa-7248-ab56-fe0ae95b7f4a`, World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`): when a client
abandons a replication WAL stream (`CopyBoth`), PgDog must classify the
connection as not needing session/protocol recovery and check it in
synchronously — closing it immediately, never parking it idle and never
deferring it to a spawned recovery task. A replication pool must enforce
effective `min() == 0` so zero idle walsenders can accumulate, while ordinary
(non-replication) pools must keep their configured minimum (negative oracle —
the replication gate must not over-close).

**Subject.** The `pgdog` crate at repo root (Rust, edition 2024). The package
is a binary crate, so unit tests run via `cargo test -p pgdog --bin pgdog`.
SUT seams inspected pre-registration:

- `pgdog/src/backend/pool/recovery.rs` — `Recovery::new` computes
  `needed = !server.replication_mode() && !server.is_force_close() && (in_transaction || cleanup.needed() || sync_prepared || needs_drain)`;
  `needed == false` makes `recover()` check in **inline/synchronously** (the
  "close immediately" path), while `needed == true` spawns a background
  recovery task — the exact bug mode this hypothesis falsifies (protocol
  commands on a dirty WAL stream stalling teardown).
- `pgdog/src/backend/pool/inner.rs` — `Inner::min()` returns `0` in
  replication mode; `Inner::maybe_check_in` closes replication connections
  with `DisconnectReason::ReplicationMode` instead of parking them idle;
  `Inner::should_create()` gates maintenance connection planning.
- `pgdog/src/backend/pool/taken.rs` / `guard.rs` — the real abandonment path:
  `Guard::drop -> cleanup -> Recovery::new(...).recover()`.

**Probe design.** `harness/run.sh`:

1. Verifies preconditions and tamper-resistance: the probe module marker
   (`prove_it_abandoned_wal_probe`) and three `#[cfg(test)]` shim markers
   must NOT already exist anywhere in the SUT before injection (a Fix PR
   defining colliding names cannot bypass the harness); the replication-mode
   gate `!server.replication_mode()` must exist in `recovery.rs`; the
   spec-named primary test `test_abandoned_wal_stream_skips_recovery` must
   exist (its absence is `violated`, a missing spec symbol).
2. Backs up every touched SUT file and restores all of them via `trap` on
   exit (never skips injection on a grep hit).
3. Warms the test-binary link once (`cargo test -p pgdog --bin pgdog
   --no-run`, retried once — the sandbox's ~3 GB RAM OOM-kills the memory-
   hungry pgdog link under default settings; the 8 GB fast runner image with
   warm build per `.prove-it/config.yaml` will not hit this).
4. Injects a temporary test module (`prove_it_abandoned_wal_probe.rs`,
   declared from `recovery.rs`'s `#[cfg(test)] mod test` via `include!`) plus
   three tiny `#[cfg(test)]` shims (`server.rs::prove_it_make_dirty_
   replication_for_probe`, `inner.rs::prove_it_track_checkout_for_probe`,
   `pool_impl.rs::prove_it_set_online_for_probe`) so the probe never touches
   private fields and never spawns the maintenance loop (no real backend
   connections needed).
5. Runs three streamless probe tests (zero external calls — zero-real-GCP
   boundary respected):
   - `prove_it_recovery_gate_skips_replication_connections` — a synthetic
     replication server stamped dirty (`in_transaction = true`,
     `TransactionError` state — worst case for the gate) is registered as
     checked out, then `Recovery::new(server, pool, Cleanup::default()).recover()`
     runs. Asserts `checked_out == 0` immediately after (synchronous
     check-in; a mutant dropping `!server.replication_mode()` spawns a
     recovery task and leaves the checkout pending), `idle == 0` (never
     idled), `total == 0` (closed, not retained), `out_of_sync == 0` and
     `errors == 0` (clean close, no error-report corruption).
   - `prove_it_replication_pool_enforces_zero_min` — for configured
     `min ∈ {0,1,3,7}` with `replication_mode: true`, asserts effective
     `min() == 0` and `should_create() == ShouldCreate::No` (prm-a1 sizing:
     zero idle walsenders cannot accumulate).
   - `prove_it_ordinary_pool_keeps_configured_min` — negative oracle: a
     non-replication pool with `min = 3` still honors `min()` and plans
     connections, so the replication gate does not over-close.
6. Runs the spec-named primary test
   `backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery`
   when (and only when) a PostgreSQL backend is reachable at
   `127.0.0.1:5432` — that test performs a real
   `CREATE_REPLICATION_SLOT`/`START_REPLICATION` round-trip via
   `test_server()`. Absence of the backend is probed with a TCP check; the
   primary then being unrunnable is classified `infra_error` (environment
   limitation, never a `held`/`violated` signal on the primary), while the
   streamless probes still give the full verdict on the invariant gate,
   zero-idle-walsender sizing, and the negative oracle.

**Execution model.** `stochastic` with `violation_trials: 1`,
`violation_min_reproductions: 1`, `fix_min_clean_trials: 3`; the seed is
recorded in the verdict for provenance (the probe logic itself is
deterministic pool bookkeeping).

**Verdict classification.** `held` requires the primary test to pass (when a
backend exists) AND all three probe tests to actually execute and pass
(`test result: ok. <N> passed` with `N >= 1` plus per-test `... ok` lines,
exit code `0`) — zero executed tests are never `held`. `violated` is emitted
only for failing runtime assertions (probe or primary) or the missing
spec-required primary test. Compiler diagnostics (`error[E...]`) in the SUT
or injected probe/shim code, generic Cargo/offline/tooling failures,
timeouts, and unparseable output are always `infra_error` (never
`violated`); the same applies when the primary cannot run without a
PostgreSQL backend. `verdict.json` is emitted via `python3 json.dumps` with
the failing test name and first panic line embedded directly in each trial's
`summary`; all `artifacts`/`observed_affected_paths` entries are normalized
relative paths.