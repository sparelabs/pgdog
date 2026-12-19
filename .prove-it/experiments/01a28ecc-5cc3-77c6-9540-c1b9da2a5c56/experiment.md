---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a28cce-5adf-752a-87d9-3ace18e76a60
id: 01a28ecc-5cc3-77c6-9540-c1b9da2a5c56
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:d02dd483d837530a4d7f86df71c2f7630fa6506f53a3744c5de9a044497ce7b6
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

**Invariant under test.** Requirement `pgdog-abandoned-wal-stream-skips-recovery` plus World Model assumption `prm-a1` of `pgdog-replication-maintenance-model`: when a client abandons a replication WAL stream (`CopyBoth`), PgDog must close the backend connection immediately on check-in without attempting session/protocol recovery, and a replication pool must enforce effective `min() == 0` so no idle walsender can accumulate.

**Subject and seams (inspected pre-registration).** The artifact is the Rust `pgdog` crate. Crucially, `pgdog` has NO library target (`cargo test -p pgdog --lib` fails with `error: no library targets found in package pgdog` — exactly the defect that invalidated experiment `01a28ce8`); all unit tests live in the single binary target, so the harness uses `cargo test -p pgdog --bin pgdog`. Relevant seams:

- `pgdog/src/backend/pool/recovery.rs` — `Recovery::new` computes `needed = !server.replication_mode() && !server.is_force_close() && (server.in_transaction() || cleanup.needed() || server.sync_prepared() || server.needs_drain())`; `needed == false` means `recover()` checks in synchronously inline (the required "close immediately" path), while `needed == true` spawns a background recovery task (the bug mode: protocol recovery commands on a dirty WAL stream).
- `pgdog/src/backend/pool/inner.rs` — `Inner::min()` returns `0` in replication mode; `Inner::maybe_check_in` closes replication connections via `DisconnectReason::ReplicationMode` instead of parking them idle (zero idle walsenders).
- `pgdog/src/backend/pool/guard.rs` — `Guard::drop -> Recovery::new(...).recover()` is the real abandonment path.

**Probe design.** `harness/run.sh` temporarily injects a test module `prove_it_wal_checkin_probe.rs` (declared from `recovery.rs`) plus small `#[cfg(test)]` Server shims (`new_default`, `set_replication_mode`, `set_in_transaction`, `mark_transaction_error`) into `pgdog/src/backend/server.rs`. Injection is tamper-resistant: pristine backups are taken first and always restored via `trap cleanup EXIT`; if either harness marker already exists in a SUT file before injection, the run aborts as a bypass. Four seeded tests run (seed only labels the trial; the invariant itself is deterministic):

1. `prove_it_replication_dirty_connection_checks_in_synchronously` — a dirty (in-transaction, TransactionError) replication connection must classify as NOT needing recovery: after `Recovery::new(...).recover()` returns, the pool shows `checked_out == 0`, `idle == 0`, `total == 0`, `out_of_sync == 0`, `errors == 0` (synchronous inline close; a mutant dropping the `!server.replication_mode()` gate would spawn a recovery task and leave a lingering checkout).
2. `prove_it_replication_pool_enforces_zero_min` — replication pools with configured min in {0,1,3,7} must enforce effective `min() == 0` and `ShouldCreate::No` (prm-a1 sizing half, zero idle walsenders).
3. `prove_it_ordinary_pool_keeps_configured_min` — negative oracle: non-replication pools honor configured min (gate must not over-close).
4. `prove_it_dirty_ordinary_connection_still_recovers` — negative oracle: a dirty ordinary connection still takes the spawned recovery path and eventually checks in without errors/out-of-sync.

All probes use streamless `Server::default()` constructs: no live PostgreSQL, no sockets, zero external calls — the zero-real-GCP boundary is respected.

**Classification.** `CARGO_INCREMENTAL=0 cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1` (incremental off keeps the debug link within the ~3 GB memory budget; plain `--lib` is never used). Exit 0 AND `test result: ok. <N> passed` with `N >= 1` AND all four probes executed → `held`. Runtime assertion failures (or probes that fail to execute) → `violated` with failing test names and first panic lines in `summary`. Compiler diagnostics in injected probe code (`error[E...]`), generic cargo/env/offline errors, timeouts, or unparseable output → `infra_error`. Zero executed tests are never `held`. `verdict.json` is emitted via `python3 json.dumps` and the harness always exits 0 after writing it.
