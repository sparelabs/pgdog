---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a28cce-5adf-752a-87d9-3ace18e76a60
id: 01a28eec-c7ef-7638-a64c-70d192f689b4
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:e43baad5650b0d9907d61264167674e2e7a903b3edf716def58160ae73c960d9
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

**Invariant under test.** Requirement `pgdog-abandoned-wal-stream-skips-recovery` plus World Model assumption `prm-a1` of `pgdog-replication-maintenance-model`: when a client abandons a replication WAL stream (`CopyBoth`), PgDog must close the backend connection immediately on check-in without attempting session/protocol recovery, and a replication pool must enforce effective `min() == 0` so no idle walsender can accumulate.

**Subject and seams (inspected pre-registration at commit 52eec479).** The artifact is the Rust `pgdog` crate, a single binary target with NO library target — `cargo test -p pgdog --lib` fails with `error: no library targets found in package pgdog` (the exact defect that invalidated experiment `01a28ce8`), so the harness exclusively uses `cargo test -p pgdog --bin pgdog`. The prior invalidation of `01a28ecc` was `error[E0583] file not found for module prove_it_wal_checkin_probe`: because `recovery.rs` is a file (not `recovery/mod.rs`), the injected `mod prove_it_wal_checkin_probe;` resolves to `recovery/prove_it_wal_checkin_probe.rs`; this design injects the probe at exactly `pgdog/src/backend/pool/recovery/prove_it_wal_checkin_probe.rs` (directory created first, removed by the exit trap). Relevant seams:

- `pgdog/src/backend/pool/recovery.rs` — `Recovery::new` computes `needed = !server.replication_mode() && !server.is_force_close() && (server.in_transaction() || cleanup.needed() || server.sync_prepared() || server.needs_drain())`; `needed == false` means `recover()` checks in synchronously inline (the required "close immediately" path), while `needed == true` spawns a background recovery task (the bug mode: protocol recovery commands on a dirty WAL stream).
- `pgdog/src/backend/pool/inner.rs` — `Inner::min()` returns `0` in replication mode; `Inner::maybe_check_in` closes replication connections via `DisconnectReason::ReplicationMode` instead of parking them idle (zero idle walsenders); `Inner::should_create` planning gated on `min()`.
- `pgdog/src/backend/pool/guard.rs` — `Guard::drop -> Recovery::new(...).recover()` is the real abandonment path.

**Probe design.** `harness/run.sh` injects the probe module `prove_it_wal_checkin_probe.rs` (declared from `recovery.rs`), a `#[cfg(test)]` shim `impl Server` in `pgdog/src/backend/server.rs` (streamless `Server::default()` constructors, `replication_mode`/`in_transaction` setters, `TransactionError` state marker, loopback stream attach), and a `prove_it_taken_take` checkout-registration helper in `inner.rs` (private `Inner::taken` field is only reachable from module-tree code). Injection is tamper-resistant: pristine backups are taken first and always restored via `trap cleanup EXIT`; if any harness marker (`mod prove_it_wal_checkin_probe;`, `prove_it_probe_shim`) already exists in a SUT file before injection, the run aborts as a bypass — injection is NEVER skipped on a grep hit. Four seeded tests run (seed only labels the trial; the invariant itself is deterministic):

1. `prove_it_replication_dirty_connection_checks_in_synchronously` — a dirty (in-transaction + `TransactionError`) replication connection must classify as NOT needing recovery: after `Recovery::new(...).recover()` returns, the pool shows `checked_out == 0`, `idle == 0`, `out_of_sync == 0`, `errors == 0`, `force_close == 0` (synchronous inline close; a mutant dropping the `!server.replication_mode()` gate spawns a recovery task and leaves a lingering checkout).
2. `prove_it_replication_pool_enforces_zero_min` — replication pools with configured min in {0,1,3,7} enforce effective `min() == 0` and `ShouldCreate::No` (prm-a1 sizing half, zero idle walsenders).
3. `prove_it_ordinary_pool_keeps_configured_min` — negative oracle: a non-replication pool with maintenance on honors its configured min and plans a new connection (gate must not over-close), while the same configuration under replication mode does not.
4. `prove_it_dirty_ordinary_connection_still_recovers` — negative oracle on a multi-thread runtime with a loopback-only in-process mock backend: a dirty ordinary connection takes the spawned recovery path, rolls back, and checks back in with `checked_out == 0`, `out_of_sync == 0`, `errors == 0` (normal protocol recovery must not be broken). All probes use streamless or loopback mock constructs only: no live PostgreSQL, no external calls — the zero-real-GCP boundary is respected.

**Classification.** `CARGO_INCREMENTAL=0 cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1` (incremental off keeps the debug link inside the ~2 GB memory budget — an incremental debug link is OOM-killed with SIGKILL in this environment; `--lib` is never used). Exit 0 AND `test result: ok. <N> passed` with `N >= 1` AND all four named probe tests present in the log as `ok` → `held`. Runtime assertion failures of executed probes, or probes that fail to execute at all → `violated`, with failing test names and first panic lines in `summary`. Compiler diagnostics in injected probe code (`error[E...]`), generic cargo/env/offline errors, timeouts (rc 124/137), or unparseable output → `infra_error`; a catch-all on exit 0 with an unparseable result line is `infra_error`, never `violated`. Zero executed tests are never `held`. `verdict.json` is emitted via `python3 json.dumps` and the harness always exits 0 after writing it.

**Falsification.** The hypothesis (that the pinned-baseline check-in seam enforces the abandoned-WAL invariant under `prm-a1`) is falsified when any trial yields `violated`: a dirty replication connection deferred to background recovery, an idle/out-of-sync/errored walsender after check-in, replication pools retaining a nonzero effective min, or ordinary recovery over-closed. Fix confirmation requires `fix_min_clean_trials: 3` consecutive `held` trials at distinct seeds.