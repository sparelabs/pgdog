---
id: 01a28efe-44bf-71f1-898b-6e850cebc6ac
type: experiment
hypothesis_id: 01a28eee-fbad-7691-bb64-629f0f2d1c0f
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
  spec_sha256: sha256:43a3d2de6f5c9fb1d32876e76dd8b3ddb02616c0cfe4631cc84ba86b4c76bd31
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

**Invariant under test.** Requirement `pgdog-abandoned-wal-stream-skips-recovery` plus World Model assumption `prm-a1` of `pgdog-replication-maintenance-model`: when a client abandons a replication WAL stream (`CopyBoth`), PgDog must close the backend connection immediately on check-in without attempting session/protocol recovery, and replication pools must enforce effective `min() == 0` so zero idle walsenders can accumulate.

**Subject and seams (inspected pre-registration at commit `8d0ebddb`).** The artifact is the Rust `pgdog` workspace. Two facts drive the harness design:

1. `pgdog` has NO library target (`cargo test -p pgdog --lib` fails with `error: no library targets found in package pgdog` — the defect that invalidated experiment `01a28ce8`); all unit tests live in the single binary target, so the harness uses `cargo test -p pgdog --bin pgdog`.
2. `pgdog/src/backend/pool/recovery.rs` is a FILE module, so a file-sibling `mod prove_it_wal_checkin_probe;` resolves to `pool/recovery/prove_it_wal_checkin_probe.rs` and fails with `error[E0583]` (the defect that invalidated experiment `01a28ecc`). The harness therefore declares the probe with an explicit `#[path = "prove_it_wal_checkin_probe.rs"]` attribute and creates the probe FILE before injecting the declaration.

Relevant seams:

- `pgdog/src/backend/pool/recovery.rs` — `Recovery::new` computes `needed = !server.replication_mode() && !server.is_force_close() && (server.in_transaction() || cleanup.needed() || server.sync_prepared() || server.needs_drain())`; `needed == false` means `recover()` checks in synchronously inline (the required "close immediately" path), while `needed == true` spawns a background recovery task (the bug mode: protocol recovery commands on a dirty WAL stream).
- `pgdog/src/backend/pool/inner.rs` — `Inner::min()` returns `0` in replication mode; `Inner::maybe_check_in` closes replication connections via `DisconnectReason::ReplicationMode` instead of parking them idle (zero idle walsenders).
- `pgdog/src/backend/pool/guard.rs` — `Guard::drop -> Recovery::new(...).recover()` is the real abandonment path.

**Probe design.** `harness/run.sh` temporarily injects four cfg(test)-only shims and one probe module, all restored via `trap cleanup EXIT` from pristine backups:

- `pgdog/src/backend/server.rs` (inside its existing `#[cfg(test)] mod test`): `Server::prove_it_shim_server()` (streamless `Server::default()`), `set_replication_mode`, `set_in_transaction`.
- `pgdog/src/backend/pool/inner.rs` (inside its `mod test`): `Inner::prove_it_track_checkout` (mirrors `Inner::take`'s tracking, needed because `Inner::taken` is private to sibling modules) and `Inner::prove_it_mutate`.
- `pgdog/src/backend/pool/prove_it_wal_checkin_probe.rs`: the probe tests, declared from `recovery.rs` via `#[path]`.

Injection is tamper-resistant: if any harness marker (`prove_it_wal_checkin_probe`, `prove_it_probe_shim`) already exists in a SUT file, or the probe file already exists, before injection, the run aborts with `outcome: "violated"` (bypass detection) — the harness NEVER skips injection on an existing marker. This addresses the static-audit invalidation of experiment `01a28eec-c7ef`.

Four probes run (seed only labels the trial; the invariant itself is deterministic):

1. `prove_it_replication_dirty_connection_checks_in_synchronously` — a dirty (in-transaction) replication connection must classify as NOT needing recovery: after `Recovery::new(...).recover()` returns, the pool shows `checked_out == 0`, `idle == 0`, `total == 0`, `out_of_sync == 0`, `errors == 0` (synchronous inline close; a mutant dropping the `!server.replication_mode()` gate would spawn a recovery task and leave a lingering checkout).
2. `prove_it_replication_pool_enforces_zero_min` — replication pools with configured min in {0,1,3,7} and maintenance ON must enforce effective `min() == 0` and `ShouldCreate::No` (prm-a1 sizing half, zero idle walsenders).
3. `prove_it_ordinary_pool_keeps_configured_min` — negative oracle: non-replication pools honor configured min (gate must not over-close).
4. `prove_it_ordinary_connection_still_parks_idle` — negative oracle: a clean ordinary check-in is still parked idle for reuse (the replication close branch must not starve ordinary pools).

All probes use streamless `Server::default()` constructs: no live PostgreSQL, no sockets, zero external calls — the zero-real-GCP boundary is respected.

**Classification.** `CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=1 cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1` (incremental off and single job keep the debug link within the ~3 GB memory budget observed during calibration; `--lib` is never used). Exit 0 AND `test result: ok. <N> passed` with `N >= 1` AND all four named probes executed → `held`. Runtime assertion failures, or probes that fail to execute (0 tests ran is never `held`) → `violated` with failing test names and first panic lines in `summary`. Compiler diagnostics in injected probe code (`error[E...]`), generic cargo/env/offline errors (including OOM SIGKILL without diagnostics), timeouts, or unparseable output → `infra_error`. `verdict.json` is emitted via `python3 json.dumps` and the harness always exits 0 after writing it.

**Calibration evidence.** Calibrated against the current artifact at commit `8d0ebddb`: 4/4 probes executed and passed (`outcome: held`), workspace restored cleanly by trap, and the harness was iterated until it self-classified the three historical harness defects correctly (`--lib` → infra_error; `#[path]` E0583 → infra_error; pre-existing marker → violated).
