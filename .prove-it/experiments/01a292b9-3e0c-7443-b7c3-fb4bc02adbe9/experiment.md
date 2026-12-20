---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a28dd6-ef2b-774c-b6bf-bf113af5db90
id: 01a292b9-3e0c-7443-b7c3-fb4bc02adbe9
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:cc7dcb8719f20097870d654aad646f363988edbabe8e8da339631ec6cefb62ec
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

**Invariant under test.** Requirement `pgdog-abandoned-wal-stream-skips-recovery` plus World Model assumption `prm-a1` of `pgdog-replication-maintenance-model` (pin `rev-1`): when a client abandons a replication WAL stream (`CopyBoth`), PgDog must close the backend connection immediately at check-in without attempting session/protocol recovery against the server, and replication pools must enforce effective `min() == 0` so zero idle walsenders can accumulate.

**Subject and seams (inspected pre-registration at the current artifact commit).** The artifact is the Rust `pgdog` workspace (single binary target). Four facts drive the harness design; each was verified by direct inspection and by running the scratch harness at this commit:

1. `pgdog` has NO library target (`cargo test -p pgdog --lib` fails with `error: no library targets found in package pgdog` — the defect that invalidated experiment `01a28ce8`); all unit tests live in the single binary target, so the harness uses `cargo test -p pgdog --bin pgdog`.
2. `pgdog/src/backend/pool/recovery.rs` is a FILE module, so a bare file-sibling `mod prove_it_wal_checkin_probe;` resolves to `pool/recovery/prove_it_wal_checkin_probe.rs` and fails with `error[E0583]` (the defect that invalidated experiment `01a28ecc`). The harness declares the probe with an explicit `#[path = "prove_it_wal_checkin_probe.rs"]` attribute and creates the probe FILE before injecting the declaration.
3. The prior calibration failure of experiment `01a28dfc` ("cargo build failed, tooling/environment, no compiler diagnostics") was a build-budget/tooling defect: the harness builds with `CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=1` and classifies non-diagnostic cargo/env failures (including timeout/OOM rc 124/137) strictly as `infra_error`, never `violated` — observed scratch build completes cleanly within the budget.
4. The primary requirement test `pgdog/src/backend/pool/recovery.rs::test_abandoned_wal_stream_skips_recovery` exists at this commit and exercises a live local backend via `test_server()`; the harness probes instead use streamless `Server::default()` constructs injected through `cfg(test)` shims, so no live PostgreSQL, no sockets, and zero external calls are needed — the zero-real-GCP boundary is respected by construction.

Relevant seams:

- `pgdog/src/backend/pool/recovery.rs` — `Recovery::new` computes `needed = !server.replication_mode() && !server.is_force_close() && (server.in_transaction() || cleanup.needed() || server.sync_prepared() || server.needs_drain())`; `needed == false` means `recover()` checks in synchronously inline (the required "close immediately" path), while `needed == true` spawns a background recovery task (the bug mode: protocol recovery commands on a dirty WAL stream stall teardown).
- `pgdog/src/backend/pool/inner.rs` — `Inner::min()` returns `0` in replication mode; `Inner::maybe_check_in` closes replication connections via `DisconnectReason::ReplicationMode` instead of parking them idle (zero idle walsenders).
- `pgdog/src/backend/pool/guard.rs` — `Guard::drop -> Recovery::new(...).recover()` is the real abandonment path.

**Probe design.** `harness/run.sh` temporarily injects three cfg(test)-only shim groups and one probe module, all restored via `trap cleanup EXIT` from pristine backups:

- `pgdog/src/backend/server.rs` (inside its existing `#[cfg(test)] mod test`): `Server::prove_it_shim_server()` (streamless `Server::default()`), `set_replication_mode`, `set_in_transaction`.
- `pgdog/src/backend/pool/inner.rs` (inside its `mod test`): `Inner::prove_it_track_checkout` (mirrors `Inner::take`'s tracking, needed because `Inner::taken` is private to sibling modules) and `Inner::prove_it_mutate`.
- `pgdog/src/backend/pool/prove_it_wal_checkin_probe.rs`: the probe tests, declared from `recovery.rs` via `#[path]`.

Injection is tamper-resistant: if any harness marker (`prove_it_wal_checkin_probe`, `prove_it_probe_shim`) already exists in a SUT file, or the probe file already exists, before injection, the run aborts with `outcome: "violated"` (bypass detection) — the harness NEVER skips injection on an existing marker.

Four probes run (seed only labels the trial; the invariant itself is deterministic):

1. `prove_it_replication_dirty_connection_checks_in_synchronously` — a dirty (in-transaction) replication connection must classify as NOT needing recovery: after `Recovery::new(...).recover()` returns, the pool shows `checked_out == 0`, `idle == 0`, `total == 0`, `out_of_sync == 0`, `errors == 0` (synchronous inline close; a mutant dropping the `!server.replication_mode()` gate would spawn a recovery task and leave a lingering checkout).
2. `prove_it_replication_pool_enforces_zero_min` — replication pools with configured min in {0,1,3,7} and maintenance ON must enforce effective `min() == 0` and `ShouldCreate::No` (prm-a1 sizing half, zero idle walsenders).
3. `prove_it_ordinary_pool_keeps_configured_min` — negative oracle: non-replication pools honor configured min (gate must not over-close).
4. `prove_it_ordinary_connection_still_parks_idle` — negative oracle: a clean ordinary check-in is still parked idle for reuse (the replication close branch must not starve ordinary pools).

**Classification.** `CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=1 cargo test -p pgdog --bin pgdog prove_it_ -- --test-threads=1`. Exit 0 AND `test result: ok. <N> passed` with `N >= 1` AND all four named probes executed → `held`. Runtime assertion failures, or probes that fail to execute (0 tests ran is never `held`) → `violated` with failing test names and first panic lines in `summary`. Compiler diagnostics in injected probe code (`error[E...]`), generic cargo/env/offline errors (including OOM/timeout without diagnostics), or unparseable output → `infra_error`. `verdict.json` is emitted via `python3 json.dumps` and the harness always exits 0 after writing it.

**Calibration evidence (re-verified at this commit).** Scratch runs against the current artifact:

- Baseline: 4/4 probes executed and passed → `outcome: held`; workspace restored cleanly by trap (no `prove_it` residue in any SUT file, probe file removed).
- Mutant 1 (preflight): `Recovery::new` gate `!server.replication_mode()` removed → harness emits `violated` naming the missing gate in `pgdog/src/backend/pool/recovery.rs`.
- Mutant 2 (runtime): `Inner::maybe_check_in` replication-close branch removed (gate intact) → `prove_it_replication_dirty_connection_checks_in_synchronously` fails at runtime with "a replication connection must never be parked idle" → `violated` with the failing test name and first panic line in `summary`; the other three probes still pass, confirming the probe discriminates precisely.

The harness self-classifies the three historical harness defects correctly: `--lib` (no library target) → infra_error; bare-sibling `mod` E0583 → infra_error; pre-existing marker → violated (bypass).
