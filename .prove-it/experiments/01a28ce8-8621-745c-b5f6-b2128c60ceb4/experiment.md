---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a28cce-5adf-752a-87d9-3ace18e76a60
id: 01a28ce8-8621-745c-b5f6-b2128c60ceb4
preregistration:
  execution_model: seeded_simulation
  fidelity_rules: []
  holdout_fix_seeds: 3
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  simulation_seeds: 1
  spec_sha256: sha256:67ee17052526673d80ab7bd92731f9d51ac97e576d798e74a4c1901b9ed6ac7c
  trial_timeout_seconds: 600
  violation_min_reproductions: 1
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

**Invariant under test.** Requirement `pgdog-abandoned-wal-stream-skips-recovery`
(and World Model assumption `prm-a1` of `pgdog-replication-maintenance-model`):
when a client abandons a replication WAL stream (`CopyBoth`), PgDog must close
the backend connection immediately on check-in *without* attempting session/
protocol recovery, and a replication pool must enforce effective `min() == 0`
so no idle walsender can accumulate.

**Subject.** The artifact at repo root (`pgdog` crate, Rust, `cargo test -p
pgdog --lib`). Relevant SUT seams inspected pre-registration:

- `pgdog/src/backend/pool/recovery.rs` — `Recovery::new` computes
  `needed = !server.replication_mode() && !server.is_force_close() && (...)`;
  `needed == false` means `recover()` checks in **synchronously inline**
  (the "close immediately" path), while `needed == true` spawns a background
  recovery task (the bug mode: recovery commands on a dirty WAL stream).
- `pgdog/src/backend/pool/inner.rs` — `Inner::min()` returns `0` in
  replication mode (zero idle walsenders); `Inner::maybe_check_in` closes
  replication connections with `DisconnectReason::ReplicationMode` instead of
  parking them in the idle list.
- `pgdog/src/backend/pool/guard.rs` — `Guard::drop -> cleanup ->
  Recovery::new(...).recover()` is the real abandonment path.

**Probe design.** `harness/run.sh` injects a temporary test module
(`prove_it_abandoned_wal_probe.rs`, declared from `recovery.rs`'s `#[cfg(test)]`
mod and restored via `trap` on exit; injection is refused if the module or
shim already exists, so a Fix PR cannot bypass the harness) plus two tiny
streamless-server shims in `server.rs`'s test-only `impl Server` block. Three
probe tests then run:

1. `prove_it_recovery_gate_skips_replication_connections` — drives the real
   gate: a replication server with `in_transaction = true` and a dirty
   `TransactionError` state is registered as checked out, then
   `Recovery::new(server, pool, Cleanup::default()).recover()` runs. Asserts
   `checked_out == 0` immediately after (synchronous check-in; a mutant that
   drops `!server.replication_mode()` from the gate spawns a recovery task
   and leaves the checkout pending), `idle == 0` (never idled),
   `out_of_sync == 0` and `errors == 0` (clean close, no error-report
   corruption).
2. `prove_it_replication_pool_enforces_zero_min` — for configured
   `min ∈ {0,1,3,7}` with `replication_mode: true`, asserts effective
   `min() == 0` and `should_create() == ShouldCreate::No` (prm-a1: zero idle
   walsenders cannot accumulate).
3. `prove_it_ordinary_pool_keeps_configured_min` — negative oracle: a
   non-replication pool with `min = 3` still honors `min()` and plans
   connections, so the replication gate does not over-close.

**Environment.** Streamless `Server::default()` connections are used, so the
probes exercise the pure pool/recovery logic with **no live PostgreSQL
backend and zero external calls** (zero real GCP boundary). The harness runs
`cargo test -p pgdog --lib prove_it_ -- --test-threads=1`, requires ≥1 probe
test actually executed and passed (`test result: ok. <N> passed` with N ≥ 1),
and classifies: runtime assertion failure ⇒ `violated`; compiler errors
(`error[E...]`) in probe/shim code, Cargo/offline/tooling failures, timeouts,
or unparseable output ⇒ `infra_error` (never `violated`).

**Execution model.** `seeded_simulation` with `simulation_seeds: 1` (the
invariant is deterministic pool bookkeeping; the seed is recorded in the
verdict for provenance) and `holdout_fix_seeds: 3` for fix verification.
`violation_min_reproductions: 1`.

**Verdict.** `held` when all probes pass; `violated` when a probe assertion
fails (bug triggered: recovery ran / connection idled / min() non-zero on a
replication pool); `infra_error` for any harness, toolchain, or environment
failure. `verdict.json` is emitted via `python3 json.dumps`.
