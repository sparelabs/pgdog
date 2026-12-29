---
affected_paths:
- pgdog/src/backend/pool/guard.rs
- pgdog/src/backend/pool/recovery.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/server.rs
- pgdog/src/net/stream.rs
author_agent: qwen4-author-acp
hypothesis_id: 01a2bf53-5f85-70bb-8725-cd3cdb776346
id: 01a2bf87-402c-752c-963f-fbd390e4077d
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:c5332b15b469bcc4cb7978e3fc4743f56c09b30b75e4864072e8cada0869c0e0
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

**Invariant.** Goal `01a28ccb-a45d-72a6-9c42-a5009bc23bb7` (M5): whatever changes
between `Guard::cleanup` and `PoolInner::maybe_check_in`, an abandoned WAL
connection is closed synchronously, once, with no recovery and no reuse.

**Expected result on the audited tree: `violated`, by interleaving A only.**
`maybe_check_in` tests `is_force_close()`, which includes `io_in_progress`,
before `replication_mode()`. A connection with I/O in progress at check-in is
therefore recorded as `ForceClose`, while the Goal requires
`DisconnectReason::ReplicationMode`. In the author's runs everything else held:
no recovery, no idle retention, no reuse, no double close, no replay difference.
So the finding is about the recorded reason. The Requirement's own text (close
immediately, no recovery) was not seen to fail.

Goal M7 (`01a28ccb-a45d-72a6-9c42-a5029be7908d`) wants the error and force-close
checks to stay before the replication-mode close. Both Goals can hold: the
force-close branch can record `ReplicationMode` for a replication connection
without a change of order. The author's trial fix did this and gave `held`.

**Environment.** The harness starts a private PostgreSQL from the installed
binaries on `127.0.0.1:5432` and removes it at the end. It uses no other network.
If the port is in use, the result is `infra_error`.

**Instrumentation.** For the build only, `run.py` adds a test module, test-only
setters in `server.rs` and `stream.rs`, and hook calls at four points: on entry to
`Guard::cleanup`, right before the `needed` snapshot, right after it, and right
before the pool lock is taken for check-in. A further call counts entries to
`Recovery::cleanup_internal`. Sources are restored on exit. If the harness's names
already exist in the sources, the result is `violated`; if a hook anchor is
missing, it is `infra_error`.

**What "concurrent" means here.** The dropping thread owns the connection, so no
other thread can change `io_in_progress`, the force-close state or the stream
state in this window. The hooks make those changes on the dropping thread. Changes
of the shared pool (drain, pause, move to another pool, credential rotation) are
made by a second OS thread, which a barrier releases at the chosen point; the
dropping thread waits for it to finish. This gives a fixed order, not a free race.

**Each run** opens a real replication connection and a `CopyBoth` stream on a new
pool (`max = 1`), drops the guard, and checks the result before any other task can
run (current-thread runtime).

**Fixed interleavings: 23, each run 3 times.**

- A (5): no change; I/O on before the snapshot; I/O on after it; on before and off
  after; and a real 64 MiB `CopyData` send that is cancelled after one poll, with
  no injected change.
- B (6): stream drained before the snapshot, after it, and before check-in; a real
  drain (`CopyDone`, read up to `ReadyForQuery`, then drop); pool drain by the
  second thread before and after the snapshot.
- C (4): force-close before the snapshot, after it, before check-in, and set then
  cleared. Another client waits for the pool's only connection in each of these.
- D (8): on entry, an open transaction plus dirty state, an error, force-close plus
  pool drain, pause, and pool move; pool move after the snapshot and before
  check-in; credential rotation before check-in.

**Random interleavings: 200 per trial.** Each has its own seed, derived from
`PROVE_IT_TRIAL_SEED` and logged. The seed alone selects 0-2 connection changes at
each point and either one pool change, a waiting client, or neither. All 200 are
then replayed from their seeds. A trial has 469 runs (23 x 3 + 200 x 2).

**Oracle, for every run:**

- `needed` is false and `cleanup_internal` never ran;
- `checked_out` is 0 right after the drop and at the end, over both pools;
- no connection is idle, and a waiting client gets a different backend;
- PgDog logs exactly one close, and the backend leaves `pg_stat_activity` in 5 s;
- the drop does not panic;
- the record (snapshot, counters, close reason, state at the four points) is equal
  in every repeat and replay. Process ids and times are not part of the record.

The close reason must be `ReplicationMode` in interleavings A only, because only A
names it in the Goal. For the others it is recorded and compared between repeats.

**Control.** An ordinary connection with an unread response must be seen to go to
recovery once and then become idle. If not, the result is `infra_error`.

**Trials and verdict.** One harness run builds once and does 3 trials with seeds
derived from `PROVE_IT_TRIAL_SEED`. Each also runs the repository's
`test_abandoned_wal_stream_skips_recovery`.

- `held`: both tests ran and passed, and the printed counts are 23, 3, 200 distinct
  seeds, 200 replays and 469 runs, with 0 recoveries, idle retentions and
  differences.
- `violated`: a test failed on its own invariant assertion. After more than 40
  violations the random part stops early, and the summary gives the real counts.
- `infra_error`: everything else, including compile errors and timeouts.

Assumption `prm-a1` is reported separately, from recovery and idle retention only,
so a wrong close reason alone does not falsify it.

**Checks by the author (outside this harness, on copies under `/tmp`).** The clean
tree gave `violated` for three A interleavings. With the trial fix it gave `held`.
With the trial fix plus one fault, each of five faults gave `violated`: replication
gate removed from `needed`; replication-mode close removed; recovery decided again
after the snapshot; check-in skipped for force-closed connections; panic in
check-in while the pool drains.
