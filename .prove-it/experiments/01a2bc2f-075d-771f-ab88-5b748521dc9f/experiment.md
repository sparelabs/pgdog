---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a2bc0d-d9c5-7057-af0c-12638145b08e
id: 01a2bc2f-075d-771f-ab88-5b748521dc9f
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:bec492c3a49274cbbf413a86f03389f28615bc7484f16a46211c52cf91e79948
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

**Invariant under test** — requirement `pgdog-abandoned-wal-stream-skips-recovery`
and Goal `01a28db0-f67f-77aa-b513-d2e41294fd55` (M2), plus World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`: after a client
abandons a replication WAL stream (`CopyBoth`), PgDog must check the backend
in synchronously (`pool.state().checked_out == 0` at the very next synchronous
statement after guard drop, with zero intervening awaits), close it without
any session/protocol recovery round-trip, take `Recovery::needed == false`
onto the synchronous check-in path (not a spawned recover/rollback/resync
task), repeat 20x plus 50 consecutive runs across varied tokio worker counts
with zero leaks/flakes/drift, and reach backend socket close with p95 teardown
<= 250 ms against the local PostgreSQL backend. The replication pool must also
enforce effective `min() == 0` and open/retain zero idle walsenders.

**Environment (local-only, zero external network).** The harness first checks
whether `127.0.0.1:5432` is an already-usable PostgreSQL (`pgdog`/`pgdog`
database). If not, it starts an ephemeral local PostgreSQL from discovered
`initdb`/`pg_ctl` binaries in a temporary directory on `127.0.0.1:5432` with
`wal_level=logical`, `max_replication_slots=120`, `max_wal_senders=120`,
creates user/database `pgdog`, and stops/removes the cluster on exit. All
traffic stays on loopback; no GCP or external services are used.

**SUT injection and tamper resistance.** `harness/run.sh` invokes
`harness/run.py`. The harness checks that the probe module marker
`prove_it_m2_wal_probe` and probe file do not already exist in the SUT before
injection (pre-existing marker/module => `violated` tamper guard), checks that
the spec-named primary test function
`test_abandoned_wal_stream_skips_recovery` exists in
`pgdog/src/backend/pool/recovery.rs` (missing => `violated`), backs up
`recovery.rs`, appends a `#[cfg(test)] mod prove_it_m2_wal_probe` declaration
that `include!`s the temporary probe file `prove_it_m2_wal_probe.rs`, and
restores the original file and removes the probe in both Python `finally` and
shell `trap` handlers. It then runs
`cargo test -p pgdog --bin pgdog --no-run` (timeout 420 s). Compiler
diagnostics are classified as `infra_error` (`compilation failed: ...`),
never `violated`.

**Three seeded trials.** Per-trial seed is derived as
`(PROVE_IT_TRIAL_SEED % 2^32) * 1_000_003 + trial` (plain bounded `u64`) and
is passed into the test commands as `PROVE_IT_TRIAL_SEED`; the injected probe
reads it to build deterministic publication/slot identifiers. Each trial runs:

1. **Spec primary test** via
   `cargo test -p pgdog --bin pgdog -- backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery --exact --test-threads=1 --nocapture`.
   It performs a real `CREATE_REPLICATION_SLOT` / `START_REPLICATION` round
   trip on the local PostgreSQL backend, reads the `'W'` CopyBoth response,
   drops the guard, captures `checked_out` at the next statement, and asserts
   it is 0. `held` requires exit 0, a `test result: ok. <N> passed` line with
   `N >= 1`, and the named test's `... ok` line; a runtime assertion failure is
   `violated`.

2. **Injected probe suite** via
   `cargo test -p pgdog --bin pgdog -- prove_it_m2_ --test-threads=1 --nocapture`
   (all seven tests executed in one process, sequentially). The injected test
   code drives the real SUT against the local PostgreSQL backend through an
   in-process Tokio loopback TCP wire-capture proxy whose probe `Address`
   disables TLS. The proxy parses client->server PostgreSQL v3 messages until
   it sees the `Q` message containing `START_REPLICATION`, records every raw
   byte from PgDog to PostgreSQL on that connection after the `START_REPLICATION`
   query, and records the instant the PgDog backend socket closes (client EOF
   at the proxy). Each abandonment cycle: checks out a guard from a
   `replication_mode: true`, `connection_recovery: Recover`, `max: 1, min: 0`
   pool; runs `CREATE_REPLICATION_SLOT ... TEMPORARY LOGICAL pgoutput`; sends
   `START_REPLICATION SLOT ... LOGICAL 0/0 (...)`; reads and asserts `'W'`
   and `needs_drain()`; records the drop instant; drops the guard; **as the
   very next synchronous statement, with no intervening await**, reads
   `pool.state().checked_out` and asserts it is 0; awaits proxy observation of
   socket close; and asserts:
   - post-abandon wire bytes on the abandoned backend are either empty or
     exactly the single PostgreSQL `Terminate` message
     `X\0\0\0\4` — any `Sync`, `Query` (`ROLLBACK`, `RESET`, `DISCARD ALL`,
     slot/publication cleanup), parse/bind/execute, CopyData, etc. fails with
     `INVARIANT VIOLATED: ...`;
   - `checked_out == 0`, `idle == 0`, `total == 0`, `re_synced == 0`,
     `force_close == 0`, `out_of_sync == 0`, `errors == 0` after teardown;
   - state tuples do not drift between iterations.

   The seven probe tests are:
   - `prove_it_m2_prm_a1_min_zero_no_idle_walsender`: replication pools with
     configured `min` in `{0,1,3,7}` have effective `min() == 0`, and a
     launched replication pool with configured `min: 1` retains `total == 0`,
     `idle == 0` after 1200 ms (multiple 333 ms maintenance ticks) — zero idle
     walsenders (World Model `prm-a1`).
   - `prove_it_m2_needed_predicate_false_for_abandoned_wal`: creates a real
     replication server via `test_replication_server`, opens a logical slot,
     sends `START_REPLICATION`, reads `'W'`, marks the connection dirty
     (`mark_dirty(true)`), constructs `Cleanup::all()` (needed == true), then
     builds `Recovery::new(Box::new(server), pool, cleanup)` and asserts the
     `needed` predicate is `false`, proving the synchronous check-in path is
     selected instead of background recover/rollback/resync. Prints
     `M2_PREDICATE needed=false replication_mode=true needs_drain=true cleanup_needed=true`.
   - `prove_it_m2_cycle_20x`: default single-threaded Tokio runtime; repeats
     the abandon cycle 20 times sequentially in one process. Because a spawned
     background task cannot run between `drop(guard)` and the next synchronous
     statement in this runtime, `checked_out == 0` proves statement ordering,
     not a race. Prints 20 `M2_ITERATION` lines and a batch marker with count,
     zero-violation counts and teardown p95/max; asserts p95 <= 250 ms.
   - `prove_it_m2_runs_w1` (13 runs, `worker_threads=1`),
     `prove_it_m2_runs_w2` (13 runs, `worker_threads=2`),
     `prove_it_m2_runs_w4` (12 runs, `worker_threads=4`),
     `prove_it_m2_runs_w8` (12 runs, `worker_threads=8`): 50 total consecutive
     abandon cycles across varied multi-thread Tokio worker counts with the
     same immediate assertion, wire capture, pool-state and p95 <= 250 ms
     checks; each prints its `M2_ITERATION` lines and an `M2_BATCH` marker.
     The cycle wall-clock is measured from guard drop to the proxy observing
     the PgDog backend socket close; p95 is the nearest-rank 95th percentile
     of each batch's samples, and each batch asserts p95 <= 250 ms.

**Held/violated/infra classification.** `held` for a trial requires BOTH: the
primary command exits 0 with `test result: ok. <N> passed` (`N >= 1`) and the
named primary test line, AND the probe command exits 0 with
`test result: ok. <N> passed; 0 failed` where all seven named probe tests
printed their header and passed, `M2_PREDICATE` and `M2_PRM_A1` markers are
present, the printed batch counts are exactly `cycle20=20`, varied-worker
batches sum to 50 with worker counts `{1,2,4,8}`, 70 total `M2_ITERATION`
lines were printed, every batch reports `checked_out_zero == count`,
`post_violations=0`, `drift_violations=0`, and `p95_ms <= 250.0`. `violated`
is emitted only for a runtime assertion marked `INVARIANT VIOLATED: ...` in
the probe (or the primary test's own assertion panic), for the tamper guard,
or for the missing spec-required primary test symbol. Compiler diagnostics
(`error[E...]` / `error: could not compile`), timeouts, zero executed tests
(`0 passed` / no test result line), environment/PostgreSQL failures, missing
markers, or any unrecognized output are always `infra_error` — never
`violated` and never `held`. `verdict.json` is written via Python
`json.dumps` on every exit path, with normalized relative artifact paths,
plain decimal `u64` seeds, failing seed list, and `evaluated_assumptions`
entry for `prm-a1` (`held`/`falsified`/`unverified` with mandatory `status`).
