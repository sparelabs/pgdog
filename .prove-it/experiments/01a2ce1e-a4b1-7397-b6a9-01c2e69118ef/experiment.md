---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/guard.rs
author_agent: author-acp
hypothesis_id: 01a2ce0e-9e05-74ad-aab6-80e722719201
id: 01a2ce1e-a4b1-7397-b6a9-01c2e69118ef
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:016bd94c0f56643d03ec86ccecc94064165c17b07d846280f3dedc27b1800aea
  trial_timeout_seconds: 1800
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

## Hypothesis under test

Falsify M1.2 / world-model assumption `ppw-a1`. The claim: every backend server assigned to a waiter that is
then cancelled or dropped (after a queued or an immediate hand-off) is checked back in. The pool must conserve
`created == active + idle + closed` and `|Taken| == active`, and the leak counter must be 0.

## Methodology (what `harness/run.sh` actually does)

1. **Tamper check and injection.** If `pgdog/src/backend/pool/prove_it_m12_probe.rs` exists, or `mod.rs` already
   mentions `prove_it_m12_probe`, the trial is `violated`. Otherwise the harness copies `harness/probe.rs` to
   that path and appends `#[cfg(test)] mod prove_it_m12_probe;` to `pool/mod.rs`. Both files are restored on
   exit: Python `finally` plus a shell `trap EXIT` that restores from a `/tmp` backup.
2. **Build:** `cargo test --offline -p pgdog --bin pgdog --no-run`, with a 1200 s limit. A non-zero exit is
   `infra_error` ("compilation failed: ...").
3. **Primary requirement test, 20 consecutive runs:** `cargo test ... -- backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server --exact`,
   each with a 90 s limit. A run passes only with rc 0 and `test result: ok. 1 passed`. A run is `violated` only
   when all of these hold:
   - rc is 101;
   - the output has `test result: FAILED. 0 passed; 1 failed`;
   - the test is named in the `failures:` list;
   - the panic is an assertion at `waiting.rs`.

   Any other result is `infra_error`.
4. **Randomized conservation oracle:** `prove_it_m12_conservation_1000_trials` runs 1000 trials. The seed is
   `PROVE_IT_TRIAL_SEED`, derived as `(host % 2^32) * 1000003 + 1` and fed to a splitmix64 PRNG inside the test.
   - **Setup:** each trial uses a mock `Pool` with `max` in 1..4 and 1..max in-process `Server::default()`
     backends, so no TCP and no Postgres are involved.
   - **Operations:** 5–34 random operations, each one of:
     - occupy: a `Waiting::new` + `wait()` future, polled once;
     - release: drop a `Guard`;
     - cancel: drop a pending wait future, which may already hold an assigned server;
     - poll a pending future.
   - **Check after every operation (read-only, under the pool lock):** `active` = guards held + pending waiters
     no longer in the queue (assigned but not received). The test asserts:
     - `created == active + idle + closed`, with closed required to be 0 for mock servers;
     - `checked_out (|Taken|) == active`.
   - **At quiescence:** all pending futures are dropped and all guards released. The test then asserts
     `taken == 0`, `waiting == 0` and `idle == created`.
   - **Reporting:** a failure prints `INVARIANT VIOLATED: conservation ... drift=.. leak_counter=..`. The test
     prints `PROVE_IT_ORACLE trials=N ops=.. cancels_after_assign=.. failures=F`. `held` needs N >= 1000 and
     F == 0.
5. **max=1 dropped-future scenario, 100 runs** (`prove_it_m12_max1_drop_100_runs`):
   - Setup per run: a holder occupies the single slot, a waiter is queued and polled, and the holder is dropped,
     so the server is handed to the waiter. The setup asserts `checked_out==1, waiting==0`.
   - The wait future and then `Waiting` are dropped. The test requires `checked_out==0 && idle==1`; otherwise it
     prints `INVARIANT VIOLATED: max1 ...`.
   - `held` needs `PROVE_IT_MAX1 runs=100 ok=100`.
6. **Records:** `records.jsonl` holds JSON lines with a monotonic `seq`, the pinned commit sha
   (`e51f3d6c...`, or `PROVE_IT_COMMIT_SHA` when set), the image digest `sha256:4a209ff5...`, a UTC timestamp,
   and per-step pass/fail and counts. Each cargo invocation also writes a log artifact.

A probe failure without its `INVARIANT VIOLATED` marker, a timeout, or unrecognized output is `infra_error`.
Zero executed tests is never `held`.

## Oracle / outcomes

- `held`: steps 3–5 all pass with the required counts (20/20, 1000 trials with 0 drift, 100/100).
- `violated`: the primary test fails on its own assertion, or a probe fails with its `INVARIANT VIOLATED`
  marker, or the tamper check fires.
- `infra_error`: anything else.

## Calibration (run in-session)

- **Clean tree** (seed 12345): `held`. Results: 20/20 primary runs; 1000 trials with 19282 operations, 2711 of
  them cancels after assignment, drift 0; 100/100 max=1 runs. Takes about 40 s on a warm build.
- **Negative control:** in `Waiting::reclaim`, `pool.checkin(server)` was replaced with
  `std::mem::forget(server)` (check-in removed).
  - The harness gave `violated`: the primary test failed its assertion at `waiting.rs:174`.
  - Run directly, the oracle reported 931/1000 failing trials with `leak_counter=1`, and the max=1 probe failed
    on run 0 with `checked_out=1 idle=0`.

## Limits

- The observation is done by the harness's probe through existing pool internals (`checked_out()`, `idle()`,
  `waiting`). It does not check whether a production observation API or leak counter exists in
  `inner.rs`/`pool_impl.rs`.
- The egress audit is covered only by the isolated VM network topology; the harness keeps no egress log of its
  own.
