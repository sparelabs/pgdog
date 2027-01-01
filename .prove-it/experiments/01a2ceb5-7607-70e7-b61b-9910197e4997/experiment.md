---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/guard.rs
author_agent: author-acp
hypothesis_id: 01a2cea9-4ea6-73c3-8cb7-1e5704315ea9
id: 01a2ceb5-7607-70e7-b61b-9910197e4997
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:883664fc7d7752381cda929d1d5b55b4c0977d227e0a26c16e8fecfcaa637379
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

## Hypothesis under test

From requirement `pgdog-dropped-waiter-checks-in-server` and World Model assumption `ppw-a1`: when a waiter is dropped or cancelled after a queued or an immediate hand-off has given it a server, that server goes back to the pool. Racing client disconnects against pool wakeups must never permanently reduce pool capacity. The experiment tries to falsify this.

## Methodology

`harness/run.sh` does these steps:

1. **Pre-checks.** It fails with `violated` if the probe's module marker `prove_it_capacity_stress_probe_01a2ceb0` already exists in `pgdog/src/backend/pool/waiting.rs`, which would mean tampering. It also fails with `violated` if `impl Drop for Waiting` is missing. It then backs up `waiting.rs` and appends `harness/probe.rs` to it as a `#[cfg(test)]` child module, so the probe can use the private `Waiting` / `Pool::lock` APIs. A `trap EXIT` always restores the file.
2. **Run the one probe test.** It runs only `prove_it_racing_drops_preserve_pool_capacity` with `timeout 780 cargo test --offline -p pgdog --bin pgdog -- --exact backend::pool::waiting::prove_it_capacity_stress_probe_01a2ceb0::prove_it_racing_drops_preserve_pool_capacity --nocapture`. This is a tokio multi-thread runtime with 4 workers. `PROVE_IT_TRIAL_SEED` (reduced mod 2^64) is exported and read by the test, which uses it to seed a SplitMix64 PRNG, so the same seed repeats the same schedule.
3. **Pool setup.** The pool has `max = 4` and `min = 0`, no maintenance task, and is online. It is seeded with 4 in-process mock `Server::default()` connections, so `created = 4`.
   - **Baseline:** the test checks out 4 servers through `Waiting::new` + `wait()`, each with a 500 ms timeout, and records `baseline_capacity`.
4. **200 iterations** (the Goal requires N ≥ 100; the count is printed as `PROVE_IT_ITERATIONS` and the harness checks it is ≥ 100). Each iteration has two phases:
   - **Phase A: seeded single-task interleaving**, 20–39 random steps. The steps are:
     - create an unpolled `Waiting`: an immediate hand-off if an idle server exists, otherwise queued;
     - create and poll a wait future once: it is either received, or left pending in the queue;
     - release a holder `Guard`, which hands the server to the next queued waiter;
     - drop a random pending waiter, either the unpolled `Waiting` or the polled future;
     - re-poll a pending waiter.

     After every step it checks `created == active + idle + closed`, where `active = checked_out()`, `idle = idle()`, and `closed = errors + force_close + out_of_sync`. Teardown releases holders and drops waiters in random interleaved order, checking conservation after each action.
   - **Phase B: real multi-threaded race.** The test takes all 4 servers. It spawns 2–9 waiter tasks, each doing `Waiting::new` + `wait()` under a random 1–300 µs `timeout`, holding the server for a few yields if it gets one. It spawns 4 releaser tasks that drop the held guards after random yields, and it `abort()`s a random half of the waiter tasks while the wakeups are in flight.
   - **End-of-phase checks** (after A and after B):
     - conservation holds;
     - `checked_out() == 0` with no live holders, so no orphaned server slot;
     - `waiting.len() == 0`, so no orphaned waiter;
     - usable capacity (`active + idle`) is ≥ the previous iteration's value and ≥ `baseline_capacity`, with `closed == 0`, so capacity never decreases.
5. **Final check.** After the run, the test checks out `max` servers again. It requires exactly `baseline_capacity` successes and 0 idle left, then repeats the end-of-phase checks.

Counters for queued/pending drops and immediate-hand-off drops are printed so it is visible that both paths were exercised.

## Oracle / classification

- **held:** all of the following:
  - cargo exit code 0;
  - `test result: ok. 1 passed`;
  - the named test line is present;
  - `PROVE_IT_ITERATIONS` ≥ 100.
- **violated:** the test panicked with a message starting `INVARIANT VIOLATED: ...` (conservation, orphaned server slot, orphaned waiter, or capacity decreased/reduced) and cargo reports `test result: FAILED. 0 passed; 1 failed`. The pre-check tamper/Drop-impl failures above also give `violated`.
- **harness_error:** compile errors (`error[E...]` / `could not compile`, reported as `compilation failed: ...`), timeout, toolchain/offline errors, any other panic, and unrecognized output.

`verdict.json` is always written, by a python `json.dumps` call from the EXIT trap, and the script exits 0. The trial log is saved as `trial_1.log`.

## Self-verification (done in-session)

- **Clean tree:** `held` for seeds 42 and 18446744073709551615, with iterations=200, baseline=final capacity=4, about 1.3–1.5k pending drops and about 900 immediate-hand-off drops.
- **Broken tree:** `Waiting::reclaim` was changed to `mem::forget` the reclaimed server instead of `pool.checkin(server)`, with the file restored afterwards. The result was `violated` with `INVARIANT VIOLATED: orphaned server slot: 4 server(s) still checked out with no live holder at end of iter 1 phase A-end`.
