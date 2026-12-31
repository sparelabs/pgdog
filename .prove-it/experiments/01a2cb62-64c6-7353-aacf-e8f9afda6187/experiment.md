---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/guard.rs
- pgdog/src/backend/pool/state.rs
- pgdog/src/backend/pool/mod.rs
author_agent: author-acp
hypothesis_id: 01a2c961-ff49-73da-a897-31cdd86525ab
id: 01a2cb62-64c6-7353-aacf-e8f9afda6187
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:1f92d4f7749d40bfc3e8e7fc089b4fa1fc63fbb1e163188fd85e3aff68f8eeb9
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

## Methodology

**Invariant under test** (World Model `pgdog-pool-waiter-checkin-model`,
assumption `ppw-a1`, requirement `pgdog-dropped-waiter-checks-in-server`):
on the rebased baseline, `pgdog/src/backend/pool/waiting.rs` must return a
server handed to a waiter that is then dropped (queued hand-off or immediate
hand-off) with zero leaked pool slots, and the Goal's pool slot-conservation
predicate `created == active + idle + closed` must be measurable around each
scenario and non-vacuous.

**Subject and build.** Rust workspace at the repo root. The harness builds the
`pgdog` binary test target with `cargo test -p pgdog --bin pgdog --no-run
--offline --message-format=json-render-diagnostics` (`CARGO_INCREMENTAL=0`,
`CARGO_BUILD_JOBS=4`, `CARGO_NET_OFFLINE=true`). SUT paths exercised:
`pgdog/src/backend/pool/waiting.rs` (`Waiting::drop`, `Waiting::new`,
`Waiting::wait`, `Waiting::reclaim`), `pool/inner.rs` (`Inner::put`,
`Inner::take`, `Inner::add_waiter`, `Inner::maybe_check_in`,
`total/idle/checked_out`), `pool/pool_impl.rs` (`Pool::checkin`,
`Pool::state`), `pool/guard.rs` (`Guard::drop`), `pool/state.rs`
(`State::get`), and `pool/mod.rs` (temporary probe module declaration). All
servers are in-process `Server::default()` mocks on `Address::new_test()`;
no PostgreSQL, registry, or external cloud endpoint is contacted.

**Tamper resistance and restoration.** Before injection the harness requires
that the probe module/marker `prove_it_conservation_probe` is absent from
`pgdog/src/backend/pool/mod.rs` and that the probe file does not already
exist (otherwise `outcome: "violated"`). It separately checks before compiling
that both named primary test functions
`test_dropped_waiter_after_hand_off_checks_in_server` and
`test_dropped_waiter_after_immediate_hand_off_checks_in_server` exist in
`waiting.rs` (missing symbol => `outcome: "violated"`, never a compile
error). It backs up `mod.rs` and `waiting.rs`, appends
`#[cfg(test)] mod prove_it_conservation_probe;` to `mod.rs`, and copies
`harness/probe_test.rs` into place. Pristine files are restored in Python
`finally` and shell `trap ... EXIT` handlers on every exit path.

**Seeding.** `PROVE_IT_TRIAL_SEED` is read by `harness/run.py`. Trial `i`
(`i = 1..3`) uses the bounded integer seed
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + i`, passed to every test process
as `PROVE_IT_TRIAL_SEED`. The injected oracle tests read that env var and use
a SplitMix64 PRNG to choose per-run pool `max` (1..=3); the queued scenario
fills all `max` slots, and the immediate scenario chooses initial idle count
(1..=max). Each probe test prints `PROBE_SEED seed=<n>` and the harness
requires it to equal the trial seed, so rerunning with the same host seed
repeats the same inputs.

**Per-trial checks (three trials).**
1. *Primary tests compile and run.* Each named primary test is invoked 5
   consecutive times (10 primary runs per trial). Every run must exit `0` and
   print `test result: ok. 1 passed; 0 failed`, confirming the named test
   executed and passed; filter matching 0 tests is an `infra_error`.
2. *Pool conservation oracle around both waiter-drop scenarios.* Two injected
   tests run 100 scenarios each per trial (300 per scenario across trials):
   - `prove_it_conservation_queued_handoff_drop`: a `max`-slot pool is filled
     with live `Guard` holders, a waiter is enqueued and polled to `Pending`,
     one holder is released so its server is handed to the waiter channel
     (`checked_out == max`, `waiting == 0`), then the wait future and
     `Waiting` handle are dropped. Conservation is evaluated and printed
     before the scenario (`created=max, active=max, idle=0, closed=0`) and
     after the drop (`created=max, active=max-1, idle=1, closed=0`).
   - `prove_it_conservation_immediate_handoff_drop`: a pool has `k` idle mock
     servers, `Waiting::new` immediately assigns one (`checked_out == 1`,
     `waiting == 0`), then `Waiting` is dropped without polling its wait
     future. Conservation is evaluated before (`created=k, active=0,
     idle=k, closed=0`) and after (`created=k, active=0, idle=k, closed=0`).
   Every scenario prints `CONSERVATION scenario=... phase=before|after
   run=... created=... active=... idle=... closed=... checked_out=...
   total=...`. The oracle asserts `created == active + idle + closed`,
   `checked_out == active`, and `total == active + idle`; drift prints
   `LEAK_COUNTER n=<non-zero>` and panics with `INVARIANT VIOLATED: ...`.
   Each test must print `CONSERVATION_RUNS 100`,
   `CONSERVATION_ROWS 200`, and `CONSERVATION_LEAK_COUNTER n=0`; the harness
   additionally parses all 200 rows per test, requires 100 ordered
   before+after pairs, validates the equation and scenario expectations, and
   reports counts in logs/result_record.json.
3. *Non-vacuous oracle negative control.* Each trial runs the injected
   in-process fixture `prove_it_oracle_negative_control`: it injects one mock
   server, takes it out of the pool without a live client `Guard`, and
   deliberately leaks it (never checks it in), so `created=1, active=0,
   idle=0, closed=0, checked_out=1` and the conservation predicate is false.
   The test must print `NEGATIVE_CONTROL created=1 active=0 idle=0 closed=0
   checked_out=1` and `NEGATIVE_CONTROL_ORACLE_TRIGGERED leak_counter=1`.
   In addition, after all three clean trials hold, the harness mutates
   `waiting.rs` so `Waiting::reclaim` receives the assigned server but skips
   `pool.checkin(server)`, rebuilds once, restores `waiting.rs`, and runs both
   waiter-drop conservation tests against the mutated binary. Both must fail
   with `INVARIANT VIOLATED:` and a `LEAK_COUNTER n=<k>` with `k > 0`; if
   either survives or lacks a non-zero leak counter, the trial is reported as
   `infra_error` (oracle is vacuous / harness invalid).
4. *Zero real GCP / external cloud calls.* `harness/egress_guard.c` is
   compiled at run time into a shared library that intercepts `connect()` for
   `AF_INET`/`AF_INET6` and appends any attempt to `egress_audit.log`; every
   test process runs with it via `LD_PRELOAD`. The harness requires this log
   to stay zero bytes after each primary/oracle/negative-control group and
   records `egress_external_calls=0`; any logged external call yields
   `infra_error`.

**Verdict mapping.** A clean baseline with all checks passing reports
`outcome: "held"` per trial and `evaluated_assumptions` entry `ppw-a1` with
`status: "held"`. A failing primary-test assertion or an
`INVARIANT VIOLATED:` conservation assertion reports `outcome: "violated"`
(and `ppw-a1` `status: "falsified"`). Compile errors, zero matched tests,
timeouts, unrecognized panics, egress violations, and harness/oracle
infrastructure failures report `outcome: "infra_error"`.
