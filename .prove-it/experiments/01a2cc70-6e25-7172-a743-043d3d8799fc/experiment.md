---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/mod.rs
author_agent: author-acp
hypothesis_id: 01a2cc6a-fc8c-7351-936a-25bc43933a53
id: 01a2cc70-6e25-7172-a743-043d3d8799fc
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:56e8c71314bdb590f421e7fe1c461eba2cd9e25afa05a722a0aa733944de3694
  trial_timeout_seconds: 1200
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

**Invariant under test** (Requirement `pgdog-dropped-waiter-checks-in-server`,
Goal `01a2c961-93ab-74e3-8097-eeb912faf2d9`, World Model
`pgdog-pool-waiter-checkin-model`, assumption `ppw-a1`): when a waiter receives
a backend connection via a queued or immediate hand-off and is then dropped,
the exact handed-off server must be returned to the idle pool exactly once,
leave the active set, leave no waiter registered, preserve pool conservation
`created == active + idle + closed` with zero leaked slots, and repeated
queued-handoff drops must show zero net slot drift. A supporting cancellation
probe also verifies that dropping a still-queued waiter removes exactly that
waiter registration from the pool queue (both the polled wait-future guard path
and the unpolled `Waiting::drop` path) so no stale waiter remains.

**Subject and toolchain.** Rust workspace at the repository root, `pgdog`
binary crate unit-test target built with `cargo test -p pgdog --bin pgdog
--no-run --offline --message-format=json-render-diagnostics`. SUT files
exercised: `pgdog/src/backend/pool/waiting.rs` (`Waiting::drop`,
`Waiting::new`, `Waiting::wait`, `Waiting::reclaim`,
`WaitCancellationGuard`), `pgdog/src/backend/pool/inner.rs` (`Inner::put`,
`Inner::take`, `Inner::add_waiter`, `Inner::remove_waiter`,
`Inner::idle_conns`, `Inner::checked_out/idle/total`) and the temporary
declaration appended to `pgdog/src/backend/pool/mod.rs`. All servers are
in-process `Server::default()` mocks on `Address::new_test()`; no PostgreSQL,
network, registry, or external cloud endpoint is contacted.

**Tamper resistance and restoration.** Before injection the harness requires
the probe module/marker `prove_it_dropped_waiter_probe` to be absent from
`pgdog/src/backend/pool/mod.rs` and the probe file not to exist (otherwise
`outcome: "violated"`). Before compiling it separately checks that both
primary test functions
`test_dropped_waiter_after_hand_off_checks_in_server` and
`test_dropped_waiter_after_immediate_hand_off_checks_in_server` exist in
`waiting.rs` (missing symbol => `outcome: "violated"`, never a compile
error). It backs up `mod.rs`, always injects
`#[cfg(test)] mod prove_it_dropped_waiter_probe;` plus
`harness/probe_test.rs`, restores pristine files in Python `finally` and a
shell `trap ... EXIT` on every path, and writes `verdict.json` via `python3`
`json.dumps`.

**Seeding.** `PROVE_IT_TRIAL_SEED` is passed to every test process. Trial `i`
(`i = 1..3`) uses the bounded literal seed
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + i`. The injected tests read that
environment variable, print `PROBE_SEED seed=<n>`, and use a seeded SplitMix64
PRNG to choose pool `max` in 1..=3 and handed-off holder / initial idle count
in each randomized scenario. The harness requires the printed seed to equal
the trial seed, so rerunning with the same host seed repeats the same inputs.

**Per-trial checks (three trials).**
1. *Primary tests.* `test_dropped_waiter_after_hand_off_checks_in_server` and
   `test_dropped_waiter_after_immediate_hand_off_checks_in_server` are each
   invoked 5 consecutive times. Every run must exit `0` and print
   `test result: ok. 1 passed; 0 failed`, proving the named test really ran
   and passed; zero matched tests is `infra_error`.
2. *Repeated queued-handoff drop, exact server and zero drift.*
   `prove_it_queued_handoff_drop_exact_server_and_zero_drift` runs 100
   iterations on one max=1 pool holding one mock server: take it into a live
   `Guard`, enqueue and poll a waiter to `Pending`, drop the holder so the
   server is handed to the waiter channel, then drop the wait future and
   `Waiting`. Each iteration asserts the exact server id is the sole idle
   connection exactly once (`idle == 1`), `checked_out == 0` (not active),
   `waiting == 0` and the waiter deque is empty, conservation
   `created=1 == active+idle+closed` (`closed=0`, leak counter 0), and
   `total == initial_total == 1` (net slot drift 0). The test prints
   `QUEUED_DRIFT_ITERATIONS 100`, `QUEUED_DRIFT_ZERO_NET 1`,
   `QUEUED_DRIFT_EXACT_MATCHES 100`, `QUEUED_DRIFT_WAITER_EMPTY 100`, 200
   `CONSERVATION` before/after rows, and `CONSERVATION_LEAK_COUNTER n=0`;
   the harness parses and validates all of them.
3. *Queued hand-off over randomized multi-slot pools.*
   `prove_it_queued_handoff_drop_random_scenarios` runs 50 seeded scenarios
   with `max` in 1..=3 distinct mock servers, fills all slots with live
   `Guard`s, enqueues and polls a waiter to `Pending`, drops a seed-chosen
   holder so its exact server is handed off, then drops the waiter. It
   asserts the exact handed-off server id is the single idle connection,
   the remaining `max-1` servers stay active, no waiter remains, and
   conservation holds. It prints `QUEUED_RANDOM_SCENARIOS 50`,
   `QUEUED_RANDOM_EXACT_MATCHES 50`, `QUEUED_RANDOM_WAITER_EMPTY 50`, 100
   before/after `CONSERVATION` rows, and `CONSERVATION_LEAK_COUNTER n=0`.
4. *Immediate hand-off over randomized multi-slot pools.*
   `prove_it_immediate_handoff_drop_random_scenarios` runs 50 seeded
   scenarios with `max` in 1..=3 and initial idle count in 1..=max, calls
   `Waiting::new` so one exact idle server is immediately handed off, then
   drops `Waiting` without polling. It asserts the exact handed-off server
   id is back in idle exactly once, `checked_out == 0`, no waiter remains,
   and conservation holds. It prints `IMMEDIATE_RANDOM_SCENARIOS 50`,
   `IMMEDIATE_RANDOM_EXACT_MATCHES 50`, `IMMEDIATE_RANDOM_WAITER_EMPTY 50`,
   100 before/after `CONSERVATION` rows, and
   `CONSERVATION_LEAK_COUNTER n=0`.
5. *Pre-handoff cancellation queue cleanup.*
   `prove_it_pre_handoff_cancellation_removes_waiter` runs 50 seeded
   scenarios with `max` in 2..=3, fills all slots with live `Guard`s, queues
   two waiters (A polled to `Pending`, B never polled), drops A's wait future
   and `Waiting`, asserts the queue holds exactly the remaining waiter B
   (no stale A registration) and active count is unchanged, then drops B and
   asserts the waiter deque and `state.waiting` are empty. It releases all
   holders and asserts every created server is idle exactly once with
   conservation `created == active + idle + closed`. It prints
   `PRE_HANDOFF_SCENARIOS 50`, `PRE_HANDOFF_STALE_FREE 50`, 150
   `CONSERVATION` rows (before, after_drop, after), and
   `CONSERVATION_LEAK_COUNTER n=0`.

**Verdict mapping.** A clean baseline with all checks passing reports
`outcome: "held"` per trial and `evaluated_assumptions` entry `ppw-a1` with
`status: "held"`. A failing primary test assertion or an `INVARIANT VIOLATED:`
probe assertion reports `outcome: "violated"` (and `ppw-a1`
`status: "falsified"`). Compile diagnostics (`compilation failed: ...`),
zero matched tests, timeouts, panics without an invariant marker,
unrecognized output, and harness/environment errors report
`outcome: "infra_error"`.
