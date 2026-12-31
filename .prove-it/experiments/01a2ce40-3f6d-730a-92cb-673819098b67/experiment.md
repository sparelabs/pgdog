---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/guard.rs
- pgdog/src/backend/pool/mod.rs
author_agent: author-acp
hypothesis_id: 01a2ce3b-f255-76c2-ac7f-9120d4eb44d7
id: 01a2ce40-3f6d-730a-92cb-673819098b67
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:406127340c856adc1a09703d8eae37cad935e0ae37a26416385fc36aa02a50ff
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

## Hypothesis under test

Falsify M1.3 for requirement `pgdog-cancellation-checks-in-assigned-server` and
World Model `pgdog-pool-waiter-checkin-model` assumption `ppw-a1`: after a
backend server has been assigned to a waiter but before the `wait()` future is
polled again, dropping **that `wait()` future** (while the owning `Waiting`
value is still alive) must immediately check the server back in and leave
`checked_out == 0`, `idle == 1`, and zero leaked slots. The measurement
instrument itself must deterministically reproduce the window, conserve the
mock pool, emit a machine-readable record, and fail under a deliberately
reverted build.

## Methodology (what `harness/run.sh` / `harness/run.py` actually do)

1. **Preconditions and tamper-resistant injection.** The harness requires
   `pgdog/src/backend/pool/mod.rs` and `waiting.rs` to exist, rejects
   (`outcome: "violated"`) if the probe marker `prove_it_m13_probe` already
   exists in `mod.rs` or the probe file already exists, and rejects if the
   primary test function `test_cancellation_checks_in_an_assigned_server` or an
   `add_waiter` call is absent from `waiting.rs`. It backs up `mod.rs` and
   `waiting.rs`, copies `harness/probe_test.rs` to
   `pgdog/src/backend/pool/prove_it_m13_probe.rs`, and appends
   `#[cfg(test)] mod prove_it_m13_probe;` to `mod.rs`. Both files are restored
   on exit by Python `finally` and a shell `trap ... EXIT`; injection is never
   skipped.

2. **Builds and negative-control mutation.** The harness builds the `pgdog`
   test executable offline (`cargo test -p pgdog --bin pgdog --no-run
   --offline --message-format=json-render-diagnostics`, 500 s limit), copies it
   to a `/tmp` work dir as the clean binary, then rewrites the single
   `pool.checkin(server)` call in `Waiting::reclaim` to
   `Err::<(), Error>(Error::Offline)` (removing the check-in), builds the
   reverted test executable (400 s limit), and restores the pristine source
   immediately. If the call is already absent before mutation, the clean binary
   is reused as the reverted build and the clean checks expose the broken
   invariant. Any compiler diagnostic (`error[E...]`, `could not compile`) is
   `infra_error` with `"compilation failed: ..."`.

3. **Mechanical zero-cloud egress guard.** `harness/egress_guard.c` is compiled
   into an `LD_PRELOAD` shared library; `harness/egress_negative.c` is compiled
   into a helper. Every test process runs with `LD_PRELOAD` and per-group audit
   and armed logs. The guard deny-by-default intercepts `connect`, `sendto`,
   `sendmsg` and `getaddrinfo`, allowing only loopback/AF_UNIX; any external
   attempt appends `EGRESS_BLOCKED` to the audit log. A constructor appends
   `EGRESS_GUARD_ARMED pid=...` so the harness verifies the guard loaded in at
   least the expected number of processes. Clean groups require an empty audit
   log. The negative egress helper attempts `connect(203.0.113.10:443)` and
   `getaddrinfo("storage.googleapis.com","443")` under the same guard; the
   harness requires both to be denied and logged (`kind=connect`,
   `kind=getaddrinfo`, `connect_rc=-1`, `errno=111`, non-zero
   `getaddrinfo_rc`), otherwise the run is `violated`.

4. **Seeding.** `PROVE_IT_TRIAL_SEED` is read by `run.py` and bounded to a plain
   `u64` literal `SEED = (PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + 1`, passed
   to every test process. The probe reads that env var for the randomized
   oracle's SplitMix64 PRNG and prints `PROBE_SEED seed=<SEED>`; the harness
   requires that line to match. `SEED` is emitted as a plain decimal integer in
   `verdict.json`.

5. **Primary requirement test, 20/20 consecutive runs.** The compiled clean test
   binary runs
   `backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server`
   (`--exact --test-threads=1 --nocapture`) 20 times under the armed guard with
   one audit log. Each run must exit 0 and print
   `test result: ok. 1 passed; 0 failed`; the armed log must contain at least 20
   entries and the audit log must be empty. A failure on a `waiting.rs`
   assertion is `violated`; zero matched tests, a panic outside the assertion, a
   timeout or unrecognized output is `infra_error`.

6. **Conservation oracle, 1000 randomized occupy/release trials.** Injected test
   `prove_it_m13_oracle` creates one online mock pool (`Address::new_test()`,
   `max` in 4..=8 seeded), injects in-process `Server::default()` mocks, and
   performs 1000 seeded occupy (`Inner::take` + `Guard`) / release (`drop(Guard)`)
   operations. After every trial it prints one `ORACLE_ROW` with
   `created`, `active`, `idle`, `closed`, `taken`, `total`, `drift` and asserts
   `created == active + idle + closed`, `|Taken| == active`, `total == created -
   closed`, `drift == 0`, and `closed == 0`. It prints `ORACLE_TRIALS 1000`,
   `ORACLE_CONSERVATION_OK 1000`, `ORACLE_TAKEN_OK 1000`, `ORACLE_DRIFT 0`,
   `ORACLE_LEAK_COUNTER n=0`. The harness parses and independently validates all
   1000 rows (duplicate/missing rows are `infra_error`; any drift or inequality
   is `violated`).

7. **Deterministic post-assignment/pre-next-poll window, 100/100 harness runs.**
   Injected test `prove_it_m13_window` is executed as 100 separate test
   processes (`PROVE_IT_RUN_INDEX=1..100`), all under the armed guard. Each run:
   creates a `max=1, min=0` online mock pool; occupies its single slot with a
   mock server held by a `Guard` (`checked_out=1, idle=0, waiting=0, total=1`);
   enqueues a waiter with `Waiting::new` (which registers through
   `Inner::add_waiter`; asserts `waiting=1, checked_out=1, idle=0`); polls the
   `wait()` future once with a tracing `Waker` and asserts it returns `Pending`;
   drops the holder so the server is assigned into `Taken` and the waiter is
   dequeued (`checked_out=1, idle=0, waiting=0, taken_count=1`,
   `taken_backend_set` recorded), without polling the future again. The harness
   requires the pre-drop window assertion `checked_out=1, idle=0, waiting=0,
   taken=1, active_guards=0, leak_counter=1, polls=1`. Each trace records
   wall-clock (`start_unix_ns`, per-event `wall_unix_ns`, `elapsed_ns`) and
   poll-scheduling events: `POLL_START`, `POLL_END` (`pending=true`), `WAKE`
   from the tracing waker, `HANDOFF_DROP_HOLDER`, `WINDOW_STATE_PRE_DROP`,
   `DROP_FUTURE`, `OBSERVE_AFTER_FUTURE_DROP`, `OBSERVE_AFTER_WAITING_DROP`.
   The harness requires exactly one poll start/end, a wakeup event strictly
   between handoff and drop, and no poll after the drop point. The `wait()`
   future is then dropped before its next poll **while the owning `Waiting`
   value is still alive**; the run asserts at `OBSERVE_AFTER_FUTURE_DROP`
   (before `Waiting` is dropped, so `Waiting::drop` cannot mask a disarmed
   `WaitCancellationGuard`) that `checked_out=0, idle=1, waiting=0,
   taken_count=0, leak_counter=0`. It then drops `Waiting` and asserts no
   double check-in (`checked_out=0, idle=1`). A failed check prints
   `LEAK_COUNTER n=<positive>` and panics with `INVARIANT VIOLATED: m13 window
   ...`; any such failure in any of the 100 runs (or a missing expected
   `WINDOW_RESULT` / `WINDOW_RESULT_AFTER_WAITING`) is `violated`. All 100
   parsed records must have byte-identical `window_state` JSON and identical
   record schema (recursively keyed schema); a difference is `violated`.

8. **Negative control, reverted build.** The reverted binary (check-in removed)
   runs the same `prove_it_m13_window` test under the armed guard. The harness
   requires it to fail with `INVARIANT VIOLATED:` and a parsed
   `LEAK_COUNTER n=<k>` with `k > 0`, and records that non-zero leak counter. If
   the reverted build passes, the run is `violated` (the instrument cannot
   fail); a failure without the marker/leak is `infra_error`.

9. **Structured machine-readable record.** On success the harness emits
   `result_record.json` (validated by read-back) containing `pass`, world-model
   link `pgdog-pool-waiter-checkin-model`, `baseline` with commit SHA
   (git HEAD when available, else `PROVE_IT_COMMIT_SHA`, else
   `e51f3d6caa34a75537b860e289af6cd63d48af8e`), source commit `20c05dde`, image
   digest `sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`,
   and an M1.1 `baseline_manifest` copy of that SHA+digest; the conservation
   counts (`created`, `active`, `idle`, `closed`), the pre-drop `Taken` backend
   set, leak counters (pre-drop 1, post-future-drop 0, post-waiting-drop 0,
   negative-control non-zero), primary/oracle/max=1 counts, determinism
   evidence, egress-guard status, and all 100 wall-clock/poll-scheduling traces
   (also written to `window_records.jsonl`). If validation fails the run is
   `infra_error`.

## Oracle / verdict mapping

- `held`: primary test 20/20 under armed guard with empty audit log; 1000/1000
  oracle rows conserve `created == active + idle + closed` and `|Taken| ==
  active` with zero drift; window runs 100/100 with pre-drop `taken=1,
  leak_counter=1` and, immediately after dropping the `wait()` future while
  `Waiting` is still alive, `checked_out=0, idle=1` (and again after dropping
  `Waiting`), identical window-state assertions and record schema across all
  100 runs; negative control emits non-zero `LEAK_COUNTER`; egress guard blocks
  the simulated external call; the structured record validates. `ppw-a1` is
  reported `held`.
- `violated`: a primary test `waiting.rs` assertion fails; an oracle row or
  probe check fails its `INVARIANT VIOLATED:` assertion/inequality; the window
  state/trace/determinism check fails (including a disarmed
  `WaitCancellationGuard` that only reclaims on `Waiting::drop`); the reverted
  build passes or the instrument lacks a leak marker; an external call escapes
  the guard or clean audit log is non-empty; tamper/required-symbol
  precondition fails. `ppw-a1` is `falsified` for pool-invariant failures, else
  `unverified`.
- `infra_error`: compiler diagnostics (`compilation failed: ...`), zero matched
  tests, timeouts, panics without the invariant marker, missing/malformed
  output or rows, missing guard/helper/toolchain, and all unrecognized or
  environment failures. Never `held` with zero executed tests.
