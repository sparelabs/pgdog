---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/taken.rs
- pgdog/src/backend/pool/state.rs
- pgdog/src/backend/pool/guard.rs
author_agent: author-acp
hypothesis_id: 01a2ce66-fdab-7615-918e-937a82878ecd
id: 01a2ce8a-92c7-7199-b2fb-9c03f2ef2cc7
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:d16ff851e6e357288217e6312484cf474e48f1e30fa608647304f234037b4a66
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

**Invariant under test.** Goal `01a2ce4a-5238-70cd-9b59-a30ef9480eb0`
(Requirement `pgdog-cancellation-checks-in-assigned-server`, World Model
`pgdog-pool-waiter-checkin-model`, assumption `ppw-a1`) requires: (1) concurrent
cancellation racing with `Inner::put` hand-off under the pool lock never double
check-ins or leaks a server slot; (2) `remove_waiter` by `FrontendPid` removes
the intended waiter even with duplicate or reused request IDs; (3) a check-in
validation failure for a reclaimed server is observable and accounted for as
closed rather than an unaccounted leak in `created == active + idle + closed`;
(4) assignment/wait-time accounting does not remain inflated after cancellation
and check-in; (5) verification runs strictly locally with no real GCP or
external cloud calls.

**Subject and toolchain.** Rust workspace at the repository root. The `pgdog`
binary crate unit-test target is compiled with `cargo test -p pgdog --bin pgdog
--no-run --offline --message-format=json-render-diagnostics` with
`CARGO_NET_OFFLINE=true` and `CARGO_INCREMENTAL=0`. SUT files exercised are
`pgdog/src/backend/pool/waiting.rs` (`Waiting::new`, `wait`, `Drop`, `reclaim`,
`WaitCancellationGuard`, both `armed`/disarmed drop paths),
`pgdog/src/backend/pool/inner.rs` (`Inner::put`, `add_waiter`, `remove_waiter`,
`checked_out`/`idle`/`total`, `stats`), `pgdog/src/backend/pool/pool_impl.rs`
(`Pool::checkin`, `state`, `lock`), `pgdog/src/backend/pool/taken.rs`
(`check_in` validation), `pgdog/src/backend/pool/state.rs`, and
`pgdog/src/backend/pool/guard.rs`. All servers are in-process `Server::default()`
mocks on `Address::new_test()`; no PostgreSQL, network, registry or external
endpoint is required by the tests.

**Tamper resistance and restoration.** Before injection the harness rejects
with `outcome: "violated"` if the probe marker/module
`prove_it_waiter_invariant_probe` already exists in `waiting.rs` or the probe
file already exists, and also if the spec-required symbols
`test_cancellation_checks_in_an_assigned_server`, `Waiting::reclaim` or
`Inner::remove_waiter` are absent (checked before compiling, never reported as
a compile error). It backs up `waiting.rs`, copies `harness/probe_test.rs` to
`pgdog/src/backend/pool/prove_it_waiter_invariant_probe.rs`, and appends a
`#[cfg(test)] mod prove_it_waiter_invariant_probe { include!(...); }`
declaration inside `waiting.rs`. Both files are restored on every exit path by
Python `finally`, a Python signal handler, and the shell `trap ... EXIT`;
injection is never skipped.

**Seeding.** `PROVE_IT_TRIAL_SEED` is bounded in Python to the plain decimal
`u64` trial seed `(host_seed mod 2^32) * 1_000_003 + 1`, exported as
`PROVE_IT_TRIAL_SEED` to every test process, and recorded as a plain decimal
integer in `verdict.json`. Every injected probe reads that environment variable
and prints `PROBE_SEED seed=<seed>`, and the harness requires the printed seed
to match the trial seed. The seed selects per-iteration pre-cancellation/
pre-hand-off yield counts in the cancellation probes, so another run with the
same host seed repeats the same race schedule/inputs.

**Zero-cloud local boundary.** `harness/egress_guard.c` is compiled into an
`LD_PRELOAD` library that deny-by-default blocks `connect`, `sendto`, `sendmsg`
and `getaddrinfo` to non-loopback IPv4/IPv6 addresses or hostnames, allowing
loopback/UNIX only, and logs `EGRESS_BLOCKED` plus a constructor
`EGRESS_GUARD_ARMED` line. Every test process runs under the guard. The harness
requires the armed log to cover all 6 spawned test processes and the clean
audit log to contain zero `EGRESS_BLOCKED` lines. A separate negative control
(`harness/egress_negative.c`) attempts `connect(203.0.113.10:443)` and
`getaddrinfo("storage.googleapis.com","443")` under the same guard; the harness
requires both to be denied and logged, proving the guard is live.

**Per-trial checks (one trial per harness invocation).**
1. *Primary test, 5 consecutive runs.* Runs
   `backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server`
   (`--exact --nocapture --test-threads=1`) under the armed guard. Every run
   must exit `0` and print `test <name> ... ok`; zero matched tests is
   `harness_error`.
2. *Wait-future cancellation with `Waiting` kept alive, 100 seeded
   iterations + 25 immediate hand-offs.* Injected test
   `prove_it_wait_future_drop_reclaims_while_waiting_alive` enqueues a waiter,
   polls its `wait()` future pending, hands off a mock server with
   `Inner::put`, then drops ONLY the wait future while the owning `Waiting`
   value remains alive. Immediately after the drop (before any `Waiting::drop`)
   it requires `checked_out == 0`, `idle == 1`, `waiting == 0`, `total == 1`
   and `maxwait == 0`; this directly exercises the armed
   `WaitCancellationGuard::drop` reclaim path. It then drops the still-live
   `Waiting` and re-requires `idle == 1` with no double check-in. The 25
   immediate-hand-off iterations assign an idle server inside `Waiting::new`
   and then drop `Waiting`, likewise requiring exactly one idle server. Prints
   `WAIT_FUTURE_DROP_ITERATIONS 100`, `WAIT_FUTURE_DROP_IMMEDIATE 25` and
   `WAIT_FUTURE_DROP_OK ...`.
3. *Concurrent cancellation vs `Inner::put` conservation, 200 seeded races.*
   Injected test `prove_it_concurrent_cancel_put_conservation` runs 100 races
   where a thread drops `Waiting` while another thread locks the pool and
   calls `Inner::put` with a mock server, and 100 races where the main thread
   polls `wait()` pending then races dropping ONLY the wait future (keeping
   `Waiting` alive) against `Inner::put`. Both threads are released by a
   `Barrier` with seed-derived yield counts. After joining, every race requires
   `checked_out == 0`, `idle == 1`, `waiting == 0`, `total == 1`; the
   wait-future mode also rechecks after dropping `Waiting` for no double
   check-in. Prints `RACE_TRIALS 200`, `RACE_OK ...` and
   `RACE_LEAK_COUNTER n=0`.
4. *`remove_waiter` identity with duplicate and reused IDs.* Injected test
   `prove_it_remove_waiter_identity_duplicate_reused` exercises direct
   `Inner::remove_waiter(FrontendPid)` on queued waiters: (a) middle removal
   with three distinct PIDs removes exactly the target and leaves the other
   senders live; (b) duplicate same-PID entries, two removal calls each remove
   exactly one matching entry without touching a distinct-PID waiter and both
   duplicate senders close; (c) a reused PID after a prior waiter was removed
   targets the new waiter and leaves an unrelated waiter live; (d) removing an
   absent PID leaves the queue intact; (e) `Waiting::drop` removes its own
   middle queue entry end-to-end. Prints `REMOVE_WAITER_CASES ok=5`.
5. *Check-in validation failure accounted as closed, 100 reclaimed server
   failures.* Injected test
   `prove_it_checkin_validation_failure_closed_conservation` installs a
   tracing subscriber capturing `error!` logs, then 100 times sends an
   untracked mock server into a waiter oneshot receiver and calls
   `Waiting::reclaim`, forcing `Pool::checkin` to fail validation with
   `UntrackedConnCheckin`. After each reclaim it requires `checked_out == 0`,
   `idle == 0`, `waiting == 0`, `total == 0`; it requires the captured log to
   contain `pool checkin error` 100 times (observable failure), counts each
   failed server as explicitly `closed`, and requires
   `created=100 == active=0 + idle=0 + closed=100` with drift 0. Prints
   `VALIDATION_FAILURE_OBSERVED 100`,
   `CONSERVATION created=100 active=0 idle=0 closed=100 drift=0` and
   `CONSERVATION_LEAK_COUNTER n=0`.
6. *Assignment/wait-time accounting after cancel and check-in.* Injected test
   `prove_it_accounting_not_inflated_after_cancel_checkin` enqueues a waiter
   whose request was created 25 ms earlier, assigns a mock server via
   `Inner::put`, verifies `server_assignment_count == 1` and `wait_time >= 20
   ms`, then cancels the wait future while `Waiting` is alive and requires the
   server back in idle with `maxwait == 0` and unchanged assignment count/wait
   time; dropping `Waiting` afterwards must leave those values unchanged with
   one idle server. Prints `ACCOUNTING_OK ...` and
   `CONSERVATION_LEAK_COUNTER n=0`.
7. *Negative egress control.* As described above, the helper's simulated
   external calls must be blocked and logged (`connect_rc=-1`, non-zero
   `getaddrinfo_rc`, both `kind=connect` and `kind=getaddrinfo` entries).

**Verdict mapping.** All named tests executing and passing, all required
count/marker lines printed with matching counts, zero leak counters, empty
clean egress audit and blocked negative egress yield `outcome: "held"` with
assumption `ppw-a1` `status: "held"`. Any runtime invariant assertion failure
carrying `INVARIANT VIOLATED:` from a failing named test, or an external egress
attempt during clean tests, yields `outcome: "violated"` with `ppw-a1`
`status: "falsified"`. Compiler diagnostics (`compilation failed: ...`),
zero/missing executed tests, timeouts, panics without the invariant marker,
missing seed/count markers, egress guard self-test/tooling failures and
environment failures yield `outcome: "harness_error"` with `ppw-a1`
`status: "unverified"`.
