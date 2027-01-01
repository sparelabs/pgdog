---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/guard.rs
author_agent: author-acp
hypothesis_id: 01a2ce66-fdab-7615-918e-937a82878ecd
id: 01a2ce70-8164-776a-a642-f401808049d2
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:fcfd195ab8540978d4e13351ad517da3c65229579b5ad88b8c0f79d9c0a8aa62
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
`pgdog-pool-waiter-checkin-model`, assumption `ppw-a1`) requires: (1)
concurrent cancellation racing with `Inner::put` hand-off under the pool lock
never double check-ins or leaks a server slot; (2) `remove_waiter` by
`FrontendPid` removes the intended waiter even with duplicate or reused
request IDs; (3) a check-in validation failure for a reclaimed server is
observable and accounted for as closed rather than an unaccounted leak in
`created == active + idle + closed`; (4) assignment/wait-time accounting does
not remain inflated after cancellation and check-in; (5) verification runs
strictly locally with no real GCP or external cloud calls.

**Subject and toolchain.** Rust workspace at the repository root. The `pgdog`
binary crate unit-test target is compiled with `cargo test -p pgdog --bin
pgdog --no-run --offline --message-format=json-render-diagnostics`
(`CARGO_NET_OFFLINE=true`, `CARGO_INCREMENTAL=0`). SUT files exercised are
`pgdog/src/backend/pool/waiting.rs` (`Waiting::new`, `wait`, `drop`,
`reclaim`, `WaitCancellationGuard`), `pgdog/src/backend/pool/inner.rs`
(`Inner::put`, `add_waiter`, `remove_waiter`, `checked_out`/`idle`/`total`,
`stats`), `pgdog/src/backend/pool/pool_impl.rs` (`Pool::checkin`, `state`,
`lock`) and `pgdog/src/backend/pool/guard.rs`. All servers are in-process
`Server::default()` mocks on `Address::new_test()`; no PostgreSQL, network,
registry or external endpoint is required by the tests.

**Tamper resistance and restoration.** Before injection the harness rejects
with `outcome: "violated"` if the probe marker/module `prove_it_ce_probe`
already exists in `waiting.rs` or the probe file exists, and also if the
spec-required symbols `test_cancellation_checks_in_an_assigned_server`,
`Waiting::reclaim` or `Inner::remove_waiter` are absent (reported directly,
never as a compile error). It backs up `waiting.rs`, copies
`harness/probe_test.rs` to `pgdog/src/backend/pool/prove_it_ce_probe.rs`, and
appends a `#[cfg(test)] mod prove_it_ce_probe { include!(...); }` declaration
inside `waiting.rs`. Both files are restored on every exit path by Python
`finally`, a Python signal handler, and the shell `trap ... EXIT`; injection is
never skipped.

**Seeding.** `PROVE_IT_TRIAL_SEED` is bounded in Python to the plain decimal
`u64` trial seed `(host_seed mod 2^32) * 1_000_003 + 1`, passed to every test
process, and recorded as a plain decimal integer in `verdict.json`. Every
injected probe reads that environment variable, prints
`PROBE_SEED seed=<seed>`, and the harness requires the printed seed to match
the trial seed so rerunning with the same host seed repeats the same inputs and
race interleavings.

**Zero-cloud local boundary.** `harness/egress_guard.c` is compiled into an
`LD_PRELOAD` library that deny-by-default blocks `connect`, `sendto`,
`sendmsg` and `getaddrinfo` to non-loopback IPv4/IPv6 addresses or hostnames,
allowing loopback/UNIX only, and logs `EGRESS_BLOCKED` plus a constructor
`EGRESS_GUARD_ARMED` line. Every test process runs under the guard. The
harness requires the armed log to show all spawned test processes and the clean
audit log to contain zero `EGRESS_BLOCKED` lines. A separate negative control
(`harness/egress_negative.c`) attempts `connect(203.0.113.10:443)` and
`getaddrinfo("storage.googleapis.com","443")` under the same guard; the
harness requires both to be denied and logged, proving the guard is live.

**Per-trial checks (one trial per harness invocation).**
1. *Primary test, 5 consecutive runs.* Runs
   `backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server`
   (`--exact --nocapture --test-threads=1`) under the armed guard. Every run
   must exit `0` and print `test <name> ... ok`; zero matched tests is
   `infra_error`.
2. *Concurrent cancellation vs `Inner::put` conservation, 100 seeded races.*
   Injected test `prove_it_concurrent_cancel_put_conservation` creates a fresh
   online `max=1, min=0` mock pool, enqueues a waiter via `Waiting::new`, then
   runs two threads released by a `Barrier`: one drops `Waiting` (closing the
   receiver, calling `Inner::remove_waiter` and checking in any sent server),
   the other locks the pool and calls `Inner::put` with a mock server. After
   both join, it requires `checked_out == 0`, `idle == 1`, `waiting == 0`,
   `total == 1` (conservation, zero leak, no double check-in) for all 100
   iterations, printing `RACE_TRIALS 100`, `RACE_OK 100` and
   `RACE_LEAK_COUNTER n=0`.
3. *`remove_waiter` identity with duplicate and reused IDs.* Injected test
   `prove_it_remove_waiter_identity_duplicate_reused` exercises direct
   `Inner::remove_waiter(FrontendPid)` on queued waiters: (a) middle removal
   with three distinct PIDs removes exactly the target and leaves the other
   senders live; (b) duplicate same-PID entries, two removal calls each remove
   exactly one matching entry without touching a distinct-PID waiter and both
   duplicate senders close; (c) a reused PID after a prior waiter was removed
   targets the new waiter and leaves an unrelated waiter live; (d)
   `Waiting::drop` removes its own middle queue entry end-to-end. Prints
   `REMOVE_WAITER_CASES ok=4`.
4. *Check-in validation failure accounted as closed, 100 reclaimed server
   failures.* Injected test
   `prove_it_checkin_validation_failure_closed_conservation` installs a
   tracing subscriber capturing `error!` logs, then 100 times sends an
   untracked mock server into a waiter oneshot receiver and calls
   `Waiting::reclaim`, forcing `Pool::checkin` to fail validation with
   `UntrackedConnCheckin`. After each reclaim it requires `checked_out == 0`,
   `idle == 0`, `waiting == 0`, `total == 0`; it requires the captured log to
   contain `pool checkin error` 100 times (observable failure) and verifies
   conservation `created=100 == active=0 + idle=0 + closed=100` with zero
   drift, printing `VALIDATION_FAILURE_OBSERVED 100`,
   `CONSERVATION created=100 active=0 idle=0 closed=100 drift=0` and
   `CONSERVATION_LEAK_COUNTER n=0`.
5. *Assignment/wait-time accounting after cancel and check-in.* Injected test
   `prove_it_accounting_not_inflated_after_cancel_checkin` enqueues a waiter
   whose request was created 25 ms earlier, assigns a mock server via
   `Inner::put`, verifies `server_assignment_count == 1` and `wait_time >= 20
   ms`, then cancels the wait future and drops `Waiting`. It requires the
   server back in idle (`checked_out == 0`, `idle == 1`, `waiting == 0`,
   `total == 1`), `maxwait == 0`, and assignment count/wait_time unchanged
   from the single hand-off (no inflation during reclaim/check-in), printing
   `ACCOUNTING_OK ...` and `CONSERVATION_LEAK_COUNTER n=0`.
6. *Negative egress control.* As described above, the helper's simulated
   external calls must be blocked and logged (`connect_rc=-1`, non-zero
   `getaddrinfo_rc`, both `kind=connect` and `kind=getaddrinfo` entries).

**Verdict mapping.** All named tests executing and passing, zero leak counters,
empty clean egress audit and blocked negative egress yield `outcome: "held"`
with assumption `ppw-a1` `status: "held"`. Any runtime invariant assertion
failure carrying `INVARIANT VIOLATED:` or an external egress attempt during
clean tests yields `outcome: "violated"` with `ppw-a1` `status: "falsified"`.
Compiler diagnostics (`compilation failed: ...`), zero/missing executed tests,
timeouts, panics without the invariant marker, missing seed/markers and
tooling/environment failures yield `outcome: "infra_error"` with `ppw-a1`
`status: "unverified"`.
