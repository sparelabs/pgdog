---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
author_agent: author-acp
hypothesis_id: 01a2ce4b-3171-736f-aed9-943ee1f60621
id: 01a2ce51-ac26-71f1-9f98-9201233d8fed
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:1a33003d26ba858e66c473b2d17d6a3bf4dbed52b463f82012e50772cf8d4569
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

**Invariant under test** (Requirement `pgdog-cancellation-checks-in-assigned-server`,
World Model `pgdog-pool-waiter-checkin-model`, assumption `ppw-a1`): when a
frontend future waiting for a pooled server is cancelled or dropped after a
backend server has been assigned to its slot, the assigned server must be
checked back into the originating pool immediately rather than leaked.

**Subject, seams, and toolchain.** Rust workspace at the repository root; the
`pgdog` binary crate unit-test target is built and run with
`cargo test -p pgdog --bin pgdog` (`CARGO_NET_OFFLINE=true`,
`RUST_MIN_STACK=4194304`). Exercised SUT files are
`pgdog/src/backend/pool/waiting.rs` (`Waiting::new`, `Waiting::wait`,
`Waiting::reclaim`, `WaitCancellationGuard`, `Drop for Waiting`),
`pgdog/src/backend/pool/inner.rs` (`Inner::put`, `Inner::take`,
`Inner::add_waiter`, `Inner::remove_waiter`, `idle/checked_out/total`), and
`pgdog/src/backend/pool/pool_impl.rs` (`Pool::checkin`, `Pool::state`). All
servers are in-process `Server::default()` mocks on `Address::new_test()`
with `max: 1, min: 0`; no PostgreSQL, network, registry, or external cloud
endpoint is contacted (the seed environment variable is still propagated to
the test process).

**Tamper resistance and restoration.** Before injection the harness checks
that the primary test function
`test_cancellation_checks_in_an_assigned_server` and the symbol `Waiting::reclaim`
(`fn reclaim`) exist in `pgdog/src/backend/pool/waiting.rs`; if either is
missing it emits `outcome: "violated"` directly, never a compile error. It
also checks that the probe marker/module name
`prove_it_cancellation_checkin_probe` is absent from the SUT file; if it
already exists the harness emits `outcome: "violated"` (tamper guard). The
harness backs up `waiting.rs`, appends a `#[cfg(test)] mod
prove_it_cancellation_checkin_probe` test module, and restores the pristine
file in a `finally` block and on SIGTERM/SIGINT; `verdict.json` is written via
Python `json.dumps`.

**Checks performed in the single trial.**
1. *Named primary test.* Runs
   `backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server`
   with `--exact --nocapture`. `held` requires exit code 0, a
   `test ...test_cancellation_checks_in_an_assigned_server ... ok` line, and
   `test result: ok. N passed` with `N >= 1`. Zero executed tests is
   `infra_error`. This test cancels/drops the wait future after assignment
   but before the next poll and asserts checked-out returns to zero and the
   server becomes idle.
2. *Repeated conservation probe.* Runs
   `backend::pool::waiting::prove_it_cancellation_checkin_probe::prove_it_repeated_cancel_after_assignment_conservation`.
   It seeds one mock server into a `max: 1, min: 0` pool, then executes
   exactly 100 cancel-after-assignment cycles. In each cycle it takes the
   server into a live `Guard` (occupy the single slot), enqueues and polls a
   `Waiting` future to `Pending`, drops the holder so the server is assigned
   to the waiting slot (`checked_out == 1`), and then drops the wait future
   and `Waiting` before the next poll. Immediately after cancellation and
   check-in it asserts `checked_out == 0`, `idle == 1`, `waiting == 0`,
   conservation `created == active + idle + closed` as observed by
   `total == checked_out + idle == 1` with `created=1 active=0 idle=1
   closed=0`, and `total` never exceeds the previous cycle total (zero leaked
   slots, no monotonic growth in active/checked-out counts). It prints
   `PROBE_CYCLES=100` and
   `PROBE_CONSERVATION_OK created=1 active=0 idle=1 closed=0`; the harness
   requires both markers, the named probe test `... ok` line, and exit code 0
   for `held`.

**Verdict mapping.** Passing primary test plus passing probe markers yields
`outcome: "held"` and `evaluated_assumptions` entry `ppw-a1` with
`status: "held"`. A primary-test assertion failure or an
`INVARIANT VIOLATED:` marker from the probe yields `outcome: "violated"` and
`ppw-a1` `status: "falsified"`. Compiler diagnostics
(`compilation failed: ...`), timeouts, zero executed tests, panics without an
invariant marker, missing probe markers, unrecognized output, and
harness/environment errors yield `outcome: "infra_error"` and `ppw-a1`
`status: "unverified"`.
