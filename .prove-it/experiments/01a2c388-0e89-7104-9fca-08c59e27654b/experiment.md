---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/guard.rs
- pgdog/src/backend/pool/mod.rs
author_agent: qwen4-author-acp
hypothesis_id: 01a2c2c9-12c2-75cf-a6d1-1a2e2b37e458
id: 01a2c388-0e89-7104-9fca-08c59e27654b
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:0ff163d7c2a084a1e08bf0313eaf62e50f2be87a64420a70e796d632835cb70d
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
assumption `ppw-a1`, requirement `pgdog-cancellation-checks-in-assigned-server`):
when a frontend future waiting for a pooled server is cancelled or dropped
after a backend server has been assigned to its slot, PgDog must check that
server back into the pool immediately with zero leaked slots. In particular,
dropping only the waiting future while the `Waiting` handle stays alive must
still reclaim the assigned server through `WaitCancellationGuard::drop`; it
must not rely on `Waiting::drop` to mask the leak. The experiment also checks
the Goal conditions: the named repository primary test passing 20/20
consecutive runs, pool conservation over 1000 randomized occupy/release trials,
100/100 max=1 dropped-waiter runs with `checked_out == 0, idle == 1`, a
negative control with check-in removed that emits non-zero leak counters, and
an emitted structured result record carrying pass/fail, counts, pinned commit
SHA, image digest, and poll traces.

**Subject and seams.** Rust workspace at repo root; the `pgdog` binary crate is
built with `cargo test -p pgdog --bin pgdog --no-run
--message-format=json-render-diagnostics` (`CARGO_NET_OFFLINE=true`,
`CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=4`). SUT files exercised:
`pgdog/src/backend/pool/waiting.rs` (`Waiting::drop`, `Waiting::wait`,
`WaitCancellationGuard::drop`, `Waiting::reclaim`),
`pgdog/src/backend/pool/inner.rs` (`Inner::put`, `Inner::take`,
`Inner::add_waiter`, `Inner::maybe_check_in`, `Inner::total/idle/checked_out`),
`pgdog/src/backend/pool/pool_impl.rs` (`Pool::checkin`, `Pool::state`),
`pgdog/src/backend/pool/guard.rs` (`Guard::drop`), and
`pgdog/src/backend/pool/mod.rs` (temporary probe module declaration). All test
servers are in-process `Server::default()` mocks with `Address::new_test()`;
no PostgreSQL, registry, or network connection is opened.

**Tamper resistance.** Before injection the harness requires that the probe
marker/module `prove_it_cancellation_oracle_probe` does not already occur in
`pgdog/src/backend/pool/mod.rs` and that the probe file does not already exist
(otherwise `violated`), and that the spec-named function
`test_cancellation_checks_in_an_assigned_server` exists in `waiting.rs`
(otherwise `violated`). It backs up `mod.rs` and `waiting.rs`, appends
`#[cfg(test)] mod prove_it_cancellation_oracle_probe;` to `mod.rs`, and copies
`harness/probe_test.rs` into place. The pristine files are restored in both
Python `finally` and shell `trap ... EXIT` handlers; restore always runs even
on failure or timeout.

**Seeding.** `PROVE_IT_TRIAL_SEED` is read by `harness/run.py`. Trial `i`
(`i = 1..3`) uses the bounded integer seed
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + i`, which is passed to every
test process as `PROVE_IT_TRIAL_SEED`. The oracle probes read that env var and
the conservation oracle uses a SplitMix64 PRNG to choose each trial's `max`
(1–3), step count (2–7), and operation sequence, so rerunning with the same
host seed repeats the same inputs. Each probe test prints `PROBE_SEED seed=<n>`
and the harness checks it equals the trial seed.

**Per-trial checks (three trials).**
1. *Primary test 20/20.* The compiled pgdog test binary is invoked 20
   consecutive times with exact filter
   `backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server`.
   Every run must exit `0`, show `test result: ok. 1 passed; 0 failed`, and
   therefore execute exactly the named test; 20/20 is required.
2. *Oracle conservation 1000 trials.* The injected test
   `prove_it_oracle_conservation_1000` runs 1000 randomized occupy/release/
   close trials on mock servers. Each trial maintains oracle counters
   `created` (mock servers injected), `active` (live `Guard` holders), and
   `closed` (servers deliberately marked error and discarded on check-in), and
   reads pool `state().idle` and `state().checked_out` (`|Taken|`). After every
   operation and after a drain it asserts `|Taken| == active` and
   `created == active + idle + closed`. On any drift it prints
   `LEAK_COUNTER n=<non-zero>` and panics with `INVARIANT VIOLATED: ...`;
   otherwise it prints `ORACLE_TRIALS 1000`, `ORACLE_CHECKS <n>`,
   `ORACLE_DRIFT 0`, `ORACLE_CONSERVATION created=... active=... idle=...
   closed=...`, and `ORACLE_LEAK_COUNTER n=0`. The harness requires all of
   these, at least 1000 checks, and the conservation equation.
3. *Combined drop check-in 100/100.* The injected test
   `prove_it_drop_100_max1` runs 100 fresh `max=1, min=0` pools. Each holds the
   single mock server with a `Guard`, enqueues a `Waiting` waiter and polls its
   `wait()` future to `Pending`, drops the holder so the server is assigned to
   the waiter (`checked_out == 1, waiting == 0`), then drops the wait future and
   the `Waiting` handle before the next poll. It requires `checked_out == 0,
   idle == 1, total == 1, waiting == 0` and prints one `POLL_TRACE` line per run
   plus `DROP_RUNS 100`, `DROP_OK 100/100 checked_out=0 idle=1`, and
   `DROP_LEAK_COUNTER n=0`. Any leak prints `LEAK_COUNTER n=<non-zero>` and
   panics with `INVARIANT VIOLATED: ...`.
4. *Wait-future-only drop check-in 100/100.* The injected test
   `prove_it_wait_future_only_drop_100` runs 100 fresh `max=1, min=0` pools
   through the same hand-off, then drops **only** the pinned `wait()` future
   while keeping the `Waiting` handle alive. Immediately after the future drop
   it requires `checked_out == 0, idle == 1, total == 1, waiting == 0` (so the
   reclaim must have come from `WaitCancellationGuard::drop`, not from
   `Waiting::drop`). It then drops the now-disarmed `Waiting` handle and
   requires `checked_out == 0, idle == 1, total == 1` again (no double
   check-in). It prints one `WAIT_FUTURE_TRACE` line per run plus
   `WAIT_FUTURE_RUNS 100`, `WAIT_FUTURE_OK 100/100 checked_out=0 idle=1`, and
   `WAIT_FUTURE_LEAK_COUNTER n=0`; any leak prints `LEAK_COUNTER
   n=<non-zero>` and panics with `INVARIANT VIOLATED: ...`. This condition
   specifically kills a mutant that inverts the `WaitCancellationGuard`
   `armed` condition so future cancellation does not reclaim, because the
   still-live `Waiting` handle cannot mask the leak.
5. *Zero-egress audit.* `harness/egress_guard.c` is compiled at run time into
   a shared library that intercepts `connect()` for `AF_INET`/`AF_INET6` and
   logs any attempt to `egress_audit.log`; test processes run with it via
   `LD_PRELOAD`. The harness requires this log to stay at zero bytes after
   every primary/oracle/drop/wait-future-only/negative-control group and
   reports `egress_external_calls=0`.

**Negative control (condition 4).** Only if all three clean trials hold, the
harness rewrites `waiting.rs` so `Waiting::reclaim` receives the assigned
server but skips `pool.checkin(server)` (the check-in is removed), rebuilds the
test binary, restores `waiting.rs` immediately, and runs both
`prove_it_drop_100_max1` and `prove_it_wait_future_only_drop_100` against the
mutated binary. Both runs must fail with `INVARIANT VIOLATED:` and a
`LEAK_COUNTER n=<k>` with `k > 0`; those `k` values are recorded in the result
record (combined and wait-future-only, plus their sum). If either mutated run
passes, or fails without a non-zero leak counter, the experiment emits
`infra_error` because the instrument has not demonstrated it can fail.

**Structured result record (condition 5).** Every invocation writes
`result_record.json` in `$PROVE_IT_OUTPUT_DIR` containing `pass`, per-trial
outcomes, counts (`primary_runs/passed`, `oracle_trials/checks/drift/created/
closed`, `drop_runs/ok`, `wait_future_only_runs/ok`, negative-control leak
counters), all 100 combined-drop and 100 wait-future-only poll traces per
trial, egress audit status, and `baseline` with the pinned exact strings
`commit_sha = e51f3d6caa34a75537b860e289af6cd63d48af8e`,
`source_commit = 20c05dde`, `image_digest =
sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`,
the full image reference, and the provenance mapping from source commit
`20c05dde` to rebased commit `e51f3d6c...`. The harness reloads and checks
that JSON and the commit/digest strings survive. This artifact is listed in
`artifacts` for milestones M2–M7.

**Verdict classification.**
- `held`: all three trials ran all checks above and passed (20/20 primary,
  1000 oracle trials with zero drift, 100/100 combined drop runs, 100/100
  wait-future-only drop runs), egress log empty, and the negative control
  emitted non-zero leak counters on both drop oracles.
- `violated`: a probe test failed on its own `INVARIANT VIOLATED:` assertion
  about the cancellation/check-in conservation invariant, the repository
  primary test failed on its own assertion, the required primary test symbol is
  missing, or the tamper guard found the probe module already present.
- `infra_error`: everything else, including Cargo/toolchain or probe
  compilation failures (`compilation failed: ...`), missing files, timeouts,
  zero tests executed, missing/incorrect count markers, non-empty egress audit
  log, negative-control build failure or survival, and unrecognized output.

`ppw-a1` is reported in `evaluated_assumptions` as `held`, `falsified`, or
`unverified` with the trial summary as evidence.

## Limits

- The repository snapshot contains no `.git` metadata and the isolated VM has
  no registry access, so the Git checkout/clean-tree check, provenance mapping
  derivation from Git history for source commit `20c05dde`, and pulling the
  pinned image by digest are not re-executed here. The exact pinned baseline
  strings and provenance mapping are embedded in the structured
  `result_record.json` and checked there; the experiment exercises the declared
  PgDog source behavior for the Goal's test conditions.
- Pool behavior is driven through PgDog's internal `Pool`/`Waiting`/`Guard`
  API with in-process mock servers, not over a client connection or with live
  PostgreSQL. No real GCP or external cloud endpoint is contacted.
- The negative control mutates one check-in call (`pool.checkin(server)` in
  `Waiting::reclaim`); other pool closure paths (for example maintenance or
  FORCE_RELOAD pool moves) are not mutated in this experiment.
