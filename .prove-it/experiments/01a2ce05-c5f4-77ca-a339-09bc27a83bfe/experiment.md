---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/guard.rs
- pgdog/src/backend/pool/mod.rs
author_agent: author-acp
hypothesis_id: 01a2cd5b-7540-701e-9959-dee5a7daa774
id: 01a2ce05-c5f4-77ca-a339-09bc27a83bfe
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:27428460aa7cb7906d43a61337bc4411e79ff052a12731ce7b60efb73c619290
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

**Invariants under test.** Goal `01a2c2c8-a66e-74a9-a5a9-a64dfd63f981` requires
(1) a mechanically armed zero-cloud egress guard around the reproduced
cancellation test, (2) `test_cancellation_checks_in_an_assigned_server`
passing 20/20 consecutive runs with an empty egress audit log, (3) an
occupy/release conservation oracle reporting `created == active + idle + closed`
and `|Taken| == active` across 1000 seeded randomized mock-backend trials with
zero drift, (4) `checked_out == 0` and `idle == 1` in 100/100 separate `max=1`
harness runs after the assigned waiter future is dropped, (5) a negative control
in a deliberately reverted build (check-in replaced by an always-error result)
that emits a non-zero leak counter, and (6) a structured result record with
pass/fail, counts, commit sha, image digest, and poll traces. Requirement
`pgdog-cancellation-checks-in-assigned-server` and World Model
`pgdog-pool-waiter-checkin-model` assumption `ppw-a1` are exercised by the same
pool probes and the primary test.

**Subject and toolchain.** Rust workspace at repository root; the `pgdog` binary
crate test target is built with
`cargo test -p pgdog --bin pgdog --no-run --offline --message-format=json-render-diagnostics`.
SUT files exercised are `pgdog/src/backend/pool/waiting.rs`
(`Waiting::new`/`wait`/`reclaim`, `WaitCancellationGuard`),
`pgdog/src/backend/pool/inner.rs` (`put`, `take`, `add_waiter`, `idle`,
`checked_out`, `total`), `pgdog/src/backend/pool/pool_impl.rs` (`checkin`,
`state`), `pgdog/src/backend/pool/guard.rs` (`Guard` checkout/drop check-in),
and the temporary probe declaration appended to
`pgdog/src/backend/pool/mod.rs`. All servers are in-process
`Server::default()` mocks on `Address::new_test()`; no PostgreSQL server,
registry, or external endpoint is needed by the tests.

**Mechanical zero-cloud egress guard.** `harness/egress_guard.c` is compiled
once per harness run into an `LD_PRELOAD` shared library and loaded into every
test and negative-control process via `LD_PRELOAD`, with
`PROVE_IT_EGRESS_LOG` and `PROVE_IT_EGRESS_ARMED_LOG` per run/batch. A
constructor appends `EGRESS_GUARD_ARMED pid=...` to the armed log so the harness
verifies the guard actually loaded in each process. The library deny-by-default
intercepts `connect`, `sendto`, `sendmsg`, and `getaddrinfo`: only loopback
(`127.0.0.0/8`, `::1`, v4-mapped loopback) and `AF_UNIX` destinations are
allowed; any other IPv4/IPv6 address or hostname is refused and logged as
`EGRESS_BLOCKED kind=...` in the audit log. A clean guarded batch requires the
armed log to show the expected number of loaded processes and the audit log to
contain zero `EGRESS_BLOCKED` lines; any non-empty clean audit log is treated as
a failed (violated) run.

**Egress negative check.** `harness/egress_negative.c` is compiled into a helper
that calls `connect(203.0.113.10:443)` and
`getaddrinfo("storage.googleapis.com", "443")`. It runs under the same
`LD_PRELOAD` guard with its own audit log. The harness verifies the log is
non-empty (so the guard fails that run), contains both `kind=connect` and
`kind=getaddrinfo`, the helper reported `connect_rc=-1` with `ECONNREFUSED`
(errno 111), and `getaddrinfo_rc != 0`. If the simulated external call is not
blocked, the trial is `violated`.

**Tamper resistance and restoration.** Before injection the harness requires
the probe marker `prove_it_zero_cloud_probe` to be absent from
`pgdog/src/backend/pool/mod.rs` and the probe file not to exist (otherwise
`outcome: "violated"`). Before compiling it checks that the required primary
test function `test_cancellation_checks_in_an_assigned_server` exists in
`waiting.rs`; a missing symbol is `outcome: "violated"`, never a compile error.
It backs up `mod.rs` and `waiting.rs`, injects
`#[cfg(test)] mod prove_it_zero_cloud_probe;` plus `harness/probe_test.rs` into
`pgdog/src/backend/pool/`, builds and copies a clean test binary, then mutates
`waiting.rs` by replacing the reclaim check-in call `pool.checkin(server)` with
`Err::<(), Error>(Error::Offline)` (an always-error result so the received
server is dropped), builds and copies that negative-control binary, and
restores the pristine files in Python `finally` and a shell `trap ... EXIT` on
every path. If the check-in call is already absent before mutation (e.g. a
pre-broken SUT), the harness does not report an infrastructure error: it reuses
the clean binary as the reverted build, and the primary test exposes the broken
invariant. All temporary files live under a `/tmp` work directory;
`verdict.json` is written with `python3` `json.dumps` on every path.

**Seeding.** `PROVE_IT_TRIAL_SEED` is passed into every test process. Trial `i`
(`i = 1..3`) uses the bounded literal seed
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + i`. The injected tests read that
environment variable, print `PROBE_SEED seed=<n>`, and use a seeded SplitMix64
PRNG. The harness requires the printed seed to equal the trial seed, so another
run with the same host seed repeats the same inputs. Each trial records its
derived seed as a plain decimal `u64` literal in `verdict.json`.

**Per-trial checks (three trials, reusing the clean and negative-control
binaries).**
1. *Primary test 20/20 under the armed guard.* The clean binary runs
   `backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server`
   (`--exact --test-threads=1 --nocapture`) 20 consecutive times under
   `LD_PRELOAD` with a fresh empty audit log. Every invocation must exit `0`
   and print `test result: ok. 1 passed; 0 failed`; the harness counts 20/20
   passes, requires the armed log to contain at least 20 `EGRESS_GUARD_ARMED`
   lines, and requires the audit log to be empty. Zero matched tests is
   `infra_error`; a failed primary assertion is `violated`.
2. *1000 randomized occupy/release oracle trials.*
   `prove_it_oracle_1000_occupy_release` creates one online mock pool with
   seeded `max` in `4..=8`, injects up to `max` `Server::default()` mocks as
   needed, and performs 1000 seeded occupy/release operations using `Guard`
   checkout/drop or direct mock `Inner::put`/`take`. After every trial it checks
   `created == active + idle + closed`, `|Taken| == active`,
   `total == created - closed`, and per-trial drift `0`. It prints
   `ORACLE_TRIALS 1000`, `ORACLE_CONSERVATION_OK 1000`, `ORACLE_TAKEN_OK 1000`,
   `ORACLE_DRIFT 0`, `ORACLE_LEAK_COUNTER n=0`, and 1000 `ORACLE_ROW ...` lines.
   The harness parses and validates all 1000 rows and the summary counts; an
   assertion failure is `violated`, while missing rows/counts in a passing run
   are `infra_error`.
3. *100/100 dropped-waiter `max=1` harness runs.*
   `prove_it_dropped_future_max1_state` is run 100 separate times (100 test
   processes) under the armed guard. Each process builds a `max=1` online mock
   pool, occupies the single slot with a mock `Guard`, enqueues a waiter, polls
   the wait future to pending, drops the holder so the mock server is assigned,
   then drops the wait future and `Waiting`. It prints `POLL_TRACE` lines for
   the pending/handoff/after-drop stages and
   `MAX1_RUN_STATE checked_out=0 idle=1`. Every run must exit `0`, print
   `test result: ok. 1 passed; 0 failed`, and report `checked_out == 0` and
   `idle == 1`; the harness counts 100/100 and requires at least 100 armed log
   lines and an empty audit log.
4. *Negative control in the deliberately reverted build.* The negative-control
   binary (check-in replaced by an always-error result in `Waiting::reclaim`)
   runs `prove_it_negative_control_dropped_future_oracle` under the armed guard
   in the same `max=1` drop scenario. The harness requires that process to fail
   with the probe marker `INVARIANT VIOLATED:` and a parsed
   `LEAK_COUNTER n=<positive>` line, and records that non-zero leak counter. If
   the reverted build passes, or fails without a non-zero leak counter, the
   trial is `violated` (or `infra_error` for unrecognized output).
5. *Structured result record.* Each trial writes `result_trial_<i>.json` with
   `pass`/`fail`, all counts above, `commit_sha` (git HEAD when available, else
   `PROVE_IT_COMMIT_SHA`, else the requirement-declared baseline
   `e51f3d6caa34a75537b860e289af6cd63d48af8e`, with a `commit_sha_source`
   field), `source_commit` `20c05dde`, the requirement-declared image digest
   `sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`,
   egress guard armed/audit/negative-check fields, and the collected
   `POLL_TRACE` strings. The harness reads the JSON back and validates the
   required fields and counts before emitting the verdict; the file is listed
   in `verdict.json` artifacts.

**Verdict mapping.** A clean baseline where all five conditions pass reports
`outcome: "held"` per trial; `evaluated_assumptions` entry `ppw-a1` has
`status: "held"`. A failed primary assertion, a probe `INVARIANT VIOLATED:`
assertion, a non-zero drift/leak counter on the clean build, an unblocked or
unarmed egress negative check, a non-empty clean egress audit log, a negative
control that fails to produce a non-zero leak counter in the reverted build, or
a missing structured record reports `outcome: "violated"` and `ppw-a1`
`status: "falsified"` when the pool invariant failed. Compile diagnostics
(`compilation failed: ...`), zero matched tests, timeouts, panics without an
invariant marker, missing guard compilation/tooling, unrecognized output, and
harness/environment errors report `outcome: "infra_error"`.
