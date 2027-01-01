---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/state.rs
- pgdog/src/backend/pool/guard.rs
author_agent: author-acp
hypothesis_id: 01a2ce91-b046-702b-90f8-486f72677605
id: 01a2ce97-5406-75c6-85de-3f2fc1f8ecfd
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:9f3178f2f6b2a9d6f6b7876f0c3f955c30f4406a043346d369c11a6bee724a88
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

## Methodology

**Invariant under test.** Goal `01a2c961-93ab-74e3-8097-eeba2c137bec`
(Requirement `pgdog-dropped-waiter-checks-in-server`, World Model
`pgdog-pool-waiter-checkin-model`, assumption `ppw-a1`) requires that when a
waiter is dropped after either a queued hand-off or an immediate hand-off
receives a backend connection, the handed-off server is returned to the pool
with zero slot leaks. The named primary test
`test_dropped_waiter_after_immediate_hand_off_checks_in_server` must pass;
the exact immediately handed-off server must be observed in the idle pool after
the waiter is dropped; active count must return to the pre-checkout value with
no waiter left registered; and conservation
`created == active + idle + closed` must hold with zero leaked slots immediately
after the drop.

**Subject and seams.** Rust workspace at repository root. The `pgdog` binary
crate unit-test target is built offline with
`cargo test -p pgdog --bin pgdog --no-run --offline --message-format=json-render-diagnostics`
(`CARGO_NET_OFFLINE=true`, `RUST_MIN_STACK=4194304`). SUT code exercised:
`pgdog/src/backend/pool/waiting.rs` (`Waiting::new`, `Waiting::drop`,
`Waiting::reclaim`, `Waiting::wait`/`WaitCancellationGuard::drop`),
`pgdog/src/backend/pool/inner.rs` (`Inner::add_waiter`, `Inner::put`,
`Inner::take`, `Inner::remove_waiter`, `Inner::maybe_check_in`,
`Inner::idle/idle_conns/checked_out/total`),
`pgdog/src/backend/pool/pool_impl.rs` (`Pool::checkin`, `Pool::state`),
`pgdog/src/backend/pool/state.rs`, and (for holder release in queued probes)
`pgdog/src/backend/pool/guard.rs`. Every server is an in-process
`Server::default()` mock (`Address::new_test()`); no PostgreSQL, TCP socket,
external network, or cloud endpoint is contacted.

**Preconditions, tamper resistance, and restoration.** Before injection the
harness reads `waiting.rs`, `inner.rs`, and `pool_impl.rs` and requires the
spec-named tests `test_dropped_waiter_after_immediate_hand_off_checks_in_server`
and `test_dropped_waiter_after_hand_off_checks_in_server`, plus the exercised
symbols `Waiting::reclaim` (`fn reclaim`), `Inner::remove_waiter`
(`fn remove_waiter`), `Inner::put` (`fn put`), and `Pool::checkin`
(`fn checkin`). A missing spec-named test or symbol is reported as `violated`
from this precondition step, never as a compile error. The harness requires the
probe marker/module `prove_it_immediate_handoff_probe` and its source file to be
absent before injection; if either already exists it reports `violated`
(bypass/tamper guard). It backs up `waiting.rs`, copies `harness/probe_test.rs`
to `pgdog/src/backend/pool/prove_it_immediate_handoff_probe.rs`, and appends a
`#[cfg(test)] mod prove_it_immediate_handoff_probe { include!(...); }`
declaration to `waiting.rs`. Injection is never skipped. The pristine
`waiting.rs` is restored and the probe file removed in a Python `finally`
block, on Python SIGTERM/SIGINT, and via the shell `trap ... EXIT INT TERM HUP`
over a pre-injection copy in `$PROVE_IT_OUTPUT_DIR`.

**Seeding.** `PROVE_IT_TRIAL_SEED` is read by `harness/run.py`; the plain
decimal `u64` trial seed is `(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + 1`
and is passed to every test process as `PROVE_IT_TRIAL_SEED`. Each injected
probe reads that environment variable, prints `PROBE_SEED seed=<n>`, and the
harness requires the printed value to equal the trial seed. In the immediate
hand-off probe the seed drives a SplitMix64 stream that chooses the per-iteration
idle-server count in `1..=4` (100 iterations), so another run with the same host
seed repeats the same input sequence. The trial seed is stored as a plain
decimal JSON integer in `verdict.json`.

**Per-trial checks (one trial per harness invocation).**
1. *Named primary immediate test, 3 consecutive runs.* Runs the compiled test
   binary with `--exact
   backend::pool::waiting::tests::test_dropped_waiter_after_immediate_hand_off_checks_in_server
   --show-output --test-threads=1`. Each run must exit `0`, print
   `test <name> ... ok`, and print `test result: ok. 1 passed; 0 failed`.
   Zero matched/executed tests is `harness_error`.
2. *Named sibling queued test, 1 run.* Same exact invocation for
   `backend::pool::waiting::tests::test_dropped_waiter_after_hand_off_checks_in_server`.
3. *Injected probe 1 — immediate hand-off exact-server/conservation, 100 seeded
   iterations.* Each iteration creates a fresh online `min=0` pool with
   `max=8` and `n` in `1..=4` mock `Server::default()` boxes, recording each
   server's allocation pointer, `BackendPid`, and `BackendKeyData`; puts all `n`
   idle; records pre-checkout active/idle counts; calls `Waiting::new` so the
   waiter receives an immediate hand-off inside `add_waiter`/`put`; requires
   active increased by 1, idle decreased by 1, and waiter queue length 0;
   identifies the exact handed-off server as the unique recorded identity no
   longer in idle; drops the `Waiting`; then under one pool lock requires:
   (a) active == pre-checkout active, (b) idle == pre-checkout idle,
   (c) `waiting` queue empty and length 0, (d) total == active + idle,
   (e) the idle pool contains the exact handed-off identity and the same `n`
   identities originally seeded exactly once each, and (f) per-iteration
   conservation `created=n == active + idle + closed` with `closed=0` and
   drift 0. Prints `IMMEDIATE_DROP_TRIALS 100`, `IMMEDIATE_DROP_OK 100`,
   `IMMEDIATE_DROP_LEAK_COUNTER n=0`, and
   `CONSERVATION_IMMEDIATE created=<sum> active=0 idle=<sum> closed=0 drift=0`.
4. *Injected probe 2 — queued cancellation and queued hand-off, 25+25
   iterations.* Each iteration runs two fresh subcases. (A) A holder `Guard`
   occupies the one mock server, a `Waiting` is enqueued behind it, the waiter
   is dropped while still queued; requires the waiter queue is empty (length 0),
   the held server remains active (active unchanged), idle 0, total 1,
   conservation drift 0; then drops the holder and requires the exact original
   server identity back in idle with active 0, idle 1, empty queue, drift 0.
   (B) The same setup but the holder is dropped while the waiter is queued so
   the server is handed off into the waiter's channel (active 1, idle 0,
   waiting 0); then the `Waiting` is dropped without polling the wait future,
   and the exact original server identity must be in idle with active 0, idle
   1, empty queue, total 1, conservation drift 0. Prints
   `QUEUED_CANCEL_TRIALS 25`, `QUEUED_HANDOFF_TRIALS 25`,
   `QUEUED_DROP_OK 50`, `QUEUED_DROP_LEAK_COUNTER n=0`, and
   `CONSERVATION_QUEUED created=50 active=0 idle=50 closed=0 drift=0`.
5. *Injected probe 3 — wait-future drop with `Waiting` alive, 25 iterations.*
   Holder occupies the server, a `Waiting` is queued, its `wait()` future is
   polled to `Pending`, the holder is dropped so the server is sent to the
   waiter's channel, then only the wait future is dropped while `Waiting`
   remains alive. Requires the exact original server identity in idle, active
   0, idle 1, empty queue, total 1, conservation drift 0; then drops the
   still-live `Waiting` and re-requires the same state with the exact identity
   and no double check-in/leak. Prints `QUEUED_WAIT_FUTURE_TRIALS 25`,
   `QUEUED_WAIT_FUTURE_OK 25`, `QUEUED_WAIT_FUTURE_LEAK_COUNTER n=0`, and
   `CONSERVATION_WAIT_FUTURE created=25 active=0 idle=25 closed=0 drift=0`.

Each test-binary invocation has a 120 s timeout and the build a 600 s timeout,
both shorter than `trial_timeout_seconds: 900`.

**Verdict mapping.** All primary/sibling tests and all three injected probes
must exit 0, show their named `test <name> ... ok` line, and print
`test result: ok. 1 passed; 0 failed`; all required count/leak markers must be
present and every conservation marker must parse with `created>0`, `closed=0`,
`drift=0`, and `created == active + idle + closed`. This yields
`outcome: "held"` with assumption `ppw-a1` `status: "held"`. A named test
failing with `INVARIANT VIOLATED:` (or its own assertion panic, including the
named primary test) yields `outcome: "violated"` with `ppw-a1`
`status: "falsified"`. Compiler diagnostics (`compilation failed: ...`),
zero/missing executed tests, timeouts, missing markers, panics without an
invariant assertion, build/tooling failures, and any unrecognized output yield
`outcome: "harness_error"` with `ppw-a1` `status: "unverified"`.
