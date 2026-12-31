---
affected_paths:
- pgdog/src/backend/pool/waiting.rs
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/pool_impl.rs
- pgdog/src/backend/pool/guard.rs
author_agent: author-acp
hypothesis_id: 01a2ce59-0a91-7539-aae3-e1498bac240e
id: 01a2ce5f-dc26-7244-9d4f-cfc361b2a391
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:44647a6247f97eabde6e1b1fd2c24019db59431c2f61404260f34c5221530039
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

**Invariant under test** (Requirement `pgdog-cancellation-checks-in-assigned-server`,
World Model `pgdog-pool-waiter-checkin-model`, assumption `ppw-a1`, Goal
`01a2ce4a-5238-70cd-9b59-a30dc1a37741`): an assigned pooled server must be
checked back into the correct live pool generation exactly once, with zero
leaks and conservation across `FORCE_RELOAD` pool movement and drop-only
waiter cancellation. The experiment covers queued and immediate hand-off,
dropping only the wait future while keeping `Waiting` alive, assignment
followed by pool movement, post-handoff check-in after movement, and a
two-hop moved-generation chain (`A -> B -> C`) that fences a stale waiter on
`A` from checking into superseded generations `A` or `B`.

**Subject and seams.** Rust workspace at repository root; the `pgdog` binary
crate unit-test target is built/run offline with `cargo test -p pgdog --bin
pgdog` (`CARGO_NET_OFFLINE=true`, `RUST_MIN_STACK=4194304`). SUT files
exercised are `pgdog/src/backend/pool/waiting.rs` (`Waiting::new`,
`Waiting::wait`, `Waiting::drop`, `WaitCancellationGuard::drop`,
`Waiting::reclaim`), `pgdog/src/backend/pool/inner.rs` (`Inner::put`,
`Inner::take`, `Inner::add_waiter`, `Inner::remove_waiter`,
`Inner::move_conns_to`, `Inner::maybe_check_in` forwarding and `total/idle/
checked_out`), `pgdog/src/backend/pool/pool_impl.rs` (`Pool::checkin`,
`Pool::move_conns_to`, `Pool::state`), and `pgdog/src/backend/pool/guard.rs`
(`Guard` check-in on drop). All servers are in-process `Server::default()`
mocks with `Address::new_test()`; no PostgreSQL, TCP connection, registry, or
external cloud endpoint is contacted.

**Preconditions, tamper resistance, and restoration.** Before injection the
harness reads `waiting.rs`, `inner.rs`, and `pool_impl.rs` and requires the
primary test symbol `test_cancellation_checks_in_an_assigned_server`,
`Waiting::reclaim` (`fn reclaim` in `waiting.rs`), `Inner::maybe_check_in`
(`fn maybe_check_in` in `inner.rs`), and `Pool::move_conns_to` (`fn
move_conns_to` in `pool_impl.rs`); if any is missing it emits `violated` from
that precondition step rather than a compile error. It also requires the probe
marker/module `prove_it_goal_probe` to be absent from `waiting.rs` and the
probe file to be absent; if the marker already exists it emits `violated`
(tamper guard). It backs up `waiting.rs`, appends `#[cfg(test)] mod
prove_it_goal_probe { ... }` from `harness/probe_test.rs` to `waiting.rs`, and
restores the pristine file in a Python `finally` block, on SIGTERM/SIGINT, and
via a shell `trap ... EXIT` over a pre-injection copy in
`$PROVE_IT_OUTPUT_DIR`; injection is never skipped.

**Seeding.** `PROVE_IT_TRIAL_SEED` is read by `harness/run.py`; the plain
decimal `u64` trial seed is `(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + 1`
and is passed to every cargo/test process as `PROVE_IT_TRIAL_SEED`. The
injected randomized probe reads that environment variable, uses a SplitMix64
PRNG for its 1000 trials' `max` (1..=3), initial mock-server count, optional
initial holder guard, and 0/1/2 pool-move choices, and prints
`PROBE_SEED seed=<n>`; the harness requires that printed value to equal the
trial seed. The seed is emitted as a plain decimal integer in `verdict.json`.

**Per-trial checks (single trial per harness invocation).**
1. *Named primary test.* Runs `cargo test -p pgdog --bin pgdog
   backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server
   -- --exact --show-output --test-threads=1`. `held` for this step requires exit
   code 0, a `test <name> ... ok` line, and `test result: ok. 1 passed; 0
   failed`; zero executed tests is `infra_error`. The test drops the waiting
   future after assignment but before its next poll and asserts
   `checked_out == 0`, `idle == 1`, and `total == checked_out + idle`.
2. *Injected probe suite.* Runs the compiled test target with filter
   `backend::pool::waiting::prove_it_goal_probe::` and requires exit code 0,
   all six named probe tests shown as `... ok`, and `test result: ok. 6
   passed; 0 failed`:
   - `prove_it_queued_drop_future_only_100`: 100 fresh `max=1, min=0` pools;
     occupy the slot with a `Guard`, enqueue a `Waiting` waiter and poll its
     wait future to `Pending`, drop the holder so the server is assigned
     (`checked_out == 1, waiting == 0`), drop **only** the wait future while
     `Waiting` stays alive, assert `checked_out == 0, idle == 1, waiting ==
     0, total == 1` immediately, then drop `Waiting` and re-assert no double
     check-in/leak. Prints `QUEUED_DROP_FUTURE_RUNS 100`,
     `QUEUED_DROP_FUTURE_OK 100`, `QUEUED_DROP_FUTURE_LEAK_COUNTER n=0`.
   - `prove_it_immediate_drop_waiting_100`: 100 fresh `max=1` pools with one
     idle mock; `Waiting::new` immediately assigns the server
     (`checked_out == 1, idle == 0, waiting == 0`); dropping `Waiting` must
     leave `checked_out == 0, idle == 1, waiting == 0, total == 1`; also 100
     immediate normal hand-offs (`wait().await` returns a `Guard`) whose
     guard drop leaves `checked_out == 0, idle == 1, total == 1`. Prints
     `IMMEDIATE_DROP_WAITING_RUNS 100`, `IMMEDIATE_DROP_WAITING_OK 100`,
     `IMMEDIATE_DROP_WAITING_LEAK_COUNTER n=0`.
   - `prove_it_move_assignment_conservation_100`: 100 fresh source/destination
     `max=3` pools; two holders occupy two mock servers, a waiter is enqueued
     and a holder dropped so one server is assigned to the waiter, then a
     third mock is injected idle (`checked_out=2, idle=1, total=3`). Source is
     moved into destination (`source.move_conns_to(destination)`) and source
     and destination conservation is asserted (`source total == 0`,
     `destination total == 3`). Dropping only the wait future must check the
     assigned server into the destination exactly once
     (`destination checked_out=1, idle=2, waiting=0, total=3`), dropping
     `Waiting` must not change counts, and dropping the remaining holder must
     end with `destination checked_out=0, idle=3, total=3` and zero leak.
     Prints `MOVE_CONSERVATION_RUNS 100`, `MOVE_CONSERVATION_OK 100`,
     `MOVE_CONSERVATION_LEAK_COUNTER n=0`.
   - `prove_it_post_handoff_checkin_after_move_100`: 100 fresh source/
     destination `max=1` pools across 50 queued + 50 immediate hand-offs where
     the waiter completes `wait().await` and receives a live `Guard`; after
     `source.move_conns_to(destination)` the destination holds the checked-out
     server (`checked_out=1, total=1`, source total 0); dropping that Guard
     checks it into the destination exactly once (`checked_out=0, idle=1,
     total=1`, source total 0). Prints `POST_HANDOFF_MOVE_RUNS 100`,
     `POST_HANDOFF_MOVE_OK 100`, `POST_HANDOFF_MOVE_LEAK_COUNTER n=0`.
   - `prove_it_generation_fence_chain_100`: 100 fresh `max=1` pools `A, B, C`;
     a server assigned to a waiter on `A` is moved `A -> B -> C`; dropping the
     stale wait future must forward check-in through `A` and `B` into `C`
     exactly once (`A total=0`, `B total=0`, `C checked_out=0, idle=1, total=1`),
     dropping `Waiting` must not double check-in, and `Waiting::new` on
     superseded `A` must return `Error::Offline`. Prints
     `GENERATION_FENCE_RUNS 100`, `GENERATION_FENCE_OK 100`,
     `GENERATION_FENCE_LEAK_COUNTER n=0`.
   - `prove_it_random_movement_conservation_1000`: 1000 seeded trials with
     `max` 1..=3, 0..=max injected mocks, randomized initial holder guard,
     waiter polled to `Pending` or immediate `Ready` Guard, optional assignment
     before movement, and random 0/1/2-hop moves `source -> mid -> dest`;
     after each move the sum of all pool totals must equal the created count;
     after dropping the wait future, `Waiting`, and all Guards, every pool must
     have `checked_out=0, waiting=0`, only the final generation may hold the
     servers, final idle must equal the trial's created count, and aggregate
     `RANDOM_IDLE_TOTAL == RANDOM_CREATED_TOTAL` with zero checked-out/leaked/
     closed servers. Prints `RANDOM_RUNS 1000`, `RANDOM_OK 1000`,
     `RANDOM_CREATED_TOTAL <n>`, `RANDOM_IDLE_TOTAL <n>`,
     `RANDOM_CHECKED_OUT_TOTAL 0`, `RANDOM_CLOSED_TOTAL 0`,
     `RANDOM_LEAK_COUNTER n=0`.
   On any failed invariant assertion the probe prints a specific
   `INVARIANT VIOLATED: <what>` line and panics.

**Verdict classification.** `held` requires the primary test to pass and all
six probe tests to pass with every required run/ok/seed/conservation marker
present and matching (100/100 each deterministic probe, 1000/1000 randomized
trials); `ppw-a1` is reported `held`. `violated` requires the primary test to
fail on its own assertion, or a probe to emit `INVARIANT VIOLATED:` (including
tamper/required-symbol preconditions); `ppw-a1` is reported `falsified`.
Everything else is `infra_error` with `ppw-a1` `unverified`: compiler
diagnostics (`compilation failed: ...`), timeouts, missing/malformed markers or
test lines, zero executed tests, panics outside the invariant assertion, and
unrecognized output.

## Limits

- The repository snapshot has no `.git` metadata and the isolated VM has no
  registry access, so git checkout/provenance checks and pulling the pinned
  image by digest are not re-executed; the experiment exercises the declared
  PgDog source on the present tree.
- Behavior is driven through PgDog's internal `Pool`/`Waiting`/`Guard`/
  `Inner::move_conns_to` API with in-process mock servers rather than a live
  PostgreSQL backend or client protocol connection.
- The experiment does not itself mutate the SUT for a runtime negative control;
  falsifiability is demonstrated during authoring by running the same harness
  on a `/tmp` copy with `Waiting::reclaim` check-in removed (and by the
  `INVARIANT VIOLATED` assertions in the probes).
