---
affected_paths:
- pgdog/src/backend/pool/inner.rs
- pgdog/src/backend/pool/recovery.rs
- pgdog/src/backend/pool/mod.rs
- pgdog/src/backend/pool/guard.rs
- pgdog/src/backend/pool/cleanup.rs
author_agent: qwen4-author-acp
hypothesis_id: 01a2bccc-e1bc-75c4-97dd-0b42bbe72c13
id: 01a2bf16-4612-7203-8da1-d7a4f35b5f23
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:7858106182bb23f5361eea4dd4f998d8c6ef4f0b8cfd9c135b349795f1f4bb3a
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

**Invariant under test** — Goal `01a28ccb-a45d-72a6-9c42-a4ff6bbcc537` (M4),
requirement `pgdog-abandoned-wal-stream-skips-recovery`, and World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`: a replication pool
has effective `min() == 0`, keeps zero idle walsenders, closes replication
connections on check-in via the `DisconnectReason::ReplicationMode` branch
before `can_check_in` idle reuse, and does not run recovery on an abandoned WAL
connection.

**Environment (local-only, zero external network/GCP).** The harness starts
its own ephemeral PostgreSQL from the locally installed `initdb`/`pg_ctl`
binaries in a temporary directory on `127.0.0.1:5432` with
`wal_level=logical`, `max_wal_senders=50`, `max_replication_slots=50`, creates
user/database `pgdog`, and stops/removes the cluster on exit. If the port is
already in use, the result is `infra_error`. All traffic stays on loopback; no
GCP or external services are used.

**SUT injection and tamper resistance.** `harness/run.sh` invokes
`harness/run.py`. Before injection the harness checks that the probe module
marker `prove_it_m4_idle_probe` and probe file do not already exist in the SUT
(pre-existing marker/module => `violated` tamper guard), and that the
spec-named primary test function `test_abandoned_wal_stream_skips_recovery`
exists in `pgdog/src/backend/pool/recovery.rs` (missing => `violated`). It
backs up `pgdog/src/backend/pool/{mod,inner,recovery}.rs`, adds
`pgdog/src/backend/pool/prove_it_m4_idle_probe.rs`, appends a
`#[cfg(test)] mod prove_it_m4_idle_probe;` declaration to `pool/mod.rs`, and
restores all modified files and removes the probe in both Python `finally` and
shell `trap ... EXIT` handlers. It then runs
`cargo test -p pgdog --bin pgdog --no-run` (timeout 600 s). Compiler
diagnostics are classified as `infra_error` (`compilation failed: ...`), never
`violated`.

**Three seeded trials.** Per-trial seed is
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1_000_003 + trial` (plain bounded `u64`) and
is exported as `PROVE_IT_TRIAL_SEED` to every test process. The probe reads it
to choose the configured minimum of the cycle test (1 to 4) and how long each
stream stays open before abandonment (0 to 30 ms). Each trial runs these tests
one at a time by exact name, on current-thread Tokio runtimes:

1. `prove_it_m4_min_is_zero`: asserts `PoolInner::min() == 0` for 15
   combinations of configured minimum (1 to 5), role (`Primary`, `Replica`,
   `Auto`) and role-specific minimums in replication mode; control: the same
   configuration without replication mode has a minimum above 0.
2. `prove_it_m4_branch_order`: checks in a replication connection for which
   `can_check_in()` is true (idle reuse would accept it) and one with an open
   WAL stream for which it is false. Both must be logged as closed with
   `DisconnectReason::ReplicationMode`, with `idle == 0` and
   `out_of_sync == 0`. If the `can_check_in` branch ran first, the first would
   become idle and the second would count as out of sync. Control: an ordinary
   connection in the same state becomes idle.
3. `prove_it_m4_cycles`: 20 open/abandon cycles on one replication-mode pool
   with a configured minimum. Each cycle checks out and drops a connection
   without a stream, then checks out another, creates a temporary logical slot,
   sends `START_REPLICATION`, reads the CopyBoth `'W'` response, verifies the
   active backend is visible in `pg_stat_activity` as a `walsender` with
   application name `PgDog`, and drops the connection. In every cycle:
   - `min()` is 0 before, during and after (`assert_min` in each cycle);
   - `checked_out == 0` at the next synchronous statement after drop (a
     recovery task cannot have run by then on a current-thread runtime);
   - idle-set size `idle == 0` immediately after drop and again after 450 ms
     (longer than the 333 ms maintenance tick), and `total == 0`;
   - the walsender pid leaves `pg_stat_activity` within 5 s;
   - the trace log shows one opened connection per checkout, and every one
     closed with `DisconnectReason::ReplicationMode`.

   Each cycle prints `M4_CYCLE n=<i> delay_ms=<d> idle=0 total=0 min=0`.
   After all 20 cycles the harness asserts `pg_stat_activity` has 0 rows with
   `backend_type = 'walsender'` and `idle == 0`, and that all 20 samples and
   40 `ReplicationMode` closes were printed.
4. `prove_it_m4_lsn_monitor`: runs the pool's LSN monitor (checking out
   replication connections with no client), samples `idle == 0` and
   `min() == 0` about every 5 ms for 1.5 s, and requires every such connection
   to be closed with `DisconnectReason::ReplicationMode` and 0 walsenders at
   the end.
5. `prove_it_m4_model_cases`: reads JSON case files from
   `.prove-it/models/pgdog-replication-maintenance-model/cases/visible`
   (three visible cases now). If that directory is absent, it uses an embedded
   fallback copy of `adversarial-new-cmd-bypass-and-idle-walsender` and records
   `model_cases_source=embedded-fallback`; on the normal tree it records
   `model_cases_source=visible`. For each case it starts a replication pool
   with the case's `configured_min_pool_size`, verifies 0 walsenders before
   any client, abandons a WAL stream, sleeps 450 ms, and asserts no recovery
   (`checked_out` immediately 0 at drop), `idle == 0`, 0 walsenders in
   `pg_stat_activity`, and `DisconnectReason::ReplicationMode` on close. Each
   case prints `M4_CASE id=<id> configured_min=<m> idle_walsenders=0
   recovery=none`.
6. The repository's own `test_abandoned_wal_stream_skips_recovery` and
   `test_replication_pool_keeps_no_idle_walsender`.

**Mutation detection.** If all three trials hold, the harness builds PgDog once
more with four faults that an environment variable switches on. With all
faults off, this build must pass the selected model case and the branch-order
test. Then each of these five runs must fail with the expected observation:

| Fault | Test that must fail |
|---|---|
| `retain`: check-in puts replication connections in the idle set | model case `adversarial-new-cmd-bypass-and-idle-walsender` (or the selected visible prm-a1 case) |
| `min`: `min()` returns the configured minimum | same case |
| `recovery`: recovery always runs | same case |
| `retain` | `prove_it_m4_cycles` |
| `order`: `can_check_in()` reuse is decided first | `prove_it_m4_branch_order` |

This runs once per invocation, using the seed of trial 1. A fault that survives
makes the result `infra_error`, because the probe then proves nothing.

**Held/violated/infra classification.** `held` requires exit code 0, a
`test result: ok. <N> passed;` line with `N >= 1` for every named test, every
expected marker and count above, and all five mutation runs failing with the
expected assertion marker. `violated` is emitted only for a runtime assertion
marked `INVARIANT VIOLATED: ...` (or the repository tests' own invariant
assertions), the tamper guard, or a missing spec-required primary test.
Compile errors (`error[E...]` / `could not compile`), generic cargo/toolchain
failures, timeouts, zero executed tests, PostgreSQL setup failures, missing
markers, or any unrecognized output are `infra_error` — never `violated` and
never `held`.

**Assumption report.** `verdict.json` includes
`evaluated_assumptions: [{"assumption_id": "prm-a1", ...}]` with mandatory
`status` `held` (all trials held + mutation proof killed all faults),
`falsified` (a trial assertion failed, with the triggering observation as
evidence), or `unverified` (infra_error), plus the trial summary as evidence.

## Limits

- The model's evaluator (`runtime/eval.py`) is not present in the repository
  and is not run. The case files have no expected output; the harness replays
  their `prm-a1` inputs (`configured_min_pool_size`, `abandoned_wal_stream`)
  against PgDog itself and requires a deliberately mutated build to make the
  same case fail. The maintenance-mode, command and EPIPE inputs belong to
  `prm-a2` and `prm-a3` and are not replayed.
- Pools are driven through PgDog's internal API, not by a client over the wire.
- The streams carry no row changes. Bytes sent after the drop are not captured.

## Known observation

With `lsn_check_delay` set, the LSN monitor checks out connections from a
replication pool too, so walsenders are opened with no client involved. This
experiment does not count that as a violation, because these connections are in
use, never idle, and closed on check-in. The other probe tests turn the monitor
off so they can count connections exactly;
`prove_it_m4_lsn_monitor` turns it on and requires every connection to be
closed with `DisconnectReason::ReplicationMode` and 0 walsenders at the end.
