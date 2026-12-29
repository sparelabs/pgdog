---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a2bccc-e1bc-75c4-97dd-0b42bbe72c13
id: 01a2bced-3c8d-753a-a7cf-4a7c8fbbf499
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:5852061cfcdd7602002fc2f808db33d4f8bd5d65cbf0ba2bbe3ed35aebc669f6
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

**Invariant** (Goal `01a28ccb-a45d-72a6-9c42-a4ff6bbcc537`, assumption `prm-a1`):
a replication pool has `min() == 0`, keeps no idle walsender, and does not run
recovery on an abandoned WAL connection.

**Setup.** The harness starts its own PostgreSQL on `127.0.0.1:5432`
(`wal_level=logical`), so every walsender in it belongs to PgDog. If the port is
in use, the result is `infra_error`. It adds a temporary test module,
`prove_it_m4_idle_probe`, to `pgdog/src/backend/pool/mod.rs`, builds the `pgdog`
test binary, and restores the sources on exit. The first build has no change to
non-test code. Tests run one at a time by exact name, on current-thread Tokio
runtimes.

**Trials.** One invocation runs three trials. The seed of trial `i` is
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1000003 + i`. The probe reads it to choose the
configured minimum of the cycle test (1 to 4) and how long each stream stays
open before it is abandoned (0 to 30 ms). Each trial runs:

1. `prove_it_m4_min_is_zero`: `PoolInner::min()` is 0 for 15 combinations of
   configured minimum (1 to 5, with role-specific minimums) and role. Control:
   the same configuration without replication mode has a minimum above 0.
2. `prove_it_m4_branch_order`: checks in one replication connection for which
   `can_check_in()` is true and one with an open WAL stream, for which it is
   false. Both must be logged as closed with `DisconnectReason::ReplicationMode`,
   with `idle == 0` and `out_of_sync == 0`. If the `can_check_in` branch ran
   first, the first would become idle and the second would count as out of sync.
   Control: an ordinary connection in the first state does become idle.
3. `prove_it_m4_cycles`: 20 cycles on one pool. Each cycle checks out and drops a
   connection without a stream, then checks out another, creates a temporary
   logical slot, sends `START_REPLICATION`, reads the CopyBoth response and drops
   the connection. In every cycle:
   - `min()` is 0 before, during and after;
   - control: `pg_stat_activity` shows the open stream as a `walsender` with
     application name `PgDog`;
   - `checked_out` is 0 in the statement after the drop. A recovery task cannot
     have run by then, so a connection given to recovery would still count;
   - `idle` is 0 right after the drop, and `idle` and `total` are 0 after 450 ms,
     which is longer than the 333 ms maintenance tick;
   - the walsender's pid leaves `pg_stat_activity` within 5 s;
   - the log shows one opened connection per checkout, and each one closed with
     `DisconnectReason::ReplicationMode`.

   After 20 cycles, `pg_stat_activity` has 0 rows with
   `backend_type = 'walsender'` and `idle` is 0. The harness checks that all 20
   samples were printed and that 40 connections were closed.
4. `prove_it_m4_lsn_monitor`: see "Known observation" below.
5. `prove_it_m4_model_cases`: for each JSON file in the model's `cases/visible`
   (3 now), starts a pool with the case's `configured_min_pool_size`. It checks
   that there are 0 walsenders before any client, abandons a WAL stream, and
   checks for no recovery, no idle connection and 0 walsenders.
6. The repository's `test_abandoned_wal_stream_skips_recovery` and
   `test_replication_pool_keeps_no_idle_walsender`.

**Mutation detection.** If all three trials hold, the harness builds PgDog once
more with four faults that an environment variable switches on. With all faults
off, this build must pass the adversarial model case and the branch-order test.
Then each of these five runs must fail with the expected observation:

| Fault | Test that must fail |
|---|---|
| `retain`: check-in puts replication connections in the idle set | case `adversarial-new-cmd-bypass-and-idle-walsender` |
| `min`: `min()` returns the configured minimum (`bug_keep_min_pool_size`) | same case |
| `recovery`: recovery always runs (`bug_run_recovery_on_abandoned_wal`) | same case |
| `retain` | `prove_it_m4_cycles` |
| `order`: `can_check_in()` reuse is decided first | `prove_it_m4_branch_order` |

This runs once per invocation, with the seed of trial 1. A fault that survives
makes the whole result `infra_error`, because the probe then proves nothing.

**Verdict.**
- `held`: every test above ran and passed, the printed counts match, and all five
  mutation runs failed as expected.
- `violated`: a test failed on its own assertion about the invariant
  (`INVARIANT VIOLATED: ...`, or the assertion text of the two repository tests).
  Also if the probe module already exists in the sources, or if
  `test_abandoned_wal_stream_skips_recovery` is missing.
- `infra_error`: everything else, including compile errors, timeouts, failed
  controls or setup, and tests that did not run.

`prm-a1` is reported in `evaluated_assumptions` as `held`, `falsified` or
`unverified`, with the trial summary (for a violation, the failed assertion) as
evidence.

## Limits

- The model's evaluator (`runtime/eval.py`) is not in the repository and is not
  run. The case files have no expected output. The harness replays only their
  `prm-a1` inputs against PgDog itself. The maintenance-mode, command and EPIPE
  inputs belong to `prm-a2` and `prm-a3` and are not replayed.
- Pools are driven through PgDog's internal API, not by a client over the wire.
- The streams carry no row changes. Bytes sent after the drop are not captured;
  goal M3 covers that.

## Known observation

With `lsn_check_delay` set, the LSN monitor checks out connections from a
replication pool too, so walsenders are opened with no client involved. This was
found while the harness was being written: a first version required one
connection per client checkout and failed at about 5 s, the delay in the pool's
`Config::default()`. The shipped default of the general setting is
`MAX_DURATION`, which in effect turns the monitor off.

This experiment does not count that as a violation, because these connections are
in use, never idle, and closed on check-in. A stricter reading of "opens an idle
walsender" could differ. The other probe tests turn the monitor off, so that they
can count connections exactly. `prove_it_m4_lsn_monitor` turns it on (every
100 ms, for 1.5 s), samples `idle == 0` and `min() == 0` about every 5 ms, and
requires every connection to be closed with `DisconnectReason::ReplicationMode`
and 0 walsenders at the end. The number of connections it opened is in each held
trial's summary.
