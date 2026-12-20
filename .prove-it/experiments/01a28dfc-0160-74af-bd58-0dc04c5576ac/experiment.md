---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a28dd6-ef2b-774c-b6bf-bf113af5db90
id: 01a28dfc-0160-74af-bd58-0dc04c5576ac
preregistration:
  execution_model: seeded_simulation
  fidelity_rules: []
  holdout_fix_seeds: 3
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  simulation_seeds: 3
  spec_sha256: sha256:f4095dc6ca9a86a7398eb15b54b4c71344ce9d5a8b7069d9cb48652257e1d0b9
  trial_timeout_seconds: 120
  violation_min_reproductions: 1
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

Requirement `pgdog-abandoned-wal-stream-skips-recovery` (and World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`, pin `rev-1`):

When a client abandons a replication WAL stream (`CopyBoth`), PgDog must
check the backend connection in immediately (synchronously, `checked_out`
back to 0) and must NOT run any session/protocol recovery (drain,
DISCARD ALL, ROLLBACK, resync) against the terminated walsender. The
replication pool must additionally enforce effective `min() == 0`, i.e.
never open or retain an idle walsender.

This is an adversarial falsification experiment: if a fix PR or mutant
regresses `Recovery::new` (e.g. drops the `!server.replication_mode()`
short-circuit in `pgdog/src/backend/pool/recovery.rs`) or lets the
replication pool open idle walsenders, the injected tests fail and the
verdict is `violated`.

## Methodology

Self-contained black-box harness. No PostgreSQL server is required: the
harness runs an in-process Python TCP fake-backend on a seeded ephemeral
loopback port that speaks just enough of the v3 wire protocol
(AuthenticationOk, ParameterStatus, BackendKeyData, ReadyForQuery,
CommandComplete) plus a `COPY ... BOTH` handler that replies `W`
(CopyBothResponse) and then goes silent, exactly like an abandoned WAL
stream. A standalone Rust test crate (outside the pgdog workspace) drives
the real SUT: `pgdog::backend::pool::{Pool, Config, PoolConfig, Address}`
with `replication_mode: true`, `connection_recovery: Recover`.

Per seeded trial:

1. **Abandoned-WAL check-in without recovery (core invariant).** Open a
   replication connection, send `CREATE_REPLICATION_SLOT ... TEMPORARY`
   (expect `C`), send `START_REPLICATION SLOT ... LOGICAL 0/0` against a
   `COPY ... (proto_version '1') BOTH` statement (expect `W`; the stream
   is now dirty: needs_drain). Drop the guard. The fake backend logs every
   byte received after the `W`. Assertions:
   - pool state `checked_out == 0` synchronously right after the drop
     (immediate check-in, no background recovery task holding the conn);
   - no protocol-recovery command (DISCARD ALL / ROLLBACK / BEGIN /
     RESET / sync-query drain, i.e. any `Q`/`P`/`B`/`X` traffic) is
     observed on the walsender connection; only a `terminate`/close or
     silence is allowed.
2. **Zero idle walsenders (`prm-a1`).** Configure the replication pool
   with `min: 1` (adversarial: the SUT must clamp the effective minimum
   to 0 in replication mode). After checkout and check-in, wait 8x the
   333ms maintenance tick and assert `state.total == 0`: no idle
   walsender is opened or retained.
3. **Sanity control (in-sync replication conn still checks in).** A
   replication connection that completed a simple query cleanly (no
   streaming) must check in synchronously too (`checked_out == 0`),
   proving the pool is live and the previous assertions are not vacuous.

## Falsification criteria

- `violated` for a seed when any runtime assertion in 1–3 fails (any
  recovery command on the abandoned WAL stream, `checked_out != 0`
  after drop, or `total > 0` idle walsenders).
- `infra_error` for compiler diagnostics in the injected test code,
  missing SUT APIs/symbols, or tooling failures — never `violated`.
- The harness aborts on first violation within a seed (`early_aborted`
  bookkeeping in the runner); `violation_min_reproductions: 1` means a
  single seed exhibiting the falsifying behavior falsifies the
  hypothesis; `holdout_fix_seeds: 3` clean seeds are expected for the
  fixed/unpinned subject.

## Oracle

Assertion-based (`oracle_pattern: assertion`). Rust `assert!`/`assert_eq!`
inside the injected test; the fake backend records post-stream traffic to
disk; the runner converts test exit codes plus backend evidence into
`trial_*` outcomes and writes `$PROVE_IT_OUTPUT_DIR/verdict.json` via
`python3 json.dumps`. Zero real GCP: everything runs on loopback in the
fast trial VM.

## Affected paths

- `pgdog/src/backend/pool/recovery.rs` (check-in / recovery decision)
- `pgdog/src/backend/pool/inner.rs` (replication `min()` clamp)
- `pgdog/src/backend/pool/monitor.rs` (maintenance loop)
