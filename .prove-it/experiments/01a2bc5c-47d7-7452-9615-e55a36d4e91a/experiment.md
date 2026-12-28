---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a2bc4f-3ffa-760e-a83a-a464ad9306e8
id: 01a2bc5c-47d7-7452-9615-e55a36d4e91a
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:c6e019079fa1ed049cd3725309215ffcdc5a27fd13d99308a2a8027a7c1c6cd7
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

**Invariant under test** — requirement `pgdog-abandoned-wal-stream-skips-recovery`
and Goal `01a28ccb-a45d-72a6-9c42-a4fe7e8ed8f2` (M3), plus World Model
`pgdog-replication-maintenance-model` assumption `prm-a1`. When a client
abandons a replication WAL stream (`CopyBoth`), PgDog must close the backend
connection immediately on check-in without emitting any session/protocol
recovery traffic on the wire; the close must be recorded as
`DisconnectReason::ReplicationMode` before the `can_check_in` idle-reuse
branch; socket teardown and the `Server::terminate()` Drop path must be
observed within a bounded window; a positive control on an ordinary
read/write connection must show recovery commands; a mock backend that stalls
on recovery commands must never be contacted; and replication pools must
enforce effective `min() == 0` with zero idle walsenders.

**Environment (local-only, zero external network/GCP).** The harness first
checks whether `127.0.0.1:5432` is a usable local PostgreSQL (`pgdog`/`pgdog`
database with `wal_level=logical`). If not, it starts an ephemeral local
PostgreSQL from discovered `initdb`/`pg_ctl` binaries in a temporary
directory on `127.0.0.1:5432` with `wal_level=logical`,
`max_replication_slots=120`, `max_wal_senders=120`, creates user/database
`pgdog`, and stops/removes the cluster on exit. All traffic stays on
loopback; no external services are used.

**SUT injection and tamper resistance.** `harness/run.sh` invokes
`harness/run.py`. Before injection the harness requires that the probe marker
`prove_it_m3_wire_probe` and probe file do not already exist in the SUT
(pre-existing marker/module => `violated` tamper guard), and that the
spec-named primary test function
`test_abandoned_wal_stream_skips_recovery` exists in
`pgdog/src/backend/pool/recovery.rs` (missing => `violated`). It backs up
`recovery.rs`, appends a `#[cfg(test)] mod prove_it_m3_wire_probe` that
`include!`s the temporary probe file `prove_it_m3_wire_probe.rs`, and restores
the original file and removes the probe in both Python `finally` and shell
`trap ... EXIT` handlers. It then runs
`cargo test -p pgdog --bin pgdog --no-run` (timeout 420 s); compiler
diagnostics are classified as `infra_error` (`compilation failed: ...`),
never `violated`.

**Injected wire-capture oracle (`harness/probe_test.rs`).** The probe injects
a Tokio loopback TCP byte-tap proxy between a replication-mode pool (or a
read/write control pool) and the local PostgreSQL backend. The proxy stamps
`capture_opened_at` at TCP accept before reading any bytes, forwards traffic
normally, and records all bytes from PgDog after a post-drop marker is set
immediately before `drop(guard)`. For the abandoned-WAL scenario it also
behaves as a stalling mock backend: after the marker, any bytes other than a
clean PostgreSQL `Terminate` (`X\0\0\0\4`) are not forwarded to PostgreSQL,
recorded as `mock_recovery_contacted`, and stalled indefinitely without a
reply. The probe parses the recorded post-drop bytes as PostgreSQL v3
frontend messages and computes counts for `Sync` ('S'), simple-query `Q`
matching ROLLBACK / DISCARD ALL / RESET ALL / BEGIN, `Parse` ('P'), `Bind`
('B'), `Describe` ('D'), `Execute` ('E'), `Flush` ('H'), `Terminate` ('X'),
other/malformed bytes. A tracing subscriber captures `Server::terminate()`'s
`closing server connection: state=..., reason=...` log line to observe the
recorded `DisconnectReason::ReplicationMode` and Drop path.

**Four probe tests per trial (run sequentially with `--test-threads=1`):**

1. `prove_it_m3_wire_canary_and_parser_oracle` — self-tests the analyzer on
   synthetic Sync, ROLLBACK, DISCARD ALL, RESET ALL, BEGIN, Parse, Bind,
   Describe and Execute messages; then runs a canary byte test through the
   same capture proxy (accept-stamped capture window, marker set before
   writing a seed-derived canary token) and asserts the first post-marker
   canary bytes are captured completely, proving attachment precedes the
   first post-drop byte.
2. `prove_it_m3_abandoned_wal_wire_negative_oracle` — checks out a
   replication-mode pool (`min: 0`, `max: 1`,
   `connection_recovery: Recover`), creates a TEMPORARY logical replication
   slot, sends `START_REPLICATION`, reads and asserts the `'W'` CopyBoth
   response and `needs_drain()`, opens the post-drop marker before
   `drop(guard)`, drops the guard, and asserts: `checked_out == 0`
   immediately; clean EOF within 2000 ms; only empty or exactly one
   `Terminate` message post-drop with zero Sync, zero recovery `Q`, zero
   Parse/Bind/Describe/Execute/Flush/other/malformed bytes; the stalling mock
   recovery gate was never contacted; `out_of_sync == 0`, `idle == 0`,
   `total == 0`, `errors == 0` after teardown (branch-order oracle showing
   `ReplicationMode` close precedes `can_check_in` idle reuse); the
   `Server::terminate()` trace line records `reason=in replication mode`; and
   the client-visible outcome is a clean close without a spurious protocol
   error.
3. `prove_it_m3_positive_control_readwrite_recovery` — uses the same capture
   proxy and analyzer on non-replication read/write connections: (A) a
   connection left in an open transaction (`BEGIN`) must emit simple-query
   `ROLLBACK` on check-in; (B) a connection left with a Parse+Flush pending
   exchange must emit extended-protocol `Sync` ('S') on recovery. Both must
   be observed within 5 s, proving the negative oracle can detect the
   positive case.
4. `prove_it_m3_prm_a1_min_zero_no_idle_walsender` — replication pools with
   configured `min` in `{0,1,3,7}` have effective `min() == 0`, and a
   launched replication pool configured with `min: 1` retains `total == 0`,
   `idle == 0` after 1200 ms (zero idle walsenders), evaluating `prm-a1`.

**Primary visible-oracle test.** Each trial also runs the spec-named test
`backend::pool::recovery::test::test_abandoned_wal_stream_skips_recovery` via
`cargo test -p pgdog --bin pgdog -- <name> --exact --test-threads=1 --nocapture`
(timeout 120 s). `held` requires exit 0, a `test result: ok. <N> passed`
line with `N >= 1`, and the named test's result line.

**Three seeded trials.** Per-trial seed is derived as
`(PROVE_IT_TRIAL_SEED % 2^32) * 1_000_003 + trial` (plain bounded `u64`) and
passed into the test commands as `PROVE_IT_TRIAL_SEED`; the injected probe
uses it to build deterministic publication/slot/canary identifiers. Each
trial runs the primary test followed by the probe filter `prove_it_m3_`
(timeout 180 s). `held` requires exit 0, `test result: ok. <N> passed;
0 failed` with all four named tests executed/passed, and every marker
`M3_CANARY`, `M3_WIRE`, `M3_BRANCH`, `M3_TEARDOWN`, `M3_MOCK`, `M3_CLIENT`,
`M3_POSITIVE_CONTROL`, `M3_PRM_A1` in the expected form. `violated` is
emitted only for a runtime assertion marked `INVARIANT VIOLATED: ...` in the
probe, the primary test's own assertion failure, the tamper guard, or a
missing spec-required primary test symbol. Compiler diagnostics
(`error[E...]` / `error: could not compile`), timeouts, zero executed tests,
environment/PostgreSQL failures, missing markers, or any unrecognized output
are always `infra_error` — never `violated` and never `held`. `verdict.json`
is written via Python `json.dumps` on every path, with normalized relative
artifact paths, plain decimal `u64` seeds, failing seed list, and an
`evaluated_assumptions` entry for `prm-a1` with a mandatory `status` of
`held`/`falsified`/`unverified`.
