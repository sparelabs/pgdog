---
affected_paths:
- pgdog/src/backend/pool/lb/mod.rs
- pgdog/src/backend/pool/lb/ban.rs
- pgdog/src/backend/pool/shard/mod.rs
- pgdog/src/backend/pool/pool_impl.rs
author_agent: author-acp
hypothesis_id: 01a2cf36-2c42-709a-8e6b-f64fd9531e58
id: 01a2cf3f-f8e6-7172-8975-2f3a056af440
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:b501a4fa160a865cf47f3fdc9945a88c90b74b14ec4f9962db3bf94832bb936e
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

**Invariant (Goal M2, clause "refuses to route new traffic to fenced primaries").**
Once a primary is fenced, PostgreSQL commits zero writes routed to it. Every new
checkout aimed at it fails with an explicit error within 250 ms at p99, with no
silent success and no hang. It leaves the routing candidate set within 2
health-poll intervals. An unfenced primary keeps serving during the fence
window. Unfencing it and then reloading restores routing inside the same
process.

**Fence primitive.** PgDog has no SQL fence command. The fence is the manual ban
that admin `BAN <id>` applies (`ban.ban(Error::ManualBan, Duration::MAX)` on the
primary `Target`), followed by a `FORCE_RELOAD`-style generation swap: a new
`LoadBalancer` is built, `move_conns_to` carries the manual ban over, the new
generation is launched and the old one is shut down. Writes are routed the way
`Shard::primary` routes them, through `LoadBalancer::get_primary`. The suspected
defect is that `get_primary` calls `pool.get()` without checking the target's ban.

**Harness.** `harness/run.sh` always exits 0 and writes `verdict.json` from an
EXIT trap using `verdict.py` (`json.dumps`). Steps:
1. If 127.0.0.1:5432 is not ready, it runs `initdb` (trust auth) and starts a
   local PostgreSQL cluster under `/tmp`. It then makes sure the role `pgdog`
   (password `pgdog`) and the database `pgdog` exist.
2. It stops with `violated` if `prove_it_fence_m2` already exists in the SUT
   (tamper guard).
3. It copies `prove_it_fence_m2.rs` into `pgdog/src/backend/pool/lb/test/` and
   appends `mod prove_it_fence_m2;` to `test/mod.rs`. Both files are restored
   from the EXIT trap.
4. It runs `timeout 1500 cargo test -p pgdog --bin pgdog --offline -- --exact
   --nocapture backend::pool::lb::test::prove_it_fence_m2::prove_it_fenced_primary_refuses_routing`
   with `PROVE_IT_SEED=$PROVE_IT_TRIAL_SEED`, `PROVE_IT_SESSIONS=200` and
   `PROVE_IT_FENCE_WINDOW_SECS=600`.

**Probe steps (real PostgreSQL; the oracle is `SELECT count(*)` over table
`prove_it_fence_m2_writes`, by tag, read through a separate oracle pool and
never from PgDog counters):**
1. **Negative control.** A primary with no fence runs 200 `get_primary` + INSERT
   cycles (`tag='control'`). It must produce at least 200 PostgreSQL rows, or
   the test aborts with a non-invariant panic, which is classified as
   `harness_error`.
2. **Baseline.** 200 serial writes go to an unfenced primary (`localhost`
   alias), and ops/s is printed.
3. **Fence and reload.** Generation 1 is fenced and replaced by generation 2
   through `move_conns_to`. Removal from the candidate set is polled every
   10 ms for up to 2 × 1000 ms, the health-poll interval used in the test
   config, and the time is printed. (Because the manual ban is carried over synchronously by `move_conns_to`, this measurement is close to 0 ms; it shows that the ban survives the reload, not that a health-poller removes the node.)
4. **Fence window.** 200 concurrent tokio sessions loop for 600 s. Each
   iteration waits a seeded LCG jitter of 0–19 ms (seeded from
   `PROVE_IT_SEED` and the session index), then calls `get_primary` on the
   fenced generation under a 2 s timeout:
   - `Err` counts as a rejection, and its latency is recorded.
   - A timeout counts as a hang.
   - `Ok` counts as a silent success, and the session then tries an INSERT
     with `tag='fenced'`.

   Even-numbered sessions also write to the unfenced primary (`tag='other'`).
   If a silent success is seen, the window ends 5 s after the first one
   (early stop).
5. **Assertions.** Each prints `INVARIANT VIOLATED: ...` on failure:
   - PostgreSQL rows with `tag='fenced'` == 0;
   - silent == 0, hangs == 0 and rejected == attempts;
   - p99 rejection latency <= 250 ms;
   - the fenced primary was removed from the candidate set within 2 intervals;
   - the unfenced primary had 0 errors and more than 0 successful writes.

   The test also checks attempts >= 200 as a sanity check.
6. **Unfence.** `unban(Manual)` runs on generation 2, followed by a reload into
   generation 3. A write must then succeed, and PostgreSQL must count exactly
   1 row with `tag='unfenced'`. The test prints `PROBE_RESULT_HELD` at the end.

**Classification.**
- `held`: exit 0, `test result: ok. N passed` with N >= 1, the named test
  reported `... ok`, and `PROBE_RESULT_HELD` printed.
- `violated`: non-zero exit, the named test reported `... FAILED`, and an
  `INVARIANT VIOLATED` marker is present.
- `harness_error`: everything else, including offline/vendor dependency-resolution failures (e.g. `failed to select a version`, currently observed for `tikv-jemalloc-ctl ^0.8` vs a vendor carrying only 0.7.0), a timeout (rc 124), compiler
  diagnostics (`error[E...]` / `could not compile`), toolchain, vendoring or
  offline resolution errors, a PostgreSQL that cannot be reached, and any
  output that is not recognized.

Each trial summary includes the test name, the `PROBE` metric lines and the
first error line.

**Deviations, stated honestly.**
- The routing decision is exercised at the `LoadBalancer::get_primary` /
  `Shard::primary` layer, not through a PgDog binary and network frontend.
- The fence is the manual-ban primitive, not a separate fencing feature.
- Baseline-throughput equality is not asserted, only printed. The check
  asserts that the unfenced primary refuses nothing.
- The "health-poll intervals" bound is measured against the 1000 ms interval
  used in the test.

**Changes from the earlier design (01a2cf35), and self-check status.**
- `pgdog` is a binary-only crate: there is `src/main.rs` and no `lib.rs`. The earlier `cargo test --lib` could therefore never run. This harness uses `--bin pgdog`.
- The offline vendor at `/opt/prove-it-vendor` carries `tikv-jemalloc-ctl`/`tikv-jemallocator` 0.7.0, while `pgdog/Cargo.toml` and `Cargo.lock` require 0.8. On this tree that breaks `cargo --offline` resolution, including the runner's warm build. The harness reports the failure as `harness_error` ("toolchain/offline vendor resolution failed") and never as a SUT verdict. It does not modify `Cargo.toml` or `Cargo.lock`.
- The clean and broken runs were not done in the design session. A scratch build under `/tmp` with jemalloc pinned to 0.7 was SIGKILLed (OOM) while compiling `aws-sdk-rds`, so the probe's compile and the clean/broken outcomes are still unconfirmed until calibration in the VM.
