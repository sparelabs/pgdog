---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a2a2aa-abd0-755e-b576-66604c903711
id: 01a2a2b5-7ede-7525-b25c-8aac220dce61
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:62a148c7a751b8eec908b9da8c49b614ec2074734f05df1311b733e6b6c36f93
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

**Invariant under test (ppw-a1 / requirement `pgdog-cancellation-checks-in-assigned-server`):** if a frontend future waiting for a pooled server is cancelled (dropped) after a backend server has been assigned to its slot, that server must be checked back into the pool immediately — pool conservation `total == active + idle + closed` must hold with zero leaked slots.

**Oracle (dual, both must pass each trial):**
1. **Spec primary test** (visible oracle): `cargo test -p pgdog --bin pgdog -- backend::pool::waiting::tests::test_cancellation_checks_in_an_assigned_server --exact`. This is the requirement-named reproduction test at `pgdog/src/backend/pool/waiting.rs` (commit `d753cd38` baseline). It must execute (>=1 passed) and pass.
2. **Injected invariant probe**: `harness/run.sh` temporarily injects `prove_it_cancellation_checkin/mod.rs` (declared via `#[cfg(test)] mod prove_it_cancellation_checkin;` appended to `pgdog/src/backend/pool/mod.rs`) that replicates the primary-test scenario with `max:1, min:0`: occupy the pool, enqueue a `Waiting` waiter, release the holder so the assignment hands off, then drop the awaiting future (simulating a FORCE_RELOAD cancellation) and assert `checked_out == 0`, `idle == 1` (server checked back in, no leak). Run via `cargo test -p pgdog --bin pgdog -- backend::pool::prove_it_cancellation_checkin`. The marker `prove_it_cancellation_checkin` must NOT pre-exist in the SUT (tamper guard: pre-existing marker => `violated`); the SUT file is restored in a `finally` block regardless of outcome.

**Seeding:** deterministic in-process pool logic; per-trial seeds are derived from `PROVE_IT_TRIAL_SEED` as `(seed % 2^32) * 1_000_003 + trial` (bounded u64) and recorded for reproducibility. 3 trials per run.

**Outcome classification (strict):**
- `held`: both commands exit 0 AND stdout matches `test result: ok. [1-9][0-9]* passed` (>=1 test actually executed and passed).
- `violated`: a runtime assertion fails (`test result: FAILED` with panic/assert message captured in `summary`), 0 matching tests executed (missing symbol/test), or the harness marker pre-exists in the SUT.
- `infra_error`: compilation failure of harness-injected code or SUT (`error[E...]` / `error: could not compile` => `compilation failed: <first line>`), or any other Cargo/env/tooling failure (e.g. offline, missing registry) — never classified as `violated`.

**Zero egress:** pure in-process Tokio pool logic with mock `Address::new_test()`; no PostgreSQL, no cloud calls. `network_topology: isolated`.

**Falsification:** any trial with a failing cancellation/conservation assertion reproduces the leak (>=1 reproduction suffices per `violation_min_reproductions: 1`); a fix must keep 3 consecutive clean trials (`fix_min_clean_trials: 3`).
