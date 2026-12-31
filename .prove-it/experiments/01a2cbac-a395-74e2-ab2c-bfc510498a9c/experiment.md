---
affected_paths:
- pgdog/src/frontend/client/**
- pgdog/src/net/messages/error_response.rs
- pgdog/src/backend/maintenance_mode.rs
- pgdog/src/backend/databases.rs
- pgdog/src/backend/server.rs
- pgdog/src/backend/pool/**
- integration/rust/tests/integration/maintenance_mode.rs
author_agent: author-acp
hypothesis_id: 01a2c97b-9d03-7617-bcf3-cb785f15ea70
id: 01a2cbac-a395-74e2-ab2c-bfc510498a9c
preregistration:
  execution_model: stochastic
  fidelity_rules: []
  fix_min_clean_trials: 3
  holdout_workload_params: {}
  max_infra_error_trials: 0
  mode: invariant
  oracle_pattern: assertion
  runner_template_digest: null
  spec_sha256: sha256:8e131522b1c9e9ad86682bf85a9310bc8eef607c8668ea1c9b4754a39dc07ba5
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

**Invariant.** In an isolated cloud-hypervisor guest, both primary targets give
the same all-pass result in 20 consecutive runs, contact nothing outside
loopback, give the same result when external egress is refused, and a
terminal-SQLSTATE oracle labels every synthetic terminal error correctly,
including after the error has passed through PgDog.

**What one invocation does.** `harness/run.py` changes no repository file. It
builds the `pgdog` binary, its unit-test binary and the
`integration_tests_rust` test binary offline, starts a fresh PostgreSQL 18 on
127.0.0.1:5432, and runs three trials. Trial `i` has the seed
`(PROVE_IT_TRIAL_SEED mod 2^32) * 1000003 + i`. The seed drives the synthetic
error cases and the fence probe; the repository's tests take no seed. The first
trial that is not `held` ends the invocation.

**Checks before the build.** The guest must be cloud-hypervisor, with no
non-loopback interface up and no IPv4 route (else `infra_error`). Each of the
27 baseline test names (19 directly in `client/test/mod.rs`, 8 in
`maintenance_mode.rs`) must exist in its source file, with no `#[ignore]`
(else `violated`). After the build the same is checked in the binaries' lists.
The submodules `client/test/auth.rs` and `target_session_attrs.rs` are not run.

**Per trial.**

1. *Oracle (Goal condition 5).* `sqlstate_oracle.py` reads only protocol fields
   (SQLSTATE, severity, end of connection), never the message text. A seeded
   generator makes 82 labelled cases: 16 terminal errors for each of `57P01`,
   `58000`, `08006`, `XX000` (64 in total), 12 terminal errors with other
   codes, and 6 non-terminal `ERROR`s. Messages often name a different code.
   Each case is classified twice: from the injected frame, and from the bytes a
   raw client receives when a mock PostgreSQL backend sends that frame through
   the real PgDog binary. Both must have no error (precision and recall 1.0 for
   every class), and PgDog must not change the SQLSTATE. Control: a classifier
   that searches the message text must make at least one error on these cases.
2. *World Model `ppw-a3`.* Five times, a client inserts a row in an open
   transaction and an admin sends `FORCE_RELOAD`. The client's next
   write and COMMIT must end in a `57P01` according to the oracle, PostgreSQL
   itself must hold 0 of those rows, and a new session must be able to write.
3. *World Model `prm-a3`.* The repository test
   `test_terminated_walsender_fatal_survives_a_failed_write` must pass.
4. *Repeatability (condition 2).* 20 consecutive runs. Each run starts a new
   PgDog, waits until it serves the three databases, and runs all 27 tests,
   each in its own process (as nextest does). PostgreSQL is shared by all runs.
   Each test must print `1 passed; 0 failed; 0 ignored`. The result map
   (test name to pass/fail) must have the same bytes in every run.
5. *Deny arm (condition 4).* Two more runs in which the interposer refuses each
   non-loopback destination. Their result map must be byte-identical to the
   20 runs.
6. *Egress attestation (condition 3).* An `LD_PRELOAD` library logs the
   destination of every `connect`, `sendto`, `sendmsg`, `sendmmsg` and every
   `getaddrinfo` name in PostgreSQL, PgDog and the tests; a loopback port 53
   destination also counts as external. Independently, the kernel's IPv4+IPv6
   `OutNoRoutes` counters cover the whole guest. Both must be 0 external, and
   the log must contain loopback calls. Before the trials, deliberate calls to
   203.0.113.1, 2001:db8::1 and one GCP host name must show up in the log, and
   the two addresses in the kernel counters.

**Metadata (condition 1).** `run_metadata.json` records the three pins and
checks that they are the ones in the Goal text. If the workspace has Git
history that includes the baseline commit, HEAD must descend from it. The file
also records a SHA-256 of the source files that were present.

**Verdicts.** `held`: every check above passed. `violated`: a primary or
walsender test failed at a line of its own source file; an outcome map differed;
a case was misclassified or its SQLSTATE changed; the fence probe failed;
external egress was seen; or a primary test is missing or ignored. The summary
starts with `INVARIANT VIOLATED:`. `infra_error`: everything else, including
compile errors, time-outs, a panic outside the test's own file, a fixture that
does not become ready, and a failed instrument control.

## Limits

- **Condition 1 is recorded, not verified.** The guest has no Git metadata, no
  registry and no image, so the image digest and dispatch commit are never
  compared with an observed value, and the baseline commit only if Git history
  is present. `run_metadata.json` lists them under `unverified`, and each held
  summary and `findings` repeat this. A `held` verdict does not establish "zero
  digest mismatch"; that needs a check where the image and commits are visible.
- The PgDog under test is built from the workspace source. The pinned image
  is not run.
- The guest has no route out in either arm. The arms differ in whether the
  interposer or the kernel refuses a call; there is no run with open egress to
  compare with. Zot and Garage are not reachable, so their use as allowed
  destinations, and image or cache resolution, are not tested.
- The interposer does not see raw system calls or glibc's internal DNS sockets;
  the kernel counters see those only if they leave loopback.
- Fixture differences from `integration/`: `setup.sh` is not run, since it
  downloads toxiproxy from GitHub if that is absent; a plain TCP relay takes
  toxiproxy's ports. In the harness copy of `pgdog.toml`, `localhost` becomes
  `127.0.0.1` (the guest's `/etc/hosts` is empty) and `dns_ttl` is removed,
  because PgDog panics when `dns_ttl` is set and `/etc/resolv.conf` has no
  nameserver (`DnsCache::new`). The shipped configuration therefore does not
  run unchanged in this guest.
- The oracle is published as a run artifact (`sqlstate_oracle.py`) and in this
  harness. It is not added to the repository for M2-M8.
- `ppw-a3` is tested with five reloads per trial on one write pattern, and
  `prm-a3` with one repository test; the World Models' own evaluators and
  visible cases are not run.
