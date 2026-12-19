---
id: pgdog-force-reload-preserves-unbound-maintenance-wait
type: requirement
scope: null
title: "FORCE_RELOAD keeps unbound frontend sessions parked in maintenance and rebinds them"
status: active
provenance: human
tags: [PROVE-10, pr-2, reload]
---

## Requirement Statement

An unbound frontend session held under `MAINTENANCE ON` must survive `FORCE_RELOAD`, rebind transparently onto the replacement pool generation, and complete without connection errors once maintenance lifts.

*Why:* Lets clients wait through a pause without disconnects while old pool generations retire.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `03d042da`
- **Primary tests:** `integration/rust/tests/integration/maintenance_mode.rs::test_force_reload_preserves_unbound_maintenance_wait`
- **World model:** `pgdog-pool-waiter-checkin-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
