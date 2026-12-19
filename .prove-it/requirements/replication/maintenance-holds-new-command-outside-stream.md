---
id: pgdog-maintenance-holds-new-command-outside-stream
type: requirement
scope: null
title: "MAINTENANCE ON still holds new replication commands issued outside an open CopyBoth stream"
status: active
provenance: human
tags: [PROVE-10, pr-3, replication, negative-assertion]
---

## Requirement Statement

Negative assertion: new replication commands submitted outside an active `CopyBoth` stream MUST remain held under `MAINTENANCE ON` and must not bypass the maintenance gate.

*Why:* Ensures forwarding active feedback never lets new replication commands reach a draining primary.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `3518c7dd`
- **Primary tests:** `pgdog/src/frontend/client/test/mod.rs::test_maintenance_mode_holds_new_replication_command_outside_stream`
- **World model:** `pgdog-replication-maintenance-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
