---
id: pgdog-force-reload-preserves-split-extended-request
type: requirement
scope: null
title: "FORCE_RELOAD preserves buffered split extended-protocol requests on unbound sessions"
status: active
provenance: human
tags: [PROVE-10, pr-2, reload]
---

## Requirement Statement

When `FORCE_RELOAD` rebinds an unbound frontend session whose extended-protocol request arrived split across reads, the buffered partial request must be retained intact and dispatched after rebinding.

*Why:* Truncating or dropping partial `Parse`/`Bind`/`Execute` frames causes client-visible protocol errors during a reload.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `20c05dde`
- **Primary tests:** `pgdog/src/frontend/client/test/mod.rs::test_force_reload_preserves_split_extended_request`
- **World model:** `pgdog-pool-waiter-checkin-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
