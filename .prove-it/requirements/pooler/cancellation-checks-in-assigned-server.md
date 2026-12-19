---
id: pgdog-cancellation-checks-in-assigned-server
type: requirement
scope: null
title: "Cancelling an awaiting pool checkout checks in any already-assigned server"
status: active
provenance: human
tags: [PROVE-10, pr-2, pooler]
---

## Requirement Statement

If a frontend future waiting for a pooled server is cancelled after a backend server has been assigned to its slot, that server must be checked back into the pool immediately rather than leaked.

*Why:* Leaking assigned servers under cancellation or `FORCE_RELOAD` exhausts the pool.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `20c05dde`
- **Primary tests:** `pgdog/src/backend/pool/waiting.rs::test_cancellation_checks_in_an_assigned_server`
- **World model:** `pgdog-pool-waiter-checkin-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
