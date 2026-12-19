---
id: pgdog-replication-mode-no-minimum
type: requirement
scope: null
title: "Replication pool mode reports effective minimum pool size of zero"
status: active
provenance: human
tags: [PROVE-10, pr-3, replication]
---

## Requirement Statement

Pool inner sizing logic must report `min() == 0` for replication mode regardless of configured `min_pool_size`, opening replication connections strictly on demand.

*Why:* Enforces the zero-idle-walsender invariant at the pool sizing boundary.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `e913cc3e`
- **Primary tests:** `pgdog/src/backend/pool/inner.rs::test_replication_mode_keeps_no_minimum`
- **World model:** `pgdog-replication-maintenance-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
