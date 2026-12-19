---
id: pgdog-replication-pool-no-idle-walsender
type: requirement
scope: null
title: "Replication pools never keep idle walsender connections open"
status: active
provenance: human
tags: [PROVE-10, pr-3, replication]
---

## Requirement Statement

Because check-in closes every replication connection, a replication pool configured with `min_pool_size > 0` must never pre-open or retain an idle `PgDog:startup` walsender on Postgres.

*Why:* Idle walsenders consume replication slots/connections and linger in `pg_stat_replication` after `FORCE_RELOAD`.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `e913cc3e`
- **Primary tests:** `pgdog/src/backend/pool/test/mod.rs::test_replication_pool_keeps_no_idle_walsender`
- **World model:** `pgdog-replication-maintenance-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
