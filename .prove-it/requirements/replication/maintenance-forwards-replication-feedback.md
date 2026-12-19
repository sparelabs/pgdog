---
id: pgdog-maintenance-forwards-replication-feedback
type: requirement
scope: null
title: "MAINTENANCE ON immediately forwards CopyData standby status feedback on open streams"
status: active
provenance: human
tags: [PROVE-10, pr-3, replication]
---

## Requirement Statement

While a replication client's backend connection is streaming (`CopyBoth`), each incoming `CopyData` standby status update must forward immediately without waiting for 4 KiB buffering or being parked by `MAINTENANCE ON`.

*Why:* Postgres advances `confirmed_flush_lsn` only on received feedback; without it, WAL confirmation stalls.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `fbe8f636`
- **Primary tests:** `pgdog/src/frontend/client/test/mod.rs::test_maintenance_mode_forwards_replication_feedback`
- **World model:** `pgdog-replication-maintenance-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
