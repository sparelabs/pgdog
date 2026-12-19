---
id: pgdog-abandoned-wal-stream-skips-recovery
type: requirement
scope: null
title: "Abandoned WAL streaming connections close without running protocol recovery"
status: active
provenance: human
tags: [PROVE-10, pr-2, replication]
---

## Requirement Statement

When a client abandons a replication WAL stream (`CopyBoth`), PgDog must close the backend connection immediately on check-in without attempting session/protocol recovery against the server.

*Why:* Protocol recovery commands sent on a dirty/terminated WAL stream stall teardown, corrupt error reporting, and delay client reconnects.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `7a8ce712 / 3fc73434`
- **Primary tests:** `pgdog/src/backend/pool/recovery.rs::test_abandoned_wal_stream_skips_recovery`
- **World model:** `pgdog-replication-maintenance-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
