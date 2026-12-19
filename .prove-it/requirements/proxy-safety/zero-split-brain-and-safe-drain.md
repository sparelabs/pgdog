---
id: pgdog-zero-split-brain-and-safe-drain
type: requirement
scope: null
title: "FORCE_RELOAD fences retired pool generations and drains active work safely"
status: active
provenance: human
tags: [pooler, fencing, drain]
---

## Requirement Statement

On `FORCE_RELOAD` or maintenance drain, PgDog cancels retired pools, transactions, and CDC streams cleanly (`57P01`), refuses to route new traffic to fenced primaries, and never allows a stale pool generation to serve writes alongside the replacement generation.

*Why:* In PgDog, safe fencing prevents split-brain writes and duplicate divergent CDC streams.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `rebased main e51f3d6c`
- **Primary tests:** `integration/rust/tests/integration/maintenance_mode.rs`, `pgdog/src/frontend/client/test/mod.rs`
- **World model:** `pgdog-pool-waiter-checkin-model` + `pgdog-replication-maintenance-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
