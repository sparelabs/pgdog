---
id: pgdog-terminated-walsender-fatal-survives-write
type: requirement
scope: null
title: "Terminated walsender FATAL 57P01 survives a racing EPIPE on feedback write"
status: active
provenance: human
tags: [PROVE-10, pr-3, replication]
---

## Requirement Statement

When a backend walsender closes with `FATAL 57P01` and a racing feedback write fails with `EPIPE`, PgDog must read the server's buffered error before closing (bounded wait) and relay `FATAL 57P01` instead of `58000 Broken pipe`.

*Why:* CDC consumers rely on `57P01` to distinguish administrative termination from opaque transport failure.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `fbe8f636`
- **Primary tests:** `pgdog/src/backend/server.rs::test_terminated_walsender_fatal_survives_a_failed_write`
- **World model:** `pgdog-replication-maintenance-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
