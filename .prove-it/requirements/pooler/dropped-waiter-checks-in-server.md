---
id: pgdog-dropped-waiter-checks-in-server
type: requirement
scope: null
title: "A dropped waiter after queued or immediate hand-off checks the server back in"
status: active
provenance: human
tags: [PROVE-10, pr-2, pooler]
---

## Requirement Statement

When a waiter is dropped after either a queued hand-off or an immediate hand-off receives a backend connection, the handed-off server must be returned to the pool with zero slot leaks.

*Why:* Racing client disconnects against pool wakeups must never permanently reduce pool capacity.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `20c05dde`
- **Primary tests:** `pgdog/src/backend/pool/waiting.rs::test_dropped_waiter_after_hand_off_checks_in_server`, `test_dropped_waiter_after_immediate_hand_off_checks_in_server`
- **World model:** `pgdog-pool-waiter-checkin-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
