---
id: pgdog-force-reload-interrupts-first-checkout
type: requirement
scope: null
title: "FORCE_RELOAD interrupts a frontend's first checkout inside a transaction with 57P01"
status: active
provenance: human
tags: [PROVE-10, pr-2, reload]
---

## Requirement Statement

During `FORCE_RELOAD`, an in-flight first checkout inside a transaction must be interrupted cleanly, retire its bound pool generation, and return the cancelled server without committing against a stale primary.

*Why:* Prevents orphaned checkouts from keeping retired primaries reachable.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `20c05dde`
- **Primary tests:** `pgdog/src/frontend/client/test/mod.rs::test_force_reload_interrupts_first_checkout_in_transaction`
- **World model:** `pgdog-pool-waiter-checkin-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
