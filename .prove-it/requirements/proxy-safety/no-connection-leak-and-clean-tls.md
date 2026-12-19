---
id: pgdog-no-connection-leak-and-clean-tls
type: requirement
scope: null
title: "Pooler prevents backend connection leaks on abort and enforces TLS termination"
status: active
provenance: human
tags: [pooler, tls, reliability]
---

## Requirement Statement

Backend connections must be conserved across cancellation, waiter drops, and error teardown (`created == active + idle + closed`), and plaintext client/backend connections must be refused when TLS is required.

*Why:* Connection leaks reduce pool capacity, and TLS protects credentials and data on connections to PgDog.

## Verification & Local CI Boundary

- **Rebased baseline:** `cloudnative-pg/pgdog` `main` `e51f3d6caa34a75537b860e289af6cd63d48af8e` (image `registry.example.invalid/cnpg/pgdog:rebase-20261219-271a7dab8714@sha256:4a209ff53da542821a11dd80ebfa6239450edfa0c6de0e67a85d6db159f875f7`).
- **Source commit(s):** `rebased main e51f3d6c`
- **Primary tests:** `pgdog/src/backend/pool/waiting.rs`, `integration/tls/run.sh`
- **World model:** `pgdog-pool-waiter-checkin-model`
- **Runners:** Fast trials/calibration in `cnpg/prove-it-vm-runtime` (`cloud-hypervisor`); Argo CI/verification in namespace `cnpg` (`pgdog-pr-check`, `cnpg-prove-it-verify-v1`).
- **Zero real GCP / emulators only:** All verification runs strictly locally with Zot images, Garage S3 CI caches (`cnpg-workspace`), and local PostgreSQL/mock backends — zero real GCP or external cloud calls.
