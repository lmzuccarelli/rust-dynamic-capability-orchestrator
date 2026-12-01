# DCO Production Readiness Review — Phase 6.8

## Review scope

This review covers the current repository state through Phase 6.7/6.8:

- deterministic skill/DAG execution and optional distributed/agent/model paths;
- security, governance, audit and recovery boundaries;
- durability, coordination, sandboxing, observability and deployment contracts;
- developer tooling, conformance, versioning and examples.

It is a local engineering review. It is not an independent security audit and
does not certify a specific deployment.

## Evidence

- `cargo fmt --all` and `make ci` pass: formatting, workspace checks, all tests
  and Clippy with `-D warnings`.
- Conformance tests cover skill and external-adapter contracts.
- Distributed example dispatches through worker directory, leases/fencing and a
  correlated transport.
- Coordination tests cover multi-instance CAS, lease exclusivity/fencing,
  idempotency, policy CAS, alert replacement, workflow claims and stale-lock/
  orphan recovery.
- Backup/restore and schema-migration behavior are tested in `dco-coordination`.
- Threat model: `docs/THREAT_MODEL.md`.
- Operations runbook: `docs/OPERATIONS.md`.
- Upgrade/rollback policy: `docs/UPGRADES.md`.
- SLO proposals: `docs/SLO.md`.

## Acceptance checklist

| Phase 6 acceptance criterion | Status | Notes |
|---|---|---|
| Shared persistence/coordination tested across multiple coordinators | Partial | File-backed store tested with multiple instances; not a distributed consensus system |
| External capabilities use the same validation/authorization boundaries | Yes | Typed skill mapping + runtime policy + boundary validation |
| Deployment, upgrade, backup, restore, incident procedures documented | Yes | `deploy/`, `OPERATIONS.md`, `UPGRADES.md` |
| Observability useful without secrets/payloads | Yes | correlation IDs, low-cardinality metrics, value-free health/alerts |
| Repeatable load/failure testing | Yes | `dco-readiness` load/soak/ceiling/SLO harness; tests and failure-injection coverage |
| Threat modeling/security review | Partial | Local threat model complete; independent audit outstanding |
| Backup/restore and disaster recovery validated | Partial | Store-level tests and runbooks; target-environment DR exercise outstanding |
| Cost/latency/resource ceilings reviewed | Yes | `ResourceCeiling` + proposed SLOs; target values require host workload data |

## Load and soak procedure

Use `dco-readiness`:

```rust
let profile = dco_readiness::LoadProfile::new(
    /* operations */ 10_000,
    /* concurrency */ 32,
    std::time::Duration::from_secs(5),
)?;
let report = dco_readiness::run_load(profile, operation).await?;
```

Check completion rate, p50/p95/p99, throughput, timeout count and failure
classes. Then run `run_soak` for the target soak duration (for example 1–24
hours in a staging environment) and compare memory/FD/lease/worker metrics over
time. The repository tests use short durations; production values must be
recorded per deployment.

## Failure-injection coverage

Existing tests exercise:

- coordination CAS contention, lock timeout/stale lock and orphan temp files;
- lease exclusivity, expiry/reclaim and fencing;
- idempotency reservation and owner mismatch;
- model timeouts, retries and rate limits;
- external tool timeouts, cancellation, schema errors and audit failure;
- sandbox timeout/cancellation/output limits and policy denial;
- agent run failures, budget expiry, abandoned/outcome-unknown recovery;
- workflow stale coordinator/fencing rejection and reconciliation checks.

Target-environment failure injection should additionally cover host filesystem
full, network partition, process kill -9, clock skew, credential expiry and
dependency outage.

## Backup, restore and disaster recovery

- Back up journals, policy snapshots, governance records, agent lifecycle,
  coordination state and audit stores before upgrades.
- Validate backup integrity and restore into a non-production location.
- Restore coordination state in a maintenance window; restore can roll back
  concurrent updates.
- Re-run hash-chain/external-anchor verification after restore.
- Record and test RPO/RTO targets from `docs/SLO.md`.
- Exercise coordinator loss, worker loss, shared-store loss and credential
  revocation scenarios.

## Cost, latency and resource ceilings

Use `dco_readiness::ResourceCeiling` to evaluate per-operation samples for
latency, cost, concurrency and memory. Proposed SLOs are in `docs/SLO.md`.
Hosts must replace proposed numbers with measured workload values and enforce
provider quotas, sandbox limits, worker capacity and alert thresholds.

## Go/no-go

Local code-level readiness: **pass with conditions**.

Production deployment is **not approved** until the host:

1. supplies authenticated worker transport and identity/authorization integration;
2. supplies and validates a real OS sandbox backend;
3. uses an independently protected durable audit/anchor store;
4. uses a production coordination adapter if multiple machines write
   concurrently;
5. validates secret storage/rotation and least-privilege service accounts;
6. runs target-environment load/soak/failure-injection and DR exercises;
7. completes independent security review and incident-response rehearsal.

## Residual risks

- File-backed coordination is not a consensus system and is unsuitable for
  cross-region/multi-master writes.
- No kernel sandbox backend is included; policy enforcement depends on the host
  backend.
- No production HTTP/MCP transport is embedded; hosts supply authenticated
  transports.
- Policy-change and alert adapters retain latest snapshots, not full histories.
- Model and external-tool behavior remains untrusted and must stay behind
  validation, policy and budgets.

## Sign-off template

```text
Deployment:
Commit/version:
Host/operator:
Date:
Load/soak evidence:
DR exercise evidence:
Security review reference:
Approved by:
Conditions/expiry:
```
