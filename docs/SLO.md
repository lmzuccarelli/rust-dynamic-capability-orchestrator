# DCO Service-Level Objectives

These are proposed production SLOs. Hosts must measure them against their own
workload, infrastructure and risk appetite before committing to them.

## Service objectives

| Objective | Target | Measurement source |
|---|---|---|
| Health endpoint availability | 99.9% monthly | health/metrics exporter |
| Workflow terminal success | ≥99.0% monthly, excluding host-declared business failures | workflow journal + execution history |
| Policy authorization latency | p95 < 25 ms, p99 < 100 ms | runtime metrics/traces |
| Local skill invocation latency | p95 < 500 ms for non-network skills | skill duration metric |
| Remote dispatch latency | p95 < 2 s excluding skill runtime | distributed telemetry |
| Alert delivery | 99.0% within 60 s for Warning/Critical | alert router sink acknowledgements |
| Audit delivery (required mode) | 99.95% of required events | audit sink/health |
| Governance consistency | 100% of scans at `Consistent` outside declared maintenance | governance consistency report |
| Recovery point objective (RPO) | ≤15 minutes for journals/policy/coordination | backup cadence |
| Recovery time objective (RTO) | ≤60 minutes for coordinator/worker restart | incident exercises |
| Abandoned agent triage | 100% of non-terminal records reviewed within 24 h | agent recovery report |
| External/model failure budget | ≤5% retryable failures per 5-minute window | adapter/model metrics |

Availability excludes host-declared maintenance windows. Business failures
(invalid input, policy denial, domain errors) must be classified separately from
service failures.

## Error budgets

- 99.9% monthly availability ≈ 43 minutes of allowance.
- 99.0% workflow success ≈ 1% failed workflows.
- When an error budget is exhausted, freeze non-essential changes, prioritize
  reliability fixes, and require incident review before resuming normal release
  cadence.
- SLO breaches tied to an unreviewed threat-model assumption require security
  review before remediation is considered complete.

## Measurement rules

- Use `CorrelationIds` to correlate task/execution/workflow/node/worker and
  principal/tenant/agent dimensions.
- Metrics must remain low-cardinality; never use payloads, prompts, responses,
  credentials or raw error text as labels.
- Use `dco-readiness::SloTarget`/`SloMeasurement` for repeatable evaluations.
- Record p50/p95/p99 and error classes, not just averages.
- Distinguish service failures, policy denials, invalid requests, external-tool
  failures and model-provider failures.
- Exclude planned maintenance and host-declared business outcomes explicitly.

## Review cadence

- Daily: critical alerts, error-budget burn, worker heartbeat, governance
  consistency.
- Weekly: latency/cost trends, external/model failure classes, abandoned-agent
  recovery.
- Monthly: SLO review, capacity/ceiling review, backup/restore spot checks,
  threat-model delta.
- Quarterly: full DR exercise, credential rotation drill, dependency/security
  review, load/soak rerun.
