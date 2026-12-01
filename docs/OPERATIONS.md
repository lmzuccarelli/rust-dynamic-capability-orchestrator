# DCO Operations Runbook

This document covers incident response, recovery and maintenance for DCO
deployments. It assumes the host has configured the shared coordination store,
durable journals, policy stores, alert sinks and observability exports described
in the Phase 4–6 documentation.

## Observability baseline

- Scrape the Prometheus text rendering from `MetricsSnapshot`.
- Export `OperationsHealthReport` as JSON to the dashboard/health endpoint.
- Route `OperationalAlert` values to paging, chat, incident tooling or webhooks
  based on severity and component.
- Correlate logs and traces with `CorrelationIds`: task, execution, workflow,
  node, worker, principal, tenant and optional agent/trace IDs.
- Never add skill inputs, outputs, model prompts/responses, credentials or raw
  error bodies to logs, traces, metrics or alerts.

## Incident severity

- **Critical:** data loss/corruption risk, failed authorization boundary,
  unrecoverable workflow progress, unavailable shared store, or alerting outage.
- **Warning:** degraded recovery, stale publication, expired proposals, worker
  liveness loss, repeated external/model failures, or elevated latency.
- **Info:** lifecycle transitions and expected maintenance events.

Escalate critical incidents to the host security/on-call owner. Preserve audit,
journal and coordination-store evidence before remediation when safe.

## Workflow recovery

1. Inspect workflow recovery findings and node states.
2. Do not replay `Running`, `OutcomeUnknown` or `Failed` nodes.
3. Confirm the original worker/attempt identity and fencing token from the
   journal before querying a remote worker.
4. Reconcile only with authoritative host evidence; persist terminal outcome and
   evidence through the reconciliation API.
5. Resume only when every node is `Pending` or `Succeeded`, the plan fingerprint
   and policy generation match, and the host supplies trusted outputs.
6. Treat a stale coordinator claim as evidence of a competing owner; never
   bypass fencing by editing the journal directly.

## Policy and governance recovery

1. Run the governance consistency report and compare active, durable and ledger
   state.
2. If publication is pending, inspect the persisted proposal and durable policy
   generation before retrying publication.
3. Do not silently rewrite policy snapshots to repair drift; require authorized
   host reconciliation.
4. Expire or reject stale proposals through the governed lifecycle.
5. Preserve denial/approval audit records. Do not reuse a published proposal ID.

## Shared store and coordination

1. Confirm the shared filesystem or database is reachable and writable.
2. A lock timeout usually means a slow/aborted writer; check for a stale lock
   before removing it manually. The adapter removes locks older than its
   configured threshold.
3. Restore only validated backups and only in a maintenance window; restore can
   roll back concurrent updates.
4. Run schema migrations explicitly and verify the reported schema version.
5. Apply retention by prefix and cutoff; do not prune active workflow, lease,
   idempotency or policy keys.
6. Verify that the backing filesystem/database provides the lock and atomic
   rename/CAS semantics the adapter requires. Do not use unsupported network
   filesystems for multi-coordinator claims.

## Model provider incidents

1. Check normalized provider errors: authentication, rate limit, timeout,
   provider unavailable or invalid structured output.
2. Authentication failures require host credential rotation; never log the key.
3. Rate limits use bounded retries and `Retry-After`; do not increase retry
   counts without cost/latency review.
4. Fall back to deterministic routing/planning when a model provider is
   unavailable. Deterministic execution remains the default path.
5. Reject model output that fails schema/plan validation; never treat model text
   as authorization.

## External tools and sandbox

1. Version incompatibility: register a compatible adapter or update the required
   version deliberately.
2. Input/output schema failures: treat as contract violations; do not bypass the
   typed skill boundary.
3. Policy denial: verify principal, tenant, resource attributes and grants; do
   not retry with an elevated identity.
4. Sandbox unavailable or policy violation: fail closed. Verify the platform
   sandbox backend and declared filesystem/network/environment/process policy.
5. Timeout/cancellation: confirm the backend terminated the child process; a
   backend that leaves orphan processes is unsafe.
6. Audit sink failure in required mode is a failed call; repair the sink before
   retrying.

## Agent recovery

1. Read persisted agent lifecycle records; classify terminal, idle, abandoned or
   outcome-unknown.
2. Do not automatically resume abandoned or outcome-unknown agents.
3. Require authorized `Retire` or `MarkFailed` decisions.
4. Use persisted task/execution/idempotency links to reconcile side effects
   through the execution history and host contracts.
5. Resume work only by creating a new agent through the normal creation policy;
   recovery never bypasses admission or authorization.

## Backup, restore and retention

- Back up durable journals, policy snapshots, coordination state and audit sinks
  on a schedule and before upgrades.
- Validate backups before restore; restore to a new location when possible.
- Re-verify integrity and anchors after restore.
- Retain audit and lifecycle metadata according to host policy; prune only
  terminal/expired keys and never active claims.
- Test restore and rollback procedures regularly.

## Maintenance and upgrades

1. Drain coordinators and stop admitting new workflows.
2. Flush/synchronize journals and coordination state.
3. Back up all durable stores and record schema versions.
4. Apply migrations explicitly and verify health/metrics.
5. Restart coordinators/workers, confirm leases and heartbeat recovery, then
   re-enable admission.
6. Roll back only with a compatible schema and validated backup.

## Telemetry hygiene review

Before adding a new log field, metric label, health summary or alert:

- confirm it is an identifier, status, count, duration or value-free reason;
- confirm it is not a payload, prompt, response, credential or raw error;
- confirm metric labels are low-cardinality and bounded;
- confirm correlation fields use the standard names and validation.
