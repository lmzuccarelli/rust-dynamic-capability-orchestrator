# DCO Phase History

This page preserves the phase checkpoint notes and feature details moved
out of the main README.

## Completed checkpoints

### Current checkpoint: Phase 6.8 complete — Production readiness review

Phase 6.8 adds a `dco-readiness` load/soak/ceiling/SLO harness, a documented
threat model, proposed operational SLOs and an explicit production go/no-go
review. Local code-level readiness passes with conditions; production approval
requires host-specific transport, sandbox, secret, storage, DR and independent
security review. See
[`PRODUCTION_READINESS.md`](PRODUCTION_READINESS.md),
[`THREAT_MODEL.md`](THREAT_MODEL.md) and [`SLO.md`](SLO.md).

Phase 6 is now complete. See [`FEATURES.md`](FEATURES.md) for the full
feature catalogue.

Local verification: `cargo fmt --all`, `make ci`, template, conformance,
distributed demo and CLI checks passed.

### Previous checkpoint: Phase 6.7 complete — Developer experience and ecosystem

Phase 6.7 adds a standalone Rust skill template, `dco-conformance` skill/adapter
checks, the `dcoctl` configuration CLI, a distributed execution example, and
versioning/examples documentation. See
[`VERSIONING.md`](VERSIONING.md) and
[`EXAMPLES.md`](EXAMPLES.md).

Local verification: `cargo fmt --all`, `make ci`, the distributed example,
template test and CLI commands passed.

### Earlier checkpoint: Phase 6.6 complete — Deployment and runtime management

Phase 6.6 adds an optional `dco-deploy` crate with a versioned, validated
deployment configuration model, secret references, worker registration and
authentication contracts, credential rotation, drain/shutdown control, and
reference coordinator/worker systemd packaging. Upgrade and rollback guidance is
in [`UPGRADES.md`](UPGRADES.md). See
[`deploy/README.md`](../deploy/README.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 6.5 complete — Observability and operations

Phase 6.5 adds an optional `dco-observability` crate with correlation IDs,
W3C-style trace contexts, low-cardinality metrics and Prometheus rendering,
structured health probes and aggregation, operational alert routing, and
telemetry-safety validation. `docs/OPERATIONS.md` provides incident, recovery
and maintenance runbooks. See
[`OPERATIONS.md`](OPERATIONS.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 6.4 — Production persistence

Phase 6.4 adds an optional `dco-coordination` crate with a file-backed
transactional store providing atomic single/multi-key CAS, schema migration,
retention, backup/restore and fencing-friendly versioning. Shared adapters cover
leases, idempotency, policy snapshots, governance proposals, active alert sets
and workflow journals.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 6.3 complete — Process isolation and sandboxing

Phase 6.3 adds an optional `dco-sandbox` boundary for untrusted external
processes: explicit filesystem/network/environment/process policies, resource
limits, concurrency and lifecycle supervision, cancellation/timeout handling,
output caps, value-free audit and a `dco-adapters` process transport bridge.
`DenyAllSandboxBackend` fails closed until a host supplies a platform sandbox.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 6.2 complete — External capability integrations

Phase 6.2 adds an optional `dco-adapters` boundary for HTTP APIs, MCP tools and
external processes. External tools are exposed as typed DCO skills with input
and output schema validation, semantic version compatibility, timeouts,
cancellation, output-size limits and value-free call auditing. Identity, policy
and execution authority remain with the normal runtime.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 6.1 complete — Provider and model integrations

Phase 6.1 adds an optional `dco-models` crate with a provider-neutral model
interface, normalized timeout/retry/error handling, JSON structured-output
validation, token usage, and an OpenAI-compatible adapter over a host-supplied
transport. Deterministic routing, planning and execution remain independent of
any model provider.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 5.6 complete — Agent evaluation and admission criteria

Phase 5.6 adds comparative latency, cost, quality and operational-complexity
metrics, an admission gate that requires a documented reason and measurable
improvement over DAG composition, evaluation summaries, and adversarial coverage
for prompt injection, privilege escalation and delegation abuse. Phase 5 is now
complete.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 5.5 complete — Agent persistence and recovery

Phase 5.5 adds value-free lifecycle persistence, JSONL and in-memory lifecycle
stores, recovery assessment for abandoned and outcome-unknown agents,
host-authorized terminal recovery decisions, activity links to task and
execution records, and idempotency-key propagation into agent capability calls.
Non-terminal persisted agents cannot be reused before recovery.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 5.4 complete — Agent delegation and coordination

Phase 5.4 adds explicit typed delegation with `AgentDescriptor` input/output
schemas, host-authorized child budgets, parent/child ownership, bounded
delegation depth and lifetime delegation counts, bounded parallel exploration,
and guaranteed child cleanup. Parents cannot choose another identity, expand a
budget, or control unrelated agents.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 5.3 complete — Agent isolation and resource controls

Phase 5.3 adds host-supplied per-agent budgets for wall-clock time, tokens,
memory, tool invocations, concurrency and delegation depth. The supervisor
enforces deadlines and concurrency, capability calls consume the tool budget,
and token/memory accounting fails closed through the agent context. Cancellation
and deadlines now propagate into skill calls.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 5.2 complete — Agent-to-capability boundary

Phase 5.2 lets agents discover and request registered skills through the
orchestrator without exposing registry, policy, worker, or scheduling
internals. `OrchestratorAgentGateway` rebuilds each request from the
supervisor-issued agent context and routes it through the normal execution and
policy path. Policy audit events now record the requesting agent for both
granted and denied capability calls.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 5.1 complete — Agent contract and lifecycle

Phase 5.1 adds an optional `dco-agents` crate with an `Agent` contract distinct
from `Skill`, an explicit lifecycle (`Created`, `Ready`, `Running`, `Stopping`,
`Stopped`, `Failed`), host-authorized and bounded creation, identity-scoped
contexts, and owner-bound cleanup. The orchestrator exposes the boundary behind
the `agents` feature. Agents receive no registry, policy, worker, or scheduling
authority.

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo`
passed.

### Earlier checkpoint: Phase 4.25 complete — Recovery-audit anchor journal integrity

Phase 4.25 adds a SHA-256 hash chain and read-only integrity verification to
the local JSONL recovery-audit anchor transition journal. It detects modified
transitions, interior sequence gaps, reordered records, and broken predecessor
links.
Phase 4.24 legacy transitions remain readable and are explicitly reported
outside the chain. The hash chain detects internal tampering but does not
independently detect rollback or final-suffix truncation; those require a
separately protected external checkpoint. The anchor store must remain outside
the audit journal's trust boundary.

Local verification: `cargo fmt --all` and `make ci` passed.

### Earlier checkpoint: Phase 4.24 complete — Durable recovery-audit anchor storage

Phase 4.24 adds an append-only JSONL adapter for recovery-audit external
anchors, with synchronized CAS transitions and strict replay validation.

### Earlier checkpoint: Phase 4.23 complete — Authorized recovery-audit anchor administration

Phase 4.23 adds separate host authorization actions for inspecting and
advancing the external anchor protecting the recovery-audit journal. Both
operations use the existing recovery audit lifecycle, including required
pre-operation delivery and explicit reporting when terminal audit delivery
fails after a successful anchor advancement. When the audit sink is the
journal being anchored, the terminal event is intentionally an unanchored
suffix until a later explicit anchor operation.

Local verification: `cargo fmt --all` and `make ci` passed.

### Previous checkpoint: Phase 4.22 complete — Recovery audit external anchoring

Phase 4.22 added a host-owned compare-and-swap anchor for the recovery-audit
journal's SHA-256 chain, allowing the host to detect rollback and divergent
history independently of the journal file.

Phase 4.17 adds an external compare-and-swap anchor contract for the SHA-256
chain introduced in Phase 4.16. Hosts can commit a verified chain head to an
independently protected store, detect journal rollback or divergence, and
identify valid entries written since the last anchor. The in-memory anchor
adapter is for tests and development; production hosts must supply a durable
store outside the journal's trust boundary.

### Previous checkpoint: Phase 4.16 — Governance journal integrity

Phase 4.16 adds SHA-256 hash chaining and read-only verification to the
durable governance health-event journal. Legacy entries remain readable and
are reported as outside the integrity chain. The verifier detects changed
payloads, sequence gaps, missing or reordered entries, and broken predecessor
links. The chain is tamper-evident, not proof of authorship; hosts needing
authenticity must anchor its final digest externally.

### Previous distributed milestones

- Phase 3.5: durable remote attempt identity and exact status-query
  reconstruction.
- Phase 3.7: workflow-resumption leases, renewal and lease-loss cancellation.
- Phase 3.6: validated workflow resumption using trusted outputs without replaying
  successful nodes.
- Phase 3.4: worker-side result ledger and correlated remote status queries.
- Phase 3.3: value-free workflow journaling, recovery scanning and explicit
  reconciliation.
- Phase 3.2: cooperative remote cancellation, worker execution tracking, lease
  renewal, and worker heartbeat/liveness.
- Phase 3.1: placement-aware DAG execution across local and remote workers.
- Phase 3.0: per-invocation placement and conservative local/remote fallback.

## Feature phase details

### Phase 2.6

Persistent execution history supports a runtime-owned storage contract with
in-memory and JSONL adapters.

### Phase 2.7

Conservative stale-execution detection and host-driven recovery assessment are
available. Recovery never automatically replays work; retry may only be
considered when the host explicitly establishes idempotency.

### Phase 2.8

Bounded retry orchestration, host-supplied idempotency keys, and execution lease
contracts are available.

### Phase 2.9

Transport-independent worker advertisements, worker-directory and transport
contracts, versioned remote execution messages, deterministic worker selection,
and lease-fenced dispatch are available. This phase does not add a network
transport or distributed persistence adapter.

### Phase 3.0 — Placement-Aware Execution

The runtime now exposes an explicit placement-aware invocation boundary for
local or remote skill execution. Local execution remains the default; remote
placement is opt-in. Fallback is restricted to pre-dispatch conditions so
transport uncertainty or remote side effects cannot silently trigger duplicate
local execution.

### Phase 3.1 — Placement-Aware DAG Execution

`PlacementDagScheduler` executes dependency graphs through the Phase 3.0
local/remote dispatcher, preserving output bindings, bounded concurrency,
cancellation and workflow deadlines. Per-node execution locations are included
in the report.

### Phase 3.2

Remote cooperative cancellation, worker-side execution tracking, lease renewal
during long-running remote work, and explicit worker heartbeat/liveness
classification.

### Phase 3.3 — Workflow Recovery and Reconciliation

The placement-aware scheduler persists workflow and per-node lifecycle
snapshots. Recovery scanning identifies stale pending and in-flight nodes;
uncertain outcomes require authoritative evidence and explicit reconciliation.

### Phase 3.4 — Remote Outcome Resolution

Worker-side durable result ledger contracts, in-memory and JSONL adapters, and a
correlated remote status-query protocol. The worker ledger stores result
payloads and must be protected separately from the value-free workflow journal.

### Phase 3.5 — Durable Remote Attempt Identity

The workflow journal now stores the original worker, protocol version, execution
ID, lease-resource ID and fencing token before remote dispatch. Recovery code
can reconstruct the exact status query from a persisted node record, without
searching for another worker or replaying the invocation.

### Phase 3.6 — Safe workflow resumption

The scheduler verifies the persisted plan fingerprint and node identities,
reuses only confirmed successful nodes with host-restored outputs, and
dispatches only nodes still recorded as Pending. Running, OutcomeUnknown, and
Failed nodes are never replayed.

### Phase 4.14 — Governance Health Event Journal Resilience

The JSONL health-event journal now has deterministic fault-injection coverage
for partial appends and sync failures. Failed writers poison the open adapter;
reopening replays a complete durable entry or rejects a truncated record rather
than silently discarding it.

### Phase 4.13 — Durable Governance Health Event Journal

`dco-history` now provides a JSONL-backed `PolicyGovernanceHealthEventSink`.
Active alerts and detection/resolution transitions survive process restarts,
while repeated scans remain deduplicated. The adapter is intended for a
single local process; production multi-instance deployments should use a
shared transactional event store or their host alerting platform.

### Phase 4.15 — Governance health-event journal backup, restore, and retention

Phase 4.15 adds explicit backup, validated restore, and retention-filtered
replacement-copy operations for the local JSONL health-event journal. The source
journal is never rewritten or deleted by these operations.

### Phase 4.16 — Governance Journal Integrity and Verification

The durable JSONL health-event journal now writes a SHA-256 hash chain and
exposes a read-only integrity verification report. Existing entries remain
readable as legacy records and are explicitly reported as outside the chain.
Verification detects payload changes, sequence gaps, missing/reordered entries,
and broken predecessor links. The chain is tamper-evident, not an authenticity
mechanism: hosts requiring authenticity must anchor the final digest with an
external signature, MAC, or independently controlled immutable store.

Phase 4.18 adds read-only recovery assessment and anchor-aware backup
restoration for the governance health-event journal. Restores require an
external anchor, reject rollback/divergence and legacy records outside the hash
chain, and re-verify the copied destination. Valid post-anchor entries are
rejected by default and can only be preserved through an explicit operator
policy that reports them for review.

Phase 4.18 was locally verified with `cargo fmt --all` and `make ci`. The
recovery-assessment error is converted to its display string before being stored
in the value-free assessment report.

Phase 4.19 adds a host-authorized recovery administration facade. Journal
inspection and backup restoration have separate permissions; selecting the
preserve-and-report restore mode requires an additional explicit permission,
preventing time-of-check/time-of-use authorization gaps. The facade relies on
host-authenticated actors and does not implement authentication or role mapping
itself.

Phase 4.19 was locally verified with `cargo fmt --all` and `make ci`; all checks
passed.

Phase 4.21 adds a versioned SHA-256 hash chain and read-only integrity
verification to the recovery audit journal. Legacy event-only records remain
readable and are reported separately as unchained.

Phase 4.20 adds value-free audit events for recovery authorization
grants/denials and operation start/completion. Required mode persists the start
event before running recovery and explicitly reports when terminal audit
delivery fails after an operation has completed. A synchronously persisted JSONL
adapter is included for local deployments; production hosts should use an
independently protected audit destination.

Phase 4.20 was locally verified with `cargo fmt --all` and `make ci`; all checks
passed.

Phase 4.21 was locally verified; the project owner reports that all tests pass.
