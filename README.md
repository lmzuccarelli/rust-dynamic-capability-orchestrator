# DCO — Dynamic Capability Orchestrator

A Rust-first, local execution runtime where one orchestrator composes reusable skills. Autonomous agents are an optional escalation path, not the default unit of work.

## Current checkpoint: Phase 6.8 complete — Production readiness review

Phase 6.8 adds a `dco-readiness` load/soak/ceiling/SLO harness, a documented
threat model, proposed operational SLOs and an explicit production go/no-go
review. Local code-level readiness passes with conditions; production approval
requires host-specific transport, sandbox, secret, storage, DR and independent
security review. See
[`docs/PHASE_6_8.md`](docs/PHASE_6_8.md),
[`docs/PRODUCTION_READINESS.md`](docs/PRODUCTION_READINESS.md),
[`docs/THREAT_MODEL.md`](docs/THREAT_MODEL.md) and [`docs/SLO.md`](docs/SLO.md).

Phase 6 is now complete. See [`docs/FEATURES.md`](docs/FEATURES.md) for the full
feature catalogue.

Local verification: `cargo fmt --all`, `make ci`, template, conformance,
distributed demo and CLI checks passed.

## Previous checkpoint: Phase 6.7 complete — Developer experience and ecosystem

Phase 6.7 adds a standalone Rust skill template, `dco-conformance` skill/adapter
checks, the `dcoctl` configuration CLI, a distributed execution example, and
versioning/examples documentation. See
[`docs/PHASE_6_7.md`](docs/PHASE_6_7.md),
[`docs/VERSIONING.md`](docs/VERSIONING.md) and
[`docs/EXAMPLES.md`](docs/EXAMPLES.md).

Local verification: `cargo fmt --all`, `make ci`, the distributed example,
template test and CLI commands passed.

## Earlier checkpoint: Phase 6.6 complete — Deployment and runtime management

Phase 6.6 adds an optional `dco-deploy` crate with a versioned, validated
deployment configuration model, secret references, worker registration and
authentication contracts, credential rotation, drain/shutdown control, and
reference coordinator/worker systemd packaging. Upgrade and rollback guidance is
in [`docs/UPGRADES.md`](docs/UPGRADES.md). See
[`docs/PHASE_6_6.md`](docs/PHASE_6_6.md) and [`deploy/README.md`](deploy/README.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 6.5 complete — Observability and operations

Phase 6.5 adds an optional `dco-observability` crate with correlation IDs,
W3C-style trace contexts, low-cardinality metrics and Prometheus rendering,
structured health probes and aggregation, operational alert routing, and
telemetry-safety validation. `docs/OPERATIONS.md` provides incident, recovery
and maintenance runbooks. See
[`docs/PHASE_6_5.md`](docs/PHASE_6_5.md) and
[`docs/OPERATIONS.md`](docs/OPERATIONS.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 6.4 complete — Production persistence and distributed coordination

Phase 6.4 adds an optional `dco-coordination` crate with a file-backed
transactional store providing atomic single/multi-key CAS, schema migration,
retention, backup/restore and fencing-friendly versioning. Shared adapters cover
leases, idempotency, policy snapshots, governance proposals, active alert sets
and workflow journals. See [`docs/PHASE_6_4.md`](docs/PHASE_6_4.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 6.3 complete — Process isolation and sandboxing

Phase 6.3 adds an optional `dco-sandbox` boundary for untrusted external
processes: explicit filesystem/network/environment/process policies, resource
limits, concurrency and lifecycle supervision, cancellation/timeout handling,
output caps, value-free audit and a `dco-adapters` process transport bridge.
`DenyAllSandboxBackend` fails closed until a host supplies a platform sandbox.
See [`docs/PHASE_6_3.md`](docs/PHASE_6_3.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 6.2 complete — External capability integrations

Phase 6.2 adds an optional `dco-adapters` boundary for HTTP APIs, MCP tools and
external processes. External tools are exposed as typed DCO skills with input
and output schema validation, semantic version compatibility, timeouts,
cancellation, output-size limits and value-free call auditing. Identity, policy
and execution authority remain with the normal runtime. See
[`docs/PHASE_6_2.md`](docs/PHASE_6_2.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 6.1 complete — Provider and model integrations

Phase 6.1 adds an optional `dco-models` crate with a provider-neutral model
interface, normalized timeout/retry/error handling, JSON structured-output
validation, token usage, and an OpenAI-compatible adapter over a host-supplied
transport. Deterministic routing, planning and execution remain independent of
any model provider. See
[`docs/PHASE_6_1.md`](docs/PHASE_6_1.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 5.6 complete — Agent evaluation and admission criteria

Phase 5.6 adds comparative latency, cost, quality and operational-complexity
metrics, an admission gate that requires a documented reason and measurable
improvement over DAG composition, evaluation summaries, and adversarial coverage
for prompt injection, privilege escalation and delegation abuse. Phase 5 is now
complete. See [`docs/PHASE_5_6.md`](docs/PHASE_5_6.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 5.5 complete — Agent persistence and recovery

Phase 5.5 adds value-free lifecycle persistence, JSONL and in-memory lifecycle
stores, recovery assessment for abandoned and outcome-unknown agents,
host-authorized terminal recovery decisions, activity links to task and
execution records, and idempotency-key propagation into agent capability calls.
Non-terminal persisted agents cannot be reused before recovery. See
[`docs/PHASE_5_5.md`](docs/PHASE_5_5.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 5.4 complete — Agent delegation and coordination

Phase 5.4 adds explicit typed delegation with `AgentDescriptor` input/output
schemas, host-authorized child budgets, parent/child ownership, bounded
delegation depth and lifetime delegation counts, bounded parallel exploration,
and guaranteed child cleanup. Parents cannot choose another identity, expand a
budget, or control unrelated agents. See
[`docs/PHASE_5_4.md`](docs/PHASE_5_4.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 5.3 complete — Agent isolation and resource controls

Phase 5.3 adds host-supplied per-agent budgets for wall-clock time, tokens,
memory, tool invocations, concurrency and delegation depth. The supervisor
enforces deadlines and concurrency, capability calls consume the tool budget,
and token/memory accounting fails closed through the agent context. Cancellation
and deadlines now propagate into skill calls. See
[`docs/PHASE_5_3.md`](docs/PHASE_5_3.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 5.2 complete — Agent-to-capability boundary

Phase 5.2 lets agents discover and request registered skills through the
orchestrator without exposing registry, policy, worker, or scheduling
internals. `OrchestratorAgentGateway` rebuilds each request from the
supervisor-issued agent context and routes it through the normal execution and
policy path. Policy audit events now record the requesting agent for both
granted and denied capability calls. See
[`docs/PHASE_5_2.md`](docs/PHASE_5_2.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 5.1 complete — Agent contract and lifecycle

Phase 5.1 adds an optional `dco-agents` crate with an `Agent` contract distinct
from `Skill`, an explicit lifecycle (`Created`, `Ready`, `Running`, `Stopping`,
`Stopped`, `Failed`), host-authorized and bounded creation, identity-scoped
contexts, and owner-bound cleanup. The orchestrator exposes the boundary behind
the `agents` feature. Agents receive no registry, policy, worker, or scheduling
authority. See [`docs/PHASE_5_1.md`](docs/PHASE_5_1.md).

Local verification: `cargo fmt --all`, `make ci`, and `cargo run -p dco-demo` passed.

## Earlier checkpoint: Phase 4.25 complete — Recovery-audit anchor journal integrity

Phase 4.25 adds a SHA-256 hash chain and read-only integrity verification to
the local JSONL recovery-audit anchor transition journal. It detects modified
transitions, interior sequence gaps, reordered records, and broken predecessor links.
Phase 4.24 legacy transitions remain readable and are explicitly reported
outside the chain. The hash chain detects internal tampering but does not independently
detect rollback or final-suffix truncation; those require a separately protected
external checkpoint. The anchor store must remain outside the audit journal's
trust boundary. See [`docs/PHASE_4_25.md`](docs/PHASE_4_25.md).

Local verification: `cargo fmt --all` and `make ci` passed.

## Earlier checkpoint: Phase 4.24 complete — Durable recovery-audit anchor storage

Phase 4.24 adds an append-only JSONL adapter for recovery-audit external
anchors, with synchronized CAS transitions and strict replay validation.
See [`docs/PHASE_4_24.md`](docs/PHASE_4_24.md).

## Earlier checkpoint: Phase 4.23 complete — Authorized recovery-audit anchor administration

Phase 4.23 adds separate host authorization actions for inspecting and
advancing the external anchor protecting the recovery-audit journal. Both
operations use the existing recovery audit lifecycle, including required
pre-operation delivery and explicit reporting when terminal audit delivery
fails after a successful anchor advancement. When the audit sink is the
journal being anchored, the terminal event is intentionally an unanchored
suffix until a later explicit anchor operation. See
[`docs/PHASE_4_23.md`](docs/PHASE_4_23.md).

Local verification: `cargo fmt --all` and `make ci` passed.

## Previous checkpoint: Phase 4.22 complete — Recovery audit external anchoring

Phase 4.22 added a host-owned compare-and-swap anchor for the recovery-audit
journal's SHA-256 chain, allowing the host to detect rollback and divergent
history independently of the journal file. See
[`docs/PHASE_4_22.md`](docs/PHASE_4_22.md).

Phase 4.17 adds an external compare-and-swap anchor contract for the SHA-256
chain introduced in Phase 4.16. Hosts can commit a verified chain head to an
independently protected store, detect journal rollback or divergence, and
identify valid entries written since the last anchor. The in-memory anchor
adapter is for tests and development; production hosts must supply a durable
store outside the journal's trust boundary. See
[`docs/PHASE_4_17.md`](docs/PHASE_4_17.md).

## Previous checkpoint: Phase 4.16 complete — Governance journal integrity and verification

Phase 4.16 adds SHA-256 hash chaining and read-only verification to the
durable governance health-event journal. Legacy entries remain readable and
are reported as outside the integrity chain. The verifier detects changed
payloads, sequence gaps, missing or reordered entries, and broken predecessor
links. The chain is tamper-evident, not proof of authorship; hosts needing
authenticity must anchor its final digest externally. See
[`docs/PHASE_4_16.md`](docs/PHASE_4_16.md).
## Previous distributed milestones

- Phase 3.5: durable remote attempt identity and exact status-query reconstruction. See [`docs/PHASE_3_5.md`](docs/PHASE_3_5.md).
- Phase 3.7: workflow-resumption leases, renewal and lease-loss cancellation. See [`docs/PHASE_3_7.md`](docs/PHASE_3_7.md).
- Phase 3.6: validated workflow resumption using trusted outputs without replaying successful nodes. See [`docs/PHASE_3_6.md`](docs/PHASE_3_6.md).
- Phase 3.4: worker-side result ledger and correlated remote status queries. See [`docs/PHASE_3_4.md`](docs/PHASE_3_4.md).
- Phase 3.3: value-free workflow journaling, recovery scanning and explicit reconciliation. See [`docs/PHASE_3_3.md`](docs/PHASE_3_3.md).
- Phase 3.2: cooperative remote cancellation, worker execution tracking, lease renewal, and worker heartbeat/liveness. See [`docs/PHASE_3_2.md`](docs/PHASE_3_2.md).
- Phase 3.1: placement-aware DAG execution across local and remote workers. See [`docs/PHASE_3_1.md`](docs/PHASE_3_1.md).
- Phase 3.0: per-invocation placement and conservative local/remote fallback. See [`docs/PHASE_3_0.md`](docs/PHASE_3_0.md).


## Architecture

```text
User / Application
       |
       v
  Orchestrator
       |
       +---- Capability Router (deterministic / optional Jev)
       |         |
       |         +---- Confidence + abstention + optional deterministic fallback
       |         |
       |         +---- Route -> Action -> typed parameters
       |
       +---- Capability Discovery ---- Skill Registry / Manifest Catalog
       |
       +---- Planner interface
       |         |
       |         +---- Deterministic planner (current)
       |         +---- LLM planner (future adapter)
       |
       v
  Validated Execution Plan
       |
       v
  Execution Engine ------ Policy Engine
       |
       v
  DAG Scheduler
       |
       v
  Local Rust Skills

  Explicit distributed path:
  DistributedExecutor -> WorkerDirectory -> WorkerTransport -> Remote Worker

  Optional agent path:
  Orchestrator -> AgentSupervisor -> Agent
```

The planner proposes a plan; it does not authorize it. The runtime validates the graph, resolves every skill, and checks all permissions before starting work. Each invocation is also authorized at execution time. Skill manifest permissions and discovery tags are declarations/metadata, never authorization grants.

## Run

Requires Rust stable (edition 2021).

```bash
cargo run -p dco-demo
```

Or use the Makefile:

```bash
make help
make ci
make demo
```

## Workspace crates

- `dco-core`: shared skill contracts, schema types, context and errors
- `dco-registry`: skill registration, catalog and lexical discovery
- `dco-security`: identity-based capability grant enforcement, versioned policy snapshots, audit contracts, governance lifecycle and host-authorized administration
- `dco-runtime`: skill invocation, plan validation, preflight, DAG scheduling, bounded concurrency, reliability primitives and transport-independent distributed dispatch
- `dco-history`: in-memory / JSONL execution history, workflow journal, worker result ledger, recovery assessment, local worker directory, in-memory policy audit sink and policy-change revision ledger
- `dco-agents`: optional agent contract, host-authorized creation policy, lifecycle supervisor, owner-bound cleanup, orchestrator-backed capability gateway, per-agent resource budgets, typed bounded delegation, lifecycle persistence, recovery and admission evaluation
- `dco-models`: optional provider-neutral model contracts, timeout/retry/error normalization, structured-output validation and an OpenAI-compatible adapter over a host-supplied transport
- `dco-adapters`: optional external-tool boundary for HTTP, MCP and process integrations with typed schemas, version compatibility, limits and value-free call auditing
- `dco-sandbox`: optional process-isolation contract with filesystem/network/environment/process policies, resource limits, lifecycle supervision, audit and a fail-closed default backend
- `dco-coordination`: optional shared transactional store with atomic CAS, fencing-friendly versioning, schema migration, retention, backup/restore and shared adapters for leases, idempotency, policy, governance, alerts and workflow journals
- `dco-observability`: optional correlation IDs, trace contexts, metrics with Prometheus rendering, health probes, alert routing and telemetry-safety validation
- `dco-deploy`: optional validated deployment configuration, worker registration/authentication and credential rotation contracts, graceful drain/shutdown control and reference coordinator/worker packaging
- `dco-conformance`: reusable skill and external-adapter conformance checks
- `dco-cli`: `dcoctl` operator/developer CLI for deployment config validation and rendering
- `dco-readiness`: optional load/soak harness, resource-ceiling checks and SLO evaluation for production-readiness reviews
- `dco-orchestrator`: discovery facade, hybrid dispatch, execution governance and observability, provider-neutral routing/planning interfaces, optional Jev adapter (`--features jev`) and optional agent boundary (`--features agents`)
- `dco-skills`: example skills
- `dco-demo`: runnable demonstration

## Design constraints

1. Prefer skills over spawning agents.
2. Keep orchestration independent of model providers.
3. Keep authorization outside the LLM and outside skill self-declarations.
4. Keep the initial runtime local; design contracts so remote execution can be added later.
5. Treat skill inputs and outputs as untrusted data at trust boundaries.
6. The runtime owns scheduling; skills do not schedule sibling work.


## Optional Jev routing

Enable the adapter with `cargo check --workspace --all-features` and configure
`TYPESAFE_API_KEY`. `JevCapabilityRouter` only chooses among route/action pairs
registered in DCO. It does not generate skill IDs or missing parameters.
Only intent and supplied parameter names are sent to Jev; parameter values
remain local. Use `Orchestrator::route_async` from Tokio applications because
the current TypeSafe Rust client's `ask` method is blocking. See
`docs/PHASE_2_3.md`.


## Optional model provider

`dco-models` provides a provider-neutral model boundary for optional planning or
agent reasoning. Hosts supply a `ModelProvider` (or the OpenAI-compatible
adapter plus a `ModelTransport`) and keep credentials in their own secret store.
`ModelClient` normalizes timeouts, bounded retries, rate-limit hints, provider
errors and JSON-object structured output. Deterministic routing and execution do
not depend on it. See [`docs/PHASE_6_1.md`](docs/PHASE_6_1.md).


## Optional external capabilities

`dco-adapters` maps HTTP APIs, MCP tools and external processes to typed DCO
skills. The runtime still authorizes every call; the adapter boundary adds input
and output schema validation, semantic version compatibility, per-call timeouts,
cancellation, output-size limits and value-free audit records. HTTP, MCP and
process transports are host-supplied; the crate itself does not embed network or
sandbox implementations. `dco-sandbox` supplies the process-isolation contract
and fail-closed default backend; hosts provide the platform-specific sandbox.
See [`docs/PHASE_6_2.md`](docs/PHASE_6_2.md) and
[`docs/PHASE_6_3.md`](docs/PHASE_6_3.md).


## Optional shared coordination

`dco-coordination` provides a file-backed shared transactional store for local
multi-coordinator deployments, with atomic CAS, multi-key transactions, schema
migration, retention and backup/restore. Shared adapters cover leases,
idempotency, policy snapshots, governance proposals, active alerts and workflow
journals. It is not a consensus system; cross-region and multi-master
deployments need a transactional database adapter satisfying the same
`CoordinationStore` contract. See [`docs/PHASE_6_4.md`](docs/PHASE_6_4.md).


## Optional observability and operations

`dco-observability` provides correlation IDs, trace contexts, a low-cardinality
metric registry with Prometheus text rendering, structured health probes and
alert routing. Metric labels reject payload/secret-bearing keys, and health and
alert summaries are value-free by contract. Operational procedures are in
[`docs/OPERATIONS.md`](docs/OPERATIONS.md); API details are in
[`docs/PHASE_6_5.md`](docs/PHASE_6_5.md).


## Reference deployment

`deploy/` contains validated coordinator and worker configuration examples,
systemd unit templates and a packaging README. `dco-deploy` defines the stable
configuration model, worker registration/authentication and credential-rotation
contracts, and graceful drain/shutdown control. Upgrade, compatibility and
rollback policy is in [`docs/UPGRADES.md`](docs/UPGRADES.md). See
[`docs/PHASE_6_6.md`](docs/PHASE_6_6.md) and [`deploy/README.md`](deploy/README.md).


## Developer tools and examples

- Skill template: `templates/skill-rust`.
- Conformance: `make conformance` / `cargo test -p dco-conformance`.
- CLI: `cargo run -p dco-cli -- config validate deploy/coordinator.json`.
- Local/secured/agent demo: `make demo`.
- Distributed demo: `make distributed-demo`.
- Versioning policy: [`docs/VERSIONING.md`](docs/VERSIONING.md).
- End-to-end catalogue: [`docs/EXAMPLES.md`](docs/EXAMPLES.md).


## Production readiness

`dco-readiness` provides repeatable load/soak runs, latency/cost/concurrency/
memory ceiling checks and SLO evaluation. The production review is in
[`docs/PRODUCTION_READINESS.md`](docs/PRODUCTION_READINESS.md), with
[`docs/THREAT_MODEL.md`](docs/THREAT_MODEL.md), [`docs/SLO.md`](docs/SLO.md),
[`docs/OPERATIONS.md`](docs/OPERATIONS.md) and [`docs/UPGRADES.md`](docs/UPGRADES.md).

Local code-level readiness passes with conditions. Production approval requires
host-specific authenticated transport, a real OS sandbox backend, protected
durable audit/anchors, a production coordination adapter for multi-machine
writes, validated secrets, target-environment load/DR exercises and independent
security review.


## Optional agent runtime

Agents are optional and distinct from skills. Enable the boundary with the
`agents` feature on `dco-orchestrator`, construct an `AgentSupervisor` from a
host-owned `AgentFactory` and `AgentCreationAuthorizer`, and attach it with
`Orchestrator::with_agent_supervisor`. Creation, running, and owner-bound
shutdown then flow through `spawn_agent`, `run_agent`, and `shutdown_agent`.
`DenyAllAgentCreation` is the default fail-closed policy. Agents receive only
an identity-scoped context and have no registry, policy, worker, or scheduling
access. Through that context they can discover and request registered skills;
each request is rebuilt from the agent identity and routed through the normal
runtime authorization path. Host-supplied budgets bound wall-clock time, tokens,
memory, tool invocations, concurrency and delegation depth. A parent agent can
delegate one typed child task through a host-authorized gateway; child identity,
principal, tenant, budget and cleanup remain supervisor-controlled. Lifecycle
metadata can be persisted without payloads or reasoning, and persisted
non-terminal agents require explicit authorized recovery before reuse. Agent
admission requires a documented reason plus measured quality improvement within
latency, cost and complexity limits compared with deterministic DAG composition.
See [`docs/PHASE_5_1.md`](docs/PHASE_5_1.md),
[`docs/PHASE_5_2.md`](docs/PHASE_5_2.md),
[`docs/PHASE_5_3.md`](docs/PHASE_5_3.md),
[`docs/PHASE_5_4.md`](docs/PHASE_5_4.md),
[`docs/PHASE_5_5.md`](docs/PHASE_5_5.md) and
[`docs/PHASE_5_6.md`](docs/PHASE_5_6.md).


See [`docs/PHASE_2_4.md`](docs/PHASE_2_4.md) for the hybrid dispatch policy and API examples.


See [`docs/PHASE_2_5.md`](docs/PHASE_2_5.md) for execution budgets, cancellation and telemetry.


## Phase 2.6

Persistent execution history with a runtime-owned storage contract and in-memory / JSONL adapters is documented in [Phase 2.6](docs/PHASE_2_6.md).


## Phase 2.7

Conservative stale-execution detection and host-driven recovery assessment are documented in [Phase 2.7](docs/PHASE_2_7.md). Recovery never automatically replays work; retry may only be considered when the host explicitly establishes idempotency.


## Phase 2.8

Bounded retry orchestration, host-supplied idempotency keys, and execution lease contracts are documented in [Phase 2.8](docs/PHASE_2_8.md).

## Phase 2.9

Transport-independent worker advertisements, worker-directory and transport contracts, versioned remote execution messages, deterministic worker selection, and lease-fenced dispatch are documented in [Phase 2.9](docs/PHASE_2_9.md). The phase does not add a network transport or distributed persistence adapter.


## Phase 3.0 — Placement-Aware Execution

The runtime now exposes an explicit placement-aware invocation boundary for local or remote skill execution. Local execution remains the default; remote placement is opt-in. Fallback is restricted to pre-dispatch conditions so transport uncertainty or remote side effects cannot silently trigger duplicate local execution. See `docs/PHASE_3_0.md`.


## Phase 3.1 — Placement-Aware DAG Execution

`PlacementDagScheduler` executes dependency graphs through the Phase 3.0 local/remote dispatcher, preserving output bindings, bounded concurrency, cancellation and workflow deadlines. Per-node execution locations are included in the report. See `docs/PHASE_3_1.md`.


## Phase 3.2

Remote cooperative cancellation, worker-side execution tracking, lease renewal during long-running remote work, and explicit worker heartbeat/liveness classification. See [`docs/PHASE_3_2.md`](docs/PHASE_3_2.md).

## Phase 3.3 — Workflow Recovery and Reconciliation

The placement-aware scheduler persists workflow and per-node lifecycle snapshots. Recovery scanning identifies stale pending and in-flight nodes; uncertain outcomes require authoritative evidence and explicit reconciliation. See [`docs/PHASE_3_3.md`](docs/PHASE_3_3.md).

## Phase 3.4 — Remote Outcome Resolution

Worker-side durable result ledger contracts, in-memory and JSONL adapters, and a correlated remote status-query protocol. The worker ledger stores result payloads and must be protected separately from the value-free workflow journal. See [`docs/PHASE_3_4.md`](docs/PHASE_3_4.md).

## Phase 3.5 — Durable Remote Attempt Identity

The workflow journal now stores the original worker, protocol version, execution ID, lease-resource ID and fencing token before remote dispatch. Recovery code can reconstruct the exact status query from a persisted node record, without searching for another worker or replaying the invocation. See [`docs/PHASE_3_5.md`](docs/PHASE_3_5.md).


## Phase 3.6 — Safe workflow resumption

The scheduler verifies the persisted plan fingerprint and node identities,
reuses only confirmed successful nodes with host-restored outputs, and
dispatches only nodes still recorded as Pending. Running, OutcomeUnknown, and
Failed nodes are never replayed. See [`docs/PHASE_3_6.md`](docs/PHASE_3_6.md).


## Phase 4.14 — Governance Health Event Journal Resilience

The JSONL health-event journal now has deterministic fault-injection coverage for partial appends and sync failures. Failed writers poison the open adapter; reopening replays a complete durable entry or rejects a truncated record rather than silently discarding it. See [`docs/PHASE_4_14.md`](docs/PHASE_4_14.md).

## Phase 4.13 — Durable Governance Health Event Journal

`dco-history` now provides a JSONL-backed `PolicyGovernanceHealthEventSink`.
Active alerts and detection/resolution transitions survive process restarts,
while repeated scans remain deduplicated. The adapter is intended for a
single local process; production multi-instance deployments should use a
shared transactional event store or their host alerting platform. See
[`docs/PHASE_4_13.md`](docs/PHASE_4_13.md).


## Phase 4.15 — Governance health-event journal backup, restore, and retention

Phase 4.15 adds explicit backup, validated restore, and retention-filtered
replacement-copy operations for the local JSONL health-event journal. The source
journal is never rewritten or deleted by these operations. See
[PHASE_4_15.md](docs/PHASE_4_15.md).


## Phase 4.16 — Governance Journal Integrity and Verification

The durable JSONL health-event journal now writes a SHA-256 hash chain and exposes
a read-only integrity verification report. Existing entries remain readable as
legacy records and are explicitly reported as outside the chain. Verification
detects payload changes, sequence gaps, missing/reordered entries, and broken
predecessor links. The chain is tamper-evident, not an authenticity mechanism:
hosts requiring authenticity must anchor the final digest with an external
signature, MAC, or independently controlled immutable store. See
[`docs/PHASE_4_16.md`](docs/PHASE_4_16.md).


Phase 4.18 adds read-only recovery assessment and anchor-aware backup restoration for the governance health-event journal. Restores require an external anchor, reject rollback/divergence and legacy records outside the hash chain, and re-verify the copied destination. Valid post-anchor entries are rejected by default and can only be preserved through an explicit operator policy that reports them for review.


Phase 4.18 was locally verified with `cargo fmt --all` and `make ci`. The recovery-assessment error is converted to its display string before being stored in the value-free assessment report.


Phase 4.19 adds a host-authorized recovery administration facade. Journal inspection and backup restoration have separate permissions; selecting the preserve-and-report restore mode requires an additional explicit permission, preventing time-of-check/time-of-use authorization gaps. The facade relies on host-authenticated actors and does not implement authentication or role mapping itself.


Phase 4.19 was locally verified with `cargo fmt --all` and `make ci`; all checks passed.


Phase 4.21 adds a versioned SHA-256 hash chain and read-only integrity verification to the recovery audit journal. Legacy event-only records remain readable and are reported separately as unchained. See [`docs/PHASE_4_21.md`](docs/PHASE_4_21.md).

Phase 4.20 adds value-free audit events for recovery authorization grants/denials and operation start/completion. Required mode persists the start event before running recovery and explicitly reports when terminal audit delivery fails after an operation has completed. A synchronously persisted JSONL adapter is included for local deployments; production hosts should use an independently protected audit destination. See [`docs/PHASE_4_20.md`](docs/PHASE_4_20.md).


Phase 4.20 was locally verified with `cargo fmt --all` and `make ci`; all checks passed.


Phase 4.21 was locally verified; the project owner reports that all tests pass.
