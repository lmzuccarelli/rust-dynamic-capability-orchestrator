# Capability-First AI Orchestration
### A simpler, safer and more efficient approach to building AI-powered systems

## TL;DR — The idea

Most emerging AI architectures lean heavily on autonomous agents: multiple agents reasoning, delegating tasks and communicating with one another.

But do we really need an agent for every task?

Our proposal is to build a **capability-first orchestration runtime**: one central orchestrator that dynamically discovers, selects and executes specialised capabilities (skills), using the simplest and most efficient decision mechanism available.

Instead of defaulting to multiple autonomous agents, we use deterministic routing and structured workflows wherever possible, and introduce LLM reasoning or autonomous agents only when the task genuinely requires them.

**The core idea: use intelligence where it adds value, not everywhere.**

## 1. Architecture

The architecture is built around clear separation of responsibilities:

- **Orchestrator:** The central control plane. Understands the request, coordinates planning and manages task execution.
- **Capability Registry:** Maintains a catalogue of available skills, their descriptions, input/output schemas and metadata.
- **Routing Layer:** Maps user intent to a predefined capability and action. Uses deterministic routing or an optional Jev-based decision mechanism to avoid unnecessary LLM reasoning.
- **Planner:** Composes multiple capabilities into workflows when a request requires several steps or dependencies.
- **Runtime / Scheduler:** Executes workflows, manages concurrency, dependencies and task lifecycle.
- **Security / Policy Engine:** Independently authorises execution based on trusted caller context and policy. A capability cannot grant itself permissions simply by declaring them.
- **Skills:** Small, specialised and bounded units of functionality. They perform work without becoming independent orchestrators.
- **Optional Agent Layer:** Can be introduced for complex reasoning, parallel exploration or tasks that genuinely benefit from autonomy.

The architecture is provider-independent and designed to be local-first, with the ability to evolve towards distributed execution.

## 2. How it works

A request follows an escalation path:

1. **Direct routing:** If the request maps clearly to one capability, execute it directly.
2. **Workflow composition:** If several capabilities are required, build a structured execution plan and resolve dependencies.
3. **Reasoning escalation:** If the task is ambiguous or too complex for deterministic mechanisms, involve an LLM planner.
4. **Agent escalation:** Only when autonomy, independent exploration or parallel reasoning is justified.

At every stage, the runtime remains responsible for execution and security enforcement.

## 3. Key benefits

**Cost efficiency**
- Avoids unnecessary LLM calls for straightforward operations.
- Reduces token consumption through deterministic routing and structured execution.
- Uses more expensive reasoning only when needed.

**Security and governance**
- Centralises authorisation and execution controls.
- Enforces permissions independently of AI decisions.
- Limits capabilities to explicitly defined responsibilities.
- Avoids uncontrolled agent spawning and permission escalation.

**Reduced architectural complexity**
- Avoids introducing multiple autonomous agents when simple capabilities are sufficient.
- Keeps responsibilities clearly separated.
- Makes execution easier to understand, test and troubleshoot.

**Modularity and extensibility**
- New capabilities can be registered without redesigning the orchestrator.
- Skills can be reused across different workflows.
- Supports different AI providers without tying the architecture to one model.

**Scalability**
- Supports concurrent workflow execution.
- Creates a path towards distributed capability execution.
- Allows autonomous agents to be added selectively rather than making them a mandatory architectural dependency.

## 4. Current progress

Phase 4.6 adds administrative inspection for governed policy changes. Hosts can
retrieve complete proposal revision history from the bundled in-memory and
JSONL stores, and obtain read-only lifecycle summaries including proposals
whose expiry is due but has not yet been persisted as `Expired`. Inspection
never changes proposal state. Custom stores retain compatibility through a
default latest-snapshot history implementation and can override it for full
history. The active `VersionedIdentityPolicy` remains the only authorization
authority. See the prior Phase 4 governance docs.

We have already developed a working Rust prototype covering the foundational architecture:

- Capability registration and discovery.
- Schema-driven capability composition.
- Dependency-aware DAG workflow execution.
- Concurrency management.
- Policy-based authorisation.
- Deterministic intent routing.
- Jev integration as an optional bounded routing mechanism.
- Controlled fallback between routing mechanisms.

The hybrid dispatcher now brings the routing and planning mechanisms together. Subsequent milestones add execution governance, history, recovery, reliability primitives, and a transport-independent distributed worker boundary.

## 5. The proposal

Rather than committing immediately to a complex multi-agent architecture, we propose evaluating this capability-first approach through a focused proof of concept.

The objective is to demonstrate that we can deliver AI-powered workflows with:

- Lower unnecessary model usage.
- Stronger security and governance.
- Greater control over execution.
- Simpler architecture and maintainability.
- Flexibility to introduce agents where they provide measurable value.

**The guiding principle: agents should be an option, not an architectural requirement.**

## Phase 2.4 — Hybrid dispatch

The hybrid dispatcher prioritizes direct bounded routing, falls back to schema-driven workflow planning, returns clarification requests for unresolved inputs, and exposes optional advanced-planner escalation. Execution and authorization remain in the runtime.

## Phase 2.5 — Execution governance and observability

Host-controlled node/concurrency/time budgets, cancellation tokens, structured execution lifecycle events, dispatch decision traces and policy authorization tracing.

## Phase 2.6 — Persistent Execution History

The runtime now exposes a storage-neutral execution history contract. The separate `dco-history` crate provides in-memory and append-only JSONL stores. History records include execution identifiers, status, timestamps, node count, and value-free lifecycle events; skill inputs and outputs are excluded.

## Phase 2.7 — Conservative Execution Recovery

The history store can now enumerate latest execution snapshots. `dco-history::RecoveryManager` identifies stale `Running` records and produces a conservative recommendation. Retry is only considered when the trusted host explicitly attests idempotency; unknown or non-idempotent work requires review. Recovery never automatically replays a skill.

## Phase 2.8 — Execution Reliability Primitives

The runtime now exposes lease and idempotency storage contracts, a bounded retry policy, and host-controlled retry classification. In-memory adapters are supplied by `dco-history`. Retries require a stable host idempotency key and reauthorize each attempt; distributed guarantees require a shared transactional adapter.

## Phase 2.9 — Distributed Execution Foundation

The runtime now defines worker capability advertisements, a storage-neutral worker directory, versioned remote execution messages, and an async transport boundary. `DistributedExecutor` selects a fresh compatible worker, acquires an execution lease, forwards its fencing token and idempotency key, and validates the correlated response. The in-memory worker directory is for local development only; network transport, authentication, shared transactional storage, automatic DAG partitioning, and remote replay remain future work.

## Phase 3.0 — Placement-Aware Execution

A unified invocation boundary now supports explicit local-only, remote-only, prefer-local and prefer-remote policies. Fallback is limited to cases known to occur before execution starts; remote transport uncertainty never triggers an automatic local replay.

## Phase 3.1 — Placement-Aware DAG Execution

Entire DAGs can now be executed through the shared placement dispatcher. The scheduler preserves dependencies and output bindings, bounds concurrency, records per-node placement and persists workflow-level history. Remote cancellation and all-nodes distributed authorization preflight remain explicit limitations.

## Phase 3.2 — Remote lifecycle

Remote dispatch now supports correlated cooperative cancellation, worker-side execution registration, periodic lease renewal, and heartbeat/liveness classification. Cancellation remains cooperative and does not imply rollback or exactly-once execution.

Historical milestone: **Phase 3.2 — Remote cancellation and worker lifecycle**.

## Phase 3.3 — Workflow recovery and reconciliation

The placement-aware scheduler can persist workflow and per-node lifecycle snapshots through a `WorkflowJournalStore`. A recovery manager surfaces stale pending and in-flight nodes, and the host can reconcile uncertain outcomes only with authoritative evidence. Replay and automatic resume remain deliberately out of scope; payload values are not persisted in the operational journal.

## Phase 3.4 — Remote outcome resolution

The worker-side result ledger stores correlated execution identity, lifecycle state, and terminal output/error. A coordinator can query the original worker using execution ID, lease resource ID, and fencing token. The query path does not dispatch work or automatically reconcile/resume a workflow. `NotFound` remains inconclusive. Result-bearing worker storage is explicitly separate from the value-free workflow journal and requires payload-grade protection.

## Phase 3.5 — Durable remote attempt identity

Before a remote invocation is sent, the coordinator persists the selected worker ID, remote execution ID, lease resource ID and fencing token in the workflow node journal. The node record can reconstruct the exact status query for the original worker after coordinator interruption. The journal remains value-free; result payloads continue to live only in the separately protected worker execution ledger. Status resolution is read-only and does not automatically reconcile, replay or resume work.

Historical milestone: **Phase 3.5 — Durable Remote Attempt Identity**.

## Phase 3.6 — Safe workflow resumption

The placement-aware scheduler can explicitly resume an interrupted workflow after validating a stable plan fingerprint, resolved skill versions, task/workflow identity and the complete node journal. Previously successful nodes are not executed again; the host must supply their outputs from a trusted result source. Only Pending nodes are dispatched, and each new invocation passes through the existing placement and authorization path. Running, OutcomeUnknown and Failed nodes block resumption. A stale Running workflow can be resumed only after the configured stale threshold. Concurrent resumers must be serialized by the host or a shared transactional coordination layer.

Historical milestone: **Phase 3.6 — Safe Workflow Resumption**.

## Phase 3.7 — Concurrent recovery protection

Workflow resumption now requires an atomic lease from the host-supplied
`ExecutionLeaseStore`. The lease is acquired only after read-only plan and
journal validation, but before the workflow is claimed or any pending node is
dispatched. The scheduler periodically renews the lease and checks ownership
before each pending-node dispatch and before recording a completed node.
Fencing tokens prevent an expired owner from renewing or releasing a newer
owner's lease. The in-memory adapter is process-local; multi-coordinator
deployments must use a shared transactional implementation.

Historical milestone: **Phase 3.7 — Concurrent recovery protection**.

## Phase 3.8 — Durable coordinator ownership

Workflow and node journal snapshots now persist the coordinator identity and
monotonic fencing generation that last wrote them during resumption. A workflow
claim must advance the persisted generation, and every subsequent
coordinator-owned journal mutation is conditionally accepted only for the
current owner/generation. Delayed writes from a stale coordinator are rejected
after a newer owner claims the workflow. The in-memory adapter performs these
operations under one mutex; the JSONL adapter serializes them within one
process and remains unsuitable for multi-process coordination. Production
deployments require a shared transactional journal and lease implementation.

Historical milestone: **Phase 3.8 — Durable coordinator ownership**.

## Phase 3.9 — Safe reconciliation and remote status recovery

Host reconciliation now uses compare-and-swap against both the workflow and
node snapshots originally observed by the host. If either changes before the
commit, reconciliation is rejected and recovery validation must be repeated.
The recovery manager can also query the exact worker and remote attempt
persisted before dispatch. This operation is read-only, does not select another
worker or replay work, and leaves `NotFound` inconclusive. Terminal worker
results still require explicit host reconciliation; payloads remain outside
the value-free workflow journal.

## Phase 4.0 — Principal identity and capability-scoped authorization

The trusted execution context now carries an optional host-supplied principal
identity that is excluded from untrusted deserialization. `IdentityPolicy`
evaluates immutable host-configured grants by principal, permission and optional
exact skill ID, ignoring caller-supplied permission hints. The legacy
`AllowListPolicy` remains available for compatibility and local demonstrations.
This phase does not yet add identity-provider authentication, remote delegation,
resource-level scopes, sandboxing or durable audit storage.

## Phase 4.1 — Tenant- and resource-scoped authorization

Identity grants can now be constrained by exact tenant ID and host-verified
resource attributes in addition to principal, permission and optional skill
ID. Tenant and resource scope are runtime-only `SkillContext` fields excluded
from untrusted deserialization. All constraints within a grant must match;
multiple grants are alternatives. The host remains responsible for deriving
tenant/resource context from authoritative sources and enforcing the same
boundary in data access.

## Phase 4.2 — Versioned policy lifecycle and revocation

`VersionedIdentityPolicy` publishes immutable policy snapshots through
compare-and-swap updates with monotonically increasing generations. The
placement-aware scheduler pins a workflow to the coordinator policy generation
at start, stops scheduling additional nodes if that generation changes, and
rejects resumption under a different generation. Revocation applies to
subsequent authorization checks, not already-running side effects. The policy
store is process-local; remote workers enforce independent policy.

## 8. Policy auditability and decision provenance

The runtime can emit host-controlled audit events for every authorization
evaluation. Events correlate task, execution, skill, principal and tenant
identifiers with the required permissions, policy generation, decision outcome
and a stable denial-reason code. Resource attribute keys may be recorded, but
their values and skill payloads are excluded.

Hosts attach a `PolicyAuditSink` to the execution engine and choose best-effort
or required delivery. Required delivery fails closed when the sink cannot record
a decision. Versioned policy evaluation captures the policy generation and
authorization result from the same immutable snapshot. Audit storage remains a
host responsibility; the bundled in-memory adapter is for development and tests.

## Phase 4.7 — Policy governance administration boundary

A host-facing `PolicyGovernanceAdmin` facade now places an operation-specific
authorization check in front of proposal, approval, rejection, publication,
publication recovery and read-only inspection. A host-provided
`PolicyGovernanceAuthorizer` maps authenticated principals to explicit
administrative actions; DCO does not invent roles or authenticate caller
identities. Core governance continues to enforce self-approval prevention,
approval thresholds, expiry, CAS revisions and publication recovery. The
versioned active policy remains the sole authorization authority.

## Phase 4.8 — Policy governance integration and security assurance

Phase 4.8 adds deterministic concurrency tests and an end-to-end JSONL-backed
governance integration test. Coverage includes per-operation administrator
permission revocation, CAS-protected concurrent approvals, exactly-once policy
activation under concurrent publication, and the boundary between approved
proposals and active authorization grants. The integration test verifies that
an unauthorized publication cannot mutate state, an authorized publication
persists revisions across reopen, and the resulting active policy authorizes
the new capability. Production APIs and authorization semantics are unchanged.

## Phase 4.9 — Durable policy snapshots and publication recovery

The active `VersionedIdentityPolicy` can now be restored from a host-provided
`PolicySnapshotStore`. Durable publication commits the versioned policy record
and governed change ID before exposing the new in-memory generation. If a
process stops after policy commit but before the proposal ledger reaches
`Published`, a restarted host restores the snapshot and
`resume_publication_durable` completes the ledger transition without reapplying
the policy. `dco-history` includes in-memory and single-instance JSONL adapters;
production multi-writer deployments require a shared transactional store.

## Phase 4.10 — Policy governance consistency and reconciliation

Hosts can inspect consistency across the active in-memory policy, its durable
snapshot and the governance ledger without mutating any of them. The
`PolicyGovernanceConsistencyReport` classifies publication pending, missing
or mismatched governance records, in-memory drift and a ledger that is ahead
of the restored policy. The host-facing administration facade exposes
separately authorized read-only inspection and explicit durable publication
reconciliation. Reconciliation is limited to proposals in `Publishing` and
uses the persisted change ID to avoid applying the same policy generation
twice. Inspection is diagnostic, not a repair mechanism; divergent states
outside the supported publication-recovery case require host/operator review.

## Phase 4.11 — Policy Governance Operational Health

Adds a read-only, separately authorized operational health report combining
Phase 4.10 consistency inspection with proposal lifecycle counts and findings
for stale publication and expired proposals awaiting transition. It reports
conditions but does not expire, resume, reconcile or otherwise mutate records.

## Phase 4.12 — Governance Eventing and Alert Integration

Adds stable, value-free governance health events and a host-provided event sink
that synchronizes the complete active-alert set. Repeated scans are deduplicated;
alerts absent from a later successful snapshot are resolved. Best-effort and
required delivery modes make sink-failure behavior explicit. Monitoring remains
read-only and separately authorized through `ReadHealth`.

## Phase 4.13 — Durable governance health-event journal

Adds `JsonlPolicyGovernanceHealthEventSink`, which restores active alerts and
detection/resolution history after restart. Each successful synchronization
appends a complete active-set snapshot and its transitions, syncing the data
before updating the in-memory state. Deduplication and resolution semantics
remain aligned with the Phase 4.12 sink contract. The JSONL adapter is local
and single-instance; distributed deployments need a shared transactional
alert store or host event platform.

## Phase 4.14 — Governance health-event journal resilience

Adds deterministic storage-failure injection for partial appends and sync
failures. An uncertain writer is poisoned; reopening accepts a complete
durable entry or rejects a malformed/truncated record rather than silently
repairing it.

## Phase 4.15 — Governance health-event journal backup, restore, and retention

Adds non-destructive backup, validated restore into a new destination, and
retention-filtered replacement-copy creation. Active alerts are retained even
when their original detection is older than the transition cutoff.

## Phase 4.16 — Governance journal integrity and verification

New health-event journal entries are linked with sequence numbers and SHA-256
payload digests. A read-only verifier detects changed payloads, missing or
reordered entries, sequence gaps, and broken predecessor links. Existing
pre-Phase-4.16 entries remain readable but are reported as legacy and outside
the chain. Hash chaining provides tamper evidence, not authorship; authenticity
requires an externally protected digest or signature.

## Phase 4.17 — External governance journal integrity anchoring

Adds a host-owned `HealthEventJournalAnchorStore` compare-and-swap contract
for committing a verified health-event journal chain head outside the
journal's trust boundary. Hosts can verify that an anchored sequence/hash
remains an exact prefix, detect rollback or divergent history, and see how
many valid entries have been appended since the last anchor. The in-memory
adapter is for tests and development only; production deployments must provide
an independently protected durable anchor store. Retention-filtered copies
start a new chain and must be assigned a new journal identity and anchored
separately.

## Phase 4.18 — Governance journal operational recovery

Phase 4.18 adds operator-facing recovery assessment and anchor-aware restoration for the durable governance health-event journal.

- Recovery assessment is read-only and classifies verified, post-anchor, unanchored, legacy-only, and rejected journal states.
- Backup restoration requires the external anchor and rejects rollback, divergent history, tampering, and legacy records outside the hash chain.
- The restored destination is verified again after copying; a failed verification removes the newly created destination.
- Valid post-anchor entries are rejected by default. An explicit preserve-and-report policy retains them while exposing their count for operator review.
- Existing files are never overwritten, and restore does not mutate or reset the external anchor.

The external anchor remains a host-managed trust boundary. Loss of the anchor or a need to re-anchor a replacement journal requires independent operator authorization; the runtime does not infer trust or silently reset the anchor.

## Phase 4.19 — Authorized governance journal recovery

Phase 4.19 places an explicit host-authorization boundary in front of the recovery operations introduced in Phase 4.18.

- `HealthEventJournalRecoveryAuthorizer` receives the authenticated principal, action, and stable journal ID.
- `HealthEventJournalRecoveryAdmin` authorizes each inspection and restore independently.
- Inspect, restore, and preserve-unanchored-entries are separate actions.
- Selecting the `PreserveAndReport` restore mode requires an additional `PreserveUnanchoredEntries` grant before a destination file is created, closing a time-of-check/time-of-use gap.
- Denials and authorizer unavailability fail closed.
- The facade does not authenticate actors, map roles, or provide a production authorization store; those remain host responsibilities.

## Phase 4.20 — Auditable governance journal recovery

Phase 4.20 adds a separate audit trail around the authorized recovery facade.

- Each recovery permission check emits an authorization-granted or authorization-denied event.
- Each inspection or restore emits operation-started and terminal success/failure events.
- Events contain only principal, journal ID, action, outcome, restore mode, stable failure class, and timestamp; paths, backup contents, health-event payloads, and raw errors are excluded.
- Best-effort mode does not block recovery on audit-sink errors. Required mode must persist authorization and operation-start events before continuing.
- If the terminal audit write fails after a successful operation, the error explicitly reports `operation_completed: true`; callers must not assume the restore was rolled back.
- `JsonlHealthEventJournalRecoveryAuditSink` synchronizes each append, validates the journal on reopen, and poisons its open instance after uncertain writes.
- The local JSONL adapter is not independently tamper-proof or a distributed multi-writer store. Production hosts should use an independently protected durable audit destination.

## Phase 4.21 — Recovery audit integrity and verification

Phase 4.21 extends the SHA-256 integrity-chain pattern to the privileged recovery audit journal.

- New recovery audit records are wrapped in versioned integrity metadata with a monotonic sequence, predecessor hash, and entry digest.
- Reopening the JSONL sink verifies the complete chain before accepting new writes.
- `JsonlHealthEventJournalRecoveryAuditSink::verify_integrity()` provides a read-only integrity check and returns checkpoints for future external anchoring.
- Legacy event-only records remain readable but are explicitly counted as unchained. They must precede the first chained record; legacy records after the chain begins are rejected.
- Hash chaining detects modification and ordering changes but does not prove authorship or prevent rollback of a complete suffix. External anchoring is a separate subsequent trust control.

## Phase 4.22 — Recovery audit external anchoring

The recovery-administration audit journal can now be anchored independently
from its own JSONL storage. A host-provided compare-and-swap store commits the
verified chain head; verification detects rollback or divergent history and
reports newer valid entries that remain unanchored. The in-memory adapter is
for tests and development only.

## Phase 4.23 — Authorized recovery-audit anchor administration

Adds separately authorized inspection and advancement of the external anchor
protecting the recovery-administration audit journal. Both operations are
audited through the existing required/best-effort lifecycle. When the same
journal is used as the audit destination, authorization and start events are
included in an advancement checkpoint while the terminal event remains a
visible unanchored suffix until a subsequent explicit advancement.

## Phase 4.24 — Durable recovery-audit anchor storage

Adds `JsonlHealthEventJournalRecoveryAuditAnchorStore`, an append-only local
adapter for the external checkpoints protecting the recovery-audit hash chain.
Every persisted record contains the expected previous anchor and the next
anchor, allowing the adapter to validate compare-and-swap history on reopen.
Appends are flushed and synchronized before the in-memory state advances.
Malformed, stale, reordered, non-monotonic, and invalid anchor transitions
are rejected. The adapter is deliberately single-process/single-instance;
multi-writer production deployments must use a shared transactional anchor
service outside the journal's trust boundary. The local JSONL file is not
itself tamper-proof and must be protected separately if used for local
durability.

## Phase 4.25 — Recovery-audit anchor journal integrity

The local JSONL recovery-audit anchor store now hash-chains its transition
records and provides read-only integrity verification. Legacy Phase 4.24
records remain readable but are explicitly reported outside the chain.

## Phase 5.1 — Agent contract and lifecycle

Phase 5.1 adds an optional `dco-agents` boundary for autonomous work without
making agents the default execution mode. `Agent` is separate from `Skill`.
Agents receive only an identity-scoped `AgentContext` and an explicit task;
they get no registry, policy, worker-credential, or scheduler access.

Creation is host-authorized and bounded by `AgentSupervisor`. Every spawn
requires an `AgentCreationAuthorizer`, and `DenyAllAgentCreation` is the default
fail-closed policy. The supervisor enforces duplicate-ID rejection, a configured
maximum, descriptor consistency, and initialization cleanup. Lifecycle states
(`Created`, `Ready`, `Running`, `Stopping`, `Stopped`, `Failed`) are explicit,
and an owner-bound `AgentHandle` is required for shutdown. Dropping a handle
only requests cancellation; explicit cleanup awaits `Agent::stop`.

The orchestrator exposes the boundary only when built with the `agents` feature
and a supervisor is attached. Phase 5 is complete through Phase 5.6; see the
evaluation and admission section below.

## Phase 5.2 — Agent-to-capability boundary

Agents can now discover and request registered skills through an
orchestrator-owned capability gateway. Agent task input never supplies
identity or authority: the gateway rebuilds a `SkillContext` from the
supervisor-issued agent context and routes the request through the normal
execution engine, policy authorization, and skill execution path.

`AgentContext::discover_skills` and `AgentContext::invoke_skill` fail closed
when no gateway is configured. Discovery exposes only public skill manifests.
Agents receive no registry, policy engine, worker transport, or scheduler
handle. Requests are single explicit skill invocations; agent-generated plans
are not treated as authority.

Policy audit events now include the requesting agent for granted and denied
capability decisions, and `SkillContext` carries the provenance as
runtime-only metadata that is skipped during untrusted deserialization. Phase
5.3 adds per-agent isolation and resource controls.

## Phase 5.3 — Agent isolation and resource controls

Each agent now carries a host-supplied `AgentBudget`: wall-clock time, lifetime
token and memory budgets, tool-invocation count, maximum concurrency, and
maximum delegation depth. Budgets are validated before creation and are visible
to the creation authorizer.

The supervisor enforces wall-clock deadlines around initialize, run, and stop,
cancels the agent on expiry, and uses a per-agent semaphore for concurrency.
Status snapshots report active task counts. `AgentContext::invoke_skill`
consumes the tool budget; token and memory accounting fail closed through
`try_consume_tokens`, `try_reserve_memory`, and `release_memory`. Token and
memory limits are cooperative contracts because the runtime cannot observe
provider usage or arbitrary in-process allocations; hard memory isolation needs
an external sandbox.

`SkillContext` now carries a runtime-only deadline and accepts a shared
cancellation token. The orchestrator gateway propagates both into every skill
call, so capabilities can observe agent cancellation and deadline expiry. Agent
task input cannot select its own identity, principal, tenant, or budget. Phase
5.4 adds explicit typed delegation and parent/child ownership.

## Phase 5.4 — Agent delegation and coordination

Agents now declare optional input and output schemas through
`AgentDescriptor`. The supervisor validates task input before run and structured
output before accepting a successful result, failing closed on schema
violations.

A parent can call `AgentContext::delegate` with an `AgentDelegationRequest`
containing a child kind, purpose, typed task and requested budget. A host-owned
`AgentDelegationAuthorizer` returns the approved child budget or denies the
request. Without an authorizer, delegation is unavailable. Delegated children
are governed by the delegation authorizer rather than the ordinary
host-creation authorizer.

The supervisor generates the child identity, binds it to the parent, inherits
the parent principal and tenant, increments delegation depth, consumes the
parent's lifetime delegation budget, and counts the active child against the
supervisor capacity. The child cannot receive a different identity, policy, or
owner from the parent.

Delegation runs in a dedicated lifecycle task that creates, initializes, runs
and shuts down exactly one child. Dropping the parent future does not orphan the
child, and parent cancellation is linked to the child's cooperative
cancellation token. Multiple concurrent delegation calls provide bounded
parallel exploration without exposing scheduling or policy controls to agents.
Phase 5.5 adds lifecycle persistence and explicit recovery handling.

## Phase 5.5 — Agent persistence and recovery

Agent lifecycle metadata can now be persisted through `AgentLifecycleStore`.
Records are value-free: identity, kind, owner, parent, delegation depth, state,
active task count, last task and execution IDs, idempotency key, timestamp and
recovery principal. They never include task payloads, outcomes, model reasoning
or raw failures. In-memory and append-only JSONL adapters are provided; the
JSONL adapter replays the latest record per agent on reopen and rejects
malformed history without repair.

When a store is attached, the supervisor persists creation, ready, running,
stopping, stopped and failed transitions. The persisted task, execution and
idempotency links correlate agent activity with runtime execution records and
policy audit events. Agent task idempotency keys propagate into skill
`SkillContext`, and agents can pass explicit per-call keys.

`AgentRecoveryManager` classifies persisted records as terminal, idle,
abandoned, or outcome-unknown. It never resumes work automatically. A host-owned
recovery authorizer must approve `Retire` or `MarkFailed`, and activity links are
preserved for reconciliation. Reusing a persisted non-terminal agent ID is
rejected until recovery is explicit; resumed work requires a new agent created
through the normal policy boundary. Phase 5.6 defines agent evaluation and
admission criteria.

## Phase 5.6 — Agent evaluation and admission

Agent admission now requires a documented reason and measured advantage over
ordinary DAG composition. `AgentEvaluationMetrics` captures latency, cost,
quality (basis points) and operational complexity. `AgentEvaluationSummary`
aggregates samples into success rate, average latency, total cost, average
quality and maximum complexity.

`AgentAdmissionGate` compares agent and DAG metrics under host-configured
criteria. The default policy requires a substantial quality improvement while
bounding latency and cost overhead and operational complexity. Invalid metrics
and missing justifications fail closed. The gate is separate from creation and
delegation authorization and does not enable execution by itself.

Phase 5.6 also adds adversarial coverage showing that prompt injection and
identity/permission claims in agent input cannot change runtime authorization,
that denied escalations do not execute protected skills, and that delegation
depth, budgets, nested delegation and supervisor capacity bound delegation
abuse. The agent runtime remains optional and feature-gated; the core skill,
DAG, history and distributed paths do not depend on it.

Phase 5 is complete. Phase 6 has started with provider and model integrations.

## Phase 6.1 — Provider and model integrations

`dco-models` introduces a provider-neutral model boundary for optional planning
and agent reasoning. `ModelRequest` carries a model ID, system/user/assistant/tool
messages, optional temperature and output-token limits, and a text or
JSON-object response format. `ModelResponse` normalizes content, optional parsed
JSON, finish reason and token usage.

`ModelClient` applies a host-supplied timeout, bounded retry policy and
exponential-ish backoff. Rate limits, timeouts, provider-unavailable errors and
transport failures are retryable; authentication, invalid-request,
invalid-response and invalid-structured-output errors fail immediately.
Provider `Retry-After` hints override the configured backoff. JSON-object
responses must parse to a JSON object.

`OpenAiCompatibleProvider` maps the neutral contract to OpenAI-compatible
chat-completions payloads and normalizes provider responses and HTTP error
statuses. It works with hosted OpenAI-compatible APIs and local
OpenAI-compatible servers when the host supplies a matching `ModelTransport`,
base URL and credentials. The crate does not own secret storage or persist
prompts and responses.

Deterministic routing, planning and execution do not depend on `dco-models`.
Model output remains untrusted data and must pass the existing validation and
authorization boundaries before execution. Phase 6.2 adds external capability
integrations for HTTP APIs, MCP tools and external processes.

## Phase 6.2 — External capability integrations

`dco-adapters` defines one standard boundary for HTTP APIs, MCP tools and
external processes. `ExternalToolSkill` maps an `ExternalToolAdapter` to a
normal typed DCO skill with an input schema, output schema, semantic version and
declared required permissions. The runtime still performs identity and policy
authorization before the adapter runs.

The boundary validates input before the call and output after it, enforces a
per-call timeout, observes workflow/agent cancellation, applies an optional
output-size limit and records a value-free audit event with tool, task,
execution, principal, tenant, requesting-agent and idempotency links. Required
audit mode fails closed.

Capability versions follow semver-style compatibility: matching major version
and at least the required minor/patch. HTTP, MCP and process adapters delegate
transport and isolation to host-supplied implementations; the crate does not
embed a network client or process sandbox. Phase 6.3 adds the process-isolation
and sandboxing contract.

## Phase 6.3 — Process isolation and sandboxing

`dco-sandbox` defines a replaceable process-isolation contract for untrusted
external skills. `SandboxPolicy` explicitly controls filesystem access, network
hosts, environment allowlists and child-process creation. `SandboxLimits` covers
wall clock, memory, combined output size, open files and process count.

`SandboxRunner` supervises executions with bounded concurrency, timeout,
cancellation, output caps and value-free audit. Required audit fails closed.
`DenyAllSandboxBackend` denies execution until the host supplies a
platform-specific backend. `SandboxProcessTransport` bridges `dco-adapters`
process tools to the runner, rejects disallowed environment variables, serializes
input to stdin and parses stdout JSON.

The threat model covers filesystem exfiltration, secret leakage, network egress,
process escalation, resource exhaustion, output flooding and lingering
processes. This crate defines the contract, not a kernel sandbox; the host-backed
`SandboxBackend` is a trust boundary and must enforce the declared policy and
terminate children on cancellation. Phase 6.4 adds production persistence and
multi-coordinator coordination.

## Phase 6.4 — Production persistence and distributed coordination

`dco-coordination` adds a shared file-backed transactional store with atomic
single- and multi-key compare-and-set, fencing-friendly versions, schema
migration, prefix retention, backup/restore and crash-tolerant lock handling.
The store is intended for local shared-filesystem deployments; it is not a
consensus system, and cross-region or multi-master deployments need a
transactional database adapter implementing the same `CoordinationStore`
contract.

Shared adapters reuse the existing DCO logical interfaces:

- `SharedExecutionLeaseStore` with exclusive leases and monotonic fencing
  tokens;
- `SharedIdempotencyStore` with reserve-once keys and owner checks;
- `SharedPolicySnapshotStore` with generation CAS;
- `SharedPolicyChangeStore` with revision CAS;
- `SharedPolicyGovernanceHealthEventSink` with atomic active-alert replacement;
- `SharedWorkflowJournalStore` with coordinator claims, stale-fence rejection
  and multi-key reconciliation checks.

Schema version 1 preserves entries during automatic migration from missing/zero
metadata. Malformed state and unsupported versions fail closed. A stale lock is
removed after a configurable threshold, and orphaned temp files are ignored.
Restoring a backup can roll back concurrent updates and should run in a
maintenance window. Policy-change and alert adapters retain latest snapshots
rather than append-only histories, which remains an explicit limitation.
Phase 6.5 adds observability and operations tooling.

## Phase 6.5 — Observability and operations

`dco-observability` standardizes correlation identifiers and W3C-style trace
contexts, with a conventional `dco.operation` tracing span. A low-cardinality
metric registry supports counters, gauges and histograms, serializable snapshots
and Prometheus-compatible text rendering. Standard metric names cover workflow,
node, worker, policy, governance, skill, external-tool, sandbox, model and agent
activity.

Metric labels reject payload-, secret-, token-, credential-, prompt- and
response-bearing keys, control characters and unbounded cardinality. Structured
health probes cover workflow, node, worker, policy, governance, storage,
coordination, model, sandbox, external-tool and agent components; an operations
report exposes the worst status for dashboards.

`OperationalAlert` values are value-free and route through host sinks by minimum
severity and optional component filters. `docs/OPERATIONS.md` documents incident
severity, workflow/policy recovery, shared-store failures, model-provider
outages, external-tool/sandbox failures, agent recovery, backup/restore,
retention, upgrades and telemetry hygiene.

Phase 6.6 adds deployment and runtime management contracts.

## Phase 6.6 — Deployment and runtime management

`dco-deploy` defines a versioned `DeploymentConfig` covering coordinator/worker
roles, storage paths, coordination, worker registration, shutdown, observability,
optional model and sandbox settings. Configs validate versions, role consistency,
paths, URLs, timeouts, lock thresholds, worker skills and metrics bind addresses.
Secrets are referenced through host-managed env/file/secret-store references, never
inlined.

Worker registration binds a descriptor, credential and optional tenant; a
host-owned authorizer must approve it. Credential metadata supports active,
rotating and revoked states with a rotation window and expiry policy. The
in-memory registry provides local registration/rotation/revocation semantics
without storing secrets.

`DrainController` stops admitting work, waits for active work guards, and forces
stop after the drain deadline plus grace period. Reference `deploy/` files
provide validated coordinator/worker JSON, systemd unit templates and packaging
guidance. `docs/UPGRADES.md` defines configuration/protocol/schema compatibility,
rolling upgrade order, migration/backup requirements, credential rotation and
rollback limits. Phase 6.7 adds developer experience and ecosystem tooling.

## Phase 6.7 — Developer experience and ecosystem

The standalone `templates/skill-rust` project provides a typed skill manifest,
input/output schemas, validated input handling, cancellation/idempotency guidance
and a unit test. `dco-conformance` adds reusable checks for skill manifests,
schemas, sample executions, expected outputs and external-adapter
descriptors/version compatibility.

`dco-cli` builds `dcoctl` for validating and rendering deployment configuration
with the same `dco-deploy` model used by runtime wrappers. `docs/EXAMPLES.md`
catalogues local, secured, distributed and optionally agent-assisted flows; the
distributed example runs a correlated dispatch through an in-process worker
transport with leases and fencing.

`docs/VERSIONING.md` defines crate API, deployment config, coordination schema,
worker protocol, skill, external capability, journal/policy and agent lifecycle
compatibility policy, deprecation and release checklists. Makefile targets expose
the distributed demo, conformance, CLI and template checks. Phase 6.8 completes
Phase 6 with the production readiness review.

## Phase 6.8 — Production readiness review

`dco-readiness` adds a repeatable load/soak harness, p50/p95/p99 and throughput
reporting, latency/cost/concurrency/memory ceiling checks and SLO evaluation.
`docs/THREAT_MODEL.md` records assets, trust boundaries, threats, mitigations and
residual risks. `docs/SLO.md` proposes availability, workflow, latency, delivery,
governance, RPO/RTO and agent-recovery objectives with error budgets and review
cadence.

`docs/PRODUCTION_READINESS.md` records the Phase 6 acceptance checklist,
load/soak and failure-injection procedures, backup/DR guidance, resource-ceiling
review, go/no-go conditions and a sign-off template. Local code-level readiness
passes with conditions. Production approval remains conditional on host-specific
authenticated transport, a real OS sandbox backend, protected durable
audit/anchors, a production coordination adapter for multi-machine writes,
validated secrets, target-environment load/DR exercises and independent security
review.

Phase 6 is complete. `docs/FEATURES.md` provides the consolidated feature
catalogue.
