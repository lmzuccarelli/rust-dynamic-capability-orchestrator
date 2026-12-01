Our goal will be to build a **Rust-based Dynamic Capability Orchestration (DCO) runtime**.

The central philosophy:

> One orchestrator. Dynamically composed skills. Distributed execution when necessary. Autonomous agents only when justified. Security by design.

And importantly, we'll make it modular enough that we can evolve it without rewriting the architecture.

# **1. What we're going to build**

Working name: **DCO — Dynamic Capability Orchestrator**

Core architecture

# **DCO Runtime**

Rust-native capability orchestration engine

**Orchestrator**

Plans tasks, discovers skills and coordinates execution

**Skill Registry**

Discovery and contracts

**Execution Engine**

Dependencies and concurrency

**Agent Runtime**

Optional autonomous workers

**Policy Engine**

Identity and authorization

**Isolated capability execution**

Rust skills · External tools · Sandboxed processes · APIs

**State, events, tracing and audit**

# **2. Technology choices**

I'd start with a deliberately small Rust ecosystem.

| Component       | Technology                                                         | Purpose                       |
| --------------- | ------------------------------------------------------------------ | ----------------------------- |
| Async runtime   | [Tokio](https://tokio.rs/?utm_source=chatgpt.com)                  | Concurrent execution          |
| Serialization   | [Serde](https://serde.rs/?utm_source=chatgpt.com)                  | Contracts and messages        |
| Errors          | [thiserror](https://docs.rs/thiserror/?utm_source=chatgpt.com)     | Typed errors                  |
| Async traits    | [async-trait](https://docs.rs/async-trait/?utm_source=chatgpt.com) | Skill interfaces              |
| Validation      | [jsonschema](https://docs.rs/jsonschema/?utm_source=chatgpt.com)   | Skill input/output validation |
| HTTP            | [reqwest](https://docs.rs/reqwest/?utm_source=chatgpt.com)         | External integrations         |
| Observability   | [tracing](https://docs.rs/tracing/?utm_source=chatgpt.com)         | Execution traces              |
| Database        | [SQLite](https://www.sqlite.org/?utm_source=chatgpt.com)           | Initial persistent state      |
| LLM integration | Provider abstraction                                               | Model independence            |

I'd avoid introducing Kubernetes, message brokers, distributed databases or a complex agent framework at this stage.

We should earn that complexity.

# **3. The most important design decision: the skill contract**

I want to get this right before writing too much code.

Everything in DCO should revolve around a common capability interface.

A skill should be independently discoverable, composable and executable without the orchestrator knowing its implementation.

I'd start with something like this:

```
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillManifest {
    pub id: String,
    pub description: String,
    pub version: String,
    pub execution_mode: ExecutionMode,
    pub permissions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ExecutionMode {
    Deterministic,
    Intelligent,
    Isolated,
    Composite,
}

#[derive(Debug, Clone)]
pub struct SkillContext {
    pub task_id: String,
    pub execution_id: String,
    pub permissions: Vec<String>,
}

#[async_trait]
pub trait Skill: Send + Sync {
    fn manifest(&self) -> SkillManifest;

    async fn execute(
        &self,
        context: SkillContext,
        input: Value,
    ) -> Result<Value, SkillError>;
}
```

This gives us a common interface for all capabilities.

A skill could be:

- A normal Rust function.
- An LLM-powered operation.
- A subprocess running in a sandbox.
- An MCP tool integration.
- A composite skill invoking other skills.

One important distinction: `permissions` in this manifest describe requested capabilities, not authorization. The policy engine must independently decide whether execution is permitted. We must never trust a skill to authorize itself.

## **4. How dynamic skill spawning should work**

I'd distinguish between registering a skill and executing a skill.

The registry knows what is available. The runtime knows how to execute it.

For example:

```
pub struct SkillRegistry {
    skills: HashMap<String, Arc<dyn Skill>>,
}

impl SkillRegistry {
    pub fn register(&mut self, skill: Arc<dyn Skill>) {
        let id = skill.manifest().id;
        self.skills.insert(id, skill);
    }

    pub fn get(&self, id: &str) -> Option<Arc<dyn Skill>> {
        self.skills.get(id).cloned()
    }
}
```

The orchestrator can then request a capability by name.

But here's an architectural rule I'd enforce:

**Skills can request other skills, but the execution engine controls their scheduling and authorization.**

This avoids every skill becoming its own miniature orchestrator.

A composite skill might declare:

```
MarketAnalysis
    |
    +-- Research
    |
    +-- CompetitorAnalysis
    |
    +-- FinancialAnalysis
    |
    +-- Synthesis
```

The execution engine manages dependencies, parallelism and resource limits.

This is effectively a directed acyclic graph (DAG) of capability executions.

We can introduce recursive composition later, but cycle detection and execution budgets should be mandatory.

# **5. Proposed project structure**

I'd organise the codebase like this:

```
dco/
│
├── Cargo.toml
│
├── crates/
│   │
│   ├── dco-core/
│   │   ├── skill.rs
│   │   ├── manifest.rs
│   │   ├── context.rs
│   │   └── errors.rs
│   │
│   ├── dco-registry/
│   │   ├── registry.rs
│   │   └── discovery.rs
│   │
│   ├── dco-runtime/
│   │   ├── executor.rs
│   │   ├── scheduler.rs
│   │   ├── dependency.rs
│   │   └── concurrency.rs
│   │
│   ├── dco-orchestrator/
│   │   ├── planner.rs
│   │   ├── orchestrator.rs
│   │   └── task.rs
│   │
│   ├── dco-security/
│   │   ├── policy.rs
│   │   ├── identity.rs
│   │   └── permissions.rs
│   │
│   ├── dco-agent/
│   │   ├── agent.rs
│   │   ├── agent_factory.rs
│   │   └── context.rs
│   │
│   └── dco-llm/
│       ├── provider.rs
│       ├── client.rs
│       └── prompts.rs
│
├── skills/
│   ├── research/
│   ├── analytics/
│   └── synthesis/
│
└── examples/
    ├── simple_task.rs
    └── parallel_execution.rs
```

I'd use a Cargo workspace so the core abstractions remain independent of the LLM implementation.

# **6. Development roadmap**

The roadmap is organized into six architectural phases. Each phase is broken into implementation tracks and smaller deliverables so that we can work incrementally, test each boundary, and keep the architecture coherent.

The original roadmap was intentionally high-level. Since then, DCO has evolved through implementation: schema-driven composition, deterministic and Jev-assisted routing, distributed execution, workflow recovery, and identity-based policy governance have become concrete parts of the system. The six phases below preserve the original direction while reflecting the architecture we have actually built. In particular, distributed execution is now an earlier, explicit phase; autonomous agents remain optional rather than becoming the default execution model.

**Status convention**
- **Completed** means implemented and locally verified through the project workflow.
- **In progress** means implementation is underway; the current checkpoint still needs local verification.
- **Planned** means not yet implemented as a complete phase.

## Phase 1 — Core capability engine

<badge color="success">Completed</badge>

Goal: establish the capability contract and a reliable, local execution foundation.

### 1.1 Core contracts
- Define the `Skill` trait and typed skill errors.
- Define `SkillManifest`, stable skill identifiers, versions, and execution modes.
- Define `SkillContext` and host-supplied execution metadata.
- Establish serialization boundaries for manifests, inputs, outputs, and context.
- Keep trusted runtime-only context separate from caller-controlled serialized data.

### 1.2 Registry and discovery
- Register and retrieve skills by stable identifier.
- Reject or explicitly handle duplicate registrations.
- Expose a deterministic, sorted capability catalog.
- Add lexical discovery over identifiers, descriptions, and tags.
- Keep discovery separate from execution and authorization.

### 1.3 Local invocation
- Resolve a skill from the registry.
- Validate invocation inputs against the skill contract.
- Execute the skill through the runtime boundary.
- Return typed success or failure results.
- Keep the orchestrator independent of individual skill implementations.

### 1.4 Initial runtime guarantees
- Add basic execution identifiers and task correlation.
- Add deterministic error propagation.
- Add tracing around skill execution.
- Ensure skill-declared permissions are requests, not grants.
- Enforce authorization outside the skill implementation.

**Deliverable:** one local Rust orchestrator can discover and invoke multiple independently registered skills.

**Acceptance checks:**
- Registry and discovery tests are deterministic.
- Valid skills execute and return structured results.
- Unknown skills and denied permissions fail explicitly.
- A skill cannot grant itself permissions through its manifest or input.

## Phase 2 — Capability composition and intelligent dispatch

<badge color="success">Completed</badge>

Goal: translate user intent into bounded, validated capability execution without requiring an autonomous agent for ordinary tasks.

### 2.1 Workflow model and DAG execution
- Represent workflows as execution plans containing nodes and dependencies.
- Validate node identifiers, dependency references, and cycles.
- Support input bindings from predecessor outputs.
- Execute independent nodes concurrently.
- Enforce a configurable concurrency limit.
- Preserve explicit workflow composition for callers that already know the plan.

### 2.2 Schema-driven composition
- Define reusable data types, field schemas, and skill input/output schemas.
- Describe required and optional fields, aliases, and compatible types.
- Infer dependencies when one skill's output can satisfy another skill's required input.
- Preserve values supplied directly by the caller.
- Report unresolved required inputs rather than inventing values.
- Keep schema inference deterministic and inspectable.

### 2.3 Deterministic capability routing
- Define route groups and actions that map to registered skills.
- Match intent against configured route/action terms.
- Prefer the most specific match.
- Return explicit ambiguity and no-match outcomes.
- Validate required parameters and their types against the selected skill schema.

### 2.4 Optional Jev-assisted routing
- Add an optional `jev` feature without making it a default dependency.
- Constrain Jev choices to host-configured route/action options.
- Use opaque option identifiers and map the selected option back locally.
- Validate confidence and support explicit abstention.
- Validate parameters locally; do not treat model output as authorization.
- Keep a deterministic fallback path for bounded routing failures.
- Keep the provider-facing abstraction replaceable.

### 2.5 Hybrid dispatch
- Try direct capability routing for clear single-skill requests.
- Fall back to schema-driven workflow planning when composition is needed.
- Support an optional advanced planner for cases deterministic composition cannot resolve.
- Return clarification requests for missing or invalid inputs.
- Escalate explicitly when the runtime cannot safely determine a plan.
- Keep planning, routing, and execution as separate responsibilities.

### 2.6 Execution controls and history
- Add cancellation tokens and execution budgets.
- Enforce node-count, concurrency, and timeout limits.
- Emit value-free lifecycle events and dispatch traces.
- Persist execution records through a storage abstraction.
- Detect stale executions and provide conservative recovery recommendations.
- Add idempotency keys, execution leases, fencing tokens, and host-controlled retry classification.
- Never infer exactly-once execution from retries or idempotency keys alone.

**Deliverable:** user intent can be routed to one skill or composed into a bounded DAG, with explicit validation, cancellation, budgets, and execution history.

**Acceptance checks:**
- Direct routing, workflow composition, ambiguity, and clarification paths are tested.
- Unauthorized plans are rejected before scheduling begins.
- DAG concurrency and execution budgets are enforced.
- Retries require host-attested idempotency and retry classification.
- No model or planner can bypass runtime authorization.

## Phase 3 — Distributed execution and workflow reliability

<badge color="success">Completed</badge>

Goal: move selected capability executions to remote workers while preserving the same contracts and conservative failure semantics.

### 3.1 Worker and transport contracts
- Define worker descriptors, advertised skills, versions, and liveness metadata.
- Define remote execution request/response correlation.
- Define a transport abstraction independent of a particular messaging product.
- Require exact skill-version compatibility.
- Keep caller grants and trusted authorization context out of untrusted remote payloads.

### 3.2 Placement and dispatch
- Support LocalOnly, RemoteOnly, PreferLocal, and PreferRemote placement policies.
- Select compatible workers using freshness and load information.
- Acquire an execution lease before remote dispatch.
- Include fencing information in remote requests.
- Define fallback only for safe pre-dispatch conditions.
- Do not replay locally after an uncertain remote outcome.

### 3.3 Placement-aware DAG execution
- Execute DAG nodes through a common local/remote dispatcher.
- Preserve dependencies and input bindings across placement choices.
- Enforce workflow concurrency and execution budgets.
- Record per-node execution location and completion order.
- Namespace idempotency keys by workflow node.
- Keep existing local-only scheduler APIs available.

### 3.4 Remote cancellation and worker liveness
- Correlate cancellation requests with remote executions.
- Register active executions at the worker boundary.
- Renew execution leases during long-running work.
- Detect lease loss and stale ownership.
- Classify worker liveness explicitly.
- Treat cancellation as cooperative; do not imply rollback of side effects.

### 3.5 Workflow journal and recovery
- Persist workflow and per-node lifecycle snapshots.
- Distinguish Pending, Running, Succeeded, Failed, and OutcomeUnknown.
- Detect interrupted workflows without automatically replaying them.
- Require explicit reconciliation evidence for uncertain outcomes.
- Support read-only remote status queries using the persisted worker and attempt identity.
- Preserve the distinction between knowing a node succeeded and recovering its output.

### 3.6 Resume ownership and fencing
- Acquire a workflow-level execution lease before resuming.
- Renew ownership while a workflow is active.
- Fence journal writes with coordinator identity and fencing token.
- Use compare-and-swap semantics to prevent stale coordinators overwriting newer state.
- Recheck state after claiming ownership.
- Keep reconciliation as a host-controlled operation with its own CAS protection.

### 3.7 Durable journal adapters
- Provide in-memory adapters for tests and local use.
- Provide JSONL adapters for single-instance local persistence.
- Define the requirements for production shared transactional stores.
- Document that JSONL is not a distributed multi-writer or consensus mechanism.
- Keep journal data value-free and do not treat it as an authorization grant.

**Deliverable:** a workflow can execute across local and remote workers, persist its lifecycle, detect uncertain outcomes, and resume only under fenced coordinator ownership.

**Acceptance checks:**
- Local/remote placement and safe fallback behavior are tested.
- Lease conflicts and stale fencing tokens are rejected.
- Interrupted workflows are detected without automatic replay.
- Reconciliation requires evidence and compare-and-swap protection.
- Distributed adapters document their consistency and durability requirements.

## Phase 4 — Identity security, policy governance, and operational assurance

<badge>Phase 4.25 complete — recovery-audit anchor journal integrity</badge>

Goal: make authorization host-controlled, versioned, auditable, governable, recoverable, and operationally observable.

### 4.1 Identity-based authorization
- Introduce trusted principal identity and tenant context.
- Scope grants by permission, skill, tenant, and host-verified resource attributes.
- Keep trusted identity and resource attributes out of caller-controlled serialization.
- Reject missing identity and scope mismatches.
- Test that callers cannot self-grant through skill manifests or request payloads.

### 4.2 Versioned policy snapshots
- Add versioned policy snapshots and compare-and-swap updates.
- Pin workflow execution to an expected policy generation.
- Check the policy generation during authorization and before scheduling.
- Reject resume when the active policy generation differs from the journaled generation.
- Require replanning or explicit host action after policy changes.

### 4.3 Policy audit
- Emit value-free policy decision events.
- Include stable denial reason codes and policy-version provenance.
- Avoid recording skill payloads and resource attribute values.
- Support best-effort and required audit delivery.
- Fail closed when required audit delivery is unavailable.

### 4.4 Governed policy changes
- Model policy changes as proposals rather than direct permission mutations.
- Require independent approvals and prevent proposer self-approval.
- Support approval thresholds, rejection, and version-checked publication.
- Persist publication state and recover interrupted publication.
- Keep governance separate from the active authorization decision.

### 4.5 Governance lifecycle hardening
- Add optional proposal expiration and explicit terminal expiry.
- Use typed store errors and revision-conflict handling.
- Require reload after concurrent modification.
- Preserve recovery for publication already in progress.
- Expose read-only governance history and aggregate overview.

### 4.6 Authorized administration
- Define trusted governance actors and action-specific authorization.
- Gate propose, approve, reject, publish, recovery, and read operations independently.
- Fail closed when the host authorizer is unavailable.
- Keep authentication, role mapping, and tenant boundaries in the host integration.
- Retain core self-approval and state-transition invariants independently of the admin facade.

### 4.7 Security assurance and integration testing
- Test permission revocation between administrative operations.
- Force concurrent approval and publication races.
- Verify compare-and-swap prevents lost updates and duplicate publication.
- Verify proposed permissions remain inactive until governed publication.
- Exercise end-to-end JSONL governance and restart behavior.

### 4.8 Durable policy snapshots and consistency recovery
- Persist policy snapshots independently from the governance ledger.
- Restore the active policy generation after restart.
- Make publication recoverable if policy commit succeeds but ledger transition is interrupted.
- Inspect active, durable, and ledger state for consistency.
- Report drift and incomplete publication without silently repairing it.
- Require authorized host reconciliation.

### 4.9 Health reporting and alert delivery
- Report stale publication, expired proposals, and consistency degradation.
- Use stable reason codes, severity, and deduplication keys.
- Synchronize the active alert set so cleared conditions resolve.
- Support best-effort and required event delivery.
- Persist alert detection/resolution transitions in a local JSONL adapter.
- Define durable, multi-instance alert-sink requirements for production.

### 4.10 Operational controls and future assurance
- Back up the health-event journal after flushing and synchronizing it.
- Validate backups before restoring them to a new destination; never overwrite an existing journal.
- Create retention-filtered replacement snapshots while preserving the complete active alert set.
- Define host-managed rotation, off-host backup, and archival/deletion procedures.
- Add operational runbooks for publication recovery and consistency incidents.
- Specify metrics and tracing for authorization, governance, and alert delivery.
- Add fault-injection tests for storage failures and interrupted writes; Phase 4.14 covers partial appends, sync failures, poisoned writers, and explicit truncated-journal recovery behavior.
- Define external security review and threat-model checkpoints before production deployment.

### 4.11 Governance journal integrity and verification
- Add versioned integrity metadata to durable governance health-event journal entries.
- Chain entries with monotonic sequence numbers, predecessor hashes, and SHA-256 payload digests.
- Verify the complete chain before restoring journal state or accepting new writes.
- Report legacy entries separately; do not claim they are retroactively protected.
- Detect modified payloads, missing/reordered entries, sequence gaps, and broken links.
- Keep verification read-only and fail closed on integrity errors.
- Document that hash chaining is tamper-evidence, not proof of authorship; support externally anchored digests for authenticity.


### 4.12 External governance journal integrity anchoring
- Define a host-owned compare-and-swap contract for external journal anchors.
- Commit journal identity, chain sequence, and verified SHA-256 head outside the journal trust boundary.
- Verify that an anchored chain head remains an exact prefix of the current journal.
- Detect truncation/rollback, divergent history, and same-sequence forks.
- Report valid post-anchor entries separately so operators can decide when to advance the anchor.
- Keep the production anchor store independent, durable, access-controlled, and atomically updated.
- Provide an in-memory adapter for deterministic tests only; do not present it as production protection.

### 4.13 Governance journal operational recovery
- Provide a read-only recovery assessment for current journals and candidate backups.
- Distinguish fully anchored journals, valid post-anchor suffixes, missing anchors, legacy-only journals, and rejected histories.
- Restore backups only when their complete chained history matches an independently stored external anchor.
- Re-verify the restored destination and remove it if post-copy verification fails.
- Reject rollback, divergent history, tampering, and legacy entries outside the integrity chain.
- Reject valid post-anchor entries by default; allow preservation only through an explicit operator policy that returns the unanchored count for review.
- Never overwrite an existing journal or mutate the external anchor during restore.
- Keep anchor loss, re-anchoring, and acceptance of unanchored suffixes as explicit host/operator decisions; do not silently reset trust.

### 4.14 Authorized governance journal recovery
- Define dedicated host authorization actions for recovery inspection, backup restoration, and preservation of valid post-anchor entries.
- Bind each authorization request to the authenticated principal and stable journal ID.
- Require an independent permission check for every inspection and restoration operation.
- Require an additional explicit permission before preserving any valid entries beyond the external anchor.
- Perform all authorization checks before creating or modifying a restore destination.
- Fail closed when the host recovery authorizer denies access or is unavailable.
- Keep authentication, role mapping, journal tenancy, and durable anchor protection in the host integration.
- Test denial, permission separation, and the absence of filesystem side effects after denied operations.

### 4.15 Auditable governance journal recovery
- Record each recovery authorization grant and denial with authenticated principal, action, stable journal ID, and timestamp.
- Record operation start and terminal success/failure as separate events.
- Keep audit events value-free: never include journal paths, backup contents, health-event payloads, or raw errors.
- Support best-effort and required audit delivery; required mode must persist the start event before executing an operation.
- Report when terminal audit delivery fails after the operation itself completed, so callers do not mistake an audit failure for a rollback.
- Provide a synchronously persisted append-only JSONL adapter that validates the existing journal on reopen and poisons an instance after uncertain writes.
- Keep the production audit destination independently protected and preferably outside the recovery journal's storage and trust boundary.

### 4.16 Recovery audit journal integrity and verification
- Add versioned integrity metadata to each newly written recovery audit record.
- Chain records with monotonic sequence numbers, predecessor hashes, and SHA-256 payload digests.
- Verify the complete recovery audit chain on reopen and through an explicit read-only verification API.
- Detect modified payloads, missing or reordered entries, sequence gaps, unsupported schema versions, and broken predecessor links.
- Preserve legacy event-only records as readable but explicitly report them as outside the integrity chain.
- Reject legacy records appended after the chain begins.
- Keep hash chaining tamper-evident rather than presenting it as proof of authorship; external anchoring remains a separate trust control.

### 4.17 Recovery audit external anchoring
- Define a host-owned compare-and-swap anchor contract for the recovery audit journal.
- Anchor only a fully verified, non-legacy SHA-256 chain head with a stable journal ID.
- Before advancing an existing anchor, prove that its exact sequence/hash checkpoint remains a prefix of the candidate journal.
- Verify the anchored prefix independently and report valid newer entries as an unanchored suffix.
- Reject rollback, divergent forks, invalid anchor identities, zero/invalid sequences, and legacy entries outside the chain.
- Keep the in-memory anchor adapter limited to tests and development; production must use durable storage in a separate trust boundary.
- Require explicit host invocation to advance an anchor; ordinary audit writes must not silently update it.

### 4.18 Authorized recovery-audit anchor administration
- Define separate host authorization actions for inspecting and advancing the recovery-audit anchor.
- Bind every request to the authenticated principal and stable recovery-audit journal ID.
- Do not infer anchor-administration permissions from ordinary recovery inspection, restore, or preserve permissions.
- Audit authorization grants/denials and operation start/terminal outcomes using the existing recovery-audit lifecycle.
- In required mode, persist authorization and operation-start events before reading or mutating the external anchor.
- Explicitly report terminal audit-delivery failure after a successful anchor advancement; never imply that the external checkpoint was rolled back.
- Document the same-journal ordering boundary: start events are included in the new checkpoint, while the terminal event remains an unanchored suffix until the next explicit advancement.
- Test permission separation, denied side-effect absence, required-audit preflight, and post-operation audit failure.

### 4.19 Durable recovery-audit anchor storage
- Provide an append-only JSONL implementation of the recovery-audit anchor-store contract for local durable deployments.
- Persist each compare-and-swap transition with its expected previous value and next anchor.
- Synchronize each successful append before publishing the new in-memory anchor state.
- Replay and validate the complete transition history on reopen; reject malformed, stale, reordered, or non-monotonic transitions.
- Validate journal identity, positive sequence numbers, and SHA-256 digest representation at the storage boundary.
- Poison the open adapter after uncertain append/sync failures and require reopen before further use.
- Explicitly constrain the adapter to one process/instance; require a shared transactional store for production multi-writer coordination.

### 4.20 Recovery-audit anchor journal integrity
- Add versioned SHA-256 hash chaining to the local JSONL anchor transition journal.
- Cover the journal ID, expected previous anchor, and next anchor in every transition digest.
- Verify monotonic sequence numbers, predecessor links, and payload digests when opening the store.
- Expose read-only integrity verification and a checkpoint report for operators.
- Preserve Phase 4.24 transition records as explicitly reported legacy entries; reject legacy entries after the chain begins.
- Detect tampering, interior deletion, insertion, and reordering within the retained log.
- Document that a local hash chain does not independently detect rollback and is not an authorship proof; keep the anchor store outside the audit journal's trust boundary.

**Deliverable:** policy decisions are identity- and scope-aware; policy changes are independently governed; audit, recovery, health reporting, and alert transitions are observable and durable.

**Acceptance checks:**
- Every privileged governance operation is independently authorized.
- Policy publication is version-checked and recoverable.
- Audit and required alert delivery fail closed where configured.
- Concurrent updates cannot silently overwrite one another.
- Consistency problems are surfaced rather than silently repaired.
- Phase 4.15 backup/restore/retention, Phase 4.16 journal-integrity verification, Phase 4.17 external anchoring, and Phase 4.18 anchor-aware recovery assessment and restore controls are complete and locally verified. Phase 4.19 host-authorized recovery administration and Phase 4.20 recovery-operation audit lifecycle events are complete and locally verified (`cargo fmt --all`, `make ci`). Phase 4.21 recovery-audit hash chaining and verification is complete and locally test-verified. Phase 4.22 recovery-audit external anchoring is complete and locally verified (`cargo fmt --all`, `make ci`). Phase 4.23 authorized and auditable anchor administration is complete and locally verified. Phase 4.24 durable recovery-audit anchor storage is complete and locally verified (`cargo fmt --all`, `make ci`). Phase 4.25 recovery-audit anchor journal integrity is complete and locally verified (`cargo fmt --all`, `make ci`). Production deployment still requires independently protected durable audit and anchor stores, authentication/authorization integration, and operator runbooks. The roadmap does not yet assign a fixed final milestone to Phase 4; completion remains governed by its acceptance criteria.

## Phase 5 — Optional autonomous agent runtime

<badge>Phase 5 complete — optional agent runtime</badge>

Goal: introduce autonomous agents only for tasks where bounded skill composition is insufficient and autonomous reasoning provides a clear benefit.

### 5.1 Agent contract and lifecycle
- Define an agent interface distinct from the `Skill` interface.
- Define agent creation, initialization, running, stopping, and terminal states.
- Give each agent an explicit identity and isolated context.
- Make agent creation an orchestrator-controlled operation.
- Require explicit lifecycle ownership and cleanup.

### 5.2 Agent-to-capability boundary
- Let agents discover and request registered skills through the orchestrator.
- Route every skill invocation through the same execution and policy boundaries.
- Do not give agents direct access to registry internals, worker credentials, or policy stores.
- Keep agent declarations and model-generated plans non-authoritative.
- Record which agent requested each capability invocation.

### 5.3 Isolation and resource controls
- Define per-agent time, token, memory, concurrency, and tool budgets.
- Support cancellation and deadline propagation.
- Isolate agent context and intermediate state.
- Bound delegation depth and prohibit unbounded recursive spawning.
- Enforce host policy independently of agent reasoning.

### 5.4 Delegation and coordination
- Support explicit task delegation with typed inputs and outputs.
- Define parent/child relationships and ownership.
- Support bounded parallel exploration where it is useful.
- Require structured results and explicit completion signals.
- Prevent agents from becoming miniature schedulers or policy authorities.

### 5.5 Persistence and recovery
- Persist agent lifecycle metadata without indiscriminately storing private reasoning.
- Define restart and abandoned-agent handling.
- Make side-effecting agent actions use the same idempotency and reconciliation contracts as skills.
- Require explicit policy checks before resumed work.
- Provide audit links from agent activity to task and execution records.

### 5.6 Evaluation and admission criteria
- Compare agent delegation with ordinary DAG composition.
- Measure latency, cost, quality, and operational complexity.
- Require a documented reason to use an agent instead of a skill workflow.
- Add adversarial tests for prompt injection, privilege escalation, and delegation abuse.
- Keep the agent runtime optional and removable.

**Deliverable:** the orchestrator can selectively create bounded, isolated autonomous workers while retaining centralized scheduling, authorization, and execution control.

**Acceptance checks:**
- Agent spawning is bounded and policy-authorized.
- Agents cannot directly grant permissions or bypass skill execution.
- Cancellation, budgets, and lifecycle cleanup are enforced.
- A non-agent workflow remains the default for deterministic tasks.

Phase 5.1 introduces the optional `dco-agents` contract, host-authorized and bounded creation, explicit identity-scoped contexts, and owner-bound lifecycle cleanup. Phase 5.2 adds an orchestrator-backed capability gateway with runtime policy enforcement and requesting-agent provenance. Phase 5.3 adds host-supplied time, token, memory, tool, concurrency, and delegation-depth budgets, plus cancellation and deadline propagation. Phase 5.4 adds typed agent contracts, host-authorized child budgets, parent/child ownership, bounded delegation and guaranteed child cleanup. Phase 5.5 adds value-free lifecycle persistence, explicit recovery assessment and authorized terminal decisions, plus idempotency propagation into agent capability calls. Phase 5.6 adds comparative evaluation metrics, a documented admission gate, and adversarial coverage for prompt injection, privilege escalation and delegation abuse. Phase 5 is complete and locally verified (`cargo fmt --all`, `make ci`, `cargo run -p dco-demo`). Phase 6 has started with provider and model integrations.

## Phase 6 — Production operations, integrations, and ecosystem

<badge>Phase 6 complete — production operations, integrations and ecosystem</badge>

Goal: make DCO straightforward to deploy, integrate, operate, upgrade, and extend without compromising its local-first architecture.

### 6.1 Provider and model integrations
- Define provider-neutral model interfaces for planning and optional agent reasoning.
- Add adapters for selected hosted and local model providers.
- Normalize structured output, timeouts, retries, and provider errors.
- Keep model credentials in host-managed secret storage.
- Make deterministic routing and execution usable without an LLM.

### 6.2 External capability integrations
- Define a standard adapter boundary for HTTP APIs, MCP tools, and external processes.
- Map external tools into typed DCO skill contracts.
- Validate inputs and outputs at the adapter boundary.
- Apply identity, policy, budgets, and audit to external calls.
- Support explicit capability versioning and compatibility checks.

### 6.3 Process isolation and sandboxing
- Define isolated subprocess execution contracts.
- Restrict filesystem, network, environment, and process access.
- Add resource limits and lifecycle supervision.
- Establish a threat model for untrusted third-party skills.
- Keep sandbox implementation replaceable by platform-specific backends.

### 6.4 Production persistence and distributed coordination
- Specify transactional interfaces for workflow journals, leases, idempotency, policy snapshots, governance stores, and alert sinks.
- Provide at least one shared-store adapter with atomic CAS and fencing semantics.
- Define schema versioning, migrations, retention, and backup/restore.
- Test multi-coordinator behavior and crash recovery.
- Document consistency guarantees and failure modes for each adapter.

### 6.5 Observability and operations
- Standardize structured logs, metrics, traces, and correlation identifiers.
- Expose workflow, node, worker, policy, and governance health.
- Add operational dashboards and alert routing integrations.
- Document incident response, recovery, and maintenance procedures.
- Ensure telemetry avoids secrets and skill payload leakage.

### 6.6 Deployment and runtime management
- Provide a stable configuration model and validation.
- Define worker registration, authentication, and credential rotation.
- Add graceful shutdown and drain behavior.
- Package a reference coordinator and worker deployment.
- Document upgrades, compatibility, and rollback.

### 6.7 Developer experience and ecosystem
- Provide skill authoring templates and examples.
- Add conformance tests for skill and adapter implementations.
- Document versioning and compatibility policy.
- Provide a CLI or administration interface where useful.
- Maintain end-to-end examples covering local, distributed, secured, and optionally agent-assisted execution.

### 6.8 Production readiness review
- Complete threat modeling and security review.
- Run load, soak, and failure-injection testing.
- Validate backup/restore and disaster-recovery procedures.
- Review cost, latency, and resource ceilings.
- Publish deployment guidance and explicit operational SLOs.

**Deliverable:** DCO can be deployed and operated as a production service, integrated with external capabilities and model providers, and extended by third-party skill authors.

**Acceptance checks:**
- Shared persistence and coordination guarantees are tested across multiple coordinators.
- External capabilities are subject to the same validation and authorization boundaries.
- Deployment, upgrade, backup, restore, and incident procedures are documented.
- Observability is useful without exposing secrets or payloads.
- Production readiness is supported by repeatable load and failure testing.

Phase 6.1 defines the optional provider-neutral model contract, normalized model call policy and an OpenAI-compatible adapter. Phase 6.2 defines the standard external-tool adapter boundary for HTTP, MCP and process integrations, with typed skill mapping, version compatibility, boundary validation, cancellation/timeout/output limits and value-free call auditing. Phase 6.3 defines the replaceable process-isolation contract with explicit filesystem/network/environment/process policies, resource and lifecycle limits, value-free sandbox audit and a fail-closed default backend. Phase 6.4 adds a shared transactional store with atomic CAS, fencing-friendly versioning, schema migration, retention, backup/restore and shared adapters for leases, idempotency, policy, governance, alerts and workflow journals. Phase 6.5 adds correlation IDs, trace contexts, low-cardinality metrics with Prometheus rendering, structured health probes, alert routing, telemetry-safety validation and operations runbooks. Phase 6.6 adds a versioned deployment configuration model, worker registration/authentication and credential rotation contracts, graceful drain/shutdown control and reference coordinator/worker packaging. Phase 6.7 adds a skill template, skill/adapter conformance checks, the `dcoctl` config CLI, a distributed example and versioning/examples documentation. Phase 6.8 adds a load/soak/ceiling/SLO readiness harness, threat model, SLO document and production go/no-go review. Phase 6 is complete and locally verified (`cargo fmt --all`, `make ci`, distributed/template/conformance/CLI checks).

## Phase gates and sequencing

- Phases 1–3 are the established capability, composition, and distributed-execution foundation.
- Phase 4 is complete through Phase 4.25: durable governance and recovery-audit journals, integrity verification, external anchoring, authorized recovery administration, and durable anchor storage.
- Phase 5 is complete through Phase 5.6. Agents remain optional and admission requires a documented, measured advantage over skill/DAG composition.
- Phase 6 is complete through Phase 6.8. Production readiness is conditional on host-specific authenticated transport, OS sandbox backend, protected durable stores, a production multi-coordinator adapter, target-environment load/DR exercises and independent security review. See `docs/PRODUCTION_READINESS.md`.
- A phase is complete only when its acceptance checks pass in the repository's CI workflow and its limitations are documented.

# **7. Three architectural decisions I'd like us to preserve**

These are important enough that I'd make them explicit design constraints.

**1. Local-first, distributed-ready**

Initially, everything runs in one Rust process. But our interfaces should allow a skill to move to a separate process or machine without changing how the orchestrator invokes it.

**2. Model independence**

The orchestrator shouldn't be tightly coupled to OpenAI, Anthropic or any other provider. We should be able to swap models without changing the capability runtime.

**3. Security independent of intelligence**

Never rely on an LLM deciding whether it is allowed to perform an operation. Authorization must be enforced by deterministic Rust code outside the model.

This last point is particularly important to the original motivation behind your architecture.

# **8. What I suggest we do next**

Let's actually start building rather than spend weeks designing abstractions.

I'd propose our first working demonstration:

## **DCO — First working prototype**

Milestone 1

**User request:**

"Analyse three companies and produce a comparison."

**Expected execution:**

**Orchestrator**

Company AParallel skill

Company BParallel skill

Company CParallel skill

**Comparison skill**

**Final structured report**

**Acceptance criteria**

- Three independently executable skills.
- Concurrent execution using Tokio.
- No multi-agent framework.
- Typed inputs and outputs.
- Execution tracing.
- Basic permission checks.
- One composite skill.

We can use mock company data initially, so we can test the architecture independently of API costs and LLM behaviour. Then introduce an LLM as the planner.

## **One question before we start coding**

Which LLM integration approach would you prefer?

**1. Model provider**

Provider-agnostic from day one (my recommendation)

OpenAI API initially

Anthropic API initially

Local models through Ollama

**2. Initial execution environment**

Single-process Rust application

Distributed from the beginning

Let's build DCO

My recommendation is provider-agnostic and single-process initially.

I genuinely think this is worth pursuing as a reusable Rust project. The interesting outcome isn't another multi-agent framework; it's an execution architecture in which autonomous agents become optional rather than mandatory.


## Phase 2.0

Covers capability discovery, provider-neutral planning, and preflight semantics.

Phase 4.23, Phase 4.24, and Phase 4.25 have passed local `cargo fmt --all` and `make ci` verification.
