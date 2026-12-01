# DCO Glossary

Definitions for the abbreviations, domain terms and component names used across
the DCO documentation and crates. Terms are grouped by topic; where a term has a
precise meaning in the codebase, that meaning is used here rather than the
general industry one.

## Project and architecture

| Term | Meaning |
|---|---|
| **DCO** | **Dynamic Capability Orchestrator** — the project and runtime. One orchestrator composes reusable, bounded capabilities (skills) instead of defaulting to autonomous agents. |
| **Capability** | A unit of work the orchestrator can discover, plan and execute. In practice a capability is implemented as a *skill*. |
| **Skill** | A small, specialised, independently discoverable and executable unit of functionality implementing the `Skill` trait and exposing a `SkillManifest`. Skills do not orchestrate sibling work. |
| **Skill manifest** | Declarative metadata for a skill: ID, description, version, execution mode, requested permissions and discovery tags. Declarations are **not** authorization grants. |
| **Execution mode** | Classification of how a skill runs: `Deterministic`, `Intelligent`, `Isolated` or `Composite`. |
| **Composite skill** | A skill whose work is composed from other skills. Scheduling and authorization remain with the execution engine. |
| **Orchestrator** | The central control plane: understands a request, discovers capabilities, drives routing/planning and coordinates execution. |
| **Capability router** | Maps caller intent to a registered **route/action** pair. May be deterministic or optionally Jev-assisted. |
| **Route/action** | A bounded pair describing what can be selected (`route`) and the operation to perform (`action`). The router may only choose among host-registered pairs. |
| **Capability registry** | Catalogue of registered skills, their manifests, schemas and discovery metadata. It knows *what is available*; it does not execute work. |
| **Manifest catalog** | The registry view used for discovery and planning over skill manifests. |
| **Planner** | Proposes an execution plan from discovered capabilities. It does not authorize the plan. Current planner is deterministic; an LLM planner is a future adapter. |
| **Execution plan** | A validated workflow of capability invocations, dependencies and typed parameters. |
| **Hybrid dispatch** | The dispatcher that combines direct bounded routing, schema-driven workflow planning, clarification and optional advanced-planner escalation. |
| **Abstention** | A router decision to decline selecting a route (for example, below a confidence threshold) instead of guessing. |
| **Clarification request** | A returned request for missing or invalid inputs rather than executing an under-specified plan. |
| **Escalation** | Moving from a cheaper mechanism to a more expensive one, e.g. deterministic routing → workflow planning → LLM planning → agents, only when justified. |
| **Jev** | External decision/routing mechanism used by the optional `JevCapabilityRouter` (enabled with the `jev` feature, configured via the TypeSafe API). It only selects among registered route/action pairs and never invents skill IDs or parameter values. |
| **TypeSafe API** | Hosted API behind the optional Jev routing integration; credentials are supplied via `TYPESAFE_API_KEY`. |
| **Fallback** | A switch to another mechanism after a bounded failure. Fallbacks are only taken where safety is known, e.g. before execution starts. |

## Execution, planning and workflows

| Term | Meaning |
|---|---|
| **DAG** | **Directed Acyclic Graph** — the dependency graph of skill invocations in an execution plan or workflow. Edges express ordering and output bindings; cycles are rejected. |
| **Runtime** | The component that validates plans, resolves skills, checks policy, schedules nodes and invokes skills. The planner proposes; the runtime authorizes and executes. |
| **Execution engine** | Runtime subsystem that owns dependencies, concurrency, lifecycle and invocation. |
| **DAG scheduler** | Runtime subsystem that walks the DAG, respects dependencies, bounds concurrency and records node results. |
| **Node** | One skill invocation within a workflow/DAG. |
| **Output binding** | A mapping that feeds one node's output into another node's typed input. |
| **Preflight** | Validation performed before execution starts: graph validity, skill resolution, permission checks and (for distributed work) node authorization. |
| **Execution ID / task ID / workflow ID** | Identifiers for a single invocation, the originating task and the enclosing workflow respectively. |
| **Execution history** | Storage-neutral record of executions: identifiers, status, timestamps, node counts and value-free lifecycle events. Payload inputs/outputs are excluded. |
| **Workflow journal** | Durable, value-free per-node and workflow lifecycle snapshot used for recovery and reconciliation. |
| **Recovery manager** | Component that identifies stale or interrupted records and produces a conservative recommendation. It never automatically replays work. |
| **Reconciliation** | Resolving an uncertain outcome using authoritative evidence from the host or worker. |
| **Resumption** | Explicitly continuing an interrupted workflow after validating plan fingerprint, skill versions, identity and journal. Successful nodes are not re-executed. |
| **Plan fingerprint** | Stable digest of a plan used to confirm that a resumed workflow matches the original. |
| **Clarification / abstention / confidence threshold** | See *Project and architecture*. |

## Identity, security and governance

| Term | Meaning |
|---|---|
| **Principal** | The trusted identity (user, service or agent) on whose behalf work is authorized. Supplied by the host, never by skill output or model input. |
| **Tenant** | Isolation boundary used in authorization and correlation. A principal acts within a tenant. |
| **Identity-based authorization** | Policy decisions based on trusted caller identity and scoped resource attributes, not on skill declarations or LLM reasoning. |
| **Capability grant** | An explicit permission for an identity to perform a scoped capability/action. Enforced by Rust code in the policy engine. |
| **Policy engine** | Independent authorization authority. Checks every invocation at execution time. |
| **`VersionedIdentityPolicy`** | The active, versioned identity policy that is the sole authorization authority. |
| **Policy snapshot** | Immutable, versioned copy of policy used for consistent decisions and durable/consistent recovery. |
| **Policy audit** | Value-free record of authorization decisions (granted/denied), including the requesting agent where applicable. |
| **Governance** | The lifecycle for changing policy: proposals, review, expiry, activation, revision history and audit. |
| **Governance proposal** | A proposed policy change with a lifecycle state (e.g. pending, active, expired) and revision history. |
| **Governance journal** | Append-only record of governance events, subject to integrity verification and optional external anchoring. |
| **Anchor** | External integrity reference (e.g. a hash anchored outside the local store) used to detect tampering or truncation of a journal. |
| **Admission** | Gate for allowing a capability or agent into the system; for agents it requires a documented reason and measured improvement over deterministic DAG composition. |
| **Fail closed** | Default to denying or stopping when a required dependency, policy or backend is missing (e.g. `DenyAllAgentCreation`, `DenyAllSandboxBackend`). |
| **Trust boundary** | A point where data or authority crosses between components of different trust (skill I/O, adapters, agents, remote workers). |

## Distributed execution and coordination

| Term | Meaning |
|---|---|
| **Coordinator** | The orchestrator/runtime instance that dispatches work to workers. |
| **Worker** | A remote execution endpoint that can run dispatched skills/workflows. |
| **Worker directory** | Storage-neutral registry of worker capability advertisements, versions and freshness. The in-memory adapter is for local development only. |
| **Worker transport** | Async, transport-independent boundary for sending versioned remote execution messages. Hosts provide authenticated RPC or message-bus implementations. |
| **Placement** | Where a node runs: `local-only`, `remote-only`, `prefer-local` or `prefer-remote`, with bounded fallback only before execution starts. |
| **`DistributedExecutor`** | Runtime component that selects a compatible worker, acquires a lease, forwards fencing/idempotency data and validates the correlated response. |
| **Lease** | Time-bounded ownership claim over a resource (worker, execution or workflow) that must be renewed. Prevents concurrent owners. |
| **Fencing token** | Monotonically ordered token attached to a lease that lets storage reject writes from an expired owner. |
| **Idempotency key** | Stable host-supplied key that makes retries safe by identifying the same logical operation. Required for retry. |
| **CAS** | **Compare-And-Swap** — atomic conditional write used for coordination, leases and multi-key transactions. |
| **Coordination store** | Shared transactional store providing atomic CAS, versioning, migration, retention and backup/restore (`CoordinationStore` contract). The bundled implementation is file-backed; it is not a consensus system. |
| **Heartbeat / liveness** | Periodic worker signal used to classify a worker as alive, suspect or lost. |
| **Outcome unknown** | A state where dispatch occurred but no authoritative terminal result is available; it blocks resumption until resolved. |
| **Result ledger** | Worker-side, payload-bearing store of correlated execution identity, lifecycle state and terminal output/error. Separate from the value-free journal and requires payload-grade protection. |
| **Drain** | Graceful shutdown mode that stops accepting new work, finishes in-flight work and then exits. |
| **RPC** | **Remote Procedure Call** — a typical authenticated transport for coordinator/worker communication. |
| **Multi-master / multi-coordinator** | Deployment with more than one active coordinator writing shared state; requires a shared transactional adapter. |

## Observability and operations

| Term | Meaning |
|---|---|
| **Correlation ID** | Identifier propagated across task/execution/workflow/node/worker (and principal/tenant/agent) so telemetry can be joined. |
| **Trace context** | W3C-style propagated tracing metadata linking spans across components. |
| **Low cardinality** | Metric-label discipline: labels must not contain payloads, prompts, responses, credentials or raw error text. |
| **Health probe** | Structured readiness/liveness check with value-free aggregation. |
| **Alert router** | Component that routes operational alerts to sinks with severity (e.g. Warning/Critical). |
| **Audit sink** | Destination for value-free audit events; required-mode delivery has its own objective. |
| **Prometheus** | Metrics exposition format rendered by `dco-observability`. |
| **SLO** | **Service-Level Objective** — target level for a service metric (e.g. availability, latency, success rate). See `SLO.md`. |
| **Error budget** | The allowed amount of SLO violation in a period; exhaustion triggers reliability work and release freezes. |
| **RPO** | **Recovery Point Objective** — maximum acceptable data loss, measured in time. |
| **RTO** | **Recovery Time Objective** — maximum acceptable time to restore service. |
| **DR** | **Disaster Recovery** — backup/restore and failover exercises. |
| **Runbook** | Documented operational procedure for incidents, recovery and maintenance. |
| **Soak test** | Long-running load test used to detect leaks, drift and sustained-resource issues. |
| **Ceiling** | Enforced or reviewed upper bound on a resource such as latency, cost, concurrency or memory. |
| **Conformance** | Reusable checks that a skill or external adapter satisfies the DCO contracts (`dco-conformance`). |

## Crates and tools

| Name | Purpose |
|---|---|
| `dco-core` | Shared skill contracts, schema types, context and errors. |
| `dco-registry` | Skill registration, catalog and lexical discovery. |
| `dco-security` | Identity-based grants, versioned policy snapshots, audit, governance and authorized administration. |
| `dco-runtime` | Invocation, plan validation, preflight, DAG scheduling, reliability primitives and distributed dispatch. |
| `dco-history` | Execution history, workflow journal, worker result ledger, recovery assessment and local coordination adapters. |
| `dco-orchestrator` | Discovery facade, hybrid dispatch, governance/observability and optional Jev/agent boundaries. |
| `dco-agents` | Optional agent contract, supervisor, capability gateway, budgets and delegation. |
| `dco-models` | Provider-neutral model contracts and OpenAI-compatible adapter. |
| `dco-adapters` | HTTP, MCP and process external-tool boundary with typed schemas and limits. |
| `dco-sandbox` | Process-isolation contract and fail-closed default backend. |
| `dco-coordination` | Shared transactional store and adapters for leases, idempotency, policy, governance, alerts and journals. |
| `dco-observability` | Correlation, tracing, metrics, health probes, alert routing and telemetry safety. |
| `dco-deploy` | Deployment configuration, worker registration/authentication, credential rotation and drain/shutdown. |
| `dco-conformance` | Skill and adapter conformance checks. |
| `dco-cli` | `dcoctl` operator/developer CLI (config validation and rendering). |
| `dco-readiness` | Load/soak harness, resource ceilings and SLO evaluation. |
| `dco-skills` | Example skills. |
| `dco-demo` | Runnable demonstration binaries. |
| `dcoctl` | The CLI binary shipped by `dco-cli`. |

## General abbreviations

| Abbreviation | Meaning |
|---|---|
| **AI** | Artificial Intelligence. |
| **API** | Application Programming Interface. |
| **CI** | Continuous Integration (`make ci` runs the local checks). |
| **CLI** | Command-Line Interface. |
| **CPU** | Central Processing Unit. |
| **DB** | Database. |
| **HTTP** | Hypertext Transfer Protocol. |
| **JSON** | JavaScript Object Notation. |
| **JSONL** | JSON Lines — one JSON object per line, used by append-only history/journal stores. |
| **LLM** | Large Language Model. |
| **MCP** | Model Context Protocol — standard for exposing external tools to models; `dco-adapters` maps MCP tools to DCO skills. |
| **OS** | Operating System. |
| **SHA** | Secure Hash Algorithm — used for content digests and journal integrity. |
| **URL** | Uniform Resource Locator. |
| **W3C** | World Wide Web Consortium — source of the trace-context format used for propagation. |

## See also

- [`README.md`](../README.md) — architecture and workspace overview.
- [`OVERVIEW.md`](OVERVIEW.md) — capability-first rationale.
- [`DESIGN.md`](DESIGN.md) — detailed design and roadmap.
- [`FEATURES.md`](FEATURES.md) — feature catalogue.
- [`PHASES.md`](PHASES.md) — phase history.
- [`OPERATIONS.md`](OPERATIONS.md), [`SLO.md`](SLO.md), [`THREAT_MODEL.md`](THREAT_MODEL.md) — operational and security terms in context.
