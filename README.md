# DCO — Dynamic Capability Orchestrator

A Rust-first, local execution runtime where one orchestrator composes reusable
skills. Autonomous agents are an optional escalation path, not the default unit
of work.

Historical phase checkpoints and feature details are in
[`docs/PHASES.md`](docs/PHASES.md). Abbreviations and domain terms are defined
in [`docs/GLOSSARY.md`](docs/GLOSSARY.md).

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

A slide-ready version of this diagram is available as
[`docs/architecture-diagram.svg`](docs/architecture-diagram.svg), with a
3200×1800 PNG export at
[`docs/architecture-diagram.png`](docs/architecture-diagram.png).

The planner proposes a plan; it does not authorize it. The runtime validates the
graph, resolves every skill, and checks all permissions before starting work.
Each invocation is also authorized at execution time. Skill manifest permissions
and discovery tags are declarations/metadata, never authorization grants.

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
- `dco-security`: identity-based capability grant enforcement, versioned policy
  snapshots, audit contracts, governance lifecycle and host-authorized
  administration
- `dco-runtime`: skill invocation, plan validation, preflight, DAG scheduling,
  bounded concurrency, reliability primitives and transport-independent
  distributed dispatch
- `dco-history`: in-memory / JSONL execution history, workflow journal, worker
  result ledger, recovery assessment, local worker directory, in-memory policy
  audit sink and policy-change revision ledger
- `dco-agents`: optional agent contract, host-authorized creation policy,
  lifecycle supervisor, owner-bound cleanup, orchestrator-backed capability
  gateway, per-agent resource budgets, typed bounded delegation, lifecycle
  persistence, recovery and admission evaluation
- `dco-models`: optional provider-neutral model contracts, timeout/retry/error
  normalization, structured-output validation and an OpenAI-compatible adapter
  over a host-supplied transport
- `dco-adapters`: optional external-tool boundary for HTTP, MCP and process
  integrations with typed schemas, version compatibility, limits and value-free
  call auditing
- `dco-sandbox`: optional process-isolation contract with
  filesystem/network/environment/process policies, resource limits, lifecycle
  supervision, audit and a fail-closed default backend
- `dco-coordination`: optional shared transactional store with atomic CAS,
  fencing-friendly versioning, schema migration, retention, backup/restore and
  shared adapters for leases, idempotency, policy, governance, alerts and
  workflow journals
- `dco-observability`: optional correlation IDs, trace contexts, metrics with
  Prometheus rendering, health probes, alert routing and telemetry-safety
  validation
- `dco-deploy`: optional validated deployment configuration, worker
  registration/authentication and credential rotation contracts, graceful
  drain/shutdown control and reference coordinator/worker packaging
- `dco-conformance`: reusable skill and external-adapter conformance checks
- `dco-cli`: `dcoctl` operator/developer CLI for deployment config validation and
  rendering
- `dco-readiness`: optional load/soak harness, resource-ceiling checks and SLO
  evaluation for production-readiness reviews
- `dco-orchestrator`: discovery facade, hybrid dispatch, execution governance and
  observability, provider-neutral routing/planning interfaces, optional Jev
  adapter (`--features jev`) and optional agent boundary (`--features agents`)
- `dco-skills`: example skills
- `dco-demo`: runnable demonstration

## Design constraints

1. Prefer skills over spawning agents.
2. Keep orchestration independent of model providers.
3. Keep authorization outside the LLM and outside skill self-declarations.
4. Keep the initial runtime local; design contracts so remote execution can be
   added later.
5. Treat skill inputs and outputs as untrusted data at trust boundaries.
6. The runtime owns scheduling; skills do not schedule sibling work.

## Optional Jev routing

Enable the adapter with `cargo check --workspace --all-features` and configure
`TYPESAFE_API_KEY`. `JevCapabilityRouter` only chooses among route/action pairs
registered in DCO. It does not generate skill IDs or missing parameters.
Only intent and supplied parameter names are sent to Jev; parameter values
remain local. Use `Orchestrator::route_async` from Tokio applications because
the current TypeSafe Rust client's `ask` method is blocking.

## Optional model provider

`dco-models` provides a provider-neutral model boundary for optional planning or
agent reasoning. Hosts supply a `ModelProvider` (or the OpenAI-compatible
adapter plus a `ModelTransport`) and keep credentials in their own secret store.
`ModelClient` normalizes timeouts, bounded retries, rate-limit hints, provider
errors and JSON-object structured output. Deterministic routing and execution do
not depend on it.

## Optional external capabilities

`dco-adapters` maps HTTP APIs, MCP tools and external processes to typed DCO
skills. The runtime still authorizes every call; the adapter boundary adds input
and output schema validation, semantic version compatibility, per-call timeouts,
cancellation, output-size limits and value-free audit records. HTTP, MCP and
process transports are host-supplied; the crate itself does not embed network or
sandbox implementations. `dco-sandbox` supplies the process-isolation contract
and fail-closed default backend; hosts provide the platform-specific sandbox.

## Optional shared coordination

`dco-coordination` provides a file-backed shared transactional store for local
multi-coordinator deployments, with atomic CAS, multi-key transactions, schema
migration, retention and backup/restore. Shared adapters cover leases,
idempotency, policy snapshots, governance proposals, active alerts and workflow
journals. It is not a consensus system; cross-region and multi-master
deployments need a transactional database adapter satisfying the same
`CoordinationStore` contract.

## Optional observability and operations

`dco-observability` provides correlation IDs, trace contexts, a low-cardinality
metric registry with Prometheus text rendering, structured health probes and
alert routing. Metric labels reject payload/secret-bearing keys, and health and
alert summaries are value-free by contract. Operational procedures are in
[`docs/OPERATIONS.md`](docs/OPERATIONS.md).

## Reference deployment

`deploy/` contains validated coordinator and worker configuration examples,
systemd unit templates and a packaging README. `dco-deploy` defines the stable
configuration model, worker registration/authentication and credential-rotation
contracts, and graceful drain/shutdown control. Upgrade, compatibility and
rollback policy is in [`docs/UPGRADES.md`](docs/UPGRADES.md). See
[`deploy/README.md`](deploy/README.md).

## Developer tools and examples

- Skill template: `templates/skill-rust`.
- Conformance: `make conformance` / `cargo test -p dco-conformance`.
- CLI: `cargo run -p dco-cli -- config validate deploy/coordinator.json`.
- Local/secured/agent demo: `make demo`.
- Video demo storyboard and runner: `docs/DEMO_SCRIPT.md`, `scripts/demo-video.sh`.
- Distributed demo: `make distributed-demo`.
- Versioning policy: [`docs/VERSIONING.md`](docs/VERSIONING.md).
- End-to-end catalogue: [`docs/EXAMPLES.md`](docs/EXAMPLES.md).

## Production readiness

`dco-readiness` provides repeatable load/soak runs, latency/cost/concurrency/
memory ceiling checks and SLO evaluation. The production review is in
[`docs/PRODUCTION_READINESS.md`](docs/PRODUCTION_READINESS.md), with
[`docs/THREAT_MODEL.md`](docs/THREAT_MODEL.md), [`docs/SLO.md`](docs/SLO.md),
[`docs/OPERATIONS.md`](docs/OPERATIONS.md) and
[`docs/UPGRADES.md`](docs/UPGRADES.md).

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
