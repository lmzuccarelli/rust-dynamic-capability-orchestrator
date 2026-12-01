# DCO Feature Catalogue

**DCO — Dynamic Capability Orchestrator** is a Rust-first execution runtime for
composing bounded capabilities under host-controlled identity, policy,
durability and operational boundaries.

Its guiding principle is simple: **prefer deterministic skills, DAG workflows and
explicit contracts; add models and autonomous agents only when they provide a
measured benefit.** Authorization never comes from a model, skill declaration or
agent instruction.

---

## 1. Capability and schema foundation

- **`Skill` contract** with an explicit manifest and async execution boundary.
- **Typed skill schemas** for input and output contracts using coercible field
  types: `any`, `string`, `number`, `integer`, `boolean`, `object`, `array`.
- **Field-level validation** helpers shared across routing, adapters, agents and
  conformance checks.
- **Execution modes**: deterministic, intelligent, isolated and composite.
- **Declared permissions** are metadata, never grants.
- **Skill registry** with registration, lookup, catalog and transparent lexical
  discovery.
- **Versioned manifests** for skills and external capabilities.
- **No ambient authority** in the skill boundary; skills receive only a
  `SkillContext`.

## 2. Routing, planning and dispatch

- **Deterministic capability router** for bounded route/action selection.
- **Hybrid dispatcher** choosing direct execution, a composed workflow,
  clarification or escalation.
- **Provider-neutral planner interface** with a deterministic, schema-driven
  planner.
- **Schema-aware dependency inference**: required input fields are connected to
  compatible producer outputs.
- **Bounded planning** with maximum skills and concurrency.
- **Optional Jev-assisted routing** (`--features jev`) that only selects among
  registered route/action pairs, supports abstention and confidence thresholds,
  and never invents skill IDs or parameters.
- **Async dispatch** for blocking routers through Tokio's blocking pool.
- **Dispatch traces** explaining selection and fallback decisions.

## 3. Execution engine and DAG scheduler

- **Runtime-owned scheduling** with a validated execution engine.
- **Authorization at execution time** before every skill invocation.
- **Preflight planning** that resolves every skill and permission before work
  starts.
- **DAG execution** with dependency graphs and output bindings.
- **Bounded concurrency**, node budgets, wall-clock deadlines and cooperative
  cancellation.
- **Structured execution reports** with completion order and value-free lifecycle
  events.
- **Value-free execution history** persisted through in-memory or JSONL adapters.
- **Errors as data**: typed execution, policy, registry, plan, budget and
  cancellation errors.

## 4. Reliability and distributed execution

- **Bounded retry policy** with host-selected retry classification.
- **Atomic idempotency reservations** with stable keys, owner checks and
  terminal succeeded/failed states.
- **Execution leases** with expiry, renewal and monotonic fencing tokens.
- **Worker directory contract** with advertisements, capacity, heartbeat and
  liveness classification.
- **Transport-independent remote execution** via `WorkerTransport`.
- **Deterministic worker selection** based on capability/version, freshness and
  load.
- **Lease-fenced dispatch** with correlated request/response identities.
- **Cooperative remote cancellation** and correlated acknowledgement.
- **Durable remote attempt identity** for exact status reconstruction.
- **Worker result ledger** with in-memory/JSONL adapters.
- **Workflow journal** with value-free workflow/node snapshots, coordinator
  fencing, stale-workflow recovery and explicit reconciliation.
- **Safe workflow resumption** that validates plan fingerprints, skill versions,
  policy generation and node state, reuses trusted successful outputs and only
  dispatches pending nodes.
- **No automatic replay** of uncertain work.

## 5. Identity, policy and governance

- **Identity-based authorization** from host-configured grants; caller-supplied
  permission hints are ignored.
- **Scoped grants** by permission, skill, tenant and host-verified resource
  attributes.
- **Versioned policy snapshots** with compare-and-swap updates.
- **Workflow policy-generation pinning** and resume rejection on drift.
- **Value-free policy audit events** with stable denial reasons and optional
  agent provenance.
- **Best-effort/required audit modes**, failing closed where configured.
- **Governed policy changes** modeled as proposals: independent approvals,
  no proposer self-approval, approval thresholds, rejection, expiry and
  version-checked publication.
- **Publication recovery** for interrupted publication.
- **Consistency reports** across active, durable and ledger policy state.
- **Host-authorized governance administration** with separate permissions for
  propose/approve/reject/publish/recovery/read operations.
- **Governance health events** with dedupe keys, severity, detected/resolved
  transitions, durable JSONL sinks, backup/restore/retention and tamper-evident
  hash chains.
- **External governance journal anchors** for truncation/rollback/divergence
  detection.
- **Authorized recovery administration** with separate inspection, restore and
  unanchored-suffix permissions and a value-free recovery audit lifecycle.
- **Recovery-audit hash chains and anchors**, including durable JSONL anchor
  storage with its own integrity chain.
- **Agent provenance in policy decisions**, linking capability calls to the
  requesting agent.

## 6. Optional autonomous agents

Available through the optional `dco-agents` crate and orchestrator `agents`
feature.

- **Agent contract distinct from `Skill`**.
- **Explicit lifecycle**: created, ready, running, stopping, stopped, failed.
- **Owner-bound `AgentHandle`** with explicit shutdown and cleanup.
- **Host-authorized creation** through `AgentCreationAuthorizer`, with a
  fail-closed default and bounded agent count.
- **Identity-scoped agent context** that cannot be forged from task input.
- **Capability gateway** exposing typed skill discovery/invocation through the
  normal orchestrator, policy, execution and audit path.
- **Policy audit provenance** for agent capability calls.
- **Per-agent budgets** for wall-clock time, tokens, memory, tool invocations,
  delegations and concurrency.
- **Deadline and cancellation propagation** into skill calls.
- **Typed delegation** with host-authorized child budgets, parent/child
  ownership, delegation depth/count limits and guaranteed child cleanup.
- **Bounded parallel delegation** under supervisor capacity.
- **Value-free lifecycle persistence** with in-memory and JSONL stores.
- **Restart/abandoned-agent recovery** with explicit authorized `Retire` or
  `MarkFailed` decisions and preserved activity links.
- **Idempotency-key propagation** from agent tasks into capability calls.
- **Admission evaluation** comparing agent vs DAG latency, cost, quality and
  operational complexity, requiring documented justification.
- **Adversarial coverage** for prompt injection, privilege escalation and
  delegation abuse.

## 7. Provider-neutral models

Optional `dco-models` crate.

- **`ModelProvider` contract** independent of vendor.
- **Typed model requests/responses** with roles, temperature, token limits, text
  or JSON-object output, finish reason and token usage.
- **Normalized errors**: authentication, rate limit, timeout, provider
  unavailable, invalid response and invalid structured output.
- **Bounded retries and per-call timeouts** with `Retry-After` handling.
- **JSON-object output validation**.
- **OpenAI-compatible adapter** over a host-supplied `ModelTransport`, suitable
  for hosted APIs and local OpenAI-compatible servers.
- **Host-managed credentials**; the crate never owns secret storage.
- Deterministic routing and execution remain usable without any model provider.

## 8. External capability adapters

Optional `dco-adapters` crate.

- **One adapter boundary** for HTTP APIs, MCP tools and external processes.
- **External tools mapped to typed DCO skills** with manifest, schemas and
  declared permissions.
- **Input/output validation** at the adapter boundary.
- **Semantic capability versioning** and compatibility checks.
- **Per-call timeouts, cancellation and output-size limits**.
- **Value-free external-call audit records** with task/execution/call IDs,
  identity, agent and idempotency links.
- **Required/best-effort audit modes**.
- **Identity and idempotency header forwarding** for HTTP.
- HTTP/MCP/process transports are host-supplied; the crate defines the stable
  contract without embedding network or process implementations.

## 9. Process isolation and sandboxing

Optional `dco-sandbox` crate.

- **Explicit sandbox policy** for filesystem (deny/read-only/read-write), network
  hosts, environment allowlists and child-process creation.
- **Resource limits** for wall clock, memory, output size, open files and process
  count.
- **Lifecycle supervision** with bounded concurrency, cancellation, timeout and
  output caps.
- **Value-free sandbox audit** with required/best-effort modes.
- **Fail-closed default backend** when no platform sandbox is configured.
- **Process-tool bridge** to `dco-adapters` with stdin/stdout JSON mapping and
  environment-policy enforcement.
- **Threat model** for untrusted third-party skills.
- Platform-specific sandbox implementations remain replaceable host backends.

## 10. Shared persistence and coordination

Optional `dco-coordination` crate.

- **File-backed transactional store** with atomic single-key and multi-key CAS.
- **Fencing-friendly versioned values**.
- **Schema versioning and automatic migration** from missing/zero metadata.
- **Prefix retention** by update time.
- **Backup and restore** with schema validation.
- **Stale-lock recovery** and orphaned temp-file tolerance.
- **Shared lease adapter** with monotonic fencing.
- **Shared idempotency adapter** with reserve-once ownership.
- **Shared policy snapshot and governance proposal adapters** with generation/
  revision CAS.
- **Shared active-alert sink** with atomic replacement/deduplication.
- **Shared workflow journal adapter** with coordinator claims, fenced writes and
  multi-key reconciliation checks.
- Explicitly documented consistency limits: not a consensus system; a
  transactional database adapter fills the same contract for multi-machine/
  cross-region writes.

## 11. Observability and operations

Optional `dco-observability` crate.

- **Correlation IDs** for task, execution, workflow, node, worker, principal,
  tenant, agent and trace context.
- **W3C-style trace contexts** and a standard `dco.operation` span.
- **Low-cardinality metrics**: counters, gauges, histograms and serializable
  snapshots.
- **Prometheus-compatible text rendering** for dashboards/alert rules.
- **Standard metric names** for workflow/node/skill/policy/governance/worker/
  external/sandbox/model/agent activity.
- **Telemetry-safety validation**: rejects payload/secret-bearing metric labels,
  control characters and excessive cardinality.
- **Structured health probes** for workflow, node, worker, policy, governance,
  storage, coordination, model, sandbox, external-tool and agent components.
- **Operations health report** with worst-status aggregation.
- **Alert routing** by severity and component to host sinks.
- **Operations, incident, recovery and maintenance runbooks**.

## 12. Deployment and runtime management

Optional `dco-deploy` crate.

- **Versioned deployment configuration model** for coordinator and worker roles.
- **Validation** of roles, paths, URLs, timeouts, lock thresholds, worker skills,
  observability binds and optional model/sandbox settings.
- **Secret references only** (env/file/secret-store), never inline credentials.
- **Worker registration** with protocol/version/skill validation and a host-owned
  authorizer.
- **Credential metadata rotation** with active/rotating/revoked states and
  expiry policy.
- **Graceful drain/shutdown** with in-flight work guards and forced stop after
  the grace period.
- **Reference coordinator/worker configs and systemd unit templates** in
  `deploy/`.
- **Upgrade, compatibility and rollback policy** in `docs/UPGRADES.md`.

## 13. Developer experience and ecosystem

- **Standalone Rust skill template** in `templates/skill-rust`.
- **Skill conformance harness** for manifests, schemas, execution cases and
  expected outputs.
- **External-adapter conformance checks** for descriptors, versions and schemas.
- **`dcoctl` CLI** for deployment config validation/rendering.
- **Distributed end-to-end example** with worker directory, leases/fencing and
  correlated transport.
- **Local/secured/agent-assisted demo** in `dco-demo`.
- **Versioning/compatibility policy** in `docs/VERSIONING.md`.
- **Examples catalogue** in `docs/EXAMPLES.md`.
- **Makefile targets** for demo, distributed demo, conformance, CLI and template
  checks.
- **`make ci`** gate: formatting, workspace checks, all tests and Clippy with
  `-D warnings`.

## 14. Production readiness tooling

Optional `dco-readiness` crate.

- **Load harness** with bounded concurrency and per-operation timeouts.
- **Reports** with completed/failed/timeout counts, success rate, p50/p95/p99,
  max latency, throughput and failure classes.
- **Soak harness** for duration-based runs.
- **Resource-ceiling checks** for latency, cost, concurrency and memory.
- **SLO evaluation** with target/actual basis points and met/breached/no-data
  status.
- **Threat model, SLOs, production readiness review and sign-off template**.

---

## Workspace crates

| Crate | Purpose |
|---|---|
| `dco-core` | Skill contracts, context, schemas and errors |
| `dco-registry` | Skill registry, catalog and discovery |
| `dco-security` | Identity policy, versioned policy, governance, audit, recovery |
| `dco-runtime` | Execution engine, DAG scheduler, reliability, distributed execution, journals |
| `dco-history` | Durable history, journals, ledgers, health/audit stores and anchors |
| `dco-orchestrator` | Discovery, planning, routing, hybrid dispatch and optional boundaries |
| `dco-agents` | Optional agent lifecycle, capabilities, budgets, delegation, recovery, admission |
| `dco-models` | Optional provider-neutral model interface and OpenAI-compatible adapter |
| `dco-adapters` | Optional HTTP/MCP/process external-tool boundary |
| `dco-sandbox` | Optional process-isolation policy, limits, audit and runner |
| `dco-coordination` | Optional shared transactional store and coordination adapters |
| `dco-observability` | Optional correlation, metrics, health and alert routing |
| `dco-deploy` | Optional config, worker registration/rotation and drain contracts |
| `dco-conformance` | Skill/adapter conformance checks |
| `dco-cli` | `dcoctl` operator/developer CLI |
| `dco-readiness` | Load/soak/ceiling/SLO readiness harness |
| `dco-skills` | Example skills |
| `dco-demo` | Local, secured, distributed and agent-assisted demonstrations |

## Documentation map

- [DESIGN.md](DESIGN.md) — architecture and roadmap.
- [OVERVIEW.md](OVERVIEW.md) — phase-by-phase history.
- [FEATURES.md](FEATURES.md) — this catalogue.
- [OPERATIONS.md](OPERATIONS.md) — incident/recovery/maintenance runbooks.
- [UPGRADES.md](UPGRADES.md) — compatibility, rolling upgrades and rollback.
- [VERSIONING.md](VERSIONING.md) — version surfaces and policy.
- [EXAMPLES.md](EXAMPLES.md) — end-to-end examples.
- [THREAT_MODEL.md](THREAT_MODEL.md) — assets, threats, mitigations.
- [SLO.md](SLO.md) — proposed service-level objectives.
- [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md) — go/no-go review.
- Phase documents `PHASE_*` — detailed implementation history.

## Honest limitations

- The workspace is pre-1.0; APIs may change between releases.
- The file coordination store is for a shared local filesystem, not a consensus
  system.
- No production HTTP/MCP transport is embedded; hosts supply authenticated
  transports.
- No kernel/OS sandbox is included; the host must supply and validate a sandbox
  backend.
- Authentication, tenant mapping, secret storage and credential issuance are host
  integrations; DCO provides policy/contracts around them.
- Policy-change and alert shared adapters retain latest snapshots, not full
  append-only histories.
- Production approval requires target-environment load/soak/DR exercises and an
  independent security review.

## Quick start

```bash
make help
make ci
make demo                  # local + secured + agent-assisted
make distributed-demo      # distributed dispatch with leases/fencing
make conformance           # skill/adapter conformance
make template-check        # standalone skill template
make cli ARGS='config validate deploy/coordinator.json'
```
