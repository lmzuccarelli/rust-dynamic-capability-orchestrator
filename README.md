# DCO — Dynamic Capability Orchestrator

> **Status: proof of concept.** DCO is an experimental prototype. It is not
> nearly ready for production use.

A Rust-first, local execution runtime where one orchestrator composes reusable
skills. Autonomous agents are an optional escalation path, not the default unit
of work.

## What it does

- Resolves a natural-language or structured request to a typed route and
  action, then composes the registered skills needed to do the work.
- Validates the skill graph and checks permissions before any work starts;
  every skill invocation is authorized at execution time.
- Runs a DAG scheduler with bounded concurrency. Remote execution over a
  coordinator/worker transport is an explicit opt-in, not the default.
- Falls back to a bounded agent only when deterministic composition can't
  classify the task, behind an admission gate with budgets, and never on a
  write path.

![Architecture](docs/architecture-diagram.svg)

(A 3200×1800 PNG export lives at
[`docs/architecture-diagram.png`](docs/architecture-diagram.png).)

## Run

Requires stable Rust (edition 2021).

```bash
cargo run -p dco-demo   # runnable demonstration
make ci                 # fmt-check + check + test + clippy (-D warnings)
make help               # all workspace commands
```

## Crates

| Crate | Purpose |
|---|---|
| `dco-core` | Skill contracts, schema types, context, errors |
| `dco-registry` | Skill registration, catalog, discovery |
| `dco-runtime` | Invocation, plan validation, DAG scheduling |
| `dco-security` | Identity-based capability grants, policy snapshots, audit |
| `dco-history` | Execution history, workflow journal, recovery |
| `dco-orchestrator` | Discovery facade, hybrid dispatch, routing |
| `dco-agents` | Optional bounded-agent boundary and lifecycle |
| `dco-models` | Optional provider-neutral model contracts |
| `dco-adapters` | Optional HTTP/MCP/process external-tool boundary |
| `dco-sandbox` | Optional process-isolation contract (fail-closed default) |
| `dco-coordination` | Optional file-backed shared store (atomic CAS) |
| `dco-observability` | Optional metrics, health probes, alert routing |
| `dco-conformance` | Skill/adapter conformance checks |
| `dco-readiness` | Optional load/soak harness and ceiling checks |
| `dco-deploy` | Optional deployment config validation and packaging |
| `dco-cli` | `dcoctl` operator CLI |
| `dco-skills` | Example skills |
| `dco-demo` | Runnable demonstration |

## Design constraints

1. Prefer skills over spawning agents.
2. Keep orchestration independent of model providers.
3. Keep authorization outside the LLM and outside skill self-declarations.
4. The runtime owns scheduling; skills do not schedule sibling work.
5. Skill inputs and outputs are untrusted data at trust boundaries.

## Optional features

- **`jev` routing** (`dco-orchestrator --features jev`): chooses among
  registered route/action pairs; parameter values never leave the host.
- **`agents` boundary**: bounded agent fallback with identity-scoped
  principals, budgets and host-authorized admission.
- **Reference coordinator/worker packaging** in `deploy/` — see
  [`deploy/README.md`](deploy/README.md).
- **Skill template** in `templates/skill-rust`; conformance via
  `make conformance`.
- **Governance** (policy-change lifecycle, anchors) is available but not part
  of the core pitch.
