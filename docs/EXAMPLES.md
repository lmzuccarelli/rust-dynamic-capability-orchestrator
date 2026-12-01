# DCO End-to-End Examples

## Local skill and DAG execution

```bash
cargo run -p dco-demo
```

Demonstrates capability discovery, deterministic planning, route/action
selection, direct skill invocation, a parallel DAG with output bindings, and
policy denial/grant behavior.

## Secured execution

The same demo includes `demo.protected_echo`:

- without a trusted principal, the runtime denies the call;
- with the host-supplied principal and scoped resource attributes, the grant is
  resolved and the call succeeds.

The authorization decision is enforced by Rust code and auditable, never by the
skill declaration or caller input.

## Distributed execution

```bash
cargo run -p dco-demo --bin distributed
```

Demonstrates an in-process worker transport with a worker directory, execution
lease/fencing, correlated dispatch and remote result handling. It is a reference
transport only; production uses an authenticated RPC/message-bus transport.

Related tests:

```bash
cargo test -p dco-runtime distributed
cargo test -p dco-history worker
```

## Optionally agent-assisted execution

The main demo also creates an agent, discovers and invokes a registered skill
through the agent capability gateway, delegates a typed child task, and persists
and reopens agent lifecycle metadata. The agent path is optional and
feature-gated; deterministic execution remains the default.

## External capability and sandbox examples

- HTTP/MCP/process adapter mapping tests: `cargo test -p dco-adapters`.
- Sandbox policy, timeout, output limit and process transport tests:
  `cargo test -p dco-sandbox`.
- Coordination CAS/fencing and recovery tests:
  `cargo test -p dco-coordination`.

## Skill authoring

Copy `templates/skill-rust/` into a crate, implement the manifest and execute
method, then run:

```bash
cargo test --manifest-path templates/skill-rust/Cargo.toml
cargo test -p dco-conformance
```

## Configuration and operations

```bash
cargo run -p dco-cli -- config validate deploy/coordinator.json
cargo run -p dco-cli -- config validate deploy/worker.json
cargo run -p dco-cli -- config show deploy/worker.json
```

Reference deployment files are in `deploy/`. Operations and upgrade guidance are
in `OPERATIONS.md` and `UPGRADES.md`.
