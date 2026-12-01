# Rust Skill Template

Copy this directory into the workspace `crates/` directory (or a separate crate)
and adjust:

- `Cargo.toml`: package name and the `dco-core` path.
- `manifest()`: stable skill ID, description, version, tags, schemas and required
  permissions. Permissions are declarations, not grants.
- `execute()`: validate untrusted input, keep side effects bounded, propagate
  cancellation/idempotency through `SkillContext`, and return the declared output
  shape.
- tests: add cases for valid input, invalid input and any retry/idempotency
  behavior.

Run:

```bash
cargo test -p dco-skill-template
```

Before publishing, add `dco-conformance` cases:

```rust
let report = dco_conformance::check_skill(
    &EchoSkill,
    &[dco_conformance::SkillCase::new("echo", json!({ "text": "hello" }))
        .with_expected_output(json!({ "text": "HELLO" }))],
).await;
assert!(report.passed(), "{:?}", report.failures);
```

Guidelines:

- The runtime owns scheduling; skills must not schedule sibling work.
- Do not read credentials or ambient authority from environment variables; use
  host-provided context or approved adapter boundaries.
- Never log inputs, outputs, secrets or raw errors.
- Treat external responses as untrusted and validate schemas.
- Version breaking contract changes with a new major version.
