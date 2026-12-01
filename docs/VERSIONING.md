# DCO Versioning and Compatibility Policy

## Version surfaces

| Surface | Owner | Current |
|---|---|---|
| Crate API | each crate | workspace `0.1.0` |
| Deployment config | `dco-deploy` | 1 |
| Coordination schema | `dco-coordination` | 1 |
| Worker wire protocol | `dco-runtime` | `WORKER_PROTOCOL_VERSION` |
| Skill manifest version | skill author | per skill |
| External capability version | adapter author | semantic version |
| Workflow journal / execution history | durable formats | schema-compatible |
| Policy snapshots / governance records | durable formats | schema-compatible |
| Agent lifecycle records | `dco-agents` | schema-compatible |

## Crate API policy

The workspace is pre-1.0. Until a crate reaches 1.0:

- breaking API changes may occur in a minor release;
- additive changes may occur in patch/minor releases;
- deprecated APIs remain available for at least one minor release where
  practical;
- durable formats and wire protocols still require explicit versioning and
  migration, regardless of crate version.

After 1.0, normal semantic versioning applies: breaking changes require a major
release.

## Compatibility rules

- Deployment configs with an unknown version are rejected; migrate deliberately.
- Coordination schema 0/missing metadata migrates to version 1 preserving
  entries; higher versions are rejected.
- Worker protocol mismatches are rejected by registration, dispatch and liveness
  checks.
- Workflow resumption requires matching plan fingerprint, skill versions, policy
  generation and a compatible node journal.
- External capability versions require the same major version and at least the
  required minor/patch.
- Persisted non-terminal agents require explicit recovery before reuse.
- Model output is untrusted and must pass validation after every provider or
  model upgrade.

## Skill contract versioning

- Use `major.minor.patch` in `SkillManifest.version`.
- Major: input/output schema or semantic behavior break.
- Minor: backward-compatible fields/capabilities.
- Patch: documentation, internal fixes, non-contract changes.
- Do not silently change a required field's type or meaning.
- New optional output fields are backward compatible; removing/renaming fields
  is not.
- DCO planning and DAG composition use declared schemas; incorrect versions can
  route incompatible work.

## External adapter versioning

`CapabilityVersion` compatibility is semver-style. A provider or adapter must
advertise an accurate version and reject incompatible required versions.
Breaking input/output or protocol behavior requires a major bump.

## Deprecation

- Announce deprecations in the release notes and crate documentation.
- Keep the deprecated path for at least one minor release where practical.
- Add conformance tests for both old and new behavior during the transition.
- Remove deprecated APIs only with a documented migration.

## Conformance

`dco-conformance` provides reusable checks:

- skill manifest/schema validity and sample execution cases;
- external adapter descriptor/version validation.

New skills and adapters should add conformance cases before release. Existing
skills are exercised by `cargo test -p dco-conformance`.

## Release checklist

1. `cargo fmt --all` and `make ci`.
2. Run template and conformance checks.
3. Review deployment config/schema/protocol changes and migration notes.
4. Update `docs/UPGRADES.md` for compatibility/rollback impact.
5. Tag the release and publish migration guidance.

See `docs/UPGRADES.md` for rolling upgrade and rollback procedures.
