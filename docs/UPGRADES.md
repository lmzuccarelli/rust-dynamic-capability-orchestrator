# DCO Upgrade, Compatibility and Rollback Policy

## Version surfaces

Track and verify all of these during an upgrade:

- deployment config version (`dco-deploy`, currently 1);
- coordination store schema version (currently 1);
- worker wire-protocol version (`WORKER_PROTOCOL_VERSION`);
- workflow journal, execution history and agent lifecycle record formats;
- policy snapshot and governance record formats;
- external capability versions (`CapabilityVersion`);
- model provider request/response contract.

The project is pre-1.0. Crate APIs may change between releases, but durable
formats and wire protocols require explicit versioning and migration.

## Compatibility rules

- Deployment configs with an unknown version are rejected; migrate deliberately.
- Coordination schema 0/missing metadata migrates to version 1 preserving
  entries; higher versions are rejected.
- Worker protocol mismatch is rejected by registration and liveness checks.
- Workflow resumption requires matching plan fingerprint, skill versions, policy
  generation and a fully compatible node journal.
- External tool versions use semver-style compatibility: same major and at least
  the required minor/patch.
- Persisted non-terminal agent records require explicit recovery before reuse.
- Model output is untrusted and must pass the same validation after upgrade.

## Pre-upgrade checklist

1. Drain coordinators: stop admitting new workflows and let in-flight work
   complete or reach a known terminal/uncertain state.
2. Record config, protocol and schema versions for every component.
3. Back up durable execution history, workflow journals, policy snapshots,
   governance records, coordination state, agent lifecycle records and audit
   stores.
4. Verify backup integrity and test restore in a non-production location.
5. Confirm current health/metrics and note alert baselines.
6. Review release notes for config/protocol/schema changes and credential
   requirements.

## Rolling upgrade order

1. Upgrade coordinators one at a time behind the service manager.
2. Verify health, metrics, coordination CAS and policy consistency before
   upgrading workers.
3. Upgrade workers in batches; confirm registration, heartbeat freshness and
   capability advertisement.
4. Run a small canary workflow covering local skills, external adapters,
   sandboxing and optional model/agent paths.
5. Re-enable full admission only after health and error rates return to baseline.

A mixed-version window is allowed only when worker protocol, coordination schema
and durable formats remain compatible.

## Rollback

- Keep the previous binaries and configuration files.
- Roll back only if the durable schema remains compatible with the older binary.
- Restore backups if a migration is irreversible; restore in a maintenance
  window because it can roll back concurrent updates.
- Roll back coordinators first only after workers stop producing writes for the
  newer schema; otherwise prefer restoring a consistent backup.
- Re-run integrity checks and external-anchor verification after restore.
- Rotate credentials if a host or configuration compromise is suspected.

## Credential rotation

1. Issue a new credential with a later expiry and a new credential ID.
2. Register it alongside the current credential; permit the overlap window.
3. Update workers through host secret storage, not inline config.
4. Verify registration/health with the new credential.
5. Revoke the old credential after the overlap window.

## Post-upgrade verification

- Config version and coordination schema version are as expected.
- Workflow and node health is healthy; no unexpected stale/unknown nodes.
- Policy/governance consistency is healthy and no stale publication alerts.
- Worker heartbeats are fresh and protocol versions match.
- Model, external-tool and sandbox error rates are at baseline.
- Agent lifecycle recovery shows no unexpected abandoned/outcome-unknown records.
- Metrics/health endpoints are reachable only on management networks.
- Audit, journal and alert sinks are delivering without payload leakage.

## Rollback limitations

- File-backed coordination is single shared-filesystem scope; rolling back a
  mixed-version cluster on unsupported storage is not safe.
- Policy/governance stores retain latest snapshots for the shared adapters;
  restoring a backup may lose concurrent approvals or alert transitions.
- Once credentials are revoked, they cannot be reused; issue new credentials.
