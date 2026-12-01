# Reference DCO Deployment

This directory contains a reference coordinator/worker packaging. The binaries
(`dco-coordinator`, `dco-worker`) are host-built wrappers around the DCO crates;
the checked-in files define the configuration, service supervision and filesystem
layout those wrappers should use.

## Files

- `coordinator.json` — validated coordinator configuration example.
- `worker.json` — validated worker configuration example.
- `coordinator.service` / `worker.service` — systemd unit templates.
- `../docs/OPERATIONS.md` — incident, recovery and maintenance runbook.
- `../docs/UPGRADES.md` — upgrade, compatibility and rollback policy.

The JSON examples are validated by `dco-deploy` tests. Secrets are referenced by
environment variable, file or secret-store name; never inline a credential.

## Layout

```text
/etc/dco/coordinator.json
/etc/dco/coordinator.env
/etc/dco/worker.json
/etc/dco/worker.env
/var/lib/dco/                     durable journals, policy, coordination, backups
/usr/local/bin/dco-coordinator
/usr/local/bin/dco-worker
```

## First start

1. Create the `dco` user/group and `/var/lib/dco` with appropriate ownership.
2. Install the configuration files and secret environment files.
3. Start the coordinator, verify health/metrics, then start workers.
4. Confirm successful worker registration and heartbeat freshness before
   admitting production workflows.

## Shutdown

SIGTERM triggers graceful drain: stop admitting new work, wait for in-flight
work up to the drain timeout, then force stop after the grace period. Increase
`TimeoutStopSec` above `drain_timeout_ms + grace_period_ms`.

## Security notes

- Keep secret files readable only by the `dco` service user.
- Protect `/var/lib/dco` and backups; journals and audit stores are sensitive.
- Use the platform sandbox backend for untrusted external processes.
- Do not expose metrics/health endpoints beyond the management network.
- Follow the telemetry-hygiene rules in `../docs/OPERATIONS.md`.

## Limitations

- These are reference templates, not a complete installer or container image.
- The file-backed coordination store is for a shared local filesystem; use a
  transactional database adapter for multi-region/multi-master deployments.
- The coordinator/worker wrappers must implement graceful drain, registration
  authorization and credential rotation using `dco-deploy` contracts.
