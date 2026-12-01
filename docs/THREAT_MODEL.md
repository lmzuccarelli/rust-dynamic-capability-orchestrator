# DCO Threat Model and Security Review

This is a local security review of the current codebase. It is not a substitute
for an independent third-party audit or host-specific penetration testing.

## Scope and assets

Assets:

- host filesystem and durable journals/audit stores;
- policy snapshots, governance records and external anchors;
- credentials for model providers, workers and external tools;
- network access and external API side effects;
- process table, memory, CPU, disk and scheduler capacity;
- audit integrity and operator trust;
- skill/model/agent inputs and outputs (must not leak into telemetry).

Trust boundaries:

1. Host/operator ↔ DCO runtime: host supplies identities, grants, secrets and
   policy; DCO must not accept those from untrusted payloads.
2. DCO runtime ↔ skills/adapters: skills receive a bounded `SkillContext`; they
   must not acquire ambient authority or schedule sibling work.
3. DCO runtime ↔ model providers: model output and model-generated plans are
   untrusted and must be validated/authorized before execution.
4. DCO runtime ↔ external tools/processes: HTTP/MCP/process responses are
   untrusted; process execution requires an OS sandbox backend.
5. Coordinator ↔ workers: worker advertisements are hints; authorization and
   fencing must be enforced independently.
6. Agent ↔ orchestrator: agents receive identity-scoped contexts and may only
   request capabilities/delegation through host-controlled gateways.
7. DCO ↔ durable stores: local/shared stores are trust boundaries and must be
   protected from unauthorized modification.

## Threats and mitigations

| Threat | Mitigation | Residual risk |
|---|---|---|
| Caller self-grants or forges identity | `SkillContext` skips identity/resource fields during deserialization; runtime policy uses host grants | Host must authenticate callers and populate context correctly |
| Unauthorized skill/agent capability | Runtime authorizes every skill call; agent gateway rebuilds context and records provenance | Policy configuration errors remain a host responsibility |
| Prompt injection asks for elevated permissions | Model/agent input is untrusted data; policy reads host context, not payload claims | Model may still produce harmful but authorized actions |
| Agent delegation abuse/fork bomb | Creation/delegation authorizers, depth, delegation count, concurrency and max-agent limits | Host must set safe limits and authorizers |
| Agent abandonment after restart | Lifecycle store + explicit recovery assessment/decisions | Uncertain external side effects require host reconciliation |
| External tool input/output confusion | Typed skill schemas validated before/after adapter calls | Adapter bugs can still transform data incorrectly |
| External tool privilege escalation | Runtime policy, adapter identity inheritance, version checks | External API authorization is outside DCO |
| Process escape/fork bomb | Sandbox policy, resource limits, host-supplied OS backend, fail-closed default | No kernel sandbox is included; backend correctness is critical |
| Filesystem/network/secret exfiltration by process | Deny-by-default policy, narrow paths, explicit network hosts, env allowlist | Backend must enforce policy; host filesystem permissions still matter |
| Secret leakage in config/telemetry | Secret references only; telemetry-safety validation; no payload logging | Host secret store and sink access control must be correct |
| Model credential leakage | Host-managed secret storage; no inline credentials in `dco-models` | Provider/transport logging is host-controlled |
| Model provider outage/rate limit | timeouts, bounded retries, normalized errors, deterministic fallback | Cost/latency budgets remain host policy |
| Malicious model output/plan | Plans are non-authoritative; runtime validates graph and policy before execution | Model can select any authorized capability |
| Workflow rollback/divergence | Hash chains, external anchors, recovery assessment, restore verification | External anchor protection is a host responsibility |
| Audit tampering | SHA-256 chains, external anchors, fail-closed required delivery | Local file deletion/rollback needs external anchoring |
| Coordination split-brain | File-backed CAS/fencing for local shared filesystems | Not a consensus system; multi-region needs a transactional DB adapter |
| Stale coordinator writes | Lease/workflow fencing tokens; stale writes rejected | Clock/host misconfiguration can affect lease timing |
| Telemetry payload leakage | value-free fields, label allowlist/rejection, correlation-only spans | Custom host instrumentation can still leak data |
| DoS via oversized outputs/requests | execution budgets, sandbox output caps, external tool output limits | Large durable payloads remain host/application concerns |

## Security review checklist

- [x] Identity/resource context cannot be forged from serialized input.
- [x] Every skill invocation authorizes at execution time.
- [x] Agent capability and delegation paths record provenance and enforce host policy.
- [x] Model output is never treated as authorization.
- [x] External adapters validate typed input/output and version compatibility.
- [x] Process sandbox policy is deny-by-default and fail-closed without a backend.
- [x] Governance/recovery operations are independently authorized.
- [x] Audit, health and recovery journals are tamper-evident and anchorable.
- [x] Telemetry contracts reject payload/secret-bearing metric labels.
- [x] Coordination CAS/fencing tests cover multi-instance contention and stale writes.
- [x] Backup/restore, schema migration and rollback limits are documented.
- [ ] Independent third-party security review.
- [ ] Host-specific identity provider, secret manager, network policy and OS sandbox validation.
- [ ] Production load/soak/failure-injection run in the target environment.

## Conditions for production

Before production use, the host must:

1. Supply an authenticated worker transport and host identity/authorization
   integration.
2. Supply a real OS sandbox backend and validate its filesystem/network/process
   restrictions.
3. Use an externally protected durable audit/anchor store and a production
   coordination adapter if multiple machines coordinate writes.
4. Validate secret storage, rotation and least-privilege access for the `dco`
   service account.
5. Run the readiness harness against representative workloads and record SLOs.
6. Complete independent security review and incident-response exercises.
