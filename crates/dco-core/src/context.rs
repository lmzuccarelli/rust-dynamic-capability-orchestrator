use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

/// Cooperative cancellation signal shared by the host, scheduler and skills.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    inner: Arc<CancellationState>,
}

#[derive(Debug)]
struct CancellationState {
    cancelled: AtomicBool,
    sender: watch::Sender<bool>,
}

impl Default for CancellationState {
    fn default() -> Self {
        let (sender, _receiver) = watch::channel(false);
        Self {
            cancelled: AtomicBool::new(false),
            sender,
        }
    }
}

impl CancellationToken {
    pub fn cancel(&self) {
        if !self.inner.cancelled.swap(true, Ordering::SeqCst) {
            self.inner.sender.send_replace(true);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    pub async fn cancelled(&self) {
        let mut receiver = self.inner.sender.subscribe();
        loop {
            if *receiver.borrow_and_update() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Execution-scoped information supplied by the trusted host, not by the model.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillContext {
    pub task_id: String,
    pub execution_id: String,
    /// Stable host-supplied key shared by all attempts of one logical operation.
    /// Skills should propagate it to external systems that support idempotency.
    #[serde(skip)]
    pub idempotency_key: Option<String>,
    /// Legacy caller permission hints. These are not authoritative when using
    /// `dco_security::IdentityPolicy`; that policy reads host-configured grants.
    pub granted_permissions: Vec<String>,
    /// Trusted principal identity supplied by the host. It is skipped during
    /// deserialization so untrusted serialized input cannot choose an identity.
    #[serde(skip)]
    pub principal_id: Option<String>,
    /// Trusted tenant boundary supplied by the host. Never accepted from
    /// untrusted serialized input.
    #[serde(skip)]
    pub tenant_id: Option<String>,
    /// Host-verified attributes describing the resource being accessed.
    /// These are authorization context, not skill input parameters.
    #[serde(skip)]
    pub resource_attributes: BTreeMap<String, String>,
    /// Optional policy generation pinned by the host for this invocation.
    /// Runtime-only and never accepted from untrusted serialized input.
    #[serde(skip)]
    pub expected_policy_version: Option<u64>,
    /// Agent that requested this capability invocation, when the caller is an
    /// agent acting through the orchestrator. Runtime-only, never accepted from
    /// untrusted serialized input.
    #[serde(skip)]
    pub requesting_agent_id: Option<String>,
    /// Optional wall-clock deadline inherited from a bounded execution scope.
    /// Runtime-only and never accepted from untrusted serialized input.
    #[serde(skip)]
    deadline: Option<Instant>,
    /// Runtime-only cancellation state; never accepted from serialized input.
    #[serde(skip)]
    cancellation: CancellationToken,
}

impl SkillContext {
    pub fn new(
        task_id: impl Into<String>,
        execution_id: impl Into<String>,
        granted_permissions: Vec<String>,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            execution_id: execution_id.into(),
            idempotency_key: None,
            granted_permissions,
            principal_id: None,
            tenant_id: None,
            resource_attributes: BTreeMap::new(),
            expected_policy_version: None,
            requesting_agent_id: None,
            deadline: None,
            cancellation: CancellationToken::default(),
        }
    }

    /// Attach a principal identity supplied by the trusted host.
    ///
    /// This identity is runtime context, not a value to accept from an
    /// untrusted request body. `IdentityPolicy` uses it to look up grants
    /// configured by the host.
    pub fn with_principal_id(mut self, principal_id: impl Into<String>) -> Self {
        self.principal_id = Some(principal_id.into());
        self
    }

    /// Attach a tenant identity supplied and validated by the trusted host.
    ///
    /// This value defines the tenant boundary used by `IdentityPolicy`; it
    /// must not be copied from an untrusted skill input without validation.
    pub fn with_tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    /// Attach one host-verified resource attribute for authorization.
    pub fn with_resource_attribute(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.resource_attributes.insert(key.into(), value.into());
        self
    }

    /// Attach multiple host-verified resource attributes.
    pub fn with_resource_attributes(
        mut self,
        attributes: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.resource_attributes.extend(attributes);
        self
    }

    /// Pin this invocation to a policy generation selected by the trusted host.
    pub fn with_expected_policy_version(mut self, version: u64) -> Self {
        self.expected_policy_version = Some(version);
        self
    }

    /// Attach a stable idempotency key supplied by the trusted host.
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Record the agent that requested this capability invocation. This is
    /// provenance supplied by the trusted orchestrator, never by agent input.
    pub fn with_requesting_agent_id(mut self, agent_id: impl Into<String>) -> Self {
        self.requesting_agent_id = Some(agent_id.into());
        self
    }

    /// Attach a wall-clock deadline supplied by the trusted host or agent
    /// supervisor. Skills may inspect it and should stop before it expires.
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Replace the default cancellation token so cancellation propagates from
    /// an enclosing agent or workflow scope.
    pub fn with_cancellation_token(mut self, token: CancellationToken) -> Self {
        self.cancellation = token;
        self
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn is_deadline_expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }
}

#[cfg(test)]
mod principal_context_tests {
    use super::*;

    #[test]
    fn principal_identity_is_not_deserialized_from_untrusted_json() {
        let context: SkillContext = serde_json::from_value(serde_json::json!({
            "task_id": "task-1",
            "execution_id": "execution-1",
            "granted_permissions": ["admin"],
            "principal_id": "attacker",
            "tenant_id": "tenant-attacker",
            "resource_attributes": {"account_id": "account-attacker"},
            "expected_policy_version": 999,
            "requesting_agent_id": "attacker-agent"
        }))
        .unwrap();

        assert_eq!(context.principal_id, None);
        assert_eq!(context.tenant_id, None);
        assert!(context.resource_attributes.is_empty());
        assert_eq!(context.expected_policy_version, None);
        assert_eq!(context.requesting_agent_id, None);
        assert_eq!(context.granted_permissions, vec!["admin"]);
    }

    #[test]
    fn trusted_host_can_attach_principal_identity() {
        let context = SkillContext::new("task-1", "execution-1", Vec::new())
            .with_principal_id("service:billing");

        assert_eq!(context.principal_id.as_deref(), Some("service:billing"));
    }

    #[test]
    fn trusted_orchestrator_can_attach_requesting_agent_provenance() {
        let context = SkillContext::new("task-1", "execution-1", Vec::new())
            .with_requesting_agent_id("agent-a");

        assert_eq!(context.requesting_agent_id.as_deref(), Some("agent-a"));
        let serialized = serde_json::to_string(&context).unwrap();
        assert!(!serialized.contains("agent-a"));
    }

    #[test]
    fn trusted_host_can_propagate_deadline_and_cancellation() {
        let token = CancellationToken::default();
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        let context = SkillContext::new("task-1", "execution-1", Vec::new())
            .with_deadline(deadline)
            .with_cancellation_token(token.clone());

        assert_eq!(context.deadline(), Some(deadline));
        assert!(!context.is_deadline_expired());
        assert!(!context.is_cancelled());
        token.cancel();
        assert!(context.is_cancelled());
        let serialized = serde_json::to_string(&context).unwrap();
        assert!(!serialized.contains("deadline"));
    }
}

#[cfg(test)]
mod resource_context_tests {
    use super::*;

    #[test]
    fn trusted_host_can_attach_tenant_and_resource_attributes() {
        let context = SkillContext::new("task-1", "execution-1", Vec::new())
            .with_principal_id("service:billing")
            .with_tenant_id("tenant-a")
            .with_resource_attribute("account_id", "account-42");

        assert_eq!(context.tenant_id.as_deref(), Some("tenant-a"));
        assert_eq!(
            context
                .resource_attributes
                .get("account_id")
                .map(String::as_str),
            Some("account-42")
        );
    }
}
