use std::{
    collections::{BTreeMap, HashSet},
    sync::RwLock,
};

use dco_core::{SkillContext, SkillManifest};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyError {
    #[error("caller has not been granted required permission '{0}'")]
    CallerNotGranted(String),
    #[error("runtime policy does not allow permission '{0}'")]
    RuntimeDenied(String),
    #[error("a trusted principal identity is required to authorize permission '{0}'")]
    PrincipalRequired(String),
    #[error("principal '{principal_id}' has not been granted permission '{permission}'")]
    PrincipalNotGranted {
        principal_id: String,
        permission: String,
    },
    #[error(
        "principal '{principal_id}' has permission '{permission}' but it is not scoped to skill '{skill_id}'"
    )]
    GrantScopeMismatch {
        principal_id: String,
        permission: String,
        skill_id: String,
    },
    #[error(
        "principal '{principal_id}' has permission '{permission}' but its tenant grant does not match context tenant '{actual_tenant:?}' (required '{required_tenant}')"
    )]
    TenantScopeMismatch {
        principal_id: String,
        permission: String,
        required_tenant: String,
        actual_tenant: Option<String>,
    },
    #[error(
        "principal '{principal_id}' has permission '{permission}' but resource attribute '{resource_key}' does not match required value '{expected_value}' (actual '{actual_value:?}')"
    )]
    ResourceScopeMismatch {
        principal_id: String,
        permission: String,
        resource_key: String,
        expected_value: String,
        actual_value: Option<String>,
    },
    #[error("versioned policy state is unavailable because its lock was poisoned")]
    PolicyUnavailable,
    #[error(
        "invocation expected policy generation {expected}, but current generation is {actual:?}"
    )]
    PolicyVersionMismatch { expected: u64, actual: Option<u64> },
}

/// Stable, value-free classification of an authorization denial.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyDenialReason {
    CallerNotGranted,
    RuntimeDenied,
    PrincipalRequired,
    PrincipalNotGranted,
    GrantScopeMismatch,
    TenantScopeMismatch,
    ResourceScopeMismatch,
    PolicyUnavailable,
    PolicyVersionMismatch,
}

impl From<&PolicyError> for PolicyDenialReason {
    fn from(error: &PolicyError) -> Self {
        match error {
            PolicyError::CallerNotGranted(_) => Self::CallerNotGranted,
            PolicyError::RuntimeDenied(_) => Self::RuntimeDenied,
            PolicyError::PrincipalRequired(_) => Self::PrincipalRequired,
            PolicyError::PrincipalNotGranted { .. } => Self::PrincipalNotGranted,
            PolicyError::GrantScopeMismatch { .. } => Self::GrantScopeMismatch,
            PolicyError::TenantScopeMismatch { .. } => Self::TenantScopeMismatch,
            PolicyError::ResourceScopeMismatch { .. } => Self::ResourceScopeMismatch,
            PolicyError::PolicyUnavailable => Self::PolicyUnavailable,
            PolicyError::PolicyVersionMismatch { .. } => Self::PolicyVersionMismatch,
        }
    }
}

/// Authorization outcome suitable for audit storage. It intentionally excludes
/// skill inputs, outputs, resource attribute values and raw policy error text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyAuditEvent {
    pub task_id: String,
    pub execution_id: String,
    pub skill_id: String,
    pub principal_id: Option<String>,
    pub tenant_id: Option<String>,
    /// Agent provenance when the capability request came through an agent.
    /// Absent for direct host or scheduler invocations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requesting_agent_id: Option<String>,
    pub required_permissions: Vec<String>,
    pub resource_attribute_keys: Vec<String>,
    pub policy_version: Option<u64>,
    pub decision: PolicyAuditDecision,
    pub denial_reason: Option<PolicyDenialReason>,
    pub decided_at_unix_ms: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyAuditDecision {
    Granted,
    Denied,
}

/// Host-provided destination for authorization decision provenance.
pub trait PolicyAuditSink: Send + Sync {
    fn record(&self, event: PolicyAuditEvent) -> Result<(), String>;
}

/// Best-effort auditing logs sink failures; required auditing fails closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyAuditMode {
    BestEffort,
    Required,
}

/// Result and policy generation captured as one evaluation.
#[derive(Debug)]
pub struct PolicyEvaluation {
    pub policy_version: Option<u64>,
    pub result: Result<(), PolicyError>,
}

/// Runtime policy boundary. Implementations must make authorization decisions
/// from trusted host context and policy state, never from skill declarations.
pub trait PolicyEngine: Send + Sync {
    fn authorize(
        &self,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> Result<(), PolicyError>;

    /// Monotonic policy generation when the implementation supports versioning.
    /// `None` means the policy is static or does not expose a lifecycle version.
    fn policy_version(&self) -> Option<u64> {
        None
    }

    /// Authorize against a host-pinned generation. Versioned implementations
    /// should override this method and hold a read lock across the comparison
    /// and authorization decision to avoid a check/use race.
    fn authorize_at_version(
        &self,
        expected_version: Option<u64>,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> Result<(), PolicyError> {
        if let Some(expected) = expected_version {
            let actual = self.policy_version();
            if actual != Some(expected) {
                return Err(PolicyError::PolicyVersionMismatch { expected, actual });
            }
        }
        self.authorize(manifest, context)
    }

    /// Evaluate authorization and report the generation associated with the
    /// decision. Versioned policies should override this to capture both under
    /// the same read lock.
    fn evaluate(
        &self,
        expected_version: Option<u64>,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> PolicyEvaluation {
        let version = self.policy_version();
        let result = self.authorize_at_version(expected_version, manifest, context);
        PolicyEvaluation {
            policy_version: match &result {
                Err(PolicyError::PolicyVersionMismatch { actual, .. }) => *actual,
                _ => version,
            },
            result,
        }
    }
}

/// Simple legacy allow-list policy for local demonstrations and compatibility.
///
/// This policy checks the permission hints in `SkillContext` against a runtime
/// allow-list. Production hosts should prefer `IdentityPolicy`, which resolves
/// grants from trusted principal identity and host-configured policy state.
pub struct AllowListPolicy {
    allowed: HashSet<String>,
}

impl AllowListPolicy {
    pub fn new(allowed_permissions: impl IntoIterator<Item = String>) -> Self {
        Self {
            allowed: allowed_permissions.into_iter().collect(),
        }
    }
}

impl PolicyEngine for AllowListPolicy {
    fn authorize(
        &self,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> Result<(), PolicyError> {
        let caller_grants: HashSet<&str> = context
            .granted_permissions
            .iter()
            .map(String::as_str)
            .collect();

        for permission in &manifest.required_permissions {
            if !caller_grants.contains(permission.as_str()) {
                return Err(PolicyError::CallerNotGranted(permission.clone()));
            }
            if !self.allowed.contains(permission) {
                return Err(PolicyError::RuntimeDenied(permission.clone()));
            }
        }
        Ok(())
    }
}

/// One host-configured capability grant.
///
/// `skill_id: None` grants the permission across all skills. A concrete skill
/// ID narrows the grant to that exact capability. Permission names and skill
/// IDs are matched exactly; this phase intentionally introduces no wildcard
/// or pattern language.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityGrant {
    pub permission: String,
    pub skill_id: Option<String>,
    /// `None` means the grant is not restricted to one tenant.
    pub tenant_id: Option<String>,
    /// Every key/value pair must match the host-verified resource context.
    pub resource_constraints: BTreeMap<String, String>,
}

impl CapabilityGrant {
    pub fn new(permission: impl Into<String>) -> Self {
        Self {
            permission: permission.into(),
            skill_id: None,
            tenant_id: None,
            resource_constraints: BTreeMap::new(),
        }
    }

    pub fn for_skill(mut self, skill_id: impl Into<String>) -> Self {
        self.skill_id = Some(skill_id.into());
        self
    }

    /// Restrict this grant to one exact tenant identifier.
    pub fn for_tenant(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    /// Require one exact host-verified resource attribute.
    pub fn requiring_resource_attribute(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.resource_constraints.insert(key.into(), value.into());
        self
    }
}

/// Identity-based authorization backed by grants configured by the trusted
/// host. Caller-supplied `granted_permissions` are deliberately ignored.
///
/// This is an in-memory, immutable policy snapshot. Dynamic updates are
/// published through `VersionedIdentityPolicy`; external identity providers,
/// signed remote identity delegation and transport authentication remain
/// separate concerns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityPolicy {
    grants: BTreeMap<String, Vec<CapabilityGrant>>,
}

impl IdentityPolicy {
    /// Construct a policy from `(principal_id, grant)` pairs.
    pub fn new<I, P>(grants: I) -> Self
    where
        I: IntoIterator<Item = (P, CapabilityGrant)>,
        P: Into<String>,
    {
        let mut by_principal: BTreeMap<String, Vec<CapabilityGrant>> = BTreeMap::new();
        for (principal_id, grant) in grants {
            by_principal
                .entry(principal_id.into())
                .or_default()
                .push(grant);
        }
        Self {
            grants: by_principal,
        }
    }

    /// Return the configured grants for a principal, without exposing
    /// mutable access to policy state.
    pub fn grants_for(&self, principal_id: &str) -> &[CapabilityGrant] {
        self.grants
            .get(principal_id)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

impl PolicyEngine for IdentityPolicy {
    fn authorize(
        &self,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> Result<(), PolicyError> {
        if manifest.required_permissions.is_empty() {
            return Ok(());
        }

        let principal_id = context
            .principal_id
            .as_deref()
            .filter(|id| !id.trim().is_empty());

        let Some(principal_id) = principal_id else {
            return Err(PolicyError::PrincipalRequired(
                manifest.required_permissions[0].clone(),
            ));
        };

        let principal_grants = self.grants_for(principal_id);

        for permission in &manifest.required_permissions {
            let matching_permission: Vec<&CapabilityGrant> = principal_grants
                .iter()
                .filter(|grant| grant.permission == *permission)
                .collect();

            if matching_permission.is_empty() {
                return Err(PolicyError::PrincipalNotGranted {
                    principal_id: principal_id.to_owned(),
                    permission: permission.clone(),
                });
            }

            let matching_skill: Vec<&CapabilityGrant> = matching_permission
                .into_iter()
                .filter(|grant| {
                    grant
                        .skill_id
                        .as_deref()
                        .map(|skill_id| skill_id == manifest.id)
                        .unwrap_or(true)
                })
                .collect();

            if matching_skill.is_empty() {
                return Err(PolicyError::GrantScopeMismatch {
                    principal_id: principal_id.to_owned(),
                    permission: permission.clone(),
                    skill_id: manifest.id.clone(),
                });
            }

            let matching_tenant: Vec<&CapabilityGrant> = matching_skill
                .into_iter()
                .filter(|grant| {
                    grant
                        .tenant_id
                        .as_deref()
                        .map(|tenant_id| context.tenant_id.as_deref() == Some(tenant_id))
                        .unwrap_or(true)
                })
                .collect();

            if matching_tenant.is_empty() {
                let required_tenant = principal_grants
                    .iter()
                    .find(|grant| {
                        grant.permission == *permission
                            && grant
                                .skill_id
                                .as_deref()
                                .map(|skill_id| skill_id == manifest.id)
                                .unwrap_or(true)
                    })
                    .and_then(|grant| grant.tenant_id.clone())
                    .unwrap_or_default();

                return Err(PolicyError::TenantScopeMismatch {
                    principal_id: principal_id.to_owned(),
                    permission: permission.clone(),
                    required_tenant,
                    actual_tenant: context.tenant_id.clone(),
                });
            }

            let resource_match = matching_tenant.iter().any(|grant| {
                grant
                    .resource_constraints
                    .iter()
                    .all(|(key, expected)| context.resource_attributes.get(key) == Some(expected))
            });

            if !resource_match {
                let (resource_key, expected_value) = matching_tenant
                    .iter()
                    .flat_map(|grant| grant.resource_constraints.iter())
                    .find(|(key, expected)| {
                        context.resource_attributes.get(*key) != Some(*expected)
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .unwrap_or_else(|| (String::new(), String::new()));

                return Err(PolicyError::ResourceScopeMismatch {
                    principal_id: principal_id.to_owned(),
                    permission: permission.clone(),
                    resource_key: resource_key.clone(),
                    expected_value,
                    actual_value: context.resource_attributes.get(&resource_key).cloned(),
                });
            }
        }

        Ok(())
    }
}

/// Error returned when a host attempts to replace a versioned policy.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyUpdateError {
    #[error("policy update expected version {expected}, but current version is {actual}")]
    StaleVersion { expected: u64, actual: u64 },
    #[error("policy version counter is exhausted")]
    VersionExhausted,
    #[error("versioned policy state is unavailable because its lock was poisoned")]
    LockPoisoned,
    #[error("governed policy change identifier must not be empty")]
    InvalidChangeId,
    #[error("durable policy snapshot changed concurrently")]
    PersistenceConflict,
    #[error("durable policy snapshot store failed: {0}")]
    Persistence(String),
}

/// Durable representation of an active versioned identity policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedPolicyRecord {
    pub version: u64,
    pub policy: IdentityPolicy,
    pub last_change_id: Option<String>,
}

/// Errors returned by a durable policy snapshot store.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicySnapshotStoreError {
    #[error("durable policy snapshot changed concurrently")]
    RevisionConflict,
    #[error("durable policy snapshot backend failed: {0}")]
    Backend(String),
}

/// Host-provided durable store for active policy snapshots.
///
/// `initialize` must atomically create the initial snapshot only when no
/// snapshot exists, returning the already-persisted snapshot otherwise.
/// `compare_and_swap` must atomically replace exactly the expected generation.
pub trait PolicySnapshotStore: Send + Sync {
    fn load(&self) -> Result<Option<VersionedPolicyRecord>, PolicySnapshotStoreError>;

    fn initialize(
        &self,
        initial: VersionedPolicyRecord,
    ) -> Result<VersionedPolicyRecord, PolicySnapshotStoreError>;

    fn compare_and_swap(
        &self,
        expected_version: u64,
        next: VersionedPolicyRecord,
    ) -> Result<(), PolicySnapshotStoreError>;
}

/// Immutable policy snapshot. The contained grants cannot be mutated after
/// construction; updates publish a new snapshot with a higher generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicySnapshot {
    version: u64,
    policy: IdentityPolicy,
    last_change_id: Option<String>,
}

impl PolicySnapshot {
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn grants_for(&self, principal_id: &str) -> &[CapabilityGrant] {
        self.policy.grants_for(principal_id)
    }

    /// Identifier of the governed change that produced this snapshot, if any.
    pub fn last_change_id(&self) -> Option<&str> {
        self.last_change_id.as_deref()
    }

    /// Copy this immutable active snapshot into the durable store representation.
    pub fn to_record(&self) -> VersionedPolicyRecord {
        VersionedPolicyRecord {
            version: self.version,
            policy: self.policy.clone(),
            last_change_id: self.last_change_id.clone(),
        }
    }
}

/// Host-managed identity policy with compare-and-swap updates.
///
/// Authorization always reads the currently published snapshot. A caller must
/// provide the version it previously observed when replacing policy, preventing
/// lost updates between concurrent administrators.
pub struct VersionedIdentityPolicy {
    current: RwLock<PolicySnapshot>,
}

impl VersionedIdentityPolicy {
    /// Start at generation 1. Generation 0 is reserved for absent/unversioned
    /// policy metadata in older workflow journals.
    pub fn new(initial: IdentityPolicy) -> Self {
        Self {
            current: RwLock::new(PolicySnapshot {
                version: 1,
                policy: initial,
                last_change_id: None,
            }),
        }
    }

    /// Load the durable active policy, creating generation 1 from `initial`
    /// only when the store is empty. Concurrent initializers converge on the
    /// single snapshot returned by the store.
    pub fn load_or_initialize(
        initial: IdentityPolicy,
        store: &dyn PolicySnapshotStore,
    ) -> Result<Self, PolicyUpdateError> {
        let record = store
            .initialize(VersionedPolicyRecord {
                version: 1,
                policy: initial,
                last_change_id: None,
            })
            .map_err(Self::map_snapshot_store_error)?;
        if record.version == 0 {
            return Err(PolicyUpdateError::Persistence(
                "persisted policy generation must be greater than zero".to_owned(),
            ));
        }
        Ok(Self {
            current: RwLock::new(PolicySnapshot {
                version: record.version,
                policy: record.policy,
                last_change_id: record.last_change_id,
            }),
        })
    }

    /// Persist the next policy generation before making it visible to readers.
    /// The policy write lock is held across the durable CAS and in-memory swap,
    /// so local authorization cannot observe a generation before it is durable.
    pub fn replace_for_change_durable(
        &self,
        expected_version: u64,
        change_id: impl Into<String>,
        next: IdentityPolicy,
        store: &dyn PolicySnapshotStore,
    ) -> Result<u64, PolicyUpdateError> {
        let change_id = change_id.into();
        if change_id.trim().is_empty() {
            return Err(PolicyUpdateError::InvalidChangeId);
        }
        let mut current = self
            .current
            .write()
            .map_err(|_| PolicyUpdateError::LockPoisoned)?;
        if current.version != expected_version {
            return Err(PolicyUpdateError::StaleVersion {
                expected: expected_version,
                actual: current.version,
            });
        }
        let next_version = current
            .version
            .checked_add(1)
            .ok_or(PolicyUpdateError::VersionExhausted)?;
        let record = VersionedPolicyRecord {
            version: next_version,
            policy: next.clone(),
            last_change_id: Some(change_id.clone()),
        };
        match store.compare_and_swap(expected_version, record) {
            Ok(()) => {}
            Err(PolicySnapshotStoreError::RevisionConflict) => {
                let persisted = store.load().map_err(Self::map_snapshot_store_error)?;
                if let Some(persisted) = persisted.filter(|persisted| {
                    persisted.version == next_version
                        && persisted.last_change_id.as_deref() == Some(change_id.as_str())
                        && persisted.policy == next
                }) {
                    *current = PolicySnapshot {
                        version: persisted.version,
                        policy: persisted.policy,
                        last_change_id: persisted.last_change_id,
                    };
                    return Ok(next_version);
                }
                return Err(PolicyUpdateError::PersistenceConflict);
            }
            Err(error) => return Err(Self::map_snapshot_store_error(error)),
        }
        *current = PolicySnapshot {
            version: next_version,
            policy: next,
            last_change_id: Some(change_id),
        };
        Ok(next_version)
    }

    fn map_snapshot_store_error(error: PolicySnapshotStoreError) -> PolicyUpdateError {
        match error {
            PolicySnapshotStoreError::RevisionConflict => PolicyUpdateError::PersistenceConflict,
            PolicySnapshotStoreError::Backend(message) => PolicyUpdateError::Persistence(message),
        }
    }

    pub fn snapshot(&self) -> Result<PolicySnapshot, PolicyUpdateError> {
        self.current
            .read()
            .map(|snapshot| snapshot.clone())
            .map_err(|_| PolicyUpdateError::LockPoisoned)
    }

    pub fn current_version(&self) -> Result<u64, PolicyUpdateError> {
        self.current
            .read()
            .map(|snapshot| snapshot.version)
            .map_err(|_| PolicyUpdateError::LockPoisoned)
    }

    /// Atomically publish a replacement policy if `expected_version` is still
    /// current. The returned version is strictly greater than the old version.
    pub fn replace(
        &self,
        expected_version: u64,
        next: IdentityPolicy,
    ) -> Result<u64, PolicyUpdateError> {
        let mut current = self
            .current
            .write()
            .map_err(|_| PolicyUpdateError::LockPoisoned)?;

        if current.version != expected_version {
            return Err(PolicyUpdateError::StaleVersion {
                expected: expected_version,
                actual: current.version,
            });
        }

        let next_version = current
            .version
            .checked_add(1)
            .ok_or(PolicyUpdateError::VersionExhausted)?;

        *current = PolicySnapshot {
            version: next_version,
            policy: next,
            last_change_id: None,
        };
        Ok(next_version)
    }

    /// Publish a policy revision associated with a governance proposal.
    /// The change identifier is retained in the immutable snapshot so a host
    /// can safely reconcile a crash between policy publication and ledger update.
    pub fn replace_for_change(
        &self,
        expected_version: u64,
        change_id: impl Into<String>,
        next: IdentityPolicy,
    ) -> Result<u64, PolicyUpdateError> {
        let change_id = change_id.into();
        if change_id.trim().is_empty() {
            return Err(PolicyUpdateError::InvalidChangeId);
        }
        let mut current = self
            .current
            .write()
            .map_err(|_| PolicyUpdateError::LockPoisoned)?;
        if current.version != expected_version {
            return Err(PolicyUpdateError::StaleVersion {
                expected: expected_version,
                actual: current.version,
            });
        }
        let next_version = current
            .version
            .checked_add(1)
            .ok_or(PolicyUpdateError::VersionExhausted)?;
        *current = PolicySnapshot {
            version: next_version,
            policy: next,
            last_change_id: Some(change_id),
        };
        Ok(next_version)
    }
}

impl PolicyEngine for VersionedIdentityPolicy {
    fn authorize(
        &self,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> Result<(), PolicyError> {
        let current = self
            .current
            .read()
            .map_err(|_| PolicyError::PolicyUnavailable)?;
        current.policy.authorize(manifest, context)
    }

    fn policy_version(&self) -> Option<u64> {
        self.current.read().ok().map(|snapshot| snapshot.version)
    }

    fn authorize_at_version(
        &self,
        expected_version: Option<u64>,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> Result<(), PolicyError> {
        let current = self
            .current
            .read()
            .map_err(|_| PolicyError::PolicyUnavailable)?;
        if let Some(expected) = expected_version {
            if current.version != expected {
                return Err(PolicyError::PolicyVersionMismatch {
                    expected,
                    actual: Some(current.version),
                });
            }
        }
        current.policy.authorize(manifest, context)
    }

    fn evaluate(
        &self,
        expected_version: Option<u64>,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> PolicyEvaluation {
        match self.current.read() {
            Ok(current) => {
                let result = if let Some(expected) = expected_version {
                    if current.version != expected {
                        Err(PolicyError::PolicyVersionMismatch {
                            expected,
                            actual: Some(current.version),
                        })
                    } else {
                        current.policy.authorize(manifest, context)
                    }
                } else {
                    current.policy.authorize(manifest, context)
                };
                PolicyEvaluation {
                    policy_version: Some(current.version),
                    result,
                }
            }
            Err(_) => PolicyEvaluation {
                policy_version: None,
                result: Err(PolicyError::PolicyUnavailable),
            },
        }
    }
}

/// Lifecycle state of a proposed policy revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyChangeStatus {
    PendingApproval,
    Approved,
    Rejected,
    Publishing,
    Published,
    Stale,
    Expired,
}

/// One independently attributable approval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyChangeApproval {
    pub approver_id: String,
    pub approved_at_unix_ms: u128,
}

/// Complete, versioned governance record for a proposed policy revision.
/// The proposed policy is configuration, not an authorization grant until published.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyChangeRecord {
    pub proposal_id: String,
    pub revision: u64,
    pub submitted_by: String,
    pub summary: String,
    pub expected_policy_version: u64,
    pub proposed_policy: IdentityPolicy,
    pub status: PolicyChangeStatus,
    pub approvals: Vec<PolicyChangeApproval>,
    pub rejection_reason: Option<String>,
    pub rejected_by: Option<String>,
    pub published_version: Option<u64>,
    /// Optional absolute expiry for pending/approved proposals (Unix milliseconds).
    #[serde(default)]
    pub expires_at_unix_ms: Option<u128>,
    pub created_at_unix_ms: u128,
    pub updated_at_unix_ms: u128,
}

/// Failure returned by a policy governance store.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyChangeStoreError {
    #[error("policy proposal already exists")]
    AlreadyExists,
    #[error("policy proposal was not found")]
    NotFound,
    #[error("policy proposal revision changed concurrently")]
    RevisionConflict,
    #[error("policy proposal store backend failed: {0}")]
    Backend(String),
}

/// Host-provided durable store for policy governance records.
/// Implementations must make create and compare-and-swap atomic across writers.
pub trait PolicyChangeStore: Send + Sync {
    fn create(&self, record: PolicyChangeRecord) -> Result<(), PolicyChangeStoreError>;
    fn get(&self, proposal_id: &str) -> Result<Option<PolicyChangeRecord>, PolicyChangeStoreError>;
    fn list(&self) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError>;

    /// Return proposal snapshots in revision order. Legacy/custom stores that
    /// only retain the latest snapshot remain compatible, but should override
    /// this method to provide complete governance history.
    fn history(
        &self,
        proposal_id: &str,
    ) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
        Ok(self.get(proposal_id)?.into_iter().collect())
    }

    fn compare_and_swap(
        &self,
        proposal_id: &str,
        expected_revision: u64,
        next: PolicyChangeRecord,
    ) -> Result<(), PolicyChangeStoreError>;
}

/// Approval threshold for governed policy publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PolicyGovernanceConfig {
    required_approvals: usize,
    proposal_ttl_ms: Option<u128>,
}

impl PolicyGovernanceConfig {
    pub fn new(required_approvals: usize) -> Result<Self, PolicyGovernanceError> {
        if required_approvals == 0 {
            return Err(PolicyGovernanceError::InvalidConfiguration);
        }
        Ok(Self {
            required_approvals,
            proposal_ttl_ms: None,
        })
    }

    /// Configure an optional lifetime for proposals. Expiry is evaluated using
    /// the caller-supplied governance timestamp, keeping time policy host-controlled.
    pub fn with_proposal_ttl_ms(
        mut self,
        proposal_ttl_ms: u128,
    ) -> Result<Self, PolicyGovernanceError> {
        if proposal_ttl_ms == 0 {
            return Err(PolicyGovernanceError::InvalidConfiguration);
        }
        self.proposal_ttl_ms = Some(proposal_ttl_ms);
        Ok(self)
    }
}

/// Coordinates proposal, approval, rejection and publication of policy revisions.
/// The store is responsible for durable atomic CAS; the versioned policy remains
/// the sole authority used by authorization checks.
pub struct PolicyGovernance {
    store: std::sync::Arc<dyn PolicyChangeStore>,
    config: PolicyGovernanceConfig,
}

impl PolicyGovernance {
    pub fn new(
        store: std::sync::Arc<dyn PolicyChangeStore>,
        config: PolicyGovernanceConfig,
    ) -> Self {
        Self { store, config }
    }

    pub fn propose(
        &self,
        proposal_id: impl Into<String>,
        submitted_by: impl Into<String>,
        summary: impl Into<String>,
        expected_policy_version: u64,
        proposed_policy: IdentityPolicy,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let proposal_id = proposal_id.into();
        let submitted_by = submitted_by.into();
        let summary = summary.into();
        if proposal_id.trim().is_empty()
            || submitted_by.trim().is_empty()
            || summary.trim().is_empty()
            || expected_policy_version == 0
        {
            return Err(PolicyGovernanceError::InvalidInput);
        }
        let expires_at_unix_ms = match self.config.proposal_ttl_ms {
            Some(ttl) => Some(
                now_unix_ms
                    .checked_add(ttl)
                    .ok_or(PolicyGovernanceError::InvalidInput)?,
            ),
            None => None,
        };
        let record = PolicyChangeRecord {
            proposal_id,
            revision: 1,
            submitted_by,
            summary,
            expected_policy_version,
            proposed_policy,
            status: PolicyChangeStatus::PendingApproval,
            approvals: Vec::new(),
            rejection_reason: None,
            rejected_by: None,
            published_version: None,
            expires_at_unix_ms,
            created_at_unix_ms: now_unix_ms,
            updated_at_unix_ms: now_unix_ms,
        };
        self.store
            .create(record.clone())
            .map_err(Self::from_store)?;
        Ok(record)
    }

    pub fn get(
        &self,
        proposal_id: &str,
    ) -> Result<Option<PolicyChangeRecord>, PolicyGovernanceError> {
        self.store.get(proposal_id).map_err(Self::from_store)
    }

    pub fn list(&self) -> Result<Vec<PolicyChangeRecord>, PolicyGovernanceError> {
        self.store.list().map_err(Self::from_store)
    }

    /// Return the persisted snapshots for one proposal, oldest revision first.
    pub fn history(
        &self,
        proposal_id: &str,
    ) -> Result<Vec<PolicyChangeRecord>, PolicyGovernanceError> {
        self.store.history(proposal_id).map_err(Self::from_store)
    }

    /// Build a read-only administrative overview. Proposals whose expiry time
    /// has passed are counted separately until an operation persists Expired.
    pub fn overview(
        &self,
        now_unix_ms: u128,
    ) -> Result<PolicyGovernanceOverview, PolicyGovernanceError> {
        let records = self.store.list().map_err(Self::from_store)?;
        let mut overview = PolicyGovernanceOverview {
            total_proposals: records.len(),
            ..PolicyGovernanceOverview::default()
        };
        for record in records {
            match record.status {
                PolicyChangeStatus::PendingApproval => overview.pending_approval += 1,
                PolicyChangeStatus::Approved => overview.approved += 1,
                PolicyChangeStatus::Rejected => overview.rejected += 1,
                PolicyChangeStatus::Publishing => overview.publishing += 1,
                PolicyChangeStatus::Published => overview.published += 1,
                PolicyChangeStatus::Stale => overview.stale += 1,
                PolicyChangeStatus::Expired => overview.expired += 1,
            }
            if matches!(
                record.status,
                PolicyChangeStatus::PendingApproval | PolicyChangeStatus::Approved
            ) && record
                .expires_at_unix_ms
                .is_some_and(|expires_at| now_unix_ms >= expires_at)
            {
                overview.expired_awaiting_transition += 1;
            }
        }
        Ok(overview)
    }

    /// Build a read-only operational health report. A Publishing proposal is
    /// considered stale only when its last update is at least the configured
    /// threshold old; future timestamps are conservatively ignored. Expired
    /// PendingApproval/Approved proposals are reported but not transitioned.
    pub fn inspect_health(
        &self,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
        stale_publication_after_ms: u128,
    ) -> Result<PolicyGovernanceHealthReport, PolicyGovernanceError> {
        if stale_publication_after_ms == 0 {
            return Err(PolicyGovernanceError::InvalidHealthThreshold);
        }

        let consistency = self.inspect_consistency(policy, snapshot_store)?;
        let mut records = self.store.list().map_err(Self::from_store)?;
        records.sort_by(|left, right| left.proposal_id.cmp(&right.proposal_id));

        let mut overview = PolicyGovernanceOverview {
            total_proposals: records.len(),
            ..PolicyGovernanceOverview::default()
        };
        let mut findings = Vec::new();

        if consistency.status != PolicyGovernanceConsistencyStatus::Consistent {
            findings.push(PolicyGovernanceHealthFinding::ConsistencyDegraded(
                consistency.status,
            ));
        }

        for record in records {
            match record.status {
                PolicyChangeStatus::PendingApproval => overview.pending_approval += 1,
                PolicyChangeStatus::Approved => overview.approved += 1,
                PolicyChangeStatus::Rejected => overview.rejected += 1,
                PolicyChangeStatus::Publishing => overview.publishing += 1,
                PolicyChangeStatus::Published => overview.published += 1,
                PolicyChangeStatus::Stale => overview.stale += 1,
                PolicyChangeStatus::Expired => overview.expired += 1,
            }

            if matches!(
                record.status,
                PolicyChangeStatus::PendingApproval | PolicyChangeStatus::Approved
            ) && record
                .expires_at_unix_ms
                .is_some_and(|expires_at| now_unix_ms >= expires_at)
            {
                overview.expired_awaiting_transition += 1;
                findings.push(
                    PolicyGovernanceHealthFinding::ExpiredProposalAwaitingTransition {
                        proposal_id: record.proposal_id.clone(),
                        status: record.status,
                        expires_at_unix_ms: record.expires_at_unix_ms.unwrap_or_default(),
                    },
                );
            }

            if record.status == PolicyChangeStatus::Publishing
                && now_unix_ms >= record.updated_at_unix_ms
            {
                let age_ms = now_unix_ms - record.updated_at_unix_ms;
                if age_ms >= stale_publication_after_ms {
                    findings.push(PolicyGovernanceHealthFinding::StalePublication {
                        proposal_id: record.proposal_id,
                        age_ms,
                    });
                }
            }
        }

        let status = if findings.is_empty() {
            PolicyGovernanceHealthStatus::Healthy
        } else {
            PolicyGovernanceHealthStatus::AttentionRequired
        };

        Ok(PolicyGovernanceHealthReport {
            generated_at_unix_ms: now_unix_ms,
            stale_publication_after_ms,
            status,
            consistency,
            overview,
            findings,
        })
    }

    /// Inspect health and synchronize the active alert set with a host sink.
    /// Best-effort mode preserves the report if delivery fails; required mode
    /// fails closed when the sink cannot synchronize the alert snapshot.
    pub fn inspect_health_with_events(
        &self,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
        stale_publication_after_ms: u128,
        sink: &dyn PolicyGovernanceHealthEventSink,
        mode: PolicyGovernanceHealthEventMode,
    ) -> Result<PolicyGovernanceHealthReport, PolicyGovernanceError> {
        let report = self.inspect_health(
            policy,
            snapshot_store,
            now_unix_ms,
            stale_publication_after_ms,
        )?;
        let events = Self::health_events(&report);
        if let Err(error) = sink.synchronize(now_unix_ms, &events) {
            if mode == PolicyGovernanceHealthEventMode::Required {
                return Err(PolicyGovernanceError::HealthEventDelivery(error));
            }
        }
        Ok(report)
    }

    fn health_events(report: &PolicyGovernanceHealthReport) -> Vec<PolicyGovernanceHealthEvent> {
        let mut events = Vec::with_capacity(report.findings.len());
        for finding in &report.findings {
            let (reason_code, severity, proposal_id, discriminator) = match finding {
                PolicyGovernanceHealthFinding::ConsistencyDegraded(status) => (
                    PolicyGovernanceHealthReasonCode::ConsistencyDegraded,
                    if *status == PolicyGovernanceConsistencyStatus::PublicationPending {
                        PolicyGovernanceHealthSeverity::Warning
                    } else {
                        PolicyGovernanceHealthSeverity::Critical
                    },
                    None,
                    consistency_status_code(*status).to_owned(),
                ),
                PolicyGovernanceHealthFinding::StalePublication { proposal_id, .. } => (
                    PolicyGovernanceHealthReasonCode::StalePublication,
                    PolicyGovernanceHealthSeverity::Warning,
                    Some(proposal_id.clone()),
                    proposal_id.clone(),
                ),
                PolicyGovernanceHealthFinding::ExpiredProposalAwaitingTransition {
                    proposal_id,
                    ..
                } => (
                    PolicyGovernanceHealthReasonCode::ExpiredProposalAwaitingTransition,
                    PolicyGovernanceHealthSeverity::Warning,
                    Some(proposal_id.clone()),
                    proposal_id.clone(),
                ),
            };
            events.push(PolicyGovernanceHealthEvent {
                dedupe_key: format!("{}:{}", reason_code.as_str(), discriminator),
                reason_code,
                severity,
                proposal_id,
                observed_at_unix_ms: report.generated_at_unix_ms,
            });
        }
        events.sort_by(|left, right| left.dedupe_key.cmp(&right.dedupe_key));
        events
    }

    /// Inspect active memory, durable policy state and the governance ledger.
    /// This operation is read-only and never repairs or advances a proposal.
    pub fn inspect_consistency(
        &self,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
    ) -> Result<PolicyGovernanceConsistencyReport, PolicyGovernanceError> {
        let active = policy.snapshot().map_err(PolicyGovernanceError::Policy)?;
        let durable = snapshot_store.load().map_err(|error| {
            PolicyGovernanceError::Policy(VersionedIdentityPolicy::map_snapshot_store_error(error))
        })?;
        let records = self.store.list().map_err(Self::from_store)?;

        let mut published: Vec<&PolicyChangeRecord> = records
            .iter()
            .filter(|record| record.status == PolicyChangeStatus::Published)
            .collect();
        published.sort_by_key(|record| {
            (
                record.published_version.unwrap_or(0),
                record.proposal_id.clone(),
            )
        });

        let mut publishing_proposal_ids: Vec<String> = records
            .iter()
            .filter(|record| record.status == PolicyChangeStatus::Publishing)
            .map(|record| record.proposal_id.clone())
            .collect();
        publishing_proposal_ids.sort();

        let latest_published = published.last().copied();
        let mut report = PolicyGovernanceConsistencyReport {
            status: PolicyGovernanceConsistencyStatus::Consistent,
            active_policy_version: active.version(),
            active_policy_change_id: active.last_change_id().map(str::to_owned),
            durable_policy_version: durable.as_ref().map(|record| record.version),
            durable_policy_change_id: durable
                .as_ref()
                .and_then(|record| record.last_change_id.clone()),
            matching_governance_status: None,
            matching_published_version: None,
            latest_published_proposal_id: latest_published.map(|record| record.proposal_id.clone()),
            latest_published_version: latest_published.and_then(|record| record.published_version),
            publishing_proposal_ids,
        };

        let Some(durable) = durable else {
            report.status = PolicyGovernanceConsistencyStatus::MissingDurableSnapshot;
            return Ok(report);
        };

        if active.to_record() != durable {
            report.status = PolicyGovernanceConsistencyStatus::InMemoryPolicyOutOfSync;
            return Ok(report);
        }

        let matching = match durable.last_change_id.as_deref() {
            Some(change_id) => records
                .iter()
                .find(|record| record.proposal_id == change_id),
            None => None,
        };
        if let Some(record) = matching {
            report.matching_governance_status = Some(record.status);
            report.matching_published_version = record.published_version;
            if record.proposed_policy != durable.policy {
                report.status = PolicyGovernanceConsistencyStatus::GovernanceRecordMismatch;
            } else if record.status == PolicyChangeStatus::Publishing {
                report.status = PolicyGovernanceConsistencyStatus::PublicationPending;
            } else if record.status != PolicyChangeStatus::Published
                || record.published_version != Some(durable.version)
            {
                report.status = PolicyGovernanceConsistencyStatus::GovernanceRecordMismatch;
            } else if published
                .iter()
                .filter(|item| item.published_version == Some(durable.version))
                .count()
                > 1
            {
                report.status =
                    PolicyGovernanceConsistencyStatus::MultiplePublishedRecordsForVersion;
            } else if latest_published
                .is_some_and(|latest| latest.published_version.unwrap_or(0) > durable.version)
            {
                report.status = PolicyGovernanceConsistencyStatus::LedgerAheadOfPolicy;
            }
        } else if durable.last_change_id.is_some() {
            report.status = PolicyGovernanceConsistencyStatus::GovernanceRecordMissing;
        } else if records.iter().any(|record| {
            record.status == PolicyChangeStatus::Publishing
                && record.expected_policy_version == durable.version
        }) {
            report.status = PolicyGovernanceConsistencyStatus::PublicationPending;
        } else if latest_published
            .is_some_and(|latest| latest.published_version.unwrap_or(0) > durable.version)
        {
            report.status = PolicyGovernanceConsistencyStatus::LedgerAheadOfPolicy;
        } else if durable.version > 1 {
            report.status = PolicyGovernanceConsistencyStatus::PolicyNotTrackedByGovernance;
        }
        Ok(report)
    }

    pub fn approve(
        &self,
        proposal_id: &str,
        approver_id: impl Into<String>,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let approver_id = approver_id.into();
        if approver_id.trim().is_empty() {
            return Err(PolicyGovernanceError::InvalidInput);
        }
        let mut record = self.load_pending(proposal_id)?;
        self.expire_if_due(&mut record, now_unix_ms)?;
        if record.submitted_by == approver_id {
            return Err(PolicyGovernanceError::SelfApproval);
        }
        if record
            .approvals
            .iter()
            .any(|a| a.approver_id == approver_id)
        {
            return Err(PolicyGovernanceError::DuplicateApproval);
        }
        record.approvals.push(PolicyChangeApproval {
            approver_id,
            approved_at_unix_ms: now_unix_ms,
        });
        if record.approvals.len() >= self.config.required_approvals {
            record.status = PolicyChangeStatus::Approved;
        }
        self.commit_revision(record, now_unix_ms)
    }

    pub fn reject(
        &self,
        proposal_id: &str,
        actor_id: impl Into<String>,
        reason: impl Into<String>,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let actor_id = actor_id.into();
        let reason = reason.into();
        if actor_id.trim().is_empty() || reason.trim().is_empty() {
            return Err(PolicyGovernanceError::InvalidInput);
        }
        let mut record = self.load_rejectable(proposal_id)?;
        self.expire_if_due(&mut record, now_unix_ms)?;
        record.status = PolicyChangeStatus::Rejected;
        record.rejection_reason = Some(reason);
        record.rejected_by = Some(actor_id);
        self.commit_revision(record, now_unix_ms)
    }

    /// Begin publication only after the configured approval threshold is met.
    /// A durable Publishing state makes interrupted publication detectable.
    pub fn publish(
        &self,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let record = self.begin_publication(proposal_id, now_unix_ms)?;
        self.finish_publication_using(record, policy, now_unix_ms, |expected, change_id, next| {
            policy.replace_for_change(expected, change_id, next)
        })
    }

    /// Publish using a durable policy snapshot store. The policy snapshot is
    /// committed before it becomes visible in memory; if the process stops
    /// before the governance ledger reaches Published, resume can recognize
    /// the persisted change identifier and complete the ledger transition.
    pub fn publish_durable(
        &self,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let record = self.begin_publication(proposal_id, now_unix_ms)?;
        self.finish_publication_using(record, policy, now_unix_ms, |expected, change_id, next| {
            policy.replace_for_change_durable(expected, change_id, next, snapshot_store)
        })
    }

    fn begin_publication(
        &self,
        proposal_id: &str,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let mut record = self
            .store
            .get(proposal_id)
            .map_err(Self::from_store)?
            .ok_or(PolicyGovernanceError::NotFound)?;
        if matches!(
            record.status,
            PolicyChangeStatus::PendingApproval | PolicyChangeStatus::Approved
        ) {
            self.expire_if_due(&mut record, now_unix_ms)?;
        }
        if record.status != PolicyChangeStatus::Approved {
            return Err(PolicyGovernanceError::InvalidState(record.status));
        }
        record.status = PolicyChangeStatus::Publishing;
        self.commit_revision(record, now_unix_ms)
    }

    /// Recover an interrupted publication using the in-memory policy snapshot.
    pub fn resume_publication(
        &self,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let record = self.load_publishing(proposal_id)?;
        self.finish_publication_using(record, policy, now_unix_ms, |expected, change_id, next| {
            policy.replace_for_change(expected, change_id, next)
        })
    }

    /// Recover an interrupted publication after restoring the active policy
    /// from its durable snapshot store.
    pub fn resume_publication_durable(
        &self,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let record = self.load_publishing(proposal_id)?;
        self.finish_publication_using(record, policy, now_unix_ms, |expected, change_id, next| {
            policy.replace_for_change_durable(expected, change_id, next, snapshot_store)
        })
    }

    fn load_publishing(
        &self,
        proposal_id: &str,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let record = self
            .store
            .get(proposal_id)
            .map_err(Self::from_store)?
            .ok_or(PolicyGovernanceError::NotFound)?;
        if record.status != PolicyChangeStatus::Publishing {
            return Err(PolicyGovernanceError::InvalidState(record.status));
        }
        Ok(record)
    }

    fn finish_publication_using<F>(
        &self,
        mut record: PolicyChangeRecord,
        policy: &VersionedIdentityPolicy,
        now_unix_ms: u128,
        publish_policy: F,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError>
    where
        F: FnOnce(u64, String, IdentityPolicy) -> Result<u64, PolicyUpdateError>,
    {
        let snapshot = policy.snapshot().map_err(PolicyGovernanceError::Policy)?;
        let published_version = if snapshot.last_change_id() == Some(record.proposal_id.as_str()) {
            snapshot.version()
        } else if snapshot.version() == record.expected_policy_version {
            match publish_policy(
                record.expected_policy_version,
                record.proposal_id.clone(),
                record.proposed_policy.clone(),
            ) {
                Ok(version) => version,
                Err(PolicyUpdateError::StaleVersion { .. })
                | Err(PolicyUpdateError::PersistenceConflict) => {
                    record.status = PolicyChangeStatus::Stale;
                    self.commit_revision(record, now_unix_ms)?;
                    return Err(PolicyGovernanceError::StalePolicyVersion);
                }
                Err(error) => return Err(PolicyGovernanceError::Policy(error)),
            }
        } else {
            record.status = PolicyChangeStatus::Stale;
            self.commit_revision(record, now_unix_ms)?;
            return Err(PolicyGovernanceError::StalePolicyVersion);
        };
        record.status = PolicyChangeStatus::Published;
        record.published_version = Some(published_version);
        self.commit_revision(record, now_unix_ms)
    }

    fn from_store(error: PolicyChangeStoreError) -> PolicyGovernanceError {
        match error {
            PolicyChangeStoreError::RevisionConflict => {
                PolicyGovernanceError::ConcurrentModification
            }
            other => PolicyGovernanceError::Store(other.to_string()),
        }
    }

    fn expire_if_due(
        &self,
        record: &mut PolicyChangeRecord,
        now_unix_ms: u128,
    ) -> Result<(), PolicyGovernanceError> {
        if record
            .expires_at_unix_ms
            .is_some_and(|expires_at| now_unix_ms >= expires_at)
        {
            record.status = PolicyChangeStatus::Expired;
            self.commit_revision(record.clone(), now_unix_ms)?;
            return Err(PolicyGovernanceError::ProposalExpired);
        }
        Ok(())
    }

    fn load_pending(&self, proposal_id: &str) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let record = self
            .store
            .get(proposal_id)
            .map_err(Self::from_store)?
            .ok_or(PolicyGovernanceError::NotFound)?;
        if record.status != PolicyChangeStatus::PendingApproval {
            return Err(PolicyGovernanceError::InvalidState(record.status));
        }
        Ok(record)
    }

    fn load_rejectable(
        &self,
        proposal_id: &str,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let record = self
            .store
            .get(proposal_id)
            .map_err(Self::from_store)?
            .ok_or(PolicyGovernanceError::NotFound)?;
        if !matches!(
            record.status,
            PolicyChangeStatus::PendingApproval | PolicyChangeStatus::Approved
        ) {
            return Err(PolicyGovernanceError::InvalidState(record.status));
        }
        Ok(record)
    }

    fn commit_revision(
        &self,
        mut record: PolicyChangeRecord,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceError> {
        let expected_revision = record.revision;
        record.revision = expected_revision
            .checked_add(1)
            .ok_or(PolicyGovernanceError::RevisionExhausted)?;
        record.updated_at_unix_ms = now_unix_ms;
        self.store
            .compare_and_swap(&record.proposal_id, expected_revision, record.clone())
            .map_err(Self::from_store)?;
        Ok(record)
    }
}

/// Administrative operation that a host may independently authorize.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyGovernanceAction {
    Propose,
    Approve,
    Reject,
    Publish,
    ResumePublication,
    ReconcilePublication,
    ReadConsistency,
    ReadHealth,
    ReadProposal,
    ListProposals,
    ReadHistory,
    ReadOverview,
}

/// Authenticated host identity presented to the administration facade.
///
/// The facade does not authenticate this identity. Hosts must construct it
/// from a trusted authentication/session boundary, never from request payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyGovernanceActor {
    principal_id: String,
}

impl PolicyGovernanceActor {
    pub fn new(principal_id: impl Into<String>) -> Result<Self, PolicyGovernanceAdminError> {
        let principal_id = principal_id.into();
        if principal_id.trim().is_empty() {
            return Err(PolicyGovernanceAdminError::InvalidActor);
        }
        Ok(Self { principal_id })
    }

    pub fn principal_id(&self) -> &str {
        &self.principal_id
    }
}

/// Actions for host-authorized governance journal recovery operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthEventJournalRecoveryAction {
    /// Inspect journal or backup recovery state without changing it.
    Inspect,
    /// Restore a verified backup to a new destination.
    RestoreBackup,
    /// Preserve valid entries that were written after the external anchor.
    PreserveUnanchoredEntries,
    /// Inspect the external anchor protecting the recovery-audit journal.
    InspectRecoveryAuditAnchor,
    /// Advance the external anchor protecting the recovery-audit journal.
    AdvanceRecoveryAuditAnchor,
}

/// Result of one authorization check or recovery operation audit step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthEventJournalRecoveryAuditOutcome {
    AuthorizationGranted,
    AuthorizationDenied,
    OperationStarted,
    OperationSucceeded,
    OperationFailed,
}

/// Stable, value-free failure classification for recovery audit records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthEventJournalRecoveryAuditFailure {
    AccessDenied,
    AuthorizationUnavailable,
    RecoveryOperationFailed,
}

/// Restore mode captured in an audit record, when applicable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthEventJournalRecoveryAuditRestoreMode {
    RejectUnanchored,
    PreserveAndReport,
}

/// Value-free audit event for a privileged governance journal recovery action.
///
/// File paths, backup contents, event payloads, and raw error messages are
/// intentionally excluded. Hosts may correlate events using principal,
/// journal, action, outcome, and timestamp.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthEventJournalRecoveryAuditEvent {
    pub principal_id: String,
    pub journal_id: String,
    pub action: HealthEventJournalRecoveryAction,
    pub outcome: HealthEventJournalRecoveryAuditOutcome,
    pub restore_mode: Option<HealthEventJournalRecoveryAuditRestoreMode>,
    pub failure: Option<HealthEventJournalRecoveryAuditFailure>,
    pub observed_at_unix_ms: u128,
}

/// Host-provided append-only destination for recovery administration audit.
pub trait HealthEventJournalRecoveryAuditSink: Send + Sync {
    fn record(&self, event: HealthEventJournalRecoveryAuditEvent) -> Result<(), String>;
}

/// Best-effort audit records failures without blocking the operation;
/// required mode refuses to start an operation unless its audit event persists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthEventJournalRecoveryAuditMode {
    BestEffort,
    Required,
}

/// Authorization request for a specific journal recovery resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalRecoveryAccessRequest {
    pub principal_id: String,
    pub action: HealthEventJournalRecoveryAction,
    pub journal_id: String,
}

/// Host-owned authorization boundary for journal recovery.
///
/// Implementations should authenticate the actor before constructing the
/// request and enforce journal-specific scope. The recovery library does not
/// infer identity from file paths or journal contents.
pub trait HealthEventJournalRecoveryAuthorizer: Send + Sync {
    fn authorize(
        &self,
        request: &HealthEventJournalRecoveryAccessRequest,
    ) -> Result<(), HealthEventJournalRecoveryAccessError>;
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum HealthEventJournalRecoveryAccessError {
    #[error("principal '{principal_id}' is not authorized for journal recovery action {action:?} on '{journal_id}'")]
    AccessDenied {
        principal_id: String,
        action: HealthEventJournalRecoveryAction,
        journal_id: String,
    },
    #[error("journal recovery authorization is unavailable: {0}")]
    Unavailable(String),
}

/// Complete authorization context for one administrative operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyGovernanceAccessRequest {
    pub principal_id: String,
    pub action: PolicyGovernanceAction,
    pub proposal_id: Option<String>,
}

/// Host-owned authorization boundary for policy administration.
///
/// Implementations should map each action to explicit administrator
/// permissions and may enforce additional separation-of-duties rules.
pub trait PolicyGovernanceAuthorizer: Send + Sync {
    fn authorize(
        &self,
        request: &PolicyGovernanceAccessRequest,
    ) -> Result<(), PolicyGovernanceAccessError>;
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyGovernanceAccessError {
    #[error("principal '{principal_id}' is not authorized for {action:?}")]
    AccessDenied {
        principal_id: String,
        action: PolicyGovernanceAction,
    },
    #[error("policy governance authorization is unavailable: {0}")]
    Unavailable(String),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyGovernanceAdminError {
    #[error("policy governance actor identity must not be empty")]
    InvalidActor,
    #[error(transparent)]
    Access(#[from] PolicyGovernanceAccessError),
    #[error(transparent)]
    Governance(#[from] PolicyGovernanceError),
}

/// Host-facing policy administration facade.
///
/// Every operation is authorized independently before reaching the governance
/// lifecycle. The underlying `PolicyGovernance` remains available for trusted
/// bootstrap/internal use; hosts should expose this facade at external
/// administration boundaries.
pub struct PolicyGovernanceAdmin {
    governance: std::sync::Arc<PolicyGovernance>,
    authorizer: std::sync::Arc<dyn PolicyGovernanceAuthorizer>,
}

impl PolicyGovernanceAdmin {
    pub fn new(
        governance: std::sync::Arc<PolicyGovernance>,
        authorizer: std::sync::Arc<dyn PolicyGovernanceAuthorizer>,
    ) -> Self {
        Self {
            governance,
            authorizer,
        }
    }

    fn authorize(
        &self,
        actor: &PolicyGovernanceActor,
        action: PolicyGovernanceAction,
        proposal_id: Option<&str>,
    ) -> Result<(), PolicyGovernanceAdminError> {
        self.authorizer.authorize(&PolicyGovernanceAccessRequest {
            principal_id: actor.principal_id.clone(),
            action,
            proposal_id: proposal_id.map(str::to_owned),
        })?;
        Ok(())
    }

    pub fn propose(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: impl Into<String>,
        summary: impl Into<String>,
        expected_policy_version: u64,
        proposed_policy: IdentityPolicy,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        let proposal_id = proposal_id.into();
        self.authorize(actor, PolicyGovernanceAction::Propose, Some(&proposal_id))?;
        Ok(self.governance.propose(
            proposal_id,
            actor.principal_id.clone(),
            summary,
            expected_policy_version,
            proposed_policy,
            now_unix_ms,
        )?)
    }

    pub fn approve(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::Approve, Some(proposal_id))?;
        Ok(self
            .governance
            .approve(proposal_id, actor.principal_id.clone(), now_unix_ms)?)
    }

    pub fn reject(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
        reason: impl Into<String>,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::Reject, Some(proposal_id))?;
        Ok(self
            .governance
            .reject(proposal_id, actor.principal_id.clone(), reason, now_unix_ms)?)
    }

    pub fn publish(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::Publish, Some(proposal_id))?;
        Ok(self.governance.publish(proposal_id, policy, now_unix_ms)?)
    }

    pub fn publish_durable(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::Publish, Some(proposal_id))?;
        Ok(self
            .governance
            .publish_durable(proposal_id, policy, snapshot_store, now_unix_ms)?)
    }

    pub fn resume_publication(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        self.authorize(
            actor,
            PolicyGovernanceAction::ResumePublication,
            Some(proposal_id),
        )?;
        Ok(self
            .governance
            .resume_publication(proposal_id, policy, now_unix_ms)?)
    }

    pub fn resume_publication_durable(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        self.authorize(
            actor,
            PolicyGovernanceAction::ResumePublication,
            Some(proposal_id),
        )?;
        Ok(self.governance.resume_publication_durable(
            proposal_id,
            policy,
            snapshot_store,
            now_unix_ms,
        )?)
    }

    /// Read-only consistency inspection across active policy, durable snapshot
    /// and governance ledger.
    pub fn inspect_consistency(
        &self,
        actor: &PolicyGovernanceActor,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
    ) -> Result<PolicyGovernanceConsistencyReport, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::ReadConsistency, None)?;
        Ok(self
            .governance
            .inspect_consistency(policy, snapshot_store)?)
    }

    /// Read-only operational health inspection. It requires its own
    /// authorization action and does not grant reconciliation privileges.
    pub fn inspect_health(
        &self,
        actor: &PolicyGovernanceActor,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
        stale_publication_after_ms: u128,
    ) -> Result<PolicyGovernanceHealthReport, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::ReadHealth, None)?;
        Ok(self.governance.inspect_health(
            policy,
            snapshot_store,
            now_unix_ms,
            stale_publication_after_ms,
        )?)
    }

    /// Authorized health inspection with host alert delivery.
    pub fn inspect_health_with_events(
        &self,
        actor: &PolicyGovernanceActor,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        sink: &dyn PolicyGovernanceHealthEventSink,
        options: PolicyGovernanceHealthEventOptions,
    ) -> Result<PolicyGovernanceHealthReport, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::ReadHealth, None)?;
        Ok(self.governance.inspect_health_with_events(
            policy,
            snapshot_store,
            options.now_unix_ms,
            options.stale_publication_after_ms,
            sink,
            options.mode,
        )?)
    }

    /// Explicitly reconcile a proposal left in Publishing. The operation is
    /// separately authorized and uses the durable change ID to avoid duplicate
    /// policy application after an interrupted commit.
    pub fn reconcile_publication_durable(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
        policy: &VersionedIdentityPolicy,
        snapshot_store: &dyn PolicySnapshotStore,
        now_unix_ms: u128,
    ) -> Result<PolicyChangeRecord, PolicyGovernanceAdminError> {
        self.authorize(
            actor,
            PolicyGovernanceAction::ReconcilePublication,
            Some(proposal_id),
        )?;
        Ok(self.governance.resume_publication_durable(
            proposal_id,
            policy,
            snapshot_store,
            now_unix_ms,
        )?)
    }

    pub fn get(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
    ) -> Result<Option<PolicyChangeRecord>, PolicyGovernanceAdminError> {
        self.authorize(
            actor,
            PolicyGovernanceAction::ReadProposal,
            Some(proposal_id),
        )?;
        Ok(self.governance.get(proposal_id)?)
    }

    pub fn list(
        &self,
        actor: &PolicyGovernanceActor,
    ) -> Result<Vec<PolicyChangeRecord>, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::ListProposals, None)?;
        Ok(self.governance.list()?)
    }

    pub fn history(
        &self,
        actor: &PolicyGovernanceActor,
        proposal_id: &str,
    ) -> Result<Vec<PolicyChangeRecord>, PolicyGovernanceAdminError> {
        self.authorize(
            actor,
            PolicyGovernanceAction::ReadHistory,
            Some(proposal_id),
        )?;
        Ok(self.governance.history(proposal_id)?)
    }

    pub fn overview(
        &self,
        actor: &PolicyGovernanceActor,
        now_unix_ms: u128,
    ) -> Result<PolicyGovernanceOverview, PolicyGovernanceAdminError> {
        self.authorize(actor, PolicyGovernanceAction::ReadOverview, None)?;
        Ok(self.governance.overview(now_unix_ms)?)
    }
}

/// Read-only aggregate view for administrative dashboards and health checks.
/// Expiry is reported separately because inspection never mutates proposal state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyGovernanceOverview {
    pub total_proposals: usize,
    pub pending_approval: usize,
    pub approved: usize,
    pub publishing: usize,
    pub published: usize,
    pub rejected: usize,
    pub stale: usize,
    pub expired: usize,
    pub expired_awaiting_transition: usize,
}

/// Read-only classification of the relationship between the active in-memory
/// policy, its durable snapshot and the governance publication ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyGovernanceConsistencyStatus {
    Consistent,
    PublicationPending,
    MissingDurableSnapshot,
    InMemoryPolicyOutOfSync,
    LedgerAheadOfPolicy,
    PolicyNotTrackedByGovernance,
    GovernanceRecordMissing,
    GovernanceRecordMismatch,
    MultiplePublishedRecordsForVersion,
}

/// Value-free consistency report. It deliberately excludes grant contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyGovernanceConsistencyReport {
    pub status: PolicyGovernanceConsistencyStatus,
    pub active_policy_version: u64,
    pub active_policy_change_id: Option<String>,
    pub durable_policy_version: Option<u64>,
    pub durable_policy_change_id: Option<String>,
    pub matching_governance_status: Option<PolicyChangeStatus>,
    pub matching_published_version: Option<u64>,
    pub latest_published_proposal_id: Option<String>,
    pub latest_published_version: Option<u64>,
    pub publishing_proposal_ids: Vec<String>,
}

/// Overall result of a read-only policy-governance operational inspection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyGovernanceHealthStatus {
    Healthy,
    AttentionRequired,
}

/// Value-free operational findings that require operator attention.
/// Findings identify proposal IDs and timing/state metadata, never policy grants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PolicyGovernanceHealthFinding {
    ConsistencyDegraded(PolicyGovernanceConsistencyStatus),
    StalePublication {
        proposal_id: String,
        age_ms: u128,
    },
    ExpiredProposalAwaitingTransition {
        proposal_id: String,
        status: PolicyChangeStatus,
        expires_at_unix_ms: u128,
    },
}

/// Point-in-time operational view. Inspection is read-only; it never expires,
/// resumes, reconciles or otherwise mutates a proposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyGovernanceHealthReport {
    pub generated_at_unix_ms: u128,
    pub stale_publication_after_ms: u128,
    pub status: PolicyGovernanceHealthStatus,
    pub consistency: PolicyGovernanceConsistencyReport,
    pub overview: PolicyGovernanceOverview,
    pub findings: Vec<PolicyGovernanceHealthFinding>,
}

/// Stable machine-readable category for a governance health alert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyGovernanceHealthReasonCode {
    ConsistencyDegraded,
    StalePublication,
    ExpiredProposalAwaitingTransition,
}

impl PolicyGovernanceHealthReasonCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConsistencyDegraded => "policy_governance.consistency_degraded",
            Self::StalePublication => "policy_governance.stale_publication",
            Self::ExpiredProposalAwaitingTransition => {
                "policy_governance.expired_proposal_awaiting_transition"
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyGovernanceHealthSeverity {
    Warning,
    Critical,
}

/// An active, value-free health condition. `dedupe_key` is stable across scans.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyGovernanceHealthEvent {
    pub dedupe_key: String,
    pub reason_code: PolicyGovernanceHealthReasonCode,
    pub severity: PolicyGovernanceHealthSeverity,
    pub proposal_id: Option<String>,
    pub observed_at_unix_ms: u128,
}

/// The sink synchronizes the complete active-alert set atomically, deduplicates
/// by key, emits new detections and resolves previously active keys now absent.
pub trait PolicyGovernanceHealthEventSink: Send + Sync {
    fn synchronize(
        &self,
        observed_at_unix_ms: u128,
        active_events: &[PolicyGovernanceHealthEvent],
    ) -> Result<(), String>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyGovernanceHealthEventMode {
    BestEffort,
    Required,
}

/// Host-selected timing and delivery controls for an authorized health scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyGovernanceHealthEventOptions {
    pub now_unix_ms: u128,
    pub stale_publication_after_ms: u128,
    pub mode: PolicyGovernanceHealthEventMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyGovernanceHealthEventTransitionKind {
    Detected,
    Resolved,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyGovernanceHealthEventTransition {
    pub kind: PolicyGovernanceHealthEventTransitionKind,
    pub event: PolicyGovernanceHealthEvent,
    pub transitioned_at_unix_ms: u128,
}

fn consistency_status_code(status: PolicyGovernanceConsistencyStatus) -> &'static str {
    match status {
        PolicyGovernanceConsistencyStatus::Consistent => "consistent",
        PolicyGovernanceConsistencyStatus::PublicationPending => "publication_pending",
        PolicyGovernanceConsistencyStatus::MissingDurableSnapshot => "missing_durable_snapshot",
        PolicyGovernanceConsistencyStatus::InMemoryPolicyOutOfSync => {
            "in_memory_policy_out_of_sync"
        }
        PolicyGovernanceConsistencyStatus::LedgerAheadOfPolicy => "ledger_ahead_of_policy",
        PolicyGovernanceConsistencyStatus::PolicyNotTrackedByGovernance => "policy_not_tracked",
        PolicyGovernanceConsistencyStatus::GovernanceRecordMissing => "governance_record_missing",
        PolicyGovernanceConsistencyStatus::GovernanceRecordMismatch => "governance_record_mismatch",
        PolicyGovernanceConsistencyStatus::MultiplePublishedRecordsForVersion => {
            "multiple_published_records_for_version"
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PolicyGovernanceError {
    #[error("policy governance requires at least one approval")]
    InvalidConfiguration,
    #[error("stale-publication threshold must be greater than zero")]
    InvalidHealthThreshold,
    #[error("policy governance health-event delivery failed: {0}")]
    HealthEventDelivery(String),
    #[error("policy proposal contains an empty required field or invalid policy version")]
    InvalidInput,
    #[error("policy proposal was not found")]
    NotFound,
    #[error("policy proposal is in state {0:?} and cannot perform this transition")]
    InvalidState(PolicyChangeStatus),
    #[error("the proposal author cannot approve their own policy change")]
    SelfApproval,
    #[error("the approver has already approved this proposal")]
    DuplicateApproval,
    #[error("the policy proposal has expired")]
    ProposalExpired,
    #[error("policy proposal revision counter is exhausted")]
    RevisionExhausted,
    #[error("policy proposal changed concurrently; reload it before retrying")]
    ConcurrentModification,
    #[error("policy proposal store failed: {0}")]
    Store(String),
    #[error(transparent)]
    Policy(PolicyUpdateError),
    #[error("current policy version no longer matches the proposal base version")]
    StalePolicyVersion,
}

#[cfg(test)]
mod tests {
    use super::*;
    use dco_core::{ExecutionMode, SkillManifest};

    fn protected_manifest(skill_id: &str) -> SkillManifest {
        SkillManifest::new(
            skill_id,
            "A protected test capability.",
            "1.0.0",
            ExecutionMode::Deterministic,
            vec!["records:read".to_owned()],
        )
    }

    #[test]
    fn identity_policy_requires_trusted_principal_for_protected_skills() {
        let policy =
            IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]);
        let context = SkillContext::new("task", "execution", vec!["records:read".into()]);

        assert_eq!(
            policy.authorize(&protected_manifest("reports.read"), &context),
            Err(PolicyError::PrincipalRequired("records:read".into()))
        );
    }

    #[test]
    fn caller_permission_hints_cannot_self_grant_under_identity_policy() {
        let policy =
            IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]);
        let context = SkillContext::new("task", "execution", vec!["records:read".into()])
            .with_principal_id("service:untrusted");

        assert_eq!(
            policy.authorize(&protected_manifest("reports.read"), &context),
            Err(PolicyError::PrincipalNotGranted {
                principal_id: "service:untrusted".into(),
                permission: "records:read".into(),
            })
        );
    }

    #[test]
    fn host_grant_authorizes_matching_principal_and_permission() {
        let policy =
            IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]);
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");

        assert_eq!(
            policy.authorize(&protected_manifest("reports.read"), &context),
            Ok(())
        );
    }

    #[test]
    fn skill_scoped_grant_does_not_authorize_another_skill() {
        let policy = IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read").for_skill("reports.read"),
        )]);
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");

        assert_eq!(
            policy.authorize(&protected_manifest("reports.export"), &context),
            Err(PolicyError::GrantScopeMismatch {
                principal_id: "service:reports".into(),
                permission: "records:read".into(),
                skill_id: "reports.export".into(),
            })
        );
    }

    #[test]
    fn unprotected_skill_does_not_require_a_principal() {
        let policy = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let manifest = SkillManifest::new(
            "text.uppercase",
            "Uppercase text.",
            "1.0.0",
            ExecutionMode::Deterministic,
            Vec::new(),
        );

        assert_eq!(
            policy.authorize(
                &manifest,
                &SkillContext::new("task", "execution", Vec::new())
            ),
            Ok(())
        );
    }

    #[test]
    fn broad_grant_can_be_combined_with_a_skill_specific_grant() {
        let policy = IdentityPolicy::new([
            (
                "service:reports",
                CapabilityGrant::new("records:read").for_skill("reports.read"),
            ),
            ("service:reports", CapabilityGrant::new("reports:run")),
        ]);
        let mut manifest = protected_manifest("reports.read");
        manifest.required_permissions.push("reports:run".into());
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");

        assert_eq!(policy.authorize(&manifest, &context), Ok(()));
    }

    #[test]
    fn tenant_scoped_grant_authorizes_only_the_configured_tenant() {
        let policy = IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read").for_tenant("tenant-a"),
        )]);
        let allowed = SkillContext::new("task", "execution", Vec::new())
            .with_principal_id("service:reports")
            .with_tenant_id("tenant-a");
        let denied = SkillContext::new("task", "execution", Vec::new())
            .with_principal_id("service:reports")
            .with_tenant_id("tenant-b");

        assert_eq!(
            policy.authorize(&protected_manifest("reports.read"), &allowed),
            Ok(())
        );
        assert_eq!(
            policy.authorize(&protected_manifest("reports.read"), &denied),
            Err(PolicyError::TenantScopeMismatch {
                principal_id: "service:reports".into(),
                permission: "records:read".into(),
                required_tenant: "tenant-a".into(),
                actual_tenant: Some("tenant-b".into()),
            })
        );
    }

    #[test]
    fn tenant_scoped_grant_denies_missing_tenant_context() {
        let policy = IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read").for_tenant("tenant-a"),
        )]);
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");

        assert!(matches!(
            policy.authorize(&protected_manifest("reports.read"), &context),
            Err(PolicyError::TenantScopeMismatch {
                actual_tenant: None,
                ..
            })
        ));
    }

    #[test]
    fn resource_scoped_grant_authorizes_matching_host_verified_attribute() {
        let policy = IdentityPolicy::new([(
            "service:billing",
            CapabilityGrant::new("records:read")
                .for_tenant("tenant-a")
                .for_skill("billing.invoice.read")
                .requiring_resource_attribute("account_id", "account-42"),
        )]);
        let manifest = protected_manifest("billing.invoice.read");
        let context = SkillContext::new("task", "execution", Vec::new())
            .with_principal_id("service:billing")
            .with_tenant_id("tenant-a")
            .with_resource_attribute("account_id", "account-42");

        assert_eq!(policy.authorize(&manifest, &context), Ok(()));
    }

    #[test]
    fn resource_scoped_grant_denies_different_resource() {
        let policy = IdentityPolicy::new([(
            "service:billing",
            CapabilityGrant::new("records:read")
                .for_tenant("tenant-a")
                .requiring_resource_attribute("account_id", "account-42"),
        )]);
        let context = SkillContext::new("task", "execution", Vec::new())
            .with_principal_id("service:billing")
            .with_tenant_id("tenant-a")
            .with_resource_attribute("account_id", "account-99");

        assert_eq!(
            policy.authorize(&protected_manifest("reports.read"), &context),
            Err(PolicyError::ResourceScopeMismatch {
                principal_id: "service:billing".into(),
                permission: "records:read".into(),
                resource_key: "account_id".into(),
                expected_value: "account-42".into(),
                actual_value: Some("account-99".into()),
            })
        );
    }

    #[test]
    fn resource_scoped_grant_denies_missing_resource_attribute() {
        let policy = IdentityPolicy::new([(
            "service:billing",
            CapabilityGrant::new("records:read")
                .for_tenant("tenant-a")
                .requiring_resource_attribute("account_id", "account-42"),
        )]);
        let context = SkillContext::new("task", "execution", Vec::new())
            .with_principal_id("service:billing")
            .with_tenant_id("tenant-a");

        assert!(matches!(
            policy.authorize(&protected_manifest("reports.read"), &context),
            Err(PolicyError::ResourceScopeMismatch {
                actual_value: None,
                ..
            })
        ));
    }

    #[test]
    fn tenant_and_resource_scopes_are_both_required() {
        let policy = IdentityPolicy::new([(
            "service:billing",
            CapabilityGrant::new("records:read")
                .for_tenant("tenant-a")
                .requiring_resource_attribute("region", "eu-west"),
        )]);
        let context = SkillContext::new("task", "execution", Vec::new())
            .with_principal_id("service:billing")
            .with_tenant_id("tenant-a")
            .with_resource_attribute("region", "us-east");

        assert!(matches!(
            policy.authorize(&protected_manifest("reports.read"), &context),
            Err(PolicyError::ResourceScopeMismatch { .. })
        ));
    }

    #[test]
    fn tenant_and_resource_scope_cannot_be_supplied_through_json() {
        let context: SkillContext = serde_json::from_value(serde_json::json!({
            "task_id": "task",
            "execution_id": "execution",
            "granted_permissions": [],
            "principal_id": "service:billing",
            "tenant_id": "tenant-a",
            "resource_attributes": {"account_id": "account-42"}
        }))
        .unwrap();

        assert_eq!(context.principal_id, None);
        assert_eq!(context.tenant_id, None);
        assert!(context.resource_attributes.is_empty());
    }

    #[test]
    fn versioned_policy_starts_at_generation_one() {
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read"),
        )]));

        assert_eq!(policy.current_version(), Ok(1));
        assert_eq!(policy.policy_version(), Some(1));
    }

    #[test]
    fn policy_replacement_is_atomic_and_revokes_removed_grants() {
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read"),
        )]));
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");
        let manifest = protected_manifest("reports.read");

        assert_eq!(policy.authorize(&manifest, &context), Ok(()));
        assert_eq!(
            policy.replace(
                1,
                IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new())
            ),
            Ok(2)
        );
        assert_eq!(
            policy.authorize(&manifest, &context),
            Err(PolicyError::PrincipalNotGranted {
                principal_id: "service:reports".into(),
                permission: "records:read".into(),
            })
        );
        assert_eq!(policy.policy_version(), Some(2));
    }

    #[test]
    fn stale_policy_update_is_rejected_without_overwriting_current_snapshot() {
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read"),
        )]));
        let replacement =
            IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:write"))]);

        assert_eq!(policy.replace(1, replacement.clone()), Ok(2));
        assert_eq!(
            policy.replace(1, replacement),
            Err(PolicyUpdateError::StaleVersion {
                expected: 1,
                actual: 2,
            })
        );
        assert_eq!(policy.current_version(), Ok(2));
    }

    #[test]
    fn previously_read_snapshot_remains_immutable_after_replacement() {
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read"),
        )]));
        let old_snapshot = policy.snapshot().unwrap();

        policy
            .replace(
                1,
                IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new()),
            )
            .unwrap();

        assert_eq!(old_snapshot.version(), 1);
        assert_eq!(old_snapshot.grants_for("service:reports").len(), 1);
        assert_eq!(
            policy
                .snapshot()
                .unwrap()
                .grants_for("service:reports")
                .len(),
            0
        );
    }

    #[test]
    fn pinned_authorization_rejects_a_newer_policy_generation() {
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read"),
        )]));
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");
        let manifest = protected_manifest("reports.read");

        policy
            .replace(
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
            )
            .unwrap();

        assert_eq!(
            policy.authorize_at_version(Some(1), &manifest, &context),
            Err(PolicyError::PolicyVersionMismatch {
                expected: 1,
                actual: Some(2),
            })
        );
    }

    #[test]
    fn evaluation_returns_generation_and_value_free_denial_classification() {
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new(Vec::<(
            String,
            CapabilityGrant,
        )>::new()));
        let context = SkillContext::new("task-a", "exec-a", Vec::new())
            .with_principal_id("service:reports")
            .with_tenant_id("tenant-secret")
            .with_resource_attribute("account_id", "account-secret");
        let manifest = protected_manifest("reports.read");

        let evaluation = policy.evaluate(None, &manifest, &context);
        assert_eq!(evaluation.policy_version, Some(1));
        assert!(matches!(
            evaluation.result,
            Err(PolicyError::PrincipalNotGranted { .. })
        ));
        assert_eq!(
            PolicyDenialReason::from(evaluation.result.as_ref().unwrap_err()),
            PolicyDenialReason::PrincipalNotGranted
        );
    }
}

#[cfg(test)]
mod governance_admin_tests {
    use super::*;
    use std::collections::{BTreeMap, HashSet};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct TestStore {
        records: Mutex<BTreeMap<String, PolicyChangeRecord>>,
    }

    impl PolicyChangeStore for TestStore {
        fn create(&self, record: PolicyChangeRecord) -> Result<(), PolicyChangeStoreError> {
            let mut records = self.records.lock().unwrap();
            if records.contains_key(&record.proposal_id) {
                return Err(PolicyChangeStoreError::AlreadyExists);
            }
            records.insert(record.proposal_id.clone(), record);
            Ok(())
        }

        fn get(&self, id: &str) -> Result<Option<PolicyChangeRecord>, PolicyChangeStoreError> {
            Ok(self.records.lock().unwrap().get(id).cloned())
        }

        fn list(&self) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
            Ok(self.records.lock().unwrap().values().cloned().collect())
        }

        fn history(&self, id: &str) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
            Ok(self.get(id)?.into_iter().collect())
        }

        fn compare_and_swap(
            &self,
            id: &str,
            expected_revision: u64,
            next: PolicyChangeRecord,
        ) -> Result<(), PolicyChangeStoreError> {
            let mut records = self.records.lock().unwrap();
            let current = records.get(id).ok_or(PolicyChangeStoreError::NotFound)?;
            if current.revision != expected_revision {
                return Err(PolicyChangeStoreError::RevisionConflict);
            }
            records.insert(id.to_owned(), next);
            Ok(())
        }
    }

    #[derive(Default)]
    struct TestAuthorizer {
        grants: HashSet<(String, PolicyGovernanceAction)>,
    }

    impl TestAuthorizer {
        fn grant(mut self, principal: &str, action: PolicyGovernanceAction) -> Self {
            self.grants.insert((principal.to_owned(), action));
            self
        }
    }

    impl PolicyGovernanceAuthorizer for TestAuthorizer {
        fn authorize(
            &self,
            request: &PolicyGovernanceAccessRequest,
        ) -> Result<(), PolicyGovernanceAccessError> {
            if self
                .grants
                .contains(&(request.principal_id.clone(), request.action))
            {
                Ok(())
            } else {
                Err(PolicyGovernanceAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                })
            }
        }
    }

    fn admin(authorizer: TestAuthorizer) -> PolicyGovernanceAdmin {
        let store = Arc::new(TestStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            store,
            PolicyGovernanceConfig::new(1).unwrap(),
        ));
        PolicyGovernanceAdmin::new(governance, Arc::new(authorizer))
    }

    fn report_policy() -> IdentityPolicy {
        IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))])
    }

    #[test]
    fn administration_facade_enforces_operation_specific_permissions() {
        let facade = admin(
            TestAuthorizer::default().grant("admin:reader", PolicyGovernanceAction::ReadOverview),
        );
        let reader = PolicyGovernanceActor::new("admin:reader").unwrap();
        let denied = facade.propose(
            &reader,
            "proposal-1",
            "Add report access",
            1,
            report_policy(),
            100,
        );
        assert!(matches!(
            denied,
            Err(PolicyGovernanceAdminError::Access(
                PolicyGovernanceAccessError::AccessDenied {
                    action: PolicyGovernanceAction::Propose,
                    ..
                }
            ))
        ));
        assert_eq!(facade.overview(&reader, 100).unwrap().total_proposals, 0);
    }

    #[test]
    fn administration_facade_supports_governed_lifecycle_with_separation_of_duties() {
        let facade = admin(
            TestAuthorizer::default()
                .grant("admin:author", PolicyGovernanceAction::Propose)
                .grant("admin:author", PolicyGovernanceAction::Approve)
                .grant("admin:author", PolicyGovernanceAction::ReadProposal)
                .grant("admin:author", PolicyGovernanceAction::ReadHistory)
                .grant("admin:author", PolicyGovernanceAction::ReadOverview)
                .grant("admin:author", PolicyGovernanceAction::ListProposals)
                .grant("admin:reviewer", PolicyGovernanceAction::Approve)
                .grant("admin:publisher", PolicyGovernanceAction::Publish),
        );
        let author = PolicyGovernanceActor::new("admin:author").unwrap();
        let reviewer = PolicyGovernanceActor::new("admin:reviewer").unwrap();
        let publisher = PolicyGovernanceActor::new("admin:publisher").unwrap();

        let proposed = facade
            .propose(
                &author,
                "change-1",
                "Add report access",
                1,
                report_policy(),
                100,
            )
            .unwrap();
        assert_eq!(proposed.status, PolicyChangeStatus::PendingApproval);

        // Even when the host grants the author the approve action, the core
        // governance invariant independently prevents self-approval.
        let self_approval = facade.approve(&author, "change-1", 105);
        assert!(matches!(
            self_approval,
            Err(PolicyGovernanceAdminError::Governance(
                PolicyGovernanceError::SelfApproval
            ))
        ));

        let approved = facade.approve(&reviewer, "change-1", 110).unwrap();
        assert_eq!(approved.status, PolicyChangeStatus::Approved);

        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new(Vec::<(
            String,
            CapabilityGrant,
        )>::new()));
        let published = facade
            .publish(&publisher, "change-1", &policy, 120)
            .unwrap();
        assert_eq!(published.status, PolicyChangeStatus::Published);
        assert_eq!(published.published_version, Some(2));

        let history = facade.history(&author, "change-1").unwrap();
        assert_eq!(history.len(), 1); // This test store retains only latest state.
        assert_eq!(history[0].status, PolicyChangeStatus::Published);
        assert_eq!(
            facade.get(&author, "change-1").unwrap().unwrap().revision,
            4
        );
        assert_eq!(facade.list(&author).unwrap().len(), 1);
        assert_eq!(facade.overview(&author, 130).unwrap().published, 1);
    }

    struct UnavailableAuthorizer;

    impl PolicyGovernanceAuthorizer for UnavailableAuthorizer {
        fn authorize(
            &self,
            _request: &PolicyGovernanceAccessRequest,
        ) -> Result<(), PolicyGovernanceAccessError> {
            Err(PolicyGovernanceAccessError::Unavailable(
                "identity provider unavailable".to_owned(),
            ))
        }
    }

    #[test]
    fn administration_fails_closed_when_authorizer_is_unavailable() {
        let store = Arc::new(TestStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            store,
            PolicyGovernanceConfig::new(1).unwrap(),
        ));
        let facade = PolicyGovernanceAdmin::new(governance, Arc::new(UnavailableAuthorizer));
        let actor = PolicyGovernanceActor::new("admin:author").unwrap();

        let result = facade.propose(
            &actor,
            "change-unavailable",
            "Add report access",
            1,
            report_policy(),
            100,
        );
        assert!(matches!(
            result,
            Err(PolicyGovernanceAdminError::Access(
                PolicyGovernanceAccessError::Unavailable(_)
            ))
        ));
    }

    #[test]
    fn administration_actor_rejects_empty_identity() {
        assert!(matches!(
            PolicyGovernanceActor::new("  "),
            Err(PolicyGovernanceAdminError::InvalidActor)
        ));
    }
}

#[cfg(test)]
mod phase_4_8_security_assurance_tests {
    use super::*;
    use dco_core::{ExecutionMode, SkillManifest};
    use std::collections::{BTreeMap, HashSet};
    use std::sync::{Arc, Barrier, Mutex, RwLock};
    use std::thread;

    #[derive(Default)]
    struct BarrierPolicyChangeStore {
        records: Mutex<BTreeMap<String, PolicyChangeRecord>>,
        read_barrier: Mutex<Option<Arc<Barrier>>>,
    }

    impl BarrierPolicyChangeStore {
        fn synchronize_reads(&self, participants: usize) {
            *self.read_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(participants)));
        }

        fn release_read_barrier(&self) {
            *self.read_barrier.lock().unwrap() = None;
        }
    }

    impl PolicyChangeStore for BarrierPolicyChangeStore {
        fn create(&self, record: PolicyChangeRecord) -> Result<(), PolicyChangeStoreError> {
            let mut records = self.records.lock().unwrap();
            if records.contains_key(&record.proposal_id) {
                return Err(PolicyChangeStoreError::AlreadyExists);
            }
            records.insert(record.proposal_id.clone(), record);
            Ok(())
        }

        fn get(
            &self,
            proposal_id: &str,
        ) -> Result<Option<PolicyChangeRecord>, PolicyChangeStoreError> {
            // Capture the snapshot before synchronizing. Waiting before the
            // read only synchronizes thread arrival; one writer could commit
            // before the other thread actually reads, making the test observe
            // InvalidState instead of exercising the intended CAS conflict.
            let snapshot = self.records.lock().unwrap().get(proposal_id).cloned();
            let barrier = self.read_barrier.lock().unwrap().clone();
            if let Some(barrier) = barrier {
                barrier.wait();
            }
            Ok(snapshot)
        }

        fn list(&self) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
            Ok(self.records.lock().unwrap().values().cloned().collect())
        }

        fn compare_and_swap(
            &self,
            proposal_id: &str,
            expected_revision: u64,
            next: PolicyChangeRecord,
        ) -> Result<(), PolicyChangeStoreError> {
            let mut records = self.records.lock().unwrap();
            let current = records
                .get(proposal_id)
                .ok_or(PolicyChangeStoreError::NotFound)?;
            if current.revision != expected_revision {
                return Err(PolicyChangeStoreError::RevisionConflict);
            }
            records.insert(proposal_id.to_owned(), next);
            Ok(())
        }
    }

    #[derive(Default)]
    struct MutableAuthorizer {
        grants: RwLock<HashSet<(String, PolicyGovernanceAction)>>,
    }

    impl MutableAuthorizer {
        fn grant(&self, principal: &str, action: PolicyGovernanceAction) {
            self.grants
                .write()
                .unwrap()
                .insert((principal.to_owned(), action));
        }

        fn revoke(&self, principal: &str, action: PolicyGovernanceAction) {
            self.grants
                .write()
                .unwrap()
                .remove(&(principal.to_owned(), action));
        }
    }

    impl PolicyGovernanceAuthorizer for MutableAuthorizer {
        fn authorize(
            &self,
            request: &PolicyGovernanceAccessRequest,
        ) -> Result<(), PolicyGovernanceAccessError> {
            if self
                .grants
                .read()
                .unwrap()
                .contains(&(request.principal_id.clone(), request.action))
            {
                Ok(())
            } else {
                Err(PolicyGovernanceAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                })
            }
        }
    }

    fn protected_manifest() -> SkillManifest {
        SkillManifest::new(
            "reports.read",
            "Read report records",
            "1.0.0",
            ExecutionMode::Deterministic,
            vec!["records:read".to_owned()],
        )
    }

    fn proposed_policy() -> IdentityPolicy {
        IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))])
    }

    #[test]
    fn admin_permission_revocation_takes_effect_before_next_operation() {
        let store = Arc::new(BarrierPolicyChangeStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            store.clone(),
            PolicyGovernanceConfig::new(1).unwrap(),
        ));
        let authorizer = Arc::new(MutableAuthorizer::default());
        authorizer.grant("admin:operator", PolicyGovernanceAction::Propose);
        authorizer.grant("admin:operator", PolicyGovernanceAction::Approve);
        let admin = PolicyGovernanceAdmin::new(governance, authorizer.clone());
        let actor = PolicyGovernanceActor::new("admin:operator").unwrap();

        admin
            .propose(
                &actor,
                "revocation-check",
                "Grant report read access",
                1,
                proposed_policy(),
                100,
            )
            .unwrap();

        authorizer.revoke("admin:operator", PolicyGovernanceAction::Approve);
        let result = admin.approve(&actor, "revocation-check", 110);

        assert!(matches!(
            result,
            Err(PolicyGovernanceAdminError::Access(
                PolicyGovernanceAccessError::AccessDenied {
                    action: PolicyGovernanceAction::Approve,
                    ..
                }
            ))
        ));
        let record = store.get("revocation-check").unwrap().unwrap();
        assert_eq!(record.status, PolicyChangeStatus::PendingApproval);
        assert!(record.approvals.is_empty());
        assert_eq!(record.revision, 1);
    }

    #[test]
    fn concurrent_approvals_use_cas_and_never_lose_an_approval_update() {
        let store = Arc::new(BarrierPolicyChangeStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            store.clone(),
            PolicyGovernanceConfig::new(1).unwrap(),
        ));
        governance
            .propose(
                "concurrent-approval",
                "admin:author",
                "Grant report read access",
                1,
                proposed_policy(),
                100,
            )
            .unwrap();
        store.synchronize_reads(2);

        let first_governance = governance.clone();
        let second_governance = governance.clone();
        let first = thread::spawn(move || {
            first_governance.approve("concurrent-approval", "admin:reviewer-a", 110)
        });
        let second = thread::spawn(move || {
            second_governance.approve("concurrent-approval", "admin:reviewer-b", 110)
        });
        let first_result = first.join().unwrap();
        let second_result = second.join().unwrap();
        store.release_read_barrier();

        let mut successes = 0;
        let mut conflicts = 0;
        for result in [first_result, second_result] {
            match result {
                Ok(_) => successes += 1,
                Err(PolicyGovernanceError::ConcurrentModification) => conflicts += 1,
                Err(error) => panic!("unexpected concurrency result: {error:?}"),
            }
        }
        assert_eq!(successes, 1);
        assert_eq!(conflicts, 1);

        let record = store.get("concurrent-approval").unwrap().unwrap();
        assert_eq!(record.status, PolicyChangeStatus::Approved);
        assert_eq!(record.approvals.len(), 1);
        assert_eq!(record.revision, 2);
    }

    #[test]
    fn concurrent_publication_applies_policy_change_exactly_once() {
        let store = Arc::new(BarrierPolicyChangeStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            store.clone(),
            PolicyGovernanceConfig::new(1).unwrap(),
        ));
        governance
            .propose(
                "concurrent-publication",
                "admin:author",
                "Grant report read access",
                1,
                proposed_policy(),
                100,
            )
            .unwrap();
        governance
            .approve("concurrent-publication", "admin:reviewer", 110)
            .unwrap();

        let policy = Arc::new(VersionedIdentityPolicy::new(IdentityPolicy::new(Vec::<(
            String,
            CapabilityGrant,
        )>::new(
        ))));
        store.synchronize_reads(2);

        let first_governance = governance.clone();
        let first_policy = policy.clone();
        let second_governance = governance.clone();
        let second_policy = policy.clone();
        let first = thread::spawn(move || {
            first_governance.publish("concurrent-publication", &first_policy, 120)
        });
        let second = thread::spawn(move || {
            second_governance.publish("concurrent-publication", &second_policy, 120)
        });
        let first_result = first.join().unwrap();
        let second_result = second.join().unwrap();
        store.release_read_barrier();

        let mut successes = 0;
        let mut conflicts = 0;
        for result in [first_result, second_result] {
            match result {
                Ok(_) => successes += 1,
                Err(PolicyGovernanceError::ConcurrentModification) => conflicts += 1,
                Err(error) => panic!("unexpected concurrency result: {error:?}"),
            }
        }
        assert_eq!(successes, 1);
        assert_eq!(conflicts, 1);

        let snapshot = policy.snapshot().unwrap();
        assert_eq!(snapshot.version(), 2);
        assert_eq!(snapshot.last_change_id(), Some("concurrent-publication"));
        let record = store.get("concurrent-publication").unwrap().unwrap();
        assert_eq!(record.status, PolicyChangeStatus::Published);
        assert_eq!(record.published_version, Some(2));
        assert_eq!(record.revision, 4);
    }

    #[test]
    fn proposed_permissions_are_inactive_until_governed_publication() {
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new(Vec::<(
            String,
            CapabilityGrant,
        )>::new()));
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");
        assert!(matches!(
            policy.authorize(&protected_manifest(), &context),
            Err(PolicyError::PrincipalNotGranted { .. })
        ));

        let store = Arc::new(BarrierPolicyChangeStore::default());
        let governance = PolicyGovernance::new(store, PolicyGovernanceConfig::new(1).unwrap());
        governance
            .propose(
                "activation-boundary",
                "admin:author",
                "Grant report read access",
                1,
                proposed_policy(),
                100,
            )
            .unwrap();
        governance
            .approve("activation-boundary", "admin:reviewer", 110)
            .unwrap();

        // Approval alone does not alter the active authorization policy.
        assert!(matches!(
            policy.authorize(&protected_manifest(), &context),
            Err(PolicyError::PrincipalNotGranted { .. })
        ));

        governance
            .publish("activation-boundary", &policy, 120)
            .unwrap();
        assert_eq!(policy.authorize(&protected_manifest(), &context), Ok(()));
    }
}
