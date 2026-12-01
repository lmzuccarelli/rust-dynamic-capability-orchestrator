//! Optional autonomous-agent contract and lifecycle boundary for DCO.
//!
//! Agents are deliberately separate from skills. An agent receives only its
//! own identity-scoped [`AgentContext`]; it does not receive registry, policy,
//! transport, or worker internals. Creation is authorized by a host-supplied
//! [`AgentCreationAuthorizer`] and mediated by [`AgentSupervisor`].

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dco_core::{CancellationToken, DataType, SkillManifest, SkillSchema};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

mod admission;
mod recovery;
mod store;

pub use admission::{
    AgentAdmissionCriteria, AgentAdmissionDecision, AgentAdmissionGate, AgentAdmissionRequest,
    AgentEvaluationMetrics, AgentEvaluationSample, AgentEvaluationSummary,
};
pub use recovery::{
    AgentRecoveryAssessment, AgentRecoveryAuthorizer, AgentRecoveryDecision, AgentRecoveryFinding,
    AgentRecoveryManager, AgentRecoveryStatus, DenyAllAgentRecovery,
};
pub use store::{
    AgentLifecycleRecord, AgentLifecycleStore, AgentLifecycleStoreError,
    InMemoryAgentLifecycleStore, JsonlAgentLifecycleStore,
};

use store::unix_now_ms;

const MAX_AGENT_ID_LEN: usize = 128;

/// Stable identity for one agent instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AgentId(String);

impl AgentId {
    pub fn new(value: impl Into<String>) -> Result<Self, AgentError> {
        let value = value.into();
        if value.trim().is_empty()
            || value.len() > MAX_AGENT_ID_LEN
            || !value.chars().all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.' | ':')
            })
        {
            return Err(AgentError::InvalidAgentId);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for AgentId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Identity of the host operation that owns an agent's lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AgentOwnerId(String);

impl AgentOwnerId {
    pub fn new(value: impl Into<String>) -> Result<Self, AgentError> {
        let value = value.into();
        if value.trim().is_empty()
            || value.len() > MAX_AGENT_ID_LEN
            || !value.chars().all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.' | ':')
            })
        {
            return Err(AgentError::InvalidOwnerId);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for AgentOwnerId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Host-supplied limits for one agent.
///
/// Wall-clock and concurrency limits are enforced by the supervisor. Token,
/// memory, and tool limits are enforced collectively through the agent context;
/// agent implementations and model adapters must account for token and memory
/// use through the provided methods. Hard memory isolation still requires a
/// separate sandbox or process boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AgentBudget {
    /// Wall-clock limit for each initialize, run, and stop operation.
    pub max_wall_clock: Option<Duration>,
    /// Total model-token budget across the agent's lifetime.
    pub max_tokens: Option<u64>,
    /// Total memory budget reported through `AgentContext::try_reserve_memory`.
    pub max_memory_bytes: Option<u64>,
    /// Total capability invocations across the agent's lifetime.
    pub max_tool_invocations: Option<u32>,
    /// Total delegated child tasks across the agent's lifetime.
    pub max_delegations: Option<u32>,
    /// Maximum concurrent run operations. The supervisor enforces this with a
    /// semaphore; values greater than one allow parallel tasks.
    pub max_concurrency: usize,
    /// Maximum delegation depth accepted for this agent. Agents cannot spawn
    /// children in this phase; the limit is enforced at spawn time.
    pub max_delegation_depth: u8,
}

impl Default for AgentBudget {
    fn default() -> Self {
        Self {
            max_wall_clock: None,
            max_tokens: None,
            max_memory_bytes: None,
            max_tool_invocations: None,
            max_delegations: None,
            max_concurrency: 1,
            max_delegation_depth: 0,
        }
    }
}

impl AgentBudget {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_wall_clock(mut self, duration: Duration) -> Self {
        self.max_wall_clock = Some(duration);
        self
    }

    pub fn with_max_tokens(mut self, tokens: u64) -> Self {
        self.max_tokens = Some(tokens);
        self
    }

    pub fn with_max_memory_bytes(mut self, bytes: u64) -> Self {
        self.max_memory_bytes = Some(bytes);
        self
    }

    pub fn with_max_tool_invocations(mut self, invocations: u32) -> Self {
        self.max_tool_invocations = Some(invocations);
        self
    }

    pub fn with_max_delegations(mut self, delegations: u32) -> Self {
        self.max_delegations = Some(delegations);
        self
    }

    pub fn with_max_concurrency(mut self, concurrency: usize) -> Self {
        self.max_concurrency = concurrency;
        self
    }

    pub fn with_max_delegation_depth(mut self, depth: u8) -> Self {
        self.max_delegation_depth = depth;
        self
    }

    pub fn validate(&self) -> Result<(), AgentError> {
        if self.max_concurrency == 0 || self.max_concurrency > u32::MAX as usize {
            return Err(AgentError::InvalidConcurrencyBudget);
        }
        if self.max_wall_clock == Some(Duration::ZERO) {
            return Err(AgentError::InvalidTimeBudget);
        }
        Ok(())
    }
}

/// Lifecycle state of a supervised agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Created,
    Ready,
    Running,
    Stopping,
    Stopped,
    Failed,
}

impl AgentState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }
}

/// Trusted description returned by an [`Agent`] implementation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDescriptor {
    pub id: AgentId,
    pub kind: String,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub input_schema: SkillSchema,
    #[serde(default)]
    pub output_schema: SkillSchema,
}

impl AgentDescriptor {
    pub fn new(
        id: AgentId,
        kind: impl Into<String>,
        name: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            id,
            kind: kind.into(),
            name: name.into(),
            description: description.into(),
            input_schema: SkillSchema::default(),
            output_schema: SkillSchema::default(),
        }
    }

    pub fn with_input_schema(mut self, schema: SkillSchema) -> Self {
        self.input_schema = schema;
        self
    }

    pub fn with_output_schema(mut self, schema: SkillSchema) -> Self {
        self.output_schema = schema;
        self
    }
}

/// Host request to create one agent. The purpose and principal are supplied by
/// the trusted host and are used by creation policy, never by an agent itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSpawnRequest {
    pub id: AgentId,
    pub kind: String,
    pub purpose: String,
    pub principal_id: String,
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub delegation_depth: u8,
    #[serde(default)]
    pub parent_agent_id: Option<AgentId>,
    #[serde(default)]
    pub budget: AgentBudget,
}

impl AgentSpawnRequest {
    pub fn new(
        id: AgentId,
        kind: impl Into<String>,
        purpose: impl Into<String>,
        principal_id: impl Into<String>,
    ) -> Result<Self, AgentError> {
        let kind = kind.into();
        let purpose = purpose.into();
        let principal_id = principal_id.into();
        if kind.trim().is_empty() {
            return Err(AgentError::InvalidAgentKind);
        }
        if purpose.trim().is_empty() {
            return Err(AgentError::InvalidAgentPurpose);
        }
        if principal_id.trim().is_empty() {
            return Err(AgentError::InvalidAgentPrincipal);
        }
        Ok(Self {
            id,
            kind,
            purpose,
            principal_id,
            tenant_id: None,
            metadata: BTreeMap::new(),
            delegation_depth: 0,
            parent_agent_id: None,
            budget: AgentBudget::default(),
        })
    }

    pub fn with_tenant_id(mut self, tenant_id: impl Into<String>) -> Result<Self, AgentError> {
        let tenant_id = tenant_id.into();
        if tenant_id.trim().is_empty() {
            return Err(AgentError::InvalidAgentTenant);
        }
        self.tenant_id = Some(tenant_id);
        Ok(self)
    }

    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn with_budget(mut self, budget: AgentBudget) -> Self {
        self.budget = budget;
        self
    }

    pub fn with_delegation_depth(mut self, depth: u8) -> Self {
        self.delegation_depth = depth;
        self
    }

    pub fn with_parent_agent_id(mut self, parent_agent_id: AgentId) -> Self {
        self.parent_agent_id = Some(parent_agent_id);
        self
    }
}

/// One explicit agent task. The agent may reason about the goal but receives
/// no authority from this value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentTask {
    pub task_id: String,
    pub goal: String,
    pub input: Value,
    /// Stable host-supplied key propagated to side-effecting skill calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

impl AgentTask {
    pub fn new(
        task_id: impl Into<String>,
        goal: impl Into<String>,
        input: Value,
    ) -> Result<Self, AgentError> {
        let task_id = task_id.into();
        let goal = goal.into();
        if task_id.trim().is_empty() {
            return Err(AgentError::InvalidTaskId);
        }
        if goal.trim().is_empty() {
            return Err(AgentError::InvalidTaskGoal);
        }
        Ok(Self {
            task_id,
            goal,
            input,
            idempotency_key: None,
        })
    }

    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// Structured result returned to the host.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutcome {
    pub output: Value,
}

impl AgentOutcome {
    pub fn new(output: Value) -> Self {
        Self { output }
    }
}

/// Explicit request from a parent agent to run one child task.
///
/// The parent chooses a child kind, purpose, task, and requested budget. The
/// host-owned [`AgentDelegationAuthorizer`] decides the approved child budget;
/// the parent cannot grant authority or choose another principal, tenant, or
/// owner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentDelegationRequest {
    pub kind: String,
    pub purpose: String,
    pub task: AgentTask,
    pub requested_budget: AgentBudget,
}

impl AgentDelegationRequest {
    pub fn new(
        kind: impl Into<String>,
        purpose: impl Into<String>,
        task: AgentTask,
        requested_budget: AgentBudget,
    ) -> Result<Self, AgentError> {
        let kind = kind.into();
        let purpose = purpose.into();
        if kind.trim().is_empty() {
            return Err(AgentError::InvalidAgentKind);
        }
        if purpose.trim().is_empty() {
            return Err(AgentError::InvalidAgentPurpose);
        }
        Ok(Self {
            kind,
            purpose,
            task,
            requested_budget,
        })
    }
}

/// Structured result of one delegated child task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentDelegationOutcome {
    pub child_agent_id: AgentId,
    pub outcome: AgentOutcome,
}

/// Parent-side delegation boundary. Implementations must create, run, and
/// clean up exactly one child task and must not expose supervisor internals.
#[async_trait]
pub trait AgentDelegationGateway: Send + Sync {
    async fn delegate(
        &self,
        parent: &AgentContext,
        request: AgentDelegationRequest,
    ) -> Result<AgentDelegationOutcome, AgentError>;
}

/// Host-owned delegation policy. Returning an approved child budget authorizes
/// one child task; any error fails closed.
pub trait AgentDelegationAuthorizer: Send + Sync {
    fn authorize(
        &self,
        parent: &AgentContext,
        request: &AgentDelegationRequest,
    ) -> Result<AgentBudget, AgentError>;
}

/// Default fail-closed delegation policy.
#[derive(Debug, Default, Clone, Copy)]
pub struct DenyAllAgentDelegation;

impl AgentDelegationAuthorizer for DenyAllAgentDelegation {
    fn authorize(
        &self,
        _parent: &AgentContext,
        _request: &AgentDelegationRequest,
    ) -> Result<AgentBudget, AgentError> {
        Err(AgentError::DelegationDenied(
            "no agent delegation authorizer is configured".to_owned(),
        ))
    }
}

/// Orchestrator-owned capability boundary exposed to agents.
///
/// Implementations must derive authorization identity from the supplied
/// [`AgentContext`], never from agent task input or model output. The gateway
/// should route requests through the normal runtime/policy path and return only
/// capability metadata or validated skill output.
#[async_trait]
pub trait AgentCapabilityGateway: Send + Sync {
    async fn discover_skills(
        &self,
        context: &AgentContext,
        query: &str,
        limit: usize,
    ) -> Result<Vec<SkillManifest>, AgentError>;

    async fn invoke_skill(
        &self,
        context: &AgentContext,
        skill_id: &str,
        input: Value,
        idempotency_key: Option<&str>,
    ) -> Result<Value, AgentError>;
}

/// Identity-scoped context created by the supervisor. Fields are private so an
/// agent cannot forge its identity from caller-controlled input.
#[derive(Clone)]
pub struct AgentContext {
    agent_id: AgentId,
    task_id: String,
    execution_id: String,
    principal_id: Option<String>,
    tenant_id: Option<String>,
    cancellation: CancellationToken,
    capability_gateway: Option<Arc<dyn AgentCapabilityGateway>>,
    delegation_gateway: Option<Arc<dyn AgentDelegationGateway>>,
    budget: AgentBudget,
    usage: Arc<AgentUsage>,
    deadline: Option<Instant>,
    delegation_depth: u8,
    parent_agent_id: Option<AgentId>,
    idempotency_key: Option<String>,
}

#[derive(Debug, Default)]
struct AgentUsage {
    tokens: AtomicU64,
    memory_bytes: AtomicU64,
    tool_invocations: AtomicU32,
    delegations: AtomicU32,
}

struct AgentContextInit {
    agent_id: AgentId,
    task_id: String,
    execution_id: String,
    principal_id: Option<String>,
    tenant_id: Option<String>,
    cancellation: CancellationToken,
    capability_gateway: Option<Arc<dyn AgentCapabilityGateway>>,
    delegation_gateway: Option<Arc<dyn AgentDelegationGateway>>,
    budget: AgentBudget,
    usage: Arc<AgentUsage>,
    deadline: Option<Instant>,
    delegation_depth: u8,
    parent_agent_id: Option<AgentId>,
    idempotency_key: Option<String>,
}

impl std::fmt::Debug for AgentContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AgentContext")
            .field("agent_id", &self.agent_id)
            .field("task_id", &self.task_id)
            .field("execution_id", &self.execution_id)
            .field("principal_id", &self.principal_id)
            .field("tenant_id", &self.tenant_id)
            .field(
                "capability_gateway",
                &self.capability_gateway.as_ref().map(|_| "configured"),
            )
            .field("budget", &self.budget)
            .field("deadline", &self.deadline)
            .field("delegation_depth", &self.delegation_depth)
            .field("parent_agent_id", &self.parent_agent_id)
            .field(
                "delegation_gateway",
                &self.delegation_gateway.as_ref().map(|_| "configured"),
            )
            .finish()
    }
}

impl AgentContext {
    fn new(init: AgentContextInit) -> Self {
        Self {
            agent_id: init.agent_id,
            task_id: init.task_id,
            execution_id: init.execution_id,
            principal_id: init.principal_id,
            tenant_id: init.tenant_id,
            cancellation: init.cancellation,
            capability_gateway: init.capability_gateway,
            delegation_gateway: init.delegation_gateway,
            budget: init.budget,
            usage: init.usage,
            deadline: init.deadline,
            delegation_depth: init.delegation_depth,
            parent_agent_id: init.parent_agent_id,
            idempotency_key: init.idempotency_key,
        }
    }

    pub fn agent_id(&self) -> &AgentId {
        &self.agent_id
    }

    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    pub fn principal_id(&self) -> Option<&str> {
        self.principal_id.as_deref()
    }

    pub fn tenant_id(&self) -> Option<&str> {
        self.tenant_id.as_deref()
    }

    pub fn idempotency_key(&self) -> Option<&str> {
        self.idempotency_key.as_deref()
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    pub fn budget(&self) -> &AgentBudget {
        &self.budget
    }

    pub fn delegation_depth(&self) -> u8 {
        self.delegation_depth
    }

    pub fn parent_agent_id(&self) -> Option<&AgentId> {
        self.parent_agent_id.as_ref()
    }

    pub fn delegations(&self) -> u32 {
        self.usage.delegations.load(Ordering::SeqCst)
    }

    pub fn remaining_delegations(&self) -> Option<u32> {
        self.budget
            .max_delegations
            .map(|maximum| maximum.saturating_sub(self.delegations()))
    }

    fn try_begin_delegation(&self) -> Result<(), AgentError> {
        self.usage
            .delegations
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                let next = current.saturating_add(1);
                if self
                    .budget
                    .max_delegations
                    .is_some_and(|maximum| next > maximum)
                {
                    None
                } else {
                    Some(next)
                }
            })
            .map(|_| ())
            .map_err(|_| self.budget_exceeded("delegations"))
    }

    /// Delegate one explicit child task through the host-controlled boundary.
    /// The child inherits the parent's principal and tenant, is bounded by the
    /// parent's delegation depth, and is always cleaned up by the gateway.
    pub async fn delegate(
        &self,
        request: AgentDelegationRequest,
    ) -> Result<AgentDelegationOutcome, AgentError> {
        self.ensure_within_deadline()?;
        let depth = self.delegation_depth.saturating_add(1);
        if depth > self.budget.max_delegation_depth {
            return Err(AgentError::DelegationDepthExceeded {
                depth,
                maximum: self.budget.max_delegation_depth,
            });
        }
        let gateway = self
            .delegation_gateway
            .as_ref()
            .ok_or(AgentError::DelegationUnavailable)?;
        self.try_begin_delegation()?;
        gateway.delegate(self, request).await
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn remaining_time(&self) -> Option<Duration> {
        self.deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    pub fn is_deadline_expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub fn tokens_used(&self) -> u64 {
        self.usage.tokens.load(Ordering::SeqCst)
    }

    pub fn remaining_tokens(&self) -> Option<u64> {
        self.budget
            .max_tokens
            .map(|maximum| maximum.saturating_sub(self.tokens_used()))
    }

    /// Account for model tokens consumed by the agent or its adapter. This is a
    /// cooperative contract; the supervisor cannot observe provider usage.
    pub fn try_consume_tokens(&self, tokens: u64) -> Result<(), AgentError> {
        self.usage
            .tokens
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                let next = current.saturating_add(tokens);
                if self.budget.max_tokens.is_some_and(|maximum| next > maximum) {
                    None
                } else {
                    Some(next)
                }
            })
            .map(|_| ())
            .map_err(|_| self.budget_exceeded("tokens"))
    }

    pub fn memory_reserved(&self) -> u64 {
        self.usage.memory_bytes.load(Ordering::SeqCst)
    }

    pub fn remaining_memory(&self) -> Option<u64> {
        self.budget
            .max_memory_bytes
            .map(|maximum| maximum.saturating_sub(self.memory_reserved()))
    }

    /// Reserve reported memory against the agent budget. Hard in-process memory
    /// isolation requires an external sandbox; this guards cooperative agents.
    pub fn try_reserve_memory(&self, bytes: u64) -> Result<(), AgentError> {
        self.usage
            .memory_bytes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                let next = current.saturating_add(bytes);
                if self
                    .budget
                    .max_memory_bytes
                    .is_some_and(|maximum| next > maximum)
                {
                    None
                } else {
                    Some(next)
                }
            })
            .map(|_| ())
            .map_err(|_| self.budget_exceeded("memory"))
    }

    pub fn release_memory(&self, bytes: u64) {
        let _ = self
            .usage
            .memory_bytes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                Some(current.saturating_sub(bytes))
            });
    }

    pub fn tool_invocations(&self) -> u32 {
        self.usage.tool_invocations.load(Ordering::SeqCst)
    }

    pub fn remaining_tool_invocations(&self) -> Option<u32> {
        self.budget
            .max_tool_invocations
            .map(|maximum| maximum.saturating_sub(self.tool_invocations()))
    }

    fn try_begin_tool_invocation(&self) -> Result<(), AgentError> {
        self.usage
            .tool_invocations
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                let next = current.saturating_add(1);
                if self
                    .budget
                    .max_tool_invocations
                    .is_some_and(|maximum| next > maximum)
                {
                    None
                } else {
                    Some(next)
                }
            })
            .map(|_| ())
            .map_err(|_| self.budget_exceeded("tool invocations"))
    }

    fn ensure_within_deadline(&self) -> Result<(), AgentError> {
        if self.is_deadline_expired() {
            Err(AgentError::DeadlineExceeded {
                agent: self.agent_id.to_string(),
            })
        } else {
            Ok(())
        }
    }

    fn budget_exceeded(&self, resource: &'static str) -> AgentError {
        AgentError::BudgetExceeded {
            agent: self.agent_id.to_string(),
            resource,
        }
    }

    /// Discover registered capabilities through the orchestrator boundary.
    pub async fn discover_skills(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<SkillManifest>, AgentError> {
        self.ensure_within_deadline()?;
        self.capability_gateway()?
            .discover_skills(self, query, limit)
            .await
    }

    /// Request one registered skill invocation. The gateway applies the same
    /// runtime authorization path as any other skill call.
    pub async fn invoke_skill(&self, skill_id: &str, input: Value) -> Result<Value, AgentError> {
        self.invoke_skill_with_idempotency(skill_id, input, None)
            .await
    }

    /// Request one registered skill invocation with an explicit idempotency key.
    /// The key is propagated through `SkillContext` to the same runtime
    /// idempotency and reconciliation contracts used by direct skill calls.
    pub async fn invoke_skill_with_idempotency(
        &self,
        skill_id: &str,
        input: Value,
        idempotency_key: Option<&str>,
    ) -> Result<Value, AgentError> {
        if skill_id.trim().is_empty() {
            return Err(AgentError::InvalidSkillId);
        }
        self.ensure_within_deadline()?;
        self.try_begin_tool_invocation()?;
        let idempotency_key = idempotency_key.or(self.idempotency_key.as_deref());
        self.capability_gateway()?
            .invoke_skill(self, skill_id, input, idempotency_key)
            .await
    }

    fn capability_gateway(&self) -> Result<&Arc<dyn AgentCapabilityGateway>, AgentError> {
        self.capability_gateway
            .as_ref()
            .ok_or(AgentError::CapabilityAccessUnavailable)
    }
}

/// Autonomous agent contract, distinct from [`dco_core::Skill`].
///
/// Implementations receive only an [`AgentContext`] and an [`AgentTask`]. They
/// have no ambient access to the registry, policy store, worker credentials, or
/// scheduling internals.
#[async_trait]
pub trait Agent: Send + Sync {
    fn descriptor(&self) -> AgentDescriptor;

    /// Prepare the agent before it can accept work.
    async fn initialize(&self, _context: &AgentContext) -> Result<(), AgentError> {
        Ok(())
    }

    /// Execute one bounded task.
    async fn run(&self, context: AgentContext, task: AgentTask)
        -> Result<AgentOutcome, AgentError>;

    /// Release resources owned by the agent. Called exactly once by
    /// `AgentSupervisor::shutdown` before the supervisor forgets the agent.
    async fn stop(&self, _context: &AgentContext) -> Result<(), AgentError> {
        Ok(())
    }
}

/// Host-owned factory that maps a validated spawn request to an implementation.
pub trait AgentFactory: Send + Sync {
    fn create(&self, request: &AgentSpawnRequest) -> Result<Arc<dyn Agent>, AgentError>;
}

/// Host-owned creation policy. Implementations must decide from trusted state,
/// not from agent declarations or model output. Returning any error fails closed.
pub trait AgentCreationAuthorizer: Send + Sync {
    fn authorize(
        &self,
        request: &AgentSpawnRequest,
        owner: &AgentOwnerId,
    ) -> Result<(), AgentError>;
}

/// Default fail-closed creation policy.
#[derive(Debug, Default, Clone, Copy)]
pub struct DenyAllAgentCreation;

impl AgentCreationAuthorizer for DenyAllAgentCreation {
    fn authorize(
        &self,
        _request: &AgentSpawnRequest,
        _owner: &AgentOwnerId,
    ) -> Result<(), AgentError> {
        Err(AgentError::CreationDenied(
            "no agent creation authorizer is configured".to_owned(),
        ))
    }
}

/// Snapshot of one agent's lifecycle state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentStatus {
    pub descriptor: AgentDescriptor,
    pub owner: AgentOwnerId,
    pub state: AgentState,
    pub active_tasks: usize,
    pub parent_agent_id: Option<AgentId>,
}

impl AgentStatus {
    pub fn id(&self) -> &AgentId {
        &self.descriptor.id
    }
}

/// Explicit lifecycle handle returned by successful creation.
///
/// Dropping a handle requests cancellation but cannot await agent cleanup.
/// Call [`AgentHandle::shutdown`] (or `AgentSupervisor::shutdown`) for explicit
/// release.
pub struct AgentHandle {
    inner: Arc<SupervisorInner>,
    id: AgentId,
    owner: AgentOwnerId,
    cancellation: CancellationToken,
    released: bool,
}

impl AgentHandle {
    pub fn id(&self) -> &AgentId {
        &self.id
    }

    pub fn owner(&self) -> &AgentOwnerId {
        &self.owner
    }

    /// Request cooperative cancellation of in-flight work.
    pub fn cancel(&self) {
        self.cancellation.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    pub fn status(&self) -> Result<AgentStatus, AgentError> {
        self.supervisor().status(&self.id)
    }

    pub async fn run(&self, task: AgentTask) -> Result<AgentOutcome, AgentError> {
        self.supervisor().run(self, task).await
    }

    pub async fn shutdown(self) -> Result<AgentStatus, AgentError> {
        let supervisor = self.supervisor();
        supervisor.shutdown(self).await
    }

    fn supervisor(&self) -> AgentSupervisor {
        AgentSupervisor {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl std::fmt::Debug for AgentHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AgentHandle")
            .field("id", &self.id)
            .field("owner", &self.owner)
            .finish()
    }
}

impl Drop for AgentHandle {
    fn drop(&mut self) {
        self.cancellation.cancel();
        if !self.released {
            tracing::warn!(
                agent_id = %self.id,
                "agent handle dropped without explicit shutdown; cancellation requested"
            );
        }
    }
}

/// Orchestrator-controlled agent lifecycle manager.
pub struct AgentSupervisor {
    inner: Arc<SupervisorInner>,
}

impl std::fmt::Debug for AgentSupervisor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AgentSupervisor")
            .field("max_agents", &self.inner.max_agents)
            .finish()
    }
}

struct SupervisorInner {
    factory: Arc<dyn AgentFactory>,
    authorizer: Arc<dyn AgentCreationAuthorizer>,
    max_agents: usize,
    context_sequence: AtomicU64,
    delegation_sequence: AtomicU64,
    capability_gateway: OnceLock<Arc<dyn AgentCapabilityGateway>>,
    delegation_authorizer: OnceLock<Arc<dyn AgentDelegationAuthorizer>>,
    lifecycle_store: OnceLock<Arc<dyn AgentLifecycleStore>>,
    agents: Mutex<BTreeMap<AgentId, AgentEntry>>,
}

struct AgentEntry {
    agent: Arc<dyn Agent>,
    descriptor: AgentDescriptor,
    owner: AgentOwnerId,
    principal_id: Option<String>,
    tenant_id: Option<String>,
    cancellation: CancellationToken,
    operation: Arc<tokio::sync::Semaphore>,
    budget: AgentBudget,
    usage: Arc<AgentUsage>,
    delegation_depth: u8,
    parent_agent_id: Option<AgentId>,
    last_task_id: Option<String>,
    last_execution_id: Option<String>,
    last_idempotency_key: Option<String>,
    active_runs: usize,
    state: AgentState,
}

impl AgentSupervisor {
    pub fn new(
        factory: Arc<dyn AgentFactory>,
        authorizer: Arc<dyn AgentCreationAuthorizer>,
        max_agents: usize,
    ) -> Result<Self, AgentError> {
        if max_agents == 0 {
            return Err(AgentError::InvalidCreationLimit);
        }
        Ok(Self {
            inner: Arc::new(SupervisorInner {
                factory,
                authorizer,
                max_agents,
                context_sequence: AtomicU64::new(0),
                delegation_sequence: AtomicU64::new(0),
                capability_gateway: OnceLock::new(),
                delegation_authorizer: OnceLock::new(),
                lifecycle_store: OnceLock::new(),
                agents: Mutex::new(BTreeMap::new()),
            }),
        })
    }

    /// Attach the orchestrator capability gateway. The first gateway wins, so a
    /// host-configured gateway is not replaced by a later default.
    pub fn with_capability_gateway(self, gateway: Arc<dyn AgentCapabilityGateway>) -> Self {
        let _ = self.inner.capability_gateway.set(gateway);
        self
    }

    /// Attach a gateway when none is configured. Returns whether it was stored.
    pub fn set_capability_gateway(&self, gateway: Arc<dyn AgentCapabilityGateway>) -> bool {
        self.inner.capability_gateway.set(gateway).is_ok()
    }

    pub fn has_capability_gateway(&self) -> bool {
        self.inner.capability_gateway.get().is_some()
    }

    /// Attach the host-owned delegation policy. Without one, agents cannot
    /// delegate tasks. The first authorizer wins.
    pub fn with_delegation_authorizer(
        self,
        authorizer: Arc<dyn AgentDelegationAuthorizer>,
    ) -> Self {
        let _ = self.inner.delegation_authorizer.set(authorizer);
        self
    }

    pub fn set_delegation_authorizer(
        &self,
        authorizer: Arc<dyn AgentDelegationAuthorizer>,
    ) -> bool {
        self.inner.delegation_authorizer.set(authorizer).is_ok()
    }

    pub fn has_delegation_authorizer(&self) -> bool {
        self.inner.delegation_authorizer.get().is_some()
    }

    /// Attach a value-free lifecycle store. The first store wins.
    pub fn with_lifecycle_store(self, store: Arc<dyn AgentLifecycleStore>) -> Self {
        let _ = self.inner.lifecycle_store.set(store);
        self
    }

    pub fn has_lifecycle_store(&self) -> bool {
        self.inner.lifecycle_store.get().is_some()
    }

    async fn with_deadline<F, T>(
        &self,
        agent_id: &AgentId,
        deadline: Option<Instant>,
        operation: F,
    ) -> Result<T, AgentError>
    where
        F: Future<Output = Result<T, AgentError>>,
    {
        match deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), operation)
                    .await
                {
                    Ok(result) => result,
                    Err(_) => Err(AgentError::DeadlineExceeded {
                        agent: agent_id.to_string(),
                    }),
                }
            }
            None => operation.await,
        }
    }

    pub fn max_agents(&self) -> usize {
        self.inner.max_agents
    }

    pub fn agent_count(&self) -> Result<usize, AgentError> {
        Ok(self.lock()?.len())
    }

    pub fn list_agents(&self) -> Result<Vec<AgentStatus>, AgentError> {
        Ok(self
            .lock()?
            .values()
            .map(|entry| AgentStatus {
                descriptor: entry.descriptor.clone(),
                owner: entry.owner.clone(),
                state: entry.state,
                active_tasks: entry.active_runs,
                parent_agent_id: entry.parent_agent_id.clone(),
            })
            .collect())
    }

    pub fn status(&self, id: &AgentId) -> Result<AgentStatus, AgentError> {
        let agents = self.lock()?;
        let entry = agents
            .get(id)
            .ok_or_else(|| AgentError::NotFound(id.to_string()))?;
        Ok(AgentStatus {
            descriptor: entry.descriptor.clone(),
            owner: entry.owner.clone(),
            state: entry.state,
            active_tasks: entry.active_runs,
            parent_agent_id: entry.parent_agent_id.clone(),
        })
    }

    /// Authorize, create, initialize and register one agent.
    pub async fn spawn(
        &self,
        request: AgentSpawnRequest,
        owner: AgentOwnerId,
    ) -> Result<AgentHandle, AgentError> {
        self.spawn_inner(request, owner, true).await
    }

    async fn spawn_inner(
        &self,
        request: AgentSpawnRequest,
        owner: AgentOwnerId,
        authorize_creation: bool,
    ) -> Result<AgentHandle, AgentError> {
        request.budget.validate()?;
        if request.delegation_depth > request.budget.max_delegation_depth {
            return Err(AgentError::DelegationDepthExceeded {
                depth: request.delegation_depth,
                maximum: request.budget.max_delegation_depth,
            });
        }
        if authorize_creation {
            self.inner.authorizer.authorize(&request, &owner)?;
        }
        {
            let agents = self.lock()?;
            if agents.contains_key(&request.id) {
                return Err(AgentError::AlreadyExists(request.id.to_string()));
            }
            if agents.len() >= self.inner.max_agents {
                return Err(AgentError::CreationLimitReached(self.inner.max_agents));
            }
        }
        if let Some(store) = self.inner.lifecycle_store.get() {
            if let Some(existing) = store.load(&request.id)? {
                if !existing.state.is_terminal() {
                    return Err(AgentError::RecoveryRequired(request.id.to_string()));
                }
            }
        }
        let agent = self.inner.factory.create(&request)?;
        let descriptor = agent.descriptor();
        if descriptor.id != request.id || descriptor.kind != request.kind {
            return Err(AgentError::DescriptorMismatch(request.id.to_string()));
        }

        let cancellation = CancellationToken::default();
        let budget = request.budget.clone();
        let usage = Arc::new(AgentUsage::default());
        let delegation_depth = request.delegation_depth;
        {
            let mut agents = self.lock()?;
            if agents.contains_key(&request.id) {
                return Err(AgentError::AlreadyExists(request.id.to_string()));
            }
            if agents.len() >= self.inner.max_agents {
                return Err(AgentError::CreationLimitReached(self.inner.max_agents));
            }
            agents.insert(
                request.id.clone(),
                AgentEntry {
                    agent: Arc::clone(&agent),
                    descriptor,
                    owner: owner.clone(),
                    principal_id: Some(request.principal_id.clone()),
                    tenant_id: request.tenant_id.clone(),
                    cancellation: cancellation.clone(),
                    operation: Arc::new(tokio::sync::Semaphore::new(budget.max_concurrency)),
                    budget: budget.clone(),
                    usage: Arc::clone(&usage),
                    delegation_depth,
                    parent_agent_id: request.parent_agent_id.clone(),
                    last_task_id: None,
                    last_execution_id: None,
                    last_idempotency_key: None,
                    active_runs: 0,
                    state: AgentState::Created,
                },
            );
        }

        {
            let mut agents = self.lock()?;
            let entry = agents
                .get(&request.id)
                .ok_or_else(|| AgentError::NotFound(request.id.to_string()))?;
            let record = self.record_for(entry, AgentState::Created, 0);
            if let Err(error) = self.persist_record(record) {
                agents.remove(&request.id);
                return Err(error);
            }
        }

        let context = {
            let agents = self.lock()?;
            let entry = agents
                .get(&request.id)
                .ok_or_else(|| AgentError::NotFound(request.id.to_string()))?;
            self.context_from_entry(entry, "initialize")
        };
        let deadline = context.deadline();
        let initialized = self
            .with_deadline(&request.id, deadline, agent.initialize(&context))
            .await;
        match initialized {
            Ok(()) => {
                let mut agents = self.lock()?;
                let entry = agents
                    .get_mut(&request.id)
                    .ok_or_else(|| AgentError::NotFound(request.id.to_string()))?;
                entry.state = AgentState::Ready;
                let record = self.record_for(entry, AgentState::Ready, 0);
                if let Err(error) = self.persist_record(record) {
                    let failed = self.record_for(entry, AgentState::Failed, 0);
                    let _ = self.persist_record(failed);
                    agents.remove(&request.id);
                    return Err(error);
                }
                Ok(AgentHandle {
                    inner: Arc::clone(&self.inner),
                    id: request.id,
                    owner,
                    cancellation,
                    released: false,
                })
            }
            Err(error) => {
                let stop_context = {
                    let agents = self.lock()?;
                    let entry = agents
                        .get(&request.id)
                        .ok_or_else(|| AgentError::NotFound(request.id.to_string()))?;
                    self.context_from_entry(entry, "stop")
                };
                let stop_deadline = stop_context.deadline();
                let _ = self
                    .with_deadline(&request.id, stop_deadline, agent.stop(&stop_context))
                    .await;
                let mut agents = self.lock()?;
                if let Some(entry) = agents.get(&request.id) {
                    let record = self.record_for(entry, AgentState::Failed, 0);
                    let _ = self.persist_record(record);
                }
                agents.remove(&request.id);
                Err(AgentError::InitializeFailed {
                    agent: request.id.to_string(),
                    message: error.to_string(),
                })
            }
        }
    }

    /// Run one task on a ready agent. Up to the configured concurrency budget
    /// of tasks may run in parallel; a cancelled handle still reaches the agent
    /// implementation.
    pub async fn run(
        &self,
        handle: &AgentHandle,
        task: AgentTask,
    ) -> Result<AgentOutcome, AgentError> {
        let (agent, operation, context, descriptor) = {
            let agents = self.lock()?;
            let entry = agents
                .get(&handle.id)
                .ok_or_else(|| AgentError::NotFound(handle.id.to_string()))?;
            if entry.owner != handle.owner {
                return Err(AgentError::NotOwner {
                    agent: handle.id.to_string(),
                    expected: entry.owner.to_string(),
                    actual: handle.owner.to_string(),
                });
            }
            if !matches!(entry.state, AgentState::Ready | AgentState::Running) {
                return Err(AgentError::InvalidTransition {
                    agent: handle.id.to_string(),
                    state: entry.state,
                    action: "run",
                });
            }
            let descriptor = entry.descriptor.clone();
            if let Err(message) = validate_agent_schema(&descriptor.input_schema, &task.input) {
                return Err(AgentError::InvalidTaskInput {
                    agent: handle.id.to_string(),
                    message,
                });
            }
            let mut context = self.context_from_entry(entry, &task.task_id);
            context.idempotency_key = task.idempotency_key.clone();
            (
                Arc::clone(&entry.agent),
                Arc::clone(&entry.operation),
                context,
                descriptor,
            )
        };

        let _permit = operation
            .acquire()
            .await
            .map_err(|_| AgentError::Operation("agent concurrency gate is closed".to_owned()))?;
        {
            let mut agents = self.lock()?;
            let entry = agents
                .get_mut(&handle.id)
                .ok_or_else(|| AgentError::NotFound(handle.id.to_string()))?;
            if entry.owner != handle.owner {
                return Err(AgentError::NotOwner {
                    agent: handle.id.to_string(),
                    expected: entry.owner.to_string(),
                    actual: handle.owner.to_string(),
                });
            }
            if !matches!(entry.state, AgentState::Ready | AgentState::Running) {
                return Err(AgentError::InvalidTransition {
                    agent: handle.id.to_string(),
                    state: entry.state,
                    action: "run",
                });
            }
            let record = self.record_for_run(
                entry,
                AgentState::Running,
                entry.active_runs.saturating_add(1),
                &task,
                &context,
            );
            self.persist_record(record)?;
            entry.last_task_id = Some(task.task_id.clone());
            entry.last_execution_id = Some(context.execution_id().to_owned());
            entry.last_idempotency_key = task.idempotency_key.clone();
            entry.active_runs = entry.active_runs.saturating_add(1);
            entry.state = AgentState::Running;
        }

        let deadline = context.deadline();
        let result = self
            .with_deadline(&handle.id, deadline, agent.run(context, task))
            .await;
        let result = match result {
            Ok(outcome) => {
                match validate_agent_schema(&descriptor.output_schema, &outcome.output) {
                    Ok(()) => Ok(outcome),
                    Err(message) => Err(AgentError::InvalidOutcome {
                        agent: handle.id.to_string(),
                        message,
                    }),
                }
            }
            Err(error) => Err(error),
        };

        {
            let mut agents = self.lock()?;
            let entry = agents
                .get_mut(&handle.id)
                .ok_or_else(|| AgentError::NotFound(handle.id.to_string()))?;
            entry.active_runs = entry.active_runs.saturating_sub(1);
            match &result {
                Ok(_) => {
                    if entry.active_runs == 0 && entry.state == AgentState::Running {
                        entry.state = AgentState::Ready;
                    }
                }
                Err(_) => {
                    if entry.state == AgentState::Running {
                        entry.state = AgentState::Failed;
                    }
                    entry.cancellation.cancel();
                }
            }
            let state = entry.state;
            let active_tasks = entry.active_runs;
            self.persist_entry(entry, state, active_tasks)?;
        }

        result
    }

    /// Explicitly release the agent and remove it from the supervisor.
    pub async fn shutdown(&self, mut handle: AgentHandle) -> Result<AgentStatus, AgentError> {
        let result = self.shutdown_inner(&mut handle).await;
        handle.released = true;
        result
    }

    async fn shutdown_inner(&self, handle: &mut AgentHandle) -> Result<AgentStatus, AgentError> {
        let (agent, operation, context, descriptor, owner, max_concurrency, parent_agent_id) = {
            let agents = self.lock()?;
            let entry = agents
                .get(&handle.id)
                .ok_or_else(|| AgentError::NotFound(handle.id.to_string()))?;
            if entry.owner != handle.owner {
                return Err(AgentError::NotOwner {
                    agent: handle.id.to_string(),
                    expected: entry.owner.to_string(),
                    actual: handle.owner.to_string(),
                });
            }
            if entry.state == AgentState::Stopped {
                return Err(AgentError::InvalidTransition {
                    agent: handle.id.to_string(),
                    state: entry.state,
                    action: "stop",
                });
            }
            let context = self.context_from_entry(entry, "stop");
            (
                Arc::clone(&entry.agent),
                Arc::clone(&entry.operation),
                context,
                entry.descriptor.clone(),
                entry.owner.clone(),
                entry.budget.max_concurrency,
                entry.parent_agent_id.clone(),
            )
        };

        {
            let mut agents = self.lock()?;
            let entry = agents
                .get_mut(&handle.id)
                .ok_or_else(|| AgentError::NotFound(handle.id.to_string()))?;
            if entry.owner != handle.owner {
                return Err(AgentError::NotOwner {
                    agent: handle.id.to_string(),
                    expected: entry.owner.to_string(),
                    actual: handle.owner.to_string(),
                });
            }
            if entry.state == AgentState::Stopped {
                return Err(AgentError::InvalidTransition {
                    agent: handle.id.to_string(),
                    state: entry.state,
                    action: "stop",
                });
            }
            entry.state = AgentState::Stopping;
            entry.cancellation.cancel();
            let record = self.record_for(entry, AgentState::Stopping, entry.active_runs);
            if let Err(error) = self.persist_record(record) {
                tracing::warn!(
                    agent_id = %handle.id,
                    error = %error,
                    "failed to persist stopping state; cleanup will continue"
                );
            }
        }

        let permits =
            u32::try_from(max_concurrency).map_err(|_| AgentError::InvalidConcurrencyBudget)?;
        let _permits = operation
            .acquire_many(permits)
            .await
            .map_err(|_| AgentError::Operation("agent concurrency gate is closed".to_owned()))?;

        let deadline = context.deadline();
        let stopped = self
            .with_deadline(&handle.id, deadline, agent.stop(&context))
            .await;
        {
            let mut agents = self.lock()?;
            let final_state = if stopped.is_ok() {
                AgentState::Stopped
            } else {
                AgentState::Failed
            };
            if let Some(entry) = agents.get(&handle.id) {
                let record = self.record_for(entry, final_state, 0);
                if let Err(error) = self.persist_record(record) {
                    tracing::warn!(
                        agent_id = %handle.id,
                        error = %error,
                        "failed to persist terminal agent lifecycle state"
                    );
                }
            }
            agents.remove(&handle.id);
        }
        match stopped {
            Ok(()) => Ok(AgentStatus {
                descriptor,
                owner,
                state: AgentState::Stopped,
                active_tasks: 0,
                parent_agent_id,
            }),
            Err(error) => Err(error),
        }
    }

    fn record_for(
        &self,
        entry: &AgentEntry,
        state: AgentState,
        active_tasks: usize,
    ) -> AgentLifecycleRecord {
        AgentLifecycleRecord {
            agent_id: entry.descriptor.id.clone(),
            kind: entry.descriptor.kind.clone(),
            name: entry.descriptor.name.clone(),
            owner: entry.owner.clone(),
            parent_agent_id: entry.parent_agent_id.clone(),
            delegation_depth: entry.delegation_depth,
            state,
            active_tasks,
            last_task_id: entry.last_task_id.clone(),
            last_execution_id: entry.last_execution_id.clone(),
            last_idempotency_key: entry.last_idempotency_key.clone(),
            updated_at_unix_ms: unix_now_ms(),
            recovered_by: None,
        }
    }

    fn record_for_run(
        &self,
        entry: &AgentEntry,
        state: AgentState,
        active_tasks: usize,
        task: &AgentTask,
        context: &AgentContext,
    ) -> AgentLifecycleRecord {
        AgentLifecycleRecord {
            agent_id: entry.descriptor.id.clone(),
            kind: entry.descriptor.kind.clone(),
            name: entry.descriptor.name.clone(),
            owner: entry.owner.clone(),
            parent_agent_id: entry.parent_agent_id.clone(),
            delegation_depth: entry.delegation_depth,
            state,
            active_tasks,
            last_task_id: Some(task.task_id.clone()),
            last_execution_id: Some(context.execution_id().to_owned()),
            last_idempotency_key: task.idempotency_key.clone(),
            updated_at_unix_ms: unix_now_ms(),
            recovered_by: None,
        }
    }

    fn persist_record(&self, record: AgentLifecycleRecord) -> Result<(), AgentError> {
        if let Some(store) = self.inner.lifecycle_store.get() {
            store.save(record)?;
        }
        Ok(())
    }

    fn persist_entry(
        &self,
        entry: &AgentEntry,
        state: AgentState,
        active_tasks: usize,
    ) -> Result<(), AgentError> {
        self.persist_record(self.record_for(entry, state, active_tasks))
    }

    fn context_from_entry(&self, entry: &AgentEntry, label: &str) -> AgentContext {
        let sequence = self.inner.context_sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let deadline = entry
            .budget
            .max_wall_clock
            .map(|duration| Instant::now() + duration);
        AgentContext::new(AgentContextInit {
            agent_id: entry.descriptor.id.clone(),
            task_id: label.to_owned(),
            execution_id: format!("{}:{label}:{sequence}", entry.descriptor.id),
            principal_id: entry.principal_id.clone(),
            tenant_id: entry.tenant_id.clone(),
            cancellation: entry.cancellation.clone(),
            capability_gateway: self.inner.capability_gateway.get().cloned(),
            delegation_gateway: self.inner.delegation_authorizer.get().map(|authorizer| {
                Arc::new(SupervisorDelegationGateway {
                    inner: Arc::clone(&self.inner),
                    authorizer: Arc::clone(authorizer),
                }) as Arc<dyn AgentDelegationGateway>
            }),
            budget: entry.budget.clone(),
            usage: Arc::clone(&entry.usage),
            deadline,
            delegation_depth: entry.delegation_depth,
            parent_agent_id: entry.parent_agent_id.clone(),
            idempotency_key: None,
        })
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, BTreeMap<AgentId, AgentEntry>>, AgentError> {
        self.inner
            .agents
            .lock()
            .map_err(|_| AgentError::LockPoisoned)
    }
}

struct SupervisorDelegationGateway {
    inner: Arc<SupervisorInner>,
    authorizer: Arc<dyn AgentDelegationAuthorizer>,
}

#[async_trait]
impl AgentDelegationGateway for SupervisorDelegationGateway {
    async fn delegate(
        &self,
        parent: &AgentContext,
        request: AgentDelegationRequest,
    ) -> Result<AgentDelegationOutcome, AgentError> {
        request.requested_budget.validate()?;
        let depth = parent.delegation_depth().saturating_add(1);
        if depth > parent.budget().max_delegation_depth {
            return Err(AgentError::DelegationDepthExceeded {
                depth,
                maximum: parent.budget().max_delegation_depth,
            });
        }

        let approved_budget = self.authorizer.authorize(parent, &request)?;
        approved_budget.validate()?;
        if approved_budget.max_delegation_depth < depth {
            return Err(AgentError::DelegationDepthExceeded {
                depth,
                maximum: approved_budget.max_delegation_depth,
            });
        }

        let principal_id = parent
            .principal_id()
            .ok_or(AgentError::DelegationRequiresPrincipal)?
            .to_owned();
        let sequence = self
            .inner
            .delegation_sequence
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        let child_id = AgentId::new(format!("child-{sequence}"))?;
        let owner = AgentOwnerId::new(parent.agent_id().as_str())?;
        let mut spawn_request = AgentSpawnRequest::new(
            child_id.clone(),
            request.kind,
            request.purpose,
            principal_id,
        )?
        .with_budget(approved_budget)
        .with_delegation_depth(depth)
        .with_parent_agent_id(parent.agent_id().clone());
        spawn_request.tenant_id = parent.tenant_id().map(str::to_owned);

        let task = request.task;
        let inner = Arc::clone(&self.inner);
        let parent_cancellation = parent.cancellation_token();
        let child_id_for_log = child_id.clone();
        let delegated = tokio::spawn(async move {
            let supervisor = AgentSupervisor { inner };
            let handle = Arc::new(supervisor.spawn_inner(spawn_request, owner, false).await?);
            let watcher = {
                let handle = Arc::clone(&handle);
                tokio::spawn(async move {
                    parent_cancellation.cancelled().await;
                    handle.cancel();
                })
            };
            let outcome = supervisor.run(&handle, task).await;
            watcher.abort();
            let _ = watcher.await;
            let handle = Arc::try_unwrap(handle).map_err(|_| {
                AgentError::Operation("delegated child handle remained shared".to_owned())
            })?;
            let stopped = supervisor.shutdown(handle).await;
            match outcome {
                Ok(outcome) => stopped.map(|_| outcome),
                Err(error) => {
                    if let Err(stop_error) = stopped {
                        tracing::warn!(
                            child_agent_id = %child_id_for_log,
                            error = %stop_error,
                            "delegated child cleanup failed after run error"
                        );
                    }
                    Err(error)
                }
            }
        })
        .await
        .map_err(|error| {
            AgentError::Operation(format!("delegated child task failed to join: {error}"))
        })?;

        Ok(AgentDelegationOutcome {
            child_agent_id: child_id,
            outcome: delegated?,
        })
    }
}

fn validate_agent_schema(schema: &SkillSchema, value: &Value) -> Result<(), String> {
    if schema.fields.is_empty() {
        return Ok(());
    }
    let object = value
        .as_object()
        .ok_or_else(|| "expected a JSON object".to_owned())?;
    for field in &schema.fields {
        match object.get(&field.name) {
            Some(value) if value_matches_type(value, field.data_type) => {}
            Some(_) => {
                return Err(format!(
                    "field '{}' must be {:?}",
                    field.name, field.data_type
                ));
            }
            None if field.required => {
                return Err(format!("missing required field '{}'", field.name));
            }
            None => {}
        }
    }
    Ok(())
}

fn value_matches_type(value: &Value, expected: DataType) -> bool {
    match expected {
        DataType::Any => true,
        DataType::String => value.is_string(),
        DataType::Number => value.is_number(),
        DataType::Integer => value.as_i64().is_some() || value.as_u64().is_some(),
        DataType::Boolean => value.is_boolean(),
        DataType::Object => value.is_object(),
        DataType::Array => value.is_array(),
    }
}

#[derive(Debug, Error)]
pub enum AgentError {
    #[error("agent ID must be non-empty, at most 128 characters, and use only [A-Za-z0-9._:-]")]
    InvalidAgentId,
    #[error(
        "agent owner ID must be non-empty, at most 128 characters, and use only [A-Za-z0-9._:-]"
    )]
    InvalidOwnerId,
    #[error("agent kind must be non-empty")]
    InvalidAgentKind,
    #[error("agent purpose must be non-empty")]
    InvalidAgentPurpose,
    #[error("agent principal must be non-empty")]
    InvalidAgentPrincipal,
    #[error("agent tenant must be non-empty")]
    InvalidAgentTenant,
    #[error("agent task ID must be non-empty")]
    InvalidTaskId,
    #[error("agent task goal must be non-empty")]
    InvalidTaskGoal,
    #[error("agent creation was denied: {0}")]
    CreationDenied(String),
    #[error("agent creation limit of {0} has been reached")]
    CreationLimitReached(usize),
    #[error("agent creation limit must be greater than zero")]
    InvalidCreationLimit,
    #[error("agent '{0}' already exists")]
    AlreadyExists(String),
    #[error("agent '{0}' was not found")]
    NotFound(String),
    #[error("agent '{agent}' is {state:?} and cannot {action}")]
    InvalidTransition {
        agent: String,
        state: AgentState,
        action: &'static str,
    },
    #[error("agent '{agent}' is owned by '{expected}', not '{actual}'")]
    NotOwner {
        agent: String,
        expected: String,
        actual: String,
    },
    #[error("agent factory returned a descriptor that does not match request '{0}'")]
    DescriptorMismatch(String),
    #[error("agent '{agent}' initialization failed: {message}")]
    InitializeFailed { agent: String, message: String },
    #[error("agent supervisor lock was poisoned")]
    LockPoisoned,
    #[error("agent capability access is not configured")]
    CapabilityAccessUnavailable,
    #[error("agent skill ID must be non-empty")]
    InvalidSkillId,
    #[error("agent '{agent}' capability request failed: {message}")]
    CapabilityRequest { agent: String, message: String },
    #[error("agent '{agent}' exceeded its {resource} budget")]
    BudgetExceeded {
        agent: String,
        resource: &'static str,
    },
    #[error("agent '{agent}' exceeded its wall-clock deadline")]
    DeadlineExceeded { agent: String },
    #[error("agent budget max_concurrency must be greater than zero and fit in u32")]
    InvalidConcurrencyBudget,
    #[error("agent budget max_wall_clock must be greater than zero")]
    InvalidTimeBudget,
    #[error("agent delegation depth {depth} exceeds configured maximum {maximum}")]
    DelegationDepthExceeded { depth: u8, maximum: u8 },
    #[error("agent delegation is not configured")]
    DelegationUnavailable,
    #[error("agent delegation was denied: {0}")]
    DelegationDenied(String),
    #[error("agent delegation requires a trusted principal identity")]
    DelegationRequiresPrincipal,
    #[error("agent '{agent}' task input is invalid: {message}")]
    InvalidTaskInput { agent: String, message: String },
    #[error("agent '{agent}' outcome is invalid: {message}")]
    InvalidOutcome { agent: String, message: String },
    #[error(transparent)]
    LifecycleStore(#[from] AgentLifecycleStoreError),
    #[error("agent '{0}' has persisted non-terminal state; inspect and recover it first")]
    RecoveryRequired(String),
    #[error("agent '{0}' is already terminal; recovery is not required")]
    RecoveryNotRequired(String),
    #[error("agent recovery was denied: {0}")]
    RecoveryDenied(String),
    #[error("agent operation failed: {0}")]
    Operation(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::{Barrier, Notify};

    use dco_core::ExecutionMode;
    use serde_json::json;

    #[derive(Default)]
    struct Probe {
        created: AtomicUsize,
        initialized: AtomicUsize,
        stopped: AtomicUsize,
        runs: Mutex<Vec<RunRecord>>,
        init_failure: Mutex<Option<String>>,
        run_failure: Mutex<Option<String>>,
        stop_failure: Mutex<Option<String>>,
        init_token: Mutex<Option<CancellationToken>>,
        run_started: Option<Arc<Notify>>,
        run_gate: Option<Arc<Notify>>,
        stop_started: Option<Arc<Notify>>,
        stop_gate: Option<Arc<Notify>>,
    }

    #[derive(Default)]
    struct GatewayProbe {
        discoveries: Mutex<Vec<DiscoveryRecord>>,
        invocations: Mutex<Vec<InvocationRecord>>,
    }

    #[derive(Debug)]
    struct DiscoveryRecord {
        agent_id: String,
        query: String,
        principal_id: Option<String>,
        tenant_id: Option<String>,
    }

    #[derive(Debug)]
    struct InvocationRecord {
        agent_id: String,
        skill_id: String,
        principal_id: Option<String>,
        tenant_id: Option<String>,
        idempotency_key: Option<String>,
    }

    struct MockGateway {
        manifest: SkillManifest,
        probe: Arc<GatewayProbe>,
    }

    #[async_trait]
    impl AgentCapabilityGateway for MockGateway {
        async fn discover_skills(
            &self,
            context: &AgentContext,
            query: &str,
            limit: usize,
        ) -> Result<Vec<SkillManifest>, AgentError> {
            assert!(limit > 0);
            self.probe
                .discoveries
                .lock()
                .unwrap()
                .push(DiscoveryRecord {
                    agent_id: context.agent_id().to_string(),
                    query: query.to_owned(),
                    principal_id: context.principal_id().map(str::to_owned),
                    tenant_id: context.tenant_id().map(str::to_owned),
                });
            Ok(vec![self.manifest.clone()])
        }

        async fn invoke_skill(
            &self,
            context: &AgentContext,
            skill_id: &str,
            input: Value,
            idempotency_key: Option<&str>,
        ) -> Result<Value, AgentError> {
            self.probe
                .invocations
                .lock()
                .unwrap()
                .push(InvocationRecord {
                    agent_id: context.agent_id().to_string(),
                    skill_id: skill_id.to_owned(),
                    principal_id: context.principal_id().map(str::to_owned),
                    tenant_id: context.tenant_id().map(str::to_owned),
                    idempotency_key: idempotency_key.map(str::to_owned),
                });
            Ok(json!({
                "agent": context.agent_id().to_string(),
                "skill": skill_id,
                "input": input,
                "idempotency_key": idempotency_key,
            }))
        }
    }

    struct GatewayAgent {
        descriptor: AgentDescriptor,
    }

    #[async_trait]
    impl Agent for GatewayAgent {
        fn descriptor(&self) -> AgentDescriptor {
            self.descriptor.clone()
        }

        async fn run(
            &self,
            context: AgentContext,
            task: AgentTask,
        ) -> Result<AgentOutcome, AgentError> {
            let manifests = context.discover_skills("test", 5).await?;
            let value = context.invoke_skill("test.skill", task.input).await?;
            Ok(AgentOutcome::new(json!({
                "manifest_count": manifests.len(),
                "skill_output": value,
            })))
        }
    }

    struct GatewayFactory;

    impl AgentFactory for GatewayFactory {
        fn create(&self, request: &AgentSpawnRequest) -> Result<Arc<dyn Agent>, AgentError> {
            Ok(Arc::new(GatewayAgent {
                descriptor: AgentDescriptor::new(
                    request.id.clone(),
                    request.kind.clone(),
                    "gateway-agent",
                    "requests capabilities through its context",
                ),
            }))
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum BudgetAgentKind {
        Inspect,
        Tokens,
        Memory,
        Sleep,
        Tools,
        Concurrency,
    }

    struct BudgetAgent {
        descriptor: AgentDescriptor,
        kind: BudgetAgentKind,
        started: Option<Arc<Barrier>>,
        release: Option<Arc<Barrier>>,
        active: Option<Arc<AtomicUsize>>,
    }

    #[async_trait]
    impl Agent for BudgetAgent {
        fn descriptor(&self) -> AgentDescriptor {
            self.descriptor.clone()
        }

        async fn run(
            &self,
            context: AgentContext,
            _task: AgentTask,
        ) -> Result<AgentOutcome, AgentError> {
            match self.kind {
                BudgetAgentKind::Inspect => {
                    let budget = context.budget().clone();
                    context.try_consume_tokens(3)?;
                    context.try_reserve_memory(4)?;
                    context.release_memory(1);
                    Ok(AgentOutcome::new(json!({
                        "max_tokens": budget.max_tokens,
                        "tokens_used": context.tokens_used(),
                        "remaining_tokens": context.remaining_tokens(),
                        "memory_reserved": context.memory_reserved(),
                        "tool_invocations": context.tool_invocations(),
                        "delegation_depth": context.delegation_depth(),
                        "max_concurrency": budget.max_concurrency,
                        "has_deadline": context.deadline().is_some(),
                    })))
                }
                BudgetAgentKind::Tokens => {
                    context.try_consume_tokens(6)?;
                    context.try_consume_tokens(6)?;
                    Ok(AgentOutcome::new(json!({ "unexpected": true })))
                }
                BudgetAgentKind::Memory => {
                    context.try_reserve_memory(6)?;
                    context.try_reserve_memory(6)?;
                    Ok(AgentOutcome::new(json!({ "unexpected": true })))
                }
                BudgetAgentKind::Sleep => {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(AgentOutcome::new(json!({ "unexpected": true })))
                }
                BudgetAgentKind::Tools => {
                    let first = context
                        .invoke_skill("test.skill", json!({ "n": 1 }))
                        .await?;
                    let second = context
                        .invoke_skill("test.skill", json!({ "n": 2 }))
                        .await?;
                    Ok(AgentOutcome::new(json!({
                        "first": first,
                        "second": second,
                    })))
                }
                BudgetAgentKind::Concurrency => {
                    let active = self.active.as_ref().expect("active counter");
                    let started = self.started.as_ref().expect("started barrier");
                    let release = self.release.as_ref().expect("release barrier");
                    active.fetch_add(1, Ordering::SeqCst);
                    started.wait().await;
                    release.wait().await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(AgentOutcome::new(json!({ "completed": true })))
                }
            }
        }
    }

    struct BudgetFactory {
        kind: BudgetAgentKind,
        started: Option<Arc<Barrier>>,
        release: Option<Arc<Barrier>>,
        active: Option<Arc<AtomicUsize>>,
    }

    impl AgentFactory for BudgetFactory {
        fn create(&self, request: &AgentSpawnRequest) -> Result<Arc<dyn Agent>, AgentError> {
            Ok(Arc::new(BudgetAgent {
                descriptor: AgentDescriptor::new(
                    request.id.clone(),
                    request.kind.clone(),
                    "budget-agent",
                    "exercises agent budgets",
                ),
                kind: self.kind,
                started: self.started.clone(),
                release: self.release.clone(),
                active: self.active.clone(),
            }))
        }
    }

    struct ChildAgent {
        descriptor: AgentDescriptor,
    }

    #[async_trait]
    impl Agent for ChildAgent {
        fn descriptor(&self) -> AgentDescriptor {
            self.descriptor.clone()
        }

        async fn run(
            &self,
            context: AgentContext,
            task: AgentTask,
        ) -> Result<AgentOutcome, AgentError> {
            Ok(AgentOutcome::new(json!({
                "input": task.input,
                "parent_agent_id": context.parent_agent_id().map(|id| id.to_string()),
                "delegation_depth": context.delegation_depth(),
                "principal_id": context.principal_id(),
                "max_tokens": context.budget().max_tokens,
            })))
        }
    }

    struct DelegatingAgent {
        descriptor: AgentDescriptor,
        child_kind: String,
        delegations: usize,
        concurrent: bool,
        requested_budget: AgentBudget,
    }

    impl DelegatingAgent {
        async fn delegate_one(
            &self,
            context: &AgentContext,
            index: usize,
        ) -> Result<AgentDelegationOutcome, AgentError> {
            let request = AgentDelegationRequest::new(
                self.child_kind.clone(),
                "delegate one bounded task",
                AgentTask::new(
                    format!("child-task-{index}"),
                    "child goal",
                    json!({ "value": index }),
                )?,
                self.requested_budget.clone(),
            )?;
            context.delegate(request).await
        }
    }

    #[async_trait]
    impl Agent for DelegatingAgent {
        fn descriptor(&self) -> AgentDescriptor {
            self.descriptor.clone()
        }

        async fn run(
            &self,
            context: AgentContext,
            _task: AgentTask,
        ) -> Result<AgentOutcome, AgentError> {
            let mut children = Vec::new();
            if self.concurrent && self.delegations == 2 {
                let (first, second) = tokio::join!(
                    self.delegate_one(&context, 0),
                    self.delegate_one(&context, 1)
                );
                for delegated in [first?, second?] {
                    children.push(json!({
                        "child_agent_id": delegated.child_agent_id.to_string(),
                        "output": delegated.outcome.output,
                    }));
                }
            } else {
                for index in 0..self.delegations {
                    let delegated = self.delegate_one(&context, index).await?;
                    children.push(json!({
                        "child_agent_id": delegated.child_agent_id.to_string(),
                        "output": delegated.outcome.output,
                    }));
                }
            }
            Ok(AgentOutcome::new(json!({ "children": children })))
        }
    }

    struct DelegationFactory {
        child_kind: String,
        delegations: usize,
        concurrent: bool,
        requested_budget: AgentBudget,
    }

    impl AgentFactory for DelegationFactory {
        fn create(&self, request: &AgentSpawnRequest) -> Result<Arc<dyn Agent>, AgentError> {
            if request.kind == "child" {
                return Ok(Arc::new(ChildAgent {
                    descriptor: AgentDescriptor::new(
                        request.id.clone(),
                        request.kind.clone(),
                        "child-agent",
                        "returns structured delegated output",
                    ),
                }));
            }
            Ok(Arc::new(DelegatingAgent {
                descriptor: AgentDescriptor::new(
                    request.id.clone(),
                    request.kind.clone(),
                    "delegating-agent",
                    "delegates bounded child tasks",
                ),
                child_kind: self.child_kind.clone(),
                delegations: self.delegations,
                concurrent: self.concurrent,
                requested_budget: self.requested_budget.clone(),
            }))
        }
    }

    struct AllowDelegation {
        child_budget: AgentBudget,
    }

    impl AgentDelegationAuthorizer for AllowDelegation {
        fn authorize(
            &self,
            _parent: &AgentContext,
            _request: &AgentDelegationRequest,
        ) -> Result<AgentBudget, AgentError> {
            Ok(self.child_budget.clone())
        }
    }

    struct DenyDelegation;

    impl AgentDelegationAuthorizer for DenyDelegation {
        fn authorize(
            &self,
            _parent: &AgentContext,
            _request: &AgentDelegationRequest,
        ) -> Result<AgentBudget, AgentError> {
            Err(AgentError::DelegationDenied("test denial".to_owned()))
        }
    }

    struct TypedAgent {
        descriptor: AgentDescriptor,
    }

    #[async_trait]
    impl Agent for TypedAgent {
        fn descriptor(&self) -> AgentDescriptor {
            self.descriptor.clone()
        }

        async fn run(
            &self,
            _context: AgentContext,
            task: AgentTask,
        ) -> Result<AgentOutcome, AgentError> {
            if task.goal == "invalid-output" {
                return Ok(AgentOutcome::new(json!({ "answer": 42 })));
            }
            Ok(AgentOutcome::new(json!({
                "answer": task.input["query"],
            })))
        }
    }

    struct TypedFactory;

    impl AgentFactory for TypedFactory {
        fn create(&self, request: &AgentSpawnRequest) -> Result<Arc<dyn Agent>, AgentError> {
            Ok(Arc::new(TypedAgent {
                descriptor: AgentDescriptor::new(
                    request.id.clone(),
                    request.kind.clone(),
                    "typed-agent",
                    "validates typed input and output",
                )
                .with_input_schema(SkillSchema::new(vec![dco_core::FieldSchema::new(
                    "query",
                    DataType::String,
                    true,
                )]))
                .with_output_schema(SkillSchema::new(vec![
                    dco_core::FieldSchema::new("answer", DataType::String, true),
                ])),
            }))
        }
    }

    #[derive(Debug)]
    struct RunRecord {
        agent_id: String,
        task_id: String,
        execution_id: String,
        principal_id: Option<String>,
        tenant_id: Option<String>,
    }

    struct TestAgent {
        descriptor: AgentDescriptor,
        probe: Arc<Probe>,
    }

    #[async_trait]
    impl Agent for TestAgent {
        fn descriptor(&self) -> AgentDescriptor {
            self.descriptor.clone()
        }

        async fn initialize(&self, context: &AgentContext) -> Result<(), AgentError> {
            self.probe.initialized.fetch_add(1, Ordering::SeqCst);
            *self.probe.init_token.lock().unwrap() = Some(context.cancellation_token());
            if let Some(message) = self.probe.init_failure.lock().unwrap().clone() {
                return Err(AgentError::Operation(message));
            }
            Ok(())
        }

        async fn run(
            &self,
            context: AgentContext,
            task: AgentTask,
        ) -> Result<AgentOutcome, AgentError> {
            self.probe.runs.lock().unwrap().push(RunRecord {
                agent_id: context.agent_id().to_string(),
                task_id: context.task_id().to_owned(),
                execution_id: context.execution_id().to_owned(),
                principal_id: context.principal_id().map(str::to_owned),
                tenant_id: context.tenant_id().map(str::to_owned),
            });
            if let Some(started) = &self.probe.run_started {
                started.notify_one();
            }
            if let Some(gate) = &self.probe.run_gate {
                gate.notified().await;
            }
            if let Some(message) = self.probe.run_failure.lock().unwrap().clone() {
                return Err(AgentError::Operation(message));
            }
            Ok(AgentOutcome::new(json!({
                "goal": task.goal,
                "input": task.input,
            })))
        }

        async fn stop(&self, _context: &AgentContext) -> Result<(), AgentError> {
            self.probe.stopped.fetch_add(1, Ordering::SeqCst);
            if let Some(started) = &self.probe.stop_started {
                started.notify_one();
            }
            if let Some(gate) = &self.probe.stop_gate {
                gate.notified().await;
            }
            if let Some(message) = self.probe.stop_failure.lock().unwrap().clone() {
                return Err(AgentError::Operation(message));
            }
            Ok(())
        }
    }

    struct TestFactory {
        probe: Arc<Probe>,
        descriptor_mismatch: bool,
    }

    impl AgentFactory for TestFactory {
        fn create(&self, request: &AgentSpawnRequest) -> Result<Arc<dyn Agent>, AgentError> {
            self.probe.created.fetch_add(1, Ordering::SeqCst);
            let id = if self.descriptor_mismatch {
                AgentId::new("mismatched")?
            } else {
                request.id.clone()
            };
            Ok(Arc::new(TestAgent {
                descriptor: AgentDescriptor::new(
                    id,
                    request.kind.clone(),
                    "test-agent",
                    "test agent",
                ),
                probe: Arc::clone(&self.probe),
            }))
        }
    }

    struct AllowAll;

    impl AgentCreationAuthorizer for AllowAll {
        fn authorize(
            &self,
            _request: &AgentSpawnRequest,
            _owner: &AgentOwnerId,
        ) -> Result<(), AgentError> {
            Ok(())
        }
    }

    fn probe() -> Arc<Probe> {
        Arc::new(Probe::default())
    }

    fn supervisor(probe: Arc<Probe>, max_agents: usize) -> AgentSupervisor {
        AgentSupervisor::new(
            Arc::new(TestFactory {
                probe,
                descriptor_mismatch: false,
            }),
            Arc::new(AllowAll),
            max_agents,
        )
        .unwrap()
    }

    fn mock_gateway(probe: Arc<GatewayProbe>) -> Arc<MockGateway> {
        Arc::new(MockGateway {
            manifest: SkillManifest::new(
                "test.skill",
                "test capability",
                "1.0.0",
                ExecutionMode::Deterministic,
                Vec::new(),
            ),
            probe,
        })
    }

    fn gateway_supervisor(
        gateway: Option<Arc<dyn AgentCapabilityGateway>>,
        max_agents: usize,
    ) -> AgentSupervisor {
        let supervisor =
            AgentSupervisor::new(Arc::new(GatewayFactory), Arc::new(AllowAll), max_agents).unwrap();
        match gateway {
            Some(gateway) => supervisor.with_capability_gateway(gateway),
            None => supervisor,
        }
    }

    fn budget_supervisor(kind: BudgetAgentKind, max_agents: usize) -> AgentSupervisor {
        AgentSupervisor::new(
            Arc::new(BudgetFactory {
                kind,
                started: None,
                release: None,
                active: None,
            }),
            Arc::new(AllowAll),
            max_agents,
        )
        .unwrap()
    }

    fn delegation_supervisor(
        delegations: usize,
        concurrent: bool,
        requested_budget: AgentBudget,
        authorizer: Option<Arc<dyn AgentDelegationAuthorizer>>,
        max_agents: usize,
    ) -> AgentSupervisor {
        let supervisor = AgentSupervisor::new(
            Arc::new(DelegationFactory {
                child_kind: "child".to_owned(),
                delegations,
                concurrent,
                requested_budget,
            }),
            Arc::new(AllowAll),
            max_agents,
        )
        .unwrap();
        match authorizer {
            Some(authorizer) => supervisor.with_delegation_authorizer(authorizer),
            None => supervisor,
        }
    }

    fn request(id: &str) -> AgentSpawnRequest {
        AgentSpawnRequest::new(
            AgentId::new(id).unwrap(),
            "test",
            "exercise agent lifecycle",
            "service:test",
        )
        .unwrap()
    }

    fn owner(id: &str) -> AgentOwnerId {
        AgentOwnerId::new(id).unwrap()
    }

    fn task(id: &str) -> AgentTask {
        AgentTask::new(id, "do bounded work", json!({ "value": 7 })).unwrap()
    }

    #[tokio::test]
    async fn spawn_initializes_and_reports_ready() {
        let probe = probe();
        let supervisor = supervisor(Arc::clone(&probe), 2);
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();

        assert_eq!(probe.created.load(Ordering::SeqCst), 1);
        assert_eq!(probe.initialized.load(Ordering::SeqCst), 1);
        assert_eq!(handle.id().as_str(), "agent-a");
        assert_eq!(handle.owner().as_str(), "host-a");
        assert_eq!(handle.status().unwrap().state, AgentState::Ready);
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn denied_creation_never_calls_the_factory_or_registers() {
        let probe = probe();
        let supervisor = AgentSupervisor::new(
            Arc::new(TestFactory {
                probe: Arc::clone(&probe),
                descriptor_mismatch: false,
            }),
            Arc::new(DenyAllAgentCreation),
            1,
        )
        .unwrap();

        let error = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::CreationDenied(_)));
        assert_eq!(probe.created.load(Ordering::SeqCst), 0);
        assert_eq!(supervisor.agent_count().unwrap(), 0);
    }

    #[tokio::test]
    async fn creation_limit_is_enforced_and_released_by_shutdown() {
        let probe = probe();
        let supervisor = supervisor(Arc::clone(&probe), 1);
        let first = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();

        let error = supervisor
            .spawn(request("agent-b"), owner("host-a"))
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::CreationLimitReached(1)));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        assert_eq!(probe.created.load(Ordering::SeqCst), 1);

        first.shutdown().await.unwrap();
        let second = supervisor
            .spawn(request("agent-b"), owner("host-a"))
            .await
            .unwrap();
        assert_eq!(second.status().unwrap().state, AgentState::Ready);
        second.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn duplicate_agent_id_is_rejected() {
        let probe = probe();
        let supervisor = supervisor(probe.clone(), 3);
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();

        let error = supervisor
            .spawn(request("agent-a"), owner("host-b"))
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::AlreadyExists(_)));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        assert_eq!(probe.created.load(Ordering::SeqCst), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn run_returns_structured_output_and_isolated_context() {
        let probe = probe();
        let supervisor = supervisor(Arc::clone(&probe), 2);
        let first = supervisor
            .spawn(
                request("agent-a").with_tenant_id("tenant-a").unwrap(),
                owner("host-a"),
            )
            .await
            .unwrap();
        let second = supervisor
            .spawn(request("agent-b"), owner("host-a"))
            .await
            .unwrap();

        let first_outcome = first.run(task("task-1")).await.unwrap();
        let second_outcome = second.run(task("task-1")).await.unwrap();
        assert_eq!(first_outcome.output["goal"], "do bounded work");
        assert_eq!(second_outcome.output["input"]["value"], 7);
        assert_eq!(first.status().unwrap().state, AgentState::Ready);

        {
            let records = probe.runs.lock().unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].agent_id, "agent-a");
            assert_eq!(records[1].agent_id, "agent-b");
            assert_eq!(records[0].task_id, "task-1");
            assert_eq!(records[0].principal_id.as_deref(), Some("service:test"));
            assert_eq!(records[0].tenant_id.as_deref(), Some("tenant-a"));
            assert_eq!(records[1].tenant_id, None);
            assert!(records[0].execution_id.contains("agent-a"));
            assert!(records[1].execution_id.contains("agent-b"));
            assert_ne!(records[0].execution_id, records[1].execution_id);
        }

        first.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn run_failure_moves_agent_to_failed_and_blocks_further_runs() {
        let probe = probe();
        *probe.run_failure.lock().unwrap() = Some("deliberate failure".to_owned());
        let supervisor = supervisor(Arc::clone(&probe), 1);
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(error.to_string().contains("deliberate failure"));
        assert_eq!(handle.status().unwrap().state, AgentState::Failed);

        let error = handle.run(task("task-2")).await.unwrap_err();
        assert!(matches!(
            error,
            AgentError::InvalidTransition {
                action: "run",
                state: AgentState::Failed,
                ..
            }
        ));
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn initialize_failure_releases_the_creation_slot() {
        let probe = probe();
        *probe.init_failure.lock().unwrap() = Some("cannot initialize".to_owned());
        let supervisor = supervisor(Arc::clone(&probe), 1);

        let error = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::InitializeFailed { .. }));
        assert_eq!(supervisor.agent_count().unwrap(), 0);
        assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);

        *probe.init_failure.lock().unwrap() = None;
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn descriptor_mismatch_is_rejected_and_releases_the_slot() {
        let probe = probe();
        let supervisor = AgentSupervisor::new(
            Arc::new(TestFactory {
                probe: Arc::clone(&probe),
                descriptor_mismatch: true,
            }),
            Arc::new(AllowAll),
            1,
        )
        .unwrap();

        let error = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::DescriptorMismatch(_)));
        assert_eq!(supervisor.agent_count().unwrap(), 0);
    }

    #[tokio::test]
    async fn shutdown_requires_the_lifecycle_owner() {
        let probe = probe();
        let supervisor = supervisor(Arc::clone(&probe), 1);
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        let fake = AgentHandle {
            inner: Arc::clone(&handle.inner),
            id: handle.id().clone(),
            owner: owner("host-b"),
            cancellation: handle.cancellation.clone(),
            released: false,
        };

        let error = supervisor.shutdown(fake).await.unwrap_err();
        assert!(matches!(error, AgentError::NotOwner { .. }));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_calls_stop_and_removes_the_agent() {
        let probe = probe();
        let supervisor = supervisor(Arc::clone(&probe), 1);
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        let id = handle.id().clone();

        let status = handle.shutdown().await.unwrap();
        assert_eq!(status.state, AgentState::Stopped);
        assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);
        assert_eq!(supervisor.agent_count().unwrap(), 0);
        assert!(matches!(
            supervisor.status(&id).unwrap_err(),
            AgentError::NotFound(_)
        ));
    }

    #[tokio::test]
    async fn dropping_a_handle_requests_cancellation() {
        let probe = probe();
        let supervisor = supervisor(Arc::clone(&probe), 1);
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        let token = probe
            .init_token
            .lock()
            .unwrap()
            .clone()
            .expect("initialize context token");
        assert!(!token.is_cancelled());
        drop(handle);
        assert!(token.is_cancelled());
        assert_eq!(supervisor.agent_count().unwrap(), 1);
    }

    #[tokio::test]
    async fn stopping_state_is_visible_while_stop_is_in_flight() {
        let probe = Arc::new(Probe {
            run_started: Some(Arc::new(Notify::new())),
            run_gate: Some(Arc::new(Notify::new())),
            stop_started: Some(Arc::new(Notify::new())),
            stop_gate: Some(Arc::new(Notify::new())),
            ..Probe::default()
        });
        let supervisor = Arc::new(supervisor(Arc::clone(&probe), 1));
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        let id = handle.id().clone();

        let run = tokio::spawn({
            let supervisor = Arc::clone(&supervisor);
            async move {
                let outcome = supervisor.run(&handle, task("task-1")).await;
                (outcome, handle)
            }
        });
        probe.run_started.as_ref().unwrap().notified().await;
        assert_eq!(supervisor.status(&id).unwrap().state, AgentState::Running);
        probe.run_gate.as_ref().unwrap().notify_one();
        let (outcome, handle) = run.await.unwrap();
        assert!(outcome.is_ok());
        assert_eq!(supervisor.status(&id).unwrap().state, AgentState::Ready);

        let shutdown = tokio::spawn({
            let supervisor = Arc::clone(&supervisor);
            async move { supervisor.shutdown(handle).await }
        });
        probe.stop_started.as_ref().unwrap().notified().await;
        assert_eq!(supervisor.status(&id).unwrap().state, AgentState::Stopping);
        probe.stop_gate.as_ref().unwrap().notify_one();
        let status = shutdown.await.unwrap().unwrap();
        assert_eq!(status.state, AgentState::Stopped);
    }

    #[tokio::test]
    async fn list_agents_returns_lifecycle_snapshots() {
        let probe = probe();
        let supervisor = supervisor(probe, 2);
        let first = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        let second = supervisor
            .spawn(request("agent-b"), owner("host-b"))
            .await
            .unwrap();

        let agents = supervisor.list_agents().unwrap();
        assert_eq!(agents.len(), 2);
        assert_eq!(agents[0].id().as_str(), "agent-a");
        assert_eq!(agents[0].owner.as_str(), "host-a");
        assert_eq!(agents[0].state, AgentState::Ready);
        assert_eq!(agents[1].id().as_str(), "agent-b");
        assert_eq!(agents[1].owner.as_str(), "host-b");

        first.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
        assert!(supervisor.list_agents().unwrap().is_empty());
    }

    #[test]
    fn invalid_inputs_are_rejected() {
        assert!(AgentId::new("").is_err());
        assert!(AgentId::new("contains space").is_err());
        assert!(AgentId::new("a".repeat(129)).is_err());
        assert!(AgentOwnerId::new("").is_err());
        assert!(AgentSpawnRequest::new(
            AgentId::new("agent-a").unwrap(),
            "",
            "purpose",
            "principal"
        )
        .is_err());
        assert!(
            AgentSpawnRequest::new(AgentId::new("agent-a").unwrap(), "kind", "", "principal")
                .is_err()
        );
        assert!(
            AgentSpawnRequest::new(AgentId::new("agent-a").unwrap(), "kind", "purpose", "")
                .is_err()
        );
        assert!(request("agent-a").with_tenant_id("").is_err());
        assert!(AgentTask::new("", "goal", json!({})).is_err());
        assert!(AgentTask::new("task", "", json!({})).is_err());

        let probe = probe();
        assert!(matches!(
            AgentSupervisor::new(
                Arc::new(TestFactory {
                    probe,
                    descriptor_mismatch: false,
                }),
                Arc::new(AllowAll),
                0,
            )
            .unwrap_err(),
            AgentError::InvalidCreationLimit
        ));
    }

    #[test]
    fn agent_state_terminal_classification_is_explicit() {
        assert!(!AgentState::Created.is_terminal());
        assert!(!AgentState::Ready.is_terminal());
        assert!(!AgentState::Running.is_terminal());
        assert!(!AgentState::Stopping.is_terminal());
        assert!(AgentState::Stopped.is_terminal());
        assert!(AgentState::Failed.is_terminal());
    }

    #[test]
    fn agent_budget_serde_defaults_new_fields() {
        let budget: AgentBudget = serde_json::from_value(json!({ "max_concurrency": 2 })).unwrap();
        assert_eq!(budget.max_concurrency, 2);
        assert_eq!(budget.max_delegations, None);
        assert_eq!(budget.max_delegation_depth, 0);
    }

    #[tokio::test]
    async fn capability_requests_are_unavailable_without_a_gateway() {
        let probe = Arc::new(GatewayProbe::default());
        let supervisor = gateway_supervisor(None, 1);
        assert!(!supervisor.has_capability_gateway());
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(error, AgentError::CapabilityAccessUnavailable));
        assert_eq!(probe.discoveries.lock().unwrap().len(), 0);
        assert_eq!(probe.invocations.lock().unwrap().len(), 0);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn gateway_receives_identity_scoped_agent_context() {
        let probe = Arc::new(GatewayProbe::default());
        let gateway = mock_gateway(Arc::clone(&probe));
        let supervisor = gateway_supervisor(Some(gateway), 1);
        assert!(supervisor.has_capability_gateway());
        let handle = supervisor
            .spawn(
                request("agent-a").with_tenant_id("tenant-a").unwrap(),
                owner("host-a"),
            )
            .await
            .unwrap();

        let outcome = handle.run(task("task-1")).await.unwrap();
        assert_eq!(outcome.output["manifest_count"], 1);
        assert_eq!(outcome.output["skill_output"]["skill"], "test.skill");
        assert_eq!(outcome.output["skill_output"]["agent"], "agent-a");

        {
            let discoveries = probe.discoveries.lock().unwrap();
            assert_eq!(discoveries.len(), 1);
            assert_eq!(discoveries[0].agent_id, "agent-a");
            assert_eq!(discoveries[0].query, "test");
            assert_eq!(discoveries[0].principal_id.as_deref(), Some("service:test"));
            assert_eq!(discoveries[0].tenant_id.as_deref(), Some("tenant-a"));
        }
        {
            let invocations = probe.invocations.lock().unwrap();
            assert_eq!(invocations.len(), 1);
            assert_eq!(invocations[0].agent_id, "agent-a");
            assert_eq!(invocations[0].skill_id, "test.skill");
            assert_eq!(invocations[0].principal_id.as_deref(), Some("service:test"));
            assert_eq!(invocations[0].tenant_id.as_deref(), Some("tenant-a"));
            assert_eq!(invocations[0].idempotency_key, None);
        }

        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn agent_task_idempotency_key_propagates_to_capability_calls() {
        let probe = Arc::new(GatewayProbe::default());
        let gateway = mock_gateway(Arc::clone(&probe));
        let supervisor = gateway_supervisor(Some(gateway), 1);
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();

        handle
            .run(task("task-1").with_idempotency_key("agent-key"))
            .await
            .unwrap();
        {
            let invocations = probe.invocations.lock().unwrap();
            assert_eq!(invocations.len(), 1);
            assert_eq!(invocations[0].idempotency_key.as_deref(), Some("agent-key"));
        }
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn empty_skill_id_is_rejected_before_the_gateway() {
        let probe = Arc::new(GatewayProbe::default());
        let context = AgentContext::new(AgentContextInit {
            agent_id: AgentId::new("agent-a").unwrap(),
            task_id: "task-1".to_owned(),
            execution_id: "execution-1".to_owned(),
            principal_id: Some("service:test".to_owned()),
            tenant_id: None,
            cancellation: CancellationToken::default(),
            capability_gateway: Some(mock_gateway(Arc::clone(&probe))),
            delegation_gateway: None,
            budget: AgentBudget::default(),
            usage: Arc::new(AgentUsage::default()),
            deadline: None,
            delegation_depth: 0,
            parent_agent_id: None,
            idempotency_key: None,
        });

        let error = context.invoke_skill("", json!({})).await.unwrap_err();
        assert!(matches!(error, AgentError::InvalidSkillId));
        assert_eq!(probe.invocations.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn budget_is_visible_and_accounted_in_context() {
        let supervisor = budget_supervisor(BudgetAgentKind::Inspect, 1);
        let budget = AgentBudget::new()
            .with_wall_clock(Duration::from_secs(5))
            .with_max_tokens(10)
            .with_max_memory_bytes(10)
            .with_max_concurrency(2)
            .with_max_delegation_depth(2);
        let handle = supervisor
            .spawn(
                request("agent-a")
                    .with_budget(budget)
                    .with_delegation_depth(1),
                owner("host-a"),
            )
            .await
            .unwrap();

        let outcome = handle.run(task("task-1")).await.unwrap();
        assert_eq!(outcome.output["max_tokens"], 10);
        assert_eq!(outcome.output["tokens_used"], 3);
        assert_eq!(outcome.output["remaining_tokens"], 7);
        assert_eq!(outcome.output["memory_reserved"], 3);
        assert_eq!(outcome.output["delegation_depth"], 1);
        assert_eq!(outcome.output["max_concurrency"], 2);
        assert_eq!(outcome.output["has_deadline"], true);
        assert_eq!(handle.status().unwrap().state, AgentState::Ready);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn token_budget_is_enforced() {
        let supervisor = budget_supervisor(BudgetAgentKind::Tokens, 1);
        let handle = supervisor
            .spawn(
                request("agent-a").with_budget(AgentBudget::new().with_max_tokens(10)),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(
            error,
            AgentError::BudgetExceeded {
                resource: "tokens",
                ..
            }
        ));
        assert_eq!(handle.status().unwrap().state, AgentState::Failed);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn memory_budget_is_enforced() {
        let supervisor = budget_supervisor(BudgetAgentKind::Memory, 1);
        let handle = supervisor
            .spawn(
                request("agent-a").with_budget(AgentBudget::new().with_max_memory_bytes(10)),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(
            error,
            AgentError::BudgetExceeded {
                resource: "memory",
                ..
            }
        ));
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn wall_clock_budget_times_out_and_cancels_the_agent() {
        let supervisor = budget_supervisor(BudgetAgentKind::Sleep, 1);
        let handle = supervisor
            .spawn(
                request("agent-a")
                    .with_budget(AgentBudget::new().with_wall_clock(Duration::from_millis(10))),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(error, AgentError::DeadlineExceeded { .. }));
        assert!(handle.is_cancelled());
        assert_eq!(handle.status().unwrap().state, AgentState::Failed);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn tool_budget_is_enforced_at_the_capability_boundary() {
        let probe = Arc::new(GatewayProbe::default());
        let supervisor = budget_supervisor(BudgetAgentKind::Tools, 1)
            .with_capability_gateway(mock_gateway(Arc::clone(&probe)));
        let handle = supervisor
            .spawn(
                request("agent-a").with_budget(AgentBudget::new().with_max_tool_invocations(1)),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(
            error,
            AgentError::BudgetExceeded {
                resource: "tool invocations",
                ..
            }
        ));
        assert_eq!(probe.invocations.lock().unwrap().len(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn concurrency_budget_allows_parallel_runs() {
        let started = Arc::new(Barrier::new(3));
        let release = Arc::new(Barrier::new(3));
        let active = Arc::new(AtomicUsize::new(0));
        let supervisor = Arc::new(
            AgentSupervisor::new(
                Arc::new(BudgetFactory {
                    kind: BudgetAgentKind::Concurrency,
                    started: Some(Arc::clone(&started)),
                    release: Some(Arc::clone(&release)),
                    active: Some(Arc::clone(&active)),
                }),
                Arc::new(AllowAll),
                1,
            )
            .unwrap(),
        );
        let handle = Arc::new(
            supervisor
                .spawn(
                    request("agent-a").with_budget(AgentBudget::new().with_max_concurrency(2)),
                    owner("host-a"),
                )
                .await
                .unwrap(),
        );
        let id = handle.id().clone();

        let first = tokio::spawn({
            let supervisor = Arc::clone(&supervisor);
            let handle = Arc::clone(&handle);
            async move { supervisor.run(&handle, task("task-1")).await }
        });
        let second = tokio::spawn({
            let supervisor = Arc::clone(&supervisor);
            let handle = Arc::clone(&handle);
            async move { supervisor.run(&handle, task("task-2")).await }
        });

        started.wait().await;
        assert_eq!(active.load(Ordering::SeqCst), 2);
        let status = supervisor.status(&id).unwrap();
        assert_eq!(status.state, AgentState::Running);
        assert_eq!(status.active_tasks, 2);

        release.wait().await;
        assert!(first.await.unwrap().is_ok());
        assert!(second.await.unwrap().is_ok());
        let status = supervisor.status(&id).unwrap();
        assert_eq!(status.state, AgentState::Ready);
        assert_eq!(status.active_tasks, 0);

        Arc::try_unwrap(handle)
            .expect("sole remaining handle")
            .shutdown()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn delegation_depth_is_bounded_at_spawn() {
        let supervisor = budget_supervisor(BudgetAgentKind::Inspect, 1);
        let error = supervisor
            .spawn(
                request("agent-a")
                    .with_budget(AgentBudget::new().with_max_delegation_depth(1))
                    .with_delegation_depth(2),
                owner("host-a"),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            AgentError::DelegationDepthExceeded {
                depth: 2,
                maximum: 1
            }
        ));
        assert_eq!(supervisor.agent_count().unwrap(), 0);
    }

    #[tokio::test]
    async fn invalid_budgets_are_rejected_before_creation() {
        assert!(matches!(
            AgentBudget::new().with_max_concurrency(0).validate(),
            Err(AgentError::InvalidConcurrencyBudget)
        ));
        assert!(matches!(
            AgentBudget::new()
                .with_wall_clock(Duration::ZERO)
                .validate(),
            Err(AgentError::InvalidTimeBudget)
        ));

        let supervisor = budget_supervisor(BudgetAgentKind::Inspect, 1);
        let error = supervisor
            .spawn(
                request("agent-a").with_budget(AgentBudget::new().with_max_concurrency(0)),
                owner("host-a"),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::InvalidConcurrencyBudget));
        assert_eq!(supervisor.agent_count().unwrap(), 0);
    }

    #[tokio::test]
    async fn delegation_requires_an_authorizer() {
        let supervisor = delegation_supervisor(1, false, AgentBudget::default(), None, 2);
        let handle = supervisor
            .spawn(
                request("parent").with_budget(AgentBudget::new().with_max_delegation_depth(1)),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(error, AgentError::DelegationUnavailable));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn authorized_delegation_runs_and_cleans_up_the_child() {
        let child_budget = AgentBudget::new()
            .with_max_tokens(5)
            .with_max_delegation_depth(1);
        let requested_budget = AgentBudget::new()
            .with_max_tokens(999)
            .with_max_delegation_depth(1);
        let supervisor = delegation_supervisor(
            1,
            false,
            requested_budget,
            Some(Arc::new(AllowDelegation { child_budget })),
            2,
        );
        let handle = supervisor
            .spawn(
                request("parent").with_budget(
                    AgentBudget::new()
                        .with_max_delegation_depth(1)
                        .with_max_delegations(1),
                ),
                owner("host-a"),
            )
            .await
            .unwrap();

        let outcome = handle.run(task("task-1")).await.unwrap();
        let children = outcome.output["children"].as_array().unwrap();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0]["output"]["input"]["value"], 0);
        assert_eq!(children[0]["output"]["parent_agent_id"], "parent");
        assert_eq!(children[0]["output"]["delegation_depth"], 1);
        assert_eq!(children[0]["output"]["principal_id"], "service:test");
        assert_eq!(children[0]["output"]["max_tokens"], 5);
        assert!(children[0]["child_agent_id"]
            .as_str()
            .unwrap()
            .starts_with("child-"));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        assert_eq!(handle.status().unwrap().state, AgentState::Ready);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn delegation_attempt_is_bounded_by_parent_depth() {
        let child_budget = AgentBudget::new().with_max_delegation_depth(1);
        let supervisor = delegation_supervisor(
            1,
            false,
            child_budget.clone(),
            Some(Arc::new(AllowDelegation { child_budget })),
            2,
        );
        let handle = supervisor
            .spawn(
                request("parent").with_budget(
                    AgentBudget::new()
                        .with_max_delegation_depth(0)
                        .with_max_delegations(1),
                ),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(
            error,
            AgentError::DelegationDepthExceeded {
                depth: 1,
                maximum: 0
            }
        ));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn nested_delegation_is_bounded_by_the_child_depth_budget() {
        // The child kind is itself a delegating agent, so the delegated child
        // will attempt a second-level delegation.
        let supervisor = AgentSupervisor::new(
            Arc::new(DelegationFactory {
                child_kind: "delegator".to_owned(),
                delegations: 1,
                concurrent: false,
                requested_budget: AgentBudget::new().with_max_delegation_depth(1),
            }),
            Arc::new(AllowAll),
            3,
        )
        .unwrap()
        .with_delegation_authorizer(Arc::new(AllowDelegation {
            child_budget: AgentBudget::new().with_max_delegation_depth(1),
        }));

        let handle = supervisor
            .spawn(
                request("parent").with_budget(
                    AgentBudget::new()
                        .with_max_delegation_depth(2)
                        .with_max_delegations(1),
                ),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(
            error,
            AgentError::DelegationDepthExceeded {
                depth: 2,
                maximum: 1
            }
        ));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn delegation_authorizer_denial_fails_closed() {
        let child_budget = AgentBudget::new().with_max_delegation_depth(1);
        let supervisor =
            delegation_supervisor(1, false, child_budget, Some(Arc::new(DenyDelegation)), 2);
        let handle = supervisor
            .spawn(
                request("parent").with_budget(
                    AgentBudget::new()
                        .with_max_delegation_depth(1)
                        .with_max_delegations(1),
                ),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(error, AgentError::DelegationDenied(_)));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn delegation_budget_is_enforced() {
        let child_budget = AgentBudget::new().with_max_delegation_depth(1);
        let supervisor = delegation_supervisor(
            2,
            false,
            child_budget.clone(),
            Some(Arc::new(AllowDelegation { child_budget })),
            3,
        );
        let handle = supervisor
            .spawn(
                request("parent").with_budget(
                    AgentBudget::new()
                        .with_max_delegation_depth(1)
                        .with_max_delegations(1),
                ),
                owner("host-a"),
            )
            .await
            .unwrap();

        let error = handle.run(task("task-1")).await.unwrap_err();
        assert!(matches!(
            error,
            AgentError::BudgetExceeded {
                resource: "delegations",
                ..
            }
        ));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn parallel_delegation_is_bounded_by_supervisor_capacity() {
        let child_budget = AgentBudget::new().with_max_delegation_depth(1);
        let supervisor = delegation_supervisor(
            2,
            true,
            child_budget.clone(),
            Some(Arc::new(AllowDelegation { child_budget })),
            3,
        );
        let handle = supervisor
            .spawn(
                request("parent").with_budget(
                    AgentBudget::new()
                        .with_max_delegation_depth(1)
                        .with_max_delegations(2),
                ),
                owner("host-a"),
            )
            .await
            .unwrap();

        let outcome = handle.run(task("task-1")).await.unwrap();
        let children = outcome.output["children"].as_array().unwrap();
        assert_eq!(children.len(), 2);
        let values: Vec<u64> = children
            .iter()
            .map(|child| child["output"]["input"]["value"].as_u64().unwrap())
            .collect();
        assert_eq!(values.len(), 2);
        assert!(values.contains(&0));
        assert!(values.contains(&1));
        assert_eq!(supervisor.agent_count().unwrap(), 1);
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn typed_agent_schemas_validate_inputs_and_outputs() {
        let supervisor =
            AgentSupervisor::new(Arc::new(TypedFactory), Arc::new(AllowAll), 1).unwrap();
        let handle = supervisor
            .spawn(request("typed"), owner("host-a"))
            .await
            .unwrap();

        let error = handle
            .run(AgentTask::new("task-1", "valid", json!({})).unwrap())
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::InvalidTaskInput { .. }));
        assert_eq!(handle.status().unwrap().state, AgentState::Ready);

        let outcome = handle
            .run(AgentTask::new("task-2", "valid", json!({ "query": "hello" })).unwrap())
            .await
            .unwrap();
        assert_eq!(outcome.output["answer"], "hello");

        let error = handle
            .run(AgentTask::new("task-3", "invalid-output", json!({ "query": "hello" })).unwrap())
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::InvalidOutcome { .. }));
        assert_eq!(handle.status().unwrap().state, AgentState::Failed);
        handle.shutdown().await.unwrap();
    }

    fn lifecycle_record(id: &str, state: AgentState) -> AgentLifecycleRecord {
        AgentLifecycleRecord {
            agent_id: AgentId::new(id).unwrap(),
            kind: "test".to_owned(),
            name: "test-agent".to_owned(),
            owner: owner("host-a"),
            parent_agent_id: None,
            delegation_depth: 0,
            state,
            active_tasks: 0,
            last_task_id: None,
            last_execution_id: None,
            last_idempotency_key: None,
            updated_at_unix_ms: 1,
            recovered_by: None,
        }
    }

    struct AllowRecovery;

    impl AgentRecoveryAuthorizer for AllowRecovery {
        fn authorize(
            &self,
            _principal_id: &str,
            _decision: AgentRecoveryDecision,
            _record: &AgentLifecycleRecord,
        ) -> Result<(), AgentError> {
            Ok(())
        }
    }

    fn lifecycle_path(label: &str) -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-agent-lifecycle-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn in_memory_lifecycle_store_upserts_and_lists() {
        let store = InMemoryAgentLifecycleStore::default();
        let mut record = lifecycle_record("agent-a", AgentState::Ready);
        store.save(record.clone()).unwrap();
        assert_eq!(store.load(&record.agent_id).unwrap(), Some(record.clone()));

        record.state = AgentState::Stopped;
        store.save(record.clone()).unwrap();
        assert_eq!(store.load(&record.agent_id).unwrap(), Some(record));
        assert_eq!(store.list().unwrap().len(), 1);
    }

    #[test]
    fn jsonl_lifecycle_store_survives_reopen_and_keeps_latest() {
        let path = lifecycle_path("reopen");
        let _ = std::fs::remove_file(&path);
        let agent_id = AgentId::new("agent-a").unwrap();
        {
            let store = JsonlAgentLifecycleStore::open(&path).unwrap();
            store
                .save(lifecycle_record("agent-a", AgentState::Ready))
                .unwrap();
            store
                .save(lifecycle_record("agent-a", AgentState::Stopped))
                .unwrap();
        }

        let reopened = JsonlAgentLifecycleStore::open(&path).unwrap();
        let record = reopened.load(&agent_id).unwrap().unwrap();
        assert_eq!(record.state, AgentState::Stopped);
        assert_eq!(reopened.list().unwrap().len(), 1);
        drop(reopened);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn jsonl_lifecycle_store_rejects_malformed_history_without_repair() {
        let path = lifecycle_path("malformed");
        let _ = std::fs::remove_file(&path);
        std::fs::write(&path, b"{not-json}\n").unwrap();
        let before = std::fs::read(&path).unwrap();

        assert!(JsonlAgentLifecycleStore::open(&path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn supervisor_persists_lifecycle_and_activity_links() {
        let store = Arc::new(InMemoryAgentLifecycleStore::default());
        let supervisor = supervisor(probe(), 1).with_lifecycle_store(store.clone());
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        let agent_id = handle.id().clone();

        assert_eq!(
            store.load(&agent_id).unwrap().unwrap().state,
            AgentState::Ready
        );
        handle
            .run(task("task-1").with_idempotency_key("agent-key"))
            .await
            .unwrap();

        {
            let record = store.load(&agent_id).unwrap().unwrap();
            assert_eq!(record.state, AgentState::Ready);
            assert_eq!(record.active_tasks, 0);
            assert_eq!(record.last_task_id.as_deref(), Some("task-1"));
            assert!(record
                .last_execution_id
                .as_deref()
                .unwrap()
                .contains("agent-a:task-1"));
            assert_eq!(record.last_idempotency_key.as_deref(), Some("agent-key"));
        }

        handle.shutdown().await.unwrap();
        assert_eq!(
            store.load(&agent_id).unwrap().unwrap().state,
            AgentState::Stopped
        );
    }

    #[tokio::test]
    async fn supervisor_persists_failed_run_state() {
        let probe = probe();
        *probe.run_failure.lock().unwrap() = Some("persisted failure".to_owned());
        let store = Arc::new(InMemoryAgentLifecycleStore::default());
        let supervisor = supervisor(Arc::clone(&probe), 1).with_lifecycle_store(store.clone());
        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        let agent_id = handle.id().clone();

        handle.run(task("task-1")).await.unwrap_err();
        let record = store.load(&agent_id).unwrap().unwrap();
        assert_eq!(record.state, AgentState::Failed);
        assert_eq!(record.last_task_id.as_deref(), Some("task-1"));
        handle.shutdown().await.unwrap();
    }

    #[test]
    fn recovery_assessment_classifies_persisted_states() {
        let store = Arc::new(InMemoryAgentLifecycleStore::default());
        for (id, state) in [
            ("created", AgentState::Created),
            ("ready", AgentState::Ready),
            ("running", AgentState::Running),
            ("stopping", AgentState::Stopping),
            ("stopped", AgentState::Stopped),
            ("failed", AgentState::Failed),
        ] {
            store.save(lifecycle_record(id, state)).unwrap();
        }
        let manager = AgentRecoveryManager::new(store, Arc::new(AllowRecovery));
        let assessment = manager.assess().unwrap();
        assert_eq!(assessment.findings.len(), 6);
        assert_eq!(assessment.actionable().count(), 4);

        let status = |id: &str| {
            assessment
                .findings
                .iter()
                .find(|finding| finding.record.agent_id.as_str() == id)
                .unwrap()
                .status
        };
        assert_eq!(status("created"), AgentRecoveryStatus::Abandoned);
        assert_eq!(status("ready"), AgentRecoveryStatus::Idle);
        assert_eq!(status("running"), AgentRecoveryStatus::OutcomeUnknown);
        assert_eq!(status("stopping"), AgentRecoveryStatus::OutcomeUnknown);
        assert_eq!(status("stopped"), AgentRecoveryStatus::Terminal);
        assert_eq!(status("failed"), AgentRecoveryStatus::Terminal);
    }

    #[test]
    fn recovery_requires_authorization_and_updates_the_record() {
        let store = Arc::new(InMemoryAgentLifecycleStore::default());
        let record = lifecycle_record("agent-a", AgentState::Running);
        store.save(record.clone()).unwrap();
        let agent_id = record.agent_id.clone();

        let denied = AgentRecoveryManager::new(store.clone(), Arc::new(DenyAllAgentRecovery));
        let error = denied
            .recover("operator-a", &agent_id, AgentRecoveryDecision::Retire)
            .unwrap_err();
        assert!(matches!(error, AgentError::RecoveryDenied(_)));
        assert_eq!(store.load(&agent_id).unwrap().unwrap(), record);

        let manager = AgentRecoveryManager::new(store.clone(), Arc::new(AllowRecovery));
        let recovered = manager
            .recover("operator-a", &agent_id, AgentRecoveryDecision::Retire)
            .unwrap();
        assert_eq!(recovered.state, AgentState::Stopped);
        assert_eq!(recovered.recovered_by.as_deref(), Some("operator-a"));
        assert_eq!(
            store.load(&agent_id).unwrap().unwrap().state,
            AgentState::Stopped
        );
        assert!(matches!(
            manager
                .recover("operator-a", &agent_id, AgentRecoveryDecision::MarkFailed)
                .unwrap_err(),
            AgentError::RecoveryNotRequired(_)
        ));
    }

    #[test]
    fn recovery_preserves_activity_links_for_uncertain_outcomes() {
        let store = Arc::new(InMemoryAgentLifecycleStore::default());
        let mut record = lifecycle_record("agent-a", AgentState::Running);
        record.last_task_id = Some("task-1".to_owned());
        record.last_execution_id = Some("agent-a:task-1:1".to_owned());
        record.last_idempotency_key = Some("key-1".to_owned());
        store.save(record).unwrap();
        let agent_id = AgentId::new("agent-a").unwrap();

        let manager = AgentRecoveryManager::new(store, Arc::new(AllowRecovery));
        let recovered = manager
            .recover("operator-a", &agent_id, AgentRecoveryDecision::MarkFailed)
            .unwrap();
        assert_eq!(recovered.state, AgentState::Failed);
        assert_eq!(recovered.last_task_id.as_deref(), Some("task-1"));
        assert_eq!(
            recovered.last_execution_id.as_deref(),
            Some("agent-a:task-1:1")
        );
        assert_eq!(recovered.last_idempotency_key.as_deref(), Some("key-1"));
    }

    #[tokio::test]
    async fn supervisor_requires_recovery_before_reusing_a_non_terminal_agent() {
        let store = Arc::new(InMemoryAgentLifecycleStore::default());
        let existing = lifecycle_record("agent-a", AgentState::Running);
        store.save(existing).unwrap();
        let supervisor = supervisor(probe(), 1).with_lifecycle_store(store.clone());

        let error = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap_err();
        assert!(matches!(error, AgentError::RecoveryRequired(_)));
        assert_eq!(supervisor.agent_count().unwrap(), 0);

        let manager = AgentRecoveryManager::new(store, Arc::new(AllowRecovery));
        manager
            .recover(
                "operator-a",
                &AgentId::new("agent-a").unwrap(),
                AgentRecoveryDecision::Retire,
            )
            .unwrap();

        let handle = supervisor
            .spawn(request("agent-a"), owner("host-a"))
            .await
            .unwrap();
        handle.shutdown().await.unwrap();
    }
}
