mod distributed;
mod governance;
mod history;
mod placement;
mod placement_scheduler;
mod plan;
mod reliability;
mod scheduler;
mod worker;

use std::sync::Arc;

use dco_core::{SkillContext, SkillError, SkillManifest};
use dco_registry::{RegistryError, SkillRegistry};
use dco_security::{PolicyEngine, PolicyError};
use serde_json::Value;
use thiserror::Error;

pub use dco_security::{
    HealthEventJournalRecoveryAccessError, HealthEventJournalRecoveryAccessRequest,
    HealthEventJournalRecoveryAction, HealthEventJournalRecoveryAuditEvent,
    HealthEventJournalRecoveryAuditFailure, HealthEventJournalRecoveryAuditMode,
    HealthEventJournalRecoveryAuditOutcome, HealthEventJournalRecoveryAuditRestoreMode,
    HealthEventJournalRecoveryAuditSink, HealthEventJournalRecoveryAuthorizer, PolicyAuditDecision,
    PolicyAuditEvent, PolicyAuditMode, PolicyAuditSink, PolicyDenialReason,
    PolicyGovernanceAccessError, PolicyGovernanceAccessRequest, PolicyGovernanceAction,
    PolicyGovernanceActor, PolicyGovernanceAdmin, PolicyGovernanceAdminError,
    PolicyGovernanceAuthorizer, PolicyGovernanceConsistencyReport,
    PolicyGovernanceConsistencyStatus, PolicyGovernanceHealthEvent,
    PolicyGovernanceHealthEventMode, PolicyGovernanceHealthEventOptions,
    PolicyGovernanceHealthEventSink, PolicyGovernanceHealthEventTransition,
    PolicyGovernanceHealthEventTransitionKind, PolicyGovernanceHealthFinding,
    PolicyGovernanceHealthReasonCode, PolicyGovernanceHealthReport, PolicyGovernanceHealthSeverity,
    PolicyGovernanceHealthStatus, PolicySnapshotStore, PolicySnapshotStoreError,
    VersionedPolicyRecord,
};
pub use distributed::{
    DistributedExecutionError, DistributedExecutor, RemoteCancellationStatus,
    RemoteExecutionCancelRequest, RemoteExecutionCancelResponse, RemoteExecutionIdentity,
    RemoteExecutionObserver, RemoteExecutionOutcome, RemoteExecutionRequest,
    RemoteExecutionResponse, RemoteExecutionState, RemoteExecutionStatusRequest,
    RemoteExecutionStatusResponse, WorkerDescriptor, WorkerDirectory, WorkerDirectoryError,
    WorkerLiveness, WorkerSkill, WorkerTransport, WorkerTransportError, WORKER_PROTOCOL_VERSION,
};
pub use governance::{ExecutionBudget, ExecutionEvent, ExecutionEventKind};
pub use history::{
    ExecutionRecord, ExecutionStatus, ExecutionStore, ExecutionStoreError, ReconciledNodeOutcome,
    WorkflowJournalFenceError, WorkflowJournalRecord, WorkflowJournalStore, WorkflowNodeRecord,
    WorkflowNodeStatus, WorkflowRecoveryFinding, WorkflowRecoveryManager, WorkflowRecoveryReason,
    WorkflowRemoteAttempt, WorkflowRemoteStatusQuery, WorkflowRemoteStatusQueryError,
    WorkflowStatus,
};
pub use placement::{
    ExecutionDispatchError, ExecutionDispatcher, ExecutionLocation, ExecutionPlacementPolicy,
    ExecutionPlacementRequest, ExecutionPlacementResult,
};
pub use placement_scheduler::{
    PlacementDagError, PlacementDagReport, PlacementDagScheduler, WorkflowResumeOptions,
};
pub use plan::{ExecutionNode, ExecutionPlan, InputBinding, PlanError};
pub use reliability::{
    ExecutionLease, ExecutionLeaseStore, IdempotencyEntry, IdempotencyReservation,
    IdempotencyState, IdempotencyStore, LeaseAcquireOutcome, ReliabilityStoreError,
    RetryClassifier, RetryPolicy,
};
pub use scheduler::{DagScheduler, ExecutionReport};
pub use worker::{
    WorkerExecutionGuard, WorkerExecutionLedger, WorkerExecutionLedgerError,
    WorkerExecutionLedgerRecord, WorkerExecutionRegistry, WorkerExecutionRegistryError,
};

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error(transparent)]
    Policy(#[from] PolicyError),
    #[error("skill '{0}' was not found")]
    SkillNotFound(String),
    #[error(transparent)]
    Skill(#[from] SkillError),
    #[error("invalid execution plan: {0}")]
    InvalidPlan(#[from] PlanError),
    #[error("node '{0}' uses output bindings but its input is not a JSON object")]
    BindingInputMustBeObject(String),
    #[error("node '{node}' cannot find completed output from dependency '{source_node}'")]
    BindingSourceMissing { node: String, source_node: String },
    #[error("node '{node}' cannot find field '{field}' in output from '{source_node}'")]
    BindingFieldMissing {
        node: String,
        source_node: String,
        field: String,
    },
    #[error("DAG scheduler stalled before all nodes completed")]
    SchedulerStalled,
    #[error("skill task failed to join: {0}")]
    TaskJoin(String),
    #[error("execution plan has {actual} nodes, exceeding the configured limit of {maximum}")]
    NodeBudgetExceeded { actual: usize, maximum: usize },
    #[error("execution budget concurrency must be greater than zero")]
    ZeroBudgetConcurrency,
    #[error("execution exceeded its wall-clock time budget")]
    ExecutionTimedOut,
    #[error("execution was cancelled by the host")]
    ExecutionCancelled,
    #[error(transparent)]
    History(#[from] ExecutionStoreError),
    #[error(transparent)]
    ReliabilityStore(#[from] ReliabilityStoreError),
    #[error("retry policy must allow at least one attempt")]
    InvalidRetryPolicy,
    #[error("retries require a host-supplied idempotency key")]
    RetryRequiresIdempotencyKey,
    #[error("idempotency key has already been reserved")]
    IdempotencyConflict,
    #[error("required policy audit recording failed: {0}")]
    PolicyAuditUnavailable(String),
}

pub struct ExecutionEngine {
    registry: Arc<SkillRegistry>,
    policy: Arc<dyn PolicyEngine>,
    audit: Option<(Arc<dyn PolicyAuditSink>, PolicyAuditMode)>,
}

impl ExecutionEngine {
    pub fn new(registry: Arc<SkillRegistry>, policy: Arc<dyn PolicyEngine>) -> Self {
        Self {
            registry,
            policy,
            audit: None,
        }
    }

    /// Attach a host-owned audit sink. Required mode fails closed if a decision
    /// cannot be recorded; best-effort mode logs the sink failure and continues.
    pub fn with_policy_audit_sink(
        mut self,
        sink: Arc<dyn PolicyAuditSink>,
        mode: PolicyAuditMode,
    ) -> Self {
        self.audit = Some((sink, mode));
        self
    }

    /// Return the active policy generation when the configured policy supports
    /// versioning. Static/legacy policy implementations return `None`.
    pub fn policy_version(&self) -> Option<u64> {
        self.policy.policy_version()
    }

    /// Resolve a registered skill's manifest from the trusted local registry.
    pub fn skill_manifest(&self, skill_id: &str) -> Result<SkillManifest, RuntimeError> {
        let skill = self
            .registry
            .get(skill_id)?
            .ok_or_else(|| RuntimeError::SkillNotFound(skill_id.to_owned()))?;
        Ok(skill.manifest())
    }

    /// Return the currently registered capability catalog.
    pub fn capability_catalog(&self) -> Result<Vec<SkillManifest>, RuntimeError> {
        Ok(self.registry.catalog()?)
    }

    /// Discover capabilities using the registry's transparent lexical search.
    pub fn discover_capabilities(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<SkillManifest>, RuntimeError> {
        Ok(self.registry.discover(query, limit)?)
    }

    /// Check every referenced skill and permission before the scheduler starts
    /// any node. Individual invocations still authorize again at execution time.
    pub fn preflight_plan(
        &self,
        plan: &ExecutionPlan,
        context: &SkillContext,
    ) -> Result<(), RuntimeError> {
        plan.validate()?;
        for node in &plan.nodes {
            let skill = self
                .registry
                .get(&node.skill_id)?
                .ok_or_else(|| RuntimeError::SkillNotFound(node.skill_id.clone()))?;
            self.authorize(&skill.manifest(), context)?;
        }
        Ok(())
    }

    fn authorize(
        &self,
        manifest: &SkillManifest,
        context: &SkillContext,
    ) -> Result<(), RuntimeError> {
        let evaluation = self
            .policy
            .evaluate(context.expected_policy_version, manifest, context);
        let decision = if evaluation.result.is_ok() {
            PolicyAuditDecision::Granted
        } else {
            PolicyAuditDecision::Denied
        };
        if let Some((sink, mode)) = &self.audit {
            let mut resource_attribute_keys: Vec<String> =
                context.resource_attributes.keys().cloned().collect();
            resource_attribute_keys.sort();
            let event = PolicyAuditEvent {
                task_id: context.task_id.clone(),
                execution_id: context.execution_id.clone(),
                skill_id: manifest.id.clone(),
                principal_id: context.principal_id.clone(),
                tenant_id: context.tenant_id.clone(),
                requesting_agent_id: context.requesting_agent_id.clone(),
                required_permissions: manifest.required_permissions.clone(),
                resource_attribute_keys,
                policy_version: evaluation.policy_version,
                decision,
                denial_reason: evaluation
                    .result
                    .as_ref()
                    .err()
                    .map(PolicyDenialReason::from),
                decided_at_unix_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis(),
            };
            if let Err(audit_error) = sink.record(event) {
                match mode {
                    PolicyAuditMode::Required => {
                        tracing::error!(
                            task_id = %context.task_id,
                            execution_id = %context.execution_id,
                            skill_id = %manifest.id,
                            "required policy audit recording failed"
                        );
                        return Err(RuntimeError::PolicyAuditUnavailable(audit_error));
                    }
                    PolicyAuditMode::BestEffort => {
                        tracing::warn!(
                            task_id = %context.task_id,
                            execution_id = %context.execution_id,
                            skill_id = %manifest.id,
                            "best-effort policy audit recording failed"
                        );
                    }
                }
            }
        }

        match evaluation.result {
            Ok(()) => {
                tracing::debug!(
                    task_id = %context.task_id,
                    execution_id = %context.execution_id,
                    skill_id = %manifest.id,
                    decision = "granted",
                    policy_version = ?evaluation.policy_version,
                    requesting_agent_id = ?context.requesting_agent_id,
                    required_permissions = ?manifest.required_permissions,
                    "runtime policy authorization decision"
                );
                Ok(())
            }
            Err(error) => {
                tracing::warn!(
                    task_id = %context.task_id,
                    execution_id = %context.execution_id,
                    skill_id = %manifest.id,
                    decision = "denied",
                    policy_version = ?evaluation.policy_version,
                    requesting_agent_id = ?context.requesting_agent_id,
                    denial_reason = ?PolicyDenialReason::from(&error),
                    "runtime policy authorization decision"
                );
                Err(RuntimeError::Policy(error))
            }
        }
    }

    /// Execute with bounded retries and an atomic idempotency reservation.
    ///
    /// The idempotency key is stable across attempts; each attempt receives a
    /// distinct execution ID and is independently authorized. Only errors
    /// explicitly classified as retryable by the host are retried.
    pub async fn execute_with_retry(
        &self,
        skill_id: &str,
        context: SkillContext,
        input: Value,
        policy: RetryPolicy,
        classifier: &dyn RetryClassifier,
        idempotency_store: &dyn IdempotencyStore,
    ) -> Result<Value, RuntimeError> {
        if policy.max_attempts == 0 {
            return Err(RuntimeError::InvalidRetryPolicy);
        }
        if policy.max_attempts > 1 && context.idempotency_key.is_none() {
            return Err(RuntimeError::RetryRequiresIdempotencyKey);
        }

        let key = context.idempotency_key.clone();
        if let Some(key) = key.as_deref() {
            match idempotency_store.reserve(
                key,
                &context.execution_id,
                crate::reliability::unix_now_ms(),
            )? {
                crate::IdempotencyReservation::Reserved => {}
                crate::IdempotencyReservation::AlreadyExists(_) => {
                    return Err(RuntimeError::IdempotencyConflict);
                }
            }
        }

        let base_execution_id = context.execution_id.clone();
        let mut last_error = None;
        for attempt in 1..=policy.max_attempts {
            let mut attempt_context = context.clone();
            attempt_context.execution_id = format!("{base_execution_id}:attempt-{attempt}");

            match self.execute(skill_id, attempt_context, input.clone()).await {
                Ok(output) => {
                    if let Some(key) = key.as_deref() {
                        idempotency_store.mark_succeeded(
                            key,
                            &base_execution_id,
                            crate::reliability::unix_now_ms(),
                        )?;
                    }
                    return Ok(output);
                }
                Err(error) => {
                    let retry = attempt < policy.max_attempts
                        && matches!(&error, RuntimeError::Skill(_))
                        && classifier.is_retryable(&error);
                    if !retry {
                        if let Some(key) = key.as_deref() {
                            idempotency_store.mark_failed(
                                key,
                                &base_execution_id,
                                crate::reliability::unix_now_ms(),
                            )?;
                        }
                        return Err(error);
                    }
                    last_error = Some(error);
                    tokio::time::sleep(policy.delay_before_retry(attempt)).await;
                }
            }
        }

        let error = last_error.expect("positive max_attempts always executes at least once");
        if let Some(key) = key.as_deref() {
            idempotency_store.mark_failed(
                key,
                &base_execution_id,
                crate::reliability::unix_now_ms(),
            )?;
        }
        Err(error)
    }

    /// Execute one skill and persist value-free execution history.
    ///
    /// Skill input and output values are never written to the history store.
    pub async fn execute_with_store(
        &self,
        skill_id: &str,
        context: SkillContext,
        input: Value,
        store: &dyn ExecutionStore,
    ) -> Result<Value, RuntimeError> {
        let mut record =
            ExecutionRecord::running(context.task_id.clone(), context.execution_id.clone(), 1);
        store.save(record.clone())?;
        let started = std::time::Instant::now();
        let result = self.execute(skill_id, context, input).await;
        match result {
            Ok(output) => {
                record.finish(
                    ExecutionStatus::Succeeded,
                    vec![
                        ExecutionEvent {
                            node_id: skill_id.to_owned(),
                            skill_id: skill_id.to_owned(),
                            kind: ExecutionEventKind::Started,
                            elapsed_millis: None,
                        },
                        ExecutionEvent {
                            node_id: skill_id.to_owned(),
                            skill_id: skill_id.to_owned(),
                            kind: ExecutionEventKind::Succeeded,
                            elapsed_millis: Some(started.elapsed().as_millis()),
                        },
                    ],
                    None,
                );
                store.save(record)?;
                Ok(output)
            }
            Err(error) => {
                let status = match &error {
                    RuntimeError::ExecutionTimedOut => ExecutionStatus::TimedOut,
                    RuntimeError::ExecutionCancelled => ExecutionStatus::Cancelled,
                    _ => ExecutionStatus::Failed,
                };
                record.finish(status, Vec::new(), Some(error.to_string()));
                store.save(record)?;
                Err(error)
            }
        }
    }

    pub async fn execute(
        &self,
        skill_id: &str,
        context: SkillContext,
        input: Value,
    ) -> Result<Value, RuntimeError> {
        let skill = self
            .registry
            .get(skill_id)?
            .ok_or_else(|| RuntimeError::SkillNotFound(skill_id.to_owned()))?;
        let manifest = skill.manifest();

        // Authorization is enforced by trusted Rust code before skill execution.
        self.authorize(&manifest, &context)?;

        tracing::debug!(
            task_id = %context.task_id,
            execution_id = %context.execution_id,
            skill_id = %manifest.id,
            "executing skill"
        );

        let result = match skill.execute(context.clone(), input).await {
            Ok(result) => result,
            Err(error) => {
                tracing::warn!(
                    task_id = %context.task_id,
                    execution_id = %context.execution_id,
                    skill_id = %manifest.id,
                    outcome = "failed",
                    error = %error,
                    "skill execution failed"
                );
                return Err(RuntimeError::Skill(error));
            }
        };

        tracing::debug!(
            task_id = %context.task_id,
            execution_id = %context.execution_id,
            skill_id = %manifest.id,
            outcome = "succeeded",
            "skill execution completed"
        );
        Ok(result)
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use async_trait::async_trait;
    use dco_core::{ExecutionMode, Skill, SkillError, SkillManifest};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    #[derive(Default)]
    struct TestIdempotencyStore(Mutex<BTreeMap<String, IdempotencyEntry>>);

    impl IdempotencyStore for TestIdempotencyStore {
        fn reserve(
            &self,
            key: &str,
            execution_id: &str,
            now: u128,
        ) -> Result<IdempotencyReservation, ReliabilityStoreError> {
            let mut entries = self.0.lock().unwrap();
            if let Some(entry) = entries.get(key) {
                return Ok(IdempotencyReservation::AlreadyExists(entry.clone()));
            }
            entries.insert(
                key.into(),
                IdempotencyEntry {
                    key: key.into(),
                    execution_id: execution_id.into(),
                    state: IdempotencyState::InProgress,
                    updated_at_unix_ms: now,
                },
            );
            Ok(IdempotencyReservation::Reserved)
        }
        fn mark_succeeded(
            &self,
            key: &str,
            execution_id: &str,
            now: u128,
        ) -> Result<(), ReliabilityStoreError> {
            self.update(key, execution_id, IdempotencyState::Succeeded, now)
        }
        fn mark_failed(
            &self,
            key: &str,
            execution_id: &str,
            now: u128,
        ) -> Result<(), ReliabilityStoreError> {
            self.update(key, execution_id, IdempotencyState::Failed, now)
        }
        fn get(&self, key: &str) -> Result<Option<IdempotencyEntry>, ReliabilityStoreError> {
            Ok(self.0.lock().unwrap().get(key).cloned())
        }
    }

    impl TestIdempotencyStore {
        fn update(
            &self,
            key: &str,
            execution_id: &str,
            state: IdempotencyState,
            now: u128,
        ) -> Result<(), ReliabilityStoreError> {
            let mut entries = self.0.lock().unwrap();
            let entry = entries
                .get_mut(key)
                .ok_or_else(|| ReliabilityStoreError::new("key not reserved"))?;
            if entry.execution_id != execution_id {
                return Err(ReliabilityStoreError::new("reservation owner mismatch"));
            }
            entry.state = state;
            entry.updated_at_unix_ms = now;
            Ok(())
        }
    }

    struct FlakySkill {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Skill for FlakySkill {
        fn manifest(&self) -> SkillManifest {
            SkillManifest::new(
                "test.flaky",
                "Flaky test skill",
                "0.1.0",
                ExecutionMode::Deterministic,
                vec![],
            )
        }
        async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                Err(SkillError::Execution("temporary failure".into()))
            } else {
                Ok(input)
            }
        }
    }

    struct RetryAll;
    impl RetryClassifier for RetryAll {
        fn is_retryable(&self, _error: &RuntimeError) -> bool {
            true
        }
    }

    fn test_engine(calls: Arc<AtomicUsize>) -> ExecutionEngine {
        let registry = Arc::new(SkillRegistry::new());
        registry.register(Arc::new(FlakySkill { calls })).unwrap();
        let policy = Arc::new(dco_security::AllowListPolicy::new(Vec::<String>::new()));
        ExecutionEngine::new(registry, policy)
    }

    #[tokio::test]
    async fn retries_transient_errors_with_stable_key_and_records_success() {
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = test_engine(calls.clone());
        let store = TestIdempotencyStore::default();
        let context =
            SkillContext::new("task", "execution", vec![]).with_idempotency_key("operation-1");
        let result = engine
            .execute_with_retry(
                "test.flaky",
                context,
                serde_json::json!({"value": 7}),
                RetryPolicy::new(2, Duration::ZERO, Duration::ZERO),
                &RetryAll,
                &store,
            )
            .await
            .unwrap();

        assert_eq!(result, serde_json::json!({"value": 7}));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            store.get("operation-1").unwrap().unwrap().state,
            IdempotencyState::Succeeded
        );
    }

    #[tokio::test]
    async fn refuses_retries_without_key_and_rejects_duplicate_key() {
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = test_engine(calls.clone());
        let store = TestIdempotencyStore::default();

        let no_key = engine
            .execute_with_retry(
                "test.flaky",
                SkillContext::new("task", "execution", vec![]),
                serde_json::json!({}),
                RetryPolicy::new(2, Duration::ZERO, Duration::ZERO),
                &RetryAll,
                &store,
            )
            .await;
        assert!(matches!(
            no_key,
            Err(RuntimeError::RetryRequiresIdempotencyKey)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let context =
            SkillContext::new("task", "execution", vec![]).with_idempotency_key("duplicate");
        store.reserve("duplicate", "prior-execution", 1).unwrap();
        let duplicate = engine
            .execute_with_retry(
                "test.flaky",
                context,
                serde_json::json!({}),
                RetryPolicy::new(2, Duration::ZERO, Duration::ZERO),
                &RetryAll,
                &store,
            )
            .await;
        assert!(matches!(duplicate, Err(RuntimeError::IdempotencyConflict)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn does_not_retry_policy_or_missing_skill_errors() {
        struct MissingSkill;
        let registry = Arc::new(SkillRegistry::new());
        let policy = Arc::new(dco_security::AllowListPolicy::new(Vec::<String>::new()));
        let engine = ExecutionEngine::new(registry, policy);
        let store = TestIdempotencyStore::default();
        let result = engine
            .execute_with_retry(
                "not.registered",
                SkillContext::new("task", "execution", vec![]).with_idempotency_key("key"),
                serde_json::json!({}),
                RetryPolicy::new(4, Duration::ZERO, Duration::ZERO),
                &RetryAll,
                &store,
            )
            .await;
        assert!(matches!(result, Err(RuntimeError::SkillNotFound(_))));
        let _ = MissingSkill;
    }

    #[derive(Default)]
    struct RecordingAuditSink(Mutex<Vec<PolicyAuditEvent>>);

    impl PolicyAuditSink for RecordingAuditSink {
        fn record(&self, event: PolicyAuditEvent) -> Result<(), String> {
            self.0.lock().unwrap().push(event);
            Ok(())
        }
    }

    struct FailingAuditSink;

    impl PolicyAuditSink for FailingAuditSink {
        fn record(&self, _event: PolicyAuditEvent) -> Result<(), String> {
            Err("sink unavailable".into())
        }
    }

    #[test]
    fn policy_audit_records_grant_and_denial_without_resource_values() {
        let calls = Arc::new(AtomicUsize::new(0));
        let sink = Arc::new(RecordingAuditSink::default());
        let engine =
            test_engine(calls).with_policy_audit_sink(sink.clone(), PolicyAuditMode::Required);
        let context = SkillContext::new("task-a", "exec-a", Vec::new())
            .with_principal_id("service:reports")
            .with_tenant_id("tenant-a")
            .with_requesting_agent_id("agent-a")
            .with_resource_attribute("account_id", "sensitive-account-value");

        let mut granted_manifest = FlakySkill {
            calls: Arc::new(AtomicUsize::new(0)),
        }
        .manifest();
        engine.authorize(&granted_manifest, &context).unwrap();

        granted_manifest
            .required_permissions
            .push("records:read".into());
        assert!(matches!(
            engine.authorize(&granted_manifest, &context),
            Err(RuntimeError::Policy(_))
        ));

        let events = sink.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].decision, PolicyAuditDecision::Granted);
        assert_eq!(events[1].decision, PolicyAuditDecision::Denied);
        assert_eq!(
            events[1].denial_reason,
            Some(PolicyDenialReason::CallerNotGranted)
        );
        assert_eq!(events[0].resource_attribute_keys, vec!["account_id"]);
        assert_eq!(events[0].requesting_agent_id.as_deref(), Some("agent-a"));
        let serialized = serde_json::to_string(&*events).unwrap();
        assert!(!serialized.contains("sensitive-account-value"));
    }

    #[test]
    fn required_policy_audit_fails_closed_when_sink_is_unavailable() {
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = test_engine(calls)
            .with_policy_audit_sink(Arc::new(FailingAuditSink), PolicyAuditMode::Required);
        let manifest = FlakySkill {
            calls: Arc::new(AtomicUsize::new(0)),
        }
        .manifest();
        let result = engine.authorize(
            &manifest,
            &SkillContext::new("task", "execution", Vec::new()),
        );
        assert!(matches!(
            result,
            Err(RuntimeError::PolicyAuditUnavailable(_))
        ));
    }
}
