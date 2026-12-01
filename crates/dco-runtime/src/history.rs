use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    DistributedExecutionError, DistributedExecutor, ExecutionEvent, RemoteExecutionStatusRequest,
    RemoteExecutionStatusResponse,
};

/// Durable state of one orchestrated execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    Running,
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
}

/// Value-free execution history. Skill inputs and outputs are deliberately
/// excluded so persistence does not accidentally become a payload or secret store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionRecord {
    pub task_id: String,
    pub execution_id: String,
    pub status: ExecutionStatus,
    pub started_at_unix_ms: u128,
    pub finished_at_unix_ms: Option<u128>,
    pub node_count: usize,
    pub events: Vec<ExecutionEvent>,
    pub error: Option<String>,
}

impl ExecutionRecord {
    pub fn running(
        task_id: impl Into<String>,
        execution_id: impl Into<String>,
        node_count: usize,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            execution_id: execution_id.into(),
            status: ExecutionStatus::Running,
            started_at_unix_ms: unix_timestamp_ms(),
            finished_at_unix_ms: None,
            node_count,
            events: Vec::new(),
            error: None,
        }
    }

    pub fn finish(
        &mut self,
        status: ExecutionStatus,
        events: Vec<ExecutionEvent>,
        error: Option<String>,
    ) {
        self.status = status;
        self.finished_at_unix_ms = Some(unix_timestamp_ms());
        self.events = events;
        self.error = error;
    }
}

/// Storage contract owned by the runtime; concrete persistence remains outside it.
///
/// `save` is an upsert by `execution_id`. Implementations should make each save
/// atomic from the perspective of readers.
pub trait ExecutionStore: Send + Sync {
    fn save(&self, record: ExecutionRecord) -> Result<(), ExecutionStoreError>;
    fn get_execution(
        &self,
        execution_id: &str,
    ) -> Result<Option<ExecutionRecord>, ExecutionStoreError>;
    fn list_by_task(&self, task_id: &str) -> Result<Vec<ExecutionRecord>, ExecutionStoreError>;
    /// Return the latest snapshot for every known execution.
    fn list_all(&self) -> Result<Vec<ExecutionRecord>, ExecutionStoreError>;
}

#[derive(Debug, Error)]
#[error("execution history store error: {0}")]
pub struct ExecutionStoreError(pub String);

/// A workflow journal rejected a write because its coordinator fencing identity
/// is no longer current, or because the underlying journal failed.
#[derive(Debug, Error)]
pub enum WorkflowJournalFenceError {
    #[error("workflow journal write rejected for a stale coordinator or fencing token")]
    StaleCoordinator,
    #[error(transparent)]
    Storage(#[from] ExecutionStoreError),
}

impl ExecutionStoreError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub(crate) fn unix_timestamp_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

/// Durable lifecycle state for a placement-aware workflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowStatus {
    Running,
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
}

/// Durable state of one DAG node. `OutcomeUnknown` means dispatch may have
/// reached a worker, but the coordinator cannot prove the terminal outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowNodeStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    OutcomeUnknown,
}

/// Value-free workflow snapshot. It deliberately excludes skill inputs/outputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowJournalRecord {
    pub task_id: String,
    pub execution_id: String,
    pub status: WorkflowStatus,
    pub started_at_unix_ms: u128,
    pub updated_at_unix_ms: u128,
    pub node_count: usize,
    /// Stable fingerprint of the exact plan and resolved skill versions.
    /// Older journal snapshots deserialize with no fingerprint and cannot be resumed.
    #[serde(default)]
    pub plan_fingerprint: Option<String>,
    /// Coordinator currently owning recovery, if the workflow was resumed.
    #[serde(default)]
    pub coordinator_id: Option<String>,
    /// Monotonic workflow-resumption fencing generation.
    #[serde(default)]
    pub fencing_token: Option<u64>,
    /// Coordinator policy generation under which this workflow was started.
    /// A versioned policy must match this value before workflow resumption.
    #[serde(default)]
    pub policy_version: Option<u64>,
    pub error: Option<String>,
}

impl WorkflowJournalRecord {
    pub fn running(
        task_id: impl Into<String>,
        execution_id: impl Into<String>,
        node_count: usize,
    ) -> Self {
        let now = unix_timestamp_ms();
        Self {
            task_id: task_id.into(),
            execution_id: execution_id.into(),
            status: WorkflowStatus::Running,
            started_at_unix_ms: now,
            updated_at_unix_ms: now,
            node_count,
            plan_fingerprint: None,
            coordinator_id: None,
            fencing_token: None,
            policy_version: None,
            error: None,
        }
    }

    pub fn touch(&mut self) {
        self.updated_at_unix_ms = unix_timestamp_ms();
    }

    pub fn finish(&mut self, status: WorkflowStatus, error: Option<String>) {
        self.status = status;
        self.touch();
        self.error = error;
    }
}

/// Non-secret identity required to query the original worker after a coordinator
/// interruption. This contains no skill input or output payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowRemoteAttempt {
    pub protocol_version: u16,
    pub worker_id: String,
    pub execution_id: String,
    pub lease_resource_id: String,
    pub fencing_token: u64,
}

impl WorkflowRemoteAttempt {
    pub fn status_request(&self) -> RemoteExecutionStatusRequest {
        RemoteExecutionStatusRequest {
            protocol_version: self.protocol_version,
            execution_id: self.execution_id.clone(),
            lease_resource_id: self.lease_resource_id.clone(),
            fencing_token: self.fencing_token,
        }
    }
}

/// Reconstructed target for a read-only query to the original worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRemoteStatusQuery {
    pub worker_id: String,
    pub request: RemoteExecutionStatusRequest,
}

/// Value-free per-node journal entry. `location` is descriptive metadata only;
/// it is not an authorization or worker identity credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowNodeRecord {
    pub task_id: String,
    pub workflow_execution_id: String,
    pub node_id: String,
    pub skill_id: String,
    pub skill_version: String,
    pub status: WorkflowNodeStatus,
    pub attempt: u32,
    pub started_at_unix_ms: Option<u128>,
    pub finished_at_unix_ms: Option<u128>,
    pub location: Option<String>,
    /// Original worker/lease identity, persisted before remote dispatch.
    #[serde(default)]
    pub remote_attempt: Option<WorkflowRemoteAttempt>,
    /// Coordinator that last wrote this node during workflow resumption.
    #[serde(default)]
    pub coordinator_id: Option<String>,
    /// Workflow-resumption fencing generation associated with this snapshot.
    #[serde(default)]
    pub fencing_token: Option<u64>,
    pub error: Option<String>,
    pub reconciliation_evidence: Option<String>,
}

impl WorkflowNodeRecord {
    pub fn pending(
        task_id: impl Into<String>,
        workflow_execution_id: impl Into<String>,
        node_id: impl Into<String>,
        skill_id: impl Into<String>,
        skill_version: impl Into<String>,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            workflow_execution_id: workflow_execution_id.into(),
            node_id: node_id.into(),
            skill_id: skill_id.into(),
            skill_version: skill_version.into(),
            status: WorkflowNodeStatus::Pending,
            attempt: 0,
            started_at_unix_ms: None,
            finished_at_unix_ms: None,
            location: None,
            remote_attempt: None,
            coordinator_id: None,
            fencing_token: None,
            error: None,
            reconciliation_evidence: None,
        }
    }

    pub fn mark_running(&mut self) {
        self.status = WorkflowNodeStatus::Running;
        self.attempt = self.attempt.saturating_add(1);
        self.started_at_unix_ms = Some(unix_timestamp_ms());
        self.finished_at_unix_ms = None;
        self.location = None;
        self.remote_attempt = None;
        self.error = None;
        self.reconciliation_evidence = None;
    }

    pub fn remote_status_query(&self) -> Option<WorkflowRemoteStatusQuery> {
        self.remote_attempt
            .as_ref()
            .map(|attempt| WorkflowRemoteStatusQuery {
                worker_id: attempt.worker_id.clone(),
                request: attempt.status_request(),
            })
    }

    pub fn finish(
        &mut self,
        status: WorkflowNodeStatus,
        location: Option<String>,
        error: Option<String>,
    ) {
        self.status = status;
        self.finished_at_unix_ms = Some(unix_timestamp_ms());
        self.location = location;
        self.error = error;
    }
}

/// Persistence contract for workflow and per-node lifecycle snapshots.
///
/// Fenced operations must compare the persisted workflow owner/generation and
/// commit the new snapshot atomically. Ordinary `save_workflow`/`save_node`
/// operations must reject writes to a workflow that already has a coordinator
/// owner; authoritative reconciliation uses the explicit `save_node_reconciled`
/// path. Implementations that cannot provide these guarantees must not be used
/// for concurrent coordinator recovery.
pub trait WorkflowJournalStore: Send + Sync {
    fn save_workflow(&self, record: WorkflowJournalRecord) -> Result<(), ExecutionStoreError>;

    /// Atomically compare the previously validated snapshot and claim the
    /// workflow for a newly acquired coordinator lease. Implementations must
    /// reject a changed snapshot and a fencing token that is not greater than
    /// the workflow's currently persisted generation.
    fn claim_workflow(
        &self,
        expected: &WorkflowJournalRecord,
        record: WorkflowJournalRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError>;

    /// Persist a workflow snapshot only while the persisted coordinator identity
    /// and fencing generation still match this owner.
    fn save_workflow_fenced(
        &self,
        record: WorkflowJournalRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError>;

    /// Persist a node snapshot only while the parent workflow is still owned by
    /// this coordinator generation.
    fn save_node_fenced(
        &self,
        record: WorkflowNodeRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError>;
    fn get_workflow(
        &self,
        execution_id: &str,
    ) -> Result<Option<WorkflowJournalRecord>, ExecutionStoreError>;
    fn list_workflows(&self) -> Result<Vec<WorkflowJournalRecord>, ExecutionStoreError>;
    fn save_node(&self, record: WorkflowNodeRecord) -> Result<(), ExecutionStoreError>;

    /// Persist an authoritative host reconciliation using compare-and-swap
    /// against both snapshots observed by the host. Implementations must reject
    /// the write if either snapshot changed or the node is no longer unresolved.
    /// The incoming record must preserve the workflow/node identity and carry a
    /// terminal outcome plus non-empty authoritative evidence.
    fn save_node_reconciled(
        &self,
        expected_workflow: &WorkflowJournalRecord,
        expected_node: &WorkflowNodeRecord,
        record: WorkflowNodeRecord,
    ) -> Result<(), ExecutionStoreError>;

    fn get_node(
        &self,
        workflow_execution_id: &str,
        node_id: &str,
    ) -> Result<Option<WorkflowNodeRecord>, ExecutionStoreError>;
    fn list_nodes(
        &self,
        workflow_execution_id: &str,
    ) -> Result<Vec<WorkflowNodeRecord>, ExecutionStoreError>;
}

/// Host-provided authoritative result used to resolve an uncertain node outcome.
/// This API never guesses based on a timeout or a missing worker heartbeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconciledNodeOutcome {
    Succeeded,
    Failed,
}

/// Why a persisted node needs attention after coordinator interruption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowRecoveryReason {
    InterruptedWhileRunning,
    WorkflowHasPendingNodes,
}

/// A recovery finding. No replay is started automatically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRecoveryFinding {
    pub workflow: WorkflowJournalRecord,
    pub node: WorkflowNodeRecord,
    pub reason: WorkflowRecoveryReason,
}

/// Scans durable workflow journals for interrupted or incomplete work.
#[derive(Debug, Clone, Copy)]
pub struct WorkflowRecoveryManager {
    stale_after: std::time::Duration,
}

/// Failure while querying the original worker for a persisted remote attempt.
#[derive(Debug, Error)]
pub enum WorkflowRemoteStatusQueryError {
    #[error(transparent)]
    Storage(#[from] ExecutionStoreError),
    #[error(transparent)]
    Distributed(#[from] DistributedExecutionError),
}

impl WorkflowRecoveryManager {
    pub fn new(stale_after: std::time::Duration) -> Self {
        Self { stale_after }
    }

    pub fn scan(
        &self,
        store: &dyn WorkflowJournalStore,
        now_unix_ms: u128,
    ) -> Result<Vec<WorkflowRecoveryFinding>, ExecutionStoreError> {
        let stale_after_ms = self.stale_after.as_millis();
        let mut findings = Vec::new();
        for workflow in store.list_workflows()? {
            if workflow.status == WorkflowStatus::Succeeded {
                continue;
            }
            let age = now_unix_ms.saturating_sub(workflow.updated_at_unix_ms);
            if workflow.updated_at_unix_ms > now_unix_ms || age < stale_after_ms {
                continue;
            }
            for node in store.list_nodes(&workflow.execution_id)? {
                let reason = match node.status {
                    WorkflowNodeStatus::Running | WorkflowNodeStatus::OutcomeUnknown => {
                        Some(WorkflowRecoveryReason::InterruptedWhileRunning)
                    }
                    WorkflowNodeStatus::Pending => {
                        Some(WorkflowRecoveryReason::WorkflowHasPendingNodes)
                    }
                    WorkflowNodeStatus::Succeeded | WorkflowNodeStatus::Failed => None,
                };
                if let Some(reason) = reason {
                    findings.push(WorkflowRecoveryFinding {
                        workflow: workflow.clone(),
                        node,
                        reason,
                    });
                }
            }
        }
        findings.sort_by(|a, b| {
            a.workflow
                .execution_id
                .cmp(&b.workflow.execution_id)
                .then_with(|| a.node.node_id.cmp(&b.node.node_id))
        });
        Ok(findings)
    }

    /// Query the exact worker and remote attempt recorded before dispatch.
    ///
    /// This operation is read-only: it never selects another worker, dispatches
    /// work, updates the journal, or infers an outcome from `NotFound`. The
    /// caller must inspect the correlated response and explicitly reconcile only
    /// when authoritative terminal evidence is available.
    pub async fn query_remote_status(
        &self,
        executor: &DistributedExecutor<'_>,
        node: &WorkflowNodeRecord,
    ) -> Result<Option<RemoteExecutionStatusResponse>, WorkflowRemoteStatusQueryError> {
        let Some(query) = node.remote_status_query() else {
            return Ok(None);
        };
        let response = executor
            .query_status(&query.worker_id, query.request)
            .await?;
        Ok(Some(response))
    }

    /// Apply an externally verified terminal outcome to an uncertain node.
    /// Pending nodes cannot be reconciled because they were never dispatched.
    pub fn reconcile_node(
        &self,
        store: &dyn WorkflowJournalStore,
        workflow_execution_id: &str,
        node_id: &str,
        outcome: ReconciledNodeOutcome,
        evidence: impl Into<String>,
    ) -> Result<WorkflowNodeRecord, ExecutionStoreError> {
        let evidence = evidence.into();
        if evidence.trim().is_empty() {
            return Err(ExecutionStoreError::new(
                "reconciliation requires non-empty authoritative evidence",
            ));
        }
        let workflow = store
            .get_workflow(workflow_execution_id)?
            .ok_or_else(|| ExecutionStoreError::new("workflow journal entry not found"))?;
        let expected_node = store
            .get_node(workflow_execution_id, node_id)?
            .ok_or_else(|| ExecutionStoreError::new("workflow node journal entry not found"))?;
        if !matches!(
            expected_node.status,
            WorkflowNodeStatus::Running | WorkflowNodeStatus::OutcomeUnknown
        ) {
            return Err(ExecutionStoreError::new(
                "only running or outcome-unknown nodes can be reconciled",
            ));
        }
        let status = match outcome {
            ReconciledNodeOutcome::Succeeded => WorkflowNodeStatus::Succeeded,
            ReconciledNodeOutcome::Failed => WorkflowNodeStatus::Failed,
        };
        let mut node = expected_node.clone();
        let location = node.location.clone();
        node.finish(status, location, None);
        node.reconciliation_evidence = Some(evidence);
        store.save_node_reconciled(&workflow, &expected_node, node.clone())?;
        Ok(node)
    }
}
