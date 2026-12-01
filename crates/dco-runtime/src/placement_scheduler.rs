use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::{poll_fn, Future},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::{Duration, Instant},
};

use dco_core::SkillContext;
use serde_json::Value;
use thiserror::Error;

use crate::{
    ExecutionBudget, ExecutionDispatchError, ExecutionDispatcher, ExecutionEvent,
    ExecutionEventKind, ExecutionLease, ExecutionLeaseStore, ExecutionLocation, ExecutionPlan,
    ExecutionRecord, ExecutionStatus, ExecutionStore, ExecutionStoreError, LeaseAcquireOutcome,
    PlanError, RemoteExecutionIdentity, RemoteExecutionObserver, WorkflowJournalFenceError,
    WorkflowJournalRecord, WorkflowJournalStore, WorkflowNodeRecord, WorkflowNodeStatus,
    WorkflowRemoteAttempt, WorkflowStatus,
};

/// Successful placement-aware DAG execution, including the location of each node.
#[derive(Debug, Clone)]
pub struct PlacementDagReport {
    pub outputs: BTreeMap<String, Value>,
    pub completion_order: Vec<String>,
    pub events: Vec<ExecutionEvent>,
    pub placements: BTreeMap<String, ExecutionLocation>,
}

/// Host-supplied evidence and recovery settings for workflow resumption.
pub struct WorkflowResumeOptions<'a> {
    /// Minimum age required before a running workflow may be resumed.
    pub stale_after: Duration,
    /// Durable workflow journal containing the original execution state.
    pub journal: &'a dyn WorkflowJournalStore,
    /// Trusted outputs for every node already recorded as successful.
    pub recovered_outputs: BTreeMap<String, Value>,
    /// Shared atomic lease store used to serialize workflow resumption.
    pub lease_store: &'a dyn ExecutionLeaseStore,
    /// Stable identity of this coordinator/resumer instance.
    pub lease_owner_id: String,
    /// Lease duration. The scheduler renews it while pending nodes execute.
    pub lease_ttl: Duration,
}

#[derive(Clone)]
struct WorkflowResumeLeaseControl<'a> {
    store: &'a dyn ExecutionLeaseStore,
    lease: Arc<Mutex<ExecutionLease>>,
    ttl: Duration,
    started_at: Instant,
    base_now_unix_ms: u128,
}

impl<'a> WorkflowResumeLeaseControl<'a> {
    fn new(
        store: &'a dyn ExecutionLeaseStore,
        lease: ExecutionLease,
        ttl: Duration,
        base_now_unix_ms: u128,
    ) -> Self {
        Self {
            store,
            lease: Arc::new(Mutex::new(lease)),
            ttl,
            started_at: Instant::now(),
            base_now_unix_ms,
        }
    }

    fn renew(&self) -> Result<(), PlacementDagError> {
        let mut lease = self
            .lease
            .lock()
            .map_err(|error| PlacementDagError::WorkflowResumeLeaseStore(error.to_string()))?;
        let now = self
            .base_now_unix_ms
            .saturating_add(self.started_at.elapsed().as_millis());
        match self.store.renew(&lease, now, self.ttl) {
            Ok(Some(renewed)) => {
                *lease = renewed;
                Ok(())
            }
            Ok(None) => Err(PlacementDagError::WorkflowResumeLeaseLost),
            Err(error) => Err(PlacementDagError::WorkflowResumeLeaseStore(
                error.to_string(),
            )),
        }
    }

    fn snapshot(&self) -> Result<ExecutionLease, PlacementDagError> {
        self.lease
            .lock()
            .map(|lease| lease.clone())
            .map_err(|error| PlacementDagError::WorkflowResumeLeaseStore(error.to_string()))
    }
}

struct DagExecutionControls<'a> {
    budget_concurrency: usize,
    now_unix_ms: u128,
    deadline_unix_ms: Option<u128>,
    journal: Option<&'a dyn WorkflowJournalStore>,
    initial_outputs: BTreeMap<String, Value>,
    completed_nodes: Vec<String>,
    resume_lease: Option<WorkflowResumeLeaseControl<'a>>,
    expected_policy_version: Option<u64>,
}

impl<'a> DagExecutionControls<'a> {
    fn new(
        now_unix_ms: u128,
        journal: Option<&'a dyn WorkflowJournalStore>,
        initial_outputs: BTreeMap<String, Value>,
        completed_nodes: Vec<String>,
    ) -> Self {
        Self {
            budget_concurrency: 0,
            now_unix_ms,
            deadline_unix_ms: None,
            journal,
            initial_outputs,
            completed_nodes,
            resume_lease: None,
            expected_policy_version: None,
        }
    }
}

/// Errors returned by placement-aware DAG execution.
#[derive(Debug, Error)]
pub enum PlacementDagError {
    #[error(transparent)]
    InvalidPlan(#[from] PlanError),
    #[error(transparent)]
    Dispatch(#[from] ExecutionDispatchError),
    #[error(transparent)]
    History(#[from] ExecutionStoreError),
    #[error("execution plan has {actual} nodes, exceeding the configured limit of {maximum}")]
    NodeBudgetExceeded { actual: usize, maximum: usize },
    #[error("execution budget concurrency must be greater than zero")]
    ZeroBudgetConcurrency,
    #[error("execution exceeded its wall-clock time budget")]
    ExecutionTimedOut,
    #[error("execution was cancelled by the host")]
    ExecutionCancelled,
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
    #[error("placement-aware DAG scheduler stalled before all nodes completed")]
    SchedulerStalled,
    #[error("placement-aware node task failed to join: {0}")]
    TaskJoin(String),
    #[error("workflow is not resumable: {0}")]
    WorkflowNotResumable(String),
    #[error("persisted workflow plan does not match the supplied plan")]
    WorkflowPlanMismatch,
    #[error("workflow journal is inconsistent: {0}")]
    WorkflowJournalMismatch(String),
    #[error("recovered outputs do not match the set of previously successful nodes: {0}")]
    RecoveredOutputMismatch(String),
    #[error("workflow resumption lease is held by '{owner_id}' until {expires_at_unix_ms}")]
    WorkflowResumeLeaseHeld {
        owner_id: String,
        expires_at_unix_ms: u128,
    },
    #[error("workflow resumption lease was lost; execution has been cancelled")]
    WorkflowResumeLeaseLost,
    #[error("workflow resumption lease store failed: {0}")]
    WorkflowResumeLeaseStore(String),
    #[error("workflow resumption lease owner must not be empty and TTL must be at least one millisecond")]
    InvalidWorkflowResumeLease,
    #[error("workflow policy generation mismatch: journal has {recorded:?}, current policy is {current:?}")]
    PolicyVersionMismatch {
        recorded: Option<u64>,
        current: Option<u64>,
    },
    #[error("active workflow policy changed from generation {expected} to {actual:?}; no further nodes were dispatched")]
    PolicyChangedDuringExecution { expected: u64, actual: Option<u64> },
    #[error("node '{node_id}' has unresolved state '{status:?}' and cannot be resumed")]
    UnresolvedNodeState {
        node_id: String,
        status: WorkflowNodeStatus,
    },
}

fn map_journal_fence_error(error: WorkflowJournalFenceError) -> PlacementDagError {
    match error {
        WorkflowJournalFenceError::StaleCoordinator => PlacementDagError::WorkflowResumeLeaseLost,
        WorkflowJournalFenceError::Storage(error) => PlacementDagError::History(error),
    }
}

fn save_workflow_record(
    journal: &dyn WorkflowJournalStore,
    record: WorkflowJournalRecord,
    resume_lease: Option<&WorkflowResumeLeaseControl<'_>>,
) -> Result<(), PlacementDagError> {
    if let Some(lease_control) = resume_lease {
        lease_control.renew()?;
        let lease = lease_control.snapshot()?;
        journal
            .save_workflow_fenced(record, &lease.owner_id, lease.fencing_token)
            .map_err(map_journal_fence_error)
    } else {
        journal.save_workflow(record)?;
        Ok(())
    }
}

fn save_node_record(
    journal: &dyn WorkflowJournalStore,
    record: WorkflowNodeRecord,
    resume_lease: Option<&WorkflowResumeLeaseControl<'_>>,
) -> Result<(), PlacementDagError> {
    if let Some(lease_control) = resume_lease {
        lease_control.renew()?;
        let lease = lease_control.snapshot()?;
        journal
            .save_node_fenced(record, &lease.owner_id, lease.fencing_token)
            .map_err(map_journal_fence_error)
    } else {
        journal.save_node(record)?;
        Ok(())
    }
}

struct WorkflowJournalRemoteObserver<'a> {
    journal: &'a dyn WorkflowJournalStore,
    workflow_execution_id: String,
    node_id: String,
    resume_lease: Option<WorkflowResumeLeaseControl<'a>>,
}

impl RemoteExecutionObserver for WorkflowJournalRemoteObserver<'_> {
    fn on_lease_acquired(&self, identity: &RemoteExecutionIdentity) -> Result<(), String> {
        let mut node = self
            .journal
            .get_node(&self.workflow_execution_id, &self.node_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "workflow node journal entry missing".to_owned())?;
        if let Some(mut workflow) = self
            .journal
            .get_workflow(&self.workflow_execution_id)
            .map_err(|error| error.to_string())?
        {
            workflow.touch();
            save_workflow_record(self.journal, workflow, self.resume_lease.as_ref())
                .map_err(|error| error.to_string())?;
        }

        node.remote_attempt = Some(WorkflowRemoteAttempt {
            protocol_version: identity.protocol_version,
            worker_id: identity.worker_id.clone(),
            execution_id: identity.execution_id.clone(),
            lease_resource_id: identity.lease_resource_id.clone(),
            fencing_token: identity.fencing_token,
        });
        save_node_record(self.journal, node, self.resume_lease.as_ref())
            .map_err(|error| error.to_string())?;
        Ok(())
    }
}

/// Executes DAG nodes through one placement dispatcher while preserving dependency
/// ordering, output bindings, concurrency limits, cancellation and deadlines.
pub struct PlacementDagScheduler<'a> {
    dispatcher: &'a ExecutionDispatcher<'a>,
    lease_ttl: Duration,
}

impl<'a> PlacementDagScheduler<'a> {
    pub fn new(dispatcher: &'a ExecutionDispatcher<'a>, lease_ttl: Duration) -> Self {
        Self {
            dispatcher,
            lease_ttl,
        }
    }

    /// Execute a DAG using the supplied budget and coordinator-local Unix time.
    pub async fn execute(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
        now_unix_ms: u128,
    ) -> Result<PlacementDagReport, PlacementDagError> {
        self.execute_inner_with_controls(
            plan,
            base_context,
            budget,
            DagExecutionControls::new(now_unix_ms, None, BTreeMap::new(), Vec::new()),
        )
        .await
    }

    /// Execute a DAG while durably journaling workflow and per-node lifecycle.
    ///
    /// A node left in `Running` after a coordinator crash is treated as uncertain,
    /// never automatically replayed. Host recovery must reconcile it first.
    pub async fn execute_with_journal(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
        now_unix_ms: u128,
        journal: &dyn WorkflowJournalStore,
    ) -> Result<PlacementDagReport, PlacementDagError> {
        plan.validate()?;
        // Resolve all versions before writing any journal rows. This prevents a
        // local lookup failure from leaving behind a false Running workflow.
        let mut initial_nodes = Vec::with_capacity(plan.nodes.len());
        for node in &plan.nodes {
            let version = match node.skill_version.clone() {
                Some(version) => version,
                None => self
                    .dispatcher
                    .skill_version(&node.skill_id)
                    .map_err(PlacementDagError::Dispatch)?,
            };
            initial_nodes.push(WorkflowNodeRecord::pending(
                base_context.task_id.clone(),
                base_context.execution_id.clone(),
                node.id.clone(),
                node.skill_id.clone(),
                version,
            ));
        }
        let resolved_versions = initial_nodes
            .iter()
            .map(|node| (node.node_id.clone(), node.skill_version.clone()))
            .collect::<BTreeMap<_, _>>();
        let fingerprint = plan_fingerprint(&plan, &resolved_versions)?;
        let policy_version = self.dispatcher.policy_version();

        let mut workflow = WorkflowJournalRecord::running(
            base_context.task_id.clone(),
            base_context.execution_id.clone(),
            plan.nodes.len(),
        );
        workflow.plan_fingerprint = Some(fingerprint);
        workflow.policy_version = policy_version;
        journal.save_workflow(workflow.clone())?;
        for node_record in initial_nodes {
            journal.save_node(node_record)?;
        }

        let mut controls =
            DagExecutionControls::new(now_unix_ms, Some(journal), BTreeMap::new(), Vec::new());
        controls.expected_policy_version = policy_version;

        match self
            .execute_inner_with_controls(plan, base_context, budget, controls)
            .await
        {
            Ok(report) => {
                workflow.finish(WorkflowStatus::Succeeded, None);
                journal.save_workflow(workflow)?;
                Ok(report)
            }
            Err(error) => {
                let status = match &error {
                    PlacementDagError::ExecutionTimedOut => WorkflowStatus::TimedOut,
                    PlacementDagError::ExecutionCancelled => WorkflowStatus::Cancelled,
                    _ => WorkflowStatus::Failed,
                };
                workflow.finish(status, Some(error.to_string()));
                journal.save_workflow(workflow)?;
                Err(error)
            }
        }
    }

    /// Resume a previously interrupted workflow without replaying completed work.
    ///
    /// Successful-node outputs must be supplied by a trusted host result source.
    /// The journal is only lifecycle metadata and never stores those payloads.
    /// A Running workflow is resumable only after it is stale by the supplied
    /// threshold; every node must be either Pending or already Succeeded.
    pub async fn resume_with_journal(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
        now_unix_ms: u128,
        options: WorkflowResumeOptions<'_>,
    ) -> Result<PlacementDagReport, PlacementDagError> {
        let WorkflowResumeOptions {
            stale_after,
            journal,
            recovered_outputs,
            lease_store,
            lease_owner_id,
            lease_ttl,
        } = options;
        if lease_owner_id.trim().is_empty() || lease_ttl.as_millis() == 0 {
            return Err(PlacementDagError::InvalidWorkflowResumeLease);
        }
        plan.validate()?;

        let workflow_id = base_context.execution_id.clone();
        let mut workflow = journal.get_workflow(&workflow_id)?.ok_or_else(|| {
            PlacementDagError::WorkflowJournalMismatch(
                "workflow journal entry not found".to_owned(),
            )
        })?;

        if workflow.task_id != base_context.task_id || workflow.execution_id != workflow_id {
            return Err(PlacementDagError::WorkflowJournalMismatch(
                "workflow task or execution identity does not match the request".to_owned(),
            ));
        }

        let current_policy_version = self.dispatcher.policy_version();
        if workflow.policy_version != current_policy_version {
            return Err(PlacementDagError::PolicyVersionMismatch {
                recorded: workflow.policy_version,
                current: current_policy_version,
            });
        }

        match workflow.status {
            WorkflowStatus::Running => {
                let age = now_unix_ms.saturating_sub(workflow.updated_at_unix_ms);
                if workflow.updated_at_unix_ms > now_unix_ms || age < stale_after.as_millis() {
                    return Err(PlacementDagError::WorkflowNotResumable(
                        "workflow is still active or has not exceeded the stale threshold"
                            .to_owned(),
                    ));
                }
            }
            WorkflowStatus::Failed | WorkflowStatus::TimedOut | WorkflowStatus::Cancelled => {}
            WorkflowStatus::Succeeded => {
                return Err(PlacementDagError::WorkflowNotResumable(
                    "workflow has already succeeded".to_owned(),
                ));
            }
        }

        if workflow.node_count != plan.nodes.len() {
            return Err(PlacementDagError::WorkflowJournalMismatch(
                "persisted node count does not match the supplied plan".to_owned(),
            ));
        }

        let mut resolved_versions = BTreeMap::new();
        for node in &plan.nodes {
            let version = match node.skill_version.clone() {
                Some(version) => version,
                None => self
                    .dispatcher
                    .skill_version(&node.skill_id)
                    .map_err(PlacementDagError::Dispatch)?,
            };
            resolved_versions.insert(node.id.clone(), version);
        }
        let fingerprint = plan_fingerprint(&plan, &resolved_versions)?;
        if workflow.plan_fingerprint.as_deref() != Some(fingerprint.as_str()) {
            return Err(PlacementDagError::WorkflowPlanMismatch);
        }

        let persisted_nodes = journal.list_nodes(&workflow_id)?;
        if persisted_nodes.len() != plan.nodes.len() {
            return Err(PlacementDagError::WorkflowJournalMismatch(
                "persisted node set is incomplete or contains duplicates".to_owned(),
            ));
        }
        let mut records = HashMap::with_capacity(persisted_nodes.len());
        for record in persisted_nodes {
            if records.insert(record.node_id.clone(), record).is_some() {
                return Err(PlacementDagError::WorkflowJournalMismatch(
                    "duplicate node journal entries were returned".to_owned(),
                ));
            }
        }

        let mut completed_nodes = Vec::new();
        let mut succeeded_nodes = HashSet::new();
        for node in &plan.nodes {
            let record = records.get(&node.id).ok_or_else(|| {
                PlacementDagError::WorkflowJournalMismatch(format!(
                    "node '{}' is missing from the journal",
                    node.id
                ))
            })?;
            if record.task_id != base_context.task_id
                || record.workflow_execution_id != workflow_id
                || record.skill_id != node.skill_id
                || record.skill_version != resolved_versions[&node.id]
            {
                return Err(PlacementDagError::WorkflowJournalMismatch(format!(
                    "node '{}' identity or skill version does not match the plan",
                    node.id
                )));
            }

            match record.status {
                WorkflowNodeStatus::Succeeded => {
                    if record.finished_at_unix_ms.is_none() {
                        return Err(PlacementDagError::WorkflowJournalMismatch(format!(
                            "successful node '{}' has no terminal timestamp",
                            node.id
                        )));
                    }
                    succeeded_nodes.insert(node.id.clone());
                    completed_nodes.push(node.id.clone());
                }
                WorkflowNodeStatus::Pending => {}
                status => {
                    return Err(PlacementDagError::UnresolvedNodeState {
                        node_id: node.id.clone(),
                        status,
                    });
                }
            }
        }

        completed_nodes.sort_by_key(|node_id| {
            records
                .get(node_id)
                .and_then(|record| record.finished_at_unix_ms)
                .unwrap_or_default()
        });

        for node in &plan.nodes {
            if succeeded_nodes.contains(&node.id)
                && node
                    .depends_on
                    .iter()
                    .any(|dependency| !succeeded_nodes.contains(dependency))
            {
                return Err(PlacementDagError::WorkflowJournalMismatch(format!(
                    "successful node '{}' has a dependency that is not successful",
                    node.id
                )));
            }
            if !succeeded_nodes.contains(&node.id) && !node.bindings.is_empty() {
                if !node.input.is_object() {
                    return Err(PlacementDagError::BindingInputMustBeObject(node.id.clone()));
                }
                for binding in &node.bindings {
                    if succeeded_nodes.contains(&binding.source_node)
                        && recovered_outputs
                            .get(&binding.source_node)
                            .and_then(|output| output.get(&binding.source_field))
                            .is_none()
                    {
                        return Err(PlacementDagError::BindingFieldMissing {
                            node: node.id.clone(),
                            source_node: binding.source_node.clone(),
                            field: binding.source_field.clone(),
                        });
                    }
                }
            }
        }

        let supplied_output_ids: HashSet<String> = recovered_outputs.keys().cloned().collect();
        if supplied_output_ids != succeeded_nodes {
            return Err(PlacementDagError::RecoveredOutputMismatch(
                "provide exactly one recovered output for every successful node and no others"
                    .to_owned(),
            ));
        }

        if budget.max_concurrency == 0 {
            return Err(PlacementDagError::ZeroBudgetConcurrency);
        }
        if plan.nodes.len() > budget.max_nodes {
            return Err(PlacementDagError::NodeBudgetExceeded {
                actual: plan.nodes.len(),
                maximum: budget.max_nodes,
            });
        }

        // Acquire the shared lease only after read-only validation, but before
        // changing the journal or dispatching any pending node.
        let lease_resource_id = format!("workflow-resume:{workflow_id}");
        let mut lease = match lease_store
            .acquire(&lease_resource_id, &lease_owner_id, now_unix_ms, lease_ttl)
            .map_err(|error| PlacementDagError::WorkflowResumeLeaseStore(error.to_string()))?
        {
            LeaseAcquireOutcome::Acquired(lease) => lease,
            LeaseAcquireOutcome::Held(held) => {
                return Err(PlacementDagError::WorkflowResumeLeaseHeld {
                    owner_id: held.owner_id,
                    expires_at_unix_ms: held.expires_at_unix_ms,
                });
            }
        };

        // Only after acquiring the atomic lease do we claim the workflow.
        let expected_workflow = workflow.clone();
        workflow.status = WorkflowStatus::Running;
        workflow.error = None;
        workflow.touch();
        if let Err(error) = journal.claim_workflow(
            &expected_workflow,
            workflow.clone(),
            &lease.owner_id,
            lease.fencing_token,
        ) {
            let _ = lease_store.release(&lease);
            return Err(map_journal_fence_error(error));
        }

        let latest_nodes = match journal.list_nodes(&workflow_id) {
            Ok(nodes) => nodes,
            Err(error) => {
                let _ = lease_store.release(&lease);
                return Err(error.into());
            }
        };
        let nodes_unchanged = latest_nodes.len() == records.len()
            && latest_nodes.iter().all(|latest| {
                records
                    .get(&latest.node_id)
                    .is_some_and(|validated| validated == latest)
            });
        if !nodes_unchanged {
            let _ = lease_store.release(&lease);
            return Err(PlacementDagError::WorkflowJournalMismatch(
                "node journal changed while acquiring the resume lease; repeat recovery validation"
                    .to_owned(),
            ));
        }

        let lease_control =
            WorkflowResumeLeaseControl::new(lease_store, lease.clone(), lease_ttl, now_unix_ms);
        let mut controls = DagExecutionControls::new(
            now_unix_ms,
            Some(journal),
            recovered_outputs,
            completed_nodes,
        );
        controls.expected_policy_version = current_policy_version;
        let execution_result = self
            .execute_with_resume_lease(plan, base_context, budget, controls, lease_control.clone())
            .await;
        if let Err(error) = lease_control.renew() {
            let _ = lease_store.release(&lease);
            return Err(error);
        }
        match lease_control.snapshot() {
            Ok(current_lease) => lease = current_lease,
            Err(error) => {
                let _ = lease_store.release(&lease);
                return Err(error);
            }
        }

        let result = match execution_result {
            Ok(report) => {
                workflow.finish(WorkflowStatus::Succeeded, None);
                save_workflow_record(journal, workflow, Some(&lease_control)).map(|()| report)
            }
            Err(error @ PlacementDagError::WorkflowResumeLeaseLost)
            | Err(error @ PlacementDagError::WorkflowResumeLeaseStore(_)) => {
                // A coordinator that no longer owns the lease must not publish
                // a terminal workflow state over the current owner's journal.
                Err(error)
            }
            Err(error) => {
                let status = match &error {
                    PlacementDagError::ExecutionTimedOut => WorkflowStatus::TimedOut,
                    PlacementDagError::ExecutionCancelled => WorkflowStatus::Cancelled,
                    _ => WorkflowStatus::Failed,
                };
                workflow.finish(status, Some(error.to_string()));
                match save_workflow_record(journal, workflow, Some(&lease_control)) {
                    Ok(()) => Err(error),
                    Err(store_error) => Err(store_error),
                }
            }
        };

        match lease_store.release(&lease) {
            Ok(true) => result,
            Ok(false) => Err(PlacementDagError::WorkflowResumeLeaseLost),
            Err(error) => Err(PlacementDagError::WorkflowResumeLeaseStore(
                error.to_string(),
            )),
        }
    }

    /// Execute a DAG and persist a value-free history record spanning local and
    /// remote nodes. Input/output payloads and permission grants are not stored.
    pub async fn execute_with_store(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
        now_unix_ms: u128,
        store: &dyn ExecutionStore,
    ) -> Result<PlacementDagReport, PlacementDagError> {
        let mut record = ExecutionRecord::running(
            base_context.task_id.clone(),
            base_context.execution_id.clone(),
            plan.nodes.len(),
        );
        store.save(record.clone())?;

        match self
            .execute_inner_with_controls(
                plan,
                base_context,
                budget,
                DagExecutionControls::new(now_unix_ms, None, BTreeMap::new(), Vec::new()),
            )
            .await
        {
            Ok(report) => {
                record.finish(ExecutionStatus::Succeeded, report.events.clone(), None);
                store.save(record)?;
                Ok(report)
            }
            Err(error) => {
                let status = match &error {
                    PlacementDagError::ExecutionTimedOut => ExecutionStatus::TimedOut,
                    PlacementDagError::ExecutionCancelled => ExecutionStatus::Cancelled,
                    _ => ExecutionStatus::Failed,
                };
                record.finish(status, Vec::new(), Some(error.to_string()));
                store.save(record)?;
                Err(error)
            }
        }
    }

    async fn execute_with_resume_lease(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
        mut controls: DagExecutionControls<'_>,
        lease_control: WorkflowResumeLeaseControl<'_>,
    ) -> Result<PlacementDagReport, PlacementDagError> {
        let cancellation = base_context.cancellation_token();
        controls.resume_lease = Some(lease_control.clone());

        let renewal_interval = (lease_control.ttl / 3).max(Duration::from_millis(1));
        let mut renewal = tokio::time::interval(renewal_interval);
        renewal.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Consume interval's immediate first tick; renew only after elapsed time.
        renewal.tick().await;

        let execution = self.execute_inner_with_controls(plan, base_context, budget, controls);
        tokio::pin!(execution);

        loop {
            tokio::select! {
                biased;
                result = &mut execution => {
                    if let Err(error) = lease_control.renew() {
                        cancellation.cancel();
                        return Err(error);
                    }
                    return result;
                }
                _ = renewal.tick() => {
                    if let Err(error) = lease_control.renew() {
                        cancellation.cancel();
                        return Err(error);
                    }
                }
            }
        }
    }

    async fn execute_inner_with_controls(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
        mut controls: DagExecutionControls<'_>,
    ) -> Result<PlacementDagReport, PlacementDagError> {
        if budget.max_concurrency == 0 {
            return Err(PlacementDagError::ZeroBudgetConcurrency);
        }
        if plan.nodes.len() > budget.max_nodes {
            return Err(PlacementDagError::NodeBudgetExceeded {
                actual: plan.nodes.len(),
                maximum: budget.max_nodes,
            });
        }
        plan.validate()?;

        let cancellation = base_context.cancellation_token();
        if controls.expected_policy_version.is_none() {
            controls.expected_policy_version = self.dispatcher.policy_version();
        }
        controls.budget_concurrency = budget.max_concurrency;
        controls.deadline_unix_ms = budget
            .timeout
            .map(|timeout| controls.now_unix_ms.saturating_add(timeout.as_millis()));
        let execution = self.execute_inner(plan, base_context, controls);
        tokio::pin!(execution);

        if let Some(timeout) = budget.timeout {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    cancellation.cancel();
                    Err(PlacementDagError::ExecutionCancelled)
                }
                result = tokio::time::timeout(timeout, &mut execution) => {
                    match result {
                        Ok(result) => result,
                        Err(_) => {
                            cancellation.cancel();
                            Err(PlacementDagError::ExecutionTimedOut)
                        }
                    }
                }
            }
        } else {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    cancellation.cancel();
                    Err(PlacementDagError::ExecutionCancelled)
                }
                result = &mut execution => result,
            }
        }
    }

    async fn execute_inner(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        controls: DagExecutionControls<'_>,
    ) -> Result<PlacementDagReport, PlacementDagError> {
        let DagExecutionControls {
            budget_concurrency,
            now_unix_ms,
            deadline_unix_ms,
            journal,
            initial_outputs,
            completed_nodes,
            resume_lease,
            expected_policy_version,
        } = controls;
        let node_count = plan.nodes.len();
        let mut nodes: HashMap<String, crate::ExecutionNode> = plan
            .nodes
            .into_iter()
            .map(|node| (node.id.clone(), node))
            .collect();
        let mut indegree: HashMap<String, usize> = nodes
            .iter()
            .map(|(id, node)| (id.clone(), node.depends_on.len()))
            .collect();
        let mut dependents: HashMap<String, Vec<String>> = HashMap::new();

        for node in nodes.values() {
            for dependency in &node.depends_on {
                dependents
                    .entry(dependency.clone())
                    .or_default()
                    .push(node.id.clone());
            }
        }

        let completed_set: HashSet<String> = completed_nodes.iter().cloned().collect();
        let mut outputs = initial_outputs;
        let mut placements = BTreeMap::new();
        if let Some(journal) = journal {
            for completed_id in &completed_nodes {
                if let Some(record) = journal.get_node(&base_context.execution_id, completed_id)? {
                    let location = record.location.clone().or_else(|| {
                        record.remote_attempt.as_ref().map(|attempt| {
                            format!(
                                "remote:{}:fence:{}",
                                attempt.worker_id, attempt.fencing_token
                            )
                        })
                    });
                    if let Some(location) = location {
                        if let Some(placement) = parse_execution_location(&location) {
                            placements.insert(completed_id.clone(), placement);
                        }
                    }
                }
            }
        }
        let mut completion_order = completed_nodes;
        // Seed dependency counts from nodes whose successful outcomes were
        // independently verified and whose outputs were supplied by the host.
        for completed_id in &completion_order {
            if let Some(children) = dependents.get(completed_id) {
                for child in children {
                    let degree = indegree.get_mut(child).expect("child indexed");
                    *degree = degree.saturating_sub(1);
                }
            }
        }
        let mut ready: VecDeque<String> = indegree
            .iter()
            .filter_map(|(id, degree)| {
                (*degree == 0 && !completed_set.contains(id)).then_some(id.clone())
            })
            .collect();
        let mut events = Vec::with_capacity(node_count * 2);
        let mut started_at: HashMap<String, Instant> = HashMap::new();
        type NodeFuture<'a> = Pin<
            Box<
                dyn Future<
                        Output = (
                            String,
                            String,
                            Result<crate::ExecutionPlacementResult, ExecutionDispatchError>,
                        ),
                    > + Send
                    + 'a,
            >,
        >;
        let mut running: Vec<NodeFuture<'_>> = Vec::new();
        let concurrency = plan.max_concurrency.min(budget_concurrency);

        while completion_order.len() < node_count {
            while running.len() < concurrency {
                let Some(node_id) = ready.pop_front() else {
                    break;
                };
                if let Some(expected) = expected_policy_version {
                    let actual = self.dispatcher.policy_version();
                    if actual != Some(expected) {
                        return Err(PlacementDagError::PolicyChangedDuringExecution {
                            expected,
                            actual,
                        });
                    }
                }
                if let Some(lease) = &resume_lease {
                    lease.renew()?;
                }
                let node = nodes.remove(&node_id).expect("ready node exists");
                let input = resolve_input(&node, &outputs)?;
                let mut context = base_context.clone();
                context.execution_id = format!("{}:{}", base_context.execution_id, node.id);
                if let Some(expected) = expected_policy_version {
                    context.expected_policy_version = Some(expected);
                }

                // A workflow-level key is namespaced per node, so distinct
                // side-effecting nodes cannot accidentally share one key.
                if let Some(key) = base_context.idempotency_key.as_deref() {
                    context.idempotency_key = Some(format!("{key}:{}", node.id));
                }

                let skill_version = match node.skill_version.clone() {
                    Some(version) => version,
                    None => self.dispatcher.skill_version(&node.skill_id)?,
                };
                if let Some(journal) = journal {
                    if let Some(mut workflow) = journal.get_workflow(&base_context.execution_id)? {
                        workflow.touch();
                        save_workflow_record(journal, workflow, resume_lease.as_ref())?;
                    }
                    let mut node_record = journal
                        .get_node(&base_context.execution_id, &node.id)?
                        .ok_or_else(|| {
                        PlacementDagError::History(ExecutionStoreError::new(
                            "workflow node journal entry missing",
                        ))
                    })?;
                    node_record.mark_running();
                    save_node_record(journal, node_record, resume_lease.as_ref())?;
                }
                let request = crate::ExecutionPlacementRequest {
                    skill_id: node.skill_id.clone(),
                    skill_version,
                    node_id: node.id.clone(),
                    context,
                    input,
                    now_unix_ms,
                    lease_ttl: self.lease_ttl,
                    deadline_unix_ms,
                };
                let dispatcher = self.dispatcher;
                events.push(ExecutionEvent {
                    node_id: node.id.clone(),
                    skill_id: node.skill_id.clone(),
                    kind: ExecutionEventKind::Started,
                    elapsed_millis: None,
                });
                started_at.insert(node.id.clone(), Instant::now());
                let task_node_id = node.id.clone();
                let skill_id = node.skill_id;
                let observer_workflow_id = base_context.execution_id.clone();
                let observer_node_id = node.id;
                let observer_journal = journal;
                let observer_resume_lease = resume_lease.clone();

                running.push(Box::pin(async move {
                    let result = if let Some(journal) = observer_journal {
                        let observer = WorkflowJournalRemoteObserver {
                            journal,
                            workflow_execution_id: observer_workflow_id,
                            node_id: observer_node_id,
                            resume_lease: observer_resume_lease,
                        };
                        dispatcher
                            .execute_with_observer(request, Some(&observer))
                            .await
                    } else {
                        dispatcher.execute(request).await
                    };
                    (task_node_id, skill_id, result)
                }));
            }

            let Some((node_id, skill_id, result)) = next_completed(&mut running).await else {
                return Err(PlacementDagError::SchedulerStalled);
            };
            if let Some(lease) = &resume_lease {
                lease.renew()?;
            }
            let result = match result {
                Ok(result) => result,
                Err(error) => {
                    if let Some(journal) = journal {
                        if let Some(mut node_record) =
                            journal.get_node(&base_context.execution_id, &node_id)?
                        {
                            let status = match &error {
                                ExecutionDispatchError::Runtime(_) => WorkflowNodeStatus::Failed,
                                ExecutionDispatchError::Distributed(
                                    crate::DistributedExecutionError::RemoteSkillFailed { .. }
                                    | crate::DistributedExecutionError::AttemptObserver(_),
                                ) => WorkflowNodeStatus::Failed,
                                _ => WorkflowNodeStatus::OutcomeUnknown,
                            };
                            node_record.finish(status, None, Some(error.to_string()));
                            save_node_record(journal, node_record, resume_lease.as_ref())?;
                        }
                    }
                    return Err(PlacementDagError::Dispatch(error));
                }
            };

            let elapsed_millis = started_at
                .remove(&node_id)
                .map(|started| started.elapsed().as_millis());
            events.push(ExecutionEvent {
                node_id: node_id.clone(),
                skill_id,
                kind: ExecutionEventKind::Succeeded,
                elapsed_millis,
            });
            let location_label = match &result.location {
                ExecutionLocation::Local => "local".to_owned(),
                ExecutionLocation::Remote {
                    worker_id,
                    fencing_token,
                } => {
                    format!("remote:{worker_id}:fence:{fencing_token}")
                }
            };
            if let Some(journal) = journal {
                if let Some(mut workflow) = journal.get_workflow(&base_context.execution_id)? {
                    workflow.touch();
                    save_workflow_record(journal, workflow, resume_lease.as_ref())?;
                }
                let mut node_record = journal
                    .get_node(&base_context.execution_id, &node_id)?
                    .ok_or_else(|| {
                        PlacementDagError::History(ExecutionStoreError::new(
                            "workflow node journal entry missing",
                        ))
                    })?;
                node_record.finish(WorkflowNodeStatus::Succeeded, Some(location_label), None);
                save_node_record(journal, node_record, resume_lease.as_ref())?;
            }
            placements.insert(node_id.clone(), result.location);
            outputs.insert(node_id.clone(), result.output);
            completion_order.push(node_id.clone());

            if let Some(children) = dependents.get(&node_id) {
                for child in children {
                    let degree = indegree.get_mut(child).expect("child indexed");
                    *degree -= 1;
                    if *degree == 0 {
                        ready.push_back(child.clone());
                    }
                }
            }
        }

        Ok(PlacementDagReport {
            outputs,
            completion_order,
            events,
            placements,
        })
    }
}

async fn next_completed<'a, T: Send + 'a>(
    futures: &mut Vec<Pin<Box<dyn Future<Output = T> + Send + 'a>>>,
) -> Option<T> {
    poll_fn(|context| {
        let mut index = 0;
        while index < futures.len() {
            match futures[index].as_mut().poll(context) {
                Poll::Ready(output) => {
                    let _completed = futures.swap_remove(index);
                    return Poll::Ready(Some(output));
                }
                Poll::Pending => index += 1,
            }
        }

        if futures.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    })
    .await
}

fn plan_fingerprint(
    plan: &ExecutionPlan,
    resolved_versions: &BTreeMap<String, String>,
) -> Result<String, PlacementDagError> {
    let mut nodes = Vec::with_capacity(plan.nodes.len());
    for node in &plan.nodes {
        let mut dependencies = node.depends_on.clone();
        dependencies.sort();
        let mut bindings = node
            .bindings
            .iter()
            .map(|binding| {
                serde_json::json!({
                    "target_field": binding.target_field,
                    "source_node": binding.source_node,
                    "source_field": binding.source_field,
                })
            })
            .collect::<Vec<_>>();
        bindings.sort_by(|left, right| {
            left["target_field"]
                .as_str()
                .cmp(&right["target_field"].as_str())
        });
        let version = resolved_versions.get(&node.id).ok_or_else(|| {
            PlacementDagError::WorkflowJournalMismatch(format!(
                "resolved skill version missing for node '{}'",
                node.id
            ))
        })?;
        nodes.push(serde_json::json!({
            "id": node.id,
            "skill_id": node.skill_id,
            "skill_version": version,
            "input": node.input,
            "depends_on": dependencies,
            "bindings": bindings,
        }));
    }
    nodes.sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
    let canonical = serde_json::to_vec(&serde_json::json!({
        "max_concurrency": plan.max_concurrency,
        "nodes": nodes,
    }))
    .map_err(|error| {
        PlacementDagError::History(ExecutionStoreError::new(format!(
            "could not fingerprint execution plan: {error}"
        )))
    })?;

    // Stable FNV-1a 64-bit fingerprint. This is an identity checksum, not a
    // cryptographic integrity or authenticity mechanism.
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in canonical {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    Ok(format!("fnv1a64:{hash:016x}"))
}

fn parse_execution_location(value: &str) -> Option<ExecutionLocation> {
    if value == "local" {
        return Some(ExecutionLocation::Local);
    }
    let remote = value.strip_prefix("remote:")?;
    let (worker_id, fencing_token) = remote.rsplit_once(":fence:")?;
    if worker_id.is_empty() {
        return None;
    }
    let fencing_token = fencing_token.parse().ok()?;
    Some(ExecutionLocation::Remote {
        worker_id: worker_id.to_owned(),
        fencing_token,
    })
}

fn resolve_input(
    node: &crate::ExecutionNode,
    outputs: &BTreeMap<String, Value>,
) -> Result<Value, PlacementDagError> {
    if node.bindings.is_empty() {
        return Ok(node.input.clone());
    }

    let mut input = node.input.clone();
    let object = input
        .as_object_mut()
        .ok_or_else(|| PlacementDagError::BindingInputMustBeObject(node.id.clone()))?;

    for binding in &node.bindings {
        let source = outputs.get(&binding.source_node).ok_or_else(|| {
            PlacementDagError::BindingSourceMissing {
                node: node.id.clone(),
                source_node: binding.source_node.clone(),
            }
        })?;
        let value = source.get(&binding.source_field).cloned().ok_or_else(|| {
            PlacementDagError::BindingFieldMissing {
                node: node.id.clone(),
                source_node: binding.source_node.clone(),
                field: binding.source_field.clone(),
            }
        })?;
        object.insert(binding.target_field.clone(), value);
    }

    Ok(input)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExecutionEngine;
    use async_trait::async_trait;
    use dco_core::{ExecutionMode, Skill, SkillError, SkillManifest};
    use dco_registry::SkillRegistry;
    use dco_security::{AllowListPolicy, IdentityPolicy, VersionedIdentityPolicy};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct EchoSkill;

    #[async_trait]
    impl Skill for EchoSkill {
        fn manifest(&self) -> SkillManifest {
            SkillManifest::new(
                "test.echo",
                "Returns its input unchanged.",
                "1.2.3",
                ExecutionMode::Deterministic,
                Vec::new(),
            )
        }

        async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
            Ok(input)
        }
    }

    fn engine() -> ExecutionEngine {
        let registry = std::sync::Arc::new(SkillRegistry::new());
        registry.register(std::sync::Arc::new(EchoSkill)).unwrap();
        let policy = std::sync::Arc::new(AllowListPolicy::new(Vec::<String>::new()));
        ExecutionEngine::new(registry, policy)
    }

    #[derive(Default)]
    struct TestJournal {
        workflows: std::sync::Mutex<HashMap<String, WorkflowJournalRecord>>,
        nodes: std::sync::Mutex<HashMap<(String, String), WorkflowNodeRecord>>,
    }

    impl WorkflowJournalStore for TestJournal {
        fn save_workflow(&self, record: WorkflowJournalRecord) -> Result<(), ExecutionStoreError> {
            let mut workflows = self
                .workflows
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
            if record.coordinator_id.is_some()
                || record.fencing_token.is_some()
                || workflows
                    .get(&record.execution_id)
                    .is_some_and(|current| current.coordinator_id.is_some())
            {
                return Err(ExecutionStoreError::new(
                    "workflow is coordinator-owned; use a fenced journal write",
                ));
            }
            workflows.insert(record.execution_id.clone(), record);
            Ok(())
        }

        fn claim_workflow(
            &self,
            expected: &WorkflowJournalRecord,
            mut record: WorkflowJournalRecord,
            coordinator_id: &str,
            fencing_token: u64,
        ) -> Result<(), WorkflowJournalFenceError> {
            if coordinator_id.trim().is_empty() || fencing_token == 0 {
                return Err(WorkflowJournalFenceError::StaleCoordinator);
            }
            let mut workflows = self.workflows.lock().map_err(|e| {
                WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
            })?;
            let current = workflows
                .get(&record.execution_id)
                .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
            if current != expected
                || current.task_id != record.task_id
                || current.node_count != record.node_count
                || current
                    .fencing_token
                    .is_some_and(|current| current >= fencing_token)
            {
                return Err(WorkflowJournalFenceError::StaleCoordinator);
            }
            record.coordinator_id = Some(coordinator_id.to_owned());
            record.fencing_token = Some(fencing_token);
            workflows.insert(record.execution_id.clone(), record);
            Ok(())
        }

        fn save_workflow_fenced(
            &self,
            mut record: WorkflowJournalRecord,
            coordinator_id: &str,
            fencing_token: u64,
        ) -> Result<(), WorkflowJournalFenceError> {
            let mut workflows = self.workflows.lock().map_err(|e| {
                WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
            })?;
            let current = workflows
                .get(&record.execution_id)
                .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
            if current.coordinator_id.as_deref() != Some(coordinator_id)
                || current.fencing_token != Some(fencing_token)
                || current.task_id != record.task_id
                || current.node_count != record.node_count
            {
                return Err(WorkflowJournalFenceError::StaleCoordinator);
            }
            record.coordinator_id = Some(coordinator_id.to_owned());
            record.fencing_token = Some(fencing_token);
            workflows.insert(record.execution_id.clone(), record);
            Ok(())
        }

        fn save_node_fenced(
            &self,
            mut record: WorkflowNodeRecord,
            coordinator_id: &str,
            fencing_token: u64,
        ) -> Result<(), WorkflowJournalFenceError> {
            let workflows = self.workflows.lock().map_err(|e| {
                WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
            })?;
            let current = workflows
                .get(&record.workflow_execution_id)
                .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
            if current.coordinator_id.as_deref() != Some(coordinator_id)
                || current.fencing_token != Some(fencing_token)
                || current.task_id != record.task_id
            {
                return Err(WorkflowJournalFenceError::StaleCoordinator);
            }
            record.coordinator_id = Some(coordinator_id.to_owned());
            record.fencing_token = Some(fencing_token);
            self.nodes
                .lock()
                .map_err(|e| {
                    WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
                })?
                .insert(
                    (record.workflow_execution_id.clone(), record.node_id.clone()),
                    record,
                );
            Ok(())
        }

        fn get_workflow(
            &self,
            id: &str,
        ) -> Result<Option<WorkflowJournalRecord>, ExecutionStoreError> {
            Ok(self
                .workflows
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?
                .get(id)
                .cloned())
        }

        fn list_workflows(&self) -> Result<Vec<WorkflowJournalRecord>, ExecutionStoreError> {
            Ok(self
                .workflows
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?
                .values()
                .cloned()
                .collect())
        }

        fn save_node(&self, record: WorkflowNodeRecord) -> Result<(), ExecutionStoreError> {
            let workflows = self
                .workflows
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
            if record.coordinator_id.is_some()
                || record.fencing_token.is_some()
                || workflows
                    .get(&record.workflow_execution_id)
                    .is_some_and(|workflow| workflow.coordinator_id.is_some())
            {
                return Err(ExecutionStoreError::new(
                    "workflow is coordinator-owned; use a fenced or reconciliation write",
                ));
            }
            self.nodes
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?
                .insert(
                    (record.workflow_execution_id.clone(), record.node_id.clone()),
                    record,
                );
            Ok(())
        }

        fn save_node_reconciled(
            &self,
            expected_workflow: &WorkflowJournalRecord,
            expected_node: &WorkflowNodeRecord,
            record: WorkflowNodeRecord,
        ) -> Result<(), ExecutionStoreError> {
            if expected_workflow.execution_id != expected_node.workflow_execution_id
                || expected_workflow.task_id != expected_node.task_id
                || record.workflow_execution_id != expected_node.workflow_execution_id
                || record.task_id != expected_node.task_id
                || record.node_id != expected_node.node_id
                || record.skill_id != expected_node.skill_id
                || record.skill_version != expected_node.skill_version
                || record.attempt != expected_node.attempt
                || record.started_at_unix_ms != expected_node.started_at_unix_ms
                || record.remote_attempt != expected_node.remote_attempt
                || record.coordinator_id != expected_node.coordinator_id
                || record.fencing_token != expected_node.fencing_token
                || !matches!(
                    expected_node.status,
                    WorkflowNodeStatus::Running | WorkflowNodeStatus::OutcomeUnknown
                )
                || !matches!(
                    record.status,
                    WorkflowNodeStatus::Succeeded | WorkflowNodeStatus::Failed
                )
                || record.finished_at_unix_ms.is_none()
                || record
                    .reconciliation_evidence
                    .as_deref()
                    .is_none_or(|evidence| evidence.trim().is_empty())
            {
                return Err(ExecutionStoreError::new(
                    "invalid compare-and-swap reconciliation snapshot",
                ));
            }
            let workflows = self
                .workflows
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
            let workflow = workflows
                .get(&expected_workflow.execution_id)
                .ok_or_else(|| ExecutionStoreError::new("workflow not found"))?;
            let key = (
                expected_node.workflow_execution_id.clone(),
                expected_node.node_id.clone(),
            );
            let mut nodes = self
                .nodes
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
            let current = nodes
                .get(&key)
                .ok_or_else(|| ExecutionStoreError::new("workflow node not found"))?;
            if workflow != expected_workflow || current != expected_node {
                return Err(ExecutionStoreError::new(
                    "workflow or node changed during reconciliation",
                ));
            }
            nodes.insert(key, record);
            Ok(())
        }

        fn get_node(
            &self,
            workflow_id: &str,
            node_id: &str,
        ) -> Result<Option<WorkflowNodeRecord>, ExecutionStoreError> {
            Ok(self
                .nodes
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?
                .get(&(workflow_id.to_owned(), node_id.to_owned()))
                .cloned())
        }

        fn list_nodes(
            &self,
            workflow_id: &str,
        ) -> Result<Vec<WorkflowNodeRecord>, ExecutionStoreError> {
            Ok(self
                .nodes
                .lock()
                .map_err(|e| ExecutionStoreError::new(e.to_string()))?
                .values()
                .filter(|node| node.workflow_execution_id == workflow_id)
                .cloned()
                .collect())
        }
    }

    #[derive(Default)]
    struct TestLeaseState {
        leases: HashMap<String, ExecutionLease>,
        fencing: HashMap<String, u64>,
    }

    #[derive(Default)]
    struct TestLeaseStore {
        state: std::sync::Mutex<TestLeaseState>,
        renewals: AtomicUsize,
    }

    impl TestLeaseStore {
        fn force_takeover(
            &self,
            resource_id: &str,
            owner_id: &str,
            now_unix_ms: u128,
            ttl: Duration,
        ) -> Result<ExecutionLease, crate::ReliabilityStoreError> {
            let mut state = self
                .state
                .lock()
                .map_err(|error| crate::ReliabilityStoreError::new(error.to_string()))?;
            let fencing_token = state
                .fencing
                .get(resource_id)
                .copied()
                .unwrap_or_default()
                .saturating_add(1);
            state.fencing.insert(resource_id.to_owned(), fencing_token);
            let lease = ExecutionLease {
                resource_id: resource_id.to_owned(),
                owner_id: owner_id.to_owned(),
                expires_at_unix_ms: now_unix_ms.saturating_add(ttl.as_millis()),
                fencing_token,
            };
            state.leases.insert(resource_id.to_owned(), lease.clone());
            Ok(lease)
        }
    }

    impl ExecutionLeaseStore for TestLeaseStore {
        fn acquire(
            &self,
            resource_id: &str,
            owner_id: &str,
            now_unix_ms: u128,
            ttl: Duration,
        ) -> Result<LeaseAcquireOutcome, crate::ReliabilityStoreError> {
            if ttl.is_zero() || owner_id.trim().is_empty() {
                return Err(crate::ReliabilityStoreError::new("invalid test lease"));
            }
            let mut state = self
                .state
                .lock()
                .map_err(|error| crate::ReliabilityStoreError::new(error.to_string()))?;
            if let Some(current) = state.leases.get(resource_id) {
                if current.expires_at_unix_ms > now_unix_ms {
                    return Ok(LeaseAcquireOutcome::Held(current.clone()));
                }
            }
            let fencing_token = state
                .fencing
                .get(resource_id)
                .copied()
                .unwrap_or_default()
                .saturating_add(1);
            state.fencing.insert(resource_id.to_owned(), fencing_token);
            let lease = ExecutionLease {
                resource_id: resource_id.to_owned(),
                owner_id: owner_id.to_owned(),
                expires_at_unix_ms: now_unix_ms.saturating_add(ttl.as_millis()),
                fencing_token,
            };
            state.leases.insert(resource_id.to_owned(), lease.clone());
            Ok(LeaseAcquireOutcome::Acquired(lease))
        }

        fn renew(
            &self,
            lease: &ExecutionLease,
            now_unix_ms: u128,
            ttl: Duration,
        ) -> Result<Option<ExecutionLease>, crate::ReliabilityStoreError> {
            let mut state = self
                .state
                .lock()
                .map_err(|error| crate::ReliabilityStoreError::new(error.to_string()))?;
            let Some(current) = state.leases.get(&lease.resource_id) else {
                return Ok(None);
            };
            if current.owner_id != lease.owner_id
                || current.fencing_token != lease.fencing_token
                || current.expires_at_unix_ms <= now_unix_ms
            {
                return Ok(None);
            }
            self.renewals.fetch_add(1, Ordering::SeqCst);
            let renewed = ExecutionLease {
                expires_at_unix_ms: now_unix_ms.saturating_add(ttl.as_millis()),
                ..current.clone()
            };
            state
                .leases
                .insert(lease.resource_id.clone(), renewed.clone());
            Ok(Some(renewed))
        }

        fn release(&self, lease: &ExecutionLease) -> Result<bool, crate::ReliabilityStoreError> {
            let mut state = self
                .state
                .lock()
                .map_err(|error| crate::ReliabilityStoreError::new(error.to_string()))?;
            let matches = state.leases.get(&lease.resource_id).is_some_and(|current| {
                current.owner_id == lease.owner_id && current.fencing_token == lease.fencing_token
            });
            if matches {
                state.leases.remove(&lease.resource_id);
            }
            Ok(matches)
        }
    }

    struct SlowEchoSkill;

    #[async_trait]
    impl Skill for SlowEchoSkill {
        fn manifest(&self) -> SkillManifest {
            SkillManifest::new(
                "test.echo",
                "Returns its input unchanged after a short delay.",
                "1.2.3",
                ExecutionMode::Deterministic,
                Vec::new(),
            )
        }

        async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
            tokio::time::sleep(Duration::from_millis(450)).await;
            Ok(input)
        }
    }

    #[tokio::test]
    async fn runs_dependency_chain_and_resolves_outputs_through_dispatcher() {
        let engine = engine();
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let plan = ExecutionPlan::new(vec![
            crate::ExecutionNode::new("source", "test.echo", json!({"message":"hello"})),
            crate::ExecutionNode::new("consumer", "test.echo", json!({}))
                .depends_on("source")
                .bind("message", "source", "message"),
        ]);

        let report = scheduler
            .execute(
                plan,
                SkillContext::new("task-1", "execution-1", Vec::new()),
                ExecutionBudget::new(8, 2),
                1_000,
            )
            .await
            .unwrap();

        assert_eq!(report.outputs["consumer"], json!({"message":"hello"}));
        assert_eq!(report.completion_order.len(), 2);
        assert_eq!(report.placements["source"], ExecutionLocation::Local);
        assert_eq!(report.placements["consumer"], ExecutionLocation::Local);
    }

    #[tokio::test]
    async fn rejects_invalid_plan_before_dispatch() {
        let engine = engine();
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let plan = ExecutionPlan::new(vec![
            crate::ExecutionNode::new("a", "test.echo", json!({})).depends_on("b"),
            crate::ExecutionNode::new("b", "test.echo", json!({})).depends_on("a"),
        ]);

        assert!(matches!(
            scheduler
                .execute(
                    plan,
                    SkillContext::new("task-1", "execution-1", Vec::new()),
                    ExecutionBudget::new(8, 2),
                    1_000,
                )
                .await,
            Err(PlacementDagError::InvalidPlan(PlanError::CycleDetected))
        ));
    }

    #[tokio::test]
    async fn journaled_execution_persists_workflow_and_node_terminal_states() {
        let engine = engine();
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let journal = TestJournal::default();
        let plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "echo",
            "test.echo",
            json!({"message":"hello"}),
        )]);

        let report = scheduler
            .execute_with_journal(
                plan,
                SkillContext::new("task-journal", "workflow-journal", Vec::new()),
                ExecutionBudget::new(4, 1),
                1_000,
                &journal,
            )
            .await
            .unwrap();

        assert_eq!(report.outputs["echo"], json!({"message":"hello"}));
        assert_eq!(
            journal
                .get_workflow("workflow-journal")
                .unwrap()
                .unwrap()
                .status,
            WorkflowStatus::Succeeded
        );
        let node = journal
            .get_node("workflow-journal", "echo")
            .unwrap()
            .unwrap();
        assert_eq!(node.status, WorkflowNodeStatus::Succeeded);
        assert_eq!(node.attempt, 1);
        assert_eq!(node.location.as_deref(), Some("local"));
    }

    #[test]
    fn remote_attempt_identity_is_persisted_before_dispatch_and_builds_status_query() {
        let journal = TestJournal::default();
        journal
            .save_workflow(WorkflowJournalRecord::running("task-a", "workflow-a", 1))
            .unwrap();
        journal
            .save_node(WorkflowNodeRecord::pending(
                "task-a",
                "workflow-a",
                "node-a",
                "demo.echo",
                "1.0.0",
            ))
            .unwrap();

        let observer = WorkflowJournalRemoteObserver {
            journal: &journal,
            workflow_execution_id: "workflow-a".into(),
            node_id: "node-a".into(),
            resume_lease: None,
        };
        observer
            .on_lease_acquired(&RemoteExecutionIdentity {
                protocol_version: crate::WORKER_PROTOCOL_VERSION,
                worker_id: "worker-a".into(),
                execution_id: "workflow-a:node-a".into(),
                lease_resource_id: "execution:workflow-a:node-a".into(),
                fencing_token: 42,
            })
            .unwrap();

        let node = journal.get_node("workflow-a", "node-a").unwrap().unwrap();
        let query = node.remote_status_query().unwrap();
        assert_eq!(query.worker_id, "worker-a");
        assert_eq!(
            query.request.protocol_version,
            crate::WORKER_PROTOCOL_VERSION
        );
        assert_eq!(query.request.execution_id, "workflow-a:node-a");
        assert_eq!(
            query.request.lease_resource_id,
            "execution:workflow-a:node-a"
        );
        assert_eq!(query.request.fencing_token, 42);
    }

    #[tokio::test]
    async fn resumes_only_pending_nodes_using_host_recovered_outputs() {
        let engine = engine();
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let journal = TestJournal::default();
        let lease_store = TestLeaseStore::default();
        let plan = ExecutionPlan::new(vec![
            crate::ExecutionNode::new("source", "test.echo", json!({"message":"original"})),
            crate::ExecutionNode::new("consumer", "test.echo", json!({}))
                .depends_on("source")
                .bind("message", "source", "message"),
        ]);
        let versions = BTreeMap::from([
            ("source".to_owned(), "1.2.3".to_owned()),
            ("consumer".to_owned(), "1.2.3".to_owned()),
        ]);
        let fingerprint = plan_fingerprint(&plan, &versions).unwrap();
        let mut workflow = WorkflowJournalRecord::running("task-resume", "workflow-resume", 2);
        workflow.updated_at_unix_ms = 10;
        workflow.plan_fingerprint = Some(fingerprint);
        journal.save_workflow(workflow).unwrap();

        let mut source = WorkflowNodeRecord::pending(
            "task-resume",
            "workflow-resume",
            "source",
            "test.echo",
            "1.2.3",
        );
        source.attempt = 1;
        source.started_at_unix_ms = Some(10);
        source.finish(WorkflowNodeStatus::Succeeded, Some("local".into()), None);
        journal.save_node(source).unwrap();
        journal
            .save_node(WorkflowNodeRecord::pending(
                "task-resume",
                "workflow-resume",
                "consumer",
                "test.echo",
                "1.2.3",
            ))
            .unwrap();

        let recovered_outputs =
            BTreeMap::from([("source".to_owned(), json!({"message":"recovered"}))]);
        let report = scheduler
            .resume_with_journal(
                plan,
                SkillContext::new("task-resume", "workflow-resume", Vec::new()),
                ExecutionBudget::new(4, 1),
                100_000,
                WorkflowResumeOptions {
                    stale_after: Duration::from_secs(1),
                    journal: &journal,
                    recovered_outputs,
                    lease_store: &lease_store,
                    lease_owner_id: "coordinator-a".to_owned(),
                    lease_ttl: Duration::from_secs(5),
                },
            )
            .await
            .unwrap();

        assert_eq!(report.outputs["source"], json!({"message":"recovered"}));
        assert_eq!(report.outputs["consumer"], json!({"message":"recovered"}));
        assert_eq!(report.placements["source"], ExecutionLocation::Local);
        assert!(report.completion_order.contains(&"source".to_owned()));
        assert!(report.completion_order.contains(&"consumer".to_owned()));
        assert!(
            lease_store.renewals.load(Ordering::SeqCst) >= 1,
            "lease must be checked again before the workflow is finalized"
        );
        let next_lease = lease_store
            .acquire(
                "workflow-resume:workflow-resume",
                "coordinator-b",
                100_001,
                Duration::from_secs(5),
            )
            .unwrap();
        assert!(
            matches!(next_lease, LeaseAcquireOutcome::Acquired(ref lease) if lease.fencing_token == 2),
            "successful resume must release its lease and preserve fencing progression"
        );

        let source_after = journal
            .get_node("workflow-resume", "source")
            .unwrap()
            .unwrap();
        let consumer_after = journal
            .get_node("workflow-resume", "consumer")
            .unwrap()
            .unwrap();
        assert_eq!(source_after.attempt, 1, "successful node must not replay");
        assert_eq!(consumer_after.attempt, 1, "pending node executes once");
        assert_eq!(consumer_after.status, WorkflowNodeStatus::Succeeded);
        assert_eq!(
            journal
                .get_workflow("workflow-resume")
                .unwrap()
                .unwrap()
                .status,
            WorkflowStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn refuses_concurrent_resume_when_another_coordinator_holds_the_lease() {
        let engine = engine();
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let journal = TestJournal::default();
        let lease_store = TestLeaseStore::default();
        let plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "echo",
            "test.echo",
            json!({"message":"hello"}),
        )]);
        let versions = BTreeMap::from([("echo".to_owned(), "1.2.3".to_owned())]);
        let mut workflow = WorkflowJournalRecord::running("task-lock", "workflow-lock", 1);
        workflow.status = WorkflowStatus::Failed;
        workflow.plan_fingerprint = Some(plan_fingerprint(&plan, &versions).unwrap());
        journal.save_workflow(workflow).unwrap();
        journal
            .save_node(WorkflowNodeRecord::pending(
                "task-lock",
                "workflow-lock",
                "echo",
                "test.echo",
                "1.2.3",
            ))
            .unwrap();

        assert!(matches!(
            lease_store
                .acquire(
                    "workflow-resume:workflow-lock",
                    "coordinator-a",
                    100_000,
                    Duration::from_secs(5),
                )
                .unwrap(),
            LeaseAcquireOutcome::Acquired(_)
        ));

        let result = scheduler
            .resume_with_journal(
                plan,
                SkillContext::new("task-lock", "workflow-lock", Vec::new()),
                ExecutionBudget::new(4, 1),
                100_000,
                WorkflowResumeOptions {
                    stale_after: Duration::from_secs(1),
                    journal: &journal,
                    recovered_outputs: BTreeMap::new(),
                    lease_store: &lease_store,
                    lease_owner_id: "coordinator-b".to_owned(),
                    lease_ttl: Duration::from_secs(5),
                },
            )
            .await;

        assert!(matches!(
            result,
            Err(PlacementDagError::WorkflowResumeLeaseHeld {
                owner_id,
                ..
            }) if owner_id == "coordinator-a"
        ));
        assert_eq!(
            journal
                .get_workflow("workflow-lock")
                .unwrap()
                .unwrap()
                .status,
            WorkflowStatus::Failed,
            "a blocked resumer must not mutate workflow state"
        );
        assert_eq!(
            journal
                .get_node("workflow-lock", "echo")
                .unwrap()
                .unwrap()
                .attempt,
            0,
            "a blocked resumer must not dispatch nodes"
        );
    }

    #[tokio::test]
    async fn renews_workflow_lease_while_pending_nodes_execute() {
        let registry = std::sync::Arc::new(SkillRegistry::new());
        registry
            .register(std::sync::Arc::new(SlowEchoSkill))
            .unwrap();
        let engine = ExecutionEngine::new(
            registry,
            std::sync::Arc::new(AllowListPolicy::new(Vec::<String>::new())),
        );
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let journal = TestJournal::default();
        let lease_store = TestLeaseStore::default();
        let plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "echo",
            "test.echo",
            json!({"message":"hello"}),
        )]);
        let versions = BTreeMap::from([("echo".to_owned(), "1.2.3".to_owned())]);
        let mut workflow = WorkflowJournalRecord::running("task-renew", "workflow-renew", 1);
        workflow.status = WorkflowStatus::Failed;
        workflow.plan_fingerprint = Some(plan_fingerprint(&plan, &versions).unwrap());
        journal.save_workflow(workflow).unwrap();
        journal
            .save_node(WorkflowNodeRecord::pending(
                "task-renew",
                "workflow-renew",
                "echo",
                "test.echo",
                "1.2.3",
            ))
            .unwrap();

        let report = scheduler
            .resume_with_journal(
                plan,
                SkillContext::new("task-renew", "workflow-renew", Vec::new()),
                ExecutionBudget::new(4, 1),
                100_000,
                WorkflowResumeOptions {
                    stale_after: Duration::from_secs(1),
                    journal: &journal,
                    recovered_outputs: BTreeMap::new(),
                    lease_store: &lease_store,
                    lease_owner_id: "coordinator-a".to_owned(),
                    lease_ttl: Duration::from_millis(150),
                },
            )
            .await
            .unwrap();

        assert_eq!(report.outputs["echo"], json!({"message":"hello"}));
        assert!(
            lease_store.renewals.load(Ordering::SeqCst) >= 2,
            "a long-running resume must renew its lease periodically"
        );
    }

    #[tokio::test]
    async fn lease_loss_cancels_resumption_without_publishing_a_terminal_state() {
        let registry = std::sync::Arc::new(SkillRegistry::new());
        registry
            .register(std::sync::Arc::new(SlowEchoSkill))
            .unwrap();
        let engine = ExecutionEngine::new(
            registry,
            std::sync::Arc::new(AllowListPolicy::new(Vec::<String>::new())),
        );
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let journal = TestJournal::default();
        let lease_store = TestLeaseStore::default();
        let plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "echo",
            "test.echo",
            json!({"message":"hello"}),
        )]);
        let versions = BTreeMap::from([("echo".to_owned(), "1.2.3".to_owned())]);
        let mut workflow = WorkflowJournalRecord::running("task-lost", "workflow-lost", 1);
        workflow.status = WorkflowStatus::Failed;
        workflow.plan_fingerprint = Some(plan_fingerprint(&plan, &versions).unwrap());
        journal.save_workflow(workflow).unwrap();
        journal
            .save_node(WorkflowNodeRecord::pending(
                "task-lost",
                "workflow-lost",
                "echo",
                "test.echo",
                "1.2.3",
            ))
            .unwrap();

        let resume = scheduler.resume_with_journal(
            plan,
            SkillContext::new("task-lost", "workflow-lost", Vec::new()),
            ExecutionBudget::new(4, 1),
            100_000,
            WorkflowResumeOptions {
                stale_after: Duration::from_secs(1),
                journal: &journal,
                recovered_outputs: BTreeMap::new(),
                lease_store: &lease_store,
                lease_owner_id: "coordinator-a".to_owned(),
                lease_ttl: Duration::from_millis(30),
            },
        );
        let takeover = async {
            tokio::time::sleep(Duration::from_millis(25)).await;
            lease_store
                .force_takeover(
                    "workflow-resume:workflow-lost",
                    "coordinator-b",
                    100_025,
                    Duration::from_secs(1),
                )
                .unwrap()
        };
        let (result, replacement_lease) = tokio::join!(resume, takeover);

        assert_eq!(replacement_lease.fencing_token, 2);
        assert!(matches!(
            result,
            Err(PlacementDagError::WorkflowResumeLeaseLost)
        ));
        assert_eq!(
            journal
                .get_workflow("workflow-lost")
                .unwrap()
                .unwrap()
                .status,
            WorkflowStatus::Running,
            "a stale coordinator must not overwrite the current owner's workflow state"
        );
        assert_eq!(
            journal
                .get_node("workflow-lost", "echo")
                .unwrap()
                .unwrap()
                .status,
            WorkflowNodeStatus::Running,
            "an interrupted in-flight node remains unresolved for reconciliation"
        );
    }

    #[test]
    fn delayed_stale_coordinator_writes_are_rejected_after_new_owner_claims() {
        let journal = TestJournal::default();
        let mut workflow = WorkflowJournalRecord::running("task-fence", "workflow-fence", 1);
        workflow.status = WorkflowStatus::Running;
        journal.save_workflow(workflow.clone()).unwrap();

        journal
            .claim_workflow(&workflow, workflow.clone(), "coordinator-a", 41)
            .unwrap();
        let mut node = WorkflowNodeRecord::pending(
            "task-fence",
            "workflow-fence",
            "echo",
            "test.echo",
            "1.2.3",
        );
        node.mark_running();
        journal
            .save_node_fenced(node.clone(), "coordinator-a", 41)
            .unwrap();

        // A new lease generation claims the workflow. Delayed writes from the
        // previous coordinator must not overwrite either the workflow or node.
        let owner_a_workflow = journal.get_workflow("workflow-fence").unwrap().unwrap();
        journal
            .claim_workflow(
                &owner_a_workflow,
                owner_a_workflow.clone(),
                "coordinator-b",
                42,
            )
            .unwrap();
        let mut new_owner_workflow = journal.get_workflow("workflow-fence").unwrap().unwrap();
        new_owner_workflow.touch();
        journal
            .save_workflow_fenced(new_owner_workflow, "coordinator-b", 42)
            .unwrap();

        let mut stale_workflow = workflow;
        stale_workflow.finish(WorkflowStatus::Succeeded, None);
        assert!(matches!(
            journal.save_workflow_fenced(stale_workflow, "coordinator-a", 41),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));

        node.finish(
            WorkflowNodeStatus::Succeeded,
            Some("local".to_owned()),
            None,
        );
        assert!(matches!(
            journal.save_node_fenced(node, "coordinator-a", 41),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));

        let persisted_workflow = journal.get_workflow("workflow-fence").unwrap().unwrap();
        assert_eq!(
            persisted_workflow.coordinator_id.as_deref(),
            Some("coordinator-b")
        );
        assert_eq!(persisted_workflow.fencing_token, Some(42));
        assert_eq!(persisted_workflow.status, WorkflowStatus::Running);

        let persisted_node = journal.get_node("workflow-fence", "echo").unwrap().unwrap();
        assert_eq!(
            persisted_node.coordinator_id.as_deref(),
            Some("coordinator-a")
        );
        assert_eq!(persisted_node.fencing_token, Some(41));
        assert_eq!(persisted_node.status, WorkflowNodeStatus::Running);
    }

    #[test]
    fn workflow_claim_rejects_non_increasing_fencing_generation() {
        let journal = TestJournal::default();
        let workflow = WorkflowJournalRecord::running("task-fence", "workflow-fence", 0);
        journal.save_workflow(workflow.clone()).unwrap();
        journal
            .claim_workflow(&workflow, workflow.clone(), "coordinator-a", 7)
            .unwrap();
        let owner_a_workflow = journal.get_workflow("workflow-fence").unwrap().unwrap();

        assert!(matches!(
            journal.claim_workflow(
                &owner_a_workflow,
                owner_a_workflow.clone(),
                "coordinator-b",
                7,
            ),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));
    }

    #[test]
    fn workflow_claim_compare_and_swap_rejects_intervening_snapshot_change() {
        let journal = TestJournal::default();
        let expected = WorkflowJournalRecord::running("task-cas", "workflow-cas", 0);
        journal.save_workflow(expected.clone()).unwrap();

        let mut changed = expected.clone();
        changed.updated_at_unix_ms = changed.updated_at_unix_ms.saturating_add(1);
        journal.save_workflow(changed).unwrap();

        assert!(matches!(
            journal.claim_workflow(&expected, expected.clone(), "coordinator-b", 2,),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));
        let persisted = journal.get_workflow("workflow-cas").unwrap().unwrap();
        assert_eq!(persisted.coordinator_id, None);
        assert_eq!(persisted.fencing_token, None);
    }

    #[tokio::test]
    async fn refuses_to_resume_when_any_node_outcome_is_uncertain() {
        let engine = engine();
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let journal = TestJournal::default();
        let lease_store = TestLeaseStore::default();
        let plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "remote",
            "test.echo",
            json!({"message":"hello"}),
        )]);
        let versions = BTreeMap::from([("remote".to_owned(), "1.2.3".to_owned())]);
        let mut workflow =
            WorkflowJournalRecord::running("task-uncertain", "workflow-uncertain", 1);
        workflow.plan_fingerprint = Some(plan_fingerprint(&plan, &versions).unwrap());
        workflow.updated_at_unix_ms = 1;
        journal.save_workflow(workflow).unwrap();
        let mut node = WorkflowNodeRecord::pending(
            "task-uncertain",
            "workflow-uncertain",
            "remote",
            "test.echo",
            "1.2.3",
        );
        node.mark_running();
        journal.save_node(node).unwrap();

        let result = scheduler
            .resume_with_journal(
                plan,
                SkillContext::new("task-uncertain", "workflow-uncertain", Vec::new()),
                ExecutionBudget::new(4, 1),
                100_000,
                WorkflowResumeOptions {
                    stale_after: Duration::from_millis(1),
                    journal: &journal,
                    recovered_outputs: BTreeMap::new(),
                    lease_store: &lease_store,
                    lease_owner_id: "coordinator-a".to_owned(),
                    lease_ttl: Duration::from_secs(5),
                },
            )
            .await;

        assert!(matches!(
            result,
            Err(PlacementDagError::UnresolvedNodeState {
                node_id,
                status: WorkflowNodeStatus::Running
            }) if node_id == "remote"
        ));
        assert_eq!(
            journal
                .get_workflow("workflow-uncertain")
                .unwrap()
                .unwrap()
                .status,
            WorkflowStatus::Running,
            "failed validation must not claim or mutate the workflow"
        );
    }

    #[tokio::test]
    async fn refuses_resume_when_plan_fingerprint_changes() {
        let engine = engine();
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));
        let journal = TestJournal::default();
        let lease_store = TestLeaseStore::default();
        let original_plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "echo",
            "test.echo",
            json!({"message":"original"}),
        )]);
        let versions = BTreeMap::from([("echo".to_owned(), "1.2.3".to_owned())]);
        let mut workflow =
            WorkflowJournalRecord::running("task-fingerprint", "workflow-fingerprint", 1);
        workflow.status = WorkflowStatus::Failed;
        workflow.plan_fingerprint = Some(plan_fingerprint(&original_plan, &versions).unwrap());
        journal.save_workflow(workflow).unwrap();
        let mut node = WorkflowNodeRecord::pending(
            "task-fingerprint",
            "workflow-fingerprint",
            "echo",
            "test.echo",
            "1.2.3",
        );
        node.finish(WorkflowNodeStatus::Succeeded, Some("local".into()), None);
        journal.save_node(node).unwrap();

        let changed_plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "echo",
            "test.echo",
            json!({"message":"changed"}),
        )]);
        let result = scheduler
            .resume_with_journal(
                changed_plan,
                SkillContext::new("task-fingerprint", "workflow-fingerprint", Vec::new()),
                ExecutionBudget::new(4, 1),
                100_000,
                WorkflowResumeOptions {
                    stale_after: Duration::from_secs(1),
                    journal: &journal,
                    recovered_outputs: BTreeMap::from([(
                        "echo".to_owned(),
                        json!({"message":"original"}),
                    )]),
                    lease_store: &lease_store,
                    lease_owner_id: "coordinator-a".to_owned(),
                    lease_ttl: Duration::from_secs(5),
                },
            )
            .await;
        assert!(matches!(
            result,
            Err(PlacementDagError::WorkflowPlanMismatch)
        ));
    }

    #[test]
    fn older_workflow_snapshots_default_missing_plan_fingerprint() {
        let record = WorkflowJournalRecord::running("task-a", "workflow-a", 1);
        let mut value = serde_json::to_value(record).unwrap();
        let object = value.as_object_mut().unwrap();
        object.remove("plan_fingerprint");
        object.remove("coordinator_id");
        object.remove("fencing_token");
        object.remove("policy_version");

        let restored: WorkflowJournalRecord = serde_json::from_value(value).unwrap();
        assert!(restored.plan_fingerprint.is_none());
        assert!(restored.coordinator_id.is_none());
        assert!(restored.fencing_token.is_none());
        assert!(restored.policy_version.is_none());
    }

    #[test]
    fn older_workflow_node_snapshots_default_missing_remote_attempt() {
        let record =
            WorkflowNodeRecord::pending("task-a", "workflow-a", "node-a", "demo.echo", "1.0.0");
        let mut value = serde_json::to_value(record).unwrap();
        let object = value.as_object_mut().unwrap();
        object.remove("remote_attempt");
        object.remove("coordinator_id");
        object.remove("fencing_token");

        let restored: WorkflowNodeRecord = serde_json::from_value(value).unwrap();
        assert!(restored.remote_attempt.is_none());
        assert!(restored.coordinator_id.is_none());
        assert!(restored.fencing_token.is_none());
    }

    #[tokio::test]
    async fn refuses_workflow_resume_after_policy_generation_changes() {
        let registry = std::sync::Arc::new(SkillRegistry::new());
        registry.register(std::sync::Arc::new(EchoSkill)).unwrap();
        let versioned_policy = std::sync::Arc::new(VersionedIdentityPolicy::new(
            IdentityPolicy::new(Vec::<(String, dco_security::CapabilityGrant)>::new()),
        ));
        let engine = ExecutionEngine::new(registry, versioned_policy.clone());
        let dispatcher =
            ExecutionDispatcher::new(&engine, None, crate::ExecutionPlacementPolicy::LocalOnly);
        let scheduler = PlacementDagScheduler::new(&dispatcher, Duration::from_secs(5));

        let plan = ExecutionPlan::new(vec![crate::ExecutionNode::new(
            "echo",
            "test.echo",
            json!({"message": "hello"}),
        )]);
        let resolved_versions = BTreeMap::from([("echo".to_owned(), "1.2.3".to_owned())]);
        let mut workflow = WorkflowJournalRecord::running("task-policy", "workflow-policy", 1);
        workflow.updated_at_unix_ms = 1;
        workflow.plan_fingerprint = Some(plan_fingerprint(&plan, &resolved_versions).unwrap());
        workflow.policy_version = Some(1);

        let journal = TestJournal::default();
        journal.save_workflow(workflow).unwrap();
        journal
            .save_node(WorkflowNodeRecord::pending(
                "task-policy",
                "workflow-policy",
                "echo",
                "test.echo",
                "1.2.3",
            ))
            .unwrap();

        versioned_policy
            .replace(
                1,
                IdentityPolicy::new(Vec::<(String, dco_security::CapabilityGrant)>::new()),
            )
            .unwrap();

        let lease_store = TestLeaseStore::default();
        let result = scheduler
            .resume_with_journal(
                plan,
                SkillContext::new("task-policy", "workflow-policy", Vec::new()),
                ExecutionBudget::new(4, 1),
                100_000,
                WorkflowResumeOptions {
                    stale_after: Duration::ZERO,
                    journal: &journal,
                    recovered_outputs: BTreeMap::new(),
                    lease_store: &lease_store,
                    lease_owner_id: "coordinator-policy".to_owned(),
                    lease_ttl: Duration::from_secs(5),
                },
            )
            .await;

        assert!(matches!(
            result,
            Err(PlacementDagError::PolicyVersionMismatch {
                recorded: Some(1),
                current: Some(2),
            })
        ));
        assert!(
            lease_store.state.lock().unwrap().leases.is_empty(),
            "policy mismatch must be rejected before acquiring the resume lease"
        );
        assert_eq!(
            journal
                .get_workflow("workflow-policy")
                .unwrap()
                .unwrap()
                .status,
            WorkflowStatus::Running,
            "policy mismatch must not mutate the workflow journal"
        );
    }
}
