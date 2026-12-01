use std::sync::Arc;

use dco_runtime::{
    ExecutionStoreError, WorkflowJournalFenceError, WorkflowJournalRecord, WorkflowJournalStore,
    WorkflowNodeRecord, WorkflowNodeStatus,
};

use crate::store::{decode, encode, CasUpdate, CoordinationError, CoordinationStore};

const WORKFLOW_PREFIX: &str = "workflow:";
const NODE_PREFIX: &str = "node:";

/// Shared-store workflow journal with coordinator fencing and reconciliation
/// compare-and-swap semantics.
pub struct SharedWorkflowJournalStore {
    store: Arc<dyn CoordinationStore>,
}

impl SharedWorkflowJournalStore {
    pub fn new(store: Arc<dyn CoordinationStore>) -> Self {
        Self { store }
    }
}

impl WorkflowJournalStore for SharedWorkflowJournalStore {
    fn save_workflow(&self, record: WorkflowJournalRecord) -> Result<(), ExecutionStoreError> {
        let key = workflow_key(&record.execution_id);
        let entry = self.store.get(&key).map_err(store_error)?;
        let current = entry
            .as_ref()
            .map(|entry| decode::<WorkflowJournalRecord>(&entry.value))
            .transpose()
            .map_err(store_error)?;
        if record.coordinator_id.is_some()
            || record.fencing_token.is_some()
            || current
                .as_ref()
                .is_some_and(|current| current.coordinator_id.is_some())
        {
            return Err(ExecutionStoreError::new(
                "workflow is coordinator-owned; use a fenced journal write",
            ));
        }
        let value = encode(&record).map_err(store_error)?;
        self.store
            .compare_and_set(&key, entry.as_ref().map(|entry| entry.version), value)
            .map(|_| ())
            .map_err(|error| match error {
                CoordinationError::Conflict(_) => {
                    ExecutionStoreError::new("workflow changed concurrently")
                }
                other => store_error(other),
            })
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
        let key = workflow_key(&record.execution_id);
        let entry = self.store.get(&key).map_err(fence_storage)?;
        let Some(entry) = entry else {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        };
        let current: WorkflowJournalRecord = decode(&entry.value).map_err(fence_storage)?;
        if &current != expected
            || current.task_id != record.task_id
            || current.node_count != record.node_count
            || current
                .fencing_token
                .is_some_and(|current_token| current_token >= fencing_token)
        {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        }
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        let value = encode(&record).map_err(fence_storage)?;
        self.store
            .compare_and_set(&key, Some(entry.version), value)
            .map(|_| ())
            .map_err(|error| match error {
                CoordinationError::Conflict(_) => WorkflowJournalFenceError::StaleCoordinator,
                other => fence_storage(other),
            })
    }

    fn save_workflow_fenced(
        &self,
        mut record: WorkflowJournalRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        let key = workflow_key(&record.execution_id);
        let entry = self.store.get(&key).map_err(fence_storage)?;
        let Some(entry) = entry else {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        };
        let current: WorkflowJournalRecord = decode(&entry.value).map_err(fence_storage)?;
        check_workflow_owner(&current, &record.task_id, coordinator_id, fencing_token)?;
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        let value = encode(&record).map_err(fence_storage)?;
        self.store
            .compare_and_set(&key, Some(entry.version), value)
            .map(|_| ())
            .map_err(|error| match error {
                CoordinationError::Conflict(_) => WorkflowJournalFenceError::StaleCoordinator,
                other => fence_storage(other),
            })
    }

    fn save_node_fenced(
        &self,
        mut record: WorkflowNodeRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        let workflow_key = workflow_key(&record.workflow_execution_id);
        let workflow_entry = self
            .store
            .get(&workflow_key)
            .map_err(fence_storage)?
            .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
        let workflow: WorkflowJournalRecord =
            decode(&workflow_entry.value).map_err(fence_storage)?;
        check_workflow_owner(&workflow, &record.task_id, coordinator_id, fencing_token)?;
        let node_key = node_key(&record.workflow_execution_id, &record.node_id);
        let node_entry = self.store.get(&node_key).map_err(fence_storage)?;
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        let node_value = encode(&record).map_err(fence_storage)?;
        let workflow_value = encode(&workflow).map_err(fence_storage)?;
        self.store
            .compare_and_set_many(vec![
                CasUpdate {
                    key: workflow_key,
                    expected: Some(workflow_entry.version),
                    value: workflow_value,
                },
                CasUpdate {
                    key: node_key,
                    expected: node_entry.as_ref().map(|entry| entry.version),
                    value: node_value,
                },
            ])
            .map(|_| ())
            .map_err(|error| match error {
                CoordinationError::Conflict(_) => WorkflowJournalFenceError::StaleCoordinator,
                other => fence_storage(other),
            })
    }

    fn get_workflow(
        &self,
        execution_id: &str,
    ) -> Result<Option<WorkflowJournalRecord>, ExecutionStoreError> {
        let Some(entry) = self
            .store
            .get(&workflow_key(execution_id))
            .map_err(store_error)?
        else {
            return Ok(None);
        };
        decode(&entry.value).map(Some).map_err(store_error)
    }

    fn list_workflows(&self) -> Result<Vec<WorkflowJournalRecord>, ExecutionStoreError> {
        self.store
            .scan(WORKFLOW_PREFIX)
            .map_err(store_error)?
            .into_iter()
            .map(|(_, entry)| decode(&entry.value).map_err(store_error))
            .collect()
    }

    fn save_node(&self, record: WorkflowNodeRecord) -> Result<(), ExecutionStoreError> {
        let workflow_entry = self
            .store
            .get(&workflow_key(&record.workflow_execution_id))
            .map_err(store_error)?;
        let workflow = workflow_entry
            .as_ref()
            .map(|entry| decode::<WorkflowJournalRecord>(&entry.value))
            .transpose()
            .map_err(store_error)?;
        if record.coordinator_id.is_some()
            || record.fencing_token.is_some()
            || workflow
                .as_ref()
                .is_some_and(|workflow| workflow.coordinator_id.is_some())
        {
            return Err(ExecutionStoreError::new(
                "workflow is coordinator-owned; use a fenced or reconciliation write",
            ));
        }
        let key = node_key(&record.workflow_execution_id, &record.node_id);
        let entry = self.store.get(&key).map_err(store_error)?;
        let value = encode(&record).map_err(store_error)?;
        self.store
            .compare_and_set(&key, entry.as_ref().map(|entry| entry.version), value)
            .map(|_| ())
            .map_err(|error| match error {
                CoordinationError::Conflict(_) => {
                    ExecutionStoreError::new("workflow node changed concurrently")
                }
                other => store_error(other),
            })
    }

    fn save_node_reconciled(
        &self,
        expected_workflow: &WorkflowJournalRecord,
        expected_node: &WorkflowNodeRecord,
        record: WorkflowNodeRecord,
    ) -> Result<(), ExecutionStoreError> {
        validate_reconciled_node(expected_workflow, expected_node, &record)?;
        let workflow_key = workflow_key(&expected_workflow.execution_id);
        let workflow_entry = self
            .store
            .get(&workflow_key)
            .map_err(store_error)?
            .ok_or_else(|| ExecutionStoreError::new("workflow was not found"))?;
        let workflow: WorkflowJournalRecord = decode(&workflow_entry.value).map_err(store_error)?;
        if &workflow != expected_workflow {
            return Err(ExecutionStoreError::new("workflow changed concurrently"));
        }
        let node_key = node_key(&expected_node.workflow_execution_id, &expected_node.node_id);
        let node_entry = self
            .store
            .get(&node_key)
            .map_err(store_error)?
            .ok_or_else(|| ExecutionStoreError::new("workflow node was not found"))?;
        let node: WorkflowNodeRecord = decode(&node_entry.value).map_err(store_error)?;
        if &node != expected_node {
            return Err(ExecutionStoreError::new(
                "workflow node changed concurrently",
            ));
        }
        let workflow_value = encode(&workflow).map_err(store_error)?;
        let node_value = encode(&record).map_err(store_error)?;
        self.store
            .compare_and_set_many(vec![
                CasUpdate {
                    key: workflow_key,
                    expected: Some(workflow_entry.version),
                    value: workflow_value,
                },
                CasUpdate {
                    key: node_key,
                    expected: Some(node_entry.version),
                    value: node_value,
                },
            ])
            .map(|_| ())
            .map_err(|error| match error {
                CoordinationError::Conflict(_) => {
                    ExecutionStoreError::new("workflow or node changed concurrently")
                }
                other => store_error(other),
            })
    }

    fn get_node(
        &self,
        workflow_execution_id: &str,
        node_id: &str,
    ) -> Result<Option<WorkflowNodeRecord>, ExecutionStoreError> {
        let Some(entry) = self
            .store
            .get(&node_key(workflow_execution_id, node_id))
            .map_err(store_error)?
        else {
            return Ok(None);
        };
        decode(&entry.value).map(Some).map_err(store_error)
    }

    fn list_nodes(
        &self,
        workflow_execution_id: &str,
    ) -> Result<Vec<WorkflowNodeRecord>, ExecutionStoreError> {
        self.store
            .scan(&format!("{NODE_PREFIX}{workflow_execution_id}:"))
            .map_err(store_error)?
            .into_iter()
            .map(|(_, entry)| decode(&entry.value).map_err(store_error))
            .collect()
    }
}

fn workflow_key(execution_id: &str) -> String {
    format!("{WORKFLOW_PREFIX}{execution_id}")
}

fn node_key(workflow_execution_id: &str, node_id: &str) -> String {
    format!("{NODE_PREFIX}{workflow_execution_id}:{node_id}")
}

fn check_workflow_owner(
    current: &WorkflowJournalRecord,
    task_id: &str,
    coordinator_id: &str,
    fencing_token: u64,
) -> Result<(), WorkflowJournalFenceError> {
    if current.coordinator_id.as_deref() != Some(coordinator_id)
        || current.fencing_token != Some(fencing_token)
        || current.task_id != task_id
    {
        return Err(WorkflowJournalFenceError::StaleCoordinator);
    }
    Ok(())
}

fn validate_reconciled_node(
    expected_workflow: &WorkflowJournalRecord,
    expected_node: &WorkflowNodeRecord,
    record: &WorkflowNodeRecord,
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
    {
        return Err(ExecutionStoreError::new(
            "reconciled workflow or node identity does not match the expected snapshot",
        ));
    }
    if !matches!(
        expected_node.status,
        WorkflowNodeStatus::Running | WorkflowNodeStatus::OutcomeUnknown
    ) {
        return Err(ExecutionStoreError::new(
            "only unresolved nodes can be reconciled",
        ));
    }
    if !matches!(
        record.status,
        WorkflowNodeStatus::Succeeded | WorkflowNodeStatus::Failed
    ) || record.finished_at_unix_ms.is_none()
        || record
            .reconciliation_evidence
            .as_deref()
            .is_none_or(|evidence| evidence.trim().is_empty())
    {
        return Err(ExecutionStoreError::new(
            "reconciled node writes require a terminal outcome and evidence",
        ));
    }
    Ok(())
}

fn store_error(error: CoordinationError) -> ExecutionStoreError {
    ExecutionStoreError::new(error.to_string())
}

fn fence_storage(error: CoordinationError) -> WorkflowJournalFenceError {
    WorkflowJournalFenceError::Storage(store_error(error))
}
