use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use dco_core::CancellationToken;

use crate::{
    RemoteCancellationStatus, RemoteExecutionCancelRequest, RemoteExecutionCancelResponse,
    RemoteExecutionRequest, RemoteExecutionState, RemoteExecutionStatusRequest,
    WORKER_PROTOCOL_VERSION,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default)]
pub struct WorkerExecutionRegistry {
    active: Arc<Mutex<HashMap<String, ActiveExecution>>>,
}

#[derive(Clone)]
struct ActiveExecution {
    execution_id: String,
    fencing_token: u64,
    cancellation: CancellationToken,
}

/// A registered worker invocation. Dropping the guard removes its active entry.
pub struct WorkerExecutionGuard {
    registry: WorkerExecutionRegistry,
    lease_resource_id: String,
    fencing_token: u64,
    cancellation: CancellationToken,
}

impl WorkerExecutionRegistry {
    pub fn register(
        &self,
        request: &RemoteExecutionRequest,
    ) -> Result<WorkerExecutionGuard, WorkerExecutionRegistryError> {
        if request.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(WorkerExecutionRegistryError::ProtocolVersionMismatch);
        }
        if request.lease_resource_id.is_empty() || request.fencing_token == 0 {
            return Err(WorkerExecutionRegistryError::MissingLeaseIdentity);
        }

        let mut active = self
            .active
            .lock()
            .map_err(|_| WorkerExecutionRegistryError::LockPoisoned)?;
        if active.contains_key(&request.lease_resource_id) {
            return Err(WorkerExecutionRegistryError::AlreadyRegistered);
        }

        let cancellation = CancellationToken::default();
        active.insert(
            request.lease_resource_id.clone(),
            ActiveExecution {
                execution_id: request.execution_id.clone(),
                fencing_token: request.fencing_token,
                cancellation: cancellation.clone(),
            },
        );

        Ok(WorkerExecutionGuard {
            registry: self.clone(),
            lease_resource_id: request.lease_resource_id.clone(),
            fencing_token: request.fencing_token,
            cancellation,
        })
    }

    pub fn cancel(
        &self,
        worker_id: impl Into<String>,
        request: &RemoteExecutionCancelRequest,
    ) -> Result<RemoteExecutionCancelResponse, WorkerExecutionRegistryError> {
        if request.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(WorkerExecutionRegistryError::ProtocolVersionMismatch);
        }

        let status = {
            let active = self
                .active
                .lock()
                .map_err(|_| WorkerExecutionRegistryError::LockPoisoned)?;
            match active.get(&request.lease_resource_id) {
                Some(entry)
                    if entry.execution_id == request.execution_id
                        && entry.fencing_token == request.fencing_token =>
                {
                    entry.cancellation.cancel();
                    RemoteCancellationStatus::Accepted
                }
                _ => RemoteCancellationStatus::NotFound,
            }
        };

        Ok(RemoteExecutionCancelResponse {
            protocol_version: WORKER_PROTOCOL_VERSION,
            worker_id: worker_id.into(),
            execution_id: request.execution_id.clone(),
            fencing_token: request.fencing_token,
            status,
        })
    }

    pub fn active_count(&self) -> Result<usize, WorkerExecutionRegistryError> {
        self.active
            .lock()
            .map(|active| active.len())
            .map_err(|_| WorkerExecutionRegistryError::LockPoisoned)
    }

    fn finish(&self, lease_resource_id: &str, fencing_token: u64) {
        if let Ok(mut active) = self.active.lock() {
            if active
                .get(lease_resource_id)
                .is_some_and(|entry| entry.fencing_token == fencing_token)
            {
                active.remove(lease_resource_id);
            }
        }
    }
}

impl WorkerExecutionGuard {
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }
}

impl Drop for WorkerExecutionGuard {
    fn drop(&mut self) {
        self.registry
            .finish(&self.lease_resource_id, self.fencing_token);
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkerExecutionRegistryError {
    #[error("worker protocol version mismatch")]
    ProtocolVersionMismatch,
    #[error("remote execution request is missing lease identity")]
    MissingLeaseIdentity,
    #[error("an execution is already registered for this lease resource")]
    AlreadyRegistered,
    #[error("worker execution registry lock was poisoned")]
    LockPoisoned,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RemoteExecutionCancelRequest, RemoteExecutionRequest};

    fn request() -> RemoteExecutionRequest {
        let mut request = RemoteExecutionRequest::new(
            "task-1",
            "exec-1",
            "node-1",
            "demo.echo",
            "1.0.0",
            serde_json::json!({}),
        );
        request.lease_resource_id = "execution:exec-1".into();
        request.fencing_token = 7;
        request
    }

    #[test]
    fn worker_cancellation_reaches_registered_execution() {
        let registry = WorkerExecutionRegistry::default();
        let request = request();
        let guard = registry.register(&request).unwrap();
        let cancel = RemoteExecutionCancelRequest::from_execution(&request);

        let response = registry.cancel("worker-1", &cancel).unwrap();

        assert_eq!(response.status, RemoteCancellationStatus::Accepted);
        assert!(guard.is_cancelled());
        assert_eq!(registry.active_count().unwrap(), 1);
        drop(guard);
        assert_eq!(registry.active_count().unwrap(), 0);
    }

    #[test]
    fn stale_fencing_token_cannot_cancel_current_execution() {
        let registry = WorkerExecutionRegistry::default();
        let request = request();
        let guard = registry.register(&request).unwrap();
        let mut cancel = RemoteExecutionCancelRequest::from_execution(&request);
        cancel.fencing_token = 6;

        let response = registry.cancel("worker-1", &cancel).unwrap();

        assert_eq!(response.status, RemoteCancellationStatus::NotFound);
        assert!(!guard.is_cancelled());
    }

    #[test]
    fn duplicate_lease_resource_cannot_be_registered_twice() {
        let registry = WorkerExecutionRegistry::default();
        let request = request();
        let _guard = registry.register(&request).unwrap();

        assert!(matches!(
            registry.register(&request),
            Err(WorkerExecutionRegistryError::AlreadyRegistered)
        ));
    }
}

/// Durable worker-side lifecycle record for one fenced remote invocation.
/// Unlike the workflow journal, this ledger may retain the result payload so
/// a coordinator can recover the output after losing the original response.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WorkerExecutionLedgerRecord {
    pub worker_id: String,
    pub execution_id: String,
    pub lease_resource_id: String,
    pub fencing_token: u64,
    pub state: RemoteExecutionState,
    pub updated_at_unix_ms: u128,
}

impl WorkerExecutionLedgerRecord {
    pub fn running(
        worker_id: impl Into<String>,
        request: &RemoteExecutionRequest,
        updated_at_unix_ms: u128,
    ) -> Self {
        Self {
            worker_id: worker_id.into(),
            execution_id: request.execution_id.clone(),
            lease_resource_id: request.lease_resource_id.clone(),
            fencing_token: request.fencing_token,
            state: RemoteExecutionState::Running,
            updated_at_unix_ms,
        }
    }

    pub fn status_response(&self) -> crate::RemoteExecutionStatusResponse {
        crate::RemoteExecutionStatusResponse {
            protocol_version: WORKER_PROTOCOL_VERSION,
            worker_id: self.worker_id.clone(),
            execution_id: self.execution_id.clone(),
            lease_resource_id: self.lease_resource_id.clone(),
            fencing_token: self.fencing_token,
            state: self.state.clone(),
        }
    }
}

/// Storage contract for a worker's authoritative execution outcomes.
/// Implementations must enforce immutable execution/lease identity and
/// monotonic terminal state transitions atomically.
pub trait WorkerExecutionLedger: Send + Sync {
    fn record_started(
        &self,
        record: WorkerExecutionLedgerRecord,
    ) -> Result<(), WorkerExecutionLedgerError>;

    fn record_completed(
        &self,
        worker_id: &str,
        request: &RemoteExecutionStatusRequest,
        outcome: crate::RemoteExecutionOutcome,
        updated_at_unix_ms: u128,
    ) -> Result<WorkerExecutionLedgerRecord, WorkerExecutionLedgerError>;

    fn get_status(
        &self,
        worker_id: &str,
        request: &RemoteExecutionStatusRequest,
    ) -> Result<Option<WorkerExecutionLedgerRecord>, WorkerExecutionLedgerError>;

    /// Build a protocol response from durable ledger state. A missing record
    /// returns `NotFound`, which is deliberately not proof that execution never ran.
    fn query_status(
        &self,
        worker_id: &str,
        request: &RemoteExecutionStatusRequest,
    ) -> Result<crate::RemoteExecutionStatusResponse, WorkerExecutionLedgerError> {
        if request.protocol_version != WORKER_PROTOCOL_VERSION
            || worker_id.trim().is_empty()
            || request.execution_id.trim().is_empty()
            || request.lease_resource_id.trim().is_empty()
            || request.fencing_token == 0
        {
            return Err(WorkerExecutionLedgerError::InvalidIdentity);
        }
        if let Some(record) = self.get_status(worker_id, request)? {
            return Ok(record.status_response());
        }
        Ok(crate::RemoteExecutionStatusResponse {
            protocol_version: WORKER_PROTOCOL_VERSION,
            worker_id: worker_id.to_owned(),
            execution_id: request.execution_id.clone(),
            lease_resource_id: request.lease_resource_id.clone(),
            fencing_token: request.fencing_token,
            state: RemoteExecutionState::NotFound,
        })
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkerExecutionLedgerError {
    #[error("worker execution ledger identity is invalid")]
    InvalidIdentity,
    #[error("worker execution ledger entry already exists")]
    AlreadyExists,
    #[error("worker execution ledger entry was not found")]
    NotFound,
    #[error("worker execution ledger identity does not match")]
    IdentityMismatch,
    #[error("worker execution ledger entry is already terminal")]
    AlreadyCompleted,
    #[error("worker execution ledger storage failed: {0}")]
    Storage(String),
}
