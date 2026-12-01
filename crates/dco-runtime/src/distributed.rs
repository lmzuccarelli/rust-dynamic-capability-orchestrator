use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::{ExecutionLeaseStore, LeaseAcquireOutcome, ReliabilityStoreError};

/// Current wire-protocol version. Increment when an incompatible message change is made.
pub const WORKER_PROTOCOL_VERSION: u16 = 1;

/// A skill/version pair that a worker is willing to execute.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct WorkerSkill {
    pub skill_id: String,
    pub skill_version: String,
}

impl WorkerSkill {
    pub fn new(skill_id: impl Into<String>, skill_version: impl Into<String>) -> Self {
        Self {
            skill_id: skill_id.into(),
            skill_version: skill_version.into(),
        }
    }
}

/// A worker's periodically refreshed, non-authoritative capability advertisement.
///
/// Advertisements are scheduling hints only. The worker must still resolve the
/// skill locally and authorize the caller using its own trusted policy context.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerDescriptor {
    pub worker_id: String,
    pub protocol_version: u16,
    pub skills: Vec<WorkerSkill>,
    pub max_concurrency: usize,
    pub active_executions: usize,
    pub last_seen_unix_ms: u128,
}

impl WorkerDescriptor {
    pub fn new(
        worker_id: impl Into<String>,
        skills: Vec<WorkerSkill>,
        max_concurrency: usize,
        last_seen_unix_ms: u128,
    ) -> Self {
        Self {
            worker_id: worker_id.into(),
            protocol_version: WORKER_PROTOCOL_VERSION,
            skills,
            max_concurrency,
            active_executions: 0,
            last_seen_unix_ms,
        }
    }

    pub fn supports(&self, skill_id: &str, skill_version: &str) -> bool {
        self.skills
            .iter()
            .any(|skill| skill.skill_id == skill_id && skill.skill_version == skill_version)
    }

    pub fn has_capacity(&self) -> bool {
        self.max_concurrency > 0 && self.active_executions < self.max_concurrency
    }
}

/// Storage-neutral worker directory. Implementations should make upsert/remove
/// atomic and return a snapshot from `list_workers`.
pub trait WorkerDirectory: Send + Sync {
    fn upsert(&self, worker: WorkerDescriptor) -> Result<(), WorkerDirectoryError>;
    fn remove(&self, worker_id: &str) -> Result<bool, WorkerDirectoryError>;
    fn list_workers(&self) -> Result<Vec<WorkerDescriptor>, WorkerDirectoryError>;

    /// Refresh a worker advertisement after an authenticated heartbeat.
    ///
    /// The default implementation is a read/modify/write convenience. Shared
    /// directory adapters should override it with an atomic update.
    fn heartbeat(
        &self,
        worker_id: &str,
        last_seen_unix_ms: u128,
        active_executions: usize,
    ) -> Result<bool, WorkerDirectoryError> {
        let Some(mut worker) = self
            .list_workers()?
            .into_iter()
            .find(|worker| worker.worker_id == worker_id)
        else {
            return Ok(false);
        };
        worker.last_seen_unix_ms = last_seen_unix_ms;
        worker.active_executions = active_executions;
        self.upsert(worker)?;
        Ok(true)
    }
}

/// A conservative classification of a worker's latest directory heartbeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerLiveness {
    Fresh,
    Stale,
    ClockSkew,
    IncompatibleProtocol,
}

impl WorkerDescriptor {
    pub fn liveness(&self, now_unix_ms: u128, worker_ttl: Duration) -> WorkerLiveness {
        if self.protocol_version != WORKER_PROTOCOL_VERSION {
            WorkerLiveness::IncompatibleProtocol
        } else if self.last_seen_unix_ms > now_unix_ms {
            WorkerLiveness::ClockSkew
        } else if now_unix_ms.saturating_sub(self.last_seen_unix_ms) > worker_ttl.as_millis() {
            WorkerLiveness::Stale
        } else {
            WorkerLiveness::Fresh
        }
    }
}

#[derive(Debug, Error)]
#[error("worker directory error: {0}")]
pub struct WorkerDirectoryError(pub String);

impl WorkerDirectoryError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// One remote skill invocation. Caller permissions are deliberately absent:
/// a remote worker must establish identity and authorization independently.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RemoteExecutionRequest {
    pub protocol_version: u16,
    pub task_id: String,
    pub execution_id: String,
    pub node_id: String,
    pub skill_id: String,
    pub skill_version: String,
    pub input: Value,
    pub idempotency_key: Option<String>,
    pub lease_resource_id: String,
    pub fencing_token: u64,
    pub deadline_unix_ms: Option<u128>,
}

impl RemoteExecutionRequest {
    pub fn new(
        task_id: impl Into<String>,
        execution_id: impl Into<String>,
        node_id: impl Into<String>,
        skill_id: impl Into<String>,
        skill_version: impl Into<String>,
        input: Value,
    ) -> Self {
        Self {
            protocol_version: WORKER_PROTOCOL_VERSION,
            task_id: task_id.into(),
            execution_id: execution_id.into(),
            node_id: node_id.into(),
            skill_id: skill_id.into(),
            skill_version: skill_version.into(),
            input,
            idempotency_key: None,
            lease_resource_id: String::new(),
            fencing_token: 0,
            deadline_unix_ms: None,
        }
    }

    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn with_deadline(mut self, deadline_unix_ms: u128) -> Self {
        self.deadline_unix_ms = Some(deadline_unix_ms);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum RemoteExecutionOutcome {
    Succeeded { output: Value },
    Failed { code: String, message: String },
}

/// Response fields are correlated with the request and its lease. The
/// coordinator rejects responses from another execution or fencing epoch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RemoteExecutionResponse {
    pub protocol_version: u16,
    pub worker_id: String,
    pub execution_id: String,
    pub fencing_token: u64,
    pub outcome: RemoteExecutionOutcome,
}

/// Correlated request for the authoritative status of a prior remote invocation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RemoteExecutionStatusRequest {
    pub protocol_version: u16,
    pub execution_id: String,
    pub lease_resource_id: String,
    pub fencing_token: u64,
}

impl RemoteExecutionStatusRequest {
    pub fn from_execution(request: &RemoteExecutionRequest) -> Self {
        Self {
            protocol_version: request.protocol_version,
            execution_id: request.execution_id.clone(),
            lease_resource_id: request.lease_resource_id.clone(),
            fencing_token: request.fencing_token,
        }
    }
}

/// Durable identity of one remote attempt, captured after lease acquisition and
/// before the worker transport is invoked.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RemoteExecutionIdentity {
    pub protocol_version: u16,
    pub worker_id: String,
    pub execution_id: String,
    pub lease_resource_id: String,
    pub fencing_token: u64,
}

impl RemoteExecutionIdentity {
    pub fn status_request(&self) -> RemoteExecutionStatusRequest {
        RemoteExecutionStatusRequest {
            protocol_version: self.protocol_version,
            execution_id: self.execution_id.clone(),
            lease_resource_id: self.lease_resource_id.clone(),
            fencing_token: self.fencing_token,
        }
    }
}

/// Synchronous hook invoked after the coordinator has acquired a remote lease
/// and before it sends the execution request. Implementations should durably
/// persist the identity so a coordinator crash does not lose the query target.
pub trait RemoteExecutionObserver: Send + Sync {
    fn on_lease_acquired(&self, identity: &RemoteExecutionIdentity) -> Result<(), String>;
}

impl<F> RemoteExecutionObserver for F
where
    F: Fn(&RemoteExecutionIdentity) -> Result<(), String> + Send + Sync,
{
    fn on_lease_acquired(&self, identity: &RemoteExecutionIdentity) -> Result<(), String> {
        self(identity)
    }
}

/// Status reported by the worker's durable execution ledger.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum RemoteExecutionState {
    NotFound,
    Running,
    Completed { outcome: RemoteExecutionOutcome },
}

/// Correlated worker status response. `NotFound` is not proof that execution
/// never started; it can also mean the worker has lost or expired its ledger.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RemoteExecutionStatusResponse {
    pub protocol_version: u16,
    pub worker_id: String,
    pub execution_id: String,
    pub lease_resource_id: String,
    pub fencing_token: u64,
    pub state: RemoteExecutionState,
}

/// Request to cooperatively cancel one previously dispatched remote execution.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RemoteExecutionCancelRequest {
    pub protocol_version: u16,
    pub execution_id: String,
    pub lease_resource_id: String,
    pub fencing_token: u64,
}

impl RemoteExecutionCancelRequest {
    pub fn from_execution(request: &RemoteExecutionRequest) -> Self {
        Self {
            protocol_version: request.protocol_version,
            execution_id: request.execution_id.clone(),
            lease_resource_id: request.lease_resource_id.clone(),
            fencing_token: request.fencing_token,
        }
    }
}

/// The worker accepted the cancellation signal, or no matching active execution
/// was found. Acceptance is not a claim that non-cooperative side effects stopped.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum RemoteCancellationStatus {
    Accepted,
    NotFound,
}

/// Correlated acknowledgement for a remote cancellation request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RemoteExecutionCancelResponse {
    pub protocol_version: u16,
    pub worker_id: String,
    pub execution_id: String,
    pub fencing_token: u64,
    pub status: RemoteCancellationStatus,
}

#[derive(Debug, Error)]
#[error("worker transport error: {0}")]
pub struct WorkerTransportError(pub String);

impl WorkerTransportError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// Transport adapter implemented by a local test harness, RPC client, or
/// message-bus integration. This crate intentionally chooses no transport.
#[async_trait]
pub trait WorkerTransport: Send + Sync {
    async fn execute(
        &self,
        worker_id: &str,
        request: RemoteExecutionRequest,
    ) -> Result<RemoteExecutionResponse, WorkerTransportError>;

    /// Query a worker's durable result ledger for a previously dispatched execution.
    /// Existing adapters remain source compatible but report unsupported by default.
    async fn query_status(
        &self,
        _worker_id: &str,
        _request: RemoteExecutionStatusRequest,
    ) -> Result<RemoteExecutionStatusResponse, WorkerTransportError> {
        Err(WorkerTransportError::new(
            "remote execution status queries are not supported by this transport",
        ))
    }

    /// Send a cooperative cancellation request. Existing adapters remain source
    /// compatible, but must implement this method to support remote cancellation.
    async fn cancel(
        &self,
        _worker_id: &str,
        _request: RemoteExecutionCancelRequest,
    ) -> Result<RemoteExecutionCancelResponse, WorkerTransportError> {
        Err(WorkerTransportError::new(
            "remote cancellation is not supported by this transport",
        ))
    }
}

#[derive(Debug, Error)]
pub enum DistributedExecutionError {
    #[error(transparent)]
    Directory(#[from] WorkerDirectoryError),
    #[error(transparent)]
    Lease(#[from] ReliabilityStoreError),
    #[error(transparent)]
    Transport(#[from] WorkerTransportError),
    #[error("no fresh worker supports skill '{skill_id}' version '{skill_version}'")]
    NoEligibleWorker {
        skill_id: String,
        skill_version: String,
    },
    #[error("execution lease is already held by another worker")]
    LeaseHeld,
    #[error("execution lease could not be released by its current fencing token")]
    LeaseReleaseRejected,
    #[error("worker response protocol version {actual} does not match {expected}")]
    ProtocolVersionMismatch { expected: u16, actual: u16 },
    #[error("worker response does not match the dispatched worker, execution, or fencing token")]
    ResponseCorrelationMismatch,
    #[error("remote skill failed ({code}): {message}")]
    RemoteSkillFailed { code: String, message: String },
    #[error("remote execution was cancelled by the coordinator")]
    RemoteExecutionCancelled,
    #[error("worker did not acknowledge the cancellation request")]
    RemoteCancellationNotFound,
    #[error("worker cancellation response did not match the request")]
    CancellationCorrelationMismatch,
    #[error("remote cancellation is unsupported by the configured transport")]
    RemoteCancellationUnsupported,
    #[error("worker status response does not match the queried worker, execution, lease, or fencing token")]
    StatusCorrelationMismatch,
    #[error("execution lease renewal was lost while the worker was running")]
    LeaseRenewalLost,
    #[error("remote attempt identity could not be persisted: {0}")]
    AttemptObserver(String),
}

/// Transport-independent coordinator for one remote invocation.
///
/// Worker selection is deterministic: fresh compatible workers with capacity
/// are ordered by normalized load, then worker ID. The lease is acquired before
/// dispatch and released after the transport returns. A shared transactional
/// lease store is required when coordinators run in multiple processes.
pub struct DistributedExecutor<'a> {
    coordinator_id: String,
    directory: &'a dyn WorkerDirectory,
    leases: &'a dyn ExecutionLeaseStore,
    transport: &'a dyn WorkerTransport,
    worker_ttl: Duration,
}

impl<'a> DistributedExecutor<'a> {
    pub fn new(
        coordinator_id: impl Into<String>,
        directory: &'a dyn WorkerDirectory,
        leases: &'a dyn ExecutionLeaseStore,
        transport: &'a dyn WorkerTransport,
        worker_ttl: Duration,
    ) -> Self {
        Self {
            coordinator_id: coordinator_id.into(),
            directory,
            leases,
            transport,
            worker_ttl,
        }
    }

    /// Query one known worker directly. This never selects another worker or
    /// dispatches work; callers must retain the original worker and lease identity.
    pub async fn query_status(
        &self,
        worker_id: &str,
        request: RemoteExecutionStatusRequest,
    ) -> Result<RemoteExecutionStatusResponse, DistributedExecutionError> {
        if request.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(DistributedExecutionError::ProtocolVersionMismatch {
                expected: WORKER_PROTOCOL_VERSION,
                actual: request.protocol_version,
            });
        }
        if worker_id.trim().is_empty()
            || request.execution_id.trim().is_empty()
            || request.lease_resource_id.trim().is_empty()
            || request.fencing_token == 0
        {
            return Err(DistributedExecutionError::StatusCorrelationMismatch);
        }
        let response = self
            .transport
            .query_status(worker_id, request.clone())
            .await
            .map_err(DistributedExecutionError::Transport)?;
        if response.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(DistributedExecutionError::ProtocolVersionMismatch {
                expected: WORKER_PROTOCOL_VERSION,
                actual: response.protocol_version,
            });
        }
        if response.worker_id != worker_id
            || response.execution_id != request.execution_id
            || response.lease_resource_id != request.lease_resource_id
            || response.fencing_token != request.fencing_token
        {
            return Err(DistributedExecutionError::StatusCorrelationMismatch);
        }
        Ok(response)
    }

    pub async fn dispatch(
        &self,
        request: RemoteExecutionRequest,
        now_unix_ms: u128,
        lease_ttl: Duration,
    ) -> Result<RemoteExecutionResponse, DistributedExecutionError> {
        self.dispatch_with_cancellation(
            request,
            now_unix_ms,
            lease_ttl,
            dco_core::CancellationToken::default(),
        )
        .await
    }

    /// Dispatch while renewing the lease and observing a host cancellation token.
    ///
    /// If cancellation is accepted by the worker, the lease is deliberately not
    /// released immediately: it expires naturally unless the worker's execution
    /// adapter confirms completion through its normal lifecycle. This avoids
    /// making the resource available while a cooperative task may still unwind.
    pub async fn dispatch_with_cancellation(
        &self,
        request: RemoteExecutionRequest,
        now_unix_ms: u128,
        lease_ttl: Duration,
        cancellation: dco_core::CancellationToken,
    ) -> Result<RemoteExecutionResponse, DistributedExecutionError> {
        self.dispatch_with_cancellation_observed(
            request,
            now_unix_ms,
            lease_ttl,
            cancellation,
            None,
        )
        .await
    }

    /// Dispatch with an optional durable-attempt observer. The observer is
    /// called after lease acquisition but before transport execution.
    pub async fn dispatch_with_cancellation_observed(
        &self,
        mut request: RemoteExecutionRequest,
        now_unix_ms: u128,
        lease_ttl: Duration,
        cancellation: dco_core::CancellationToken,
        observer: Option<&dyn RemoteExecutionObserver>,
    ) -> Result<RemoteExecutionResponse, DistributedExecutionError> {
        if request.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(DistributedExecutionError::ProtocolVersionMismatch {
                expected: WORKER_PROTOCOL_VERSION,
                actual: request.protocol_version,
            });
        }
        if lease_ttl.is_zero() {
            return Err(DistributedExecutionError::Lease(
                ReliabilityStoreError::new("execution lease TTL must be greater than zero"),
            ));
        }

        let mut candidates: Vec<_> = self
            .directory
            .list_workers()?
            .into_iter()
            .filter(|worker| {
                worker.protocol_version == WORKER_PROTOCOL_VERSION
                    && worker.has_capacity()
                    && worker.last_seen_unix_ms <= now_unix_ms
                    && now_unix_ms.saturating_sub(worker.last_seen_unix_ms)
                        <= self.worker_ttl.as_millis()
                    && worker.supports(&request.skill_id, &request.skill_version)
            })
            .collect();

        candidates.sort_by(|a, b| {
            let left = (a.active_executions as u128) * (b.max_concurrency as u128);
            let right = (b.active_executions as u128) * (a.max_concurrency as u128);
            left.cmp(&right).then_with(|| a.worker_id.cmp(&b.worker_id))
        });

        let worker = candidates.into_iter().next().ok_or_else(|| {
            DistributedExecutionError::NoEligibleWorker {
                skill_id: request.skill_id.clone(),
                skill_version: request.skill_version.clone(),
            }
        })?;

        let execution_id = request.execution_id.clone();
        let resource_id = format!("execution:{execution_id}");
        let mut lease =
            match self
                .leases
                .acquire(&resource_id, &worker.worker_id, now_unix_ms, lease_ttl)?
            {
                LeaseAcquireOutcome::Acquired(lease) => lease,
                LeaseAcquireOutcome::Held(_) => return Err(DistributedExecutionError::LeaseHeld),
            };

        request.lease_resource_id = lease.resource_id.clone();
        request.fencing_token = lease.fencing_token;
        if let Some(observer) = observer {
            let identity = RemoteExecutionIdentity {
                protocol_version: request.protocol_version,
                worker_id: worker.worker_id.clone(),
                execution_id: request.execution_id.clone(),
                lease_resource_id: lease.resource_id.clone(),
                fencing_token: lease.fencing_token,
            };
            if let Err(error) = observer.on_lease_acquired(&identity) {
                // No execution request has been sent, so release the unused lease.
                let _ = self.leases.release(&lease);
                return Err(DistributedExecutionError::AttemptObserver(error));
            }
        }
        let cancel_request = RemoteExecutionCancelRequest::from_execution(&request);
        let worker_id = worker.worker_id.clone();
        let mut execute_future = Box::pin(self.transport.execute(&worker_id, request));
        let started = std::time::Instant::now();
        let renewal_interval = std::cmp::max(lease_ttl / 3, Duration::from_millis(1));

        loop {
            tokio::select! {
                result = &mut execute_future => {
                    let release_result = self.leases.release(&lease);
                    if !release_result? {
                        return Err(DistributedExecutionError::LeaseReleaseRejected);
                    }
                    let response = result?;
                    self.validate_response(&response, &worker_id, &execution_id, lease.fencing_token)?;
                    return match &response.outcome {
                        RemoteExecutionOutcome::Succeeded { .. } => Ok(response),
                        RemoteExecutionOutcome::Failed { code, message } => {
                            Err(DistributedExecutionError::RemoteSkillFailed {
                                code: code.clone(),
                                message: message.clone(),
                            })
                        }
                    };
                }
                _ = cancellation.cancelled() => {
                    let response = self.transport.cancel(&worker_id, cancel_request.clone()).await
                        .map_err(|_| DistributedExecutionError::RemoteCancellationUnsupported)?;
                    self.validate_cancel_response(
                        &response,
                        &worker_id,
                        &execution_id,
                        lease.fencing_token,
                    )?;
                    return match response.status {
                        RemoteCancellationStatus::Accepted => {
                            Err(DistributedExecutionError::RemoteExecutionCancelled)
                        }
                        RemoteCancellationStatus::NotFound => {
                            Err(DistributedExecutionError::RemoteCancellationNotFound)
                        }
                    };
                }
                _ = tokio::time::sleep(renewal_interval) => {
                    let renewal_now = now_unix_ms.saturating_add(started.elapsed().as_millis());
                    match self.leases.renew(&lease, renewal_now, lease_ttl) {
                        Ok(Some(renewed)) => lease = renewed,
                        Ok(None) | Err(_) => {
                            // Best effort: stop the worker before returning a lost-lease
                            // result. The lease is not released by this coordinator.
                            let _ = self.transport.cancel(&worker_id, cancel_request.clone()).await;
                            return Err(DistributedExecutionError::LeaseRenewalLost);
                        }
                    }
                }
            }
        }
    }

    fn validate_response(
        &self,
        response: &RemoteExecutionResponse,
        worker_id: &str,
        execution_id: &str,
        fencing_token: u64,
    ) -> Result<(), DistributedExecutionError> {
        if response.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(DistributedExecutionError::ProtocolVersionMismatch {
                expected: WORKER_PROTOCOL_VERSION,
                actual: response.protocol_version,
            });
        }
        if response.worker_id != worker_id
            || response.execution_id != execution_id
            || response.fencing_token != fencing_token
        {
            return Err(DistributedExecutionError::ResponseCorrelationMismatch);
        }
        Ok(())
    }

    fn validate_cancel_response(
        &self,
        response: &RemoteExecutionCancelResponse,
        worker_id: &str,
        execution_id: &str,
        fencing_token: u64,
    ) -> Result<(), DistributedExecutionError> {
        if response.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(DistributedExecutionError::ProtocolVersionMismatch {
                expected: WORKER_PROTOCOL_VERSION,
                actual: response.protocol_version,
            });
        }
        if response.worker_id != worker_id
            || response.execution_id != execution_id
            || response.fencing_token != fencing_token
        {
            return Err(DistributedExecutionError::CancellationCorrelationMismatch);
        }
        Ok(())
    }

    pub fn coordinator_id(&self) -> &str {
        &self.coordinator_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExecutionLease;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct TestDirectory {
        workers: Vec<WorkerDescriptor>,
    }

    impl WorkerDirectory for TestDirectory {
        fn upsert(&self, _worker: WorkerDescriptor) -> Result<(), WorkerDirectoryError> {
            unreachable!("test directory is immutable")
        }
        fn remove(&self, _worker_id: &str) -> Result<bool, WorkerDirectoryError> {
            unreachable!("test directory is immutable")
        }
        fn list_workers(&self) -> Result<Vec<WorkerDescriptor>, WorkerDirectoryError> {
            Ok(self.workers.clone())
        }
    }

    #[derive(Default)]
    struct TestLeases {
        current: Mutex<Option<ExecutionLease>>,
        next_token: Mutex<u64>,
    }

    impl ExecutionLeaseStore for TestLeases {
        fn acquire(
            &self,
            resource_id: &str,
            owner_id: &str,
            now: u128,
            ttl: Duration,
        ) -> Result<LeaseAcquireOutcome, ReliabilityStoreError> {
            let mut current = self.current.lock().unwrap();
            if let Some(lease) = current.as_ref() {
                if lease.expires_at_unix_ms > now {
                    return Ok(LeaseAcquireOutcome::Held(lease.clone()));
                }
            }
            let mut token = self.next_token.lock().unwrap();
            *token += 1;
            let lease = ExecutionLease {
                resource_id: resource_id.to_owned(),
                owner_id: owner_id.to_owned(),
                expires_at_unix_ms: now + ttl.as_millis(),
                fencing_token: *token,
            };
            *current = Some(lease.clone());
            Ok(LeaseAcquireOutcome::Acquired(lease))
        }

        fn renew(
            &self,
            _lease: &ExecutionLease,
            _now: u128,
            _ttl: Duration,
        ) -> Result<Option<ExecutionLease>, ReliabilityStoreError> {
            Ok(None)
        }

        fn release(&self, lease: &ExecutionLease) -> Result<bool, ReliabilityStoreError> {
            let mut current = self.current.lock().unwrap();
            if current.as_ref() == Some(lease) {
                *current = None;
                Ok(true)
            } else {
                Ok(false)
            }
        }
    }

    #[derive(Default)]
    struct TestTransport {
        seen: Mutex<Option<(String, RemoteExecutionRequest)>>,
        queried: Mutex<Option<(String, RemoteExecutionStatusRequest)>>,
    }

    #[async_trait]
    impl WorkerTransport for TestTransport {
        async fn execute(
            &self,
            worker_id: &str,
            request: RemoteExecutionRequest,
        ) -> Result<RemoteExecutionResponse, WorkerTransportError> {
            *self.seen.lock().unwrap() = Some((worker_id.to_owned(), request.clone()));
            Ok(RemoteExecutionResponse {
                protocol_version: WORKER_PROTOCOL_VERSION,
                worker_id: worker_id.to_owned(),
                execution_id: request.execution_id,
                fencing_token: request.fencing_token,
                outcome: RemoteExecutionOutcome::Succeeded {
                    output: serde_json::json!({"ok": true}),
                },
            })
        }

        async fn query_status(
            &self,
            worker_id: &str,
            request: RemoteExecutionStatusRequest,
        ) -> Result<RemoteExecutionStatusResponse, WorkerTransportError> {
            *self.queried.lock().unwrap() = Some((worker_id.to_owned(), request.clone()));
            Ok(RemoteExecutionStatusResponse {
                protocol_version: WORKER_PROTOCOL_VERSION,
                worker_id: worker_id.to_owned(),
                execution_id: request.execution_id,
                lease_resource_id: request.lease_resource_id,
                fencing_token: request.fencing_token,
                state: RemoteExecutionState::Completed {
                    outcome: RemoteExecutionOutcome::Succeeded {
                        output: serde_json::json!({"recovered": true}),
                    },
                },
            })
        }
    }

    fn worker(id: &str, active: usize, capacity: usize, last_seen: u128) -> WorkerDescriptor {
        let mut worker = WorkerDescriptor::new(
            id,
            vec![WorkerSkill::new("text.uppercase", "1.0.0")],
            capacity,
            last_seen,
        );
        worker.active_executions = active;
        worker
    }

    #[tokio::test]
    async fn status_query_returns_correlated_terminal_result_without_dispatch() {
        let directory = TestDirectory {
            workers: Vec::new(),
        };
        let leases = TestLeases::default();
        let transport = TestTransport::default();
        let executor = DistributedExecutor::new(
            "coordinator-a",
            &directory,
            &leases,
            &transport,
            Duration::from_secs(1),
        );
        let mut node = crate::WorkflowNodeRecord::pending(
            "task-1",
            "workflow-1",
            "node-1",
            "text.uppercase",
            "1.0.0",
        );
        node.remote_attempt = Some(crate::WorkflowRemoteAttempt {
            protocol_version: WORKER_PROTOCOL_VERSION,
            worker_id: "worker-a".to_owned(),
            execution_id: "execution-1".to_owned(),
            lease_resource_id: "execution:execution-1".to_owned(),
            fencing_token: 44,
        });
        let recovery = crate::WorkflowRecoveryManager::new(Duration::from_secs(1));

        let response = recovery
            .query_remote_status(&executor, &node)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(response.worker_id, "worker-a");
        assert_eq!(response.fencing_token, 44);
        assert!(matches!(
            response.state,
            RemoteExecutionState::Completed {
                outcome: RemoteExecutionOutcome::Succeeded { .. }
            }
        ));
        assert!(transport.seen.lock().unwrap().is_none());
        assert_eq!(
            transport.queried.lock().unwrap().as_ref(),
            Some(&(
                "worker-a".to_owned(),
                RemoteExecutionStatusRequest {
                    protocol_version: WORKER_PROTOCOL_VERSION,
                    execution_id: "execution-1".to_owned(),
                    lease_resource_id: "execution:execution-1".to_owned(),
                    fencing_token: 44,
                },
            ))
        );
        assert!(leases.current.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn dispatch_selects_least_loaded_compatible_worker_and_passes_fencing_token() {
        let mut wrong_skill = worker("wrong-skill", 0, 4, 990);
        wrong_skill.skills = vec![WorkerSkill::new("text.word_count", "1.0.0")];

        let directory = TestDirectory {
            workers: vec![
                worker("worker-b", 2, 4, 990),
                worker("worker-a", 1, 4, 990),
                worker("stale", 0, 4, 1),
                wrong_skill,
            ],
        };
        let leases = TestLeases::default();
        let transport = TestTransport::default();
        let executor = DistributedExecutor::new(
            "coordinator-a",
            &directory,
            &leases,
            &transport,
            Duration::from_millis(100),
        );
        let request = RemoteExecutionRequest::new(
            "task-1",
            "execution-1",
            "node-1",
            "text.uppercase",
            "1.0.0",
            serde_json::json!({"text":"hello"}),
        )
        .with_idempotency_key("idem-1");

        let response = executor
            .dispatch(request, 1_000, Duration::from_secs(5))
            .await
            .unwrap();

        assert_eq!(response.worker_id, "worker-a");
        let seen = transport.seen.lock().unwrap().clone().unwrap();
        assert_eq!(seen.0, "worker-a");
        assert_eq!(seen.1.fencing_token, 1);
        assert_eq!(seen.1.idempotency_key.as_deref(), Some("idem-1"));
        assert_eq!(executor.coordinator_id(), "coordinator-a");
        assert!(leases.current.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn attempt_observer_runs_before_transport_dispatch() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct ObserverCheckingTransport(Arc<AtomicBool>);

        #[async_trait]
        impl WorkerTransport for ObserverCheckingTransport {
            async fn execute(
                &self,
                worker_id: &str,
                request: RemoteExecutionRequest,
            ) -> Result<RemoteExecutionResponse, WorkerTransportError> {
                assert!(self.0.load(Ordering::SeqCst));
                Ok(RemoteExecutionResponse {
                    protocol_version: WORKER_PROTOCOL_VERSION,
                    worker_id: worker_id.to_owned(),
                    execution_id: request.execution_id,
                    fencing_token: request.fencing_token,
                    outcome: RemoteExecutionOutcome::Succeeded {
                        output: serde_json::json!({"ok":true}),
                    },
                })
            }
        }

        let directory = TestDirectory {
            workers: vec![worker("worker-a", 0, 2, 1_000)],
        };
        let leases = TestLeases::default();
        let observed = Arc::new(AtomicBool::new(false));
        let transport = ObserverCheckingTransport(observed.clone());
        let executor = DistributedExecutor::new(
            "coordinator-a",
            &directory,
            &leases,
            &transport,
            Duration::from_secs(1),
        );
        let observer = |identity: &RemoteExecutionIdentity| -> Result<(), String> {
            assert_eq!(identity.worker_id, "worker-a");
            assert_eq!(identity.execution_id, "execution-1");
            assert_eq!(identity.lease_resource_id, "execution:execution-1");
            assert_eq!(identity.fencing_token, 1);
            observed.store(true, Ordering::SeqCst);
            Ok(())
        };

        executor
            .dispatch_with_cancellation_observed(
                RemoteExecutionRequest::new(
                    "task-1",
                    "execution-1",
                    "node-1",
                    "text.uppercase",
                    "1.0.0",
                    serde_json::json!({"text":"hello"}),
                ),
                1_000,
                Duration::from_secs(5),
                dco_core::CancellationToken::default(),
                Some(&observer),
            )
            .await
            .unwrap();
        assert!(observed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn observer_failure_prevents_transport_dispatch() {
        let directory = TestDirectory {
            workers: vec![worker("worker-a", 0, 2, 1_000)],
        };
        let leases = TestLeases::default();
        let transport = TestTransport::default();
        let executor = DistributedExecutor::new(
            "coordinator-a",
            &directory,
            &leases,
            &transport,
            Duration::from_secs(1),
        );
        let observer = |_identity: &RemoteExecutionIdentity| -> Result<(), String> {
            Err(String::from("journal unavailable"))
        };

        let result = executor
            .dispatch_with_cancellation_observed(
                RemoteExecutionRequest::new(
                    "task-1",
                    "execution-1",
                    "node-1",
                    "text.uppercase",
                    "1.0.0",
                    serde_json::json!({}),
                ),
                1_000,
                Duration::from_secs(5),
                dco_core::CancellationToken::default(),
                Some(&observer),
            )
            .await;

        assert!(matches!(
            result,
            Err(DistributedExecutionError::AttemptObserver(_))
        ));
        assert!(transport.seen.lock().unwrap().is_none());
        assert!(leases.current.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn dispatch_rejects_when_no_fresh_compatible_worker_exists() {
        let directory = TestDirectory {
            workers: vec![worker("worker-a", 0, 2, 1)],
        };
        let leases = TestLeases::default();
        let transport = TestTransport::default();
        let executor = DistributedExecutor::new(
            "coordinator-a",
            &directory,
            &leases,
            &transport,
            Duration::from_millis(10),
        );
        let request = RemoteExecutionRequest::new(
            "task-1",
            "execution-1",
            "node-1",
            "text.uppercase",
            "1.0.0",
            serde_json::json!({}),
        );
        let result = executor
            .dispatch(request, 1_000, Duration::from_secs(5))
            .await;
        assert!(matches!(
            result,
            Err(DistributedExecutionError::NoEligibleWorker { .. })
        ));
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    #[test]
    fn worker_liveness_is_conservative_about_stale_and_future_heartbeats() {
        let mut worker = WorkerDescriptor::new(
            "worker-1",
            vec![WorkerSkill::new("demo.echo", "1.0.0")],
            4,
            900,
        );
        assert_eq!(
            worker.liveness(1_000, Duration::from_millis(200)),
            WorkerLiveness::Fresh
        );
        assert_eq!(
            worker.liveness(1_100, Duration::from_millis(200)),
            WorkerLiveness::Fresh
        );
        assert_eq!(
            worker.liveness(1_101, Duration::from_millis(200)),
            WorkerLiveness::Stale
        );

        worker.last_seen_unix_ms = 1_001;
        assert_eq!(
            worker.liveness(1_000, Duration::from_secs(1)),
            WorkerLiveness::ClockSkew
        );
        worker.protocol_version = WORKER_PROTOCOL_VERSION + 1;
        assert_eq!(
            worker.liveness(1_000, Duration::from_secs(1)),
            WorkerLiveness::IncompatibleProtocol
        );
    }
}
