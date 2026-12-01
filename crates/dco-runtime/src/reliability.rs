use std::time::Duration;

use thiserror::Error;

/// A time-bounded claim on an execution/recovery resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionLease {
    pub resource_id: String,
    pub owner_id: String,
    pub expires_at_unix_ms: u128,
    /// Monotonically increasing per resource; consumers should reject stale fencing tokens.
    pub fencing_token: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseAcquireOutcome {
    Acquired(ExecutionLease),
    Held(ExecutionLease),
}

/// Atomic lease storage shared by every coordinator that may contend for a resource.
///
/// Implementations must make acquire/renew/release linearizable across processes.
/// Fencing tokens must increase monotonically for each resource. Renewal must
/// reject expired or stale leases; release must reject stale owner/token pairs.
pub trait ExecutionLeaseStore: Send + Sync {
    fn acquire(
        &self,
        resource_id: &str,
        owner_id: &str,
        now_unix_ms: u128,
        ttl: Duration,
    ) -> Result<LeaseAcquireOutcome, ReliabilityStoreError>;

    fn renew(
        &self,
        lease: &ExecutionLease,
        now_unix_ms: u128,
        ttl: Duration,
    ) -> Result<Option<ExecutionLease>, ReliabilityStoreError>;

    fn release(&self, lease: &ExecutionLease) -> Result<bool, ReliabilityStoreError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdempotencyState {
    InProgress,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotencyEntry {
    pub key: String,
    pub execution_id: String,
    pub state: IdempotencyState,
    pub updated_at_unix_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdempotencyReservation {
    Reserved,
    AlreadyExists(IdempotencyEntry),
}

pub trait IdempotencyStore: Send + Sync {
    /// Atomically reserve a key. Existing keys are never silently reused.
    fn reserve(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<IdempotencyReservation, ReliabilityStoreError>;

    fn mark_succeeded(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError>;

    fn mark_failed(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError>;

    fn get(&self, key: &str) -> Result<Option<IdempotencyEntry>, ReliabilityStoreError>;
}

#[derive(Debug, Error)]
#[error("execution reliability store error: {0}")]
pub struct ReliabilityStoreError(pub String);

impl ReliabilityStoreError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// Bounded retry schedule. `max_attempts` includes the initial attempt.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: usize,
    pub initial_delay: Duration,
    pub max_delay: Duration,
}

impl RetryPolicy {
    pub fn new(max_attempts: usize, initial_delay: Duration, max_delay: Duration) -> Self {
        Self {
            max_attempts,
            initial_delay,
            max_delay,
        }
    }

    pub fn delay_before_retry(&self, retry_number: usize) -> Duration {
        let mut delay = self.initial_delay;
        for _ in 1..retry_number {
            delay = delay.saturating_mul(2);
            if delay >= self.max_delay {
                return self.max_delay;
            }
        }
        delay.min(self.max_delay)
    }
}

/// The host decides which errors are transient. No error is retryable by default.
pub trait RetryClassifier: Send + Sync {
    fn is_retryable(&self, error: &crate::RuntimeError) -> bool;
}

pub(crate) fn unix_now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
