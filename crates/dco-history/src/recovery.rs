//! Conservative crash-recovery assessment.
//!
//! This module identifies stale executions and reports whether a retry may be
//! considered. It never replays work: the caller must reconstruct inputs and
//! independently enforce idempotency and authorization before starting a new run.

use std::time::Duration;

use dco_runtime::{ExecutionRecord, ExecutionStatus, ExecutionStore, ExecutionStoreError};

/// Host-supplied knowledge about the side effects of an execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetrySafety {
    /// The host has explicitly established that replay is idempotent.
    Idempotent,
    /// Replay may duplicate or compound external side effects.
    NonIdempotent,
    /// The host cannot establish the side-effect behavior.
    Unknown,
}

/// Recovery posture selected by the host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryPolicy {
    /// Never recommend retry; require operator/application review.
    ManualOnly,
    /// A retry may be considered only when the host explicitly attests idempotency.
    AllowIdempotentRetry,
}

/// Recommendation for a stale execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryRecommendation {
    ManualReview,
    RetryMayBeConsidered,
}

/// Why the recovery assessor produced its recommendation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryReason {
    ManualPolicy,
    SideEffectsNotIdempotent,
    IdempotencyNotEstablished,
    ExplicitlyDeclaredIdempotent,
}

/// A stale `Running` record requiring attention.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryAssessment {
    pub record: ExecutionRecord,
    pub age_ms: u128,
    pub recommendation: RecoveryRecommendation,
    pub reason: RecoveryReason,
}

/// Detects stale executions and classifies them without initiating replay.
#[derive(Debug, Clone)]
pub struct RecoveryManager {
    stale_after: Duration,
    policy: RecoveryPolicy,
}

impl RecoveryManager {
    pub fn new(stale_after: Duration, policy: RecoveryPolicy) -> Self {
        Self {
            stale_after,
            policy,
        }
    }

    /// Scan the latest records in a store. `now_unix_ms` is supplied by the
    /// caller to make recovery deterministic and straightforward to test.
    ///
    /// The callback must return `Idempotent` only when the host has established
    /// that replaying the complete execution is safe. Unknown is treated as
    /// unsafe. Terminal and non-stale records are omitted.
    pub fn scan<F>(
        &self,
        store: &dyn ExecutionStore,
        now_unix_ms: u128,
        mut retry_safety: F,
    ) -> Result<Vec<RecoveryAssessment>, ExecutionStoreError>
    where
        F: FnMut(&ExecutionRecord) -> RetrySafety,
    {
        let stale_after_ms = self.stale_after.as_millis();
        let mut assessments = Vec::new();

        for record in store.list_all()? {
            if record.status != ExecutionStatus::Running {
                continue;
            }

            // Clock skew must not turn a newly-started record into an old one.
            let age_ms = now_unix_ms.saturating_sub(record.started_at_unix_ms);
            if age_ms < stale_after_ms {
                continue;
            }

            let (recommendation, reason) = match (self.policy, retry_safety(&record)) {
                (RecoveryPolicy::AllowIdempotentRetry, RetrySafety::Idempotent) => (
                    RecoveryRecommendation::RetryMayBeConsidered,
                    RecoveryReason::ExplicitlyDeclaredIdempotent,
                ),
                (RecoveryPolicy::ManualOnly, _) => (
                    RecoveryRecommendation::ManualReview,
                    RecoveryReason::ManualPolicy,
                ),
                (_, RetrySafety::NonIdempotent) => (
                    RecoveryRecommendation::ManualReview,
                    RecoveryReason::SideEffectsNotIdempotent,
                ),
                (_, RetrySafety::Unknown) => (
                    RecoveryRecommendation::ManualReview,
                    RecoveryReason::IdempotencyNotEstablished,
                ),
            };

            assessments.push(RecoveryAssessment {
                record,
                age_ms,
                recommendation,
                reason,
            });
        }

        assessments.sort_by_key(|assessment| assessment.record.started_at_unix_ms);
        Ok(assessments)
    }
}
