//! Repeatable load/soak harnesses, resource-ceiling checks and SLO evaluation
//! for production-readiness reviews.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

#[derive(Debug, Error)]
pub enum ReadinessError {
    #[error("invalid readiness profile: {0}")]
    InvalidProfile(String),
    #[error("readiness task failed to join: {0}")]
    TaskJoin(String),
    #[error("readiness semaphore closed")]
    SemaphoreClosed,
    #[error("readiness lock was poisoned")]
    LockPoisoned,
}

#[async_trait]
pub trait LoadOperation: Send + Sync {
    async fn run(&self) -> Result<(), String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadProfile {
    pub operations: usize,
    pub concurrency: usize,
    pub operation_timeout: Duration,
}

impl LoadProfile {
    pub fn new(
        operations: usize,
        concurrency: usize,
        operation_timeout: Duration,
    ) -> Result<Self, ReadinessError> {
        let profile = Self {
            operations,
            concurrency,
            operation_timeout,
        };
        profile.validate()?;
        Ok(profile)
    }

    pub fn validate(&self) -> Result<(), ReadinessError> {
        if self.operations == 0 {
            return Err(ReadinessError::InvalidProfile(
                "operations must be greater than zero".to_owned(),
            ));
        }
        if self.concurrency == 0 {
            return Err(ReadinessError::InvalidProfile(
                "concurrency must be greater than zero".to_owned(),
            ));
        }
        if self.operation_timeout.is_zero() {
            return Err(ReadinessError::InvalidProfile(
                "operation_timeout must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadReport {
    pub operations: usize,
    pub completed: usize,
    pub failed: usize,
    pub timed_out: usize,
    pub success_rate_bps: u16,
    pub p50_latency_ms: u64,
    pub p95_latency_ms: u64,
    pub p99_latency_ms: u64,
    pub max_latency_ms: u64,
    pub throughput_per_sec: u64,
    pub elapsed_ms: u128,
    pub failures_by_message: BTreeMap<String, usize>,
}

pub async fn run_load(
    profile: LoadProfile,
    operation: Arc<dyn LoadOperation>,
) -> Result<LoadReport, ReadinessError> {
    profile.validate()?;
    let started = Instant::now();
    let semaphore = Arc::new(Semaphore::new(profile.concurrency));
    let mut tasks = JoinSet::new();
    for _ in 0..profile.operations {
        let permit = Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .map_err(|_| ReadinessError::SemaphoreClosed)?;
        let operation = Arc::clone(&operation);
        let timeout = profile.operation_timeout;
        tasks.spawn(async move {
            let _permit = permit;
            let start = Instant::now();
            let result = tokio::time::timeout(timeout, operation.run()).await;
            (start.elapsed().as_millis() as u64, result)
        });
    }

    let mut latencies = Vec::with_capacity(profile.operations);
    let mut completed = 0usize;
    let mut failed = 0usize;
    let mut timed_out = 0usize;
    let mut failures_by_message = BTreeMap::new();
    while let Some(joined) = tasks.join_next().await {
        let (latency, result) =
            joined.map_err(|error| ReadinessError::TaskJoin(error.to_string()))?;
        latencies.push(latency);
        match result {
            Ok(Ok(())) => completed += 1,
            Ok(Err(message)) => {
                failed += 1;
                *failures_by_message.entry(message).or_insert(0) += 1;
            }
            Err(_) => timed_out += 1,
        }
    }

    let elapsed = started.elapsed();
    Ok(LoadReport {
        operations: profile.operations,
        completed,
        failed,
        timed_out,
        success_rate_bps: rate_bps(completed as u64, profile.operations as u64),
        p50_latency_ms: percentile(&latencies, 0.50),
        p95_latency_ms: percentile(&latencies, 0.95),
        p99_latency_ms: percentile(&latencies, 0.99),
        max_latency_ms: latencies.iter().copied().max().unwrap_or_default(),
        throughput_per_sec: (profile.operations as f64
            / elapsed.as_secs_f64().max(f64::MIN_POSITIVE)) as u64,
        elapsed_ms: elapsed.as_millis(),
        failures_by_message,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoakProfile {
    pub duration: Duration,
    pub concurrency: usize,
    pub operation_timeout: Duration,
}

impl SoakProfile {
    pub fn new(
        duration: Duration,
        concurrency: usize,
        operation_timeout: Duration,
    ) -> Result<Self, ReadinessError> {
        let profile = Self {
            duration,
            concurrency,
            operation_timeout,
        };
        profile.validate()?;
        Ok(profile)
    }

    pub fn validate(&self) -> Result<(), ReadinessError> {
        if self.duration.is_zero() {
            return Err(ReadinessError::InvalidProfile(
                "soak duration must be greater than zero".to_owned(),
            ));
        }
        if self.concurrency == 0 {
            return Err(ReadinessError::InvalidProfile(
                "soak concurrency must be greater than zero".to_owned(),
            ));
        }
        if self.operation_timeout.is_zero() {
            return Err(ReadinessError::InvalidProfile(
                "soak operation_timeout must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct SoakState {
    completed: usize,
    failed: usize,
    timed_out: usize,
    latencies: Vec<u64>,
    failures_by_message: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SoakReport {
    pub completed: usize,
    pub failed: usize,
    pub timed_out: usize,
    pub success_rate_bps: u16,
    pub p95_latency_ms: u64,
    pub max_latency_ms: u64,
    pub elapsed_ms: u128,
    pub failures_by_message: BTreeMap<String, usize>,
}

pub async fn run_soak(
    profile: SoakProfile,
    operation: Arc<dyn LoadOperation>,
) -> Result<SoakReport, ReadinessError> {
    profile.validate()?;
    let started = Instant::now();
    let deadline = started + profile.duration;
    let state = Arc::new(Mutex::new(SoakState::default()));
    let mut tasks = JoinSet::new();
    for _ in 0..profile.concurrency {
        let operation = Arc::clone(&operation);
        let state = Arc::clone(&state);
        let operation_timeout = profile.operation_timeout;
        tasks.spawn(async move {
            while Instant::now() < deadline {
                let start = Instant::now();
                let result = tokio::time::timeout(operation_timeout, operation.run()).await;
                let latency = start.elapsed().as_millis() as u64;
                let mut state = state.lock().map_err(|_| ReadinessError::LockPoisoned)?;
                state.latencies.push(latency);
                match result {
                    Ok(Ok(())) => state.completed += 1,
                    Ok(Err(message)) => {
                        state.failed += 1;
                        *state.failures_by_message.entry(message).or_insert(0) += 1;
                    }
                    Err(_) => state.timed_out += 1,
                }
            }
            Ok::<(), ReadinessError>(())
        });
    }
    while let Some(joined) = tasks.join_next().await {
        joined.map_err(|error| ReadinessError::TaskJoin(error.to_string()))??;
    }
    let elapsed = started.elapsed();
    let state = state.lock().map_err(|_| ReadinessError::LockPoisoned)?;
    let total = state.completed + state.failed + state.timed_out;
    Ok(SoakReport {
        completed: state.completed,
        failed: state.failed,
        timed_out: state.timed_out,
        success_rate_bps: rate_bps(state.completed as u64, total as u64),
        p95_latency_ms: percentile(&state.latencies, 0.95),
        max_latency_ms: state.latencies.iter().copied().max().unwrap_or_default(),
        elapsed_ms: elapsed.as_millis(),
        failures_by_message: state.failures_by_message.clone(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationSample {
    pub latency_ms: u64,
    pub cost_micros: u64,
    pub concurrent_operations: usize,
    pub memory_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceCeiling {
    pub max_latency_ms: u64,
    pub max_cost_micros_per_operation: u64,
    pub max_concurrent_operations: usize,
    pub max_memory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum CeilingViolation {
    Latency { actual: u64, maximum: u64 },
    Cost { actual: u64, maximum: u64 },
    Concurrency { actual: usize, maximum: usize },
    Memory { actual: u64, maximum: u64 },
}

impl ResourceCeiling {
    pub fn evaluate(&self, sample: &OperationSample) -> Vec<CeilingViolation> {
        let mut violations = Vec::new();
        if sample.latency_ms > self.max_latency_ms {
            violations.push(CeilingViolation::Latency {
                actual: sample.latency_ms,
                maximum: self.max_latency_ms,
            });
        }
        if sample.cost_micros > self.max_cost_micros_per_operation {
            violations.push(CeilingViolation::Cost {
                actual: sample.cost_micros,
                maximum: self.max_cost_micros_per_operation,
            });
        }
        if sample.concurrent_operations > self.max_concurrent_operations {
            violations.push(CeilingViolation::Concurrency {
                actual: sample.concurrent_operations,
                maximum: self.max_concurrent_operations,
            });
        }
        if sample.memory_bytes > self.max_memory_bytes {
            violations.push(CeilingViolation::Memory {
                actual: sample.memory_bytes,
                maximum: self.max_memory_bytes,
            });
        }
        violations
    }

    pub fn within_ceiling(&self, sample: &OperationSample) -> bool {
        self.evaluate(sample).is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SloTarget {
    pub name: String,
    pub target_bps: u16,
}

impl SloTarget {
    pub fn new(name: impl Into<String>, target_bps: u16) -> Result<Self, ReadinessError> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(ReadinessError::InvalidProfile(
                "SLO name must be non-empty".to_owned(),
            ));
        }
        if target_bps == 0 || target_bps > 10_000 {
            return Err(ReadinessError::InvalidProfile(
                "SLO target_bps must be between 1 and 10000".to_owned(),
            ));
        }
        Ok(Self { name, target_bps })
    }

    pub fn evaluate(&self, measurement: SloMeasurement) -> SloResult {
        if measurement.total == 0 {
            return SloResult {
                name: self.name.clone(),
                actual_bps: 0,
                target_bps: self.target_bps,
                status: SloStatus::NoData,
            };
        }
        let actual_bps = rate_bps(measurement.successful, measurement.total);
        SloResult {
            name: self.name.clone(),
            actual_bps,
            target_bps: self.target_bps,
            status: if actual_bps >= self.target_bps {
                SloStatus::Met
            } else {
                SloStatus::Breached
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SloMeasurement {
    pub successful: u64,
    pub total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SloStatus {
    Met,
    Breached,
    NoData,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SloResult {
    pub name: String,
    pub actual_bps: u16,
    pub target_bps: u16,
    pub status: SloStatus,
}

fn rate_bps(successful: u64, total: u64) -> u16 {
    if total == 0 {
        return 0;
    }
    ((successful as u128 * 10_000) / total as u128) as u16
}

fn percentile(values: &[u64], percentile: f64) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let index = ((sorted.len() - 1) as f64 * percentile).round() as usize;
    sorted[index]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Fast;
    #[async_trait]
    impl LoadOperation for Fast {
        async fn run(&self) -> Result<(), String> {
            Ok(())
        }
    }

    struct Failing;
    #[async_trait]
    impl LoadOperation for Failing {
        async fn run(&self) -> Result<(), String> {
            Err("deliberate".to_owned())
        }
    }

    struct Slow;
    #[async_trait]
    impl LoadOperation for Slow {
        async fn run(&self) -> Result<(), String> {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(())
        }
    }

    struct Counting(Arc<AtomicUsize>);
    #[async_trait]
    impl LoadOperation for Counting {
        async fn run(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn load_report_counts_success_failure_and_timeout() {
        let profile = LoadProfile::new(4, 2, Duration::from_millis(5)).unwrap();
        let report = run_load(profile, Arc::new(Slow)).await.unwrap();
        assert_eq!(report.operations, 4);
        assert_eq!(report.timed_out, 4);
        assert_eq!(report.completed, 0);
        assert_eq!(report.success_rate_bps, 0);

        let report = run_load(
            LoadProfile::new(3, 1, Duration::from_secs(1)).unwrap(),
            Arc::new(Failing),
        )
        .await
        .unwrap();
        assert_eq!(report.failed, 3);
        assert_eq!(report.failures_by_message.get("deliberate"), Some(&3));
    }

    #[tokio::test]
    async fn load_report_computes_throughput_and_success_rate() {
        let report = run_load(
            LoadProfile::new(10, 4, Duration::from_secs(1)).unwrap(),
            Arc::new(Fast),
        )
        .await
        .unwrap();
        assert_eq!(report.completed, 10);
        assert_eq!(report.success_rate_bps, 10_000);
        assert!(report.elapsed_ms <= 1_000);
        assert!(report.throughput_per_sec > 0);
    }

    #[tokio::test]
    async fn soak_runs_until_duration_and_counts_operations() {
        let operations = Arc::new(AtomicUsize::new(0));
        let report = run_soak(
            SoakProfile::new(Duration::from_millis(30), 2, Duration::from_millis(100)).unwrap(),
            Arc::new(Counting(Arc::clone(&operations))),
        )
        .await
        .unwrap();
        assert!(operations.load(Ordering::SeqCst) > 0);
        assert_eq!(report.completed, operations.load(Ordering::SeqCst));
        assert_eq!(report.failed, 0);
        assert!(report.elapsed_ms >= 30);
    }

    #[test]
    fn resource_ceiling_reports_each_violation() {
        let ceiling = ResourceCeiling {
            max_latency_ms: 10,
            max_cost_micros_per_operation: 5,
            max_concurrent_operations: 2,
            max_memory_bytes: 100,
        };
        let sample = OperationSample {
            latency_ms: 20,
            cost_micros: 10,
            concurrent_operations: 3,
            memory_bytes: 200,
        };
        assert_eq!(ceiling.evaluate(&sample).len(), 4);
        assert!(!ceiling.within_ceiling(&sample));
        assert!(ceiling.within_ceiling(&OperationSample {
            latency_ms: 1,
            cost_micros: 1,
            concurrent_operations: 1,
            memory_bytes: 1,
        }));
    }

    #[test]
    fn slo_evaluation_reports_met_breached_and_no_data() {
        let target = SloTarget::new("workflow success", 9_900).unwrap();
        assert_eq!(
            target
                .evaluate(SloMeasurement {
                    successful: 100,
                    total: 100
                })
                .status,
            SloStatus::Met
        );
        assert_eq!(
            target
                .evaluate(SloMeasurement {
                    successful: 98,
                    total: 100
                })
                .status,
            SloStatus::Breached
        );
        assert_eq!(
            target
                .evaluate(SloMeasurement {
                    successful: 0,
                    total: 0
                })
                .status,
            SloStatus::NoData
        );
        assert!(SloTarget::new("bad", 0).is_err());
    }
}
