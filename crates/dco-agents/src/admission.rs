use serde::{Deserialize, Serialize};

use crate::AgentId;

/// Comparative measurements used to justify an agent-based path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEvaluationMetrics {
    pub latency_ms: u64,
    pub cost_micros: u64,
    /// Quality in basis points, where 10_000 is perfect.
    pub quality_score_bps: u16,
    /// Host-assigned operational complexity from 1 (simple) to 5 (complex).
    pub operational_complexity: u8,
}

impl AgentEvaluationMetrics {
    pub fn new(
        latency_ms: u64,
        cost_micros: u64,
        quality_score_bps: u16,
        operational_complexity: u8,
    ) -> Self {
        Self {
            latency_ms,
            cost_micros,
            quality_score_bps,
            operational_complexity,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.quality_score_bps > 10_000 {
            return Err("quality_score_bps must be at most 10000".to_owned());
        }
        if !(1..=5).contains(&self.operational_complexity) {
            return Err("operational_complexity must be between 1 and 5".to_owned());
        }
        Ok(())
    }
}

/// One measured agent execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEvaluationSample {
    pub agent_id: AgentId,
    pub task_id: String,
    pub execution_id: String,
    pub latency_ms: u64,
    pub cost_micros: u64,
    pub quality_score_bps: u16,
    pub operational_complexity: u8,
    pub succeeded: bool,
}

/// Aggregate measurements used for admission review.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEvaluationSummary {
    pub samples: usize,
    pub successes: usize,
    pub success_rate_bps: u16,
    pub average_latency_ms: u64,
    pub total_cost_micros: u64,
    pub average_quality_bps: u16,
    pub max_operational_complexity: u8,
}

impl AgentEvaluationSummary {
    pub fn from_samples(samples: &[AgentEvaluationSample]) -> Self {
        if samples.is_empty() {
            return Self {
                samples: 0,
                successes: 0,
                success_rate_bps: 0,
                average_latency_ms: 0,
                total_cost_micros: 0,
                average_quality_bps: 0,
                max_operational_complexity: 0,
            };
        }

        let count = samples.len();
        let successes = samples.iter().filter(|sample| sample.succeeded).count();
        let total_latency: u128 = samples.iter().map(|sample| sample.latency_ms as u128).sum();
        let total_cost: u128 = samples
            .iter()
            .map(|sample| sample.cost_micros as u128)
            .sum();
        let total_quality: u128 = samples
            .iter()
            .map(|sample| sample.quality_score_bps as u128)
            .sum();
        let max_complexity = samples
            .iter()
            .map(|sample| sample.operational_complexity)
            .max()
            .unwrap_or(0);

        Self {
            samples: count,
            successes,
            success_rate_bps: ((successes as u128 * 10_000) / count as u128) as u16,
            average_latency_ms: (total_latency / count as u128) as u64,
            total_cost_micros: total_cost as u64,
            average_quality_bps: (total_quality / count as u128) as u16,
            max_operational_complexity: max_complexity,
        }
    }
}

/// Input to the admission gate. The justification is mandatory documentation
/// explaining why a plain skill/DAG workflow is insufficient.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentAdmissionRequest {
    pub workload: String,
    pub justification: String,
    pub agent_metrics: AgentEvaluationMetrics,
    pub dag_metrics: AgentEvaluationMetrics,
}

impl AgentAdmissionRequest {
    pub fn new(
        workload: impl Into<String>,
        justification: impl Into<String>,
        agent_metrics: AgentEvaluationMetrics,
        dag_metrics: AgentEvaluationMetrics,
    ) -> Self {
        Self {
            workload: workload.into(),
            justification: justification.into(),
            agent_metrics,
            dag_metrics,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentAdmissionCriteria {
    pub min_justification_chars: usize,
    pub min_quality_improvement_bps: u16,
    pub max_latency_overhead_percent: u16,
    pub max_cost_overhead_percent: u16,
    pub max_operational_complexity: u8,
}

impl Default for AgentAdmissionCriteria {
    fn default() -> Self {
        Self {
            min_justification_chars: 32,
            min_quality_improvement_bps: 500,
            max_latency_overhead_percent: 100,
            max_cost_overhead_percent: 100,
            max_operational_complexity: 3,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentAdmissionDecision {
    pub admitted: bool,
    pub reasons: Vec<String>,
    pub quality_improvement_bps: i64,
    pub latency_overhead_percent: i64,
    pub cost_overhead_percent: i64,
    pub operational_complexity: u8,
}

/// Deterministic host-side admission policy for agent-based workloads.
pub struct AgentAdmissionGate {
    criteria: AgentAdmissionCriteria,
}

impl AgentAdmissionGate {
    pub fn new(criteria: AgentAdmissionCriteria) -> Self {
        Self { criteria }
    }

    pub fn criteria(&self) -> &AgentAdmissionCriteria {
        &self.criteria
    }

    pub fn evaluate(&self, request: &AgentAdmissionRequest) -> AgentAdmissionDecision {
        let quality_improvement_bps = request.agent_metrics.quality_score_bps as i64
            - request.dag_metrics.quality_score_bps as i64;
        let latency_overhead_percent = overhead_percent(
            request.agent_metrics.latency_ms,
            request.dag_metrics.latency_ms,
        );
        let cost_overhead_percent = overhead_percent(
            request.agent_metrics.cost_micros,
            request.dag_metrics.cost_micros,
        );
        let operational_complexity = request.agent_metrics.operational_complexity;
        let mut reasons = Vec::new();

        if request.workload.trim().is_empty() {
            reasons.push("workload must be documented".to_owned());
        }
        if request.justification.trim().chars().count() < self.criteria.min_justification_chars {
            reasons.push(format!(
                "justification must contain at least {} characters",
                self.criteria.min_justification_chars
            ));
        }
        if let Err(error) = request.agent_metrics.validate() {
            reasons.push(format!("agent metrics are invalid: {error}"));
        }
        if let Err(error) = request.dag_metrics.validate() {
            reasons.push(format!("DAG metrics are invalid: {error}"));
        }
        if quality_improvement_bps < self.criteria.min_quality_improvement_bps as i64 {
            reasons.push(format!(
                "quality improvement {} bps is below the required {} bps",
                quality_improvement_bps, self.criteria.min_quality_improvement_bps
            ));
        }
        if latency_overhead_percent > self.criteria.max_latency_overhead_percent as i64 {
            reasons.push(format!(
                "latency overhead {latency_overhead_percent}% exceeds {}%",
                self.criteria.max_latency_overhead_percent
            ));
        }
        if cost_overhead_percent > self.criteria.max_cost_overhead_percent as i64 {
            reasons.push(format!(
                "cost overhead {cost_overhead_percent}% exceeds {}%",
                self.criteria.max_cost_overhead_percent
            ));
        }
        if operational_complexity > self.criteria.max_operational_complexity {
            reasons.push(format!(
                "operational complexity {operational_complexity} exceeds {}",
                self.criteria.max_operational_complexity
            ));
        }

        AgentAdmissionDecision {
            admitted: reasons.is_empty(),
            reasons,
            quality_improvement_bps,
            latency_overhead_percent,
            cost_overhead_percent,
            operational_complexity,
        }
    }
}

fn overhead_percent(candidate: u64, baseline: u64) -> i64 {
    if baseline == 0 {
        return if candidate == 0 { 0 } else { i64::MAX };
    }
    let difference = candidate as i128 - baseline as i128;
    ((difference * 100) / baseline as i128) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metrics(
        latency_ms: u64,
        cost_micros: u64,
        quality_score_bps: u16,
        operational_complexity: u8,
    ) -> AgentEvaluationMetrics {
        AgentEvaluationMetrics::new(
            latency_ms,
            cost_micros,
            quality_score_bps,
            operational_complexity,
        )
    }

    fn request() -> AgentAdmissionRequest {
        AgentAdmissionRequest::new(
            "multi-step incident triage",
            "Deterministic DAG cannot adapt to ambiguous evidence or request clarification.",
            metrics(1_500, 150, 9_000, 2),
            metrics(1_000, 100, 8_000, 1),
        )
    }

    #[test]
    fn admission_accepts_a_documented_quality_improvement() {
        let decision =
            AgentAdmissionGate::new(AgentAdmissionCriteria::default()).evaluate(&request());
        assert!(decision.admitted);
        assert!(decision.reasons.is_empty());
        assert_eq!(decision.quality_improvement_bps, 1_000);
        assert_eq!(decision.latency_overhead_percent, 50);
        assert_eq!(decision.cost_overhead_percent, 50);
    }

    #[test]
    fn admission_requires_a_documented_reason() {
        let mut request = request();
        request.justification = "agents are cool".to_owned();
        let decision =
            AgentAdmissionGate::new(AgentAdmissionCriteria::default()).evaluate(&request);
        assert!(!decision.admitted);
        assert!(decision
            .reasons
            .iter()
            .any(|reason| reason.contains("justification")));
    }

    #[test]
    fn admission_requires_quality_improvement() {
        let mut request = request();
        request.agent_metrics = metrics(1_500, 150, 8_200, 2);
        let decision =
            AgentAdmissionGate::new(AgentAdmissionCriteria::default()).evaluate(&request);
        assert!(!decision.admitted);
        assert!(decision
            .reasons
            .iter()
            .any(|reason| reason.contains("quality improvement")));
    }

    #[test]
    fn admission_rejects_latency_cost_and_complexity_regressions() {
        let mut request = request();
        request.agent_metrics = metrics(3_000, 300, 9_000, 5);
        let decision =
            AgentAdmissionGate::new(AgentAdmissionCriteria::default()).evaluate(&request);
        assert!(!decision.admitted);
        assert!(decision
            .reasons
            .iter()
            .any(|reason| reason.contains("latency overhead")));
        assert!(decision
            .reasons
            .iter()
            .any(|reason| reason.contains("cost overhead")));
        assert!(decision
            .reasons
            .iter()
            .any(|reason| reason.contains("operational complexity")));
    }

    #[test]
    fn admission_rejects_invalid_metrics() {
        let mut request = request();
        request.agent_metrics = metrics(1_000, 100, 20_000, 0);
        let decision =
            AgentAdmissionGate::new(AgentAdmissionCriteria::default()).evaluate(&request);
        assert!(!decision.admitted);
        assert!(decision
            .reasons
            .iter()
            .any(|reason| reason.contains("agent metrics are invalid")));
    }

    #[test]
    fn admission_treats_nonzero_cost_over_a_zero_baseline_as_unbounded() {
        let mut request = request();
        request.dag_metrics = metrics(0, 0, 8_000, 1);
        request.agent_metrics = metrics(1, 1, 9_000, 2);
        let decision =
            AgentAdmissionGate::new(AgentAdmissionCriteria::default()).evaluate(&request);
        assert!(!decision.admitted);
        assert_eq!(decision.latency_overhead_percent, i64::MAX);
        assert_eq!(decision.cost_overhead_percent, i64::MAX);
    }

    #[test]
    fn evaluation_summary_aggregates_samples() {
        let agent_id = AgentId::new("agent-a").unwrap();
        let samples = vec![
            AgentEvaluationSample {
                agent_id: agent_id.clone(),
                task_id: "task-1".to_owned(),
                execution_id: "exec-1".to_owned(),
                latency_ms: 100,
                cost_micros: 10,
                quality_score_bps: 8_000,
                operational_complexity: 2,
                succeeded: true,
            },
            AgentEvaluationSample {
                agent_id,
                task_id: "task-2".to_owned(),
                execution_id: "exec-2".to_owned(),
                latency_ms: 300,
                cost_micros: 30,
                quality_score_bps: 9_000,
                operational_complexity: 3,
                succeeded: false,
            },
        ];

        let summary = AgentEvaluationSummary::from_samples(&samples);
        assert_eq!(summary.samples, 2);
        assert_eq!(summary.successes, 1);
        assert_eq!(summary.success_rate_bps, 5_000);
        assert_eq!(summary.average_latency_ms, 200);
        assert_eq!(summary.total_cost_micros, 40);
        assert_eq!(summary.average_quality_bps, 8_500);
        assert_eq!(summary.max_operational_complexity, 3);

        let empty = AgentEvaluationSummary::from_samples(&[]);
        assert_eq!(empty.samples, 0);
        assert_eq!(empty.success_rate_bps, 0);
    }
}
