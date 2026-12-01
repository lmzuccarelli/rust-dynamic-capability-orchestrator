//! Provider-neutral observability primitives for DCO operations.
//!
//! This crate defines low-cardinality metrics, correlation identifiers,
//! structured health probes, alert routing and telemetry-safety validation. It
//! does not depend on a specific dashboard, collector or alerting vendor.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

const MAX_ID_LEN: usize = 256;
const MAX_LABEL_VALUE_LEN: usize = 128;
const MAX_LABELS: usize = 8;
const MAX_METRIC_NAME_LEN: usize = 128;
const MAX_SUMMARY_LEN: usize = 512;

const SENSITIVE_LABEL_TERMS: &[&str] = &[
    "payload",
    "secret",
    "token",
    "password",
    "authorization",
    "credential",
    "api_key",
    "input",
    "output",
    "prompt",
    "response",
];

#[derive(Debug, Error)]
pub enum TelemetryError {
    #[error("invalid correlation identifier: {0}")]
    InvalidCorrelation(String),
    #[error("invalid trace context: {0}")]
    InvalidTrace(String),
    #[error("invalid metric name: {0}")]
    InvalidMetricName(String),
    #[error("invalid metric label: {0}")]
    InvalidLabel(String),
    #[error("metric '{0}' already exists with a different kind")]
    MetricKindConflict(String),
    #[error("invalid health report: {0}")]
    InvalidHealth(String),
    #[error("operational alert sink failed: {0}")]
    AlertSink(String),
    #[error("telemetry registry lock was poisoned")]
    LockPoisoned,
}

fn validate_text(label: &str, value: &str, maximum: usize) -> Result<(), TelemetryError> {
    if value.trim().is_empty() {
        return Err(TelemetryError::InvalidCorrelation(format!(
            "{label} must be non-empty"
        )));
    }
    if value.len() > maximum {
        return Err(TelemetryError::InvalidCorrelation(format!(
            "{label} exceeds {maximum} characters"
        )));
    }
    if value.chars().any(char::is_control) {
        return Err(TelemetryError::InvalidCorrelation(format!(
            "{label} must not contain control characters"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceContext {
    pub trace_id: String,
    pub span_id: String,
}

impl TraceContext {
    pub fn new(
        trace_id: impl Into<String>,
        span_id: impl Into<String>,
    ) -> Result<Self, TelemetryError> {
        let trace_id = trace_id.into();
        let span_id = span_id.into();
        if trace_id.len() != 32
            || !trace_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(TelemetryError::InvalidTrace(
                "trace_id must be 32 lowercase hexadecimal characters".to_owned(),
            ));
        }
        if span_id.len() != 16
            || !span_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(TelemetryError::InvalidTrace(
                "span_id must be 16 lowercase hexadecimal characters".to_owned(),
            ));
        }
        Ok(Self { trace_id, span_id })
    }

    pub fn child(&self, span_id: impl Into<String>) -> Result<Self, TelemetryError> {
        Self::new(self.trace_id.clone(), span_id)
    }

    pub fn traceparent(&self) -> String {
        format!("00-{}-{}-01", self.trace_id, self.span_id)
    }
}

/// Correlation identifiers attached to logs, traces and operational alerts.
/// Payloads, prompts, responses and credentials must never be added here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorrelationIds {
    pub task_id: String,
    pub execution_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requesting_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<TraceContext>,
}

impl CorrelationIds {
    pub fn new(
        task_id: impl Into<String>,
        execution_id: impl Into<String>,
    ) -> Result<Self, TelemetryError> {
        let ids = Self {
            task_id: task_id.into(),
            execution_id: execution_id.into(),
            workflow_execution_id: None,
            node_id: None,
            worker_id: None,
            principal_id: None,
            tenant_id: None,
            requesting_agent_id: None,
            trace: None,
        };
        ids.validate()?;
        Ok(ids)
    }

    pub fn with_workflow_execution_id(mut self, value: impl Into<String>) -> Self {
        self.workflow_execution_id = Some(value.into());
        self
    }

    pub fn with_node_id(mut self, value: impl Into<String>) -> Self {
        self.node_id = Some(value.into());
        self
    }

    pub fn with_worker_id(mut self, value: impl Into<String>) -> Self {
        self.worker_id = Some(value.into());
        self
    }

    pub fn with_principal_id(mut self, value: impl Into<String>) -> Self {
        self.principal_id = Some(value.into());
        self
    }

    pub fn with_tenant_id(mut self, value: impl Into<String>) -> Self {
        self.tenant_id = Some(value.into());
        self
    }

    pub fn with_requesting_agent_id(mut self, value: impl Into<String>) -> Self {
        self.requesting_agent_id = Some(value.into());
        self
    }

    pub fn with_trace(mut self, trace: TraceContext) -> Self {
        self.trace = Some(trace);
        self
    }

    pub fn validate(&self) -> Result<(), TelemetryError> {
        validate_text("task_id", &self.task_id, MAX_ID_LEN)?;
        validate_text("execution_id", &self.execution_id, MAX_ID_LEN)?;
        for (name, value) in [
            ("workflow_execution_id", &self.workflow_execution_id),
            ("node_id", &self.node_id),
            ("worker_id", &self.worker_id),
            ("principal_id", &self.principal_id),
            ("tenant_id", &self.tenant_id),
            ("requesting_agent_id", &self.requesting_agent_id),
        ] {
            if let Some(value) = value {
                validate_text(name, value, MAX_ID_LEN)?;
            }
        }
        Ok(())
    }

    /// Create a standard tracing span carrying only correlation identifiers.
    pub fn span(&self) -> tracing::Span {
        tracing::info_span!(
            "dco.operation",
            task_id = %self.task_id,
            execution_id = %self.execution_id,
            workflow_execution_id = ?self.workflow_execution_id,
            node_id = ?self.node_id,
            worker_id = ?self.worker_id,
            principal_id = ?self.principal_id,
            tenant_id = ?self.tenant_id,
            requesting_agent_id = ?self.requesting_agent_id,
            trace_id = ?self.trace.as_ref().map(|trace| trace.trace_id.as_str()),
            span_id = ?self.trace.as_ref().map(|trace| trace.span_id.as_str()),
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MetricLabels {
    labels: BTreeMap<String, String>,
}

impl MetricLabels {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_label(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<Self, TelemetryError> {
        let key = key.into();
        let value = value.into();
        if key.len() > 64
            || key.is_empty()
            || !key
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        {
            return Err(TelemetryError::InvalidLabel(format!(
                "label key '{key}' must be lowercase alphanumeric/underscore and at most 64 characters"
            )));
        }
        let lower = key.to_ascii_lowercase();
        if SENSITIVE_LABEL_TERMS
            .iter()
            .any(|term| lower.contains(term))
        {
            return Err(TelemetryError::InvalidLabel(format!(
                "label key '{key}' looks payload- or secret-bearing"
            )));
        }
        if value.len() > MAX_LABEL_VALUE_LEN || value.chars().any(char::is_control) {
            return Err(TelemetryError::InvalidLabel(format!(
                "label value for '{key}' must be at most {MAX_LABEL_VALUE_LEN} characters without control characters"
            )));
        }
        if self.labels.len() >= MAX_LABELS && !self.labels.contains_key(&key) {
            return Err(TelemetryError::InvalidLabel(format!(
                "at most {MAX_LABELS} labels are allowed"
            )));
        }
        self.labels.insert(key, value);
        Ok(self)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.labels.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.labels.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MetricKey {
    pub name: String,
    pub labels: MetricLabels,
}

impl MetricKey {
    pub fn new(name: impl Into<String>, labels: MetricLabels) -> Result<Self, TelemetryError> {
        let name = name.into();
        if name.is_empty()
            || name.len() > MAX_METRIC_NAME_LEN
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'.'
            })
            || name.as_bytes()[0].is_ascii_digit()
        {
            return Err(TelemetryError::InvalidMetricName(name));
        }
        Ok(Self { name, labels })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistogramSnapshot {
    pub count: u64,
    pub sum: u64,
    pub min: u64,
    pub max: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricValue {
    Counter(u64),
    Gauge(i64),
    Histogram(HistogramSnapshot),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricSample {
    pub key: MetricKey,
    pub value: MetricValue,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub samples: Vec<MetricSample>,
}

impl MetricsSnapshot {
    /// Render a Prometheus-compatible text exposition for dashboards and alert
    /// rules. Histograms are emitted as `_count`, `_sum`, `_min` and `_max`.
    pub fn render_prometheus(&self) -> String {
        let mut output = String::new();
        for sample in &self.samples {
            let labels = render_labels(&sample.key.labels);
            match &sample.value {
                MetricValue::Counter(value) => {
                    output.push_str(&format!("{}{} {}\n", sample.key.name, labels, value));
                }
                MetricValue::Gauge(value) => {
                    output.push_str(&format!("{}{} {}\n", sample.key.name, labels, value));
                }
                MetricValue::Histogram(histogram) => {
                    output.push_str(&format!(
                        "{}_count{} {}\n{}_sum{} {}\n{}_min{} {}\n{}_max{} {}\n",
                        sample.key.name,
                        labels,
                        histogram.count,
                        sample.key.name,
                        labels,
                        histogram.sum,
                        sample.key.name,
                        labels,
                        histogram.min,
                        sample.key.name,
                        labels,
                        histogram.max
                    ));
                }
            }
        }
        output
    }
}

fn render_labels(labels: &MetricLabels) -> String {
    if labels.is_empty() {
        return String::new();
    }
    let rendered = labels
        .iter()
        .map(|(key, value)| {
            format!(
                "{key}=\"{}\"",
                value
                    .replace('\\', "\\\\")
                    .replace('"', "\\\"")
                    .replace('\n', "\\n")
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("{{{rendered}}}")
}

#[derive(Debug, Default)]
pub struct MetricsRegistry {
    samples: Mutex<BTreeMap<MetricKey, MetricValue>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn counter_add(&self, key: MetricKey, delta: u64) -> Result<(), TelemetryError> {
        let mut samples = self
            .samples
            .lock()
            .map_err(|_| TelemetryError::LockPoisoned)?;
        match samples.get_mut(&key) {
            Some(MetricValue::Counter(value)) => *value = value.saturating_add(delta),
            Some(_) => return Err(TelemetryError::MetricKindConflict(key.name)),
            None => {
                samples.insert(key, MetricValue::Counter(delta));
            }
        }
        Ok(())
    }

    pub fn gauge_set(&self, key: MetricKey, value: i64) -> Result<(), TelemetryError> {
        let mut samples = self
            .samples
            .lock()
            .map_err(|_| TelemetryError::LockPoisoned)?;
        match samples.get(&key) {
            Some(MetricValue::Gauge(_)) | None => {
                samples.insert(key, MetricValue::Gauge(value));
                Ok(())
            }
            Some(_) => Err(TelemetryError::MetricKindConflict(key.name)),
        }
    }

    pub fn histogram_record(&self, key: MetricKey, value: u64) -> Result<(), TelemetryError> {
        let mut samples = self
            .samples
            .lock()
            .map_err(|_| TelemetryError::LockPoisoned)?;
        match samples.get_mut(&key) {
            Some(MetricValue::Histogram(histogram)) => {
                histogram.count = histogram.count.saturating_add(1);
                histogram.sum = histogram.sum.saturating_add(value);
                histogram.min = histogram.min.min(value);
                histogram.max = histogram.max.max(value);
            }
            Some(_) => return Err(TelemetryError::MetricKindConflict(key.name)),
            None => {
                samples.insert(
                    key,
                    MetricValue::Histogram(HistogramSnapshot {
                        count: 1,
                        sum: value,
                        min: value,
                        max: value,
                    }),
                );
            }
        }
        Ok(())
    }

    pub fn snapshot(&self) -> Result<MetricsSnapshot, TelemetryError> {
        let samples = self
            .samples
            .lock()
            .map_err(|_| TelemetryError::LockPoisoned)?;
        Ok(MetricsSnapshot {
            samples: samples
                .iter()
                .map(|(key, value)| MetricSample {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
        })
    }
}

pub mod metric_names {
    pub const WORKFLOW_TRANSITIONS: &str = "dco_workflow_transitions_total";
    pub const NODE_TRANSITIONS: &str = "dco_node_transitions_total";
    pub const SKILL_DURATION: &str = "dco_skill_duration_millis";
    pub const POLICY_DECISIONS: &str = "dco_policy_decisions_total";
    pub const GOVERNANCE_FINDINGS: &str = "dco_governance_findings_total";
    pub const WORKER_HEARTBEAT_AGE: &str = "dco_worker_heartbeat_age_seconds";
    pub const EXTERNAL_CALLS: &str = "dco_external_calls_total";
    pub const SANDBOX_RUNS: &str = "dco_sandbox_runs_total";
    pub const MODEL_REQUESTS: &str = "dco_model_requests_total";
    pub const AGENT_RUNS: &str = "dco_agent_runs_total";
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    Healthy,
    Degraded,
    Unhealthy,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthComponentKind {
    Workflow,
    Node,
    Worker,
    Policy,
    Governance,
    Storage,
    Coordination,
    Model,
    Sandbox,
    ExternalTool,
    Agent,
    Other(String),
}

impl fmt::Display for HealthComponentKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Workflow => formatter.write_str("workflow"),
            Self::Node => formatter.write_str("node"),
            Self::Worker => formatter.write_str("worker"),
            Self::Policy => formatter.write_str("policy"),
            Self::Governance => formatter.write_str("governance"),
            Self::Storage => formatter.write_str("storage"),
            Self::Coordination => formatter.write_str("coordination"),
            Self::Model => formatter.write_str("model"),
            Self::Sandbox => formatter.write_str("sandbox"),
            Self::ExternalTool => formatter.write_str("external_tool"),
            Self::Agent => formatter.write_str("agent"),
            Self::Other(name) => formatter.write_str(name),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComponentHealth {
    pub component: HealthComponentKind,
    pub status: HealthStatus,
    pub summary: String,
    pub findings: u64,
    pub observed_at_unix_ms: u128,
}

impl ComponentHealth {
    pub fn new(
        component: HealthComponentKind,
        status: HealthStatus,
        summary: impl Into<String>,
    ) -> Result<Self, TelemetryError> {
        let summary = summary.into();
        if summary.len() > MAX_SUMMARY_LEN || summary.chars().any(char::is_control) {
            return Err(TelemetryError::InvalidHealth(
                "health summary must be at most 512 characters without control characters"
                    .to_owned(),
            ));
        }
        Ok(Self {
            component,
            status,
            summary,
            findings: 0,
            observed_at_unix_ms: unix_now_ms(),
        })
    }

    pub fn with_findings(mut self, findings: u64) -> Self {
        self.findings = findings;
        self
    }
}

pub trait HealthProbe: Send + Sync {
    fn check(&self) -> ComponentHealth;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationsHealthReport {
    pub components: Vec<ComponentHealth>,
    pub overall: HealthStatus,
    pub observed_at_unix_ms: u128,
}

#[derive(Default)]
pub struct OperationsHealth {
    probes: Vec<Arc<dyn HealthProbe>>,
}

impl OperationsHealth {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_probe(mut self, probe: Arc<dyn HealthProbe>) -> Self {
        self.probes.push(probe);
        self
    }

    pub fn snapshot(&self) -> OperationsHealthReport {
        let components: Vec<_> = self.probes.iter().map(|probe| probe.check()).collect();
        let overall = components
            .iter()
            .map(|component| component.status)
            .max()
            .unwrap_or(HealthStatus::Healthy);
        OperationsHealthReport {
            components,
            overall,
            observed_at_unix_ms: unix_now_ms(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertSeverity {
    Info,
    Warning,
    Critical,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationalAlert {
    pub id: String,
    pub severity: AlertSeverity,
    pub component: HealthComponentKind,
    pub summary: String,
    pub observed_at_unix_ms: u128,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation: Option<CorrelationIds>,
}

impl OperationalAlert {
    pub fn new(
        id: impl Into<String>,
        severity: AlertSeverity,
        component: HealthComponentKind,
        summary: impl Into<String>,
    ) -> Result<Self, TelemetryError> {
        let id = id.into();
        let summary = summary.into();
        validate_text("alert id", &id, MAX_ID_LEN)?;
        if summary.len() > MAX_SUMMARY_LEN || summary.chars().any(char::is_control) {
            return Err(TelemetryError::InvalidHealth(
                "alert summary must be at most 512 characters without control characters"
                    .to_owned(),
            ));
        }
        Ok(Self {
            id,
            severity,
            component,
            summary,
            observed_at_unix_ms: unix_now_ms(),
            correlation: None,
        })
    }

    pub fn with_correlation(mut self, correlation: CorrelationIds) -> Self {
        self.correlation = Some(correlation);
        self
    }
}

pub trait OperationalAlertSink: Send + Sync {
    fn send(&self, alert: OperationalAlert) -> Result<(), String>;
}

pub struct AlertRoute {
    min_severity: AlertSeverity,
    components: Option<BTreeSet<HealthComponentKind>>,
    sink: Arc<dyn OperationalAlertSink>,
}

impl AlertRoute {
    pub fn new(min_severity: AlertSeverity, sink: Arc<dyn OperationalAlertSink>) -> Self {
        Self {
            min_severity,
            components: None,
            sink,
        }
    }

    pub fn for_components(
        mut self,
        components: impl IntoIterator<Item = HealthComponentKind>,
    ) -> Self {
        self.components = Some(components.into_iter().collect());
        self
    }

    fn matches(&self, alert: &OperationalAlert) -> bool {
        alert.severity >= self.min_severity
            && self
                .components
                .as_ref()
                .is_none_or(|components| components.contains(&alert.component))
    }
}

#[derive(Default)]
pub struct AlertRouter {
    routes: Vec<AlertRoute>,
}

impl AlertRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_route(mut self, route: AlertRoute) -> Self {
        self.routes.push(route);
        self
    }

    pub fn route(&self, alert: &OperationalAlert) -> Result<usize, TelemetryError> {
        let mut delivered = 0;
        let mut first_error = None;
        for route in &self.routes {
            if !route.matches(alert) {
                continue;
            }
            match route.sink.send(alert.clone()) {
                Ok(()) => delivered += 1,
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        if let Some(error) = first_error {
            return Err(TelemetryError::AlertSink(error));
        }
        Ok(delivered)
    }
}

pub(crate) fn unix_now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Probe {
        component: ComponentHealth,
    }

    impl HealthProbe for Probe {
        fn check(&self) -> ComponentHealth {
            self.component.clone()
        }
    }

    #[derive(Default)]
    struct RecordingSink(Mutex<Vec<OperationalAlert>>);

    impl OperationalAlertSink for RecordingSink {
        fn send(&self, alert: OperationalAlert) -> Result<(), String> {
            self.0.lock().unwrap().push(alert);
            Ok(())
        }
    }

    #[test]
    fn correlation_and_trace_are_validated() {
        let trace = TraceContext::new("a".repeat(32), "b".repeat(16)).unwrap();
        let ids = CorrelationIds::new("task-1", "execution-1")
            .unwrap()
            .with_principal_id("service:test")
            .with_requesting_agent_id("agent-a")
            .with_trace(trace.clone());
        ids.validate().unwrap();
        assert_eq!(
            trace.traceparent(),
            format!("00-{}-{}-01", "a".repeat(32), "b".repeat(16))
        );
        assert!(TraceContext::new("bad", "b".repeat(16)).is_err());
        assert!(CorrelationIds::new("", "execution-1").is_err());
        assert!(CorrelationIds::new("task-1", "execution-1")
            .unwrap()
            .with_node_id("bad\nnode")
            .validate()
            .is_err());
    }

    #[test]
    fn metrics_aggregate_and_render_prometheus() {
        let registry = MetricsRegistry::new();
        let labels = MetricLabels::new()
            .with_label("status", "succeeded")
            .unwrap();
        let key = MetricKey::new("dco_skill_calls_total", labels).unwrap();
        registry.counter_add(key.clone(), 2).unwrap();
        registry.counter_add(key, 3).unwrap();

        let gauge =
            MetricKey::new("dco_worker_heartbeat_age_seconds", MetricLabels::new()).unwrap();
        registry.gauge_set(gauge, 4).unwrap();

        let histogram = MetricKey::new("dco_skill_duration_millis", MetricLabels::new()).unwrap();
        registry.histogram_record(histogram.clone(), 10).unwrap();
        registry.histogram_record(histogram, 20).unwrap();

        let snapshot = registry.snapshot().unwrap();
        let rendered = snapshot.render_prometheus();
        assert!(rendered.contains("dco_skill_calls_total{status=\"succeeded\"} 5"));
        assert!(rendered.contains("dco_worker_heartbeat_age_seconds 4"));
        assert!(rendered.contains("dco_skill_duration_millis_count 2"));
        assert!(rendered.contains("dco_skill_duration_millis_min 10"));
        assert!(rendered.contains("dco_skill_duration_millis_max 20"));
    }

    #[test]
    fn metrics_reject_payload_and_secret_labels() {
        assert!(MetricLabels::new().with_label("payload", "secret").is_err());
        assert!(MetricLabels::new()
            .with_label("authorization", "bearer")
            .is_err());
        assert!(MetricLabels::new()
            .with_label("status", "line\nbreak")
            .is_err());
        assert!(MetricKey::new("9bad", MetricLabels::new()).is_err());
    }

    #[test]
    fn health_aggregation_uses_worst_status() {
        let health = OperationsHealth::new()
            .with_probe(Arc::new(Probe {
                component: ComponentHealth::new(
                    HealthComponentKind::Workflow,
                    HealthStatus::Healthy,
                    "all workflows current",
                )
                .unwrap(),
            }))
            .with_probe(Arc::new(Probe {
                component: ComponentHealth::new(
                    HealthComponentKind::Governance,
                    HealthStatus::Unhealthy,
                    "policy publication stalled",
                )
                .unwrap()
                .with_findings(2),
            }));
        let report = health.snapshot();
        assert_eq!(report.overall, HealthStatus::Unhealthy);
        assert_eq!(report.components.len(), 2);
        assert_eq!(report.components[1].findings, 2);
    }

    #[test]
    fn alert_router_filters_by_severity_and_component() {
        let critical = Arc::new(RecordingSink::default());
        let governance = Arc::new(RecordingSink::default());
        let router = AlertRouter::new()
            .with_route(AlertRoute::new(AlertSeverity::Critical, critical.clone()))
            .with_route(
                AlertRoute::new(AlertSeverity::Warning, governance.clone())
                    .for_components([HealthComponentKind::Governance]),
            );

        let warning = OperationalAlert::new(
            "alert-1",
            AlertSeverity::Warning,
            HealthComponentKind::Governance,
            "stale proposal",
        )
        .unwrap();
        assert_eq!(router.route(&warning).unwrap(), 1);
        assert!(critical.0.lock().unwrap().is_empty());
        assert_eq!(governance.0.lock().unwrap().len(), 1);

        let critical_alert = OperationalAlert::new(
            "alert-2",
            AlertSeverity::Critical,
            HealthComponentKind::Storage,
            "store unavailable",
        )
        .unwrap();
        assert_eq!(router.route(&critical_alert).unwrap(), 1);
        assert_eq!(critical.0.lock().unwrap().len(), 1);
    }

    #[test]
    fn telemetry_serialization_has_no_payload_fields() {
        let ids = CorrelationIds::new("task-1", "execution-1")
            .unwrap()
            .with_principal_id("service:test");
        let serialized = serde_json::to_string(&ids).unwrap();
        assert!(serialized.contains("task-1"));
        assert!(!serialized.contains("input"));
        assert!(!serialized.contains("payload"));
        assert!(!serialized.contains("secret"));
    }
}
