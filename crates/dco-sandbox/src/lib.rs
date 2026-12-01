//! Replaceable process-isolation contract for untrusted external skills.
//!
//! This crate defines the policy, limits, lifecycle and audit boundary. Actual
//! kernel/OS isolation is supplied by a platform-specific [`SandboxBackend`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dco_adapters::{
    ExternalToolError, ProcessToolRequest, ProcessToolResponse, ProcessToolTransport,
};
use dco_core::CancellationToken;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilesystemAccess {
    Deny,
    ReadOnly(Vec<String>),
    ReadWrite(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetworkAccess {
    Deny,
    AllowHosts(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxPolicy {
    pub filesystem: FilesystemAccess,
    pub network: NetworkAccess,
    pub allowed_env: BTreeSet<String>,
    pub allow_child_processes: bool,
}

impl Default for SandboxPolicy {
    fn default() -> Self {
        Self {
            filesystem: FilesystemAccess::Deny,
            network: NetworkAccess::Deny,
            allowed_env: BTreeSet::new(),
            allow_child_processes: false,
        }
    }
}

impl SandboxPolicy {
    pub fn validate(&self) -> Result<(), SandboxError> {
        match &self.filesystem {
            FilesystemAccess::Deny => {}
            FilesystemAccess::ReadOnly(paths) | FilesystemAccess::ReadWrite(paths) => {
                if paths.is_empty() {
                    return Err(SandboxError::InvalidPolicy(
                        "filesystem access requires at least one path".to_owned(),
                    ));
                }
                for path in paths {
                    let path = path.trim();
                    if path.is_empty() || path == "/" {
                        return Err(SandboxError::InvalidPolicy(
                            "filesystem paths must be non-empty and narrower than '/'".to_owned(),
                        ));
                    }
                }
            }
        }
        if let NetworkAccess::AllowHosts(hosts) = &self.network {
            if hosts.is_empty() {
                return Err(SandboxError::InvalidPolicy(
                    "network access requires at least one allowed host".to_owned(),
                ));
            }
            for host in hosts {
                let host = host.trim();
                if host.is_empty() || host == "*" {
                    return Err(SandboxError::InvalidPolicy(
                        "network hosts must be explicit and non-empty".to_owned(),
                    ));
                }
            }
        }
        if self.allowed_env.iter().any(|name| name.trim().is_empty()) {
            return Err(SandboxError::InvalidPolicy(
                "environment variable names must be non-empty".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxLimits {
    pub wall_clock: Duration,
    pub max_memory_bytes: Option<u64>,
    pub max_output_bytes: usize,
    pub max_open_files: Option<u64>,
    pub max_processes: Option<u32>,
}

impl Default for SandboxLimits {
    fn default() -> Self {
        Self {
            wall_clock: Duration::from_secs(30),
            max_memory_bytes: None,
            max_output_bytes: 1024 * 1024,
            max_open_files: None,
            max_processes: None,
        }
    }
}

impl SandboxLimits {
    pub fn validate(&self) -> Result<(), SandboxError> {
        if self.wall_clock.is_zero() {
            return Err(SandboxError::InvalidSpec(
                "sandbox wall_clock must be greater than zero".to_owned(),
            ));
        }
        if self.max_output_bytes == 0 {
            return Err(SandboxError::InvalidSpec(
                "sandbox max_output_bytes must be greater than zero".to_owned(),
            ));
        }
        if self.max_memory_bytes == Some(0) {
            return Err(SandboxError::InvalidSpec(
                "sandbox max_memory_bytes must be greater than zero".to_owned(),
            ));
        }
        if self.max_open_files == Some(0) {
            return Err(SandboxError::InvalidSpec(
                "sandbox max_open_files must be greater than zero".to_owned(),
            ));
        }
        if self.max_processes == Some(0) {
            return Err(SandboxError::InvalidSpec(
                "sandbox max_processes must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct SandboxSpec {
    pub id: String,
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub env: BTreeMap<String, String>,
    pub stdin: Option<Vec<u8>>,
    pub policy: SandboxPolicy,
    pub limits: SandboxLimits,
    pub principal_id: Option<String>,
    pub tenant_id: Option<String>,
    pub requesting_agent_id: Option<String>,
    pub idempotency_key: Option<String>,
}

impl SandboxSpec {
    pub fn validate(&self) -> Result<(), SandboxError> {
        if self.id.trim().is_empty() {
            return Err(SandboxError::InvalidSpec(
                "sandbox id must be non-empty".to_owned(),
            ));
        }
        if self.program.trim().is_empty() {
            return Err(SandboxError::InvalidSpec(
                "sandbox program must be non-empty".to_owned(),
            ));
        }
        self.limits.validate()?;
        self.policy.validate()?;
        for name in self.env.keys() {
            if !self.policy.allowed_env.contains(name) {
                return Err(SandboxError::PolicyViolation(format!(
                    "environment variable '{name}' is not allowed"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxOutput {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

#[derive(Debug, Error)]
pub enum SandboxError {
    #[error("invalid sandbox spec: {0}")]
    InvalidSpec(String),
    #[error("invalid sandbox policy: {0}")]
    InvalidPolicy(String),
    #[error("sandbox policy violation: {0}")]
    PolicyViolation(String),
    #[error("no sandbox backend is available")]
    Unavailable,
    #[error("sandbox execution was cancelled")]
    Cancelled,
    #[error("sandbox execution timed out")]
    TimedOut,
    #[error("sandbox output was {actual} bytes, exceeding the {maximum} byte limit")]
    OutputTooLarge { actual: usize, maximum: usize },
    #[error("sandbox backend failed: {0}")]
    Backend(String),
    #[error("required sandbox audit failed: {0}")]
    Audit(String),
}

#[async_trait]
pub trait SandboxBackend: Send + Sync {
    fn name(&self) -> &str;

    /// Execute the spec under the supplied policy. Backends must terminate any
    /// child process when the future is dropped by cancellation or timeout.
    async fn execute(&self, spec: SandboxSpec) -> Result<SandboxOutput, SandboxError>;
}

/// Fail-closed backend used when no platform sandbox has been configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct DenyAllSandboxBackend;

#[async_trait]
impl SandboxBackend for DenyAllSandboxBackend {
    fn name(&self) -> &str {
        "deny-all"
    }

    async fn execute(&self, _spec: SandboxSpec) -> Result<SandboxOutput, SandboxError> {
        Err(SandboxError::Unavailable)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxAuditMode {
    BestEffort,
    Required,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxCallOutcome {
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxAuditEvent {
    pub sandbox_id: String,
    pub program: String,
    pub principal_id: Option<String>,
    pub tenant_id: Option<String>,
    pub requesting_agent_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub outcome: SandboxCallOutcome,
    pub exit_code: Option<i32>,
    pub latency_ms: u128,
}

pub trait SandboxAuditSink: Send + Sync {
    fn record(&self, event: SandboxAuditEvent) -> Result<(), String>;
}

/// Lifecycle supervisor for sandbox executions.
pub struct SandboxRunner {
    backend: Arc<dyn SandboxBackend>,
    slots: Arc<tokio::sync::Semaphore>,
    audit: Option<(Arc<dyn SandboxAuditSink>, SandboxAuditMode)>,
}

impl SandboxRunner {
    pub fn new(
        backend: Arc<dyn SandboxBackend>,
        max_concurrent: usize,
    ) -> Result<Self, SandboxError> {
        if max_concurrent == 0 {
            return Err(SandboxError::InvalidSpec(
                "sandbox max_concurrent must be greater than zero".to_owned(),
            ));
        }
        Ok(Self {
            backend,
            slots: Arc::new(tokio::sync::Semaphore::new(max_concurrent)),
            audit: None,
        })
    }

    pub fn with_audit_sink(
        mut self,
        sink: Arc<dyn SandboxAuditSink>,
        mode: SandboxAuditMode,
    ) -> Self {
        self.audit = Some((sink, mode));
        self
    }

    pub async fn run(
        &self,
        spec: SandboxSpec,
        cancellation: CancellationToken,
    ) -> Result<SandboxOutput, SandboxError> {
        spec.validate()?;
        let _permit = self
            .slots
            .acquire()
            .await
            .map_err(|_| SandboxError::Unavailable)?;
        let started = Instant::now();
        let execution = self.backend.execute(spec.clone());
        tokio::pin!(execution);
        let mut result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(SandboxError::Cancelled),
            result = tokio::time::timeout(spec.limits.wall_clock, &mut execution) => {
                match result {
                    Ok(result) => result,
                    Err(_) => Err(SandboxError::TimedOut),
                }
            }
        };

        if let Ok(output) = &result {
            let actual = output.stdout.len().saturating_add(output.stderr.len());
            if actual > spec.limits.max_output_bytes {
                result = Err(SandboxError::OutputTooLarge {
                    actual,
                    maximum: spec.limits.max_output_bytes,
                });
            }
        }

        let outcome = match &result {
            Ok(_) => SandboxCallOutcome::Succeeded,
            Err(SandboxError::Cancelled) => SandboxCallOutcome::Cancelled,
            Err(SandboxError::TimedOut) => SandboxCallOutcome::TimedOut,
            Err(_) => SandboxCallOutcome::Failed,
        };
        if let Some((sink, mode)) = &self.audit {
            let event = SandboxAuditEvent {
                sandbox_id: spec.id.clone(),
                program: spec.program.clone(),
                principal_id: spec.principal_id.clone(),
                tenant_id: spec.tenant_id.clone(),
                requesting_agent_id: spec.requesting_agent_id.clone(),
                idempotency_key: spec.idempotency_key.clone(),
                outcome,
                exit_code: result.as_ref().ok().map(|output| output.exit_code),
                latency_ms: started.elapsed().as_millis(),
            };
            if let Err(error) = sink.record(event) {
                match mode {
                    SandboxAuditMode::Required => {
                        return Err(SandboxError::Audit(error));
                    }
                    SandboxAuditMode::BestEffort => {
                        tracing::warn!(
                            sandbox_id = %spec.id,
                            error = %error,
                            "best-effort sandbox audit failed"
                        );
                    }
                }
            }
        }

        result
    }
}

/// Bridges the external-process adapter boundary to a sandbox runner.
pub struct SandboxProcessTransport {
    runner: Arc<SandboxRunner>,
    policy: SandboxPolicy,
    limits: SandboxLimits,
}

impl SandboxProcessTransport {
    pub fn new(
        runner: Arc<SandboxRunner>,
        policy: SandboxPolicy,
        limits: SandboxLimits,
    ) -> Result<Self, SandboxError> {
        policy.validate()?;
        limits.validate()?;
        Ok(Self {
            runner,
            policy,
            limits,
        })
    }
}

#[async_trait]
impl ProcessToolTransport for SandboxProcessTransport {
    async fn run(
        &self,
        request: ProcessToolRequest,
    ) -> Result<ProcessToolResponse, ExternalToolError> {
        if let Some(name) = request
            .env
            .keys()
            .find(|name| !self.policy.allowed_env.contains(*name))
        {
            return Err(ExternalToolError::Adapter(format!(
                "environment variable '{name}' is not allowed by sandbox policy"
            )));
        }
        let stdin = serde_json::to_vec(&request.stdin)
            .map_err(|error| ExternalToolError::Adapter(error.to_string()))?;
        let spec = SandboxSpec {
            id: request.call_id,
            program: request.program,
            args: request.args,
            cwd: request.cwd,
            env: request.env,
            stdin: Some(stdin),
            policy: self.policy.clone(),
            limits: self.limits.clone(),
            principal_id: request.principal_id,
            tenant_id: request.tenant_id,
            requesting_agent_id: request.requesting_agent_id,
            idempotency_key: request.idempotency_key,
        };
        let output = self
            .runner
            .run(spec, request.cancellation)
            .await
            .map_err(map_sandbox_error)?;
        if output.exit_code != 0 {
            return Err(ExternalToolError::ProcessFailed {
                exit_code: output.exit_code,
            });
        }
        let stdout = serde_json::from_slice(&output.stdout).map_err(|error| {
            ExternalToolError::Adapter(format!("sandbox stdout was not valid JSON: {error}"))
        })?;
        let stderr = if output.stderr.is_empty() {
            None
        } else {
            Some(String::from_utf8_lossy(&output.stderr).into_owned())
        };
        Ok(ProcessToolResponse {
            exit_code: output.exit_code,
            stdout,
            stderr,
        })
    }
}

fn map_sandbox_error(error: SandboxError) -> ExternalToolError {
    match error {
        SandboxError::Cancelled => ExternalToolError::Cancelled,
        SandboxError::TimedOut => ExternalToolError::TimedOut,
        SandboxError::OutputTooLarge { actual, maximum } => {
            ExternalToolError::OutputTooLarge { actual, maximum }
        }
        SandboxError::Unavailable => {
            ExternalToolError::Transport("no sandbox backend is available".to_owned())
        }
        other => ExternalToolError::Adapter(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use serde_json::json;

    struct MockBackend {
        response: Mutex<Option<Result<SandboxOutput, SandboxError>>>,
        calls: AtomicUsize,
        delay: Option<Duration>,
        captured: Mutex<Option<SandboxSpec>>,
    }

    impl MockBackend {
        fn new(response: SandboxOutput) -> Arc<Self> {
            Arc::new(Self {
                response: Mutex::new(Some(Ok(response))),
                calls: AtomicUsize::new(0),
                delay: None,
                captured: Mutex::new(None),
            })
        }

        fn with_delay(mut self: Arc<Self>, delay: Duration) -> Arc<Self> {
            Arc::get_mut(&mut self).expect("unique mock").delay = Some(delay);
            self
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl SandboxBackend for MockBackend {
        fn name(&self) -> &str {
            "mock"
        }

        async fn execute(&self, spec: SandboxSpec) -> Result<SandboxOutput, SandboxError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self.captured.lock().unwrap() = Some(spec);
            if let Some(delay) = self.delay {
                tokio::time::sleep(delay).await;
            }
            self.response
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| Err(SandboxError::Backend("mock exhausted".to_owned())))
        }
    }

    fn output(stdout: &str) -> SandboxOutput {
        SandboxOutput {
            exit_code: 0,
            stdout: stdout.as_bytes().to_vec(),
            stderr: Vec::new(),
        }
    }

    fn policy() -> SandboxPolicy {
        SandboxPolicy {
            filesystem: FilesystemAccess::ReadOnly(vec!["/tmp/tool".to_owned()]),
            network: NetworkAccess::Deny,
            allowed_env: BTreeSet::from(["MODE".to_owned()]),
            allow_child_processes: false,
        }
    }

    fn spec() -> SandboxSpec {
        SandboxSpec {
            id: "call-1".to_owned(),
            program: "/usr/local/bin/tool".to_owned(),
            args: vec!["--json".to_owned()],
            cwd: Some("/tmp/tool".to_owned()),
            env: BTreeMap::from([("MODE".to_owned(), "test".to_owned())]),
            stdin: Some(b"{\"text\":\"hello\"}".to_vec()),
            policy: policy(),
            limits: SandboxLimits::default(),
            principal_id: Some("service:test".to_owned()),
            tenant_id: Some("tenant-a".to_owned()),
            requesting_agent_id: Some("agent-a".to_owned()),
            idempotency_key: Some("idem-1".to_owned()),
        }
    }

    #[test]
    fn policy_rejects_broad_filesystem_and_wildcard_network() {
        let mut policy = policy();
        policy.filesystem = FilesystemAccess::ReadWrite(vec!["/".to_owned()]);
        assert!(matches!(
            policy.validate(),
            Err(SandboxError::InvalidPolicy(_))
        ));

        policy.filesystem = FilesystemAccess::Deny;
        policy.network = NetworkAccess::AllowHosts(vec!["*".to_owned()]);
        assert!(matches!(
            policy.validate(),
            Err(SandboxError::InvalidPolicy(_))
        ));
    }

    #[test]
    fn spec_rejects_environment_outside_policy() {
        let mut spec = spec();
        spec.env.insert("SECRET".to_owned(), "leak".to_owned());
        assert!(matches!(
            spec.validate(),
            Err(SandboxError::PolicyViolation(_))
        ));
    }

    #[tokio::test]
    async fn runner_passes_policy_limits_and_context_to_backend() {
        let backend = MockBackend::new(output("ok"));
        let runner = SandboxRunner::new(backend.clone(), 1).unwrap();
        let result = runner
            .run(spec(), CancellationToken::default())
            .await
            .unwrap();
        assert_eq!(result.stdout, b"ok");

        let captured = backend.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured.policy, policy());
        assert_eq!(captured.principal_id.as_deref(), Some("service:test"));
        assert_eq!(captured.idempotency_key.as_deref(), Some("idem-1"));
    }

    #[tokio::test]
    async fn runner_enforces_timeout_and_cancellation() {
        let backend = MockBackend::new(output("late")).with_delay(Duration::from_millis(100));
        let runner = SandboxRunner::new(backend.clone(), 1).unwrap();
        let mut timed_spec = spec();
        timed_spec.limits.wall_clock = Duration::from_millis(5);
        let error = runner
            .run(timed_spec, CancellationToken::default())
            .await
            .unwrap_err();
        assert!(matches!(error, SandboxError::TimedOut));
        assert_eq!(backend.calls(), 1);

        let backend = MockBackend::new(output("ok"));
        let runner = SandboxRunner::new(backend.clone(), 1).unwrap();
        let cancellation = CancellationToken::default();
        cancellation.cancel();
        let error = runner.run(spec(), cancellation).await.unwrap_err();
        assert!(matches!(error, SandboxError::Cancelled));
        assert_eq!(backend.calls(), 0);
    }

    #[tokio::test]
    async fn runner_enforces_output_limit() {
        let backend = MockBackend::new(output(&"x".repeat(100)));
        let runner = SandboxRunner::new(backend, 1).unwrap();
        let mut spec = spec();
        spec.limits.max_output_bytes = 32;
        assert!(matches!(
            runner
                .run(spec, CancellationToken::default())
                .await
                .unwrap_err(),
            SandboxError::OutputTooLarge { .. }
        ));
    }

    #[derive(Default)]
    struct RecordingAuditSink(Mutex<Vec<SandboxAuditEvent>>);

    impl SandboxAuditSink for RecordingAuditSink {
        fn record(&self, event: SandboxAuditEvent) -> Result<(), String> {
            self.0.lock().unwrap().push(event);
            Ok(())
        }
    }

    #[tokio::test]
    async fn runner_records_value_free_audit_event() {
        let backend = MockBackend::new(output("secret-output"));
        let sink = Arc::new(RecordingAuditSink::default());
        let runner = SandboxRunner::new(backend, 1)
            .unwrap()
            .with_audit_sink(sink.clone(), SandboxAuditMode::Required);
        runner
            .run(spec(), CancellationToken::default())
            .await
            .unwrap();
        let events = sink.0.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sandbox_id, "call-1");
        assert_eq!(events[0].outcome, SandboxCallOutcome::Succeeded);
        assert_eq!(events[0].exit_code, Some(0));
        assert_eq!(events[0].principal_id.as_deref(), Some("service:test"));
        let serialized = serde_json::to_string(&events[0]).unwrap();
        assert!(!serialized.contains("secret-output"));
    }

    #[tokio::test]
    async fn process_transport_maps_request_and_parses_stdout() {
        let backend = MockBackend::new(output("{\"text\":\"sandbox-ok\"}"));
        let runner = Arc::new(SandboxRunner::new(backend.clone(), 1).unwrap());
        let transport =
            SandboxProcessTransport::new(runner, policy(), SandboxLimits::default()).unwrap();
        let response = transport
            .run(ProcessToolRequest {
                call_id: "call-1".to_owned(),
                program: "/usr/local/bin/tool".to_owned(),
                args: vec!["--json".to_owned()],
                stdin: json!({ "text": "hello" }),
                env: BTreeMap::from([("MODE".to_owned(), "test".to_owned())]),
                cwd: Some("/tmp/tool".to_owned()),
                principal_id: Some("service:test".to_owned()),
                tenant_id: Some("tenant-a".to_owned()),
                requesting_agent_id: Some("agent-a".to_owned()),
                idempotency_key: Some("idem-1".to_owned()),
                cancellation: CancellationToken::default(),
            })
            .await
            .unwrap();
        assert_eq!(response.stdout["text"], "sandbox-ok");
        assert_eq!(response.exit_code, 0);

        let captured = backend.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured.id, "call-1");
        assert_eq!(captured.program, "/usr/local/bin/tool");
        assert_eq!(captured.args, vec!["--json"]);
        assert_eq!(captured.env.get("MODE").map(String::as_str), Some("test"));
        assert_eq!(
            captured.stdin.as_deref(),
            Some(b"{\"text\":\"hello\"}".as_slice())
        );
    }

    #[tokio::test]
    async fn process_transport_rejects_disallowed_environment_before_running() {
        let backend = MockBackend::new(output("{}"));
        let runner = Arc::new(SandboxRunner::new(backend.clone(), 1).unwrap());
        let transport =
            SandboxProcessTransport::new(runner, policy(), SandboxLimits::default()).unwrap();
        let error = transport
            .run(ProcessToolRequest {
                call_id: "call-1".to_owned(),
                program: "/usr/local/bin/tool".to_owned(),
                args: Vec::new(),
                stdin: json!({}),
                env: BTreeMap::from([("SECRET".to_owned(), "leak".to_owned())]),
                cwd: None,
                principal_id: None,
                tenant_id: None,
                requesting_agent_id: None,
                idempotency_key: None,
                cancellation: CancellationToken::default(),
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not allowed"));
        assert_eq!(backend.calls(), 0);
    }
}
