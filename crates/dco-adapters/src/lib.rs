//! Standard external-capability adapter boundary for DCO.
//!
//! Adapters map HTTP APIs, MCP tools and external processes to typed
//! [`dco_core::Skill`] contracts. The runtime still performs identity and policy
//! authorization before an adapter runs. This crate applies schema validation,
//! timeouts, cancellation, output limits and value-free call auditing at the
//! boundary.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dco_core::{
    CancellationToken, ExecutionMode, Skill, SkillContext, SkillError, SkillManifest, SkillSchema,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CapabilityVersion {
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
}

impl CapabilityVersion {
    pub fn new(major: u32, minor: u32, patch: u32) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }

    pub fn parse(value: &str) -> Result<Self, ExternalToolError> {
        let mut parts = value.trim().split('.');
        let major = parts
            .next()
            .and_then(|part| part.parse::<u32>().ok())
            .ok_or_else(|| ExternalToolError::InvalidVersion(value.to_owned()))?;
        let minor = parts
            .next()
            .and_then(|part| part.parse::<u32>().ok())
            .ok_or_else(|| ExternalToolError::InvalidVersion(value.to_owned()))?;
        let patch = parts
            .next()
            .and_then(|part| part.parse::<u32>().ok())
            .ok_or_else(|| ExternalToolError::InvalidVersion(value.to_owned()))?;
        if parts.next().is_some() {
            return Err(ExternalToolError::InvalidVersion(value.to_owned()));
        }
        Ok(Self::new(major, minor, patch))
    }

    /// A version is compatible with a required version when it has the same
    /// major version and is at least as new in minor/patch order.
    pub fn is_compatible_with(self, required: Self) -> bool {
        self.major == required.major
            && (self.minor > required.minor
                || (self.minor == required.minor && self.patch >= required.patch))
    }
}

impl fmt::Display for CapabilityVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalToolProtocol {
    Http,
    Mcp,
    Process,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalToolDescriptor {
    pub id: String,
    pub version: CapabilityVersion,
    pub protocol: ExternalToolProtocol,
    pub description: String,
    pub input_schema: SkillSchema,
    pub output_schema: SkillSchema,
    pub required_permissions: Vec<String>,
}

impl ExternalToolDescriptor {
    pub fn new(
        id: impl Into<String>,
        version: CapabilityVersion,
        protocol: ExternalToolProtocol,
        description: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            version,
            protocol,
            description: description.into(),
            input_schema: SkillSchema::default(),
            output_schema: SkillSchema::default(),
            required_permissions: Vec::new(),
        }
    }

    pub fn with_input_schema(mut self, schema: SkillSchema) -> Self {
        self.input_schema = schema;
        self
    }

    pub fn with_output_schema(mut self, schema: SkillSchema) -> Self {
        self.output_schema = schema;
        self
    }

    pub fn with_required_permissions(mut self, permissions: Vec<String>) -> Self {
        self.required_permissions = permissions;
        self
    }

    pub fn validate(&self) -> Result<(), ExternalToolError> {
        if self.id.trim().is_empty() {
            return Err(ExternalToolError::InvalidConfiguration(
                "external tool id must be non-empty".to_owned(),
            ));
        }
        if self.description.trim().is_empty() {
            return Err(ExternalToolError::InvalidConfiguration(
                "external tool description must be non-empty".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Value-free per-call context supplied by the runtime skill boundary.
#[derive(Debug, Clone)]
pub struct ExternalToolRequest {
    pub tool_id: String,
    pub version: CapabilityVersion,
    pub call_id: String,
    pub task_id: String,
    pub execution_id: String,
    pub input: Value,
    pub principal_id: Option<String>,
    pub tenant_id: Option<String>,
    pub requesting_agent_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub deadline: Option<Instant>,
    pub cancellation: CancellationToken,
}

#[async_trait]
pub trait ExternalToolAdapter: Send + Sync {
    fn descriptor(&self) -> ExternalToolDescriptor;

    async fn invoke(&self, request: ExternalToolRequest) -> Result<Value, ExternalToolError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternalToolLimits {
    pub timeout: Duration,
    pub max_output_bytes: Option<usize>,
}

impl Default for ExternalToolLimits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            max_output_bytes: None,
        }
    }
}

impl ExternalToolLimits {
    pub fn validate(&self) -> Result<(), ExternalToolError> {
        if self.timeout.is_zero() {
            return Err(ExternalToolError::InvalidConfiguration(
                "external tool timeout must be greater than zero".to_owned(),
            ));
        }
        if self.max_output_bytes == Some(0) {
            return Err(ExternalToolError::InvalidConfiguration(
                "external tool max_output_bytes must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalAuditMode {
    BestEffort,
    Required,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCallOutcome {
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

/// Value-free external call audit record. Inputs, outputs and raw failures are
/// never included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalToolAuditEvent {
    pub tool_id: String,
    pub version: CapabilityVersion,
    pub protocol: ExternalToolProtocol,
    pub task_id: String,
    pub execution_id: String,
    pub call_id: String,
    pub principal_id: Option<String>,
    pub tenant_id: Option<String>,
    pub requesting_agent_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub outcome: ExternalCallOutcome,
    pub latency_ms: u128,
}

pub trait ExternalToolAuditSink: Send + Sync {
    fn record(&self, event: ExternalToolAuditEvent) -> Result<(), String>;
}

/// Typed DCO skill backed by an external tool adapter.
pub struct ExternalToolSkill {
    adapter: Arc<dyn ExternalToolAdapter>,
    descriptor: ExternalToolDescriptor,
    limits: ExternalToolLimits,
    audit: Option<(Arc<dyn ExternalToolAuditSink>, ExternalAuditMode)>,
    call_sequence: AtomicU64,
}

impl ExternalToolSkill {
    pub fn new(
        adapter: Arc<dyn ExternalToolAdapter>,
        required_version: CapabilityVersion,
    ) -> Result<Self, ExternalToolError> {
        let descriptor = adapter.descriptor();
        descriptor.validate()?;
        if !descriptor.version.is_compatible_with(required_version) {
            return Err(ExternalToolError::IncompatibleVersion {
                tool_id: descriptor.id.clone(),
                actual: descriptor.version,
                required: required_version,
            });
        }
        let limits = ExternalToolLimits::default();
        limits.validate()?;
        Ok(Self {
            adapter,
            descriptor,
            limits,
            audit: None,
            call_sequence: AtomicU64::new(0),
        })
    }

    pub fn with_limits(mut self, limits: ExternalToolLimits) -> Result<Self, ExternalToolError> {
        limits.validate()?;
        self.limits = limits;
        Ok(self)
    }

    pub fn with_audit_sink(
        mut self,
        sink: Arc<dyn ExternalToolAuditSink>,
        mode: ExternalAuditMode,
    ) -> Self {
        self.audit = Some((sink, mode));
        self
    }

    pub fn descriptor(&self) -> &ExternalToolDescriptor {
        &self.descriptor
    }

    fn call_id(&self, context: &SkillContext) -> String {
        let sequence = self.call_sequence.fetch_add(1, Ordering::Relaxed) + 1;
        format!("{}:external:{sequence}", context.execution_id)
    }

    fn deadline(&self, context: &SkillContext) -> Instant {
        let limits_deadline = Instant::now() + self.limits.timeout;
        context
            .deadline()
            .map_or(limits_deadline, |deadline| deadline.min(limits_deadline))
    }

    async fn invoke_within_limits(
        &self,
        context: &SkillContext,
        request: ExternalToolRequest,
        deadline: Instant,
    ) -> Result<Value, ExternalToolError> {
        let cancellation = context.cancellation_token();
        let call = self.adapter.invoke(request);
        tokio::pin!(call);
        let output = tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(ExternalToolError::Cancelled),
            result = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), &mut call) => {
                match result {
                    Ok(result) => result,
                    Err(_) => Err(ExternalToolError::TimedOut),
                }
            }
        }?;

        if let Some(maximum) = self.limits.max_output_bytes {
            let encoded = serde_json::to_vec(&output)
                .map_err(|error| ExternalToolError::OutputEncoding(error.to_string()))?;
            if encoded.len() > maximum {
                return Err(ExternalToolError::OutputTooLarge {
                    actual: encoded.len(),
                    maximum,
                });
            }
        }
        Ok(output)
    }
}

#[async_trait]
impl Skill for ExternalToolSkill {
    fn manifest(&self) -> SkillManifest {
        SkillManifest::new(
            self.descriptor.id.clone(),
            self.descriptor.description.clone(),
            self.descriptor.version.to_string(),
            ExecutionMode::Isolated,
            self.descriptor.required_permissions.clone(),
        )
        .with_input_schema(self.descriptor.input_schema.clone())
        .with_output_schema(self.descriptor.output_schema.clone())
    }

    async fn execute(&self, context: SkillContext, input: Value) -> Result<Value, SkillError> {
        self.descriptor
            .input_schema
            .validate_value(&input)
            .map_err(|error| SkillError::InvalidInput(error.to_string()))?;

        let deadline = self.deadline(&context);
        let call_id = self.call_id(&context);
        let request = ExternalToolRequest {
            tool_id: self.descriptor.id.clone(),
            version: self.descriptor.version,
            call_id: call_id.clone(),
            task_id: context.task_id.clone(),
            execution_id: context.execution_id.clone(),
            input,
            principal_id: context.principal_id.clone(),
            tenant_id: context.tenant_id.clone(),
            requesting_agent_id: context.requesting_agent_id.clone(),
            idempotency_key: context.idempotency_key.clone(),
            deadline: Some(deadline),
            cancellation: context.cancellation_token(),
        };
        let started = Instant::now();
        let result = self
            .invoke_within_limits(&context, request, deadline)
            .await
            .and_then(|output| {
                self.descriptor
                    .output_schema
                    .validate_value(&output)
                    .map_err(|error| ExternalToolError::OutputSchema(error.to_string()))?;
                Ok(output)
            });

        let outcome = match &result {
            Ok(_) => ExternalCallOutcome::Succeeded,
            Err(ExternalToolError::Cancelled) => ExternalCallOutcome::Cancelled,
            Err(ExternalToolError::TimedOut) => ExternalCallOutcome::TimedOut,
            Err(_) => ExternalCallOutcome::Failed,
        };
        if let Some((sink, mode)) = &self.audit {
            let event = ExternalToolAuditEvent {
                tool_id: self.descriptor.id.clone(),
                version: self.descriptor.version,
                protocol: self.descriptor.protocol,
                task_id: context.task_id.clone(),
                execution_id: context.execution_id.clone(),
                call_id: call_id.clone(),
                principal_id: context.principal_id.clone(),
                tenant_id: context.tenant_id.clone(),
                requesting_agent_id: context.requesting_agent_id.clone(),
                idempotency_key: context.idempotency_key.clone(),
                outcome,
                latency_ms: started.elapsed().as_millis(),
            };
            if let Err(error) = sink.record(event) {
                match mode {
                    ExternalAuditMode::Required => {
                        return Err(SkillError::Execution(format!(
                            "required external call audit failed: {error}"
                        )));
                    }
                    ExternalAuditMode::BestEffort => {
                        tracing::warn!(
                            tool_id = %self.descriptor.id,
                            error = %error,
                            "best-effort external call audit failed"
                        );
                    }
                }
            }
        }

        result.map_err(|error| SkillError::Execution(error.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct HttpToolRequest {
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

#[derive(Debug, Clone)]
pub struct HttpToolResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

#[async_trait]
pub trait HttpToolTransport: Send + Sync {
    async fn send(&self, request: HttpToolRequest) -> Result<HttpToolResponse, ExternalToolError>;
}

/// HTTP JSON adapter over a host-supplied transport. It forwards call identity
/// and idempotency as headers so external systems can correlate requests.
pub struct HttpToolAdapter {
    descriptor: ExternalToolDescriptor,
    transport: Arc<dyn HttpToolTransport>,
    method: String,
    url: String,
    headers: BTreeMap<String, String>,
}

impl HttpToolAdapter {
    pub fn new(
        descriptor: ExternalToolDescriptor,
        transport: Arc<dyn HttpToolTransport>,
        method: impl Into<String>,
        url: impl Into<String>,
    ) -> Result<Self, ExternalToolError> {
        descriptor.validate()?;
        if descriptor.protocol != ExternalToolProtocol::Http {
            return Err(ExternalToolError::InvalidConfiguration(
                "HTTP adapter requires an http descriptor".to_owned(),
            ));
        }
        let method = method.into();
        let url = url.into();
        if method.trim().is_empty() || url.trim().is_empty() {
            return Err(ExternalToolError::InvalidConfiguration(
                "HTTP method and URL must be non-empty".to_owned(),
            ));
        }
        Ok(Self {
            descriptor,
            transport,
            method,
            url,
            headers: BTreeMap::new(),
        })
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }
}

#[async_trait]
impl ExternalToolAdapter for HttpToolAdapter {
    fn descriptor(&self) -> ExternalToolDescriptor {
        self.descriptor.clone()
    }

    async fn invoke(&self, request: ExternalToolRequest) -> Result<Value, ExternalToolError> {
        let mut headers = self.headers.clone();
        headers.insert("content-type".to_owned(), "application/json".to_owned());
        if let Some(principal) = &request.principal_id {
            headers.insert("x-dco-principal".to_owned(), principal.clone());
        }
        if let Some(tenant) = &request.tenant_id {
            headers.insert("x-dco-tenant".to_owned(), tenant.clone());
        }
        if let Some(agent) = &request.requesting_agent_id {
            headers.insert("x-dco-requesting-agent".to_owned(), agent.clone());
        }
        if let Some(key) = &request.idempotency_key {
            headers.insert("idempotency-key".to_owned(), key.clone());
        }

        let response = self
            .transport
            .send(HttpToolRequest {
                method: self.method.clone(),
                url: self.url.clone(),
                headers,
                body: request.input,
            })
            .await?;
        if !(200..300).contains(&response.status) {
            let message = response
                .body
                .get("message")
                .and_then(Value::as_str)
                .or_else(|| {
                    response
                        .body
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                })
                .unwrap_or("HTTP request failed")
                .to_owned();
            return Err(ExternalToolError::HttpStatus {
                status: response.status,
                message,
            });
        }
        Ok(response.body)
    }
}

#[derive(Debug, Clone)]
pub struct McpToolCall {
    pub server: String,
    pub tool: String,
    pub arguments: Value,
    pub principal_id: Option<String>,
    pub tenant_id: Option<String>,
    pub requesting_agent_id: Option<String>,
    pub idempotency_key: Option<String>,
}

#[async_trait]
pub trait McpToolTransport: Send + Sync {
    async fn call_tool(&self, call: McpToolCall) -> Result<Value, ExternalToolError>;
}

pub struct McpToolAdapter {
    descriptor: ExternalToolDescriptor,
    transport: Arc<dyn McpToolTransport>,
    server: String,
    tool_name: String,
}

impl McpToolAdapter {
    pub fn new(
        descriptor: ExternalToolDescriptor,
        transport: Arc<dyn McpToolTransport>,
        server: impl Into<String>,
        tool_name: impl Into<String>,
    ) -> Result<Self, ExternalToolError> {
        descriptor.validate()?;
        if descriptor.protocol != ExternalToolProtocol::Mcp {
            return Err(ExternalToolError::InvalidConfiguration(
                "MCP adapter requires an mcp descriptor".to_owned(),
            ));
        }
        let server = server.into();
        let tool_name = tool_name.into();
        if server.trim().is_empty() || tool_name.trim().is_empty() {
            return Err(ExternalToolError::InvalidConfiguration(
                "MCP server and tool name must be non-empty".to_owned(),
            ));
        }
        Ok(Self {
            descriptor,
            transport,
            server,
            tool_name,
        })
    }
}

#[async_trait]
impl ExternalToolAdapter for McpToolAdapter {
    fn descriptor(&self) -> ExternalToolDescriptor {
        self.descriptor.clone()
    }

    async fn invoke(&self, request: ExternalToolRequest) -> Result<Value, ExternalToolError> {
        self.transport
            .call_tool(McpToolCall {
                server: self.server.clone(),
                tool: self.tool_name.clone(),
                arguments: request.input,
                principal_id: request.principal_id,
                tenant_id: request.tenant_id,
                requesting_agent_id: request.requesting_agent_id,
                idempotency_key: request.idempotency_key,
            })
            .await
    }
}

#[derive(Debug, Clone)]
pub struct ProcessToolRequest {
    pub call_id: String,
    pub program: String,
    pub args: Vec<String>,
    pub stdin: Value,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<String>,
    pub principal_id: Option<String>,
    pub tenant_id: Option<String>,
    pub requesting_agent_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub cancellation: CancellationToken,
}

#[derive(Debug, Clone)]
pub struct ProcessToolResponse {
    pub exit_code: i32,
    pub stdout: Value,
    pub stderr: Option<String>,
}

#[async_trait]
pub trait ProcessToolTransport: Send + Sync {
    async fn run(
        &self,
        request: ProcessToolRequest,
    ) -> Result<ProcessToolResponse, ExternalToolError>;
}

/// External-process adapter over a host-supplied sandboxed runner. This crate
/// does not spawn processes itself; Phase 6.3 isolation supplies the runner.
pub struct ProcessToolAdapter {
    descriptor: ExternalToolDescriptor,
    transport: Arc<dyn ProcessToolTransport>,
    program: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    cwd: Option<String>,
}

impl ProcessToolAdapter {
    pub fn new(
        descriptor: ExternalToolDescriptor,
        transport: Arc<dyn ProcessToolTransport>,
        program: impl Into<String>,
    ) -> Result<Self, ExternalToolError> {
        descriptor.validate()?;
        if descriptor.protocol != ExternalToolProtocol::Process {
            return Err(ExternalToolError::InvalidConfiguration(
                "process adapter requires a process descriptor".to_owned(),
            ));
        }
        let program = program.into();
        if program.trim().is_empty() {
            return Err(ExternalToolError::InvalidConfiguration(
                "process program must be non-empty".to_owned(),
            ));
        }
        Ok(Self {
            descriptor,
            transport,
            program,
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
        })
    }

    pub fn with_arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn with_env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(name.into(), value.into());
        self
    }

    pub fn with_cwd(mut self, cwd: impl Into<String>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }
}

#[async_trait]
impl ExternalToolAdapter for ProcessToolAdapter {
    fn descriptor(&self) -> ExternalToolDescriptor {
        self.descriptor.clone()
    }

    async fn invoke(&self, request: ExternalToolRequest) -> Result<Value, ExternalToolError> {
        let response = self
            .transport
            .run(ProcessToolRequest {
                call_id: request.call_id,
                program: self.program.clone(),
                args: self.args.clone(),
                stdin: request.input,
                env: self.env.clone(),
                cwd: self.cwd.clone(),
                principal_id: request.principal_id,
                tenant_id: request.tenant_id,
                requesting_agent_id: request.requesting_agent_id,
                idempotency_key: request.idempotency_key,
                cancellation: request.cancellation,
            })
            .await?;
        if response.exit_code != 0 {
            return Err(ExternalToolError::ProcessFailed {
                exit_code: response.exit_code,
            });
        }
        Ok(response.stdout)
    }
}

#[derive(Debug, Error)]
pub enum ExternalToolError {
    #[error("invalid external tool configuration: {0}")]
    InvalidConfiguration(String),
    #[error("invalid capability version '{0}'")]
    InvalidVersion(String),
    #[error("external tool '{tool_id}' version {actual} is incompatible with required {required}")]
    IncompatibleVersion {
        tool_id: String,
        actual: CapabilityVersion,
        required: CapabilityVersion,
    },
    #[error("external tool input is invalid: {0}")]
    InvalidInput(String),
    #[error("external tool output is invalid: {0}")]
    OutputSchema(String),
    #[error("external tool call was cancelled")]
    Cancelled,
    #[error("external tool call timed out")]
    TimedOut,
    #[error("external tool output was {actual} bytes, exceeding the {maximum} byte limit")]
    OutputTooLarge { actual: usize, maximum: usize },
    #[error("external tool output could not be encoded: {0}")]
    OutputEncoding(String),
    #[error("external HTTP call failed with status {status}: {message}")]
    HttpStatus { status: u16, message: String },
    #[error("external process exited with status {exit_code}")]
    ProcessFailed { exit_code: i32 },
    #[error("external transport failed: {0}")]
    Transport(String),
    #[error("external tool call failed: {0}")]
    Adapter(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;

    use dco_core::{DataType, FieldSchema};
    use serde_json::json;

    fn descriptor(protocol: ExternalToolProtocol) -> ExternalToolDescriptor {
        ExternalToolDescriptor::new(
            "external.echo",
            CapabilityVersion::new(1, 2, 0),
            protocol,
            "echo external input",
        )
        .with_input_schema(SkillSchema::new(vec![FieldSchema::new(
            "text",
            DataType::String,
            true,
        )]))
        .with_output_schema(SkillSchema::new(vec![FieldSchema::new(
            "text",
            DataType::String,
            true,
        )]))
        .with_required_permissions(vec!["external:echo".to_owned()])
    }

    fn context() -> SkillContext {
        SkillContext::new("task-1", "execution-1", Vec::new())
            .with_principal_id("service:test")
            .with_tenant_id("tenant-a")
            .with_requesting_agent_id("agent-a")
            .with_idempotency_key("idem-1")
    }

    fn external_request(input: Value) -> ExternalToolRequest {
        ExternalToolRequest {
            tool_id: "external.echo".to_owned(),
            version: CapabilityVersion::new(1, 2, 0),
            call_id: "call-1".to_owned(),
            task_id: "task-1".to_owned(),
            execution_id: "execution-1".to_owned(),
            input,
            principal_id: Some("service:test".to_owned()),
            tenant_id: Some("tenant-a".to_owned()),
            requesting_agent_id: Some("agent-a".to_owned()),
            idempotency_key: Some("idem-1".to_owned()),
            deadline: None,
            cancellation: CancellationToken::default(),
        }
    }

    struct MockAdapter {
        descriptor: ExternalToolDescriptor,
        response: Mutex<Option<Result<Value, ExternalToolError>>>,
        calls: AtomicUsize,
        delay: Option<Duration>,
        captured: Mutex<Option<ExternalToolRequest>>,
    }

    impl MockAdapter {
        fn new(descriptor: ExternalToolDescriptor, response: Value) -> Arc<Self> {
            Arc::new(Self {
                descriptor,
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
    impl ExternalToolAdapter for MockAdapter {
        fn descriptor(&self) -> ExternalToolDescriptor {
            self.descriptor.clone()
        }

        async fn invoke(&self, request: ExternalToolRequest) -> Result<Value, ExternalToolError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self.captured.lock().unwrap() = Some(request);
            if let Some(delay) = self.delay {
                tokio::time::sleep(delay).await;
            }
            self.response.lock().unwrap().take().unwrap_or_else(|| {
                Err(ExternalToolError::Adapter(
                    "mock adapter response exhausted".to_owned(),
                ))
            })
        }
    }

    #[derive(Default)]
    struct RecordingAuditSink(Mutex<Vec<ExternalToolAuditEvent>>);

    impl ExternalToolAuditSink for RecordingAuditSink {
        fn record(&self, event: ExternalToolAuditEvent) -> Result<(), String> {
            self.0.lock().unwrap().push(event);
            Ok(())
        }
    }

    struct FailingAuditSink;

    impl ExternalToolAuditSink for FailingAuditSink {
        fn record(&self, _event: ExternalToolAuditEvent) -> Result<(), String> {
            Err("audit sink unavailable".to_owned())
        }
    }

    #[test]
    fn versions_are_parsed_and_compatibility_is_major_scoped() {
        assert_eq!(
            CapabilityVersion::parse("1.2.3").unwrap(),
            CapabilityVersion::new(1, 2, 3)
        );
        assert!(CapabilityVersion::parse("1.2").is_err());
        assert!(CapabilityVersion::new(1, 2, 0).is_compatible_with(CapabilityVersion::new(1, 1, 9)));
        assert!(
            !CapabilityVersion::new(2, 0, 0).is_compatible_with(CapabilityVersion::new(1, 9, 9))
        );
    }

    #[test]
    fn manifest_maps_external_tool_to_typed_skill_contract() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "text": "ok" }),
        );
        let skill = ExternalToolSkill::new(adapter, CapabilityVersion::new(1, 0, 0)).unwrap();
        let manifest = skill.manifest();
        assert_eq!(manifest.id, "external.echo");
        assert_eq!(manifest.version, "1.2.0");
        assert_eq!(manifest.execution_mode, ExecutionMode::Isolated);
        assert_eq!(manifest.required_permissions, vec!["external:echo"]);
        assert_eq!(manifest.input_schema.fields.len(), 1);
        assert_eq!(manifest.output_schema.fields.len(), 1);
    }

    #[test]
    fn incompatible_required_version_is_rejected() {
        let mut descriptor = descriptor(ExternalToolProtocol::Http);
        descriptor.version = CapabilityVersion::new(2, 0, 0);
        let adapter = MockAdapter::new(descriptor, json!({ "text": "ok" }));
        assert!(matches!(
            ExternalToolSkill::new(adapter, CapabilityVersion::new(1, 0, 0)),
            Err(ExternalToolError::IncompatibleVersion { .. })
        ));
    }

    #[tokio::test]
    async fn input_schema_is_validated_before_the_adapter_runs() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "text": "ok" }),
        );
        let skill =
            ExternalToolSkill::new(adapter.clone(), CapabilityVersion::new(1, 0, 0)).unwrap();
        let error = skill.execute(context(), json!({})).await.unwrap_err();
        assert!(matches!(error, SkillError::InvalidInput(_)));
        assert_eq!(adapter.calls(), 0);
    }

    #[tokio::test]
    async fn output_schema_is_validated_at_the_adapter_boundary() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "wrong": "shape" }),
        );
        let skill =
            ExternalToolSkill::new(adapter.clone(), CapabilityVersion::new(1, 0, 0)).unwrap();
        let error = skill
            .execute(context(), json!({ "text": "hello" }))
            .await
            .unwrap_err();
        assert!(matches!(error, SkillError::Execution(_)));
        assert!(error.to_string().contains("output is invalid"));
        assert_eq!(adapter.calls(), 1);
    }

    #[tokio::test]
    async fn timeout_is_enforced_at_the_adapter_boundary() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "text": "late" }),
        )
        .with_delay(Duration::from_millis(100));
        let skill = ExternalToolSkill::new(adapter.clone(), CapabilityVersion::new(1, 0, 0))
            .unwrap()
            .with_limits(ExternalToolLimits {
                timeout: Duration::from_millis(5),
                max_output_bytes: None,
            })
            .unwrap();
        let error = skill
            .execute(context(), json!({ "text": "hello" }))
            .await
            .unwrap_err();
        assert!(matches!(error, SkillError::Execution(_)));
        assert!(error.to_string().contains("timed out"));
        assert_eq!(adapter.calls(), 1);
    }

    #[tokio::test]
    async fn cancellation_prevents_the_adapter_call() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "text": "ok" }),
        );
        let skill =
            ExternalToolSkill::new(adapter.clone(), CapabilityVersion::new(1, 0, 0)).unwrap();
        let context = context();
        context.cancellation_token().cancel();
        let error = skill
            .execute(context, json!({ "text": "hello" }))
            .await
            .unwrap_err();
        assert!(matches!(error, SkillError::Execution(_)));
        assert!(error.to_string().contains("cancelled"));
        assert_eq!(adapter.calls(), 0);
    }

    #[tokio::test]
    async fn output_size_limit_is_enforced() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "text": "x".repeat(100) }),
        );
        let skill = ExternalToolSkill::new(adapter, CapabilityVersion::new(1, 0, 0))
            .unwrap()
            .with_limits(ExternalToolLimits {
                timeout: Duration::from_secs(1),
                max_output_bytes: Some(32),
            })
            .unwrap();
        let error = skill
            .execute(context(), json!({ "text": "hello" }))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("exceeding"));
    }

    #[tokio::test]
    async fn audit_records_identity_and_outcome_without_payloads() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "text": "secret-output" }),
        );
        let sink = Arc::new(RecordingAuditSink::default());
        let skill = ExternalToolSkill::new(adapter.clone(), CapabilityVersion::new(1, 0, 0))
            .unwrap()
            .with_audit_sink(sink.clone(), ExternalAuditMode::Required);

        skill
            .execute(context(), json!({ "text": "secret-input" }))
            .await
            .unwrap();

        {
            let events = sink.0.lock().unwrap();
            assert_eq!(events.len(), 1);
            let event = &events[0];
            assert_eq!(event.tool_id, "external.echo");
            assert_eq!(event.version, CapabilityVersion::new(1, 2, 0));
            assert_eq!(event.protocol, ExternalToolProtocol::Http);
            assert_eq!(event.task_id, "task-1");
            assert_eq!(event.execution_id, "execution-1");
            assert_eq!(event.principal_id.as_deref(), Some("service:test"));
            assert_eq!(event.tenant_id.as_deref(), Some("tenant-a"));
            assert_eq!(event.requesting_agent_id.as_deref(), Some("agent-a"));
            assert_eq!(event.idempotency_key.as_deref(), Some("idem-1"));
            assert_eq!(event.outcome, ExternalCallOutcome::Succeeded);
            let serialized = serde_json::to_string(event).unwrap();
            assert!(!serialized.contains("secret-input"));
            assert!(!serialized.contains("secret-output"));
        }

        let captured = adapter.captured.lock().unwrap().clone().unwrap();
        let events = sink.0.lock().unwrap();
        assert_eq!(captured.call_id, events[0].call_id);
    }

    #[tokio::test]
    async fn required_audit_failure_fails_closed() {
        let adapter = MockAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            json!({ "text": "ok" }),
        );
        let skill = ExternalToolSkill::new(adapter.clone(), CapabilityVersion::new(1, 0, 0))
            .unwrap()
            .with_audit_sink(Arc::new(FailingAuditSink), ExternalAuditMode::Required);
        let error = skill
            .execute(context(), json!({ "text": "hello" }))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("required external call audit"));
        assert_eq!(adapter.calls(), 1);
    }

    struct MockHttpTransport {
        response: Mutex<Option<HttpToolResponse>>,
        captured: Mutex<Option<HttpToolRequest>>,
    }

    impl MockHttpTransport {
        fn new(response: HttpToolResponse) -> Self {
            Self {
                response: Mutex::new(Some(response)),
                captured: Mutex::new(None),
            }
        }
    }

    #[async_trait]
    impl HttpToolTransport for MockHttpTransport {
        async fn send(
            &self,
            request: HttpToolRequest,
        ) -> Result<HttpToolResponse, ExternalToolError> {
            *self.captured.lock().unwrap() = Some(request);
            self.response
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| ExternalToolError::Transport("mock exhausted".to_owned()))
        }
    }

    #[tokio::test]
    async fn http_adapter_forwards_context_and_maps_response() {
        let transport = Arc::new(MockHttpTransport::new(HttpToolResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: json!({ "text": "ok" }),
        }));
        let adapter = HttpToolAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            transport.clone(),
            "POST",
            "https://api.example.test/echo",
        )
        .unwrap();

        let output = adapter
            .invoke(external_request(json!({ "text": "hello" })))
            .await
            .unwrap();
        assert_eq!(output["text"], "ok");

        let captured = transport.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured.method, "POST");
        assert_eq!(captured.url, "https://api.example.test/echo");
        assert_eq!(captured.body["text"], "hello");
        assert_eq!(
            captured.headers.get("x-dco-principal").map(String::as_str),
            Some("service:test")
        );
        assert_eq!(
            captured.headers.get("x-dco-tenant").map(String::as_str),
            Some("tenant-a")
        );
        assert_eq!(
            captured
                .headers
                .get("x-dco-requesting-agent")
                .map(String::as_str),
            Some("agent-a")
        );
        assert_eq!(
            captured.headers.get("idempotency-key").map(String::as_str),
            Some("idem-1")
        );
    }

    #[tokio::test]
    async fn http_adapter_maps_error_status() {
        let transport = Arc::new(MockHttpTransport::new(HttpToolResponse {
            status: 503,
            headers: BTreeMap::new(),
            body: json!({ "error": { "message": "downstream unavailable" } }),
        }));
        let adapter = HttpToolAdapter::new(
            descriptor(ExternalToolProtocol::Http),
            transport,
            "POST",
            "https://api.example.test/echo",
        )
        .unwrap();
        assert!(matches!(
            adapter
                .invoke(external_request(json!({ "text": "hello" })))
                .await
                .unwrap_err(),
            ExternalToolError::HttpStatus { status: 503, .. }
        ));
    }

    struct MockMcpTransport {
        captured: Mutex<Option<McpToolCall>>,
    }

    #[async_trait]
    impl McpToolTransport for MockMcpTransport {
        async fn call_tool(&self, call: McpToolCall) -> Result<Value, ExternalToolError> {
            *self.captured.lock().unwrap() = Some(call);
            Ok(json!({ "text": "mcp-ok" }))
        }
    }

    #[tokio::test]
    async fn mcp_adapter_maps_arguments_and_identity() {
        let transport = Arc::new(MockMcpTransport {
            captured: Mutex::new(None),
        });
        let adapter = McpToolAdapter::new(
            descriptor(ExternalToolProtocol::Mcp),
            transport.clone(),
            "server-a",
            "echo-tool",
        )
        .unwrap();
        let output = adapter
            .invoke(external_request(json!({ "text": "hello" })))
            .await
            .unwrap();
        assert_eq!(output["text"], "mcp-ok");

        let captured = transport.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured.server, "server-a");
        assert_eq!(captured.tool, "echo-tool");
        assert_eq!(captured.arguments["text"], "hello");
        assert_eq!(captured.principal_id.as_deref(), Some("service:test"));
        assert_eq!(captured.idempotency_key.as_deref(), Some("idem-1"));
    }

    struct MockProcessTransport {
        captured: Mutex<Option<ProcessToolRequest>>,
        response: Option<ProcessToolResponse>,
    }

    #[async_trait]
    impl ProcessToolTransport for MockProcessTransport {
        async fn run(
            &self,
            request: ProcessToolRequest,
        ) -> Result<ProcessToolResponse, ExternalToolError> {
            *self.captured.lock().unwrap() = Some(request);
            self.response
                .clone()
                .ok_or_else(|| ExternalToolError::Transport("mock exhausted".to_owned()))
        }
    }

    #[tokio::test]
    async fn process_adapter_maps_stdin_and_stdout() {
        let transport = Arc::new(MockProcessTransport {
            captured: Mutex::new(None),
            response: Some(ProcessToolResponse {
                exit_code: 0,
                stdout: json!({ "text": "process-ok" }),
                stderr: None,
            }),
        });
        let adapter = ProcessToolAdapter::new(
            descriptor(ExternalToolProtocol::Process),
            transport.clone(),
            "/usr/local/bin/tool",
        )
        .unwrap()
        .with_arg("--json")
        .with_env("MODE", "test")
        .with_cwd("/tmp");

        let output = adapter
            .invoke(external_request(json!({ "text": "hello" })))
            .await
            .unwrap();
        assert_eq!(output["text"], "process-ok");

        let captured = transport.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured.program, "/usr/local/bin/tool");
        assert_eq!(captured.args, vec!["--json"]);
        assert_eq!(captured.env.get("MODE").map(String::as_str), Some("test"));
        assert_eq!(captured.cwd.as_deref(), Some("/tmp"));
        assert_eq!(captured.stdin["text"], "hello");
    }

    #[tokio::test]
    async fn process_adapter_rejects_nonzero_exit() {
        let transport = Arc::new(MockProcessTransport {
            captured: Mutex::new(None),
            response: Some(ProcessToolResponse {
                exit_code: 1,
                stdout: json!({}),
                stderr: Some("failed".to_owned()),
            }),
        });
        let adapter = ProcessToolAdapter::new(
            descriptor(ExternalToolProtocol::Process),
            transport,
            "/usr/local/bin/tool",
        )
        .unwrap();
        assert!(matches!(
            adapter
                .invoke(external_request(json!({ "text": "hello" })))
                .await
                .unwrap_err(),
            ExternalToolError::ProcessFailed { exit_code: 1 }
        ));
    }
}
