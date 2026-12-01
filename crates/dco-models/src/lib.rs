//! Provider-neutral model contracts for planning and optional agent reasoning.
//!
//! DCO's deterministic routing, planning and execution do not depend on this
//! crate. Hosts choose a provider and keep credentials in their own secret
//! storage. The runtime still validates and authorizes any model-produced plan
//! before execution.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRole {
    System,
    User,
    Assistant,
    Tool,
}

impl ModelRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelMessage {
    pub role: ModelRole,
    pub content: String,
}

impl ModelMessage {
    pub fn new(role: ModelRole, content: impl Into<String>) -> Self {
        Self {
            role,
            content: content.into(),
        }
    }

    pub fn system(content: impl Into<String>) -> Self {
        Self::new(ModelRole::System, content)
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self::new(ModelRole::User, content)
    }

    pub fn assistant(content: impl Into<String>) -> Self {
        Self::new(ModelRole::Assistant, content)
    }

    pub fn tool(content: impl Into<String>) -> Self {
        Self::new(ModelRole::Tool, content)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelResponseFormat {
    Text,
    JsonObject,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelRequest {
    pub model: String,
    pub messages: Vec<ModelMessage>,
    pub temperature: Option<f32>,
    pub max_output_tokens: Option<u32>,
    pub response_format: ModelResponseFormat,
}

impl ModelRequest {
    pub fn new(model: impl Into<String>, messages: Vec<ModelMessage>) -> Self {
        Self {
            model: model.into(),
            messages,
            temperature: None,
            max_output_tokens: None,
            response_format: ModelResponseFormat::Text,
        }
    }

    pub fn with_temperature(mut self, temperature: f32) -> Self {
        self.temperature = Some(temperature);
        self
    }

    pub fn with_max_output_tokens(mut self, tokens: u32) -> Self {
        self.max_output_tokens = Some(tokens);
        self
    }

    pub fn with_response_format(mut self, format: ModelResponseFormat) -> Self {
        self.response_format = format;
        self
    }

    pub fn validate(&self) -> Result<(), ModelError> {
        if self.model.trim().is_empty() {
            return Err(ModelError::InvalidRequest(
                "model must be non-empty".to_owned(),
            ));
        }
        if self.messages.is_empty() {
            return Err(ModelError::InvalidRequest(
                "at least one message is required".to_owned(),
            ));
        }
        if let Some(temperature) = self.temperature {
            if !temperature.is_finite() || !(0.0..=2.0).contains(&temperature) {
                return Err(ModelError::InvalidRequest(
                    "temperature must be between 0 and 2".to_owned(),
                ));
            }
        }
        if self.max_output_tokens == Some(0) {
            return Err(ModelError::InvalidRequest(
                "max_output_tokens must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelResponse {
    pub content: String,
    #[serde(default)]
    pub structured: Option<Value>,
    #[serde(default)]
    pub finish_reason: Option<String>,
    #[serde(default)]
    pub usage: Option<ModelUsage>,
}

impl ModelResponse {
    pub fn new(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            structured: None,
            finish_reason: None,
            usage: None,
        }
    }
}

#[derive(Debug, Error)]
pub enum ModelError {
    #[error("invalid model request: {0}")]
    InvalidRequest(String),
    #[error("model authentication failed: {0}")]
    Authentication(String),
    #[error("model rate limited: {message}")]
    RateLimited {
        message: String,
        retry_after: Option<Duration>,
    },
    #[error("model request timed out")]
    Timeout,
    #[error("model provider is unavailable: {0}")]
    ProviderUnavailable(String),
    #[error("model provider returned an invalid response: {0}")]
    InvalidResponse(String),
    #[error("model returned invalid structured output: {0}")]
    InvalidStructuredOutput(String),
    #[error("model transport failed: {0}")]
    Transport(String),
}

impl ModelError {
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::RateLimited { .. }
                | Self::Timeout
                | Self::ProviderUnavailable(_)
                | Self::Transport(_)
        )
    }

    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after, .. } => *retry_after,
            _ => None,
        }
    }
}

#[async_trait]
pub trait ModelProvider: Send + Sync {
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ModelError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelCallPolicy {
    pub timeout: Duration,
    pub max_attempts: u32,
    pub retry_backoff: Duration,
}

impl Default for ModelCallPolicy {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            max_attempts: 2,
            retry_backoff: Duration::from_millis(100),
        }
    }
}

impl ModelCallPolicy {
    pub fn validate(&self) -> Result<(), ModelError> {
        if self.timeout.is_zero() {
            return Err(ModelError::InvalidRequest(
                "model call timeout must be greater than zero".to_owned(),
            ));
        }
        if self.max_attempts == 0 {
            return Err(ModelError::InvalidRequest(
                "model call max_attempts must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Adds timeout, bounded retry and structured-output normalization around any
/// provider implementation.
pub struct ModelClient {
    provider: Arc<dyn ModelProvider>,
    policy: ModelCallPolicy,
}

impl ModelClient {
    pub fn new(
        provider: Arc<dyn ModelProvider>,
        policy: ModelCallPolicy,
    ) -> Result<Self, ModelError> {
        policy.validate()?;
        Ok(Self { provider, policy })
    }

    pub fn policy(&self) -> &ModelCallPolicy {
        &self.policy
    }

    pub async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ModelError> {
        request.validate()?;

        for attempt in 1..=self.policy.max_attempts {
            let error = match tokio::time::timeout(
                self.policy.timeout,
                self.provider.complete(request.clone()),
            )
            .await
            {
                Ok(Ok(mut response)) => {
                    normalize_structured_output(&request, &mut response)?;
                    return Ok(response);
                }
                Ok(Err(error)) => error,
                Err(_) => ModelError::Timeout,
            };

            if !error.is_retryable() || attempt == self.policy.max_attempts {
                return Err(error);
            }
            let delay = error
                .retry_after()
                .unwrap_or_else(|| self.policy.retry_backoff.saturating_mul(attempt));
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }

        unreachable!("max_attempts is validated as greater than zero")
    }
}

fn normalize_structured_output(
    request: &ModelRequest,
    response: &mut ModelResponse,
) -> Result<(), ModelError> {
    if request.response_format != ModelResponseFormat::JsonObject {
        return Ok(());
    }
    let value: Value = serde_json::from_str(&response.content).map_err(|error| {
        ModelError::InvalidStructuredOutput(format!("response is not valid JSON: {error}"))
    })?;
    if !value.is_object() {
        return Err(ModelError::InvalidStructuredOutput(
            "response must be a JSON object".to_owned(),
        ));
    }
    response.structured = Some(value);
    Ok(())
}

/// Host-supplied transport for OpenAI-compatible endpoints. Implementations
/// own authentication, TLS, proxies, timeouts and secret handling.
#[derive(Debug, Clone)]
pub struct ModelHttpRequest {
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

#[derive(Debug, Clone)]
pub struct ModelHttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

#[async_trait]
pub trait ModelTransport: Send + Sync {
    async fn send(&self, request: ModelHttpRequest) -> Result<ModelHttpResponse, ModelError>;
}

/// OpenAI-compatible chat-completions adapter. It also covers local
/// OpenAI-compatible servers such as Ollama and vLLM when the host supplies a
/// matching transport and base URL.
pub struct OpenAiCompatibleProvider {
    transport: Arc<dyn ModelTransport>,
    base_url: String,
    api_key: Option<String>,
}

impl OpenAiCompatibleProvider {
    pub fn new(transport: Arc<dyn ModelTransport>, base_url: impl Into<String>) -> Self {
        Self {
            transport,
            base_url: base_url.into(),
            api_key: None,
        }
    }

    pub fn with_api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    fn endpoint(&self) -> Result<String, ModelError> {
        let base = self.base_url.trim().trim_end_matches('/');
        if base.is_empty() {
            return Err(ModelError::InvalidRequest(
                "model base_url must be non-empty".to_owned(),
            ));
        }
        Ok(format!("{base}/chat/completions"))
    }
}

#[async_trait]
impl ModelProvider for OpenAiCompatibleProvider {
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ModelError> {
        request.validate()?;
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_owned(), "application/json".to_owned());
        if let Some(api_key) = &self.api_key {
            headers.insert("authorization".to_owned(), format!("Bearer {api_key}"));
        }

        let messages: Vec<Value> = request
            .messages
            .iter()
            .map(|message| {
                json!({
                    "role": message.role.as_str(),
                    "content": message.content,
                })
            })
            .collect();
        let mut body = json!({
            "model": request.model,
            "messages": messages,
        });
        if let Some(temperature) = request.temperature {
            body["temperature"] = json!(temperature);
        }
        if let Some(max_tokens) = request.max_output_tokens {
            body["max_tokens"] = json!(max_tokens);
        }
        if request.response_format == ModelResponseFormat::JsonObject {
            body["response_format"] = json!({ "type": "json_object" });
        }

        let response = self
            .transport
            .send(ModelHttpRequest {
                url: self.endpoint()?,
                headers,
                body,
            })
            .await?;
        parse_openai_response(response)
    }
}

fn parse_openai_response(response: ModelHttpResponse) -> Result<ModelResponse, ModelError> {
    if !(200..300).contains(&response.status) {
        return Err(provider_error(response));
    }

    let content = response
        .body
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            ModelError::InvalidResponse(
                "OpenAI-compatible response is missing choices[0].message.content".to_owned(),
            )
        })?
        .to_owned();
    let finish_reason = response
        .body
        .pointer("/choices/0/finish_reason")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let usage = response.body.get("usage").map(|usage| ModelUsage {
        input_tokens: usage
            .get("prompt_tokens")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
        output_tokens: usage
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
        total_tokens: usage
            .get("total_tokens")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
    });

    Ok(ModelResponse {
        content,
        structured: None,
        finish_reason,
        usage,
    })
}

fn provider_error(response: ModelHttpResponse) -> ModelError {
    let message = response
        .body
        .pointer("/error/message")
        .and_then(Value::as_str)
        .or_else(|| response.body.get("message").and_then(Value::as_str))
        .unwrap_or("provider request failed")
        .to_owned();
    match response.status {
        401 | 403 => ModelError::Authentication(message),
        408 => ModelError::Timeout,
        429 => ModelError::RateLimited {
            message,
            retry_after: retry_after(&response.headers),
        },
        404 | 400 | 422 => ModelError::InvalidRequest(message),
        500..=599 => ModelError::ProviderUnavailable(message),
        _ => ModelError::InvalidResponse(format!(
            "unexpected provider status {}: {message}",
            response.status
        )),
    }
}

fn retry_after(headers: &BTreeMap<String, String>) -> Option<Duration> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| value.parse::<u64>().ok())
        .map(Duration::from_secs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    enum Scripted {
        Success(ModelResponse),
        Failure(ModelError),
    }

    struct ScriptedProvider {
        responses: Mutex<VecDeque<Scripted>>,
        calls: AtomicUsize,
        delay: Option<Duration>,
    }

    impl ScriptedProvider {
        fn new(responses: Vec<Scripted>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
                calls: AtomicUsize::new(0),
                delay: None,
            }
        }

        fn with_delay(mut self, delay: Duration) -> Self {
            self.delay = Some(delay);
            self
        }
    }

    #[async_trait]
    impl ModelProvider for ScriptedProvider {
        async fn complete(&self, _request: ModelRequest) -> Result<ModelResponse, ModelError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(delay) = self.delay {
                tokio::time::sleep(delay).await;
            }
            match self.responses.lock().unwrap().pop_front() {
                Some(Scripted::Success(response)) => Ok(response),
                Some(Scripted::Failure(error)) => Err(error),
                None => Err(ModelError::ProviderUnavailable(
                    "scripted provider exhausted".to_owned(),
                )),
            }
        }
    }

    fn request() -> ModelRequest {
        ModelRequest::new("test-model", vec![ModelMessage::user("hello")])
    }

    fn client(provider: Arc<ScriptedProvider>, max_attempts: u32) -> ModelClient {
        ModelClient::new(
            provider,
            ModelCallPolicy {
                timeout: Duration::from_secs(1),
                max_attempts,
                retry_backoff: Duration::from_millis(1),
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn client_retries_retryable_errors() {
        let provider = Arc::new(ScriptedProvider::new(vec![
            Scripted::Failure(ModelError::RateLimited {
                message: "slow down".to_owned(),
                retry_after: Some(Duration::from_millis(1)),
            }),
            Scripted::Success(ModelResponse::new("ok")),
        ]));
        let response = client(Arc::clone(&provider), 2)
            .complete(request())
            .await
            .unwrap();
        assert_eq!(response.content, "ok");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn client_does_not_retry_authentication_errors() {
        let provider = Arc::new(ScriptedProvider::new(vec![Scripted::Failure(
            ModelError::Authentication("bad key".to_owned()),
        )]));
        let error = client(Arc::clone(&provider), 3)
            .complete(request())
            .await
            .unwrap_err();
        assert!(matches!(error, ModelError::Authentication(_)));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn client_enforces_timeout() {
        let provider = Arc::new(
            ScriptedProvider::new(vec![Scripted::Success(ModelResponse::new("late"))])
                .with_delay(Duration::from_millis(100)),
        );
        let client = ModelClient::new(
            provider,
            ModelCallPolicy {
                timeout: Duration::from_millis(5),
                max_attempts: 1,
                retry_backoff: Duration::ZERO,
            },
        )
        .unwrap();
        let error = client.complete(request()).await.unwrap_err();
        assert!(matches!(error, ModelError::Timeout));
    }

    #[tokio::test]
    async fn client_normalizes_json_object_output() {
        let provider = Arc::new(ScriptedProvider::new(vec![Scripted::Success(
            ModelResponse::new(r#"{"answer":"ok"}"#),
        )]));
        let request = request().with_response_format(ModelResponseFormat::JsonObject);
        let response = client(provider, 1).complete(request).await.unwrap();
        assert_eq!(response.structured.unwrap()["answer"], "ok");
    }

    #[tokio::test]
    async fn client_rejects_invalid_json_output() {
        let provider = Arc::new(ScriptedProvider::new(vec![Scripted::Success(
            ModelResponse::new("not json"),
        )]));
        let request = request().with_response_format(ModelResponseFormat::JsonObject);
        let error = client(provider, 1).complete(request).await.unwrap_err();
        assert!(matches!(error, ModelError::InvalidStructuredOutput(_)));
    }

    #[test]
    fn request_validation_rejects_invalid_values() {
        assert!(ModelRequest::new("", vec![ModelMessage::user("hello")])
            .validate()
            .is_err());
        assert!(ModelRequest::new("model", Vec::new()).validate().is_err());
        assert!(request().with_temperature(3.0).validate().is_err());
        assert!(request().with_max_output_tokens(0).validate().is_err());
    }

    struct MockTransport {
        response: Mutex<Option<ModelHttpResponse>>,
        captured: Mutex<Option<ModelHttpRequest>>,
    }

    impl MockTransport {
        fn new(response: ModelHttpResponse) -> Self {
            Self {
                response: Mutex::new(Some(response)),
                captured: Mutex::new(None),
            }
        }
    }

    #[async_trait]
    impl ModelTransport for MockTransport {
        async fn send(&self, request: ModelHttpRequest) -> Result<ModelHttpResponse, ModelError> {
            *self.captured.lock().unwrap() = Some(request);
            self.response
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| ModelError::Transport("mock transport exhausted".to_owned()))
        }
    }

    fn json_response(status: u16, body: Value) -> ModelHttpResponse {
        ModelHttpResponse {
            status,
            headers: BTreeMap::new(),
            body,
        }
    }

    #[tokio::test]
    async fn openai_adapter_maps_request_and_response() {
        let transport = Arc::new(MockTransport::new(json_response(
            200,
            json!({
                "choices": [{
                    "message": { "content": "hello back" },
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": 4,
                    "completion_tokens": 5,
                    "total_tokens": 9
                }
            }),
        )));
        let provider = OpenAiCompatibleProvider::new(transport.clone(), "https://example.test/v1")
            .with_api_key("secret");
        let request = request()
            .with_temperature(0.2)
            .with_max_output_tokens(64)
            .with_response_format(ModelResponseFormat::JsonObject);

        let response = provider.complete(request).await.unwrap();
        assert_eq!(response.content, "hello back");
        assert_eq!(response.finish_reason.as_deref(), Some("stop"));
        assert_eq!(response.usage.unwrap().total_tokens, 9);

        let captured = transport.captured.lock().unwrap().take().unwrap();
        assert_eq!(captured.url, "https://example.test/v1/chat/completions");
        assert_eq!(
            captured.headers.get("authorization").map(String::as_str),
            Some("Bearer secret")
        );
        assert_eq!(captured.body["model"], "test-model");
        assert_eq!(captured.body["messages"][0]["role"], "user");
        assert!((captured.body["temperature"].as_f64().unwrap() - 0.2).abs() < 1e-6);
        assert_eq!(captured.body["max_tokens"], 64);
        assert_eq!(captured.body["response_format"]["type"], "json_object");
    }

    #[tokio::test]
    async fn openai_adapter_normalizes_provider_errors() {
        let mut rate_limited = json_response(429, json!({ "error": { "message": "slow down" } }));
        rate_limited
            .headers
            .insert("retry-after".to_owned(), "2".to_owned());
        let provider = OpenAiCompatibleProvider::new(
            Arc::new(MockTransport::new(rate_limited)),
            "https://example.test/v1",
        );
        let error = provider.complete(request()).await.unwrap_err();
        assert!(matches!(
            error,
            ModelError::RateLimited {
                retry_after: Some(duration),
                ..
            } if duration == Duration::from_secs(2)
        ));

        let provider = OpenAiCompatibleProvider::new(
            Arc::new(MockTransport::new(json_response(
                401,
                json!({ "error": { "message": "bad key" } }),
            ))),
            "https://example.test/v1",
        );
        assert!(matches!(
            provider.complete(request()).await.unwrap_err(),
            ModelError::Authentication(_)
        ));

        let provider = OpenAiCompatibleProvider::new(
            Arc::new(MockTransport::new(json_response(
                500,
                json!({ "error": { "message": "unavailable" } }),
            ))),
            "https://example.test/v1",
        );
        assert!(matches!(
            provider.complete(request()).await.unwrap_err(),
            ModelError::ProviderUnavailable(_)
        ));
    }
}
