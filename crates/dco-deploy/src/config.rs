use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const CURRENT_CONFIG_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeRole {
    Coordinator,
    Worker,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", content = "name", rename_all = "snake_case")]
pub enum SecretRef {
    Env(String),
    File(String),
    SecretStore(String),
}

impl SecretRef {
    pub fn validate(&self) -> Result<(), ConfigError> {
        let name = match self {
            Self::Env(name) | Self::File(name) | Self::SecretStore(name) => name,
        };
        if name.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "secret reference name must be non-empty".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageConfig {
    pub workflow_journal_path: String,
    pub execution_history_path: String,
    pub policy_snapshot_path: String,
    pub agent_lifecycle_path: String,
    pub backup_directory: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordinationConfig {
    pub root: String,
    pub lock_timeout_ms: u64,
    pub stale_lock_after_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerSkillConfig {
    pub skill_id: String,
    pub skill_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub coordinator_endpoint: String,
    pub max_concurrency: usize,
    pub heartbeat_interval_ms: u64,
    pub credential: SecretRef,
    pub skills: Vec<WorkerSkillConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownConfig {
    pub drain_timeout_ms: u64,
    pub grace_period_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    #[serde(default)]
    pub metrics_enabled: bool,
    #[serde(default)]
    pub health_bind: Option<String>,
    #[serde(default)]
    pub metrics_bind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelConfig {
    pub base_url: String,
    pub model: String,
    pub credential: SecretRef,
    pub timeout_ms: u64,
    pub max_attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxConfig {
    pub backend: String,
    pub default_timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentConfig {
    pub config_version: u32,
    pub role: RuntimeRole,
    pub service_name: String,
    pub storage: StorageConfig,
    pub coordination: CoordinationConfig,
    #[serde(default)]
    pub worker: Option<WorkerConfig>,
    pub shutdown: ShutdownConfig,
    #[serde(default)]
    pub observability: ObservabilityConfig,
    #[serde(default)]
    pub model: Option<ModelConfig>,
    #[serde(default)]
    pub sandbox: Option<SandboxConfig>,
}

impl DeploymentConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        let config: Self = serde_json::from_str(input)
            .map_err(|error| ConfigError::InvalidJson(error.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let input = fs::read_to_string(path)?;
        Self::from_json(&input)
    }

    pub fn to_json_pretty(&self) -> Result<String, ConfigError> {
        serde_json::to_string_pretty(self)
            .map_err(|error| ConfigError::Serialization(error.to_string()))
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.config_version != CURRENT_CONFIG_VERSION {
            return Err(ConfigError::UnsupportedVersion {
                found: self.config_version,
                supported: CURRENT_CONFIG_VERSION,
            });
        }
        validate_text("service_name", &self.service_name)?;
        validate_text(
            "storage.workflow_journal_path",
            &self.storage.workflow_journal_path,
        )?;
        validate_text(
            "storage.execution_history_path",
            &self.storage.execution_history_path,
        )?;
        validate_text(
            "storage.policy_snapshot_path",
            &self.storage.policy_snapshot_path,
        )?;
        validate_text(
            "storage.agent_lifecycle_path",
            &self.storage.agent_lifecycle_path,
        )?;
        validate_text("storage.backup_directory", &self.storage.backup_directory)?;
        validate_text("coordination.root", &self.coordination.root)?;
        if self.coordination.lock_timeout_ms == 0 {
            return Err(ConfigError::Invalid(
                "coordination.lock_timeout_ms must be greater than zero".to_owned(),
            ));
        }
        if self.coordination.stale_lock_after_ms <= self.coordination.lock_timeout_ms {
            return Err(ConfigError::Invalid(
                "coordination.stale_lock_after_ms must exceed lock_timeout_ms".to_owned(),
            ));
        }
        if self.shutdown.drain_timeout_ms == 0 {
            return Err(ConfigError::Invalid(
                "shutdown.drain_timeout_ms must be greater than zero".to_owned(),
            ));
        }
        if self.shutdown.grace_period_ms == 0 {
            return Err(ConfigError::Invalid(
                "shutdown.grace_period_ms must be greater than zero".to_owned(),
            ));
        }

        match self.role {
            RuntimeRole::Coordinator => {
                if self.worker.is_some() {
                    return Err(ConfigError::Invalid(
                        "coordinator configuration must not include worker settings".to_owned(),
                    ));
                }
            }
            RuntimeRole::Worker => {
                let worker = self.worker.as_ref().ok_or_else(|| {
                    ConfigError::Invalid("worker role requires worker settings".to_owned())
                })?;
                validate_worker(worker)?;
            }
        }

        if self.observability.metrics_enabled
            && self
                .observability
                .metrics_bind
                .as_deref()
                .is_none_or(|bind| bind.trim().is_empty())
        {
            return Err(ConfigError::Invalid(
                "observability.metrics_bind is required when metrics are enabled".to_owned(),
            ));
        }
        if let Some(bind) = &self.observability.health_bind {
            validate_text("observability.health_bind", bind)?;
        }
        if let Some(model) = &self.model {
            validate_http_url("model.base_url", &model.base_url)?;
            validate_text("model.model", &model.model)?;
            model.credential.validate()?;
            if model.timeout_ms == 0 {
                return Err(ConfigError::Invalid(
                    "model.timeout_ms must be greater than zero".to_owned(),
                ));
            }
            if model.max_attempts == 0 {
                return Err(ConfigError::Invalid(
                    "model.max_attempts must be greater than zero".to_owned(),
                ));
            }
        }
        if let Some(sandbox) = &self.sandbox {
            validate_text("sandbox.backend", &sandbox.backend)?;
            if sandbox.default_timeout_ms == 0 {
                return Err(ConfigError::Invalid(
                    "sandbox.default_timeout_ms must be greater than zero".to_owned(),
                ));
            }
        }
        Ok(())
    }
}

fn validate_worker(worker: &WorkerConfig) -> Result<(), ConfigError> {
    validate_text("worker.worker_id", &worker.worker_id)?;
    validate_http_url("worker.coordinator_endpoint", &worker.coordinator_endpoint)?;
    if worker.max_concurrency == 0 {
        return Err(ConfigError::Invalid(
            "worker.max_concurrency must be greater than zero".to_owned(),
        ));
    }
    if worker.heartbeat_interval_ms == 0 {
        return Err(ConfigError::Invalid(
            "worker.heartbeat_interval_ms must be greater than zero".to_owned(),
        ));
    }
    worker.credential.validate()?;
    if worker.skills.is_empty() {
        return Err(ConfigError::Invalid(
            "worker.skills must contain at least one skill".to_owned(),
        ));
    }
    let mut seen = BTreeSet::new();
    for skill in &worker.skills {
        validate_text("worker.skills[].skill_id", &skill.skill_id)?;
        validate_text("worker.skills[].skill_version", &skill.skill_version)?;
        if !seen.insert((skill.skill_id.clone(), skill.skill_version.clone())) {
            return Err(ConfigError::Invalid(format!(
                "duplicate worker skill '{}@{}'",
                skill.skill_id, skill.skill_version
            )));
        }
    }
    Ok(())
}

fn validate_text(label: &str, value: &str) -> Result<(), ConfigError> {
    if value.trim().is_empty() {
        return Err(ConfigError::Invalid(format!("{label} must be non-empty")));
    }
    if value.chars().any(char::is_control) {
        return Err(ConfigError::Invalid(format!(
            "{label} must not contain control characters"
        )));
    }
    Ok(())
}

fn validate_http_url(label: &str, value: &str) -> Result<(), ConfigError> {
    validate_text(label, value)?;
    if !(value.starts_with("http://") || value.starts_with("https://")) {
        return Err(ConfigError::Invalid(format!(
            "{label} must start with http:// or https://"
        )));
    }
    Ok(())
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("deployment config I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid deployment config JSON: {0}")]
    InvalidJson(String),
    #[error("deployment config serialization failed: {0}")]
    Serialization(String),
    #[error("unsupported deployment config version {found}; supported {supported}")]
    UnsupportedVersion { found: u32, supported: u32 },
    #[error("invalid deployment config: {0}")]
    Invalid(String),
}
