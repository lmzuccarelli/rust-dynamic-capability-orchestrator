use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use dco_runtime::{WorkerDescriptor, WORKER_PROTOCOL_VERSION};
use serde::{Deserialize, Serialize};

use crate::DeploymentError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRegistrationRequest {
    pub descriptor: WorkerDescriptor,
    pub credential_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
}

impl WorkerRegistrationRequest {
    pub fn new(
        descriptor: WorkerDescriptor,
        credential_id: impl Into<String>,
    ) -> Result<Self, DeploymentError> {
        let request = Self {
            descriptor,
            credential_id: credential_id.into(),
            tenant_id: None,
        };
        request.validate()?;
        Ok(request)
    }

    pub fn with_tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    pub fn validate(&self) -> Result<(), DeploymentError> {
        if self.descriptor.worker_id.trim().is_empty() {
            return Err(DeploymentError::Worker(
                "worker_id must be non-empty".to_owned(),
            ));
        }
        if self.descriptor.protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(DeploymentError::Worker(format!(
                "worker protocol {} is incompatible with {}",
                self.descriptor.protocol_version, WORKER_PROTOCOL_VERSION
            )));
        }
        if self.descriptor.skills.is_empty() {
            return Err(DeploymentError::Worker(
                "worker must advertise at least one skill".to_owned(),
            ));
        }
        if self.credential_id.trim().is_empty() {
            return Err(DeploymentError::Credential(
                "credential_id must be non-empty".to_owned(),
            ));
        }
        if let Some(tenant_id) = &self.tenant_id {
            if tenant_id.trim().is_empty() {
                return Err(DeploymentError::Worker(
                    "tenant_id must be non-empty when supplied".to_owned(),
                ));
            }
        }
        Ok(())
    }
}

/// Host-owned worker admission policy. Authentication, token validation and
/// tenant/worker identity mapping remain host responsibilities.
pub trait WorkerRegistrationAuthorizer: Send + Sync {
    fn authorize(&self, request: &WorkerRegistrationRequest) -> Result<(), DeploymentError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialStatus {
    Active,
    Rotating,
    Revoked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerCredential {
    pub worker_id: String,
    pub credential_id: String,
    pub issued_at_unix_ms: u128,
    pub expires_at_unix_ms: u128,
    pub status: CredentialStatus,
}

impl WorkerCredential {
    pub fn new(
        worker_id: impl Into<String>,
        credential_id: impl Into<String>,
        issued_at_unix_ms: u128,
        expires_at_unix_ms: u128,
    ) -> Result<Self, DeploymentError> {
        let credential = Self {
            worker_id: worker_id.into(),
            credential_id: credential_id.into(),
            issued_at_unix_ms,
            expires_at_unix_ms,
            status: CredentialStatus::Active,
        };
        credential.validate()?;
        Ok(credential)
    }

    pub fn validate(&self) -> Result<(), DeploymentError> {
        if self.worker_id.trim().is_empty() || self.credential_id.trim().is_empty() {
            return Err(DeploymentError::Credential(
                "worker_id and credential_id must be non-empty".to_owned(),
            ));
        }
        if self.expires_at_unix_ms <= self.issued_at_unix_ms {
            return Err(DeploymentError::Credential(
                "credential expiry must be after issue time".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn is_usable_at(&self, now_unix_ms: u128) -> bool {
        matches!(
            self.status,
            CredentialStatus::Active | CredentialStatus::Rotating
        ) && now_unix_ms < self.expires_at_unix_ms
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CredentialRotationPolicy {
    pub rotate_before_ms: u64,
}

impl CredentialRotationPolicy {
    pub fn new(rotate_before_ms: u64) -> Result<Self, DeploymentError> {
        if rotate_before_ms == 0 {
            return Err(DeploymentError::Credential(
                "credential rotate_before_ms must be greater than zero".to_owned(),
            ));
        }
        Ok(Self { rotate_before_ms })
    }

    pub fn evaluate(&self, credential: &WorkerCredential, now_unix_ms: u128) -> CredentialAction {
        if credential.status == CredentialStatus::Revoked {
            return CredentialAction::Expire;
        }
        if now_unix_ms >= credential.expires_at_unix_ms {
            return CredentialAction::Expire;
        }
        if now_unix_ms.saturating_add(self.rotate_before_ms as u128)
            >= credential.expires_at_unix_ms
        {
            return CredentialAction::Rotate;
        }
        CredentialAction::Keep
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialAction {
    Keep,
    Rotate,
    Expire,
}

/// In-memory credential metadata registry for tests and local deployments. It
/// stores no secret material; hosts issue and protect credentials separately.
#[derive(Debug, Default)]
pub struct InMemoryWorkerCredentialRegistry {
    credentials: Mutex<BTreeMap<(String, String), WorkerCredential>>,
}

impl InMemoryWorkerCredentialRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, credential: WorkerCredential) -> Result<(), DeploymentError> {
        credential.validate()?;
        let mut credentials = self
            .credentials
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?;
        let key = (
            credential.worker_id.clone(),
            credential.credential_id.clone(),
        );
        if credentials.contains_key(&key) {
            return Err(DeploymentError::Credential(
                "credential already exists".to_owned(),
            ));
        }
        credentials.insert(key, credential);
        Ok(())
    }

    pub fn get(
        &self,
        worker_id: &str,
        credential_id: &str,
    ) -> Result<Option<WorkerCredential>, DeploymentError> {
        Ok(self
            .credentials
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?
            .get(&(worker_id.to_owned(), credential_id.to_owned()))
            .cloned())
    }

    pub fn rotate(
        &self,
        worker_id: &str,
        current_credential_id: &str,
        next: WorkerCredential,
    ) -> Result<(), DeploymentError> {
        next.validate()?;
        if next.worker_id != worker_id {
            return Err(DeploymentError::Credential(
                "rotation credential worker_id mismatch".to_owned(),
            ));
        }
        if next.credential_id == current_credential_id {
            return Err(DeploymentError::Credential(
                "rotation must use a new credential_id".to_owned(),
            ));
        }
        let mut credentials = self
            .credentials
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?;
        let current_key = (worker_id.to_owned(), current_credential_id.to_owned());
        let next_key = (next.worker_id.clone(), next.credential_id.clone());
        if credentials.contains_key(&next_key) {
            return Err(DeploymentError::Credential(
                "next credential already exists".to_owned(),
            ));
        }
        let current = credentials.get_mut(&current_key).ok_or_else(|| {
            DeploymentError::Credential("current credential was not found".to_owned())
        })?;
        if current.status != CredentialStatus::Active {
            return Err(DeploymentError::Credential(
                "only an active credential can be rotated".to_owned(),
            ));
        }
        current.status = CredentialStatus::Rotating;
        credentials.insert(next_key, next);
        Ok(())
    }

    pub fn revoke(
        &self,
        worker_id: &str,
        credential_id: &str,
    ) -> Result<WorkerCredential, DeploymentError> {
        let mut credentials = self
            .credentials
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?;
        let credential = credentials
            .get_mut(&(worker_id.to_owned(), credential_id.to_owned()))
            .ok_or_else(|| DeploymentError::Credential("credential was not found".to_owned()))?;
        credential.status = CredentialStatus::Revoked;
        Ok(credential.clone())
    }

    pub fn validate(
        &self,
        worker_id: &str,
        credential_id: &str,
        now_unix_ms: u128,
    ) -> Result<WorkerCredential, DeploymentError> {
        let credential = self
            .get(worker_id, credential_id)?
            .ok_or_else(|| DeploymentError::Credential("credential was not found".to_owned()))?;
        if !credential.is_usable_at(now_unix_ms) {
            return Err(DeploymentError::Credential(
                "credential is expired or revoked".to_owned(),
            ));
        }
        Ok(credential)
    }

    pub fn credentials_for(
        &self,
        worker_id: &str,
    ) -> Result<Vec<WorkerCredential>, DeploymentError> {
        Ok(self
            .credentials
            .lock()
            .map_err(|_| DeploymentError::LockPoisoned)?
            .iter()
            .filter(|((id, _), _)| id == worker_id)
            .map(|(_, credential)| credential.clone())
            .collect())
    }
}

/// Authorize a registration request, then persist credential metadata.
pub struct WorkerRegistrationService {
    authorizer: Arc<dyn WorkerRegistrationAuthorizer>,
    registry: Arc<InMemoryWorkerCredentialRegistry>,
}

impl WorkerRegistrationService {
    pub fn new(
        authorizer: Arc<dyn WorkerRegistrationAuthorizer>,
        registry: Arc<InMemoryWorkerCredentialRegistry>,
    ) -> Self {
        Self {
            authorizer,
            registry,
        }
    }

    pub fn register(
        &self,
        request: WorkerRegistrationRequest,
        credential: WorkerCredential,
    ) -> Result<WorkerCredential, DeploymentError> {
        request.validate()?;
        if request.credential_id != credential.credential_id
            || request.descriptor.worker_id != credential.worker_id
        {
            return Err(DeploymentError::Credential(
                "registration request and credential identity do not match".to_owned(),
            ));
        }
        self.authorizer.authorize(&request)?;
        self.registry.register(credential.clone())?;
        Ok(credential)
    }
}
