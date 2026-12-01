//! Deployment configuration, worker registration and graceful drain contracts.

mod config;
mod drain;
mod worker;

pub use config::{
    ConfigError, CoordinationConfig, DeploymentConfig, ModelConfig, ObservabilityConfig,
    RuntimeRole, SandboxConfig, SecretRef, ShutdownConfig, StorageConfig, WorkerConfig,
    WorkerSkillConfig, CURRENT_CONFIG_VERSION,
};
pub use drain::{DrainController, DrainGuard, DrainPhase, DrainPlan};
pub use worker::{
    CredentialAction, CredentialRotationPolicy, CredentialStatus, InMemoryWorkerCredentialRegistry,
    WorkerCredential, WorkerRegistrationAuthorizer, WorkerRegistrationRequest,
    WorkerRegistrationService,
};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum DeploymentError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("worker deployment error: {0}")]
    Worker(String),
    #[error("worker credential error: {0}")]
    Credential(String),
    #[error("drain error: {0}")]
    Drain(String),
    #[error("deployment lock was poisoned")]
    LockPoisoned,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use dco_runtime::{WorkerDescriptor, WorkerSkill};
    use serde_json::json;

    fn coordinator_json() -> serde_json::Value {
        serde_json::from_str(include_str!("../../../deploy/coordinator.json")).unwrap()
    }

    fn worker_descriptor() -> WorkerDescriptor {
        WorkerDescriptor::new(
            "worker-1",
            vec![WorkerSkill::new("text.uppercase", "0.1.0")],
            2,
            1_000,
        )
    }

    struct AllowWorker;

    impl WorkerRegistrationAuthorizer for AllowWorker {
        fn authorize(&self, _request: &WorkerRegistrationRequest) -> Result<(), DeploymentError> {
            Ok(())
        }
    }

    #[test]
    fn reference_deployment_configs_validate() {
        let coordinator =
            DeploymentConfig::from_json(include_str!("../../../deploy/coordinator.json")).unwrap();
        assert_eq!(coordinator.role, RuntimeRole::Coordinator);
        assert!(coordinator.worker.is_none());

        let worker =
            DeploymentConfig::from_json(include_str!("../../../deploy/worker.json")).unwrap();
        assert_eq!(worker.role, RuntimeRole::Worker);
        assert_eq!(
            worker.worker.as_ref().unwrap().worker_id.as_str(),
            "worker-1"
        );
    }

    #[test]
    fn config_rejects_versions_and_role_mismatches() {
        let mut value = coordinator_json();
        value["config_version"] = json!(99);
        let error =
            DeploymentConfig::from_json(&serde_json::to_string(&value).unwrap()).unwrap_err();
        assert!(matches!(
            error,
            ConfigError::UnsupportedVersion {
                found: 99,
                supported: CURRENT_CONFIG_VERSION
            }
        ));

        let mut value = coordinator_json();
        value["role"] = json!("worker");
        value.as_object_mut().unwrap().remove("worker");
        let error =
            DeploymentConfig::from_json(&serde_json::to_string(&value).unwrap()).unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)));

        let worker: serde_json::Value =
            serde_json::from_str(include_str!("../../../deploy/worker.json")).unwrap();
        let mut value = worker;
        value["role"] = json!("coordinator");
        let error =
            DeploymentConfig::from_json(&serde_json::to_string(&value).unwrap()).unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)));
    }

    #[test]
    fn credential_policy_keeps_rotates_and_expires() {
        let credential = WorkerCredential::new("worker-1", "cred-1", 1_000, 2_000).unwrap();
        let policy = CredentialRotationPolicy::new(500).unwrap();
        assert_eq!(policy.evaluate(&credential, 1_000), CredentialAction::Keep);
        assert_eq!(
            policy.evaluate(&credential, 1_600),
            CredentialAction::Rotate
        );
        assert_eq!(
            policy.evaluate(&credential, 2_000),
            CredentialAction::Expire
        );

        let mut revoked = credential;
        revoked.status = CredentialStatus::Revoked;
        assert_eq!(policy.evaluate(&revoked, 1_100), CredentialAction::Expire);
    }

    #[test]
    fn credential_registry_rotates_and_revokes() {
        let registry = InMemoryWorkerCredentialRegistry::new();
        let first = WorkerCredential::new("worker-1", "cred-1", 1_000, 2_000).unwrap();
        registry.register(first).unwrap();
        assert!(registry.validate("worker-1", "cred-1", 1_500).is_ok());

        let second = WorkerCredential::new("worker-1", "cred-2", 1_500, 2_500).unwrap();
        registry.rotate("worker-1", "cred-1", second).unwrap();
        assert_eq!(
            registry.get("worker-1", "cred-1").unwrap().unwrap().status,
            CredentialStatus::Rotating
        );
        assert!(registry.validate("worker-1", "cred-1", 1_600).is_ok());
        assert!(registry.validate("worker-1", "cred-2", 2_600).is_err());

        registry.revoke("worker-1", "cred-2").unwrap();
        assert!(registry.validate("worker-1", "cred-2", 1_700).is_err());
        assert_eq!(registry.credentials_for("worker-1").unwrap().len(), 2);
    }

    #[test]
    fn worker_registration_requires_matching_identity_and_authorization() {
        let registry = Arc::new(InMemoryWorkerCredentialRegistry::new());
        let service = WorkerRegistrationService::new(Arc::new(AllowWorker), registry);
        let request = WorkerRegistrationRequest::new(worker_descriptor(), "cred-1").unwrap();
        let credential = WorkerCredential::new("worker-1", "cred-1", 1_000, 2_000).unwrap();
        assert!(service.register(request, credential).is_ok());

        let request = WorkerRegistrationRequest::new(worker_descriptor(), "cred-2").unwrap();
        let mismatched = WorkerCredential::new("worker-2", "cred-2", 1_000, 2_000).unwrap();
        assert!(service.register(request, mismatched).is_err());
    }

    #[test]
    fn drain_rejects_new_work_and_waits_for_active_work() {
        let controller = DrainController::new(
            DrainPlan::new(Duration::from_millis(100), Duration::from_millis(50)).unwrap(),
        );
        let guard = controller.try_begin_work().unwrap();
        controller.begin_drain().unwrap();
        assert!(controller.try_begin_work().is_err());
        assert!(!controller.try_stop(Instant::now()).unwrap());
        drop(guard);
        assert!(controller.try_stop(Instant::now()).unwrap());
        assert_eq!(controller.phase().unwrap(), DrainPhase::Stopped);
    }

    #[test]
    fn drain_forces_stop_after_grace_period() {
        let plan = DrainPlan::new(Duration::from_millis(10), Duration::from_millis(10)).unwrap();
        let controller = DrainController::new(plan);
        let _guard = controller.try_begin_work().unwrap();
        controller.begin_drain().unwrap();
        assert!(!controller.try_stop(Instant::now()).unwrap());
        let forced =
            Instant::now() + plan.drain_timeout + plan.grace_period + Duration::from_millis(1);
        assert!(controller.try_stop(forced).unwrap());
        assert_eq!(controller.phase().unwrap(), DrainPhase::Stopped);
    }
}
