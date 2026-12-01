use std::time::Duration;

use dco_core::SkillContext;
use serde_json::Value;
use thiserror::Error;

use crate::{
    DistributedExecutionError, DistributedExecutor, ExecutionEngine, RemoteExecutionObserver,
    RemoteExecutionOutcome, RemoteExecutionRequest, RuntimeError,
};

/// Controls whether a skill invocation is performed locally or sent to a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionPlacementPolicy {
    /// Never send the invocation to a remote worker.
    LocalOnly,
    /// Never execute locally; a compatible remote worker is required.
    RemoteOnly,
    /// Prefer local execution. Fall back only if the local skill is absent or
    /// its registered version does not match the requested version.
    PreferLocal,
    /// Prefer remote execution. Fall back locally only when no eligible worker
    /// exists, before any remote invocation has been dispatched.
    PreferRemote,
}

/// Where an invocation actually ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionLocation {
    Local,
    Remote {
        worker_id: String,
        fencing_token: u64,
    },
}

/// Input to the placement-aware execution boundary.
#[derive(Debug, Clone)]
pub struct ExecutionPlacementRequest {
    pub skill_id: String,
    pub skill_version: String,
    pub node_id: String,
    pub context: SkillContext,
    pub input: Value,
    pub now_unix_ms: u128,
    pub lease_ttl: Duration,
    pub deadline_unix_ms: Option<u128>,
}

impl ExecutionPlacementRequest {
    pub fn new(
        skill_id: impl Into<String>,
        skill_version: impl Into<String>,
        node_id: impl Into<String>,
        context: SkillContext,
        input: Value,
        now_unix_ms: u128,
        lease_ttl: Duration,
    ) -> Self {
        Self {
            skill_id: skill_id.into(),
            skill_version: skill_version.into(),
            node_id: node_id.into(),
            context,
            input,
            now_unix_ms,
            lease_ttl,
            deadline_unix_ms: None,
        }
    }

    pub fn with_deadline(mut self, deadline_unix_ms: u128) -> Self {
        self.deadline_unix_ms = Some(deadline_unix_ms);
        self
    }
}

/// Result of one placement-aware invocation.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionPlacementResult {
    pub output: Value,
    pub location: ExecutionLocation,
}

#[derive(Debug, Error)]
pub enum ExecutionDispatchError {
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    #[error(transparent)]
    Distributed(#[from] DistributedExecutionError),
    #[error("remote execution was selected but no distributed executor is configured")]
    RemoteUnavailable,
    #[error(
        "local skill '{skill_id}' version mismatch: requested '{requested}', available '{available}'"
    )]
    LocalSkillVersionMismatch {
        skill_id: String,
        requested: String,
        available: String,
    },
    #[error("execution was cancelled before placement or dispatch")]
    ExecutionCancelled,
}

/// A single invocation boundary that can choose local or remote execution.
///
/// Fallback is intentionally narrow. It occurs only when the preferred
/// location is known not to have started the skill. Transport failures,
/// authorization failures, lease conflicts and remote skill failures are
/// surfaced without local replay because the remote outcome may be uncertain.
pub struct ExecutionDispatcher<'a> {
    local: &'a ExecutionEngine,
    remote: Option<&'a DistributedExecutor<'a>>,
    policy: ExecutionPlacementPolicy,
}

impl<'a> ExecutionDispatcher<'a> {
    pub fn new(
        local: &'a ExecutionEngine,
        remote: Option<&'a DistributedExecutor<'a>>,
        policy: ExecutionPlacementPolicy,
    ) -> Self {
        Self {
            local,
            remote,
            policy,
        }
    }

    pub fn policy(&self) -> ExecutionPlacementPolicy {
        self.policy
    }

    /// Return the coordinator's current policy generation when versioned.
    pub fn policy_version(&self) -> Option<u64> {
        self.local.policy_version()
    }

    /// Resolve the coordinator's registered skill version for a planned node.
    /// Worker selection will require this exact version on the remote worker.
    pub fn skill_version(&self, skill_id: &str) -> Result<String, ExecutionDispatchError> {
        Ok(self.local.skill_manifest(skill_id)?.version)
    }

    pub async fn execute(
        &self,
        request: ExecutionPlacementRequest,
    ) -> Result<ExecutionPlacementResult, ExecutionDispatchError> {
        self.execute_with_observer(request, None).await
    }

    /// Execute with a callback for persisting the remote lease identity before
    /// the worker is invoked. Local execution does not call the observer.
    pub async fn execute_with_observer(
        &self,
        request: ExecutionPlacementRequest,
        observer: Option<&dyn RemoteExecutionObserver>,
    ) -> Result<ExecutionPlacementResult, ExecutionDispatchError> {
        if request.context.is_cancelled() {
            return Err(ExecutionDispatchError::ExecutionCancelled);
        }

        match self.policy {
            ExecutionPlacementPolicy::LocalOnly => self.execute_local(request).await,
            ExecutionPlacementPolicy::RemoteOnly => self.execute_remote(request, observer).await,
            ExecutionPlacementPolicy::PreferLocal => {
                match self.execute_local(request.clone()).await {
                    Ok(result) => Ok(result),
                    Err(ExecutionDispatchError::Runtime(RuntimeError::SkillNotFound(_)))
                    | Err(ExecutionDispatchError::LocalSkillVersionMismatch { .. }) => {
                        self.execute_remote(request, observer).await
                    }
                    Err(error) => Err(error),
                }
            }
            ExecutionPlacementPolicy::PreferRemote => {
                match self.execute_remote(request.clone(), observer).await {
                    Ok(result) => Ok(result),
                    Err(ExecutionDispatchError::RemoteUnavailable)
                    | Err(ExecutionDispatchError::Distributed(
                        DistributedExecutionError::NoEligibleWorker { .. },
                    )) => self.execute_local(request).await,
                    Err(error) => Err(error),
                }
            }
        }
    }

    async fn execute_local(
        &self,
        request: ExecutionPlacementRequest,
    ) -> Result<ExecutionPlacementResult, ExecutionDispatchError> {
        if request.context.is_cancelled() {
            return Err(ExecutionDispatchError::ExecutionCancelled);
        }
        let manifest = self.local.skill_manifest(&request.skill_id)?;
        if manifest.version != request.skill_version {
            return Err(ExecutionDispatchError::LocalSkillVersionMismatch {
                skill_id: request.skill_id,
                requested: request.skill_version,
                available: manifest.version,
            });
        }

        let output = self
            .local
            .execute(&manifest.id, request.context, request.input)
            .await?;
        Ok(ExecutionPlacementResult {
            output,
            location: ExecutionLocation::Local,
        })
    }

    async fn execute_remote(
        &self,
        request: ExecutionPlacementRequest,
        observer: Option<&dyn RemoteExecutionObserver>,
    ) -> Result<ExecutionPlacementResult, ExecutionDispatchError> {
        if request.context.is_cancelled() {
            return Err(ExecutionDispatchError::ExecutionCancelled);
        }
        let remote = self
            .remote
            .ok_or(ExecutionDispatchError::RemoteUnavailable)?;

        let mut remote_request = RemoteExecutionRequest::new(
            request.context.task_id.to_owned(),
            request.context.execution_id.to_owned(),
            request.node_id,
            request.skill_id,
            request.skill_version,
            request.input,
        );
        if let Some(key) = request.context.idempotency_key.to_owned() {
            remote_request = remote_request.with_idempotency_key(key);
        }
        if let Some(deadline) = request.deadline_unix_ms {
            remote_request = remote_request.with_deadline(deadline);
        }

        // Granted permissions are deliberately not copied into the wire request.
        // The transport must authenticate the caller out-of-band, and the worker
        // must authorize using its own trusted identity/policy context.
        let response = remote
            .dispatch_with_cancellation_observed(
                remote_request,
                request.now_unix_ms,
                request.lease_ttl,
                request.context.cancellation_token(),
                observer,
            )
            .await?;

        let output = match response.outcome {
            RemoteExecutionOutcome::Succeeded { output } => output,
            RemoteExecutionOutcome::Failed { code, message } => {
                // DistributedExecutor normally converts this into an error;
                // retain a defensive branch if that contract changes.
                return Err(ExecutionDispatchError::Distributed(
                    DistributedExecutionError::RemoteSkillFailed { code, message },
                ));
            }
        };

        Ok(ExecutionPlacementResult {
            output,
            location: ExecutionLocation::Remote {
                worker_id: response.worker_id,
                fencing_token: response.fencing_token,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use dco_core::{ExecutionMode, Skill, SkillError, SkillManifest};
    use dco_registry::SkillRegistry;
    use dco_security::AllowListPolicy;
    use serde_json::json;
    use std::sync::Arc;

    struct EchoSkill;

    #[async_trait]
    impl Skill for EchoSkill {
        fn manifest(&self) -> SkillManifest {
            SkillManifest::new(
                "test.echo",
                "Returns the supplied JSON value.",
                "1.2.3",
                ExecutionMode::Deterministic,
                Vec::new(),
            )
        }

        async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
            Ok(input)
        }
    }

    fn local_engine() -> ExecutionEngine {
        let registry = Arc::new(SkillRegistry::new());
        registry.register(Arc::new(EchoSkill)).unwrap();
        let policy = Arc::new(AllowListPolicy::new(Vec::<String>::new()));
        ExecutionEngine::new(registry, policy)
    }

    fn request() -> ExecutionPlacementRequest {
        ExecutionPlacementRequest::new(
            "test.echo",
            "1.2.3",
            "node-1",
            SkillContext::new("task-1", "execution-1", Vec::new())
                .with_idempotency_key("operation-1"),
            json!({"message":"hello"}),
            1_000,
            Duration::from_secs(5),
        )
        .with_deadline(6_000)
    }

    #[tokio::test]
    async fn local_only_executes_exact_registered_version() {
        let local = local_engine();
        let dispatcher =
            ExecutionDispatcher::new(&local, None, ExecutionPlacementPolicy::LocalOnly);

        let result = dispatcher.execute(request()).await.unwrap();

        assert_eq!(result.output, json!({"message":"hello"}));
        assert_eq!(result.location, ExecutionLocation::Local);
    }

    #[tokio::test]
    async fn local_only_rejects_a_version_mismatch_before_execution() {
        let local = local_engine();
        let dispatcher =
            ExecutionDispatcher::new(&local, None, ExecutionPlacementPolicy::LocalOnly);
        let mut request = request();
        request.skill_version = "9.9.9".into();

        let result = dispatcher.execute(request).await;

        assert!(matches!(
            result,
            Err(ExecutionDispatchError::LocalSkillVersionMismatch { .. })
        ));
    }

    #[tokio::test]
    async fn remote_preference_falls_back_only_when_no_worker_is_eligible() {
        use crate::{
            DistributedExecutor, ExecutionLease, ExecutionLeaseStore, LeaseAcquireOutcome,
            ReliabilityStoreError, WorkerDescriptor, WorkerDirectory, WorkerDirectoryError,
            WorkerTransport, WorkerTransportError,
        };

        struct EmptyDirectory;
        impl WorkerDirectory for EmptyDirectory {
            fn upsert(&self, _worker: WorkerDescriptor) -> Result<(), WorkerDirectoryError> {
                Ok(())
            }
            fn remove(&self, _worker_id: &str) -> Result<bool, WorkerDirectoryError> {
                Ok(false)
            }
            fn list_workers(&self) -> Result<Vec<WorkerDescriptor>, WorkerDirectoryError> {
                Ok(Vec::new())
            }
        }

        #[derive(Default)]
        struct LeaseStore;
        impl ExecutionLeaseStore for LeaseStore {
            fn acquire(
                &self,
                _resource_id: &str,
                _owner_id: &str,
                _now: u128,
                _ttl: Duration,
            ) -> Result<LeaseAcquireOutcome, ReliabilityStoreError> {
                unreachable!("no worker is eligible, so no lease is acquired")
            }
            fn renew(
                &self,
                _lease: &ExecutionLease,
                _now: u128,
                _ttl: Duration,
            ) -> Result<Option<ExecutionLease>, ReliabilityStoreError> {
                Ok(None)
            }
            fn release(&self, _lease: &ExecutionLease) -> Result<bool, ReliabilityStoreError> {
                Ok(false)
            }
        }

        struct NeverTransport;
        #[async_trait]
        impl WorkerTransport for NeverTransport {
            async fn execute(
                &self,
                _worker_id: &str,
                _request: RemoteExecutionRequest,
            ) -> Result<crate::RemoteExecutionResponse, WorkerTransportError> {
                unreachable!("no worker is eligible, so transport is not called")
            }
        }

        let local = local_engine();
        let directory = EmptyDirectory;
        let leases = LeaseStore;
        let transport = NeverTransport;
        let remote = DistributedExecutor::new(
            "coordinator-1",
            &directory,
            &leases,
            &transport,
            Duration::from_secs(30),
        );
        let dispatcher = ExecutionDispatcher::new(
            &local,
            Some(&remote),
            ExecutionPlacementPolicy::PreferRemote,
        );

        let result = dispatcher.execute(request()).await.unwrap();

        assert_eq!(result.location, ExecutionLocation::Local);
        assert_eq!(result.output, json!({"message":"hello"}));
    }

    #[tokio::test]
    async fn prefer_remote_falls_back_when_no_remote_executor_is_configured() {
        let local = local_engine();
        let dispatcher =
            ExecutionDispatcher::new(&local, None, ExecutionPlacementPolicy::PreferRemote);

        let result = dispatcher.execute(request()).await.unwrap();

        assert_eq!(result.location, ExecutionLocation::Local);
        assert_eq!(result.output, json!({"message":"hello"}));
    }

    #[tokio::test]
    async fn remote_only_requires_a_remote_executor() {
        let local = local_engine();
        let dispatcher =
            ExecutionDispatcher::new(&local, None, ExecutionPlacementPolicy::RemoteOnly);

        assert!(matches!(
            dispatcher.execute(request()).await,
            Err(ExecutionDispatchError::RemoteUnavailable)
        ));
    }

    #[tokio::test]
    async fn pre_cancelled_request_is_not_dispatched() {
        let local = local_engine();
        let request = request();
        request.context.cancellation_token().cancel();
        let dispatcher =
            ExecutionDispatcher::new(&local, None, ExecutionPlacementPolicy::RemoteOnly);

        assert!(matches!(
            dispatcher.execute(request).await,
            Err(ExecutionDispatchError::ExecutionCancelled)
        ));
    }
}
