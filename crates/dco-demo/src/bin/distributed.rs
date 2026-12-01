use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use dco_core::SkillContext;
use dco_history::{InMemoryExecutionLeaseStore, InMemoryWorkerDirectory};
use dco_registry::SkillRegistry;
use dco_runtime::{
    DistributedExecutor, ExecutionEngine, RemoteCancellationStatus, RemoteExecutionCancelRequest,
    RemoteExecutionCancelResponse, RemoteExecutionOutcome, RemoteExecutionRequest,
    RemoteExecutionResponse, RemoteExecutionState, RemoteExecutionStatusRequest,
    RemoteExecutionStatusResponse, WorkerDescriptor, WorkerDirectory, WorkerSkill, WorkerTransport,
    WorkerTransportError, WORKER_PROTOCOL_VERSION,
};
use dco_security::{CapabilityGrant, IdentityPolicy};
use dco_skills::UppercaseSkill;
use serde_json::json;

struct InProcessTransport {
    engine: Arc<ExecutionEngine>,
}

#[async_trait]
impl WorkerTransport for InProcessTransport {
    async fn execute(
        &self,
        worker_id: &str,
        request: RemoteExecutionRequest,
    ) -> Result<RemoteExecutionResponse, WorkerTransportError> {
        let mut context = SkillContext::new(&request.task_id, &request.execution_id, Vec::new());
        if let Some(key) = &request.idempotency_key {
            context = context.with_idempotency_key(key);
        }
        let outcome = match self
            .engine
            .execute(&request.skill_id, context, request.input)
            .await
        {
            Ok(output) => RemoteExecutionOutcome::Succeeded { output },
            Err(error) => RemoteExecutionOutcome::Failed {
                code: "skill_error".to_owned(),
                message: error.to_string(),
            },
        };
        Ok(RemoteExecutionResponse {
            protocol_version: WORKER_PROTOCOL_VERSION,
            worker_id: worker_id.to_owned(),
            execution_id: request.execution_id,
            fencing_token: request.fencing_token,
            outcome,
        })
    }

    async fn query_status(
        &self,
        worker_id: &str,
        request: RemoteExecutionStatusRequest,
    ) -> Result<RemoteExecutionStatusResponse, WorkerTransportError> {
        Ok(RemoteExecutionStatusResponse {
            protocol_version: WORKER_PROTOCOL_VERSION,
            worker_id: worker_id.to_owned(),
            execution_id: request.execution_id,
            lease_resource_id: request.lease_resource_id,
            fencing_token: request.fencing_token,
            state: RemoteExecutionState::NotFound,
        })
    }

    async fn cancel(
        &self,
        worker_id: &str,
        request: RemoteExecutionCancelRequest,
    ) -> Result<RemoteExecutionCancelResponse, WorkerTransportError> {
        Ok(RemoteExecutionCancelResponse {
            protocol_version: WORKER_PROTOCOL_VERSION,
            worker_id: worker_id.to_owned(),
            execution_id: request.execution_id,
            fencing_token: request.fencing_token,
            status: RemoteCancellationStatus::NotFound,
        })
    }
}

fn now_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .without_time()
        .init();

    let registry = Arc::new(SkillRegistry::new());
    registry.register(Arc::new(UppercaseSkill))?;
    let policy = Arc::new(IdentityPolicy::new(std::iter::empty::<(
        String,
        CapabilityGrant,
    )>()));
    let engine = Arc::new(ExecutionEngine::new(registry, policy));

    let directory = InMemoryWorkerDirectory::default();
    directory.upsert(WorkerDescriptor::new(
        "worker-local",
        vec![WorkerSkill::new("text.uppercase", "0.1.0")],
        2,
        now_unix_ms(),
    ))?;
    let leases = InMemoryExecutionLeaseStore::default();
    let transport = InProcessTransport {
        engine: Arc::clone(&engine),
    };
    let executor = DistributedExecutor::new(
        "coordinator-demo",
        &directory,
        &leases,
        &transport,
        Duration::from_secs(5),
    );

    let request = RemoteExecutionRequest::new(
        "task-distributed",
        "execution-distributed",
        "node-1",
        "text.uppercase",
        "0.1.0",
        json!({ "text": "distributed execution" }),
    )
    .with_idempotency_key("distributed-demo");

    let response = executor
        .dispatch(request, now_unix_ms(), Duration::from_secs(5))
        .await?;
    match response.outcome {
        RemoteExecutionOutcome::Succeeded { output } => {
            println!("Distributed execution result: {output}");
        }
        RemoteExecutionOutcome::Failed { code, message } => {
            println!("Distributed execution failed: {code}: {message}");
        }
    }
    Ok(())
}
