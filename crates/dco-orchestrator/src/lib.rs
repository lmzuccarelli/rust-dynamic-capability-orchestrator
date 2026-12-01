#[cfg(feature = "agents")]
mod agent_gateway;
mod dispatch;
#[cfg(feature = "agents")]
pub mod agents {
    pub use dco_agents::*;
}
#[cfg(feature = "agents")]
pub use agent_gateway::OrchestratorAgentGateway;
#[cfg(feature = "jev")]
mod jev;
mod planning;
mod routing;

use std::sync::Arc;

use dco_core::SkillContext;
use dco_runtime::{
    DagScheduler, ExecutionBudget, ExecutionEngine, ExecutionPlan, ExecutionReport, RuntimeError,
};
use serde_json::Value;
use thiserror::Error;

pub use dispatch::{
    ClarificationKind, ClarificationRequest, DispatchError, DispatchOutcome, DispatchRequest,
    DispatchStage, DispatchStageResult, DispatchTrace, DispatchTraceEntry, EscalationReason,
    EscalationRequest, HybridDispatcher,
};
#[cfg(feature = "jev")]
pub use jev::JevCapabilityRouter;
pub use planning::{DeterministicPlanner, Planner, PlanningError, PlanningRequest};
pub use routing::{
    CapabilityAction, CapabilityRoute, CapabilityRouter, DeterministicCapabilityRouter,
    FallbackCapabilityRouter, RouteDecision, RouteRequest, RoutingDecisionSource, RoutingError,
};

#[derive(Debug, Error)]
pub enum OrchestratorError {
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    #[error(transparent)]
    Planning(#[from] PlanningError),
    #[error(transparent)]
    Routing(#[from] RoutingError),
    #[error(transparent)]
    Dispatch(#[from] DispatchError),
    #[cfg(feature = "agents")]
    #[error(transparent)]
    Agent(#[from] dco_agents::AgentError),
    #[cfg(feature = "agents")]
    #[error("no agent supervisor is configured")]
    AgentSupervisorUnavailable,
    #[error("routing worker failed: {0}")]
    RoutingTask(String),
}

/// Result of handing a dispatch outcome to the execution boundary.
#[derive(Debug)]
pub enum DispatchExecution {
    Direct(Value),
    Workflow(ExecutionReport),
    Clarification(ClarificationRequest),
    Escalation(EscalationRequest),
}

/// Application-facing entry point. Routing and planning propose work;
/// the runtime remains responsible for authorization and execution.
pub struct Orchestrator {
    engine: Arc<ExecutionEngine>,
    #[cfg(feature = "agents")]
    agent_supervisor: Option<agents::AgentSupervisor>,
}

impl Orchestrator {
    pub fn new(engine: Arc<ExecutionEngine>) -> Self {
        Self {
            engine,
            #[cfg(feature = "agents")]
            agent_supervisor: None,
        }
    }

    /// Attach an agent supervisor. Agent creation remains unavailable until a
    /// host supplies one, and every creation still passes through the
    /// supervisor's host-owned creation authorizer.
    #[cfg(feature = "agents")]
    pub fn with_agent_supervisor(mut self, supervisor: agents::AgentSupervisor) -> Self {
        let gateway = Arc::new(OrchestratorAgentGateway::new(Arc::clone(&self.engine)));
        self.agent_supervisor = Some(supervisor.with_capability_gateway(gateway));
        self
    }

    /// Create an agent through the orchestrator-controlled lifecycle boundary.
    #[cfg(feature = "agents")]
    pub async fn spawn_agent(
        &self,
        request: agents::AgentSpawnRequest,
        owner: agents::AgentOwnerId,
    ) -> Result<agents::AgentHandle, OrchestratorError> {
        let supervisor = self
            .agent_supervisor
            .as_ref()
            .ok_or(OrchestratorError::AgentSupervisorUnavailable)?;
        Ok(supervisor.spawn(request, owner).await?)
    }

    /// Run one bounded task through an agent handle created by this
    /// orchestrator's supervisor.
    #[cfg(feature = "agents")]
    pub async fn run_agent(
        &self,
        handle: &agents::AgentHandle,
        task: agents::AgentTask,
    ) -> Result<agents::AgentOutcome, OrchestratorError> {
        self.agent_supervisor
            .as_ref()
            .ok_or(OrchestratorError::AgentSupervisorUnavailable)?;
        Ok(handle.run(task).await?)
    }

    /// Explicitly release an agent created through this boundary.
    #[cfg(feature = "agents")]
    pub async fn shutdown_agent(
        &self,
        handle: agents::AgentHandle,
    ) -> Result<agents::AgentStatus, OrchestratorError> {
        self.agent_supervisor
            .as_ref()
            .ok_or(OrchestratorError::AgentSupervisorUnavailable)?;
        Ok(handle.shutdown().await?)
    }

    pub fn discover_capabilities(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<dco_core::SkillManifest>, OrchestratorError> {
        Ok(self.engine.discover_capabilities(query, limit)?)
    }

    pub fn plan(
        &self,
        planner: &dyn Planner,
        request: &PlanningRequest,
    ) -> Result<ExecutionPlan, OrchestratorError> {
        let capabilities = self.engine.discover_capabilities(&request.goal, 64)?;
        Ok(planner.plan(request, &capabilities)?)
    }

    /// Resolve a bounded route/action decision against the current skill
    /// catalog. This does not execute the selected skill or grant access.
    pub fn route(
        &self,
        router: &dyn CapabilityRouter,
        request: &RouteRequest,
    ) -> Result<RouteDecision, OrchestratorError> {
        let capabilities = self.engine.capability_catalog()?;
        Ok(router.route(request, &capabilities)?)
    }

    /// Resolve a route using a blocking router on Tokio's blocking pool.
    ///
    /// Prefer this method for Jev-backed routers. Deterministic routers can
    /// continue to use `route` directly when synchronous routing is desired.
    pub async fn route_async(
        &self,
        router: Arc<dyn CapabilityRouter>,
        request: RouteRequest,
    ) -> Result<RouteDecision, OrchestratorError> {
        let capabilities = self.engine.capability_catalog()?;
        tokio::task::spawn_blocking(move || router.route(&request, &capabilities))
            .await
            .map_err(|error| OrchestratorError::RoutingTask(error.to_string()))?
            .map_err(OrchestratorError::from)
    }

    /// Select the least expensive suitable execution path using the current
    /// registered capability catalog. Use `dispatch_async` when the configured
    /// router may perform blocking I/O.
    pub fn dispatch(
        &self,
        dispatcher: &HybridDispatcher,
        request: &DispatchRequest,
    ) -> Result<DispatchOutcome, OrchestratorError> {
        let capabilities = self.engine.capability_catalog()?;
        Ok(dispatcher.dispatch(request, &capabilities)?)
    }

    /// Dispatch on Tokio's blocking pool. Recommended when the router uses
    /// the blocking Jev client or another synchronous network adapter.
    pub async fn dispatch_async(
        &self,
        dispatcher: Arc<HybridDispatcher>,
        request: DispatchRequest,
    ) -> Result<DispatchOutcome, OrchestratorError> {
        let capabilities = self.engine.capability_catalog()?;
        tokio::task::spawn_blocking(move || dispatcher.dispatch(&request, &capabilities))
            .await
            .map_err(|error| OrchestratorError::RoutingTask(error.to_string()))?
            .map_err(OrchestratorError::from)
    }

    /// Execute only executable dispatch outcomes. Clarification and
    /// escalation outcomes are returned unchanged and never start skill work.
    pub async fn execute_dispatch(
        &self,
        outcome: DispatchOutcome,
        context: SkillContext,
    ) -> Result<DispatchExecution, OrchestratorError> {
        match outcome {
            DispatchOutcome::Direct(decision) => {
                let value = self.execute_route(decision, context).await?;
                Ok(DispatchExecution::Direct(value))
            }
            DispatchOutcome::Workflow(plan) => {
                let report = self.execute_plan(plan, context).await?;
                Ok(DispatchExecution::Workflow(report))
            }
            DispatchOutcome::Clarification(request) => {
                Ok(DispatchExecution::Clarification(request))
            }
            DispatchOutcome::Escalation(request) => Ok(DispatchExecution::Escalation(request)),
        }
    }

    /// Execute a DAG with explicit host-controlled resource and time limits.
    pub async fn execute_plan_with_budget(
        &self,
        plan: ExecutionPlan,
        context: SkillContext,
        budget: ExecutionBudget,
    ) -> Result<ExecutionReport, OrchestratorError> {
        let scheduler = DagScheduler::new(Arc::clone(&self.engine));
        Ok(scheduler.execute_with_budget(plan, context, budget).await?)
    }

    /// Execute a validated DAG of skill invocations.
    pub async fn execute_plan(
        &self,
        plan: ExecutionPlan,
        context: SkillContext,
    ) -> Result<ExecutionReport, OrchestratorError> {
        let scheduler = DagScheduler::new(Arc::clone(&self.engine));
        Ok(scheduler.execute(plan, context).await?)
    }

    /// Execute a routed decision. The runtime performs normal policy
    /// authorization; the route decision itself carries no authority.
    pub async fn execute_route(
        &self,
        decision: RouteDecision,
        context: SkillContext,
    ) -> Result<Value, OrchestratorError> {
        Ok(self
            .engine
            .execute(&decision.skill_id, context, decision.parameters)
            .await?)
    }

    pub async fn invoke_skill(
        &self,
        skill_id: &str,
        context: SkillContext,
        input: Value,
    ) -> Result<Value, OrchestratorError> {
        Ok(self.engine.execute(skill_id, context, input).await?)
    }
}
