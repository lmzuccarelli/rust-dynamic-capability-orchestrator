use std::fmt;
use std::io::IsTerminal;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dco_core::SkillContext;
use dco_orchestrator::agents::{
    Agent, AgentBudget, AgentContext, AgentCreationAuthorizer, AgentDelegationAuthorizer,
    AgentDelegationRequest, AgentDescriptor, AgentError, AgentFactory, AgentId,
    AgentLifecycleStore, AgentOutcome, AgentOwnerId, AgentSpawnRequest, AgentSupervisor, AgentTask,
    JsonlAgentLifecycleStore,
};
use dco_orchestrator::{
    CapabilityAction, CapabilityRoute, DeterministicCapabilityRouter, DeterministicPlanner,
    Orchestrator, PlanningRequest, RouteRequest,
};
use dco_registry::SkillRegistry;
use dco_runtime::{ExecutionEngine, ExecutionNode, ExecutionPlan};
use dco_security::{CapabilityGrant, IdentityPolicy};
use dco_skills::{ProtectedEchoSkill, TextAnalysisSummarySkill, UppercaseSkill, WordCountSkill};
use serde_json::json;
use tracing::{info, Event, Subscriber};
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::registry::LookupSpan;

struct CustomFormat;

impl<S, N> FormatEvent<S, N> for CustomFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        use colored::Colorize;

        let ts = chrono::Local::now()
            .format("%Y-%m-%d %H:%M:%S%.3f")
            .to_string();
        let level = match *event.metadata().level() {
            tracing::Level::ERROR => format!("[ ERROR {ts} ]").bright_red().bold(),
            tracing::Level::WARN => format!("[ WARN  {ts} ]").bright_yellow().bold(),
            tracing::Level::INFO => format!("[ INFO  {ts} ]").bright_blue().bold(),
            tracing::Level::DEBUG => format!("[ DEBUG {ts} ]").bright_green().bold(),
            tracing::Level::TRACE => format!("[ TRACE {ts} ]").bright_cyan().bold(),
        };

        write!(writer, "{level} : ")?;
        ctx.field_format().format_fields(writer.by_ref(), event)?;
        writeln!(writer)
    }
}

struct DemoAgent {
    descriptor: AgentDescriptor,
}

impl DemoAgent {
    fn new(id: AgentId) -> Self {
        Self {
            descriptor: AgentDescriptor::new(
                id,
                "demo",
                "Demo agent",
                "Deterministic Phase 5.1 lifecycle demonstration",
            ),
        }
    }
}

#[async_trait]
impl Agent for DemoAgent {
    fn descriptor(&self) -> AgentDescriptor {
        self.descriptor.clone()
    }

    async fn initialize(&self, context: &AgentContext) -> Result<(), AgentError> {
        info!(
            "Agent initialized: agent={} execution={}",
            context.agent_id(),
            context.execution_id()
        );
        Ok(())
    }

    async fn run(
        &self,
        context: AgentContext,
        task: AgentTask,
    ) -> Result<AgentOutcome, AgentError> {
        info!("Agent budget: {:?}", context.budget());
        let discovered = context.discover_skills("uppercase", 3).await?;
        info!(
            "Agent capability discovery: {:?}",
            discovered
                .iter()
                .map(|manifest| &manifest.id)
                .collect::<Vec<_>>()
        );
        info!(
            "Agent running: agent={} task={} goal={}",
            context.agent_id(),
            context.task_id(),
            task.goal
        );
        let output = context
            .invoke_skill("text.uppercase", task.input.clone())
            .await?;
        let delegated = context
            .delegate(AgentDelegationRequest::new(
                "child",
                "demonstrate bounded delegation",
                AgentTask::new(
                    "demo-child-task",
                    "child work",
                    json!({ "text": "delegated work" }),
                )?,
                AgentBudget::new()
                    .with_wall_clock(Duration::from_secs(5))
                    .with_max_delegation_depth(1),
            )?)
            .await?;
        Ok(AgentOutcome::new(json!({
            "skill_output": output,
            "task_id": task.task_id,
            "child_agent_id": delegated.child_agent_id.to_string(),
            "child_output": delegated.outcome.output,
        })))
    }

    async fn stop(&self, context: &AgentContext) -> Result<(), AgentError> {
        info!(
            "Agent stopped: agent={} execution={}",
            context.agent_id(),
            context.execution_id()
        );
        Ok(())
    }
}

struct DemoChildAgent {
    descriptor: AgentDescriptor,
}

impl DemoChildAgent {
    fn new(id: AgentId) -> Self {
        Self {
            descriptor: AgentDescriptor::new(
                id,
                "child",
                "Demo child agent",
                "Returns structured output for a delegated task",
            ),
        }
    }
}

#[async_trait]
impl Agent for DemoChildAgent {
    fn descriptor(&self) -> AgentDescriptor {
        self.descriptor.clone()
    }

    async fn run(
        &self,
        context: AgentContext,
        task: AgentTask,
    ) -> Result<AgentOutcome, AgentError> {
        println!();
        info!(
            "Child agent running: agent={} parent={:?} depth={}",
            context.agent_id(),
            context.parent_agent_id(),
            context.delegation_depth()
        );
        Ok(AgentOutcome::new(json!({
            "input": task.input,
            "parent_agent_id": context.parent_agent_id().map(|id| id.to_string()),
            "delegation_depth": context.delegation_depth(),
        })))
    }
}

struct DemoAgentFactory;

impl AgentFactory for DemoAgentFactory {
    fn create(&self, request: &AgentSpawnRequest) -> Result<Arc<dyn Agent>, AgentError> {
        match request.kind.as_str() {
            "demo" => Ok(Arc::new(DemoAgent::new(request.id.clone()))),
            "child" => Ok(Arc::new(DemoChildAgent::new(request.id.clone()))),
            _ => Err(AgentError::CreationDenied(
                "the demo factory only creates demo and child agents".to_owned(),
            )),
        }
    }
}

struct DemoAgentAuthorizer;

impl AgentCreationAuthorizer for DemoAgentAuthorizer {
    fn authorize(
        &self,
        request: &AgentSpawnRequest,
        owner: &AgentOwnerId,
    ) -> Result<(), AgentError> {
        if request.principal_id == "demo-host" && owner.as_str() == "demo-host" {
            Ok(())
        } else {
            Err(AgentError::CreationDenied(
                "agent creation requires the demo host principal".to_owned(),
            ))
        }
    }
}

struct DemoDelegationAuthorizer;

impl AgentDelegationAuthorizer for DemoDelegationAuthorizer {
    fn authorize(
        &self,
        _parent: &AgentContext,
        _request: &AgentDelegationRequest,
    ) -> Result<AgentBudget, AgentError> {
        Ok(AgentBudget::new()
            .with_wall_clock(Duration::from_secs(5))
            .with_max_delegation_depth(1))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Setup logging: a single tracing pipeline with the custom colored format.
    tracing_subscriber::fmt()
        .with_ansi(std::io::stdout().is_terminal())
        .event_format(CustomFormat)
        .with_env_filter("debug")
        .init();

    let registry = Arc::new(SkillRegistry::new());
    registry.register(Arc::new(UppercaseSkill))?;
    registry.register(Arc::new(WordCountSkill))?;
    registry.register(Arc::new(ProtectedEchoSkill))?;
    registry.register(Arc::new(TextAnalysisSummarySkill))?;

    let policy = Arc::new(IdentityPolicy::new([(
        "demo-host",
        CapabilityGrant::new("demo:protected")
            .for_skill("demo.protected_echo")
            .for_tenant("demo-tenant")
            .requiring_resource_attribute("environment", "demo"),
    )]));
    let engine = Arc::new(ExecutionEngine::new(registry.clone(), policy));
    let lifecycle_path = std::env::temp_dir().join(format!(
        "dco-demo-agent-lifecycle-{}.jsonl",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&lifecycle_path);
    let lifecycle_store = Arc::new(JsonlAgentLifecycleStore::open(&lifecycle_path)?);
    let agent_supervisor =
        AgentSupervisor::new(Arc::new(DemoAgentFactory), Arc::new(DemoAgentAuthorizer), 2)?
            .with_delegation_authorizer(Arc::new(DemoDelegationAuthorizer))
            .with_lifecycle_store(lifecycle_store);
    let orchestrator = Orchestrator::new(engine).with_agent_supervisor(agent_supervisor);

    println!();
    info!("Registered skills: {:?}", registry.list()?);

    println!();
    // Phase 2.0: discover capabilities and ask a provider-neutral planner
    // to produce a plan from the user's goal.
    let discovered = orchestrator.discover_capabilities("uppercase count words", 10)?;
    info!(
        "Discovered capabilities: {:?}",
        discovered
            .iter()
            .map(|manifest| &manifest.id)
            .collect::<Vec<_>>()
    );

    println!();
    let planning_request = PlanningRequest::new(
        "uppercase count words and summarize",
        json!({ "text": "Dynamic Capability Orchestration in Rust" }),
    )
    .with_max_concurrency(2)
    .with_max_skills(4);

    let dynamic_plan = orchestrator.plan(&DeterministicPlanner, &planning_request)?;
    info!(
        "Schema-composed planner selected: {:?}",
        dynamic_plan
            .nodes
            .iter()
            .map(|node| &node.skill_id)
            .collect::<Vec<_>>()
    );

    let dynamic_context = SkillContext::new("task-dynamic", "execution-dynamic", vec![]);
    let dynamic_report = orchestrator
        .execute_plan(dynamic_plan, dynamic_context)
        .await?;
    println!();
    info!("Schema-composed outputs: {:?}", dynamic_report.outputs);

    // Phase 2.2: bounded route/action selection avoids invoking a planner for
    // a straightforward request. The runtime still performs authorization.
    let router = DeterministicCapabilityRouter::new(vec![CapabilityRoute::new(
        "text",
        "Text transformation and analysis",
        vec!["text".into()],
        vec![CapabilityAction::new(
            "uppercase",
            "Convert text to uppercase",
            "text.uppercase",
            vec!["uppercase".into()],
        )],
    )]);
    let route_request = RouteRequest::new(
        "please text uppercase",
        json!({ "text": "Routed capability execution" }),
    );
    let decision = orchestrator.route(&router, &route_request)?;
    println!();
    info!(
        "Route decision: route={} action={} skill={}",
        decision.route_id, decision.action_id, decision.skill_id
    );
    let routed_result = orchestrator
        .execute_route(
            decision,
            SkillContext::new("task-routed", "execution-routed", vec![]),
        )
        .await?;
    println!();
    info!("Routed result: {routed_result}");

    let context = SkillContext::new("task-001", "execution-001", vec![]);
    let input = json!({ "text": "Dynamic Capability Orchestration in Rust" });

    let uppercase = orchestrator
        .invoke_skill("text.uppercase", context.clone(), input.clone())
        .await?;
    let word_count = orchestrator
        .invoke_skill("text.word_count", context, input)
        .await?;

    println!();
    info!("Uppercase result: {uppercase}");

    println!();
    info!("Word count result: {word_count}");

    // A DAG runs the two independent text skills concurrently, then binds
    // their structured outputs into the summary skill's input.
    let plan = ExecutionPlan::new(vec![
        ExecutionNode::new(
            "uppercase",
            "text.uppercase",
            json!({ "text": "Dynamic Capability Orchestration in Rust" }),
        ),
        ExecutionNode::new(
            "word_count",
            "text.word_count",
            json!({ "text": "Dynamic Capability Orchestration in Rust" }),
        ),
        ExecutionNode::new("summary", "text.analysis_summary", json!({}))
            .depends_on("uppercase")
            .depends_on("word_count")
            .bind("uppercase_text", "uppercase", "text")
            .bind("word_count", "word_count", "word_count"),
    ])
    .with_max_concurrency(4);

    println!();
    let dag_context = SkillContext::new("task-004", "execution-004", vec![]);
    let report = orchestrator.execute_plan(plan, dag_context).await?;
    println!();
    info!("DAG completion order: {:?}", report.completion_order);
    println!();
    info!("DAG summary: {}", report.outputs["summary"]);
    println!();

    // This demonstrates that a manifest declaration alone grants no access.
    let denied_context = SkillContext::new("task-002", "execution-002", vec![]);
    let denied = orchestrator
        .invoke_skill(
            "demo.protected_echo",
            denied_context,
            json!({ "message": "This should be denied" }),
        )
        .await;
    info!("Protected skill without caller grant: {denied:?}");

    // The same skill succeeds when the trusted host supplies the principal.
    // IdentityPolicy resolves its grant from host-configured policy state;
    // no caller-supplied permission string is needed.
    let granted_context = SkillContext::new("task-003", "execution-003", vec![])
        .with_principal_id("demo-host")
        .with_tenant_id("demo-tenant")
        .with_resource_attribute("environment", "demo");
    let allowed = orchestrator
        .invoke_skill(
            "demo.protected_echo",
            granted_context,
            json!({ "message": "Permission granted to trusted principal" }),
        )
        .await?;
    info!("Protected skill with scoped host grant: {allowed}");

    // Phase 5.1: the orchestrator mediates agent creation through a host-owned
    // authorizer and exposes an explicit lifecycle handle. The agent itself
    // receives only its own identity-scoped context.
    let agent_request = AgentSpawnRequest::new(
        AgentId::new("demo-agent")?,
        "demo",
        "demonstrate bounded agent lifecycle",
        "demo-host",
    )?
    .with_budget(
        AgentBudget::new()
            .with_wall_clock(Duration::from_secs(30))
            .with_max_tool_invocations(4)
            .with_max_delegations(1)
            .with_max_delegation_depth(1),
    );
    let agent_handle = orchestrator
        .spawn_agent(agent_request, AgentOwnerId::new("demo-host")?)
        .await?;
    println!();
    info!(
        "Agent state after creation: {:?}",
        agent_handle.status()?.state
    );

    let agent_task = AgentTask::new(
        "agent-task-1",
        "uppercase the supplied text",
        json!({ "text": "agent lifecycle" }),
    )?;
    let agent_outcome = orchestrator.run_agent(&agent_handle, agent_task).await?;
    info!("Agent outcome: {}", agent_outcome.output);

    let agent_status = orchestrator.shutdown_agent(agent_handle).await?;
    info!("Agent final state: {:?}", agent_status.state);

    let reopened_lifecycle = JsonlAgentLifecycleStore::open(&lifecycle_path)?;
    if let Some(record) = reopened_lifecycle.load(&AgentId::new("demo-agent")?)? {
        info!(
            "Persisted agent lifecycle: state={:?} task={:?} execution={:?}",
            record.state, record.last_task_id, record.last_execution_id
        );
    }
    drop(reopened_lifecycle);
    let _ = std::fs::remove_file(&lifecycle_path);

    Ok(())
}
