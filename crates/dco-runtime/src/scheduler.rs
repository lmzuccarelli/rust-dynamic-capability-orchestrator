use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use dco_core::SkillContext;
use serde_json::Value;
use tokio::task::JoinSet;

use crate::{
    ExecutionBudget, ExecutionEngine, ExecutionEvent, ExecutionEventKind, ExecutionNode,
    ExecutionPlan, ExecutionRecord, ExecutionStatus, ExecutionStore, RuntimeError,
};

/// Results from a completed DAG execution. Outputs are keyed by node ID.
#[derive(Debug, Clone)]
pub struct ExecutionReport {
    pub outputs: BTreeMap<String, Value>,
    /// Completion order, which may differ from plan declaration order.
    pub completion_order: Vec<String>,
    /// Structured lifecycle events. Input and output payloads are deliberately excluded.
    pub events: Vec<ExecutionEvent>,
}

pub struct DagScheduler {
    engine: Arc<ExecutionEngine>,
}

impl DagScheduler {
    pub fn new(engine: Arc<ExecutionEngine>) -> Self {
        Self { engine }
    }

    /// Execute with conservative default limits (64 nodes, concurrency 8,
    /// no wall-clock timeout). Existing callers retain their prior API.
    pub async fn execute(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
    ) -> Result<ExecutionReport, RuntimeError> {
        self.execute_with_budget(plan, base_context, ExecutionBudget::default())
            .await
    }

    /// Execute a DAG and persist value-free execution history.
    ///
    /// A `Running` snapshot is written before preflight/execution. A terminal
    /// snapshot is written after completion, failure, timeout or cancellation.
    /// If the store cannot persist the initial snapshot, no skill is executed.
    pub async fn execute_with_store(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
        store: &dyn ExecutionStore,
    ) -> Result<ExecutionReport, RuntimeError> {
        let mut record = ExecutionRecord::running(
            base_context.task_id.clone(),
            base_context.execution_id.clone(),
            plan.nodes.len(),
        );
        store.save(record.clone())?;

        let result = self.execute_with_budget(plan, base_context, budget).await;
        match result {
            Ok(report) => {
                record.finish(ExecutionStatus::Succeeded, report.events.clone(), None);
                store.save(record)?;
                Ok(report)
            }
            Err(error) => {
                let status = match &error {
                    RuntimeError::ExecutionTimedOut => ExecutionStatus::TimedOut,
                    RuntimeError::ExecutionCancelled => ExecutionStatus::Cancelled,
                    _ => ExecutionStatus::Failed,
                };
                record.finish(status, Vec::new(), Some(error.to_string()));
                store.save(record)?;
                Err(error)
            }
        }
    }

    /// Execute a DAG under host-controlled node, concurrency, timeout and
    /// cancellation limits. The cancellation token is shared with every skill
    /// through `SkillContext`; skills may cooperate by awaiting
    /// `context.cancellation_token().cancelled()`.
    pub async fn execute_with_budget(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        budget: ExecutionBudget,
    ) -> Result<ExecutionReport, RuntimeError> {
        if budget.max_concurrency == 0 {
            return Err(RuntimeError::ZeroBudgetConcurrency);
        }
        if plan.nodes.len() > budget.max_nodes {
            return Err(RuntimeError::NodeBudgetExceeded {
                actual: plan.nodes.len(),
                maximum: budget.max_nodes,
            });
        }

        self.engine.preflight_plan(&plan, &base_context)?;
        let cancellation = base_context.cancellation_token();
        let concurrency = plan.max_concurrency.min(budget.max_concurrency);
        let execution = self.execute_inner(plan, base_context, concurrency);
        tokio::pin!(execution);

        if let Some(timeout) = budget.timeout {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    cancellation.cancel();
                    Err(RuntimeError::ExecutionCancelled)
                }
                result = tokio::time::timeout(timeout, &mut execution) => {
                    match result {
                        Ok(result) => result,
                        Err(_) => {
                            cancellation.cancel();
                            Err(RuntimeError::ExecutionTimedOut)
                        }
                    }
                }
            }
        } else {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    cancellation.cancel();
                    Err(RuntimeError::ExecutionCancelled)
                }
                result = &mut execution => result,
            }
        }
    }

    async fn execute_inner(
        &self,
        plan: ExecutionPlan,
        base_context: SkillContext,
        max_concurrency: usize,
    ) -> Result<ExecutionReport, RuntimeError> {
        let node_count = plan.nodes.len();
        let mut nodes: HashMap<String, ExecutionNode> = plan
            .nodes
            .into_iter()
            .map(|node| (node.id.clone(), node))
            .collect();
        let mut indegree: HashMap<String, usize> = nodes
            .iter()
            .map(|(id, node)| (id.clone(), node.depends_on.len()))
            .collect();
        let mut dependents: HashMap<String, Vec<String>> = HashMap::new();
        for node in nodes.values() {
            for dependency in &node.depends_on {
                dependents
                    .entry(dependency.clone())
                    .or_default()
                    .push(node.id.clone());
            }
        }

        let mut ready: VecDeque<String> = indegree
            .iter()
            .filter_map(|(id, degree)| (*degree == 0).then_some(id.clone()))
            .collect();
        let mut outputs = BTreeMap::new();
        let mut completion_order = Vec::with_capacity(node_count);
        let mut events = Vec::with_capacity(node_count * 2);
        let mut started_at: HashMap<String, Instant> = HashMap::new();
        let mut running: JoinSet<(String, String, Result<Value, RuntimeError>)> = JoinSet::new();

        while completion_order.len() < node_count {
            while running.len() < max_concurrency {
                let Some(node_id) = ready.pop_front() else {
                    break;
                };
                let node = nodes.remove(&node_id).expect("ready node exists");
                let input = resolve_input(&node, &outputs)?;
                let mut context = base_context.clone();
                context.execution_id = format!("{}:{}", base_context.execution_id, node.id);
                let engine = Arc::clone(&self.engine);
                let skill_id = node.skill_id;
                let task_node_id = node.id;
                events.push(ExecutionEvent {
                    node_id: task_node_id.clone(),
                    skill_id: skill_id.clone(),
                    kind: ExecutionEventKind::Started,
                    elapsed_millis: None,
                });
                started_at.insert(task_node_id.clone(), Instant::now());

                running.spawn(async move {
                    let result = engine.execute(&skill_id, context, input).await;
                    (task_node_id, skill_id, result)
                });
            }

            let Some(joined) = running.join_next().await else {
                return Err(RuntimeError::SchedulerStalled);
            };

            let (node_id, skill_id, output) = match joined {
                Ok((node_id, skill_id, Ok(output))) => (node_id, skill_id, output),
                Ok((_node_id, _skill_id, Err(error))) => {
                    running.abort_all();
                    return Err(error);
                }
                Err(error) => {
                    running.abort_all();
                    return Err(RuntimeError::TaskJoin(error.to_string()));
                }
            };

            let elapsed_millis = started_at
                .remove(&node_id)
                .map(|started| started.elapsed().as_millis());
            events.push(ExecutionEvent {
                node_id: node_id.clone(),
                skill_id,
                kind: ExecutionEventKind::Succeeded,
                elapsed_millis,
            });
            outputs.insert(node_id.clone(), output);
            completion_order.push(node_id.clone());

            if let Some(children) = dependents.get(&node_id) {
                for child in children {
                    let degree = indegree.get_mut(child).expect("child indexed");
                    *degree -= 1;
                    if *degree == 0 {
                        ready.push_back(child.clone());
                    }
                }
            }
        }

        Ok(ExecutionReport {
            outputs,
            completion_order,
            events,
        })
    }
}

fn resolve_input(
    node: &ExecutionNode,
    outputs: &BTreeMap<String, Value>,
) -> Result<Value, RuntimeError> {
    if node.bindings.is_empty() {
        return Ok(node.input.clone());
    }

    let mut input = node.input.clone();
    let object = input
        .as_object_mut()
        .ok_or_else(|| RuntimeError::BindingInputMustBeObject(node.id.clone()))?;

    for binding in &node.bindings {
        let source = outputs.get(&binding.source_node).ok_or_else(|| {
            RuntimeError::BindingSourceMissing {
                node: node.id.clone(),
                source_node: binding.source_node.clone(),
            }
        })?;
        let value = source.get(&binding.source_field).cloned().ok_or_else(|| {
            RuntimeError::BindingFieldMissing {
                node: node.id.clone(),
                source_node: binding.source_node.clone(),
                field: binding.source_field.clone(),
            }
        })?;
        object.insert(binding.target_field.clone(), value);
    }

    Ok(input)
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::time::Duration;

    use async_trait::async_trait;
    use dco_core::{ExecutionMode, Skill, SkillContext, SkillError, SkillManifest};
    use dco_registry::SkillRegistry;
    use dco_security::AllowListPolicy;
    use serde_json::{json, Value};

    use super::*;
    use crate::PlanError;

    struct ActiveGuard(Arc<AtomicUsize>);

    impl Drop for ActiveGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct ProbeSkill {
        active: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        required_permission: Option<String>,
        delay: Duration,
    }

    #[async_trait]
    impl Skill for ProbeSkill {
        fn manifest(&self) -> SkillManifest {
            SkillManifest::new(
                "test.probe",
                "Tracks concurrent execution for scheduler tests.",
                "0.1.0",
                ExecutionMode::Deterministic,
                self.required_permission.iter().cloned().collect(),
            )
        }

        async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
            let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            let _active_guard = ActiveGuard(Arc::clone(&self.active));
            self.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            Ok(input)
        }
    }

    fn engine(skill: Arc<dyn Skill>) -> Arc<ExecutionEngine> {
        let registry = Arc::new(SkillRegistry::new());
        registry.register(skill).unwrap();
        let policy = Arc::new(AllowListPolicy::new(Vec::<String>::new()));
        Arc::new(ExecutionEngine::new(registry, policy))
    }

    fn probe(delay: Duration) -> (Arc<ProbeSkill>, Arc<ExecutionEngine>) {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let skill = Arc::new(ProbeSkill {
            active,
            peak,
            required_permission: None,
            delay,
        });
        let engine = engine(skill.clone());
        (skill, engine)
    }

    #[test]
    fn rejects_dependency_cycles_before_execution() {
        let plan = ExecutionPlan::new(vec![
            ExecutionNode::new("a", "test.probe", json!({})).depends_on("b"),
            ExecutionNode::new("b", "test.probe", json!({})).depends_on("a"),
        ]);
        assert_eq!(plan.validate(), Err(PlanError::CycleDetected));
    }

    #[test]
    fn rejects_binding_without_declared_dependency() {
        let plan = ExecutionPlan::new(vec![
            ExecutionNode::new("a", "test.probe", json!({})),
            ExecutionNode::new("b", "test.probe", json!({})).bind("value", "a", "value"),
        ]);
        assert!(matches!(
            plan.validate(),
            Err(PlanError::BindingWithoutDependency { .. })
        ));
    }

    #[tokio::test]
    async fn executes_independent_nodes_concurrently() {
        let (skill, engine) = probe(Duration::from_millis(60));
        let scheduler = DagScheduler::new(engine);
        let plan = ExecutionPlan::new(vec![
            ExecutionNode::new("first", "test.probe", json!({ "n": 1 })),
            ExecutionNode::new("second", "test.probe", json!({ "n": 2 })),
            ExecutionNode::new("third", "test.probe", json!({ "n": 3 })),
        ])
        .with_max_concurrency(2);

        let report = scheduler
            .execute(plan, SkillContext::new("test-task", "test-exec", vec![]))
            .await
            .unwrap();

        assert_eq!(report.outputs.len(), 3);
        assert_eq!(skill.peak.load(Ordering::SeqCst), 2);
        assert_eq!(report.events.len(), 6);
    }

    #[tokio::test]
    async fn enforces_node_budget_before_starting_work() {
        let (skill, engine) = probe(Duration::from_millis(1));
        let scheduler = DagScheduler::new(engine);
        let plan = ExecutionPlan::new(vec![
            ExecutionNode::new("one", "test.probe", json!({})),
            ExecutionNode::new("two", "test.probe", json!({})),
        ]);
        let result = scheduler
            .execute_with_budget(
                plan,
                SkillContext::new("task", "exec", vec![]),
                ExecutionBudget::new(1, 4),
            )
            .await;
        assert!(matches!(
            result,
            Err(RuntimeError::NodeBudgetExceeded { .. })
        ));
        assert_eq!(skill.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn enforces_total_execution_timeout() {
        let (skill, engine) = probe(Duration::from_millis(100));
        let scheduler = DagScheduler::new(engine);
        let plan = ExecutionPlan::new(vec![ExecutionNode::new("one", "test.probe", json!({}))]);
        let result = scheduler
            .execute_with_budget(
                plan,
                SkillContext::new("task", "exec", vec![]),
                ExecutionBudget::new(4, 1).with_timeout(Duration::from_millis(5)),
            )
            .await;
        assert!(matches!(result, Err(RuntimeError::ExecutionTimedOut)));
        tokio::time::timeout(Duration::from_secs(1), async {
            while skill.active.load(Ordering::SeqCst) != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("timed-out skill future should be dropped");
    }

    #[tokio::test]
    async fn supports_host_cancellation() {
        let (skill, engine) = probe(Duration::from_millis(100));
        let scheduler = Arc::new(DagScheduler::new(engine));
        let context = SkillContext::new("task", "exec", vec![]);
        let cancellation = context.cancellation_token();
        let plan = ExecutionPlan::new(vec![ExecutionNode::new("one", "test.probe", json!({}))]);
        let task = tokio::spawn(async move {
            scheduler
                .execute_with_budget(plan, context, ExecutionBudget::new(4, 1))
                .await
        });
        tokio::time::sleep(Duration::from_millis(5)).await;
        cancellation.cancel();
        let result = task.await.unwrap();
        assert!(matches!(result, Err(RuntimeError::ExecutionCancelled)));
        tokio::time::timeout(Duration::from_secs(1), async {
            while skill.active.load(Ordering::SeqCst) != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("cancelled skill future should be dropped");
    }

    #[tokio::test]
    async fn preflight_rejects_unauthorized_plan_before_any_skill_runs() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let skill = Arc::new(ProbeSkill {
            active: Arc::clone(&active),
            peak,
            required_permission: Some("test:protected".into()),
            delay: Duration::from_millis(10),
        });
        let scheduler = DagScheduler::new(engine(skill));
        let plan = ExecutionPlan::new(vec![
            ExecutionNode::new("first", "test.probe", json!({})),
            ExecutionNode::new("second", "test.probe", json!({})),
        ])
        .with_max_concurrency(2);

        let result = scheduler
            .execute(plan, SkillContext::new("test-task", "test-exec", vec![]))
            .await;

        assert!(matches!(result, Err(RuntimeError::Policy(_))));
        assert_eq!(active.load(Ordering::SeqCst), 0);
    }
}
