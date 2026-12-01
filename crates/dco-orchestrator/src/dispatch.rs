use std::sync::Arc;

use dco_core::SkillManifest;
use dco_runtime::ExecutionPlan;
use serde_json::Value;
use thiserror::Error;

use crate::{
    CapabilityRouter, Planner, PlanningError, PlanningRequest, RouteDecision, RouteRequest,
    RoutingError,
};

/// A request evaluated by the hybrid dispatcher.
#[derive(Debug, Clone)]
pub struct DispatchRequest {
    pub intent: String,
    pub input: Value,
    pub max_concurrency: usize,
    pub max_skills: usize,
}

impl DispatchRequest {
    pub fn new(intent: impl Into<String>, input: Value) -> Self {
        Self {
            intent: intent.into(),
            input,
            max_concurrency: 8,
            max_skills: 8,
        }
    }

    pub fn with_max_concurrency(mut self, value: usize) -> Self {
        self.max_concurrency = value;
        self
    }

    pub fn with_max_skills(mut self, value: usize) -> Self {
        self.max_skills = value;
        self
    }

    fn route_request(&self) -> RouteRequest {
        RouteRequest::new(self.intent.clone(), self.input.clone())
    }

    fn planning_request(&self) -> PlanningRequest {
        PlanningRequest::new(self.intent.clone(), self.input.clone())
            .with_max_concurrency(self.max_concurrency)
            .with_max_skills(self.max_skills)
    }
}

/// Why the dispatcher is asking the caller for more information.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClarificationKind {
    MissingParameter {
        action_id: String,
        parameter: String,
    },
    InvalidParameterType {
        action_id: String,
        parameter: String,
        expected: String,
    },
    UnresolvedWorkflowInput {
        skill_id: String,
        parameter: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClarificationRequest {
    pub intent: String,
    pub kind: ClarificationKind,
}

/// Why the dispatcher recommends escalation beyond the configured
/// deterministic routing and planning mechanisms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EscalationReason {
    NoComposablePlan,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EscalationRequest {
    pub intent: String,
    pub input: Value,
    pub reason: EscalationReason,
}

/// The dispatcher selects a path; it never executes a capability.
#[derive(Debug, Clone)]
pub enum DispatchOutcome {
    Direct(RouteDecision),
    Workflow(ExecutionPlan),
    Clarification(ClarificationRequest),
    Escalation(EscalationRequest),
}

/// Ordered, value-free explanation of the dispatch path taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchTrace {
    pub entries: Vec<DispatchTraceEntry>,
}

impl DispatchTrace {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    fn record(&mut self, stage: DispatchStage, result: DispatchStageResult) {
        self.entries.push(DispatchTraceEntry { stage, result });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchStage {
    DirectRouting,
    WorkflowPlanning,
    AdvancedPlanner,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchStageResult {
    Selected,
    NoMatch,
    Ambiguous,
    Uncertain,
    Unavailable,
    ClarificationRequired,
    NoPlan,
    EscalationAttempted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchTraceEntry {
    pub stage: DispatchStage,
    pub result: DispatchStageResult,
}

#[derive(Debug, Error)]
pub enum DispatchError {
    #[error(transparent)]
    Routing(#[from] RoutingError),
    #[error(transparent)]
    Planning(#[from] PlanningError),
}

/// Hybrid decision policy:
/// 1. Try bounded direct routing.
/// 2. If routing cannot resolve the intent, try schema-driven workflow planning.
/// 3. Ask for clarification when required input is missing or invalid.
/// 4. Optionally invoke a more capable planner when deterministic planning
///    cannot compose a workflow; otherwise return an explicit escalation request.
///
/// The optional escalation planner is provider-neutral. An LLM-backed adapter
/// can implement `Planner`; no model SDK is required by this crate.
pub struct HybridDispatcher {
    router: Arc<dyn CapabilityRouter>,
    planner: Arc<dyn Planner>,
    escalation_planner: Option<Arc<dyn Planner>>,
}

impl HybridDispatcher {
    pub fn new(router: Arc<dyn CapabilityRouter>, planner: Arc<dyn Planner>) -> Self {
        Self {
            router,
            planner,
            escalation_planner: None,
        }
    }

    pub fn with_escalation_planner(mut self, planner: Arc<dyn Planner>) -> Self {
        self.escalation_planner = Some(planner);
        self
    }

    pub fn dispatch(
        &self,
        request: &DispatchRequest,
        capabilities: &[SkillManifest],
    ) -> Result<DispatchOutcome, DispatchError> {
        self.dispatch_with_trace(request, capabilities)
            .map(|(outcome, _trace)| outcome)
    }

    pub fn dispatch_with_trace(
        &self,
        request: &DispatchRequest,
        capabilities: &[SkillManifest],
    ) -> Result<(DispatchOutcome, DispatchTrace), DispatchError> {
        let mut trace = DispatchTrace::new();
        match self.router.route(&request.route_request(), capabilities) {
            Ok(decision) => {
                trace.record(DispatchStage::DirectRouting, DispatchStageResult::Selected);
                tracing::info!(decision = "direct", source = ?decision.source, skill_id = %decision.skill_id, "hybrid dispatch decision");
                return Ok((DispatchOutcome::Direct(decision), trace));
            }
            Err(RoutingError::MissingParameter {
                action_id,
                parameter,
            }) => {
                trace.record(
                    DispatchStage::DirectRouting,
                    DispatchStageResult::ClarificationRequired,
                );
                tracing::info!(decision = "clarification", stage = "direct_routing", action_id = %action_id, parameter = %parameter, "hybrid dispatch decision");
                return Ok((
                    DispatchOutcome::Clarification(ClarificationRequest {
                        intent: request.intent.clone(),
                        kind: ClarificationKind::MissingParameter {
                            action_id,
                            parameter,
                        },
                    }),
                    trace,
                ));
            }
            Err(RoutingError::InvalidParameterType {
                action_id,
                parameter,
                expected,
            }) => {
                trace.record(
                    DispatchStage::DirectRouting,
                    DispatchStageResult::ClarificationRequired,
                );
                tracing::info!(decision = "clarification", stage = "direct_routing", action_id = %action_id, parameter = %parameter, expected = %expected, "hybrid dispatch decision");
                return Ok((
                    DispatchOutcome::Clarification(ClarificationRequest {
                        intent: request.intent.clone(),
                        kind: ClarificationKind::InvalidParameterType {
                            action_id,
                            parameter,
                            expected,
                        },
                    }),
                    trace,
                ));
            }
            Err(error) if should_try_planner(&error) => {
                let result = match error {
                    RoutingError::NoRouteMatched | RoutingError::NoActionMatched { .. } => {
                        DispatchStageResult::NoMatch
                    }
                    RoutingError::AmbiguousRoute(_) | RoutingError::AmbiguousAction { .. } => {
                        DispatchStageResult::Ambiguous
                    }
                    RoutingError::LowConfidence { .. } | RoutingError::InvalidJevChoice(_) => {
                        DispatchStageResult::Uncertain
                    }
                    RoutingError::JevUnavailable(_) => DispatchStageResult::Unavailable,
                    _ => DispatchStageResult::NoMatch,
                };
                trace.record(DispatchStage::DirectRouting, result);
            }
            Err(error) => return Err(DispatchError::Routing(error)),
        }

        tracing::info!(
            decision = "workflow_planning_attempted",
            "hybrid dispatch decision"
        );
        let planning_request = request.planning_request();
        match self.planner.plan(&planning_request, capabilities) {
            Ok(plan) => {
                trace.record(
                    DispatchStage::WorkflowPlanning,
                    DispatchStageResult::Selected,
                );
                tracing::info!(
                    decision = "workflow",
                    node_count = plan.nodes.len(),
                    "hybrid dispatch decision"
                );
                Ok((DispatchOutcome::Workflow(plan), trace))
            }
            Err(PlanningError::UnresolvedRequiredInput { skill_id, field }) => {
                trace.record(
                    DispatchStage::WorkflowPlanning,
                    DispatchStageResult::ClarificationRequired,
                );
                tracing::info!(decision = "clarification", stage = "workflow_planning", skill_id = %skill_id, parameter = %field, "hybrid dispatch decision");
                Ok((
                    DispatchOutcome::Clarification(ClarificationRequest {
                        intent: request.intent.clone(),
                        kind: ClarificationKind::UnresolvedWorkflowInput {
                            skill_id,
                            parameter: field,
                        },
                    }),
                    trace,
                ))
            }
            Err(PlanningError::NoMatchingCapabilities) => {
                trace.record(DispatchStage::WorkflowPlanning, DispatchStageResult::NoPlan);
                self.try_escalation_planner(request, capabilities, planning_request, trace)
            }
            Err(error) => Err(DispatchError::Planning(error)),
        }
    }

    fn try_escalation_planner(
        &self,
        request: &DispatchRequest,
        capabilities: &[SkillManifest],
        planning_request: PlanningRequest,
        mut trace: DispatchTrace,
    ) -> Result<(DispatchOutcome, DispatchTrace), DispatchError> {
        let Some(planner) = &self.escalation_planner else {
            trace.record(DispatchStage::AdvancedPlanner, DispatchStageResult::NoPlan);
            tracing::info!(
                decision = "escalation_required",
                reason = "no_composable_plan",
                "hybrid dispatch decision"
            );
            return Ok((escalation_outcome(request), trace));
        };

        trace.record(
            DispatchStage::AdvancedPlanner,
            DispatchStageResult::EscalationAttempted,
        );
        tracing::info!(
            decision = "advanced_planner_escalation",
            "hybrid dispatch decision"
        );
        match planner.plan(&planning_request, capabilities) {
            Ok(plan) => {
                trace.record(
                    DispatchStage::AdvancedPlanner,
                    DispatchStageResult::Selected,
                );
                tracing::info!(
                    decision = "advanced_workflow",
                    node_count = plan.nodes.len(),
                    "hybrid dispatch decision"
                );
                Ok((DispatchOutcome::Workflow(plan), trace))
            }
            Err(PlanningError::UnresolvedRequiredInput { skill_id, field }) => {
                trace.record(
                    DispatchStage::AdvancedPlanner,
                    DispatchStageResult::ClarificationRequired,
                );
                Ok((
                    DispatchOutcome::Clarification(ClarificationRequest {
                        intent: request.intent.clone(),
                        kind: ClarificationKind::UnresolvedWorkflowInput {
                            skill_id,
                            parameter: field,
                        },
                    }),
                    trace,
                ))
            }
            Err(PlanningError::NoMatchingCapabilities) => {
                trace.record(DispatchStage::AdvancedPlanner, DispatchStageResult::NoPlan);
                Ok((escalation_outcome(request), trace))
            }
            Err(error) => Err(DispatchError::Planning(error)),
        }
    }
}

fn should_try_planner(error: &RoutingError) -> bool {
    matches!(
        error,
        RoutingError::NoRouteMatched
            | RoutingError::AmbiguousRoute(_)
            | RoutingError::NoActionMatched { .. }
            | RoutingError::AmbiguousAction { .. }
            | RoutingError::LowConfidence { .. }
            | RoutingError::InvalidJevChoice(_)
            | RoutingError::JevUnavailable(_)
    )
}

fn escalation_outcome(request: &DispatchRequest) -> DispatchOutcome {
    DispatchOutcome::Escalation(EscalationRequest {
        intent: request.intent.clone(),
        input: request.input.clone(),
        reason: EscalationReason::NoComposablePlan,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CapabilityAction, CapabilityRoute, DeterministicCapabilityRouter, DeterministicPlanner,
    };
    use dco_core::{DataType, ExecutionMode, FieldSchema, SkillSchema};
    use serde_json::json;

    fn manifest() -> SkillManifest {
        SkillManifest::new(
            "text.uppercase",
            "Convert text to uppercase",
            "0.1.0",
            ExecutionMode::Deterministic,
            vec![],
        )
        .with_tags(vec!["text".into(), "uppercase".into(), "transform".into()])
        .with_input_schema(SkillSchema::new(vec![FieldSchema::new(
            "text",
            DataType::String,
            true,
        )]))
    }

    fn router() -> Arc<dyn CapabilityRouter> {
        Arc::new(DeterministicCapabilityRouter::new(vec![
            CapabilityRoute::new(
                "text",
                "Text operations",
                vec!["text".into()],
                vec![CapabilityAction::new(
                    "uppercase",
                    "Uppercase text",
                    "text.uppercase",
                    vec!["uppercase".into()],
                )],
            ),
        ]))
    }

    fn dispatcher() -> HybridDispatcher {
        HybridDispatcher::new(router(), Arc::new(DeterministicPlanner))
    }

    #[test]
    fn chooses_direct_route_before_planning() {
        let request = DispatchRequest::new("text uppercase", json!({"text": "hello"}));
        let outcome = dispatcher().dispatch(&request, &[manifest()]).unwrap();
        assert!(matches!(outcome, DispatchOutcome::Direct(_)));
    }

    #[test]
    fn trace_explains_direct_routing_selection() {
        let request = DispatchRequest::new("text uppercase", json!({"text": "hello"}));
        let (outcome, trace) = dispatcher()
            .dispatch_with_trace(&request, &[manifest()])
            .unwrap();

        assert!(matches!(outcome, DispatchOutcome::Direct(_)));
        assert_eq!(
            trace.entries,
            vec![DispatchTraceEntry {
                stage: DispatchStage::DirectRouting,
                result: DispatchStageResult::Selected,
            }]
        );
    }

    #[test]
    fn asks_for_missing_direct_action_parameter() {
        let request = DispatchRequest::new("text uppercase", json!({}));
        let outcome = dispatcher().dispatch(&request, &[manifest()]).unwrap();
        assert!(matches!(
            outcome,
            DispatchOutcome::Clarification(ClarificationRequest {
                kind: ClarificationKind::MissingParameter { parameter, .. },
                ..
            }) if parameter == "text"
        ));
    }

    #[test]
    fn escalates_when_no_route_or_composable_plan_exists() {
        let request = DispatchRequest::new("translate an image into music", json!({}));
        let outcome = dispatcher().dispatch(&request, &[manifest()]).unwrap();
        assert!(matches!(
            outcome,
            DispatchOutcome::Escalation(EscalationRequest {
                reason: EscalationReason::NoComposablePlan,
                ..
            })
        ));
    }

    #[test]
    fn supports_a_provider_neutral_escalation_planner() {
        struct MatchingPlanner;
        impl Planner for MatchingPlanner {
            fn plan(
                &self,
                _request: &PlanningRequest,
                _capabilities: &[SkillManifest],
            ) -> Result<ExecutionPlan, PlanningError> {
                Ok(ExecutionPlan::new(vec![dco_runtime::ExecutionNode::new(
                    "escalated",
                    "text.uppercase",
                    json!({"text": "hello"}),
                )]))
            }
        }

        let dispatcher = dispatcher().with_escalation_planner(Arc::new(MatchingPlanner));
        let request = DispatchRequest::new("book a flight to Lisbon", json!({}));
        let outcome = dispatcher.dispatch(&request, &[manifest()]).unwrap();
        assert!(matches!(outcome, DispatchOutcome::Workflow(_)));
    }
}
