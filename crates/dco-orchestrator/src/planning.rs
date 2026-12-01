use dco_core::{FieldSchema, SkillManifest};
use dco_runtime::{ExecutionNode, ExecutionPlan};
use serde_json::Value;
use thiserror::Error;

/// A user goal plus the data available to the selected capabilities.
#[derive(Debug, Clone)]
pub struct PlanningRequest {
    pub goal: String,
    pub input: Value,
    pub max_concurrency: usize,
    pub max_skills: usize,
}

impl PlanningRequest {
    pub fn new(goal: impl Into<String>, input: Value) -> Self {
        Self {
            goal: goal.into(),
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
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PlanningError {
    #[error("planning goal cannot be empty")]
    EmptyGoal,
    #[error("planning request max_concurrency must be greater than zero")]
    ZeroConcurrency,
    #[error("planning request max_skills must be greater than zero")]
    ZeroMaxSkills,
    #[error("no registered capabilities matched the planning goal")]
    NoMatchingCapabilities,
    #[error("cannot compose skill '{skill_id}': required input field '{field}' has no compatible source")]
    UnresolvedRequiredInput { skill_id: String, field: String },
}

/// Provider-neutral planning contract. An LLM-backed planner can implement
/// this trait later; the runtime still validates and authorizes its output.
pub trait Planner: Send + Sync {
    fn plan(
        &self,
        request: &PlanningRequest,
        capabilities: &[SkillManifest],
    ) -> Result<ExecutionPlan, PlanningError>;
}

/// Deterministic lexical selection plus schema-driven dependency inference.
/// It is intentionally explainable and conservative: only declared fields
/// with compatible types are connected. Explicit ExecutionPlans remain
/// available when an application needs exact workflow control.
#[derive(Debug, Default, Clone, Copy)]
pub struct DeterministicPlanner;

impl Planner for DeterministicPlanner {
    fn plan(
        &self,
        request: &PlanningRequest,
        capabilities: &[SkillManifest],
    ) -> Result<ExecutionPlan, PlanningError> {
        if request.goal.trim().is_empty() {
            return Err(PlanningError::EmptyGoal);
        }
        if request.max_concurrency == 0 {
            return Err(PlanningError::ZeroConcurrency);
        }
        if request.max_skills == 0 {
            return Err(PlanningError::ZeroMaxSkills);
        }

        let goal_terms = tokenize(&request.goal);
        if goal_terms.is_empty() {
            return Err(PlanningError::EmptyGoal);
        }

        let mut ranked: Vec<(usize, &SkillManifest)> = capabilities
            .iter()
            .filter_map(|manifest| {
                let searchable = format!("{} {}", manifest.id, manifest.tags.join(" "));
                let capability_terms = tokenize(&searchable);
                let score = goal_terms
                    .iter()
                    .filter(|term| capability_terms.contains(*term))
                    .count();
                (score > 0).then_some((score, manifest))
            })
            .collect();

        ranked.sort_by(|(left_score, left), (right_score, right)| {
            right_score
                .cmp(left_score)
                .then_with(|| left.id.cmp(&right.id))
        });

        let selected: Vec<&SkillManifest> = ranked
            .into_iter()
            .take(request.max_skills)
            .map(|(_, manifest)| manifest)
            .collect();

        if selected.is_empty() {
            return Err(PlanningError::NoMatchingCapabilities);
        }

        let mut nodes: Vec<ExecutionNode> = selected
            .iter()
            .enumerate()
            .map(|(index, manifest)| {
                ExecutionNode::new(
                    format!("capability-{index}"),
                    manifest.id.clone(),
                    request.input.clone(),
                )
            })
            .collect();

        // For each required input absent from the original request, locate a
        // selected producer with a compatible output field. This creates DAG
        // edges and field bindings; the runtime still validates and executes.
        for consumer_index in 0..selected.len() {
            let consumer = selected[consumer_index];
            for input_field in consumer.input_schema.fields.iter().filter(|f| f.required) {
                if request.input.get(&input_field.name).is_some() {
                    continue;
                }

                let source = selected
                    .iter()
                    .enumerate()
                    .find_map(|(producer_index, producer)| {
                        if producer_index == consumer_index {
                            return None;
                        }
                        producer
                            .output_schema
                            .fields
                            .iter()
                            .find_map(|output_field| {
                                field_compatible(input_field, output_field)
                                    .then_some((producer_index, output_field))
                            })
                    });

                let Some((producer_index, output_field)) = source else {
                    return Err(PlanningError::UnresolvedRequiredInput {
                        skill_id: consumer.id.clone(),
                        field: input_field.name.clone(),
                    });
                };

                let source_node = format!("capability-{producer_index}");
                if !nodes[consumer_index].depends_on.contains(&source_node) {
                    nodes[consumer_index].depends_on.push(source_node.clone());
                }
                nodes[consumer_index]
                    .bindings
                    .push(dco_runtime::InputBinding::new(
                        input_field.name.clone(),
                        source_node,
                        output_field.name.clone(),
                    ));
            }
        }

        Ok(ExecutionPlan::new(nodes).with_max_concurrency(request.max_concurrency))
    }
}

fn field_compatible(input: &FieldSchema, output: &FieldSchema) -> bool {
    input.data_type.accepts(output.data_type)
        && (input.name == output.name || output.accepts_name(&input.name))
}

fn tokenize(value: &str) -> std::collections::HashSet<String> {
    value
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| term.len() > 2)
        .map(str::to_ascii_lowercase)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use dco_core::{DataType, ExecutionMode, FieldSchema, SkillManifest, SkillSchema};
    use serde_json::json;

    fn sample_capabilities() -> Vec<SkillManifest> {
        let text_input =
            || SkillSchema::new(vec![FieldSchema::new("text", DataType::String, true)]);
        vec![
            SkillManifest::new(
                "text.uppercase",
                "Convert text to uppercase.",
                "0.1.0",
                ExecutionMode::Deterministic,
                vec![],
            )
            .with_tags(vec!["text".into(), "uppercase".into(), "transform".into()])
            .with_input_schema(text_input())
            .with_output_schema(SkillSchema::new(vec![FieldSchema::new(
                "text",
                DataType::String,
                true,
            )
            .with_aliases(vec!["uppercase_text".into()])])),
            SkillManifest::new(
                "text.word_count",
                "Count words in text.",
                "0.1.0",
                ExecutionMode::Deterministic,
                vec![],
            )
            .with_tags(vec![
                "text".into(),
                "word-count".into(),
                "count".into(),
                "words".into(),
            ])
            .with_input_schema(text_input())
            .with_output_schema(SkillSchema::new(vec![FieldSchema::new(
                "word_count",
                DataType::Integer,
                true,
            )])),
            SkillManifest::new(
                "text.analysis_summary",
                "Combine uppercase text and word count.",
                "0.1.0",
                ExecutionMode::Deterministic,
                vec![],
            )
            .with_tags(vec![
                "text".into(),
                "composite".into(),
                "summary".into(),
                "summarize".into(),
            ])
            .with_input_schema(SkillSchema::new(vec![
                FieldSchema::new("uppercase_text", DataType::String, true),
                FieldSchema::new("word_count", DataType::Integer, true),
            ])),
        ]
    }

    #[test]
    fn infers_schema_compatible_dependencies_and_bindings() {
        let request = PlanningRequest::new(
            "uppercase count words and summarize",
            json!({"text": "hello rust"}),
        );
        let plan = DeterministicPlanner
            .plan(&request, &sample_capabilities())
            .unwrap();
        let summary = plan
            .nodes
            .iter()
            .find(|node| node.skill_id == "text.analysis_summary")
            .unwrap();
        assert_eq!(summary.depends_on.len(), 2);
        assert!(summary
            .bindings
            .iter()
            .any(|b| b.target_field == "uppercase_text" && b.source_field == "text"));
        assert!(summary
            .bindings
            .iter()
            .any(|b| b.target_field == "word_count" && b.source_field == "word_count"));
        assert!(plan.validate().is_ok());
    }

    #[test]
    fn leaves_skills_parallel_when_input_is_already_available() {
        let request =
            PlanningRequest::new("uppercase and count words", json!({"text": "hello rust"}));
        let plan = DeterministicPlanner
            .plan(&request, &sample_capabilities())
            .unwrap();
        assert!(plan.nodes.iter().all(|node| node.depends_on.is_empty()));
    }

    #[test]
    fn rejects_required_fields_without_a_compatible_producer() {
        let request = PlanningRequest::new("summarize", json!({}));
        assert!(matches!(
            DeterministicPlanner.plan(&request, &sample_capabilities()),
            Err(PlanningError::UnresolvedRequiredInput { .. })
        ));
    }

    #[test]
    fn rejects_goals_without_matching_capabilities() {
        let request = PlanningRequest::new("translate an image into music", json!({}));
        assert!(matches!(
            DeterministicPlanner.plan(&request, &sample_capabilities()),
            Err(PlanningError::NoMatchingCapabilities)
        ));
    }
}
