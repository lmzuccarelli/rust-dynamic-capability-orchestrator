use std::sync::Arc;

use dco_core::SkillManifest;
use serde_json::json;
use typesafe_jev::{Choice, Client, Config, Questions};

use crate::routing::{
    validate_parameters, CapabilityRouter, RouteDecision, RouteRequest, RoutingDecisionSource,
    RoutingError,
};
use crate::routing::{CapabilityAction, CapabilityRoute};

const QUESTION_ID: &str = "route_action";
const ABSTAIN_OPTION: &str = "__dco_abstain__";

/// Jev-backed route/action selection.
///
/// The adapter presents only configured DCO route/action pairs as Choice
/// options. Jev cannot return an arbitrary skill ID. Required parameters
/// are still validated locally against the selected skill manifest.
///
/// `typesafe_jev::Client::ask` is blocking. Call this router through
/// `Orchestrator::route_async` (which uses Tokio's blocking pool) from
/// asynchronous applications.
pub struct JevCapabilityRouter {
    client: Arc<Client>,
    routes: Vec<CapabilityRoute>,
    min_confidence: f64,
}

impl JevCapabilityRouter {
    pub fn from_env(routes: Vec<CapabilityRoute>) -> Result<Self, RoutingError> {
        let client = Client::from_env(Config::default())
            .map_err(|error| RoutingError::JevUnavailable(error.to_string()))?;
        Ok(Self::new(client, routes))
    }

    pub fn new(client: Client, routes: Vec<CapabilityRoute>) -> Self {
        Self {
            client: Arc::new(client),
            routes,
            min_confidence: 0.65,
        }
    }

    pub fn with_min_confidence(mut self, threshold: f64) -> Self {
        self.min_confidence = threshold;
        self
    }

    pub fn min_confidence(&self) -> f64 {
        self.min_confidence
    }
}

impl CapabilityRouter for JevCapabilityRouter {
    fn route(
        &self,
        request: &RouteRequest,
        capabilities: &[SkillManifest],
    ) -> Result<RouteDecision, RoutingError> {
        if request.intent.trim().is_empty() {
            return Err(RoutingError::EmptyIntent);
        }
        if !request.parameters.is_object() {
            return Err(RoutingError::ParametersMustBeObject);
        }
        if !self.min_confidence.is_finite() || !(0.0..=1.0).contains(&self.min_confidence) {
            return Err(RoutingError::InvalidConfidenceThreshold);
        }

        let mut candidates: Vec<(&CapabilityRoute, &CapabilityAction)> = Vec::new();
        for route in &self.routes {
            for action in &route.actions {
                candidates.push((route, action));
            }
        }
        if candidates.is_empty() {
            return Err(RoutingError::NoRouteMatched);
        }

        // Stable opaque option IDs prevent delimiters or user-controlled
        // route names from becoming a parsing or injection boundary.
        let mut option_map: Vec<(&CapabilityRoute, &CapabilityAction)> = Vec::new();
        let mut options: Vec<(String, String)> = Vec::new();
        for (index, (route, action)) in candidates.into_iter().enumerate() {
            let option_id = format!("dco_option_{index}");
            let description = format!(
                "Route '{}': {}. Action '{}': {}. Skill: {}.",
                route.id, route.description, action.id, action.description, action.skill_id
            );
            options.push((option_id, description));
            option_map.push((route, action));
        }
        options.push((
            ABSTAIN_OPTION.to_owned(),
            "No configured route or action is suitable for this request. Select this rather than guessing.".to_owned(),
        ));

        let provided_parameter_names: Vec<&str> = request
            .parameters
            .as_object()
            .expect("parameters were validated as an object")
            .keys()
            .map(String::as_str)
            .collect();
        let state = json!({
            "intent": request.intent,
            "provided_parameter_names": provided_parameter_names,
        });
        let questions = Questions::new().with(
            QUESTION_ID,
            Choice::new(
                "Select the single best configured DCO route and action for the user's intent. Choose the abstain option if none is suitable. Do not invent actions or parameters.",
                options,
            ),
        );

        let response = self
            .client
            .ask(&state, &questions)
            .map_err(|error| RoutingError::JevUnavailable(error.to_string()))?;
        let answer = response.choice(QUESTION_ID).ok_or_else(|| {
            RoutingError::JevUnavailable(
                "response did not contain the requested route/action choice".to_owned(),
            )
        })?;

        if !answer.confidence.is_finite() || !(0.0..=1.0).contains(&answer.confidence) {
            return Err(RoutingError::InvalidJevConfidence);
        }

        if answer.confidence < self.min_confidence {
            return Err(RoutingError::LowConfidence {
                confidence_millis: (answer.confidence.clamp(0.0, 1.0) * 1000.0).round() as u16,
                minimum_millis: (self.min_confidence * 1000.0).round() as u16,
            });
        }

        if answer.choice == ABSTAIN_OPTION {
            return Err(RoutingError::NoRouteMatched);
        }

        let index = answer
            .choice
            .strip_prefix("dco_option_")
            .and_then(|suffix| suffix.parse::<usize>().ok())
            .ok_or_else(|| RoutingError::InvalidJevChoice(answer.choice.clone()))?;
        let (route, action) = option_map
            .get(index)
            .copied()
            .ok_or_else(|| RoutingError::InvalidJevChoice(answer.choice.clone()))?;

        let manifest = capabilities
            .iter()
            .find(|manifest| manifest.id == action.skill_id)
            .ok_or_else(|| RoutingError::UnknownSkill {
                action_id: action.id.clone(),
                skill_id: action.skill_id.clone(),
            })?;

        validate_parameters(action, manifest, &request.parameters)?;

        Ok(RouteDecision {
            route_id: route.id.clone(),
            action_id: action.id.clone(),
            skill_id: action.skill_id.clone(),
            parameters: request.parameters.clone(),
            matched_route_terms: Vec::new(),
            matched_action_terms: Vec::new(),
            confidence: Some(answer.confidence),
            source: RoutingDecisionSource::Jev,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{CapabilityAction, CapabilityRoute};
    use dco_core::{DataType, ExecutionMode, FieldSchema, SkillSchema};
    use serde_json::json;
    use typesafe_jev::{Client, Config, Reply};

    fn route_catalog() -> Vec<CapabilityRoute> {
        vec![CapabilityRoute::new(
            "text",
            "Text processing",
            vec![],
            vec![CapabilityAction::new(
                "uppercase",
                "Convert text to uppercase",
                "text.uppercase",
                vec![],
            )],
        )]
    }

    fn capability() -> SkillManifest {
        SkillManifest::new(
            "text.uppercase",
            "Uppercase text",
            "0.1.0",
            ExecutionMode::Deterministic,
            vec![],
        )
        .with_input_schema(SkillSchema::new(vec![FieldSchema::new(
            "text",
            DataType::String,
            true,
        )]))
    }

    fn fake_client(choice: &'static str, confidence: f64) -> Client {
        let mut probabilities = serde_json::Map::new();
        probabilities.insert(choice.to_owned(), json!(confidence));
        let body = json!({
            "model": "fake",
            "answers": {
                "route_action": {
                    "type": "choice",
                    "choice": choice,
                    "confidence": confidence,
                    "probabilities": probabilities
                }
            }
        })
        .to_string();
        Client::with_transport(
            move |_request: &[u8]| {
                Ok(Reply {
                    status: 200,
                    retry_after: None,
                    body: body.clone(),
                })
            },
            Config::default(),
        )
    }

    #[test]
    fn selects_only_a_configured_action_and_preserves_confidence() {
        let router = JevCapabilityRouter::new(fake_client("dco_option_0", 0.91), route_catalog());
        let request = RouteRequest::new("please uppercase this", json!({"text": "hello"}));
        let decision = router.route(&request, &[capability()]).unwrap();
        assert_eq!(decision.route_id, "text");
        assert_eq!(decision.action_id, "uppercase");
        assert_eq!(decision.skill_id, "text.uppercase");
        assert_eq!(decision.confidence, Some(0.91));
        assert_eq!(decision.source, RoutingDecisionSource::Jev);
    }

    #[test]
    fn abstains_below_confidence_threshold() {
        let router = JevCapabilityRouter::new(fake_client("dco_option_0", 0.40), route_catalog());
        let request = RouteRequest::new("please uppercase this", json!({"text": "hello"}));
        assert!(matches!(
            router.route(&request, &[capability()]),
            Err(RoutingError::LowConfidence { .. })
        ));
    }

    #[test]
    fn rejects_model_options_not_offered_by_dco() {
        let router = JevCapabilityRouter::new(fake_client("unlisted_skill", 0.99), route_catalog());
        let request = RouteRequest::new("please uppercase this", json!({"text": "hello"}));
        assert!(matches!(
            router.route(&request, &[capability()]),
            Err(RoutingError::InvalidJevChoice(_))
        ));
    }

    #[test]
    fn validates_required_parameters_after_model_selection() {
        let router = JevCapabilityRouter::new(fake_client("dco_option_0", 0.99), route_catalog());
        let request = RouteRequest::new("please uppercase this", json!({}));
        assert!(matches!(
            router.route(&request, &[capability()]),
            Err(RoutingError::MissingParameter { .. })
        ));
    }
}
