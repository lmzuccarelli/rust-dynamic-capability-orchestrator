use std::collections::HashSet;

use dco_core::{DataType, SkillManifest};
use serde_json::Value;
use thiserror::Error;

/// An application request presented to the routing layer.
///
/// `intent` is the natural-language or normalized request used only for
/// bounded route/action matching. `parameters` contains values already
/// supplied by the caller; the router does not invent missing values.
#[derive(Debug, Clone)]
pub struct RouteRequest {
    pub intent: String,
    pub parameters: Value,
}

impl RouteRequest {
    pub fn new(intent: impl Into<String>, parameters: Value) -> Self {
        Self {
            intent: intent.into(),
            parameters,
        }
    }
}

/// A route groups related actions into a bounded decision space.
#[derive(Debug, Clone)]
pub struct CapabilityRoute {
    pub id: String,
    pub description: String,
    pub match_terms: Vec<String>,
    pub actions: Vec<CapabilityAction>,
}

impl CapabilityRoute {
    pub fn new(
        id: impl Into<String>,
        description: impl Into<String>,
        match_terms: Vec<String>,
        actions: Vec<CapabilityAction>,
    ) -> Self {
        Self {
            id: id.into(),
            description: description.into(),
            match_terms,
            actions,
        }
    }
}

/// An action maps a bounded intent to one registered skill.
/// Parameter contracts are sourced from the skill manifest, avoiding
/// duplicated schemas in route configuration.
#[derive(Debug, Clone)]
pub struct CapabilityAction {
    pub id: String,
    pub description: String,
    pub skill_id: String,
    pub match_terms: Vec<String>,
}

impl CapabilityAction {
    pub fn new(
        id: impl Into<String>,
        description: impl Into<String>,
        skill_id: impl Into<String>,
        match_terms: Vec<String>,
    ) -> Self {
        Self {
            id: id.into(),
            description: description.into(),
            skill_id: skill_id.into(),
            match_terms,
        }
    }
}

/// Auditable result of a route/action decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutingDecisionSource {
    Deterministic,
    Jev,
    Fallback,
}

/// Auditable result of a route/action decision.
///
/// `confidence` is populated by probabilistic routers such as Jev. A
/// deterministic match has no probabilistic confidence score.
#[derive(Debug, Clone, PartialEq)]
pub struct RouteDecision {
    pub route_id: String,
    pub action_id: String,
    pub skill_id: String,
    pub parameters: Value,
    pub matched_route_terms: Vec<String>,
    pub matched_action_terms: Vec<String>,
    pub confidence: Option<f64>,
    pub source: RoutingDecisionSource,
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum RoutingError {
    #[error("route request intent cannot be empty")]
    EmptyIntent,
    #[error("route request parameters must be a JSON object")]
    ParametersMustBeObject,
    #[error("no capability route matched the request")]
    NoRouteMatched,
    #[error("multiple capability routes matched with equal priority: {0:?}")]
    AmbiguousRoute(Vec<String>),
    #[error("no action in route '{route_id}' matched the request")]
    NoActionMatched { route_id: String },
    #[error("multiple actions in route '{route_id}' matched with equal priority: {actions:?}")]
    AmbiguousAction {
        route_id: String,
        actions: Vec<String>,
    },
    #[error("route '{0}' has no configured actions")]
    EmptyRoute(String),
    #[error("action '{action_id}' references unregistered skill '{skill_id}'")]
    UnknownSkill { action_id: String, skill_id: String },
    #[error("action '{action_id}' is missing required parameter '{parameter}'")]
    MissingParameter {
        action_id: String,
        parameter: String,
    },
    #[error(
        "action '{action_id}' parameter '{parameter}' has the wrong type; expected {expected}"
    )]
    InvalidParameterType {
        action_id: String,
        parameter: String,
        expected: String,
    },
    #[error("Jev confidence {confidence_millis}/1000 is below the required threshold {minimum_millis}/1000")]
    LowConfidence {
        confidence_millis: u16,
        minimum_millis: u16,
    },
    #[error("Jev returned an invalid confidence value")]
    InvalidJevConfidence,
    #[error("Jev returned an option that was not offered: '{0}'")]
    InvalidJevChoice(String),
    #[error("Jev routing request failed: {0}")]
    JevUnavailable(String),
    #[error("Jev confidence threshold must be finite and between 0.0 and 1.0")]
    InvalidConfidenceThreshold,
}

/// Provider-neutral bounded routing interface. Deterministic and Jev-backed
/// implementations share this contract without coupling the runtime to a provider.
pub trait CapabilityRouter: Send + Sync {
    fn route(
        &self,
        request: &RouteRequest,
        capabilities: &[SkillManifest],
    ) -> Result<RouteDecision, RoutingError>;
}

/// A deterministic router based on explicit route/action match terms.
///
/// Every configured term must occur in the request's normalized token set.
/// The most specific match (most terms) wins; equal-specificity matches
/// are rejected as ambiguous rather than guessed.
#[derive(Debug, Default, Clone)]
pub struct DeterministicCapabilityRouter {
    routes: Vec<CapabilityRoute>,
}

impl DeterministicCapabilityRouter {
    pub fn new(routes: Vec<CapabilityRoute>) -> Self {
        Self { routes }
    }

    pub fn routes(&self) -> &[CapabilityRoute] {
        &self.routes
    }
}

impl CapabilityRouter for DeterministicCapabilityRouter {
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

        let terms = tokenize(&request.intent);
        let matched_routes: Vec<_> = self
            .routes
            .iter()
            .filter_map(|route| {
                let matched = matched_terms(&route.match_terms, &terms)?;
                Some((route, matched))
            })
            .collect();

        let (route, route_matches) = choose_best_route(matched_routes)?;
        if route.actions.is_empty() {
            return Err(RoutingError::EmptyRoute(route.id.clone()));
        }

        let matched_actions: Vec<_> = route
            .actions
            .iter()
            .filter_map(|action| {
                let matched = matched_terms(&action.match_terms, &terms)?;
                Some((action, matched))
            })
            .collect();

        let (action, action_matches) = choose_best_action(&route.id, matched_actions)?;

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
            matched_route_terms: route_matches,
            matched_action_terms: action_matches,
            confidence: None,
            source: RoutingDecisionSource::Deterministic,
        })
    }
}

/// Runs a primary router and falls back only when the primary decision is
/// unavailable or uncertain. Parameter/schema errors and unknown-skill
/// configuration errors are deliberately not hidden by fallback.
pub struct FallbackCapabilityRouter {
    primary: std::sync::Arc<dyn CapabilityRouter>,
    fallback: std::sync::Arc<dyn CapabilityRouter>,
}

impl FallbackCapabilityRouter {
    pub fn new(
        primary: std::sync::Arc<dyn CapabilityRouter>,
        fallback: std::sync::Arc<dyn CapabilityRouter>,
    ) -> Self {
        Self { primary, fallback }
    }
}

impl CapabilityRouter for FallbackCapabilityRouter {
    fn route(
        &self,
        request: &RouteRequest,
        capabilities: &[SkillManifest],
    ) -> Result<RouteDecision, RoutingError> {
        match self.primary.route(request, capabilities) {
            Ok(decision) => Ok(decision),
            Err(error) if fallback_is_safe(&error) => {
                let mut decision = self.fallback.route(request, capabilities)?;
                decision.source = RoutingDecisionSource::Fallback;
                decision.confidence = None;
                Ok(decision)
            }
            Err(error) => Err(error),
        }
    }
}

fn fallback_is_safe(error: &RoutingError) -> bool {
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

fn choose_best_route(
    candidates: Vec<(&CapabilityRoute, Vec<String>)>,
) -> Result<(&CapabilityRoute, Vec<String>), RoutingError> {
    let Some(max_score) = candidates.iter().map(|(_, terms)| terms.len()).max() else {
        return Err(RoutingError::NoRouteMatched);
    };
    let mut best = candidates
        .into_iter()
        .filter(|(_, terms)| terms.len() == max_score);
    let winner = best.next().expect("maximum implies a candidate");
    let ties: Vec<String> = best.map(|(route, _)| route.id.clone()).collect();
    if !ties.is_empty() {
        let mut ids = vec![winner.0.id.clone()];
        ids.extend(ties);
        ids.sort();
        return Err(RoutingError::AmbiguousRoute(ids));
    }
    Ok(winner)
}

fn choose_best_action<'a>(
    route_id: &str,
    candidates: Vec<(&'a CapabilityAction, Vec<String>)>,
) -> Result<(&'a CapabilityAction, Vec<String>), RoutingError> {
    let Some(max_score) = candidates.iter().map(|(_, terms)| terms.len()).max() else {
        return Err(RoutingError::NoActionMatched {
            route_id: route_id.to_owned(),
        });
    };
    let mut best = candidates
        .into_iter()
        .filter(|(_, terms)| terms.len() == max_score);
    let winner = best.next().expect("maximum implies a candidate");
    let ties: Vec<String> = best.map(|(action, _)| action.id.clone()).collect();
    if !ties.is_empty() {
        let mut ids = vec![winner.0.id.clone()];
        ids.extend(ties);
        ids.sort();
        return Err(RoutingError::AmbiguousAction {
            route_id: route_id.to_owned(),
            actions: ids,
        });
    }
    Ok(winner)
}

fn matched_terms(configured: &[String], request_terms: &HashSet<String>) -> Option<Vec<String>> {
    if configured.is_empty() {
        return None;
    }
    let normalized: Vec<String> = configured
        .iter()
        .map(|term| term.to_ascii_lowercase())
        .collect();
    normalized
        .iter()
        .all(|term| request_terms.contains(term))
        .then_some(normalized)
}

fn tokenize(value: &str) -> HashSet<String> {
    value
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
}

pub(crate) fn validate_parameters(
    action: &CapabilityAction,
    manifest: &SkillManifest,
    parameters: &Value,
) -> Result<(), RoutingError> {
    let object = parameters
        .as_object()
        .ok_or(RoutingError::ParametersMustBeObject)?;

    for field in &manifest.input_schema.fields {
        let Some(value) = object.get(&field.name) else {
            if field.required {
                return Err(RoutingError::MissingParameter {
                    action_id: action.id.clone(),
                    parameter: field.name.clone(),
                });
            }
            continue;
        };
        if !value_matches_type(value, field.data_type) {
            return Err(RoutingError::InvalidParameterType {
                action_id: action.id.clone(),
                parameter: field.name.clone(),
                expected: format!("{:?}", field.data_type).to_ascii_lowercase(),
            });
        }
    }
    Ok(())
}

fn value_matches_type(value: &Value, expected: DataType) -> bool {
    match expected {
        DataType::Any => true,
        DataType::String => value.is_string(),
        DataType::Number => value.is_number(),
        DataType::Integer => value.as_i64().is_some() || value.as_u64().is_some(),
        DataType::Boolean => value.is_boolean(),
        DataType::Object => value.is_object(),
        DataType::Array => value.is_array(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dco_core::{ExecutionMode, FieldSchema, SkillSchema};
    use serde_json::json;

    fn manifest() -> SkillManifest {
        SkillManifest::new(
            "text.uppercase",
            "Convert text to uppercase.",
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

    fn router() -> DeterministicCapabilityRouter {
        DeterministicCapabilityRouter::new(vec![CapabilityRoute::new(
            "text",
            "Text processing actions",
            vec!["text".into()],
            vec![CapabilityAction::new(
                "uppercase",
                "Convert text to uppercase",
                "text.uppercase",
                vec!["uppercase".into()],
            )],
        )])
    }

    #[test]
    fn routes_to_action_and_preserves_typed_parameters() {
        let request = RouteRequest::new("please text uppercase", json!({"text": "hello"}));
        let decision = router().route(&request, &[manifest()]).unwrap();
        assert_eq!(decision.route_id, "text");
        assert_eq!(decision.action_id, "uppercase");
        assert_eq!(decision.skill_id, "text.uppercase");
        assert_eq!(decision.parameters, json!({"text": "hello"}));
    }

    #[test]
    fn rejects_missing_required_parameters() {
        let request = RouteRequest::new("text uppercase", json!({}));
        assert!(matches!(
            router().route(&request, &[manifest()]),
            Err(RoutingError::MissingParameter { parameter, .. }) if parameter == "text"
        ));
    }

    #[test]
    fn rejects_wrong_parameter_types() {
        let request = RouteRequest::new("text uppercase", json!({"text": 42}));
        assert!(matches!(
            router().route(&request, &[manifest()]),
            Err(RoutingError::InvalidParameterType { parameter, .. }) if parameter == "text"
        ));
    }

    #[test]
    fn rejects_ambiguous_routes_instead_of_guessing() {
        let route_a = CapabilityRoute::new(
            "text_a",
            "A",
            vec!["text".into()],
            vec![CapabilityAction::new(
                "uppercase",
                "Uppercase",
                "text.uppercase",
                vec!["uppercase".into()],
            )],
        );
        let route_b = CapabilityRoute::new(
            "text_b",
            "B",
            vec!["text".into()],
            vec![CapabilityAction::new(
                "uppercase",
                "Uppercase",
                "text.uppercase",
                vec!["uppercase".into()],
            )],
        );
        let router = DeterministicCapabilityRouter::new(vec![route_a, route_b]);
        let request = RouteRequest::new("text uppercase", json!({"text": "hello"}));
        assert!(matches!(
            router.route(&request, &[manifest()]),
            Err(RoutingError::AmbiguousRoute(_))
        ));
    }

    #[test]
    fn rejects_unmatched_intents() {
        let request = RouteRequest::new("translate this image", json!({}));
        assert_eq!(
            router().route(&request, &[manifest()]).unwrap_err(),
            RoutingError::NoRouteMatched
        );
    }

    #[test]
    fn rejects_actions_that_reference_unknown_skills() {
        let route = CapabilityRoute::new(
            "text",
            "Text",
            vec!["text".into()],
            vec![CapabilityAction::new(
                "unknown",
                "Unknown",
                "missing.skill",
                vec!["uppercase".into()],
            )],
        );
        let request = RouteRequest::new("text uppercase", json!({"text": "hello"}));
        assert!(matches!(
            DeterministicCapabilityRouter::new(vec![route]).route(&request, &[manifest()]),
            Err(RoutingError::UnknownSkill { .. })
        ));
    }
    struct ErrorRouter(RoutingError);

    impl CapabilityRouter for ErrorRouter {
        fn route(
            &self,
            _request: &RouteRequest,
            _capabilities: &[SkillManifest],
        ) -> Result<RouteDecision, RoutingError> {
            Err(self.0.clone())
        }
    }

    #[test]
    fn falls_back_on_uncertain_primary_decision() {
        use std::sync::Arc;

        let primary = Arc::new(ErrorRouter(RoutingError::LowConfidence {
            confidence_millis: 420,
            minimum_millis: 650,
        }));
        let fallback = Arc::new(DeterministicCapabilityRouter::new(vec![
            CapabilityRoute::new(
                "text",
                "Text processing",
                vec!["text".into()],
                vec![CapabilityAction::new(
                    "uppercase",
                    "Convert text to uppercase",
                    "text.uppercase",
                    vec!["uppercase".into()],
                )],
            ),
        ]));
        let router = FallbackCapabilityRouter::new(primary, fallback);
        let request = RouteRequest::new("text uppercase", json!({"text": "hello"}));
        let decision = router.route(&request, &[manifest()]).unwrap();

        assert_eq!(decision.source, RoutingDecisionSource::Fallback);
        assert_eq!(decision.confidence, None);
        assert_eq!(decision.skill_id, "text.uppercase");
    }

    #[test]
    fn does_not_hide_invalid_parameters_with_fallback() {
        use std::sync::Arc;

        let primary = Arc::new(ErrorRouter(RoutingError::MissingParameter {
            action_id: "uppercase".into(),
            parameter: "text".into(),
        }));
        let fallback = Arc::new(DeterministicCapabilityRouter::new(vec![
            CapabilityRoute::new(
                "text",
                "Text processing",
                vec!["text".into()],
                vec![CapabilityAction::new(
                    "uppercase",
                    "Convert text to uppercase",
                    "text.uppercase",
                    vec!["uppercase".into()],
                )],
            ),
        ]));
        let router = FallbackCapabilityRouter::new(primary, fallback);
        let request = RouteRequest::new("text uppercase", json!({}));

        assert!(matches!(
            router.route(&request, &[manifest()]),
            Err(RoutingError::MissingParameter { .. })
        ));
    }
}
