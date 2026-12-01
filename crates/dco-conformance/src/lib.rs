//! Reusable conformance checks for DCO skill and external-adapter authors.

use dco_adapters::{CapabilityVersion, ExternalToolAdapter};
use dco_core::{FieldSchema, Skill, SkillContext, SkillSchema};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub struct SkillCase {
    pub name: String,
    pub input: Value,
    pub expected_output: Option<Value>,
}

impl SkillCase {
    pub fn new(name: impl Into<String>, input: Value) -> Self {
        Self {
            name: name.into(),
            input,
            expected_output: None,
        }
    }

    pub fn with_expected_output(mut self, output: Value) -> Self {
        self.expected_output = Some(output);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillConformanceReport {
    pub skill_id: String,
    pub cases_run: usize,
    pub failures: Vec<String>,
}

impl SkillConformanceReport {
    pub fn passed(&self) -> bool {
        self.failures.is_empty()
    }
}

pub async fn check_skill(skill: &dyn Skill, cases: &[SkillCase]) -> SkillConformanceReport {
    let manifest = skill.manifest();
    let mut failures = Vec::new();
    validate_manifest(
        &manifest.id,
        &manifest.input_schema,
        &manifest.output_schema,
        &mut failures,
    );
    if cases.is_empty() {
        failures.push("at least one conformance case is required".to_owned());
    }

    let mut cases_run = 0;
    for case in cases {
        cases_run += 1;
        if let Err(error) = manifest.input_schema.validate_value(&case.input) {
            failures.push(format!("case '{}': input is invalid: {error}", case.name));
            continue;
        }
        let context = SkillContext::new("conformance-task", "conformance-execution", Vec::new());
        match skill.execute(context, case.input.clone()).await {
            Ok(output) => {
                if let Err(error) = manifest.output_schema.validate_value(&output) {
                    failures.push(format!("case '{}': output is invalid: {error}", case.name));
                } else if let Some(expected) = &case.expected_output {
                    if &output != expected {
                        failures.push(format!(
                            "case '{}': output mismatch: expected {expected}, got {output}",
                            case.name
                        ));
                    }
                }
            }
            Err(error) => failures.push(format!("case '{}': execution failed: {error}", case.name)),
        }
    }

    SkillConformanceReport {
        skill_id: manifest.id,
        cases_run,
        failures,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdapterConformanceReport {
    pub tool_id: String,
    pub failures: Vec<String>,
}

impl AdapterConformanceReport {
    pub fn passed(&self) -> bool {
        self.failures.is_empty()
    }
}

pub fn check_external_tool_adapter(
    adapter: &dyn ExternalToolAdapter,
    required_version: CapabilityVersion,
) -> AdapterConformanceReport {
    let descriptor = adapter.descriptor();
    let mut failures = Vec::new();
    if let Err(error) = descriptor.validate() {
        failures.push(error.to_string());
    }
    if !descriptor.version.is_compatible_with(required_version) {
        failures.push(format!(
            "adapter version {} is incompatible with required {required_version}",
            descriptor.version
        ));
    }
    validate_schema(
        "descriptor.input_schema",
        &descriptor.input_schema,
        &mut failures,
    );
    validate_schema(
        "descriptor.output_schema",
        &descriptor.output_schema,
        &mut failures,
    );
    for permission in &descriptor.required_permissions {
        if permission.trim().is_empty() {
            failures.push("required_permissions contains an empty permission".to_owned());
        }
    }
    AdapterConformanceReport {
        tool_id: descriptor.id,
        failures,
    }
}

fn validate_manifest(
    skill_id: &str,
    input_schema: &SkillSchema,
    output_schema: &SkillSchema,
    failures: &mut Vec<String>,
) {
    if skill_id.trim().is_empty() {
        failures.push("manifest id must be non-empty".to_owned());
    }
    validate_schema("manifest.input_schema", input_schema, failures);
    validate_schema("manifest.output_schema", output_schema, failures);
}

fn validate_schema(label: &str, schema: &SkillSchema, failures: &mut Vec<String>) {
    let mut seen = std::collections::BTreeSet::new();
    for field in &schema.fields {
        validate_field(label, field, failures);
        if !seen.insert(field.name.clone()) {
            failures.push(format!("{label} contains duplicate field '{}'", field.name));
        }
    }
}

fn validate_field(label: &str, field: &FieldSchema, failures: &mut Vec<String>) {
    if field.name.trim().is_empty() {
        failures.push(format!("{label} contains an empty field name"));
    }
    if field.aliases.iter().any(|alias| alias.trim().is_empty()) {
        failures.push(format!(
            "{label} field '{}' contains an empty alias",
            field.name
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use dco_adapters::{ExternalToolDescriptor, ExternalToolProtocol, ExternalToolRequest};
    use dco_core::{DataType, ExecutionMode, SkillError, SkillManifest};
    use dco_skills::UppercaseSkill;
    use serde_json::json;

    struct EchoSkill {
        output: Value,
        manifest_id: String,
        input_schema: SkillSchema,
        output_schema: SkillSchema,
    }

    #[async_trait]
    impl Skill for EchoSkill {
        fn manifest(&self) -> SkillManifest {
            SkillManifest::new(
                self.manifest_id.clone(),
                "conformance echo",
                "1.0.0",
                ExecutionMode::Deterministic,
                Vec::new(),
            )
            .with_input_schema(self.input_schema.clone())
            .with_output_schema(self.output_schema.clone())
        }

        async fn execute(
            &self,
            _context: SkillContext,
            _input: Value,
        ) -> Result<Value, SkillError> {
            Ok(self.output.clone())
        }
    }

    fn text_schema() -> SkillSchema {
        SkillSchema::new(vec![FieldSchema::new("text", DataType::String, true)])
    }

    #[tokio::test]
    async fn good_skill_passes_with_expected_output() {
        let skill = EchoSkill {
            output: json!({ "text": "HELLO" }),
            manifest_id: "test.echo".to_owned(),
            input_schema: text_schema(),
            output_schema: text_schema(),
        };
        let report = check_skill(
            &skill,
            &[SkillCase::new("valid", json!({ "text": "hello" }))
                .with_expected_output(json!({ "text": "HELLO" }))],
        )
        .await;
        assert!(report.passed(), "{:?}", report.failures);
        assert_eq!(report.cases_run, 1);
    }

    #[tokio::test]
    async fn invalid_input_output_and_expectation_are_reported() {
        let skill = EchoSkill {
            output: json!({ "text": 42 }),
            manifest_id: "test.echo".to_owned(),
            input_schema: text_schema(),
            output_schema: text_schema(),
        };
        let report = check_skill(
            &skill,
            &[
                SkillCase::new("missing input", json!({})),
                SkillCase::new("bad output", json!({ "text": "hello" })),
            ],
        )
        .await;
        assert!(!report.passed());
        assert!(report
            .failures
            .iter()
            .any(|failure| failure.contains("input is invalid")));
        assert!(report
            .failures
            .iter()
            .any(|failure| failure.contains("output is invalid")));
    }

    #[tokio::test]
    async fn missing_cases_and_bad_manifest_are_reported() {
        let skill = EchoSkill {
            output: json!({ "text": "x" }),
            manifest_id: String::new(),
            input_schema: SkillSchema::new(vec![FieldSchema::new("", DataType::Any, false)]),
            output_schema: text_schema(),
        };
        let report = check_skill(&skill, &[]).await;
        assert!(!report.passed());
        assert!(report
            .failures
            .iter()
            .any(|failure| failure.contains("at least one")));
        assert!(report
            .failures
            .iter()
            .any(|failure| failure.contains("manifest id")));
        assert!(report
            .failures
            .iter()
            .any(|failure| failure.contains("empty field")));
    }

    #[tokio::test]
    async fn existing_uppercase_skill_passes_conformance() {
        let report = check_skill(
            &UppercaseSkill,
            &[SkillCase::new("uppercase", json!({ "text": "hello" }))
                .with_expected_output(json!({ "text": "HELLO" }))],
        )
        .await;
        assert!(report.passed(), "{:?}", report.failures);
    }

    struct TestAdapter {
        descriptor: ExternalToolDescriptor,
    }

    #[async_trait]
    impl ExternalToolAdapter for TestAdapter {
        fn descriptor(&self) -> ExternalToolDescriptor {
            self.descriptor.clone()
        }

        async fn invoke(
            &self,
            _request: ExternalToolRequest,
        ) -> Result<Value, dco_adapters::ExternalToolError> {
            Ok(json!({}))
        }
    }

    #[test]
    fn adapter_conformance_checks_descriptor_and_version() {
        let descriptor = ExternalToolDescriptor::new(
            "external.echo",
            CapabilityVersion::new(1, 2, 0),
            ExternalToolProtocol::Http,
            "echo",
        )
        .with_input_schema(text_schema())
        .with_output_schema(text_schema())
        .with_required_permissions(vec!["external:echo".to_owned()]);
        let report = check_external_tool_adapter(
            &TestAdapter {
                descriptor: descriptor.clone(),
            },
            CapabilityVersion::new(1, 0, 0),
        );
        assert!(report.passed(), "{:?}", report.failures);

        let mut incompatible = descriptor;
        incompatible.version = CapabilityVersion::new(2, 0, 0);
        let report = check_external_tool_adapter(
            &TestAdapter {
                descriptor: incompatible,
            },
            CapabilityVersion::new(1, 0, 0),
        );
        assert!(!report.passed());
        assert!(!report.failures.is_empty());
    }
}
