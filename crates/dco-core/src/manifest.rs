use serde::{Deserialize, Serialize};

use crate::SkillSchema;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Deterministic,
    Intelligent,
    Isolated,
    Composite,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillManifest {
    pub id: String,
    pub description: String,
    pub version: String,
    pub execution_mode: ExecutionMode,
    /// Capabilities the skill needs. This is a declaration, never an authorization grant.
    #[serde(default)]
    pub required_permissions: Vec<String>,
    /// Search terms describing the capability. Tags are discovery metadata, not authority.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Fields the skill consumes. Empty preserves legacy untyped behavior.
    #[serde(default, skip_serializing_if = "schema_is_empty")]
    pub input_schema: SkillSchema,
    /// Fields the skill produces. Empty preserves legacy untyped behavior.
    #[serde(default, skip_serializing_if = "schema_is_empty")]
    pub output_schema: SkillSchema,
}

fn schema_is_empty(schema: &SkillSchema) -> bool {
    schema.fields.is_empty()
}

impl SkillManifest {
    pub fn new(
        id: impl Into<String>,
        description: impl Into<String>,
        version: impl Into<String>,
        execution_mode: ExecutionMode,
        required_permissions: Vec<String>,
    ) -> Self {
        Self {
            id: id.into(),
            description: description.into(),
            version: version.into(),
            execution_mode,
            required_permissions,
            tags: Vec::new(),
            input_schema: SkillSchema::default(),
            output_schema: SkillSchema::default(),
        }
    }

    pub fn with_tags(mut self, tags: Vec<String>) -> Self {
        self.tags = tags;
        self
    }

    pub fn with_input_schema(mut self, schema: SkillSchema) -> Self {
        self.input_schema = schema;
        self
    }

    pub fn with_output_schema(mut self, schema: SkillSchema) -> Self {
        self.output_schema = schema;
        self
    }
}
