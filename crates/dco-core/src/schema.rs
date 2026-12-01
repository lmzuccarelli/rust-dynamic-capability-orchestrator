use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

/// Coarse JSON value kinds used for safe, provider-neutral composition.
/// This is deliberately smaller than JSON Schema; richer constraints can be
/// added without coupling the core contracts to a planner/provider.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataType {
    Any,
    String,
    Number,
    Integer,
    Boolean,
    Object,
    Array,
}

impl DataType {
    pub fn accepts(self, produced: Self) -> bool {
        self == Self::Any
            || produced == Self::Any
            || self == produced
            || (self == Self::Number && produced == Self::Integer)
    }
}

/// A named field in a skill's input or output contract.
/// `aliases` allow a consumer-facing name to differ from the producer's
/// canonical output name (for example, `uppercase_text` from output `text`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FieldSchema {
    pub name: String,
    pub data_type: DataType,
    #[serde(default)]
    pub required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl FieldSchema {
    pub fn new(name: impl Into<String>, data_type: DataType, required: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            required,
            aliases: Vec::new(),
            description: None,
        }
    }

    pub fn with_aliases(mut self, aliases: Vec<String>) -> Self {
        self.aliases = aliases;
        self
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn accepts_name(&self, candidate: &str) -> bool {
        self.name == candidate || self.aliases.iter().any(|alias| alias == candidate)
    }
}

/// Declarative input/output contract for a capability.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SkillSchema {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<FieldSchema>,
}

impl SkillSchema {
    pub fn new(fields: Vec<FieldSchema>) -> Self {
        Self { fields }
    }

    pub fn field(&self, name: &str) -> Option<&FieldSchema> {
        self.fields.iter().find(|field| field.name == name)
    }

    /// Validate a JSON value against required field names and coarse types.
    /// Empty schemas preserve legacy untyped behavior.
    pub fn validate_value(&self, value: &Value) -> Result<(), SchemaViolation> {
        if self.fields.is_empty() {
            return Ok(());
        }
        let object = value.as_object().ok_or(SchemaViolation::ExpectedObject)?;
        for field in &self.fields {
            match object.get(&field.name) {
                Some(value) if value_matches_type(value, field.data_type) => {}
                Some(_) => {
                    return Err(SchemaViolation::InvalidFieldType {
                        field: field.name.clone(),
                        expected: field.data_type,
                    });
                }
                None if field.required => {
                    return Err(SchemaViolation::MissingRequiredField(field.name.clone()));
                }
                None => {}
            }
        }
        Ok(())
    }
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

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SchemaViolation {
    #[error("expected a JSON object")]
    ExpectedObject,
    #[error("missing required field '{0}'")]
    MissingRequiredField(String),
    #[error("field '{field}' must be {expected:?}")]
    InvalidFieldType { field: String, expected: DataType },
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn schema_validation_checks_required_fields_and_types() {
        let schema = SkillSchema::new(vec![
            FieldSchema::new("query", DataType::String, true),
            FieldSchema::new("limit", DataType::Integer, false),
        ]);

        assert!(schema
            .validate_value(&json!({ "query": "hello", "limit": 3 }))
            .is_ok());
        assert_eq!(
            schema.validate_value(&json!({})),
            Err(SchemaViolation::MissingRequiredField("query".to_owned()))
        );
        assert_eq!(
            schema.validate_value(&json!({ "query": 3 })),
            Err(SchemaViolation::InvalidFieldType {
                field: "query".to_owned(),
                expected: DataType::String,
            })
        );
        assert_eq!(
            schema.validate_value(&json!([1, 2])),
            Err(SchemaViolation::ExpectedObject)
        );
    }

    #[test]
    fn empty_schema_accepts_any_value() {
        assert!(SkillSchema::default()
            .validate_value(&json!([1, 2]))
            .is_ok());
    }
}
