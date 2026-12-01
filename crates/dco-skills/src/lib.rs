use async_trait::async_trait;
use dco_core::{
    DataType, ExecutionMode, FieldSchema, Skill, SkillContext, SkillError, SkillManifest,
    SkillSchema,
};
use serde_json::{json, Value};

fn text_input_schema() -> SkillSchema {
    SkillSchema::new(vec![FieldSchema::new("text", DataType::String, true)])
}

pub struct UppercaseSkill;

#[async_trait]
impl Skill for UppercaseSkill {
    fn manifest(&self) -> SkillManifest {
        SkillManifest::new(
            "text.uppercase",
            "Convert a string to uppercase.",
            "0.1.0",
            ExecutionMode::Deterministic,
            vec![],
        )
        .with_tags(vec!["text".into(), "uppercase".into(), "transform".into()])
        .with_input_schema(text_input_schema())
        .with_output_schema(SkillSchema::new(vec![FieldSchema::new(
            "text",
            DataType::String,
            true,
        )
        .with_aliases(vec!["uppercase_text".into()])]))
    }

    async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
        let text = input
            .get("text")
            .and_then(Value::as_str)
            .ok_or_else(|| SkillError::InvalidInput("expected string field 'text'".into()))?;
        Ok(json!({ "text": text.to_uppercase() }))
    }
}

pub struct WordCountSkill;

#[async_trait]
impl Skill for WordCountSkill {
    fn manifest(&self) -> SkillManifest {
        SkillManifest::new(
            "text.word_count",
            "Count whitespace-separated words in a string.",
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
        .with_input_schema(text_input_schema())
        .with_output_schema(SkillSchema::new(vec![FieldSchema::new(
            "word_count",
            DataType::Integer,
            true,
        )]))
    }

    async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
        let text = input
            .get("text")
            .and_then(Value::as_str)
            .ok_or_else(|| SkillError::InvalidInput("expected string field 'text'".into()))?;
        Ok(json!({ "word_count": text.split_whitespace().count() }))
    }
}

/// Example of a skill that demonstrates permission enforcement.
pub struct ProtectedEchoSkill;

#[async_trait]
impl Skill for ProtectedEchoSkill {
    fn manifest(&self) -> SkillManifest {
        SkillManifest::new(
            "demo.protected_echo",
            "Echo a message; requires the demo:protected permission.",
            "0.1.0",
            ExecutionMode::Deterministic,
            vec!["demo:protected".into()],
        )
        .with_tags(vec!["demo".into(), "protected".into(), "echo".into()])
        .with_input_schema(SkillSchema::new(vec![FieldSchema::new(
            "message",
            DataType::String,
            true,
        )]))
        .with_output_schema(SkillSchema::new(vec![FieldSchema::new(
            "message",
            DataType::String,
            true,
        )]))
    }

    async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
        let message = input
            .get("message")
            .and_then(Value::as_str)
            .ok_or_else(|| SkillError::InvalidInput("expected string field 'message'".into()))?;
        Ok(json!({ "message": message }))
    }
}

/// Combines the outputs of the text transformation and word-count skills.
pub struct TextAnalysisSummarySkill;

#[async_trait]
impl Skill for TextAnalysisSummarySkill {
    fn manifest(&self) -> SkillManifest {
        SkillManifest::new(
            "text.analysis_summary",
            "Combine uppercase text and word count into one result.",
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
        ]))
        .with_output_schema(SkillSchema::new(vec![
            FieldSchema::new("uppercase_text", DataType::String, true),
            FieldSchema::new("word_count", DataType::Integer, true),
        ]))
    }

    async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
        let uppercase_text = input
            .get("uppercase_text")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                SkillError::InvalidInput("expected string field 'uppercase_text'".into())
            })?;
        let word_count = input
            .get("word_count")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                SkillError::InvalidInput("expected unsigned integer field 'word_count'".into())
            })?;
        Ok(json!({
            "uppercase_text": uppercase_text,
            "word_count": word_count,
        }))
    }
}
