use async_trait::async_trait;
use dco_core::{
    DataType, ExecutionMode, FieldSchema, Skill, SkillContext, SkillError, SkillManifest, SkillSchema,
};
use serde_json::{json, Value};

/// Replace this with your capability. Keep it bounded and deterministic where
/// possible, and acquire ambient authority only through approved interfaces.
pub struct EchoSkill;

fn text_schema() -> SkillSchema {
    SkillSchema::new(vec![FieldSchema::new("text", DataType::String, true)])
}

#[async_trait]
impl Skill for EchoSkill {
    fn manifest(&self) -> SkillManifest {
        SkillManifest::new(
            "template.echo",
            "Echo the supplied text as uppercase.",
            "0.1.0",
            ExecutionMode::Deterministic,
            Vec::new(),
        )
        .with_input_schema(text_schema())
        .with_output_schema(text_schema())
    }

    async fn execute(&self, _context: SkillContext, input: Value) -> Result<Value, SkillError> {
        let text = input
            .get("text")
            .and_then(Value::as_str)
            .ok_or_else(|| SkillError::InvalidInput("missing required field 'text'".to_owned()))?;
        Ok(json!({ "text": text.to_uppercase() }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn echoes_uppercase_text() {
        let context = SkillContext::new("task-1", "execution-1", Vec::new());
        let output = EchoSkill
            .execute(context, json!({ "text": "hello" }))
            .await
            .unwrap();
        assert_eq!(output, json!({ "text": "HELLO" }));
    }
}
