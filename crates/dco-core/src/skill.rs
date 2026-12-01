use async_trait::async_trait;
use serde_json::Value;

use crate::{SkillContext, SkillError, SkillManifest};

/// A capability implementation. Implementations should be bounded and avoid
/// acquiring ambient authority; access should flow through approved interfaces.
#[async_trait]
pub trait Skill: Send + Sync {
    fn manifest(&self) -> SkillManifest;

    async fn execute(&self, context: SkillContext, input: Value) -> Result<Value, SkillError>;
}
