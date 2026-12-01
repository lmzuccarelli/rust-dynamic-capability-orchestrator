use thiserror::Error;

#[derive(Debug, Error)]
pub enum SkillError {
    #[error("invalid skill input: {0}")]
    InvalidInput(String),
    #[error("skill execution failed: {0}")]
    Execution(String),
}
