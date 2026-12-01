use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Host-controlled limits applied to one DAG execution.
#[derive(Debug, Clone)]
pub struct ExecutionBudget {
    /// Maximum number of nodes accepted in one plan.
    pub max_nodes: usize,
    /// Maximum number of concurrently running skills.
    pub max_concurrency: usize,
    /// Optional wall-clock limit for the complete DAG.
    pub timeout: Option<Duration>,
}

impl Default for ExecutionBudget {
    fn default() -> Self {
        Self {
            max_nodes: 64,
            max_concurrency: 8,
            timeout: None,
        }
    }
}

impl ExecutionBudget {
    pub fn new(max_nodes: usize, max_concurrency: usize) -> Self {
        Self {
            max_nodes,
            max_concurrency,
            timeout: None,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// Structured, value-free lifecycle telemetry for a successful DAG run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionEvent {
    pub node_id: String,
    pub skill_id: String,
    pub kind: ExecutionEventKind,
    pub elapsed_millis: Option<u128>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionEventKind {
    Started,
    Succeeded,
}
