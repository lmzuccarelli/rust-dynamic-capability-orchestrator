use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::store::{unix_now_ms, AgentLifecycleRecord};
use crate::{AgentError, AgentId, AgentLifecycleStore, AgentState};

/// Recovery classification for one persisted agent record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRecoveryStatus {
    /// The agent reached a terminal state before shutdown.
    Terminal,
    /// The agent was ready for work but its process instance is gone.
    Idle,
    /// Creation or initialization did not complete.
    Abandoned,
    /// A run or stop was in flight; side effects may be uncertain.
    OutcomeUnknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRecoveryFinding {
    pub record: AgentLifecycleRecord,
    pub status: AgentRecoveryStatus,
}

impl AgentRecoveryFinding {
    pub fn requires_action(&self) -> bool {
        !matches!(self.status, AgentRecoveryStatus::Terminal)
    }

    pub fn outcome_is_uncertain(&self) -> bool {
        matches!(self.status, AgentRecoveryStatus::OutcomeUnknown)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRecoveryAssessment {
    pub findings: Vec<AgentRecoveryFinding>,
}

impl AgentRecoveryAssessment {
    pub fn actionable(&self) -> impl Iterator<Item = &AgentRecoveryFinding> {
        self.findings
            .iter()
            .filter(|finding| finding.requires_action())
    }
}

/// Explicit terminal recovery decision. Resuming work is not automatic: the
/// host must create a new agent through the normal creation policy after
/// retiring or failing the persisted record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRecoveryDecision {
    Retire,
    MarkFailed,
}

/// Host-owned policy boundary for recovery decisions.
pub trait AgentRecoveryAuthorizer: Send + Sync {
    fn authorize(
        &self,
        principal_id: &str,
        decision: AgentRecoveryDecision,
        record: &AgentLifecycleRecord,
    ) -> Result<(), AgentError>;
}

/// Default fail-closed recovery policy.
#[derive(Debug, Default, Clone, Copy)]
pub struct DenyAllAgentRecovery;

impl AgentRecoveryAuthorizer for DenyAllAgentRecovery {
    fn authorize(
        &self,
        _principal_id: &str,
        _decision: AgentRecoveryDecision,
        _record: &AgentLifecycleRecord,
    ) -> Result<(), AgentError> {
        Err(AgentError::RecoveryDenied(
            "no agent recovery authorizer is configured".to_owned(),
        ))
    }
}

/// Read-only recovery assessment and explicitly authorized terminal decisions.
pub struct AgentRecoveryManager {
    store: Arc<dyn AgentLifecycleStore>,
    authorizer: Arc<dyn AgentRecoveryAuthorizer>,
}

impl AgentRecoveryManager {
    pub fn new(
        store: Arc<dyn AgentLifecycleStore>,
        authorizer: Arc<dyn AgentRecoveryAuthorizer>,
    ) -> Self {
        Self { store, authorizer }
    }

    pub fn assess(&self) -> Result<AgentRecoveryAssessment, AgentError> {
        let findings = self
            .store
            .list()?
            .into_iter()
            .map(|record| {
                let status = match record.state {
                    AgentState::Stopped | AgentState::Failed => AgentRecoveryStatus::Terminal,
                    AgentState::Ready => AgentRecoveryStatus::Idle,
                    AgentState::Created => AgentRecoveryStatus::Abandoned,
                    AgentState::Running | AgentState::Stopping => {
                        AgentRecoveryStatus::OutcomeUnknown
                    }
                };
                AgentRecoveryFinding { record, status }
            })
            .collect();
        Ok(AgentRecoveryAssessment { findings })
    }

    /// Apply an explicit terminal recovery decision. The record keeps its task,
    /// execution and idempotency links so operators can reconcile side effects.
    pub fn recover(
        &self,
        principal_id: &str,
        agent_id: &AgentId,
        decision: AgentRecoveryDecision,
    ) -> Result<AgentLifecycleRecord, AgentError> {
        if principal_id.trim().is_empty() {
            return Err(AgentError::InvalidAgentPrincipal);
        }
        let mut record = self
            .store
            .load(agent_id)?
            .ok_or_else(|| AgentError::NotFound(agent_id.to_string()))?;
        if record.state.is_terminal() {
            return Err(AgentError::RecoveryNotRequired(agent_id.to_string()));
        }
        self.authorizer.authorize(principal_id, decision, &record)?;
        record.state = match decision {
            AgentRecoveryDecision::Retire => AgentState::Stopped,
            AgentRecoveryDecision::MarkFailed => AgentState::Failed,
        };
        record.active_tasks = 0;
        record.recovered_by = Some(principal_id.to_owned());
        record.updated_at_unix_ms = unix_now_ms();
        self.store.save(record.clone())?;
        Ok(record)
    }
}
