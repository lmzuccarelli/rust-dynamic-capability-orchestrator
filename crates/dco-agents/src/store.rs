use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{AgentId, AgentOwnerId, AgentState};

/// Value-free lifecycle metadata for one agent.
///
/// Records contain identities, state, task/execution links and timestamps.
/// They never contain task inputs, outputs, model reasoning, or raw failures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentLifecycleRecord {
    pub agent_id: AgentId,
    pub kind: String,
    pub name: String,
    pub owner: AgentOwnerId,
    #[serde(default)]
    pub parent_agent_id: Option<AgentId>,
    pub delegation_depth: u8,
    pub state: AgentState,
    #[serde(default)]
    pub active_tasks: usize,
    #[serde(default)]
    pub last_task_id: Option<String>,
    #[serde(default)]
    pub last_execution_id: Option<String>,
    #[serde(default)]
    pub last_idempotency_key: Option<String>,
    pub updated_at_unix_ms: u128,
    #[serde(default)]
    pub recovered_by: Option<String>,
}

impl AgentLifecycleRecord {
    pub fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }
}

#[derive(Debug, Error)]
pub enum AgentLifecycleStoreError {
    #[error("agent lifecycle store lock was poisoned")]
    LockPoisoned,
    #[error("agent lifecycle store I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid agent lifecycle record at line {line}: {message}")]
    InvalidRecord { line: usize, message: String },
}

/// Durable lifecycle-metadata boundary. Implementations must not store agent
/// inputs, outputs, private reasoning, or raw error payloads.
pub trait AgentLifecycleStore: Send + Sync {
    fn save(&self, record: AgentLifecycleRecord) -> Result<(), AgentLifecycleStoreError>;

    fn load(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<AgentLifecycleRecord>, AgentLifecycleStoreError>;

    fn list(&self) -> Result<Vec<AgentLifecycleRecord>, AgentLifecycleStoreError>;
}

/// Process-local lifecycle store for tests and development.
#[derive(Debug, Default)]
pub struct InMemoryAgentLifecycleStore {
    records: Mutex<BTreeMap<AgentId, AgentLifecycleRecord>>,
}

impl AgentLifecycleStore for InMemoryAgentLifecycleStore {
    fn save(&self, record: AgentLifecycleRecord) -> Result<(), AgentLifecycleStoreError> {
        self.records
            .lock()
            .map_err(|_| AgentLifecycleStoreError::LockPoisoned)?
            .insert(record.agent_id.clone(), record);
        Ok(())
    }

    fn load(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<AgentLifecycleRecord>, AgentLifecycleStoreError> {
        Ok(self
            .records
            .lock()
            .map_err(|_| AgentLifecycleStoreError::LockPoisoned)?
            .get(agent_id)
            .cloned())
    }

    fn list(&self) -> Result<Vec<AgentLifecycleRecord>, AgentLifecycleStoreError> {
        Ok(self
            .records
            .lock()
            .map_err(|_| AgentLifecycleStoreError::LockPoisoned)?
            .values()
            .cloned()
            .collect())
    }
}

struct JsonlState {
    writer: File,
    records: BTreeMap<AgentId, AgentLifecycleRecord>,
}

/// Append-only local JSONL lifecycle store.
///
/// Each line is a complete value-free record. Reopening replays the file and
/// keeps the latest record per agent. The adapter is single-process and
/// single-instance; production multi-writer deployments need a shared
/// transactional store.
pub struct JsonlAgentLifecycleStore {
    path: PathBuf,
    state: Mutex<JsonlState>,
}

impl JsonlAgentLifecycleStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, AgentLifecycleStoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }

        let mut records = BTreeMap::new();
        if path.exists() {
            let file = File::open(&path)?;
            for (index, line) in BufReader::new(file).lines().enumerate() {
                let line = line?;
                if line.trim().is_empty() {
                    return Err(AgentLifecycleStoreError::InvalidRecord {
                        line: index + 1,
                        message: "empty lifecycle record".to_owned(),
                    });
                }
                let record: AgentLifecycleRecord =
                    serde_json::from_str(&line).map_err(|error| {
                        AgentLifecycleStoreError::InvalidRecord {
                            line: index + 1,
                            message: error.to_string(),
                        }
                    })?;
                records.insert(record.agent_id.clone(), record);
            }
        }

        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;
        Ok(Self {
            path,
            state: Mutex::new(JsonlState { writer, records }),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl AgentLifecycleStore for JsonlAgentLifecycleStore {
    fn save(&self, record: AgentLifecycleRecord) -> Result<(), AgentLifecycleStoreError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| AgentLifecycleStoreError::LockPoisoned)?;
        let bytes = serde_json::to_vec(&record).map_err(|error| {
            AgentLifecycleStoreError::InvalidRecord {
                line: 0,
                message: error.to_string(),
            }
        })?;
        state
            .writer
            .write_all(&bytes)
            .and_then(|_| state.writer.write_all(b"\n"))
            .and_then(|_| state.writer.flush())
            .and_then(|_| state.writer.sync_data())?;
        state.records.insert(record.agent_id.clone(), record);
        Ok(())
    }

    fn load(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<AgentLifecycleRecord>, AgentLifecycleStoreError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| AgentLifecycleStoreError::LockPoisoned)?
            .records
            .get(agent_id)
            .cloned())
    }

    fn list(&self) -> Result<Vec<AgentLifecycleRecord>, AgentLifecycleStoreError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| AgentLifecycleStoreError::LockPoisoned)?
            .records
            .values()
            .cloned()
            .collect())
    }
}

pub(crate) fn unix_now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
