use std::sync::Arc;

use dco_runtime::{
    IdempotencyEntry, IdempotencyReservation, IdempotencyState, IdempotencyStore,
    ReliabilityStoreError,
};
use serde::{Deserialize, Serialize};

use crate::store::{decode, encode, CoordinationError, CoordinationStore};

const IDEMPOTENCY_PREFIX: &str = "idempotency:";
const MAX_CAS_ATTEMPTS: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StoredState {
    InProgress,
    Succeeded,
    Failed,
}

impl From<StoredState> for IdempotencyState {
    fn from(state: StoredState) -> Self {
        match state {
            StoredState::InProgress => Self::InProgress,
            StoredState::Succeeded => Self::Succeeded,
            StoredState::Failed => Self::Failed,
        }
    }
}

impl From<IdempotencyState> for StoredState {
    fn from(state: IdempotencyState) -> Self {
        match state {
            IdempotencyState::InProgress => Self::InProgress,
            IdempotencyState::Succeeded => Self::Succeeded,
            IdempotencyState::Failed => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredEntry {
    key: String,
    execution_id: String,
    state: StoredState,
    updated_at_unix_ms: u128,
}

impl StoredEntry {
    fn entry(&self) -> IdempotencyEntry {
        IdempotencyEntry {
            key: self.key.clone(),
            execution_id: self.execution_id.clone(),
            state: self.state.into(),
            updated_at_unix_ms: self.updated_at_unix_ms,
        }
    }
}

/// Shared-store idempotency ledger. A key is reserved once and never reused.
pub struct SharedIdempotencyStore {
    store: Arc<dyn CoordinationStore>,
}

impl SharedIdempotencyStore {
    pub fn new(store: Arc<dyn CoordinationStore>) -> Self {
        Self { store }
    }

    fn update(
        &self,
        key: &str,
        execution_id: &str,
        state: StoredState,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError> {
        let storage_key = format!("{IDEMPOTENCY_PREFIX}{key}");
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self.store.get(&storage_key).map_err(backend)?;
            let Some(entry) = entry else {
                return Err(ReliabilityStoreError::new(
                    "idempotency key was not reserved",
                ));
            };
            let mut stored: StoredEntry = decode(&entry.value).map_err(backend)?;
            if stored.execution_id != execution_id {
                return Err(ReliabilityStoreError::new(
                    "idempotency reservation owner mismatch",
                ));
            }
            stored.state = state;
            stored.updated_at_unix_ms = now_unix_ms;
            let value = encode(&stored).map_err(backend)?;
            match self
                .store
                .compare_and_set(&storage_key, Some(entry.version), value)
            {
                Ok(_) => return Ok(()),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(backend(error)),
            }
        }
        Err(ReliabilityStoreError::new(
            "idempotency update compare-and-set retries exhausted",
        ))
    }
}

impl IdempotencyStore for SharedIdempotencyStore {
    fn reserve(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<IdempotencyReservation, ReliabilityStoreError> {
        if key.trim().is_empty() || execution_id.trim().is_empty() {
            return Err(ReliabilityStoreError::new(
                "idempotency key and execution id must be non-empty",
            ));
        }
        let storage_key = format!("{IDEMPOTENCY_PREFIX}{key}");
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self.store.get(&storage_key).map_err(backend)?;
            if let Some(entry) = &entry {
                let stored: StoredEntry = decode(&entry.value).map_err(backend)?;
                return Ok(IdempotencyReservation::AlreadyExists(stored.entry()));
            }
            let stored = StoredEntry {
                key: key.to_owned(),
                execution_id: execution_id.to_owned(),
                state: StoredState::InProgress,
                updated_at_unix_ms: now_unix_ms,
            };
            let value = encode(&stored).map_err(backend)?;
            match self.store.compare_and_set(&storage_key, None, value) {
                Ok(_) => return Ok(IdempotencyReservation::Reserved),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(backend(error)),
            }
        }
        Err(ReliabilityStoreError::new(
            "idempotency reserve compare-and-set retries exhausted",
        ))
    }

    fn mark_succeeded(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError> {
        self.update(key, execution_id, StoredState::Succeeded, now_unix_ms)
    }

    fn mark_failed(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError> {
        self.update(key, execution_id, StoredState::Failed, now_unix_ms)
    }

    fn get(&self, key: &str) -> Result<Option<IdempotencyEntry>, ReliabilityStoreError> {
        let storage_key = format!("{IDEMPOTENCY_PREFIX}{key}");
        let Some(entry) = self.store.get(&storage_key).map_err(backend)? else {
            return Ok(None);
        };
        let stored: StoredEntry = decode(&entry.value).map_err(backend)?;
        Ok(Some(stored.entry()))
    }
}

fn backend(error: CoordinationError) -> ReliabilityStoreError {
    ReliabilityStoreError::new(error.to_string())
}
