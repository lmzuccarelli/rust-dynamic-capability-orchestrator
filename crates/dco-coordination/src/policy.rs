use std::sync::Arc;

use dco_security::{
    PolicyChangeRecord, PolicyChangeStore, PolicyChangeStoreError, PolicySnapshotStore,
    PolicySnapshotStoreError, VersionedPolicyRecord,
};

use crate::store::{decode, encode, CoordinationError, CoordinationStore};

const POLICY_SNAPSHOT_KEY: &str = "policy:active";
const POLICY_CHANGE_PREFIX: &str = "proposal:";
const MAX_CAS_ATTEMPTS: usize = 32;

/// Shared-store active policy snapshot with atomic generation compare-and-swap.
pub struct SharedPolicySnapshotStore {
    store: Arc<dyn CoordinationStore>,
}

impl SharedPolicySnapshotStore {
    pub fn new(store: Arc<dyn CoordinationStore>) -> Self {
        Self { store }
    }
}

impl PolicySnapshotStore for SharedPolicySnapshotStore {
    fn load(&self) -> Result<Option<VersionedPolicyRecord>, PolicySnapshotStoreError> {
        let Some(entry) = self
            .store
            .get(POLICY_SNAPSHOT_KEY)
            .map_err(snapshot_backend)?
        else {
            return Ok(None);
        };
        decode(&entry.value).map(Some).map_err(snapshot_backend)
    }

    fn initialize(
        &self,
        initial: VersionedPolicyRecord,
    ) -> Result<VersionedPolicyRecord, PolicySnapshotStoreError> {
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self
                .store
                .get(POLICY_SNAPSHOT_KEY)
                .map_err(snapshot_backend)?;
            if let Some(entry) = entry {
                return decode(&entry.value).map_err(snapshot_backend);
            }
            let value = encode(&initial).map_err(snapshot_backend)?;
            match self.store.compare_and_set(POLICY_SNAPSHOT_KEY, None, value) {
                Ok(_) => return Ok(initial),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(snapshot_backend(error)),
            }
        }
        Err(PolicySnapshotStoreError::Backend(
            "policy snapshot initialization retries exhausted".to_owned(),
        ))
    }

    fn compare_and_swap(
        &self,
        expected_version: u64,
        next: VersionedPolicyRecord,
    ) -> Result<(), PolicySnapshotStoreError> {
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self
                .store
                .get(POLICY_SNAPSHOT_KEY)
                .map_err(snapshot_backend)?;
            let Some(entry) = entry else {
                return Err(PolicySnapshotStoreError::RevisionConflict);
            };
            let current: VersionedPolicyRecord = decode(&entry.value).map_err(snapshot_backend)?;
            if current.version != expected_version {
                return Err(PolicySnapshotStoreError::RevisionConflict);
            }
            let value = encode(&next).map_err(snapshot_backend)?;
            match self
                .store
                .compare_and_set(POLICY_SNAPSHOT_KEY, Some(entry.version), value)
            {
                Ok(_) => return Ok(()),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(snapshot_backend(error)),
            }
        }
        Err(PolicySnapshotStoreError::RevisionConflict)
    }
}

/// Shared-store governance proposal ledger with revision CAS.
pub struct SharedPolicyChangeStore {
    store: Arc<dyn CoordinationStore>,
}

impl SharedPolicyChangeStore {
    pub fn new(store: Arc<dyn CoordinationStore>) -> Self {
        Self { store }
    }
}

impl PolicyChangeStore for SharedPolicyChangeStore {
    fn create(&self, record: PolicyChangeRecord) -> Result<(), PolicyChangeStoreError> {
        let key = format!("{POLICY_CHANGE_PREFIX}{}", record.proposal_id);
        let value = encode(&record).map_err(change_backend)?;
        match self.store.compare_and_set(&key, None, value) {
            Ok(_) => Ok(()),
            Err(CoordinationError::Conflict(_)) => Err(PolicyChangeStoreError::AlreadyExists),
            Err(error) => Err(change_backend(error)),
        }
    }

    fn get(&self, proposal_id: &str) -> Result<Option<PolicyChangeRecord>, PolicyChangeStoreError> {
        let key = format!("{POLICY_CHANGE_PREFIX}{proposal_id}");
        let Some(entry) = self.store.get(&key).map_err(change_backend)? else {
            return Ok(None);
        };
        decode(&entry.value).map(Some).map_err(change_backend)
    }

    fn list(&self) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
        self.store
            .scan(POLICY_CHANGE_PREFIX)
            .map_err(change_backend)?
            .into_iter()
            .map(|(_, entry)| decode(&entry.value).map_err(change_backend))
            .collect()
    }

    fn compare_and_swap(
        &self,
        proposal_id: &str,
        expected_revision: u64,
        next: PolicyChangeRecord,
    ) -> Result<(), PolicyChangeStoreError> {
        let key = format!("{POLICY_CHANGE_PREFIX}{proposal_id}");
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self.store.get(&key).map_err(change_backend)?;
            let Some(entry) = entry else {
                return Err(PolicyChangeStoreError::NotFound);
            };
            let current: PolicyChangeRecord = decode(&entry.value).map_err(change_backend)?;
            if current.revision != expected_revision {
                return Err(PolicyChangeStoreError::RevisionConflict);
            }
            let value = encode(&next).map_err(change_backend)?;
            match self.store.compare_and_set(&key, Some(entry.version), value) {
                Ok(_) => return Ok(()),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(change_backend(error)),
            }
        }
        Err(PolicyChangeStoreError::RevisionConflict)
    }
}

fn snapshot_backend(error: CoordinationError) -> PolicySnapshotStoreError {
    PolicySnapshotStoreError::Backend(error.to_string())
}

fn change_backend(error: CoordinationError) -> PolicyChangeStoreError {
    PolicyChangeStoreError::Backend(error.to_string())
}
