use std::sync::Arc;
use std::time::Duration;

use dco_runtime::{
    ExecutionLease, ExecutionLeaseStore, LeaseAcquireOutcome, ReliabilityStoreError,
};
use serde::{Deserialize, Serialize};

use crate::store::{decode, encode, CoordinationError, CoordinationStore};

const LEASE_PREFIX: &str = "lease:";
const MAX_CAS_ATTEMPTS: usize = 32;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct LeaseState {
    active: Option<LeaseRecord>,
    last_fencing_token: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LeaseRecord {
    owner_id: String,
    expires_at_unix_ms: u128,
    fencing_token: u64,
}

impl LeaseRecord {
    fn as_lease(&self, resource_id: &str) -> ExecutionLease {
        ExecutionLease {
            resource_id: resource_id.to_owned(),
            owner_id: self.owner_id.clone(),
            expires_at_unix_ms: self.expires_at_unix_ms,
            fencing_token: self.fencing_token,
        }
    }
}

/// Shared-store lease adapter with atomic CAS and monotonic fencing tokens.
pub struct SharedExecutionLeaseStore {
    store: Arc<dyn CoordinationStore>,
}

impl SharedExecutionLeaseStore {
    pub fn new(store: Arc<dyn CoordinationStore>) -> Self {
        Self { store }
    }
}

impl ExecutionLeaseStore for SharedExecutionLeaseStore {
    fn acquire(
        &self,
        resource_id: &str,
        owner_id: &str,
        now_unix_ms: u128,
        ttl: Duration,
    ) -> Result<LeaseAcquireOutcome, ReliabilityStoreError> {
        if ttl.is_zero() {
            return Err(ReliabilityStoreError::new(
                "lease TTL must be greater than zero",
            ));
        }
        if resource_id.trim().is_empty() || owner_id.trim().is_empty() {
            return Err(ReliabilityStoreError::new(
                "lease resource and owner must be non-empty",
            ));
        }
        let key = format!("{LEASE_PREFIX}{resource_id}");
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self.store.get(&key).map_err(backend)?;
            let mut state: LeaseState = entry
                .as_ref()
                .map(|entry| decode(&entry.value))
                .transpose()
                .map_err(backend)?
                .unwrap_or_default();
            if let Some(active) = &state.active {
                if active.expires_at_unix_ms > now_unix_ms {
                    return Ok(LeaseAcquireOutcome::Held(active.as_lease(resource_id)));
                }
            }
            let fencing_token = state.last_fencing_token.saturating_add(1);
            let active = LeaseRecord {
                owner_id: owner_id.to_owned(),
                expires_at_unix_ms: now_unix_ms.saturating_add(ttl.as_millis()),
                fencing_token,
            };
            state.active = Some(active.clone());
            state.last_fencing_token = fencing_token;
            let value = encode(&state).map_err(backend)?;
            match self
                .store
                .compare_and_set(&key, entry.as_ref().map(|entry| entry.version), value)
            {
                Ok(_) => return Ok(LeaseAcquireOutcome::Acquired(active.as_lease(resource_id))),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(backend(error)),
            }
        }
        Err(ReliabilityStoreError::new(
            "lease acquisition compare-and-set retries exhausted",
        ))
    }

    fn renew(
        &self,
        lease: &ExecutionLease,
        now_unix_ms: u128,
        ttl: Duration,
    ) -> Result<Option<ExecutionLease>, ReliabilityStoreError> {
        if ttl.is_zero() {
            return Err(ReliabilityStoreError::new(
                "lease TTL must be greater than zero",
            ));
        }
        let key = format!("{LEASE_PREFIX}{}", lease.resource_id);
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self.store.get(&key).map_err(backend)?;
            let Some(entry) = entry else {
                return Ok(None);
            };
            let mut state: LeaseState = decode(&entry.value).map_err(backend)?;
            let Some(active) = &state.active else {
                return Ok(None);
            };
            if active.owner_id != lease.owner_id
                || active.fencing_token != lease.fencing_token
                || active.expires_at_unix_ms <= now_unix_ms
            {
                return Ok(None);
            }
            let renewed = LeaseRecord {
                owner_id: active.owner_id.clone(),
                expires_at_unix_ms: now_unix_ms.saturating_add(ttl.as_millis()),
                fencing_token: active.fencing_token,
            };
            state.active = Some(renewed.clone());
            let value = encode(&state).map_err(backend)?;
            match self.store.compare_and_set(&key, Some(entry.version), value) {
                Ok(_) => return Ok(Some(renewed.as_lease(&lease.resource_id))),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(backend(error)),
            }
        }
        Err(ReliabilityStoreError::new(
            "lease renewal compare-and-set retries exhausted",
        ))
    }

    fn release(&self, lease: &ExecutionLease) -> Result<bool, ReliabilityStoreError> {
        let key = format!("{LEASE_PREFIX}{}", lease.resource_id);
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self.store.get(&key).map_err(backend)?;
            let Some(entry) = entry else {
                return Ok(false);
            };
            let mut state: LeaseState = decode(&entry.value).map_err(backend)?;
            let matches = state.active.as_ref().is_some_and(|active| {
                active.owner_id == lease.owner_id && active.fencing_token == lease.fencing_token
            });
            if !matches {
                return Ok(false);
            }
            state.active = None;
            let value = encode(&state).map_err(backend)?;
            match self.store.compare_and_set(&key, Some(entry.version), value) {
                Ok(_) => return Ok(true),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(backend(error)),
            }
        }
        Err(ReliabilityStoreError::new(
            "lease release compare-and-set retries exhausted",
        ))
    }
}

fn backend(error: CoordinationError) -> ReliabilityStoreError {
    ReliabilityStoreError::new(error.to_string())
}
