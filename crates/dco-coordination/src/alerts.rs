use std::collections::BTreeMap;
use std::sync::Arc;

use dco_security::{PolicyGovernanceHealthEvent, PolicyGovernanceHealthEventSink};

use crate::store::{decode, encode, CoordinationError, CoordinationStore};

const ALERTS_KEY: &str = "alerts:active";
const MAX_CAS_ATTEMPTS: usize = 32;

/// Shared-store active alert set. Synchronization atomically replaces the full
/// set so cleared conditions disappear and duplicate dedupe keys collapse.
pub struct SharedPolicyGovernanceHealthEventSink {
    store: Arc<dyn CoordinationStore>,
}

impl SharedPolicyGovernanceHealthEventSink {
    pub fn new(store: Arc<dyn CoordinationStore>) -> Self {
        Self { store }
    }

    pub fn active_events(&self) -> Result<Vec<PolicyGovernanceHealthEvent>, String> {
        let Some(entry) = self.store.get(ALERTS_KEY).map_err(backend)? else {
            return Ok(Vec::new());
        };
        decode(&entry.value).map_err(backend)
    }
}

impl PolicyGovernanceHealthEventSink for SharedPolicyGovernanceHealthEventSink {
    fn synchronize(
        &self,
        _observed_at_unix_ms: u128,
        active_events: &[PolicyGovernanceHealthEvent],
    ) -> Result<(), String> {
        let mut deduped = BTreeMap::new();
        for event in active_events {
            deduped.insert(event.dedupe_key.clone(), event.clone());
        }
        let active: Vec<PolicyGovernanceHealthEvent> = deduped.into_values().collect();
        let value = encode(&active).map_err(backend)?;
        for _ in 0..MAX_CAS_ATTEMPTS {
            let entry = self.store.get(ALERTS_KEY).map_err(backend)?;
            match self.store.compare_and_set(
                ALERTS_KEY,
                entry.as_ref().map(|entry| entry.version),
                value.clone(),
            ) {
                Ok(_) => return Ok(()),
                Err(CoordinationError::Conflict(_)) => continue,
                Err(error) => return Err(backend(error)),
            }
        }
        Err("alert synchronization compare-and-set retries exhausted".to_owned())
    }
}

fn backend(error: CoordinationError) -> String {
    error.to_string()
}
