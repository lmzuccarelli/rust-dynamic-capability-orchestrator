use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub const CURRENT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VersionedValue {
    pub version: u64,
    pub value: Value,
    #[serde(default)]
    pub updated_at_unix_ms: u128,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CasUpdate {
    pub key: String,
    pub expected: Option<u64>,
    pub value: Value,
}

pub trait CoordinationStore: Send + Sync {
    fn get(&self, key: &str) -> Result<Option<VersionedValue>, CoordinationError>;

    fn compare_and_set(
        &self,
        key: &str,
        expected: Option<u64>,
        value: Value,
    ) -> Result<VersionedValue, CoordinationError>;

    /// Apply several compare-and-set updates under one store transaction.
    fn compare_and_set_many(
        &self,
        updates: Vec<CasUpdate>,
    ) -> Result<Vec<VersionedValue>, CoordinationError>;

    fn delete(&self, key: &str, expected: u64) -> Result<(), CoordinationError>;

    fn scan(&self, prefix: &str) -> Result<Vec<(String, VersionedValue)>, CoordinationError>;

    /// Remove entries under `prefix` whose last update is older than the cutoff.
    fn prune_before(&self, prefix: &str, before_unix_ms: u128) -> Result<usize, CoordinationError>;
}

#[derive(Debug, Error)]
pub enum CoordinationError {
    #[error("coordination store I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("coordination store serialization failed: {0}")]
    Serialization(String),
    #[error("coordination compare-and-set conflict for key '{0}'")]
    Conflict(String),
    #[error("coordination store lock timed out")]
    LockTimeout,
    #[error("unsupported coordination schema version {found}; supported {supported}")]
    UnsupportedSchema { found: u32, supported: u32 },
    #[error("invalid coordination backup: {0}")]
    InvalidBackup(String),
    #[error("coordination backend failed: {0}")]
    Backend(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoreFile {
    #[serde(default)]
    schema_version: u32,
    #[serde(default)]
    entries: BTreeMap<String, VersionedValue>,
}

struct LockGuard {
    path: PathBuf,
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Local file-backed transactional map for multi-coordinator deployments on a
/// shared filesystem. Cross-process mutual exclusion uses an exclusive lock file;
/// state replacement uses write-to-temp plus atomic rename.
pub struct FileCoordinationStore {
    root: PathBuf,
    state_path: PathBuf,
    lock_path: PathBuf,
    lock_timeout: Duration,
    stale_lock_after: Duration,
}

impl FileCoordinationStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, CoordinationError> {
        Self::open_with_limits(root, Duration::from_secs(5), Duration::from_secs(30))
    }

    pub fn open_with_limits(
        root: impl AsRef<Path>,
        lock_timeout: Duration,
        stale_lock_after: Duration,
    ) -> Result<Self, CoordinationError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        let store = Self {
            state_path: root.join("state.json"),
            lock_path: root.join("state.lock"),
            root,
            lock_timeout,
            stale_lock_after,
        };
        {
            let _lock = store.lock()?;
            let mut state = store.load_state_unlocked()?;
            if state.schema_version == 0 {
                state.schema_version = CURRENT_SCHEMA_VERSION;
                store.write_state_unlocked(&state)?;
            } else if state.schema_version != CURRENT_SCHEMA_VERSION {
                return Err(CoordinationError::UnsupportedSchema {
                    found: state.schema_version,
                    supported: CURRENT_SCHEMA_VERSION,
                });
            } else if !store.state_path.exists() {
                store.write_state_unlocked(&state)?;
            }
        }
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn schema_version(&self) -> Result<u32, CoordinationError> {
        Ok(self.load_state_unlocked()?.schema_version)
    }

    pub fn backup(&self, destination: impl AsRef<Path>) -> Result<(), CoordinationError> {
        let _lock = self.lock()?;
        let state = self.load_state_unlocked()?;
        let bytes = serde_json::to_vec_pretty(&state)
            .map_err(|error| CoordinationError::Serialization(error.to_string()))?;
        fs::write(destination, bytes)?;
        Ok(())
    }

    pub fn restore(&self, source: impl AsRef<Path>) -> Result<(), CoordinationError> {
        let bytes = fs::read(source)?;
        let mut state: StoreFile = serde_json::from_slice(&bytes)
            .map_err(|error| CoordinationError::InvalidBackup(error.to_string()))?;
        if state.schema_version == 0 {
            state.schema_version = CURRENT_SCHEMA_VERSION;
        }
        if state.schema_version != CURRENT_SCHEMA_VERSION {
            return Err(CoordinationError::UnsupportedSchema {
                found: state.schema_version,
                supported: CURRENT_SCHEMA_VERSION,
            });
        }
        let _lock = self.lock()?;
        self.write_state_unlocked(&state)
    }

    fn lock(&self) -> Result<LockGuard, CoordinationError> {
        let started = Instant::now();
        loop {
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&self.lock_path)
            {
                Ok(mut file) => {
                    let _ = write!(
                        file,
                        "pid={} created_unix_ms={}",
                        std::process::id(),
                        unix_now_ms()
                    );
                    let _ = file.sync_all();
                    return Ok(LockGuard {
                        path: self.lock_path.clone(),
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    if let Ok(metadata) = fs::metadata(&self.lock_path) {
                        if metadata
                            .modified()
                            .ok()
                            .and_then(|modified| modified.elapsed().ok())
                            .is_some_and(|age| age > self.stale_lock_after)
                        {
                            let _ = fs::remove_file(&self.lock_path);
                            continue;
                        }
                    }
                    if started.elapsed() > self.lock_timeout {
                        return Err(CoordinationError::LockTimeout);
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(error) => return Err(CoordinationError::Io(error)),
            }
        }
    }

    fn load_state_unlocked(&self) -> Result<StoreFile, CoordinationError> {
        if !self.state_path.exists() {
            return Ok(StoreFile {
                schema_version: 0,
                entries: BTreeMap::new(),
            });
        }
        let bytes = fs::read(&self.state_path)?;
        serde_json::from_slice(&bytes)
            .map_err(|error| CoordinationError::Serialization(error.to_string()))
    }

    fn write_state_unlocked(&self, state: &StoreFile) -> Result<(), CoordinationError> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let temp_path = self.root.join(format!(
            ".state.tmp-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let bytes = serde_json::to_vec(state)
            .map_err(|error| CoordinationError::Serialization(error.to_string()))?;
        let write_result = (|| -> Result<(), std::io::Error> {
            let mut file = File::create(&temp_path)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temp_path, &self.state_path)?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = fs::remove_file(&temp_path);
        }
        write_result.map_err(CoordinationError::Io)
    }

    fn apply_updates(
        &self,
        state: &mut StoreFile,
        updates: Vec<CasUpdate>,
    ) -> Result<Vec<VersionedValue>, CoordinationError> {
        let mut keys = BTreeSet::new();
        for update in &updates {
            if !keys.insert(update.key.clone()) {
                return Err(CoordinationError::Backend(format!(
                    "duplicate compare-and-set key '{}'",
                    update.key
                )));
            }
        }
        for update in &updates {
            let current = state.entries.get(&update.key);
            let matches = match (update.expected, current) {
                (None, None) => true,
                (Some(expected), Some(current)) => current.version == expected,
                _ => false,
            };
            if !matches {
                return Err(CoordinationError::Conflict(update.key.clone()));
            }
        }

        let now = unix_now_ms();
        let mut results = Vec::with_capacity(updates.len());
        for update in updates {
            let version = state
                .entries
                .get(&update.key)
                .map_or(1, |current| current.version.saturating_add(1));
            let stored = VersionedValue {
                version,
                value: update.value,
                updated_at_unix_ms: now,
            };
            state.entries.insert(update.key, stored.clone());
            results.push(stored);
        }
        Ok(results)
    }
}

impl CoordinationStore for FileCoordinationStore {
    fn get(&self, key: &str) -> Result<Option<VersionedValue>, CoordinationError> {
        Ok(self.load_state_unlocked()?.entries.get(key).cloned())
    }

    fn compare_and_set(
        &self,
        key: &str,
        expected: Option<u64>,
        value: Value,
    ) -> Result<VersionedValue, CoordinationError> {
        let _lock = self.lock()?;
        let mut state = self.load_state_unlocked()?;
        normalize_schema(&mut state)?;
        let results = self.apply_updates(
            &mut state,
            vec![CasUpdate {
                key: key.to_owned(),
                expected,
                value,
            }],
        )?;
        self.write_state_unlocked(&state)?;
        Ok(results.into_iter().next().expect("one update"))
    }

    fn compare_and_set_many(
        &self,
        updates: Vec<CasUpdate>,
    ) -> Result<Vec<VersionedValue>, CoordinationError> {
        let _lock = self.lock()?;
        let mut state = self.load_state_unlocked()?;
        normalize_schema(&mut state)?;
        let results = self.apply_updates(&mut state, updates)?;
        self.write_state_unlocked(&state)?;
        Ok(results)
    }

    fn delete(&self, key: &str, expected: u64) -> Result<(), CoordinationError> {
        let _lock = self.lock()?;
        let mut state = self.load_state_unlocked()?;
        normalize_schema(&mut state)?;
        let current = state.entries.get(key);
        if current.map(|current| current.version) != Some(expected) {
            return Err(CoordinationError::Conflict(key.to_owned()));
        }
        state.entries.remove(key);
        self.write_state_unlocked(&state)
    }

    fn scan(&self, prefix: &str) -> Result<Vec<(String, VersionedValue)>, CoordinationError> {
        Ok(self
            .load_state_unlocked()?
            .entries
            .into_iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .collect())
    }

    fn prune_before(&self, prefix: &str, before_unix_ms: u128) -> Result<usize, CoordinationError> {
        let _lock = self.lock()?;
        let mut state = self.load_state_unlocked()?;
        normalize_schema(&mut state)?;
        let before = state.entries.len();
        state.entries.retain(|key, entry| {
            !key.starts_with(prefix) || entry.updated_at_unix_ms >= before_unix_ms
        });
        let removed = before.saturating_sub(state.entries.len());
        if removed > 0 {
            self.write_state_unlocked(&state)?;
        }
        Ok(removed)
    }
}

fn normalize_schema(state: &mut StoreFile) -> Result<(), CoordinationError> {
    if state.schema_version == 0 {
        state.schema_version = CURRENT_SCHEMA_VERSION;
        return Ok(());
    }
    if state.schema_version != CURRENT_SCHEMA_VERSION {
        return Err(CoordinationError::UnsupportedSchema {
            found: state.schema_version,
            supported: CURRENT_SCHEMA_VERSION,
        });
    }
    Ok(())
}

pub(crate) fn unix_now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Value, CoordinationError> {
    serde_json::to_value(value).map_err(|error| CoordinationError::Serialization(error.to_string()))
}

pub(crate) fn decode<T: for<'de> Deserialize<'de>>(value: &Value) -> Result<T, CoordinationError> {
    serde_json::from_value(value.clone())
        .map_err(|error| CoordinationError::Serialization(error.to_string()))
}
