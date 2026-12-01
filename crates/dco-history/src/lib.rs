//! Execution-history storage adapters for DCO.
//!
//! The runtime defines the record and storage contract. This crate supplies
//! simple local adapters without coupling orchestration to a database vendor.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use dco_security::{
    HealthEventJournalRecoveryAccessError, HealthEventJournalRecoveryAccessRequest,
    HealthEventJournalRecoveryAction, HealthEventJournalRecoveryAuditEvent,
    HealthEventJournalRecoveryAuditFailure, HealthEventJournalRecoveryAuditMode,
    HealthEventJournalRecoveryAuditOutcome, HealthEventJournalRecoveryAuditRestoreMode,
    HealthEventJournalRecoveryAuditSink, HealthEventJournalRecoveryAuthorizer, PolicyAuditEvent,
    PolicyAuditSink, PolicyChangeRecord, PolicyChangeStore, PolicyChangeStoreError,
    PolicyGovernanceActor, PolicyGovernanceHealthEvent, PolicyGovernanceHealthEventSink,
    PolicyGovernanceHealthEventTransition, PolicyGovernanceHealthEventTransitionKind,
    PolicySnapshotStore, PolicySnapshotStoreError, VersionedPolicyRecord,
};

use dco_runtime::{
    ExecutionLease, ExecutionLeaseStore, ExecutionRecord, ExecutionStore, ExecutionStoreError,
    IdempotencyEntry, IdempotencyReservation, IdempotencyState, IdempotencyStore,
    LeaseAcquireOutcome, ReliabilityStoreError, RemoteExecutionOutcome, RemoteExecutionState,
    RemoteExecutionStatusRequest, WorkerDescriptor, WorkerDirectory, WorkerDirectoryError,
    WorkerExecutionLedger, WorkerExecutionLedgerError, WorkerExecutionLedgerRecord,
    WorkflowJournalFenceError, WorkflowJournalRecord, WorkflowJournalStore, WorkflowNodeRecord,
    WorkflowNodeStatus,
};

/// Process-local audit sink for tests and development. Production hosts should
/// provide a durable, access-controlled sink with retention and integrity controls.
#[derive(Debug, Default)]
pub struct InMemoryPolicyAuditSink {
    events: Mutex<Vec<PolicyAuditEvent>>,
}

impl InMemoryPolicyAuditSink {
    pub fn events(&self) -> Result<Vec<PolicyAuditEvent>, String> {
        self.events
            .lock()
            .map(|events| events.clone())
            .map_err(|error| error.to_string())
    }
}

/// Process-local idempotent health-event sink for tests and development.
/// Production hosts should implement the same atomic synchronization contract
/// using their durable alerting/event infrastructure.
#[derive(Debug, Default)]
pub struct InMemoryPolicyGovernanceHealthEventSink {
    state: Mutex<InMemoryHealthEventState>,
}

#[derive(Debug, Default)]
struct InMemoryHealthEventState {
    active: BTreeMap<String, PolicyGovernanceHealthEvent>,
    transitions: Vec<PolicyGovernanceHealthEventTransition>,
}

impl InMemoryPolicyGovernanceHealthEventSink {
    pub fn active_events(&self) -> Result<Vec<PolicyGovernanceHealthEvent>, String> {
        self.state
            .lock()
            .map(|state| state.active.values().cloned().collect())
            .map_err(|error| error.to_string())
    }

    pub fn transitions(&self) -> Result<Vec<PolicyGovernanceHealthEventTransition>, String> {
        self.state
            .lock()
            .map(|state| state.transitions.clone())
            .map_err(|error| error.to_string())
    }
}

impl PolicyGovernanceHealthEventSink for InMemoryPolicyGovernanceHealthEventSink {
    fn synchronize(
        &self,
        observed_at_unix_ms: u128,
        active_events: &[PolicyGovernanceHealthEvent],
    ) -> Result<(), String> {
        let mut next = BTreeMap::new();
        for event in active_events {
            if next
                .insert(event.dedupe_key.clone(), event.clone())
                .is_some()
            {
                return Err(format!(
                    "duplicate health-event dedupe key '{}'",
                    event.dedupe_key
                ));
            }
        }

        let mut state = self.state.lock().map_err(|error| error.to_string())?;

        let resolved: Vec<_> = state
            .active
            .iter()
            .filter(|(key, _)| !next.contains_key(*key))
            .map(|(_, event)| event.clone())
            .collect();
        let detected: Vec<_> = next
            .iter()
            .filter(|(key, _)| !state.active.contains_key(*key))
            .map(|(_, event)| event.clone())
            .collect();

        for event in resolved {
            state
                .transitions
                .push(PolicyGovernanceHealthEventTransition {
                    kind: PolicyGovernanceHealthEventTransitionKind::Resolved,
                    event,
                    transitioned_at_unix_ms: observed_at_unix_ms,
                });
        }
        for event in detected {
            state
                .transitions
                .push(PolicyGovernanceHealthEventTransition {
                    kind: PolicyGovernanceHealthEventTransitionKind::Detected,
                    event,
                    transitioned_at_unix_ms: observed_at_unix_ms,
                });
        }

        state.active = next;
        Ok(())
    }
}

/// Durable, append-only local health-event sink.
///
/// Each successful synchronization writes one complete active-set snapshot
/// together with its detected/resolved transitions. This adapter is intended
/// for a single process and a single open instance; it is not a multi-writer
/// distributed alert coordinator.
#[derive(Debug)]
pub struct JsonlPolicyGovernanceHealthEventSink {
    path: PathBuf,
    state: Mutex<JsonlHealthEventState>,
}

trait HealthEventJournalWriter: Write + Send + std::fmt::Debug {
    fn sync_data(&mut self) -> io::Result<()>;
}

impl HealthEventJournalWriter for File {
    fn sync_data(&mut self) -> io::Result<()> {
        File::sync_data(self)
    }
}

#[derive(Debug)]
struct JsonlHealthEventState {
    writer: Box<dyn HealthEventJournalWriter>,
    active: BTreeMap<String, PolicyGovernanceHealthEvent>,
    transitions: Vec<PolicyGovernanceHealthEventTransition>,
    chained_entries: u64,
    last_hash: Option<String>,
    poisoned: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct JsonlHealthEventEntry {
    observed_at_unix_ms: u128,
    active_events: Vec<PolicyGovernanceHealthEvent>,
    transitions: Vec<PolicyGovernanceHealthEventTransition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entry_hash: Option<String>,
}

#[derive(Serialize)]
struct HealthEventHashPayload<'a> {
    schema_version: u32,
    sequence: u64,
    previous_hash: &'a str,
    observed_at_unix_ms: u128,
    active_events: &'a [PolicyGovernanceHealthEvent],
    transitions: &'a [PolicyGovernanceHealthEventTransition],
}

const HEALTH_EVENT_JOURNAL_SCHEMA_VERSION: u32 = 1;
const HEALTH_EVENT_GENESIS_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// Read-only result of verifying a health-event journal's integrity chain.
///
/// Legacy entries written before Phase 4.16 remain readable but are not
/// cryptographically covered. New chained entries are verified in sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalIntegrityReport {
    pub total_entries: u64,
    pub legacy_entries: u64,
    pub chained_entries: u64,
    pub final_hash: Option<String>,
    /// Verified chain heads, indexed by one-based chain sequence minus one.
    /// These allow an external anchor to prove that a journal still contains
    /// the exact prefix previously committed to the independent anchor store.
    pub checkpoints: Vec<HealthEventJournalCheckpoint>,
}

/// A verified SHA-256 chain checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalCheckpoint {
    pub sequence: u64,
    pub entry_hash: String,
}

/// A host-managed external commitment to a journal chain head.
///
/// Store this record outside the journal's trust boundary (for example, in an
/// independently access-controlled database or immutable audit service).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalAnchor {
    pub journal_id: String,
    pub chained_entries: u64,
    pub final_hash: String,
}

/// Compare-and-swap contract for an independently protected journal anchor.
///
/// Production implementations must persist atomically and protect the anchor
/// from the same principals that can modify the JSONL journal.
pub trait HealthEventJournalAnchorStore: Send + Sync {
    fn load(&self, journal_id: &str) -> Result<Option<HealthEventJournalAnchor>, String>;

    fn compare_and_set(
        &self,
        journal_id: &str,
        expected: Option<&HealthEventJournalAnchor>,
        next: HealthEventJournalAnchor,
    ) -> Result<(), String>;
}

/// Result of checking a journal against its external anchor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalAnchorVerification {
    pub anchor: HealthEventJournalAnchor,
    pub integrity: HealthEventJournalIntegrityReport,
    /// Number of valid chained entries after the externally anchored prefix.
    pub unanchored_entries: u64,
}

/// Read-only classification of a health-event journal for operator recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthEventJournalRecoveryStatus {
    /// The journal matches the external anchor exactly.
    Verified,
    /// The anchored prefix matches; newer valid entries still need operator review.
    VerifiedWithUnanchoredEntries,
    /// The chain is valid, but no external anchor exists for this journal ID.
    NoExternalAnchor,
    /// Only legacy, unchained entries exist; they cannot be checked against an anchor.
    LegacyOnly,
    /// Integrity or anchor verification failed. The journal must not be restored automatically.
    Rejected,
}

/// Read-only assessment of a current journal or candidate backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalRecoveryAssessment {
    pub journal_id: String,
    pub status: HealthEventJournalRecoveryStatus,
    pub anchor: Option<HealthEventJournalAnchor>,
    pub integrity: Option<HealthEventJournalIntegrityReport>,
    pub unanchored_entries: Option<u64>,
    pub issue: Option<String>,
}

/// Policy for handling valid entries written after the last external anchor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnanchoredJournalEntryPolicy {
    /// Refuse restoration unless the journal head exactly matches the anchor.
    Reject,
    /// Preserve the valid suffix and return its size for explicit operator review.
    PreserveAndReport,
}

/// A restored journal together with the verification evidence for its source.
#[derive(Debug)]
pub struct AnchoredHealthEventJournalRestore {
    pub sink: JsonlPolicyGovernanceHealthEventSink,
    pub verification: HealthEventJournalAnchorVerification,
}

/// Restored state after parsing and verifying the complete journal.
struct RestoredHealthEventJournal {
    active: BTreeMap<String, PolicyGovernanceHealthEvent>,
    transitions: Vec<PolicyGovernanceHealthEventTransition>,
    chained_entries: u64,
    last_hash: Option<String>,
    integrity: HealthEventJournalIntegrityReport,
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, bytes);
    let mut output = String::with_capacity(digest.as_ref().len() * 2);
    for byte in digest.as_ref() {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn health_event_entry_hash(
    sequence: u64,
    previous_hash: &str,
    observed_at_unix_ms: u128,
    active_events: &[PolicyGovernanceHealthEvent],
    transitions: &[PolicyGovernanceHealthEventTransition],
) -> Result<String, ExecutionStoreError> {
    let payload = HealthEventHashPayload {
        schema_version: HEALTH_EVENT_JOURNAL_SCHEMA_VERSION,
        sequence,
        previous_hash,
        observed_at_unix_ms,
        active_events,
        transitions,
    };
    let bytes = serde_json::to_vec(&payload)
        .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
    Ok(sha256_hex(&bytes))
}

fn scan_health_event_journal(
    path: &Path,
) -> Result<RestoredHealthEventJournal, ExecutionStoreError> {
    let mut active = BTreeMap::new();
    let mut transitions = Vec::new();
    let mut legacy_entries = 0_u64;
    let mut chained_entries = 0_u64;
    let mut last_hash: Option<String> = None;
    let mut checkpoints = Vec::new();
    let mut total_entries = 0_u64;

    if path.exists() {
        let file = File::open(path).map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        for (line_index, line) in BufReader::new(file).lines().enumerate() {
            let line = line.map_err(|error| ExecutionStoreError::new(error.to_string()))?;
            if line.trim().is_empty() {
                continue;
            }
            total_entries += 1;
            let entry: JsonlHealthEventEntry = serde_json::from_str(&line).map_err(|error| {
                ExecutionStoreError::new(format!(
                    "invalid health-event journal entry at line {}: {error}",
                    line_index + 1
                ))
            })?;

            let integrity_fields = [
                entry.schema_version.is_some(),
                entry.sequence.is_some(),
                entry.previous_hash.is_some(),
                entry.entry_hash.is_some(),
            ];
            if integrity_fields.iter().all(|present| !present) {
                if chained_entries > 0 {
                    return Err(ExecutionStoreError::new(format!(
                        "legacy entry appears after integrity chain began at line {}",
                        line_index + 1
                    )));
                }
                legacy_entries += 1;
            } else {
                if !integrity_fields.iter().all(|present| *present) {
                    return Err(ExecutionStoreError::new(format!(
                        "incomplete integrity metadata at line {}",
                        line_index + 1
                    )));
                }
                let schema_version = entry.schema_version.expect("checked above");
                let sequence = entry.sequence.expect("checked above");
                let previous_hash = entry.previous_hash.as_deref().expect("checked above");
                let entry_hash = entry.entry_hash.as_deref().expect("checked above");

                if schema_version != HEALTH_EVENT_JOURNAL_SCHEMA_VERSION {
                    return Err(ExecutionStoreError::new(format!(
                        "unsupported health-event journal schema version {schema_version} at line {}",
                        line_index + 1
                    )));
                }
                let expected_sequence = chained_entries + 1;
                if sequence != expected_sequence {
                    return Err(ExecutionStoreError::new(format!(
                        "health-event journal sequence mismatch at line {}: expected {expected_sequence}, found {sequence}",
                        line_index + 1
                    )));
                }
                let expected_previous = last_hash.as_deref().unwrap_or(HEALTH_EVENT_GENESIS_HASH);
                if previous_hash != expected_previous {
                    return Err(ExecutionStoreError::new(format!(
                        "health-event journal previous-hash mismatch at line {}",
                        line_index + 1
                    )));
                }
                let calculated = health_event_entry_hash(
                    sequence,
                    previous_hash,
                    entry.observed_at_unix_ms,
                    &entry.active_events,
                    &entry.transitions,
                )?;
                if calculated != entry_hash {
                    return Err(ExecutionStoreError::new(format!(
                        "health-event journal entry hash mismatch at line {}",
                        line_index + 1
                    )));
                }
                chained_entries += 1;
                last_hash = Some(calculated.clone());
                checkpoints.push(HealthEventJournalCheckpoint {
                    sequence: chained_entries,
                    entry_hash: calculated,
                });
            }

            let mut restored_active = BTreeMap::new();
            for event in entry.active_events {
                if restored_active
                    .insert(event.dedupe_key.clone(), event)
                    .is_some()
                {
                    return Err(ExecutionStoreError::new(format!(
                        "duplicate health-event key in journal snapshot at line {}",
                        line_index + 1
                    )));
                }
            }
            active = restored_active;
            transitions.extend(entry.transitions);
        }
    }

    let integrity = HealthEventJournalIntegrityReport {
        total_entries,
        legacy_entries,
        chained_entries,
        final_hash: last_hash.clone(),
        checkpoints,
    };
    Ok(RestoredHealthEventJournal {
        active,
        transitions,
        chained_entries,
        last_hash,
        integrity,
    })
}

fn read_health_event_journal(
    path: &Path,
) -> Result<RestoredHealthEventJournal, ExecutionStoreError> {
    scan_health_event_journal(path)
}

impl JsonlPolicyGovernanceHealthEventSink {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionStoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)
                .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        }

        let restored = read_health_event_journal(&path)?;

        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|error| ExecutionStoreError::new(error.to_string()))?;

        Ok(Self {
            path,
            state: Mutex::new(JsonlHealthEventState {
                writer: Box::new(writer),
                active: restored.active,
                transitions: restored.transitions,
                chained_entries: restored.chained_entries,
                last_hash: restored.last_hash,
                poisoned: false,
            }),
        })
    }

    /// Verify the complete journal without mutating it.
    ///
    /// Legacy pre-Phase-4.16 entries are reported but cannot be authenticated
    /// by the new hash chain. Every chained entry is checked for sequence,
    /// predecessor, schema, and SHA-256 payload consistency.
    pub fn verify_integrity(
        path: impl AsRef<Path>,
    ) -> Result<HealthEventJournalIntegrityReport, ExecutionStoreError> {
        Ok(scan_health_event_journal(path.as_ref())?.integrity)
    }

    /// Flush and synchronize the source journal before copying it to a new file.
    /// The destination must not already exist; the source is never modified.
    pub fn backup_to(&self, backup_path: impl AsRef<Path>) -> Result<(), String> {
        let backup_path = backup_path.as_ref();
        if backup_path == self.path {
            return Err("backup destination must differ from the source journal".to_owned());
        }
        if backup_path.exists() {
            return Err("backup destination already exists".to_owned());
        }

        let mut state = self.state.lock().map_err(|error| error.to_string())?;
        if state.poisoned {
            return Err(
                "cannot back up a poisoned health-event journal; reopen it first".to_owned(),
            );
        }
        state.writer.flush().map_err(|error| error.to_string())?;
        state
            .writer
            .sync_data()
            .map_err(|error| error.to_string())?;

        if let Some(parent) = backup_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }

        let result = (|| -> io::Result<()> {
            let mut source = File::open(&self.path)?;
            let mut backup = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(backup_path)?;
            io::copy(&mut source, &mut backup)?;
            backup.flush()?;
            backup.sync_all()
        })();

        if let Err(error) = result {
            let _ = fs::remove_file(backup_path);
            return Err(error.to_string());
        }
        Ok(())
    }

    /// Validate and restore a backup into a new destination file.
    /// Existing destinations are never overwritten.
    pub fn restore_from_backup(
        backup_path: impl AsRef<Path>,
        destination_path: impl AsRef<Path>,
    ) -> Result<Self, ExecutionStoreError> {
        let backup_path = backup_path.as_ref();
        let destination_path = destination_path.as_ref();

        if !backup_path.is_file() {
            return Err(ExecutionStoreError::new(
                "health-event backup does not exist or is not a regular file",
            ));
        }
        if destination_path.exists() {
            return Err(ExecutionStoreError::new(
                "restore destination already exists",
            ));
        }
        if backup_path == destination_path {
            return Err(ExecutionStoreError::new(
                "restore destination must differ from the backup",
            ));
        }

        read_health_event_journal(backup_path)?;

        if let Some(parent) = destination_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)
                .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        }

        let copy_result = (|| -> io::Result<()> {
            let mut source = File::open(backup_path)?;
            let mut destination = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(destination_path)?;
            io::copy(&mut source, &mut destination)?;
            destination.flush()?;
            destination.sync_all()
        })();

        if let Err(error) = copy_result {
            let _ = fs::remove_file(destination_path);
            return Err(ExecutionStoreError::new(error.to_string()));
        }

        Self::open(destination_path)
    }

    /// Write a new compacted snapshot containing the current active alerts and
    /// only transitions at or after the retention cutoff. The source is retained.
    pub fn write_retained_copy(
        &self,
        destination_path: impl AsRef<Path>,
        retain_transitions_since_unix_ms: u128,
        checkpoint_observed_at_unix_ms: u128,
    ) -> Result<(), String> {
        let destination_path = destination_path.as_ref();
        if destination_path == self.path {
            return Err("retained-copy destination must differ from the source journal".to_owned());
        }
        if destination_path.exists() {
            return Err("retained-copy destination already exists".to_owned());
        }

        let mut state = self.state.lock().map_err(|error| error.to_string())?;
        if state.poisoned {
            return Err(
                "cannot compact a poisoned health-event journal; reopen it first".to_owned(),
            );
        }
        state.writer.flush().map_err(|error| error.to_string())?;
        state
            .writer
            .sync_data()
            .map_err(|error| error.to_string())?;

        let active_events: Vec<_> = state.active.values().cloned().collect();
        let transitions: Vec<_> = state
            .transitions
            .iter()
            .filter(|transition| {
                transition.transitioned_at_unix_ms >= retain_transitions_since_unix_ms
            })
            .cloned()
            .collect();
        // A retained copy is a new, compacted journal with its own genesis.
        let sequence = 1;
        let previous_hash = HEALTH_EVENT_GENESIS_HASH.to_owned();
        let entry_hash = health_event_entry_hash(
            sequence,
            &previous_hash,
            checkpoint_observed_at_unix_ms,
            &active_events,
            &transitions,
        )
        .map_err(|error| error.to_string())?;
        let entry = JsonlHealthEventEntry {
            observed_at_unix_ms: checkpoint_observed_at_unix_ms,
            active_events,
            transitions,
            schema_version: Some(HEALTH_EVENT_JOURNAL_SCHEMA_VERSION),
            sequence: Some(sequence),
            previous_hash: Some(previous_hash),
            entry_hash: Some(entry_hash),
        };
        let bytes = serde_json::to_vec(&entry).map_err(|error| error.to_string())?;

        if let Some(parent) = destination_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }

        let result = (|| -> io::Result<()> {
            let mut destination = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(destination_path)?;
            destination.write_all(&bytes)?;
            destination.write_all(b"\n")?;
            destination.flush()?;
            destination.sync_all()
        })();

        if let Err(error) = result {
            let _ = fs::remove_file(destination_path);
            return Err(error.to_string());
        }
        Ok(())
    }

    pub fn active_events(&self) -> Result<Vec<PolicyGovernanceHealthEvent>, String> {
        self.state
            .lock()
            .map(|state| state.active.values().cloned().collect())
            .map_err(|error| error.to_string())
    }

    pub fn transitions(&self) -> Result<Vec<PolicyGovernanceHealthEventTransition>, String> {
        self.state
            .lock()
            .map(|state| state.transitions.clone())
            .map_err(|error| error.to_string())
    }
}

/// Create or advance an external anchor to the verified journal head.
///
/// Existing anchors are accepted only when their exact sequence/hash remains
/// present as a prefix. This prevents rollback and same-sequence forks. The
/// anchor store must be independent of the journal's write trust boundary.
pub fn anchor_health_event_journal(
    path: impl AsRef<Path>,
    journal_id: &str,
    store: &dyn HealthEventJournalAnchorStore,
) -> Result<HealthEventJournalAnchor, String> {
    if journal_id.trim().is_empty() {
        return Err("journal_id must not be empty".to_owned());
    }

    let integrity = JsonlPolicyGovernanceHealthEventSink::verify_integrity(path)
        .map_err(|error| format!("journal integrity verification failed: {error}"))?;
    if integrity.legacy_entries > 0 {
        return Err(
            "cannot anchor a journal containing legacy entries outside the integrity chain"
                .to_owned(),
        );
    }
    let final_hash = integrity
        .final_hash
        .clone()
        .ok_or_else(|| "cannot anchor a journal with no chained entries".to_owned())?;

    let current = store.load(journal_id)?;
    if let Some(existing) = current.as_ref() {
        if existing.journal_id != journal_id {
            return Err("stored anchor journal_id does not match requested journal".to_owned());
        }
        if existing.chained_entries == 0 {
            return Err("stored anchor has an invalid zero sequence".to_owned());
        }
        let index = usize::try_from(existing.chained_entries - 1)
            .map_err(|_| "stored anchor sequence is too large".to_owned())?;
        let checkpoint = integrity.checkpoints.get(index).ok_or_else(|| {
            "journal rollback detected: it is shorter than the stored anchor".to_owned()
        })?;
        if checkpoint.sequence != existing.chained_entries
            || checkpoint.entry_hash != existing.final_hash
        {
            return Err("journal diverges from the previously stored anchor".to_owned());
        }
    }

    let next = HealthEventJournalAnchor {
        journal_id: journal_id.to_owned(),
        chained_entries: integrity.chained_entries,
        final_hash,
    };

    if current.as_ref() == Some(&next) {
        return Ok(next);
    }

    store.compare_and_set(journal_id, current.as_ref(), next.clone())?;
    Ok(next)
}

/// Verify that a journal still contains the externally anchored chain prefix.
///
/// Additional valid entries after the anchor are reported as unanchored rather
/// than rejected. Call `anchor_health_event_journal` after the host has decided
/// to commit that newer head to its independent anchor store.
pub fn verify_health_event_journal_anchor(
    path: impl AsRef<Path>,
    journal_id: &str,
    store: &dyn HealthEventJournalAnchorStore,
) -> Result<HealthEventJournalAnchorVerification, String> {
    if journal_id.trim().is_empty() {
        return Err("journal_id must not be empty".to_owned());
    }
    let anchor = store
        .load(journal_id)?
        .ok_or_else(|| "no external anchor exists for this journal".to_owned())?;
    if anchor.journal_id != journal_id {
        return Err("stored anchor journal_id does not match requested journal".to_owned());
    }
    if anchor.chained_entries == 0 {
        return Err("stored anchor has an invalid zero sequence".to_owned());
    }

    let integrity = JsonlPolicyGovernanceHealthEventSink::verify_integrity(path)
        .map_err(|error| format!("journal integrity verification failed: {error}"))?;
    if integrity.legacy_entries > 0 {
        return Err(
            "journal contains legacy entries outside the externally anchored integrity chain"
                .to_owned(),
        );
    }
    let index = usize::try_from(anchor.chained_entries.saturating_sub(1))
        .map_err(|_| "stored anchor sequence is too large".to_owned())?;
    let checkpoint = integrity.checkpoints.get(index).ok_or_else(|| {
        "journal rollback detected: it is shorter than the stored anchor".to_owned()
    })?;
    if checkpoint.sequence != anchor.chained_entries || checkpoint.entry_hash != anchor.final_hash {
        return Err("journal does not match its externally anchored prefix".to_owned());
    }

    Ok(HealthEventJournalAnchorVerification {
        unanchored_entries: integrity.chained_entries - anchor.chained_entries,
        anchor,
        integrity,
    })
}

/// Inspect a journal against its external anchor without changing either store.
///
/// This function is intended for operator decision-making before backup
/// selection or restoration. A missing anchor and legacy-only journal are
/// reported explicitly; neither is silently treated as trusted.
pub fn inspect_health_event_journal_recovery(
    path: impl AsRef<Path>,
    journal_id: &str,
    store: &dyn HealthEventJournalAnchorStore,
) -> Result<HealthEventJournalRecoveryAssessment, String> {
    let path = path.as_ref();
    if journal_id.trim().is_empty() {
        return Err("journal_id must not be empty".to_owned());
    }

    let anchor = store.load(journal_id)?;
    let integrity = match JsonlPolicyGovernanceHealthEventSink::verify_integrity(path) {
        Ok(integrity) => integrity,
        Err(issue) => {
            return Ok(HealthEventJournalRecoveryAssessment {
                journal_id: journal_id.to_owned(),
                status: HealthEventJournalRecoveryStatus::Rejected,
                anchor,
                integrity: None,
                unanchored_entries: None,
                issue: Some(issue.to_string()),
            });
        }
    };

    if integrity.legacy_entries > 0 {
        let legacy_only = integrity.chained_entries == 0;
        return Ok(HealthEventJournalRecoveryAssessment {
            journal_id: journal_id.to_owned(),
            status: if legacy_only {
                HealthEventJournalRecoveryStatus::LegacyOnly
            } else {
                HealthEventJournalRecoveryStatus::Rejected
            },
            anchor,
            integrity: Some(integrity),
            unanchored_entries: None,
            issue: Some(if legacy_only {
                "journal contains only legacy entries; they are not covered by the integrity chain"
                    .to_owned()
            } else {
                "journal contains legacy entries outside the anchored chain; full journal integrity cannot be established"
                    .to_owned()
            }),
        });
    }

    let Some(anchor_record) = anchor.clone() else {
        return Ok(HealthEventJournalRecoveryAssessment {
            journal_id: journal_id.to_owned(),
            status: HealthEventJournalRecoveryStatus::NoExternalAnchor,
            anchor: None,
            integrity: Some(integrity),
            unanchored_entries: None,
            issue: Some(
                "no external anchor exists; independent operator authorization is required"
                    .to_owned(),
            ),
        });
    };

    match verify_health_event_journal_anchor(path, journal_id, store) {
        Ok(verification) => Ok(HealthEventJournalRecoveryAssessment {
            journal_id: journal_id.to_owned(),
            status: if verification.unanchored_entries == 0 {
                HealthEventJournalRecoveryStatus::Verified
            } else {
                HealthEventJournalRecoveryStatus::VerifiedWithUnanchoredEntries
            },
            anchor: Some(anchor_record),
            integrity: Some(verification.integrity),
            unanchored_entries: Some(verification.unanchored_entries),
            issue: None,
        }),
        Err(issue) => Ok(HealthEventJournalRecoveryAssessment {
            journal_id: journal_id.to_owned(),
            status: HealthEventJournalRecoveryStatus::Rejected,
            anchor: Some(anchor_record),
            integrity: Some(integrity),
            unanchored_entries: None,
            issue: Some(issue),
        }),
    }
}

/// Restore a backup only when it matches the externally anchored history.
///
/// The backup is copied to a new destination; neither the backup nor an
/// existing journal is overwritten. The copied destination is verified again
/// before it is returned, and a failed post-copy check removes the new file.
/// By default, valid entries newer than the anchor must be explicitly accepted
/// through `UnanchoredJournalEntryPolicy::PreserveAndReport`.
pub fn restore_health_event_journal_from_backup_with_anchor(
    backup_path: impl AsRef<Path>,
    destination_path: impl AsRef<Path>,
    journal_id: &str,
    store: &dyn HealthEventJournalAnchorStore,
    unanchored_policy: UnanchoredJournalEntryPolicy,
) -> Result<AnchoredHealthEventJournalRestore, String> {
    if journal_id.trim().is_empty() {
        return Err("journal_id must not be empty".to_owned());
    }

    let backup_path = backup_path.as_ref();
    let destination_path = destination_path.as_ref();
    let backup_integrity = JsonlPolicyGovernanceHealthEventSink::verify_integrity(backup_path)
        .map_err(|issue| format!("backup integrity verification failed: {issue}"))?;
    if backup_integrity.legacy_entries > 0 {
        return Err(
            "backup contains legacy entries outside the integrity chain; anchored restore is refused"
                .to_owned(),
        );
    }
    let before = verify_health_event_journal_anchor(backup_path, journal_id, store)
        .map_err(|issue| format!("backup rejected by external anchor: {issue}"))?;

    if before.unanchored_entries > 0 && unanchored_policy == UnanchoredJournalEntryPolicy::Reject {
        return Err(format!(
            "backup contains {} valid but unanchored entries; explicit operator approval is required",
            before.unanchored_entries
        ));
    }

    let sink =
        JsonlPolicyGovernanceHealthEventSink::restore_from_backup(backup_path, destination_path)
            .map_err(|error| format!("backup restore failed: {error}"))?;

    let after = match verify_health_event_journal_anchor(destination_path, journal_id, store) {
        Ok(verification) => verification,
        Err(issue) => {
            drop(sink);
            let _ = fs::remove_file(destination_path);
            return Err(format!(
                "restored destination failed external-anchor verification and was removed: {issue}"
            ));
        }
    };

    if after != before {
        drop(sink);
        let _ = fs::remove_file(destination_path);
        return Err(
            "restored destination differs from the verified backup snapshot and was removed"
                .to_owned(),
        );
    }

    Ok(AnchoredHealthEventJournalRestore {
        sink,
        verification: after,
    })
}

/// Errors returned by the host-facing journal recovery administration facade.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum HealthEventJournalRecoveryAdminError {
    #[error(transparent)]
    Access(#[from] HealthEventJournalRecoveryAccessError),
    #[error("journal recovery operation failed: {0}")]
    Operation(String),
    #[error(
        "recovery audit delivery failed ({message}); operation_completed={operation_completed}"
    )]
    AuditDelivery {
        message: String,
        operation_completed: bool,
    },
}

/// Host-facing authorization and audit facade for journal recovery.
///
/// The actor must be created from a trusted host authentication boundary.
/// Every authorization check is independent. When configured in Required
/// mode, the facade persists an operation-start event before executing it and
/// a terminal event afterwards.
pub struct HealthEventJournalRecoveryAdmin {
    authorizer: Arc<dyn HealthEventJournalRecoveryAuthorizer>,
    audit_sink: Option<Arc<dyn HealthEventJournalRecoveryAuditSink>>,
    audit_mode: HealthEventJournalRecoveryAuditMode,
}

impl HealthEventJournalRecoveryAdmin {
    /// Compatibility constructor without an audit sink.
    ///
    /// Hosts exposing recovery administration externally should prefer
    /// `with_audit` and Required mode.
    pub fn new(authorizer: Arc<dyn HealthEventJournalRecoveryAuthorizer>) -> Self {
        Self {
            authorizer,
            audit_sink: None,
            audit_mode: HealthEventJournalRecoveryAuditMode::BestEffort,
        }
    }

    pub fn with_audit(
        authorizer: Arc<dyn HealthEventJournalRecoveryAuthorizer>,
        audit_sink: Arc<dyn HealthEventJournalRecoveryAuditSink>,
        audit_mode: HealthEventJournalRecoveryAuditMode,
    ) -> Self {
        Self {
            authorizer,
            audit_sink: Some(audit_sink),
            audit_mode,
        }
    }

    fn emit_audit(
        &self,
        event: HealthEventJournalRecoveryAuditEvent,
        operation_completed: bool,
    ) -> Result<(), HealthEventJournalRecoveryAdminError> {
        let Some(sink) = &self.audit_sink else {
            return Ok(());
        };
        if let Err(message) = sink.record(event) {
            if self.audit_mode == HealthEventJournalRecoveryAuditMode::Required {
                return Err(HealthEventJournalRecoveryAdminError::AuditDelivery {
                    message,
                    operation_completed,
                });
            }
        }
        Ok(())
    }

    fn audit_event(
        actor: &PolicyGovernanceActor,
        journal_id: &str,
        action: HealthEventJournalRecoveryAction,
        outcome: HealthEventJournalRecoveryAuditOutcome,
        restore_mode: Option<HealthEventJournalRecoveryAuditRestoreMode>,
        failure: Option<HealthEventJournalRecoveryAuditFailure>,
    ) -> HealthEventJournalRecoveryAuditEvent {
        let observed_at_unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        HealthEventJournalRecoveryAuditEvent {
            principal_id: actor.principal_id().to_owned(),
            journal_id: journal_id.to_owned(),
            action,
            outcome,
            restore_mode,
            failure,
            observed_at_unix_ms,
        }
    }

    fn authorize(
        &self,
        actor: &PolicyGovernanceActor,
        action: HealthEventJournalRecoveryAction,
        journal_id: &str,
    ) -> Result<(), HealthEventJournalRecoveryAdminError> {
        if journal_id.trim().is_empty() {
            return Err(HealthEventJournalRecoveryAdminError::Operation(
                "journal_id must not be empty".to_owned(),
            ));
        }

        let request = HealthEventJournalRecoveryAccessRequest {
            principal_id: actor.principal_id().to_owned(),
            action,
            journal_id: journal_id.to_owned(),
        };

        match self.authorizer.authorize(&request) {
            Ok(()) => {
                self.emit_audit(
                    Self::audit_event(
                        actor,
                        journal_id,
                        action,
                        HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted,
                        None,
                        None,
                    ),
                    false,
                )?;
                Ok(())
            }
            Err(error) => {
                let failure = match &error {
                    HealthEventJournalRecoveryAccessError::AccessDenied { .. } => {
                        HealthEventJournalRecoveryAuditFailure::AccessDenied
                    }
                    HealthEventJournalRecoveryAccessError::Unavailable(_) => {
                        HealthEventJournalRecoveryAuditFailure::AuthorizationUnavailable
                    }
                };
                self.emit_audit(
                    Self::audit_event(
                        actor,
                        journal_id,
                        action,
                        HealthEventJournalRecoveryAuditOutcome::AuthorizationDenied,
                        None,
                        Some(failure),
                    ),
                    false,
                )?;
                Err(HealthEventJournalRecoveryAdminError::Access(error))
            }
        }
    }

    fn start_operation(
        &self,
        actor: &PolicyGovernanceActor,
        journal_id: &str,
        action: HealthEventJournalRecoveryAction,
        restore_mode: Option<HealthEventJournalRecoveryAuditRestoreMode>,
    ) -> Result<(), HealthEventJournalRecoveryAdminError> {
        self.emit_audit(
            Self::audit_event(
                actor,
                journal_id,
                action,
                HealthEventJournalRecoveryAuditOutcome::OperationStarted,
                restore_mode,
                None,
            ),
            false,
        )
    }

    fn finish_operation(
        &self,
        actor: &PolicyGovernanceActor,
        journal_id: &str,
        action: HealthEventJournalRecoveryAction,
        restore_mode: Option<HealthEventJournalRecoveryAuditRestoreMode>,
        succeeded: bool,
    ) -> Result<(), HealthEventJournalRecoveryAdminError> {
        self.emit_audit(
            Self::audit_event(
                actor,
                journal_id,
                action,
                if succeeded {
                    HealthEventJournalRecoveryAuditOutcome::OperationSucceeded
                } else {
                    HealthEventJournalRecoveryAuditOutcome::OperationFailed
                },
                restore_mode,
                if succeeded {
                    None
                } else {
                    Some(HealthEventJournalRecoveryAuditFailure::RecoveryOperationFailed)
                },
            ),
            succeeded,
        )
    }

    /// Inspect recovery state after authorization and audit-start delivery.
    pub fn inspect(
        &self,
        actor: &PolicyGovernanceActor,
        path: impl AsRef<Path>,
        journal_id: &str,
        anchor_store: &dyn HealthEventJournalAnchorStore,
    ) -> Result<HealthEventJournalRecoveryAssessment, HealthEventJournalRecoveryAdminError> {
        let action = HealthEventJournalRecoveryAction::Inspect;
        self.authorize(actor, action, journal_id)?;
        self.start_operation(actor, journal_id, action, None)?;

        let result = inspect_health_event_journal_recovery(path, journal_id, anchor_store)
            .map_err(HealthEventJournalRecoveryAdminError::Operation);
        self.finish_operation(actor, journal_id, action, None, result.is_ok())?;
        result
    }

    /// Restore a backup after authorization and external-anchor verification.
    ///
    /// Selecting `PreserveAndReport` requires its own permission before the
    /// operation-start audit record and before any destination is created.
    pub fn restore_backup(
        &self,
        actor: &PolicyGovernanceActor,
        backup_path: impl AsRef<Path>,
        destination_path: impl AsRef<Path>,
        journal_id: &str,
        anchor_store: &dyn HealthEventJournalAnchorStore,
        unanchored_policy: UnanchoredJournalEntryPolicy,
    ) -> Result<AnchoredHealthEventJournalRestore, HealthEventJournalRecoveryAdminError> {
        let action = HealthEventJournalRecoveryAction::RestoreBackup;
        let audit_mode = match unanchored_policy {
            UnanchoredJournalEntryPolicy::Reject => {
                HealthEventJournalRecoveryAuditRestoreMode::RejectUnanchored
            }
            UnanchoredJournalEntryPolicy::PreserveAndReport => {
                HealthEventJournalRecoveryAuditRestoreMode::PreserveAndReport
            }
        };

        self.authorize(actor, action, journal_id)?;
        if unanchored_policy == UnanchoredJournalEntryPolicy::PreserveAndReport {
            self.authorize(
                actor,
                HealthEventJournalRecoveryAction::PreserveUnanchoredEntries,
                journal_id,
            )?;
        }
        self.start_operation(actor, journal_id, action, Some(audit_mode))?;

        let result = restore_health_event_journal_from_backup_with_anchor(
            backup_path,
            destination_path,
            journal_id,
            anchor_store,
            unanchored_policy,
        )
        .map_err(HealthEventJournalRecoveryAdminError::Operation);
        self.finish_operation(actor, journal_id, action, Some(audit_mode), result.is_ok())?;
        result
    }

    /// Verify the recovery-audit journal against its external anchor.
    ///
    /// This read operation has a distinct permission from ordinary recovery
    /// inspection. When the configured audit sink is the journal being
    /// inspected, the authorization/start records are part of the unanchored
    /// suffix observed by this operation.
    pub fn inspect_recovery_audit_anchor(
        &self,
        actor: &PolicyGovernanceActor,
        path: impl AsRef<Path>,
        journal_id: &str,
        anchor_store: &dyn HealthEventJournalRecoveryAuditAnchorStore,
    ) -> Result<
        HealthEventJournalRecoveryAuditAnchorVerification,
        HealthEventJournalRecoveryAdminError,
    > {
        let action = HealthEventJournalRecoveryAction::InspectRecoveryAuditAnchor;
        self.authorize(actor, action, journal_id)?;
        self.start_operation(actor, journal_id, action, None)?;

        let result =
            verify_health_event_journal_recovery_audit_anchor(path, journal_id, anchor_store)
                .map_err(HealthEventJournalRecoveryAdminError::Operation);
        self.finish_operation(actor, journal_id, action, None, result.is_ok())?;
        result
    }

    /// Explicitly advance the external anchor for the recovery-audit journal.
    ///
    /// Anchor advancement is separately authorized. When the configured audit
    /// sink is the journal being anchored, authorization and operation-start
    /// records are included in the new checkpoint; the terminal outcome record
    /// is necessarily appended afterward and remains an unanchored suffix until
    /// a subsequent explicit anchor operation.
    pub fn advance_recovery_audit_anchor(
        &self,
        actor: &PolicyGovernanceActor,
        path: impl AsRef<Path>,
        journal_id: &str,
        anchor_store: &dyn HealthEventJournalRecoveryAuditAnchorStore,
    ) -> Result<HealthEventJournalRecoveryAuditAnchor, HealthEventJournalRecoveryAdminError> {
        let action = HealthEventJournalRecoveryAction::AdvanceRecoveryAuditAnchor;
        self.authorize(actor, action, journal_id)?;
        self.start_operation(actor, journal_id, action, None)?;

        let result = anchor_health_event_journal_recovery_audit(path, journal_id, anchor_store)
            .map_err(HealthEventJournalRecoveryAdminError::Operation);
        self.finish_operation(actor, journal_id, action, None, result.is_ok())?;
        result
    }
}

/// Process-local anchor adapter for tests and development only.
#[derive(Debug, Default)]
pub struct InMemoryHealthEventJournalAnchorStore {
    anchors: Mutex<BTreeMap<String, HealthEventJournalAnchor>>,
}

impl HealthEventJournalAnchorStore for InMemoryHealthEventJournalAnchorStore {
    fn load(&self, journal_id: &str) -> Result<Option<HealthEventJournalAnchor>, String> {
        self.anchors
            .lock()
            .map(|anchors| anchors.get(journal_id).cloned())
            .map_err(|error| error.to_string())
    }

    fn compare_and_set(
        &self,
        journal_id: &str,
        expected: Option<&HealthEventJournalAnchor>,
        next: HealthEventJournalAnchor,
    ) -> Result<(), String> {
        if next.journal_id != journal_id {
            return Err("next anchor journal_id does not match key".to_owned());
        }
        let mut anchors = self.anchors.lock().map_err(|error| error.to_string())?;
        let current = anchors.get(journal_id);
        if current != expected {
            return Err("anchor compare-and-swap conflict; reload before retrying".to_owned());
        }
        if let Some(current) = current {
            if next.chained_entries < current.chained_entries {
                return Err("anchor sequence cannot move backwards".to_owned());
            }
            if next.chained_entries == current.chained_entries
                && next.final_hash != current.final_hash
            {
                return Err("anchor cannot fork at the same sequence".to_owned());
            }
        }
        anchors.insert(journal_id.to_owned(), next);
        Ok(())
    }
}

impl PolicyGovernanceHealthEventSink for JsonlPolicyGovernanceHealthEventSink {
    fn synchronize(
        &self,
        observed_at_unix_ms: u128,
        active_events: &[PolicyGovernanceHealthEvent],
    ) -> Result<(), String> {
        let mut next = BTreeMap::new();
        for event in active_events {
            if next
                .insert(event.dedupe_key.clone(), event.clone())
                .is_some()
            {
                return Err(format!(
                    "duplicate health-event dedupe key '{}'",
                    event.dedupe_key
                ));
            }
        }

        let mut state = self.state.lock().map_err(|error| error.to_string())?;
        if state.poisoned {
            return Err(
                "health-event journal is in an uncertain write state; reopen it before retrying"
                    .to_owned(),
            );
        }
        let resolved: Vec<_> = state
            .active
            .iter()
            .filter(|(key, _)| !next.contains_key(*key))
            .map(|(_, event)| event.clone())
            .collect();
        let detected: Vec<_> = next
            .iter()
            .filter(|(key, _)| !state.active.contains_key(*key))
            .map(|(_, event)| event.clone())
            .collect();

        let mut new_transitions = Vec::with_capacity(resolved.len() + detected.len());
        new_transitions.extend(resolved.into_iter().map(|event| {
            PolicyGovernanceHealthEventTransition {
                kind: PolicyGovernanceHealthEventTransitionKind::Resolved,
                event,
                transitioned_at_unix_ms: observed_at_unix_ms,
            }
        }));
        new_transitions.extend(detected.into_iter().map(|event| {
            PolicyGovernanceHealthEventTransition {
                kind: PolicyGovernanceHealthEventTransitionKind::Detected,
                event,
                transitioned_at_unix_ms: observed_at_unix_ms,
            }
        }));

        let active_events: Vec<_> = next.values().cloned().collect();
        let sequence = state.chained_entries + 1;
        let previous_hash = state
            .last_hash
            .clone()
            .unwrap_or_else(|| HEALTH_EVENT_GENESIS_HASH.to_owned());
        let entry_hash = health_event_entry_hash(
            sequence,
            &previous_hash,
            observed_at_unix_ms,
            &active_events,
            &new_transitions,
        )
        .map_err(|error| error.to_string())?;
        let entry = JsonlHealthEventEntry {
            observed_at_unix_ms,
            active_events,
            transitions: new_transitions.clone(),
            schema_version: Some(HEALTH_EVENT_JOURNAL_SCHEMA_VERSION),
            sequence: Some(sequence),
            previous_hash: Some(previous_hash),
            entry_hash: Some(entry_hash.clone()),
        };
        let bytes = serde_json::to_vec(&entry).map_err(|error| error.to_string())?;
        let write_result = (|| -> std::io::Result<()> {
            state.writer.write_all(&bytes)?;
            state.writer.write_all(b"\n")?;
            state.writer.flush()?;
            state.writer.sync_data()
        })();
        if let Err(error) = write_result {
            // The append may have reached disk partially or completely. Stop
            // accepting writes until reopen replays the authoritative journal.
            state.poisoned = true;
            return Err(error.to_string());
        }

        state.active = next;
        state.transitions.extend(new_transitions);
        state.chained_entries = sequence;
        state.last_hash = Some(entry_hash);
        Ok(())
    }
}

/// In-memory recovery audit sink for tests and development.
#[derive(Debug, Default)]
pub struct InMemoryHealthEventJournalRecoveryAuditSink {
    events: Mutex<Vec<HealthEventJournalRecoveryAuditEvent>>,
}

impl InMemoryHealthEventJournalRecoveryAuditSink {
    pub fn events(&self) -> Result<Vec<HealthEventJournalRecoveryAuditEvent>, String> {
        self.events
            .lock()
            .map(|events| events.clone())
            .map_err(|error| error.to_string())
    }
}

impl HealthEventJournalRecoveryAuditSink for InMemoryHealthEventJournalRecoveryAuditSink {
    fn record(&self, event: HealthEventJournalRecoveryAuditEvent) -> Result<(), String> {
        self.events
            .lock()
            .map_err(|error| error.to_string())?
            .push(event);
        Ok(())
    }
}

const RECOVERY_AUDIT_JOURNAL_SCHEMA_VERSION: u32 = 1;
const RECOVERY_AUDIT_GENESIS_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// A verified recovery-audit chain checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalRecoveryAuditCheckpoint {
    pub sequence: u64,
    pub entry_hash: String,
}

/// Read-only integrity summary for a recovery audit journal.
///
/// Legacy event-only JSONL records remain readable, but are explicitly
/// reported as outside the hash chain. New records are chained and verified.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalRecoveryAuditIntegrityReport {
    pub total_entries: u64,
    pub legacy_entries: u64,
    pub chained_entries: u64,
    pub final_hash: Option<String>,
    pub checkpoints: Vec<HealthEventJournalRecoveryAuditCheckpoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RecoveryAuditJournalEntry {
    schema_version: u32,
    sequence: u64,
    previous_hash: String,
    entry_hash: String,
    event: HealthEventJournalRecoveryAuditEvent,
}

#[derive(Serialize)]
struct RecoveryAuditJournalHashPayload<'a> {
    schema_version: u32,
    sequence: u64,
    previous_hash: &'a str,
    event: &'a HealthEventJournalRecoveryAuditEvent,
}

fn recovery_audit_entry_hash(
    sequence: u64,
    previous_hash: &str,
    event: &HealthEventJournalRecoveryAuditEvent,
) -> Result<String, String> {
    let payload = RecoveryAuditJournalHashPayload {
        schema_version: RECOVERY_AUDIT_JOURNAL_SCHEMA_VERSION,
        sequence,
        previous_hash,
        event,
    };
    let bytes = serde_json::to_vec(&payload).map_err(|error| error.to_string())?;
    Ok(sha256_hex(&bytes))
}

struct RestoredRecoveryAuditJournal {
    events: Vec<HealthEventJournalRecoveryAuditEvent>,
    integrity: HealthEventJournalRecoveryAuditIntegrityReport,
}

struct RecoveryAuditJournalState {
    writer: File,
    events: Vec<HealthEventJournalRecoveryAuditEvent>,
    legacy_entries: u64,
    chained_entries: u64,
    last_hash: Option<String>,
    checkpoints: Vec<HealthEventJournalRecoveryAuditCheckpoint>,
    poisoned: bool,
}

/// Append-only, synchronously persisted JSONL recovery audit sink.
///
/// New records use a versioned SHA-256 hash chain. Legacy event-only records
/// remain readable and are reported separately as unchained. A write or sync
/// failure poisons the open instance because the final bytes may be uncertain.
pub struct JsonlHealthEventJournalRecoveryAuditSink {
    path: PathBuf,
    state: Mutex<RecoveryAuditJournalState>,
}

impl JsonlHealthEventJournalRecoveryAuditSink {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            }
        }

        let restored = read_recovery_audit_journal(&path)?;
        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|error| error.to_string())?;

        Ok(Self {
            path,
            state: Mutex::new(RecoveryAuditJournalState {
                writer,
                events: restored.events,
                legacy_entries: restored.integrity.legacy_entries,
                chained_entries: restored.integrity.chained_entries,
                last_hash: restored.integrity.final_hash,
                checkpoints: restored.integrity.checkpoints,
                poisoned: false,
            }),
        })
    }

    pub fn events(&self) -> Result<Vec<HealthEventJournalRecoveryAuditEvent>, String> {
        let state = self.state.lock().map_err(|error| error.to_string())?;
        if state.poisoned {
            return Err("recovery audit journal is poisoned; reopen before reading".to_owned());
        }
        Ok(state.events.clone())
    }

    /// Return the integrity summary for the currently opened journal.
    pub fn integrity_report(
        &self,
    ) -> Result<HealthEventJournalRecoveryAuditIntegrityReport, String> {
        let state = self.state.lock().map_err(|error| error.to_string())?;
        if state.poisoned {
            return Err("recovery audit journal is poisoned; reopen before reading".to_owned());
        }
        Ok(HealthEventJournalRecoveryAuditIntegrityReport {
            total_entries: state.legacy_entries + state.chained_entries,
            legacy_entries: state.legacy_entries,
            chained_entries: state.chained_entries,
            final_hash: state.last_hash.clone(),
            checkpoints: state.checkpoints.clone(),
        })
    }

    /// Verify a recovery audit journal without opening it for writing.
    pub fn verify_integrity(
        path: impl AsRef<Path>,
    ) -> Result<HealthEventJournalRecoveryAuditIntegrityReport, String> {
        Ok(read_recovery_audit_journal(path.as_ref())?.integrity)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn read_recovery_audit_journal(path: &Path) -> Result<RestoredRecoveryAuditJournal, String> {
    let mut events = Vec::new();
    let mut legacy_entries = 0_u64;
    let mut chained_entries = 0_u64;
    let mut last_hash: Option<String> = None;
    let mut checkpoints = Vec::new();
    let mut total_entries = 0_u64;

    if path.exists() {
        let file = File::open(path).map_err(|error| error.to_string())?;
        let reader = BufReader::new(file);
        for (line_index, line) in reader.lines().enumerate() {
            let line = line.map_err(|error| error.to_string())?;
            if line.trim().is_empty() {
                return Err(format!(
                    "recovery audit journal contains an empty line at {}",
                    line_index + 1
                ));
            }
            total_entries += 1;
            let value: serde_json::Value = serde_json::from_str(&line).map_err(|error| {
                format!(
                    "invalid recovery audit record at line {}: {error}",
                    line_index + 1
                )
            })?;

            if value.get("schema_version").is_none() {
                if chained_entries > 0 {
                    return Err(format!(
                        "legacy recovery audit record appears after integrity chain began at line {}",
                        line_index + 1
                    ));
                }
                let event: HealthEventJournalRecoveryAuditEvent = serde_json::from_value(value)
                    .map_err(|error| {
                        format!(
                            "invalid legacy recovery audit event at line {}: {error}",
                            line_index + 1
                        )
                    })?;
                events.push(event);
                legacy_entries += 1;
                continue;
            }

            let entry: RecoveryAuditJournalEntry =
                serde_json::from_value(value).map_err(|error| {
                    format!(
                        "invalid chained recovery audit record at line {}: {error}",
                        line_index + 1
                    )
                })?;
            if entry.schema_version != RECOVERY_AUDIT_JOURNAL_SCHEMA_VERSION {
                return Err(format!(
                    "unsupported recovery audit schema version {} at line {}",
                    entry.schema_version,
                    line_index + 1
                ));
            }
            let expected_sequence = chained_entries + 1;
            if entry.sequence != expected_sequence {
                return Err(format!(
                    "recovery audit sequence mismatch at line {}: expected {expected_sequence}, found {}",
                    line_index + 1,
                    entry.sequence
                ));
            }
            let expected_previous = last_hash.as_deref().unwrap_or(RECOVERY_AUDIT_GENESIS_HASH);
            if entry.previous_hash != expected_previous {
                return Err(format!(
                    "recovery audit predecessor mismatch at line {}",
                    line_index + 1
                ));
            }
            let expected_hash =
                recovery_audit_entry_hash(entry.sequence, &entry.previous_hash, &entry.event)?;
            if entry.entry_hash != expected_hash {
                return Err(format!(
                    "recovery audit hash mismatch at line {}",
                    line_index + 1
                ));
            }

            events.push(entry.event);
            chained_entries = entry.sequence;
            last_hash = Some(entry.entry_hash.clone());
            checkpoints.push(HealthEventJournalRecoveryAuditCheckpoint {
                sequence: entry.sequence,
                entry_hash: entry.entry_hash,
            });
        }
    }

    Ok(RestoredRecoveryAuditJournal {
        events,
        integrity: HealthEventJournalRecoveryAuditIntegrityReport {
            total_entries,
            legacy_entries,
            chained_entries,
            final_hash: last_hash,
            checkpoints,
        },
    })
}

impl HealthEventJournalRecoveryAuditSink for JsonlHealthEventJournalRecoveryAuditSink {
    fn record(&self, event: HealthEventJournalRecoveryAuditEvent) -> Result<(), String> {
        let mut state = self.state.lock().map_err(|error| error.to_string())?;
        if state.poisoned {
            return Err("recovery audit journal is poisoned; reopen before writing".to_owned());
        }

        let sequence = state.chained_entries + 1;
        let previous_hash = state
            .last_hash
            .clone()
            .unwrap_or_else(|| RECOVERY_AUDIT_GENESIS_HASH.to_owned());
        let entry_hash = recovery_audit_entry_hash(sequence, &previous_hash, &event)?;
        let entry = RecoveryAuditJournalEntry {
            schema_version: RECOVERY_AUDIT_JOURNAL_SCHEMA_VERSION,
            sequence,
            previous_hash,
            entry_hash: entry_hash.clone(),
            event: event.clone(),
        };

        let write_result = (|| {
            let bytes = serde_json::to_vec(&entry).map_err(|error| error.to_string())?;
            state
                .writer
                .write_all(&bytes)
                .map_err(|error| error.to_string())?;
            state
                .writer
                .write_all(b"\n")
                .map_err(|error| error.to_string())?;
            state.writer.flush().map_err(|error| error.to_string())?;
            state
                .writer
                .sync_data()
                .map_err(|error| error.to_string())?;
            Ok::<(), String>(())
        })();

        if let Err(error) = write_result {
            state.poisoned = true;
            return Err(error);
        }

        state.events.push(event);
        state.chained_entries = sequence;
        state.last_hash = Some(entry_hash.clone());
        state
            .checkpoints
            .push(HealthEventJournalRecoveryAuditCheckpoint {
                sequence,
                entry_hash,
            });
        Ok(())
    }
}

impl PolicyAuditSink for InMemoryPolicyAuditSink {
    fn record(&self, event: PolicyAuditEvent) -> Result<(), String> {
        self.events
            .lock()
            .map_err(|error| error.to_string())?
            .push(event);
        Ok(())
    }
}

/// In-memory policy-change ledger for development and deterministic tests.
#[derive(Debug, Default)]
pub struct InMemoryPolicyChangeStore {
    records: Mutex<BTreeMap<String, Vec<PolicyChangeRecord>>>,
}

impl PolicyChangeStore for InMemoryPolicyChangeStore {
    fn create(&self, record: PolicyChangeRecord) -> Result<(), PolicyChangeStoreError> {
        let mut records = self
            .records
            .lock()
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))?;
        if records.contains_key(&record.proposal_id) {
            return Err(PolicyChangeStoreError::AlreadyExists);
        }
        records.insert(record.proposal_id.clone(), vec![record]);
        Ok(())
    }

    fn get(&self, proposal_id: &str) -> Result<Option<PolicyChangeRecord>, PolicyChangeStoreError> {
        self.records
            .lock()
            .map(|records| {
                records
                    .get(proposal_id)
                    .and_then(|history| history.last())
                    .cloned()
            })
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }

    fn list(&self) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
        self.records
            .lock()
            .map(|records| {
                records
                    .values()
                    .filter_map(|history| history.last().cloned())
                    .collect()
            })
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }

    fn history(
        &self,
        proposal_id: &str,
    ) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
        self.records
            .lock()
            .map(|records| records.get(proposal_id).cloned().unwrap_or_default())
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }

    fn compare_and_swap(
        &self,
        proposal_id: &str,
        expected_revision: u64,
        next: PolicyChangeRecord,
    ) -> Result<(), PolicyChangeStoreError> {
        let mut records = self
            .records
            .lock()
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))?;
        let revisions = records
            .get_mut(proposal_id)
            .ok_or(PolicyChangeStoreError::NotFound)?;
        let current = revisions.last().ok_or(PolicyChangeStoreError::NotFound)?;
        if current.revision != expected_revision
            || next.proposal_id != proposal_id
            || next.revision != expected_revision.saturating_add(1)
        {
            return Err(PolicyChangeStoreError::RevisionConflict);
        }
        revisions.push(next);
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "record", rename_all = "snake_case")]
enum PolicyChangeJournalEntry {
    Snapshot(PolicyChangeRecord),
}

/// Append-only policy-change ledger. Reopening reconstructs the latest record
/// for each proposal. This adapter is single-instance/process-local; production
/// multi-writer deployments need a shared transactional implementation.
#[derive(Debug)]
pub struct JsonlPolicyChangeStore {
    path: PathBuf,
    writer: Mutex<File>,
}

impl JsonlPolicyChangeStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionStoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)
                .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        }
        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        Ok(Self {
            path,
            writer: Mutex::new(writer),
        })
    }

    fn read_history(
        &self,
    ) -> Result<BTreeMap<String, Vec<PolicyChangeRecord>>, ExecutionStoreError> {
        let file =
            File::open(&self.path).map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        let mut history: BTreeMap<String, Vec<PolicyChangeRecord>> = BTreeMap::new();
        for line in BufReader::new(file).lines() {
            let line = line.map_err(|error| ExecutionStoreError::new(error.to_string()))?;
            if line.trim().is_empty() {
                continue;
            }
            let entry: PolicyChangeJournalEntry = serde_json::from_str(&line).map_err(|error| {
                ExecutionStoreError::new(format!("invalid policy change record: {error}"))
            })?;
            match entry {
                PolicyChangeJournalEntry::Snapshot(record) => {
                    history
                        .entry(record.proposal_id.clone())
                        .or_default()
                        .push(record);
                }
            }
        }
        Ok(history)
    }

    fn read_latest(&self) -> Result<BTreeMap<String, PolicyChangeRecord>, ExecutionStoreError> {
        Ok(self
            .read_history()?
            .into_iter()
            .filter_map(|(id, revisions)| revisions.last().cloned().map(|record| (id, record)))
            .collect())
    }

    fn append(writer: &mut File, record: PolicyChangeRecord) -> Result<(), ExecutionStoreError> {
        let bytes = serde_json::to_vec(&PolicyChangeJournalEntry::Snapshot(record))
            .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        writer
            .write_all(&bytes)
            .and_then(|_| writer.write_all(b"\n"))
            .and_then(|_| writer.flush())
            .and_then(|_| writer.sync_data())
            .map_err(|error| ExecutionStoreError::new(error.to_string()))
    }
}

impl PolicyChangeStore for JsonlPolicyChangeStore {
    fn create(&self, record: PolicyChangeRecord) -> Result<(), PolicyChangeStoreError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))?;
        if self
            .read_latest()
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))?
            .contains_key(&record.proposal_id)
        {
            return Err(PolicyChangeStoreError::AlreadyExists);
        }
        Self::append(&mut writer, record)
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }

    fn get(&self, proposal_id: &str) -> Result<Option<PolicyChangeRecord>, PolicyChangeStoreError> {
        self.read_latest()
            .map(|records| records.get(proposal_id).cloned())
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }

    fn list(&self) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
        self.read_latest()
            .map(|records| records.into_values().collect())
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }

    fn history(
        &self,
        proposal_id: &str,
    ) -> Result<Vec<PolicyChangeRecord>, PolicyChangeStoreError> {
        self.read_history()
            .map(|mut records| records.remove(proposal_id).unwrap_or_default())
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }

    fn compare_and_swap(
        &self,
        proposal_id: &str,
        expected_revision: u64,
        next: PolicyChangeRecord,
    ) -> Result<(), PolicyChangeStoreError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))?;
        let latest = self
            .read_latest()
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))?;
        let current = latest
            .get(proposal_id)
            .ok_or(PolicyChangeStoreError::NotFound)?;
        if current.revision != expected_revision
            || next.proposal_id != proposal_id
            || next.revision != expected_revision.saturating_add(1)
        {
            return Err(PolicyChangeStoreError::RevisionConflict);
        }
        Self::append(&mut writer, next)
            .map_err(|error| PolicyChangeStoreError::Backend(error.to_string()))
    }
}

/// Process-local policy snapshot store for tests and ephemeral deployments.
#[derive(Debug, Default)]
pub struct InMemoryPolicySnapshotStore {
    current: Mutex<Option<VersionedPolicyRecord>>,
}

impl PolicySnapshotStore for InMemoryPolicySnapshotStore {
    fn load(&self) -> Result<Option<VersionedPolicyRecord>, PolicySnapshotStoreError> {
        self.current
            .lock()
            .map(|record| record.clone())
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))
    }

    fn initialize(
        &self,
        initial: VersionedPolicyRecord,
    ) -> Result<VersionedPolicyRecord, PolicySnapshotStoreError> {
        let mut current = self
            .current
            .lock()
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))?;
        if let Some(existing) = current.as_ref() {
            return Ok(existing.clone());
        }
        *current = Some(initial.clone());
        Ok(initial)
    }

    fn compare_and_swap(
        &self,
        expected_version: u64,
        next: VersionedPolicyRecord,
    ) -> Result<(), PolicySnapshotStoreError> {
        let mut current = self
            .current
            .lock()
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))?;
        let existing = current
            .as_ref()
            .ok_or(PolicySnapshotStoreError::RevisionConflict)?;
        if existing.version != expected_version
            || next.version != expected_version.saturating_add(1)
        {
            return Err(PolicySnapshotStoreError::RevisionConflict);
        }
        *current = Some(next);
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "record", rename_all = "snake_case")]
enum PolicySnapshotJournalEntry {
    Snapshot(VersionedPolicyRecord),
}

/// Append-only active-policy snapshot store. Reopening restores the latest
/// generation and governed change identifier. This adapter is single-instance
/// and process-local; production multi-writer deployments require a shared
/// transactional implementation of `PolicySnapshotStore`.
#[derive(Debug)]
pub struct JsonlPolicySnapshotStore {
    path: PathBuf,
    writer: Mutex<File>,
}

impl JsonlPolicySnapshotStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionStoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)
                .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        }
        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        Ok(Self {
            path,
            writer: Mutex::new(writer),
        })
    }

    fn read_latest(&self) -> Result<Option<VersionedPolicyRecord>, ExecutionStoreError> {
        let file =
            File::open(&self.path).map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        let mut latest = None;
        for line in BufReader::new(file).lines() {
            let line = line.map_err(|error| ExecutionStoreError::new(error.to_string()))?;
            if line.trim().is_empty() {
                continue;
            }
            let entry: PolicySnapshotJournalEntry =
                serde_json::from_str(&line).map_err(|error| {
                    ExecutionStoreError::new(format!("invalid policy snapshot record: {error}"))
                })?;
            match entry {
                PolicySnapshotJournalEntry::Snapshot(record) => latest = Some(record),
            }
        }
        Ok(latest)
    }

    fn append(writer: &mut File, record: VersionedPolicyRecord) -> Result<(), ExecutionStoreError> {
        let bytes = serde_json::to_vec(&PolicySnapshotJournalEntry::Snapshot(record))
            .map_err(|error| ExecutionStoreError::new(error.to_string()))?;
        writer
            .write_all(&bytes)
            .and_then(|_| writer.write_all(b"\n"))
            .and_then(|_| writer.flush())
            .and_then(|_| writer.sync_data())
            .map_err(|error| ExecutionStoreError::new(error.to_string()))
    }
}

impl PolicySnapshotStore for JsonlPolicySnapshotStore {
    fn load(&self) -> Result<Option<VersionedPolicyRecord>, PolicySnapshotStoreError> {
        self.read_latest()
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))
    }

    fn initialize(
        &self,
        initial: VersionedPolicyRecord,
    ) -> Result<VersionedPolicyRecord, PolicySnapshotStoreError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))?;
        if let Some(existing) = self
            .read_latest()
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))?
        {
            return Ok(existing);
        }
        Self::append(&mut writer, initial.clone())
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))?;
        Ok(initial)
    }

    fn compare_and_swap(
        &self,
        expected_version: u64,
        next: VersionedPolicyRecord,
    ) -> Result<(), PolicySnapshotStoreError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))?;
        let current = self
            .read_latest()
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))?
            .ok_or(PolicySnapshotStoreError::RevisionConflict)?;
        if current.version != expected_version || next.version != expected_version.saturating_add(1)
        {
            return Err(PolicySnapshotStoreError::RevisionConflict);
        }
        Self::append(&mut writer, next)
            .map_err(|error| PolicySnapshotStoreError::Backend(error.to_string()))
    }
}

/// In-memory worker directory for local development and deterministic tests.
/// It is a process-local registry, not a distributed service-discovery system.
#[derive(Debug, Default)]
pub struct InMemoryWorkerDirectory {
    workers: Mutex<BTreeMap<String, WorkerDescriptor>>,
}

impl WorkerDirectory for InMemoryWorkerDirectory {
    fn upsert(&self, worker: WorkerDescriptor) -> Result<(), WorkerDirectoryError> {
        if worker.worker_id.trim().is_empty() {
            return Err(WorkerDirectoryError::new("worker ID cannot be empty"));
        }
        let mut workers = self
            .workers
            .lock()
            .map_err(|e| WorkerDirectoryError::new(e.to_string()))?;
        workers.insert(worker.worker_id.clone(), worker);
        Ok(())
    }

    fn remove(&self, worker_id: &str) -> Result<bool, WorkerDirectoryError> {
        let mut workers = self
            .workers
            .lock()
            .map_err(|e| WorkerDirectoryError::new(e.to_string()))?;
        Ok(workers.remove(worker_id).is_some())
    }

    fn list_workers(&self) -> Result<Vec<WorkerDescriptor>, WorkerDirectoryError> {
        let workers = self
            .workers
            .lock()
            .map_err(|e| WorkerDirectoryError::new(e.to_string()))?;
        Ok(workers.values().cloned().collect())
    }
}

mod recovery;
pub use recovery::{
    RecoveryAssessment, RecoveryManager, RecoveryPolicy, RecoveryReason, RecoveryRecommendation,
    RetrySafety,
};

/// Thread-safe in-memory store, useful for tests and ephemeral deployments.
#[derive(Debug, Default)]
pub struct InMemoryExecutionStore {
    records: Mutex<BTreeMap<String, ExecutionRecord>>,
}

impl ExecutionStore for InMemoryExecutionStore {
    fn save(&self, record: ExecutionRecord) -> Result<(), ExecutionStoreError> {
        let mut records = self
            .records
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        records.insert(record.execution_id.clone(), record);
        Ok(())
    }

    fn get_execution(
        &self,
        execution_id: &str,
    ) -> Result<Option<ExecutionRecord>, ExecutionStoreError> {
        let records = self
            .records
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        Ok(records.get(execution_id).cloned())
    }

    fn list_by_task(&self, task_id: &str) -> Result<Vec<ExecutionRecord>, ExecutionStoreError> {
        let records = self
            .records
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let mut result: Vec<_> = records
            .values()
            .filter(|r| r.task_id == task_id)
            .cloned()
            .collect();
        result.sort_by_key(|r| r.started_at_unix_ms);
        Ok(result)
    }

    fn list_all(&self) -> Result<Vec<ExecutionRecord>, ExecutionStoreError> {
        let records = self
            .records
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let mut result: Vec<_> = records.values().cloned().collect();
        result.sort_by_key(|r| r.started_at_unix_ms);
        Ok(result)
    }
}

/// Append-only JSON Lines store. Each save appends a full snapshot; readers
/// select the latest snapshot for each execution ID. This makes an interrupted
/// execution visible as `running` if no terminal snapshot was written.
#[derive(Debug)]
pub struct JsonlExecutionStore {
    path: PathBuf,
    writer: Mutex<File>,
}

impl JsonlExecutionStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionStoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent).map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        }
        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        Ok(Self {
            path,
            writer: Mutex::new(writer),
        })
    }

    fn read_latest(&self) -> Result<BTreeMap<String, ExecutionRecord>, ExecutionStoreError> {
        let file = File::open(&self.path).map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let reader = BufReader::new(file);
        let mut latest = BTreeMap::new();
        for line in reader.lines() {
            let line = line.map_err(|e| ExecutionStoreError::new(e.to_string()))?;
            if line.trim().is_empty() {
                continue;
            }
            let record: ExecutionRecord = serde_json::from_str(&line).map_err(|e| {
                ExecutionStoreError::new(format!("invalid JSONL history record: {e}"))
            })?;
            latest.insert(record.execution_id.clone(), record);
        }
        Ok(latest)
    }
}

impl ExecutionStore for JsonlExecutionStore {
    fn save(&self, record: ExecutionRecord) -> Result<(), ExecutionStoreError> {
        let line =
            serde_json::to_vec(&record).map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let mut writer = self
            .writer
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        writer
            .write_all(&line)
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        writer
            .write_all(b"\n")
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        writer
            .flush()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        Ok(())
    }

    fn get_execution(
        &self,
        execution_id: &str,
    ) -> Result<Option<ExecutionRecord>, ExecutionStoreError> {
        Ok(self.read_latest()?.remove(execution_id))
    }

    fn list_by_task(&self, task_id: &str) -> Result<Vec<ExecutionRecord>, ExecutionStoreError> {
        let mut result: Vec<_> = self
            .read_latest()?
            .into_values()
            .filter(|r| r.task_id == task_id)
            .collect();
        result.sort_by_key(|r| r.started_at_unix_ms);
        Ok(result)
    }

    fn list_all(&self) -> Result<Vec<ExecutionRecord>, ExecutionStoreError> {
        let mut result: Vec<_> = self.read_latest()?.into_values().collect();
        result.sort_by_key(|r| r.started_at_unix_ms);
        Ok(result)
    }
}

/// In-memory workflow journal for local development and deterministic tests.
/// A single mutex makes fenced claim-and-write operations atomic within a process.
#[derive(Debug, Default)]
pub struct InMemoryWorkflowJournalStore {
    state: Mutex<InMemoryWorkflowJournalState>,
}

#[derive(Debug, Default)]
struct InMemoryWorkflowJournalState {
    workflows: BTreeMap<String, WorkflowJournalRecord>,
    nodes: BTreeMap<(String, String), WorkflowNodeRecord>,
}

fn check_current_workflow_owner(
    state: &InMemoryWorkflowJournalState,
    workflow_execution_id: &str,
    task_id: &str,
    coordinator_id: &str,
    fencing_token: u64,
) -> Result<(), WorkflowJournalFenceError> {
    let current = state
        .workflows
        .get(workflow_execution_id)
        .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
    if current.coordinator_id.as_deref() != Some(coordinator_id)
        || current.fencing_token != Some(fencing_token)
        || current.task_id != task_id
    {
        return Err(WorkflowJournalFenceError::StaleCoordinator);
    }
    Ok(())
}

fn validate_reconciled_node(
    expected_workflow: &WorkflowJournalRecord,
    expected_node: &WorkflowNodeRecord,
    record: &WorkflowNodeRecord,
) -> Result<(), ExecutionStoreError> {
    if expected_workflow.execution_id != expected_node.workflow_execution_id
        || expected_workflow.task_id != expected_node.task_id
        || record.workflow_execution_id != expected_node.workflow_execution_id
        || record.task_id != expected_node.task_id
        || record.node_id != expected_node.node_id
        || record.skill_id != expected_node.skill_id
        || record.skill_version != expected_node.skill_version
        || record.attempt != expected_node.attempt
        || record.started_at_unix_ms != expected_node.started_at_unix_ms
        || record.remote_attempt != expected_node.remote_attempt
        || record.coordinator_id != expected_node.coordinator_id
        || record.fencing_token != expected_node.fencing_token
    {
        return Err(ExecutionStoreError::new(
            "reconciled workflow or node identity does not match the expected snapshot",
        ));
    }
    if !matches!(
        expected_node.status,
        WorkflowNodeStatus::Running | WorkflowNodeStatus::OutcomeUnknown
    ) {
        return Err(ExecutionStoreError::new(
            "only unresolved nodes can be reconciled",
        ));
    }
    if !matches!(
        record.status,
        WorkflowNodeStatus::Succeeded | WorkflowNodeStatus::Failed
    ) || record.finished_at_unix_ms.is_none()
        || record
            .reconciliation_evidence
            .as_deref()
            .is_none_or(|evidence| evidence.trim().is_empty())
    {
        return Err(ExecutionStoreError::new(
            "reconciled node writes require a terminal outcome and evidence",
        ));
    }
    Ok(())
}

impl WorkflowJournalStore for InMemoryWorkflowJournalStore {
    fn save_workflow(&self, record: WorkflowJournalRecord) -> Result<(), ExecutionStoreError> {
        let mut state = self
            .state
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        if record.coordinator_id.is_some()
            || record.fencing_token.is_some()
            || state
                .workflows
                .get(&record.execution_id)
                .is_some_and(|current| current.coordinator_id.is_some())
        {
            return Err(ExecutionStoreError::new(
                "workflow is coordinator-owned; use a fenced journal write",
            ));
        }
        state.workflows.insert(record.execution_id.clone(), record);
        Ok(())
    }

    fn claim_workflow(
        &self,
        expected: &WorkflowJournalRecord,
        mut record: WorkflowJournalRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        if coordinator_id.trim().is_empty() || fencing_token == 0 {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        }
        let mut state = self.state.lock().map_err(|e| {
            WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
        })?;
        let current = state
            .workflows
            .get(&record.execution_id)
            .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
        if current != expected
            || current.task_id != record.task_id
            || current.node_count != record.node_count
            || current
                .fencing_token
                .is_some_and(|current_token| current_token >= fencing_token)
        {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        }
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        state.workflows.insert(record.execution_id.clone(), record);
        Ok(())
    }

    fn save_workflow_fenced(
        &self,
        mut record: WorkflowJournalRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        let mut state = self.state.lock().map_err(|e| {
            WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
        })?;
        check_current_workflow_owner(
            &state,
            &record.execution_id,
            &record.task_id,
            coordinator_id,
            fencing_token,
        )?;
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        state.workflows.insert(record.execution_id.clone(), record);
        Ok(())
    }

    fn save_node_fenced(
        &self,
        mut record: WorkflowNodeRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        let mut state = self.state.lock().map_err(|e| {
            WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
        })?;
        check_current_workflow_owner(
            &state,
            &record.workflow_execution_id,
            &record.task_id,
            coordinator_id,
            fencing_token,
        )?;
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        state.nodes.insert(
            (record.workflow_execution_id.clone(), record.node_id.clone()),
            record,
        );
        Ok(())
    }

    fn get_workflow(
        &self,
        execution_id: &str,
    ) -> Result<Option<WorkflowJournalRecord>, ExecutionStoreError> {
        Ok(self
            .state
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?
            .workflows
            .get(execution_id)
            .cloned())
    }

    fn list_workflows(&self) -> Result<Vec<WorkflowJournalRecord>, ExecutionStoreError> {
        Ok(self
            .state
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?
            .workflows
            .values()
            .cloned()
            .collect())
    }

    fn save_node(&self, record: WorkflowNodeRecord) -> Result<(), ExecutionStoreError> {
        let mut state = self
            .state
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        if record.coordinator_id.is_some()
            || record.fencing_token.is_some()
            || state
                .workflows
                .get(&record.workflow_execution_id)
                .is_some_and(|workflow| workflow.coordinator_id.is_some())
        {
            return Err(ExecutionStoreError::new(
                "workflow is coordinator-owned; use a fenced or reconciliation write",
            ));
        }
        state.nodes.insert(
            (record.workflow_execution_id.clone(), record.node_id.clone()),
            record,
        );
        Ok(())
    }

    fn save_node_reconciled(
        &self,
        expected_workflow: &WorkflowJournalRecord,
        expected_node: &WorkflowNodeRecord,
        record: WorkflowNodeRecord,
    ) -> Result<(), ExecutionStoreError> {
        validate_reconciled_node(expected_workflow, expected_node, &record)?;
        let mut state = self
            .state
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let workflow = state
            .workflows
            .get(&expected_workflow.execution_id)
            .ok_or_else(|| ExecutionStoreError::new("workflow not found"))?;
        let key = (
            expected_node.workflow_execution_id.clone(),
            expected_node.node_id.clone(),
        );
        let current = state
            .nodes
            .get(&key)
            .ok_or_else(|| ExecutionStoreError::new("workflow node not found"))?;
        if workflow != expected_workflow || current != expected_node {
            return Err(ExecutionStoreError::new(
                "workflow or node changed during reconciliation; retry recovery validation",
            ));
        }
        state.nodes.insert(key, record);
        Ok(())
    }

    fn get_node(
        &self,
        workflow_execution_id: &str,
        node_id: &str,
    ) -> Result<Option<WorkflowNodeRecord>, ExecutionStoreError> {
        Ok(self
            .state
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?
            .nodes
            .get(&(workflow_execution_id.to_owned(), node_id.to_owned()))
            .cloned())
    }

    fn list_nodes(
        &self,
        workflow_execution_id: &str,
    ) -> Result<Vec<WorkflowNodeRecord>, ExecutionStoreError> {
        let mut records: Vec<_> = self
            .state
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?
            .nodes
            .values()
            .filter(|record| record.workflow_execution_id == workflow_execution_id)
            .cloned()
            .collect();
        records.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        Ok(records)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "record", rename_all = "snake_case")]
enum WorkflowJournalEntry {
    Workflow(WorkflowJournalRecord),
    Node(Box<WorkflowNodeRecord>),
}

#[derive(Default)]
struct LatestWorkflowJournal {
    workflows: BTreeMap<String, WorkflowJournalRecord>,
    nodes: BTreeMap<(String, String), WorkflowNodeRecord>,
}

/// Append-only JSONL workflow journal. Each update appends a complete snapshot;
/// reopening reconstructs the latest workflow and node state.
#[derive(Debug)]
pub struct JsonlWorkflowJournalStore {
    path: PathBuf,
    writer: Mutex<File>,
}

impl JsonlWorkflowJournalStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionStoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent).map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        }
        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        Ok(Self {
            path,
            writer: Mutex::new(writer),
        })
    }

    fn append_with_writer(
        writer: &mut File,
        entry: WorkflowJournalEntry,
    ) -> Result<(), ExecutionStoreError> {
        let bytes =
            serde_json::to_vec(&entry).map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        writer
            .write_all(&bytes)
            .and_then(|_| writer.write_all(b"\n"))
            .and_then(|_| writer.flush())
            .map_err(|e| ExecutionStoreError::new(e.to_string()))
    }

    fn read_latest(&self) -> Result<LatestWorkflowJournal, ExecutionStoreError> {
        let file = File::open(&self.path).map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let mut latest = LatestWorkflowJournal::default();
        for line in BufReader::new(file).lines() {
            let line = line.map_err(|e| ExecutionStoreError::new(e.to_string()))?;
            if line.trim().is_empty() {
                continue;
            }
            let entry: WorkflowJournalEntry = serde_json::from_str(&line).map_err(|e| {
                ExecutionStoreError::new(format!("invalid workflow journal entry: {e}"))
            })?;
            match entry {
                WorkflowJournalEntry::Workflow(record) => {
                    latest.workflows.insert(record.execution_id.clone(), record);
                }
                WorkflowJournalEntry::Node(record) => {
                    let record = *record;
                    latest.nodes.insert(
                        (record.workflow_execution_id.clone(), record.node_id.clone()),
                        record,
                    );
                }
            }
        }
        Ok(latest)
    }
}

impl WorkflowJournalStore for JsonlWorkflowJournalStore {
    fn save_workflow(&self, record: WorkflowJournalRecord) -> Result<(), ExecutionStoreError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let latest = self.read_latest()?;
        if record.coordinator_id.is_some()
            || record.fencing_token.is_some()
            || latest
                .workflows
                .get(&record.execution_id)
                .is_some_and(|current| current.coordinator_id.is_some())
        {
            return Err(ExecutionStoreError::new(
                "workflow is coordinator-owned; use a fenced journal write",
            ));
        }
        Self::append_with_writer(&mut writer, WorkflowJournalEntry::Workflow(record))
    }

    fn claim_workflow(
        &self,
        expected: &WorkflowJournalRecord,
        mut record: WorkflowJournalRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        if coordinator_id.trim().is_empty() || fencing_token == 0 {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        }
        let mut writer = self.writer.lock().map_err(|e| {
            WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
        })?;
        let latest = self
            .read_latest()
            .map_err(WorkflowJournalFenceError::Storage)?;
        let current = latest
            .workflows
            .get(&record.execution_id)
            .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
        if current != expected
            || current.task_id != record.task_id
            || current.node_count != record.node_count
            || current
                .fencing_token
                .is_some_and(|current_token| current_token >= fencing_token)
        {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        }
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        Self::append_with_writer(&mut writer, WorkflowJournalEntry::Workflow(record))
            .map_err(WorkflowJournalFenceError::Storage)
    }

    fn save_workflow_fenced(
        &self,
        mut record: WorkflowJournalRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        let mut writer = self.writer.lock().map_err(|e| {
            WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
        })?;
        let latest = self
            .read_latest()
            .map_err(WorkflowJournalFenceError::Storage)?;
        let current = latest
            .workflows
            .get(&record.execution_id)
            .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
        if current.coordinator_id.as_deref() != Some(coordinator_id)
            || current.fencing_token != Some(fencing_token)
            || current.task_id != record.task_id
            || current.node_count != record.node_count
        {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        }
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        Self::append_with_writer(&mut writer, WorkflowJournalEntry::Workflow(record))
            .map_err(WorkflowJournalFenceError::Storage)
    }

    fn save_node_fenced(
        &self,
        mut record: WorkflowNodeRecord,
        coordinator_id: &str,
        fencing_token: u64,
    ) -> Result<(), WorkflowJournalFenceError> {
        let mut writer = self.writer.lock().map_err(|e| {
            WorkflowJournalFenceError::Storage(ExecutionStoreError::new(e.to_string()))
        })?;
        let latest = self
            .read_latest()
            .map_err(WorkflowJournalFenceError::Storage)?;
        let current = latest
            .workflows
            .get(&record.workflow_execution_id)
            .ok_or(WorkflowJournalFenceError::StaleCoordinator)?;
        if current.coordinator_id.as_deref() != Some(coordinator_id)
            || current.fencing_token != Some(fencing_token)
            || current.task_id != record.task_id
        {
            return Err(WorkflowJournalFenceError::StaleCoordinator);
        }
        record.coordinator_id = Some(coordinator_id.to_owned());
        record.fencing_token = Some(fencing_token);
        Self::append_with_writer(&mut writer, WorkflowJournalEntry::Node(Box::new(record)))
            .map_err(WorkflowJournalFenceError::Storage)
    }

    fn get_workflow(
        &self,
        execution_id: &str,
    ) -> Result<Option<WorkflowJournalRecord>, ExecutionStoreError> {
        Ok(self.read_latest()?.workflows.remove(execution_id))
    }

    fn list_workflows(&self) -> Result<Vec<WorkflowJournalRecord>, ExecutionStoreError> {
        Ok(self.read_latest()?.workflows.into_values().collect())
    }

    fn save_node(&self, record: WorkflowNodeRecord) -> Result<(), ExecutionStoreError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let latest = self.read_latest()?;
        if record.coordinator_id.is_some()
            || record.fencing_token.is_some()
            || latest
                .workflows
                .get(&record.workflow_execution_id)
                .is_some_and(|workflow| workflow.coordinator_id.is_some())
        {
            return Err(ExecutionStoreError::new(
                "workflow is coordinator-owned; use a fenced or reconciliation write",
            ));
        }
        Self::append_with_writer(&mut writer, WorkflowJournalEntry::Node(Box::new(record)))
    }

    fn save_node_reconciled(
        &self,
        expected_workflow: &WorkflowJournalRecord,
        expected_node: &WorkflowNodeRecord,
        record: WorkflowNodeRecord,
    ) -> Result<(), ExecutionStoreError> {
        validate_reconciled_node(expected_workflow, expected_node, &record)?;
        let mut writer = self
            .writer
            .lock()
            .map_err(|e| ExecutionStoreError::new(e.to_string()))?;
        let latest = self.read_latest()?;
        let workflow = latest
            .workflows
            .get(&expected_workflow.execution_id)
            .ok_or_else(|| ExecutionStoreError::new("workflow not found"))?;
        let key = (
            expected_node.workflow_execution_id.clone(),
            expected_node.node_id.clone(),
        );
        let current = latest
            .nodes
            .get(&key)
            .ok_or_else(|| ExecutionStoreError::new("workflow node not found"))?;
        if workflow != expected_workflow || current != expected_node {
            return Err(ExecutionStoreError::new(
                "workflow or node changed during reconciliation; retry recovery validation",
            ));
        }
        Self::append_with_writer(&mut writer, WorkflowJournalEntry::Node(Box::new(record)))
    }

    fn get_node(
        &self,
        workflow_execution_id: &str,
        node_id: &str,
    ) -> Result<Option<WorkflowNodeRecord>, ExecutionStoreError> {
        Ok(self
            .read_latest()?
            .nodes
            .remove(&(workflow_execution_id.to_owned(), node_id.to_owned())))
    }

    fn list_nodes(
        &self,
        workflow_execution_id: &str,
    ) -> Result<Vec<WorkflowNodeRecord>, ExecutionStoreError> {
        let mut records: Vec<_> = self
            .read_latest()?
            .nodes
            .into_values()
            .filter(|record| record.workflow_execution_id == workflow_execution_id)
            .collect();
        records.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        Ok(records)
    }
}

type WorkerLedgerKey = (String, String, u64);

fn worker_ledger_key(record: &WorkerExecutionLedgerRecord) -> WorkerLedgerKey {
    (
        record.worker_id.clone(),
        record.lease_resource_id.clone(),
        record.fencing_token,
    )
}

/// Process-local worker result ledger for tests and development.
#[derive(Debug, Default)]
pub struct InMemoryWorkerExecutionLedger {
    records: Mutex<BTreeMap<WorkerLedgerKey, WorkerExecutionLedgerRecord>>,
}

impl WorkerExecutionLedger for InMemoryWorkerExecutionLedger {
    fn record_started(
        &self,
        record: WorkerExecutionLedgerRecord,
    ) -> Result<(), WorkerExecutionLedgerError> {
        if record.worker_id.trim().is_empty()
            || record.execution_id.trim().is_empty()
            || record.lease_resource_id.trim().is_empty()
            || record.fencing_token == 0
            || record.state != RemoteExecutionState::Running
        {
            return Err(WorkerExecutionLedgerError::InvalidIdentity);
        }
        let mut records = self
            .records
            .lock()
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        let key = worker_ledger_key(&record);
        if records.contains_key(&key) {
            return Err(WorkerExecutionLedgerError::AlreadyExists);
        }
        records.insert(key, record);
        Ok(())
    }

    fn record_completed(
        &self,
        worker_id: &str,
        request: &RemoteExecutionStatusRequest,
        outcome: RemoteExecutionOutcome,
        updated_at_unix_ms: u128,
    ) -> Result<WorkerExecutionLedgerRecord, WorkerExecutionLedgerError> {
        if request.protocol_version != dco_runtime::WORKER_PROTOCOL_VERSION
            || worker_id.trim().is_empty()
            || request.execution_id.trim().is_empty()
            || request.lease_resource_id.trim().is_empty()
            || request.fencing_token == 0
        {
            return Err(WorkerExecutionLedgerError::InvalidIdentity);
        }
        let mut records = self
            .records
            .lock()
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        let key = (
            worker_id.to_owned(),
            request.lease_resource_id.clone(),
            request.fencing_token,
        );
        let record = records
            .get_mut(&key)
            .ok_or(WorkerExecutionLedgerError::NotFound)?;
        if record.execution_id != request.execution_id {
            return Err(WorkerExecutionLedgerError::IdentityMismatch);
        }
        if record.state != RemoteExecutionState::Running {
            return Err(WorkerExecutionLedgerError::AlreadyCompleted);
        }
        record.state = RemoteExecutionState::Completed { outcome };
        record.updated_at_unix_ms = updated_at_unix_ms;
        Ok(record.clone())
    }

    fn get_status(
        &self,
        worker_id: &str,
        request: &RemoteExecutionStatusRequest,
    ) -> Result<Option<WorkerExecutionLedgerRecord>, WorkerExecutionLedgerError> {
        if request.protocol_version != dco_runtime::WORKER_PROTOCOL_VERSION
            || worker_id.trim().is_empty()
            || request.execution_id.trim().is_empty()
            || request.lease_resource_id.trim().is_empty()
            || request.fencing_token == 0
        {
            return Err(WorkerExecutionLedgerError::InvalidIdentity);
        }
        let records = self
            .records
            .lock()
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        let key = (
            worker_id.to_owned(),
            request.lease_resource_id.clone(),
            request.fencing_token,
        );
        Ok(records
            .get(&key)
            .filter(|record| record.execution_id == request.execution_id)
            .cloned())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct WorkerLedgerEntry(WorkerExecutionLedgerRecord);

/// Append-only JSONL worker result ledger. Result payloads are persisted so a
/// coordinator can recover a lost response; deployments must protect this file
/// as execution data, not as the value-free workflow journal.
#[derive(Debug)]
pub struct JsonlWorkerExecutionLedger {
    path: PathBuf,
    writer: Mutex<File>,
    operation_lock: Mutex<()>,
}

impl JsonlWorkerExecutionLedger {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WorkerExecutionLedgerError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)
                .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        }
        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        Ok(Self {
            path,
            writer: Mutex::new(writer),
            operation_lock: Mutex::new(()),
        })
    }

    fn read_latest(
        &self,
    ) -> Result<BTreeMap<WorkerLedgerKey, WorkerExecutionLedgerRecord>, WorkerExecutionLedgerError>
    {
        let file = File::open(&self.path)
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        let mut latest = BTreeMap::new();
        for line in BufReader::new(file).lines() {
            let line = line.map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
            if line.trim().is_empty() {
                continue;
            }
            let WorkerLedgerEntry(record) = serde_json::from_str(&line).map_err(|e| {
                WorkerExecutionLedgerError::Storage(format!("invalid worker ledger entry: {e}"))
            })?;
            latest.insert(worker_ledger_key(&record), record);
        }
        Ok(latest)
    }

    fn append(
        &self,
        record: &WorkerExecutionLedgerRecord,
    ) -> Result<(), WorkerExecutionLedgerError> {
        let bytes = serde_json::to_vec(&WorkerLedgerEntry(record.clone()))
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        let mut writer = self
            .writer
            .lock()
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        writer
            .write_all(&bytes)
            .and_then(|_| writer.write_all(b"\n"))
            .and_then(|_| writer.flush())
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))
    }
}

impl WorkerExecutionLedger for JsonlWorkerExecutionLedger {
    fn record_started(
        &self,
        record: WorkerExecutionLedgerRecord,
    ) -> Result<(), WorkerExecutionLedgerError> {
        let _operation = self
            .operation_lock
            .lock()
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        if record.worker_id.trim().is_empty()
            || record.execution_id.trim().is_empty()
            || record.lease_resource_id.trim().is_empty()
            || record.fencing_token == 0
            || record.state != RemoteExecutionState::Running
        {
            return Err(WorkerExecutionLedgerError::InvalidIdentity);
        }
        if self
            .read_latest()?
            .contains_key(&worker_ledger_key(&record))
        {
            return Err(WorkerExecutionLedgerError::AlreadyExists);
        }
        self.append(&record)
    }

    fn record_completed(
        &self,
        worker_id: &str,
        request: &RemoteExecutionStatusRequest,
        outcome: RemoteExecutionOutcome,
        updated_at_unix_ms: u128,
    ) -> Result<WorkerExecutionLedgerRecord, WorkerExecutionLedgerError> {
        let _operation = self
            .operation_lock
            .lock()
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        if request.protocol_version != dco_runtime::WORKER_PROTOCOL_VERSION
            || worker_id.trim().is_empty()
            || request.execution_id.trim().is_empty()
            || request.lease_resource_id.trim().is_empty()
            || request.fencing_token == 0
        {
            return Err(WorkerExecutionLedgerError::InvalidIdentity);
        }
        let key = (
            worker_id.to_owned(),
            request.lease_resource_id.clone(),
            request.fencing_token,
        );
        let mut record = self
            .read_latest()?
            .remove(&key)
            .ok_or(WorkerExecutionLedgerError::NotFound)?;
        if record.execution_id != request.execution_id {
            return Err(WorkerExecutionLedgerError::IdentityMismatch);
        }
        if record.state != RemoteExecutionState::Running {
            return Err(WorkerExecutionLedgerError::AlreadyCompleted);
        }
        record.state = RemoteExecutionState::Completed { outcome };
        record.updated_at_unix_ms = updated_at_unix_ms;
        self.append(&record)?;
        Ok(record)
    }

    fn get_status(
        &self,
        worker_id: &str,
        request: &RemoteExecutionStatusRequest,
    ) -> Result<Option<WorkerExecutionLedgerRecord>, WorkerExecutionLedgerError> {
        let _operation = self
            .operation_lock
            .lock()
            .map_err(|e| WorkerExecutionLedgerError::Storage(e.to_string()))?;
        if request.protocol_version != dco_runtime::WORKER_PROTOCOL_VERSION
            || worker_id.trim().is_empty()
            || request.execution_id.trim().is_empty()
            || request.lease_resource_id.trim().is_empty()
            || request.fencing_token == 0
        {
            return Err(WorkerExecutionLedgerError::InvalidIdentity);
        }
        let key = (
            worker_id.to_owned(),
            request.lease_resource_id.clone(),
            request.fencing_token,
        );
        Ok(self
            .read_latest()?
            .remove(&key)
            .filter(|record| record.execution_id == request.execution_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dco_runtime::{ExecutionEvent, ExecutionEventKind, ExecutionStatus};

    fn record(status: ExecutionStatus) -> ExecutionRecord {
        let mut record = ExecutionRecord::running("task-a", "exec-a", 1);
        record.finish(
            status,
            vec![ExecutionEvent {
                node_id: "node-a".into(),
                skill_id: "text.uppercase".into(),
                kind: ExecutionEventKind::Succeeded,
                elapsed_millis: Some(4),
            }],
            None,
        );
        record
    }

    #[test]
    fn memory_store_upserts_by_execution_id() {
        let store = InMemoryExecutionStore::default();
        store
            .save(ExecutionRecord::running("task-a", "exec-a", 1))
            .unwrap();
        store.save(record(ExecutionStatus::Succeeded)).unwrap();

        let saved = store.get_execution("exec-a").unwrap().unwrap();
        assert_eq!(saved.status, ExecutionStatus::Succeeded);
        assert_eq!(store.list_by_task("task-a").unwrap().len(), 1);
    }

    #[test]
    fn jsonl_store_survives_reopen_and_returns_latest_snapshot() {
        let path = std::env::temp_dir().join(format!(
            "dco-history-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        {
            let store = JsonlExecutionStore::open(&path).unwrap();
            store
                .save(ExecutionRecord::running("task-a", "exec-a", 1))
                .unwrap();
            store.save(record(ExecutionStatus::Succeeded)).unwrap();
        }
        {
            let store = JsonlExecutionStore::open(&path).unwrap();
            let saved = store.get_execution("exec-a").unwrap().unwrap();
            assert_eq!(saved.status, ExecutionStatus::Succeeded);
            assert_eq!(saved.events.len(), 1);
        }
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod worker_ledger_tests {
    use super::*;

    use dco_runtime::{
        RemoteExecutionRequest, RemoteExecutionStatusRequest, WorkerExecutionLedgerRecord,
    };

    fn remote_request() -> RemoteExecutionRequest {
        let mut request = RemoteExecutionRequest::new(
            "task-1",
            "remote-exec-1",
            "node-1",
            "demo.echo",
            "1.0.0",
            serde_json::json!({"message":"hello"}),
        );
        request.lease_resource_id = "execution:remote-exec-1".into();
        request.fencing_token = 9;
        request
    }

    #[test]
    fn in_memory_worker_ledger_retains_terminal_result_and_checks_identity() {
        let ledger = InMemoryWorkerExecutionLedger::default();
        let request = remote_request();
        let status_request = RemoteExecutionStatusRequest::from_execution(&request);
        ledger
            .record_started(WorkerExecutionLedgerRecord::running(
                "worker-a", &request, 100,
            ))
            .unwrap();

        let completed = ledger
            .record_completed(
                "worker-a",
                &status_request,
                RemoteExecutionOutcome::Succeeded {
                    output: serde_json::json!({"ok":true}),
                },
                150,
            )
            .unwrap();
        assert!(matches!(
            completed.state,
            RemoteExecutionState::Completed { .. }
        ));

        let recovered = ledger
            .get_status("worker-a", &status_request)
            .unwrap()
            .unwrap();
        assert_eq!(recovered, completed);
        let response = ledger.query_status("worker-a", &status_request).unwrap();
        assert_eq!(response.state, recovered.state);

        let mut stale = status_request.clone();
        stale.fencing_token = 8;
        assert!(ledger.get_status("worker-a", &stale).unwrap().is_none());
        let missing = ledger.query_status("worker-a", &stale).unwrap();
        assert_eq!(missing.state, RemoteExecutionState::NotFound);
    }

    #[test]
    fn worker_ledger_rejects_duplicate_start_and_terminal_overwrite() {
        let ledger = InMemoryWorkerExecutionLedger::default();
        let request = remote_request();
        let status_request = RemoteExecutionStatusRequest::from_execution(&request);
        let started = WorkerExecutionLedgerRecord::running("worker-a", &request, 100);
        ledger.record_started(started.clone()).unwrap();
        assert_eq!(
            ledger.record_started(started),
            Err(WorkerExecutionLedgerError::AlreadyExists)
        );
        ledger
            .record_completed(
                "worker-a",
                &status_request,
                RemoteExecutionOutcome::Failed {
                    code: "failed".into(),
                    message: "no".into(),
                },
                150,
            )
            .unwrap();
        assert_eq!(
            ledger.record_completed(
                "worker-a",
                &status_request,
                RemoteExecutionOutcome::Succeeded {
                    output: serde_json::json!(null)
                },
                160
            ),
            Err(WorkerExecutionLedgerError::AlreadyCompleted)
        );
    }

    #[test]
    fn jsonl_worker_ledger_recovers_result_after_reopen() {
        let path = std::env::temp_dir().join(format!(
            "dco-worker-ledger-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        let request = remote_request();
        let status_request = RemoteExecutionStatusRequest::from_execution(&request);
        {
            let ledger = JsonlWorkerExecutionLedger::open(&path).unwrap();
            ledger
                .record_started(WorkerExecutionLedgerRecord::running(
                    "worker-a", &request, 100,
                ))
                .unwrap();
            ledger
                .record_completed(
                    "worker-a",
                    &status_request,
                    RemoteExecutionOutcome::Succeeded {
                        output: serde_json::json!({"answer":42}),
                    },
                    200,
                )
                .unwrap();
        }
        {
            let ledger = JsonlWorkerExecutionLedger::open(&path).unwrap();
            let recovered = ledger
                .get_status("worker-a", &status_request)
                .unwrap()
                .unwrap();
            assert!(matches!(
                recovered.state,
                RemoteExecutionState::Completed {
                    outcome: RemoteExecutionOutcome::Succeeded { .. }
                }
            ));
        }
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use dco_runtime::ExecutionStatus;
    use std::time::Duration;

    fn stale_running(execution_id: &str, started_at_unix_ms: u128) -> ExecutionRecord {
        let mut record = ExecutionRecord::running("task-recovery", execution_id, 2);
        record.started_at_unix_ms = started_at_unix_ms;
        record
    }

    #[test]
    fn only_stale_running_executions_are_assessed() {
        let store = InMemoryExecutionStore::default();
        store.save(stale_running("stale", 1_000)).unwrap();
        store.save(stale_running("fresh", 9_500)).unwrap();

        let mut completed = stale_running("completed", 1_000);
        completed.finish(ExecutionStatus::Succeeded, Vec::new(), None);
        store.save(completed).unwrap();

        let manager = RecoveryManager::new(Duration::from_secs(5), RecoveryPolicy::ManualOnly);
        let assessments = manager
            .scan(&store, 10_000, |_| RetrySafety::Unknown)
            .unwrap();

        assert_eq!(assessments.len(), 1);
        assert_eq!(assessments[0].record.execution_id, "stale");
        assert_eq!(assessments[0].age_ms, 9_000);
        assert_eq!(
            assessments[0].recommendation,
            RecoveryRecommendation::ManualReview
        );
    }

    #[test]
    fn retry_is_only_considered_when_host_attests_idempotency() {
        let store = InMemoryExecutionStore::default();
        store.save(stale_running("safe", 1_000)).unwrap();
        store.save(stale_running("unknown", 1_000)).unwrap();
        store.save(stale_running("unsafe", 1_000)).unwrap();

        let manager =
            RecoveryManager::new(Duration::from_secs(1), RecoveryPolicy::AllowIdempotentRetry);
        let assessments = manager
            .scan(&store, 5_000, |record| match record.execution_id.as_str() {
                "safe" => RetrySafety::Idempotent,
                "unsafe" => RetrySafety::NonIdempotent,
                _ => RetrySafety::Unknown,
            })
            .unwrap();

        assert_eq!(assessments.len(), 3);
        let safe = assessments
            .iter()
            .find(|a| a.record.execution_id == "safe")
            .unwrap();
        assert_eq!(
            safe.recommendation,
            RecoveryRecommendation::RetryMayBeConsidered
        );
        let unknown = assessments
            .iter()
            .find(|a| a.record.execution_id == "unknown")
            .unwrap();
        assert_eq!(unknown.recommendation, RecoveryRecommendation::ManualReview);
        let unsafe_record = assessments
            .iter()
            .find(|a| a.record.execution_id == "unsafe")
            .unwrap();
        assert_eq!(
            unsafe_record.reason,
            RecoveryReason::SideEffectsNotIdempotent
        );
    }

    #[test]
    fn clock_skew_does_not_mark_future_records_stale() {
        let store = InMemoryExecutionStore::default();
        store.save(stale_running("future", 20_000)).unwrap();
        let manager = RecoveryManager::new(
            Duration::from_millis(1),
            RecoveryPolicy::AllowIdempotentRetry,
        );

        let assessments = manager
            .scan(&store, 10_000, |_| RetrySafety::Idempotent)
            .unwrap();
        assert!(assessments.is_empty());
    }
}

/// In-memory atomic lease store. Suitable for one process; distributed workers
/// require a shared store with transactional compare-and-swap semantics.
#[derive(Debug, Default)]
pub struct InMemoryExecutionLeaseStore {
    state: Mutex<LeaseState>,
}

#[derive(Debug, Default)]
struct LeaseState {
    leases: BTreeMap<String, ExecutionLease>,
    fencing: BTreeMap<String, u64>,
}

impl ExecutionLeaseStore for InMemoryExecutionLeaseStore {
    fn acquire(
        &self,
        resource_id: &str,
        owner_id: &str,
        now_unix_ms: u128,
        ttl: std::time::Duration,
    ) -> Result<LeaseAcquireOutcome, ReliabilityStoreError> {
        if ttl.is_zero() {
            return Err(ReliabilityStoreError::new(
                "lease TTL must be greater than zero",
            ));
        }
        let mut state = self
            .state
            .lock()
            .map_err(|e| ReliabilityStoreError::new(e.to_string()))?;
        if let Some(current) = state.leases.get(resource_id) {
            if current.expires_at_unix_ms > now_unix_ms {
                return Ok(LeaseAcquireOutcome::Held(current.clone()));
            }
        }
        let next = state
            .fencing
            .get(resource_id)
            .copied()
            .unwrap_or(0)
            .saturating_add(1);
        state.fencing.insert(resource_id.to_owned(), next);
        let lease = ExecutionLease {
            resource_id: resource_id.to_owned(),
            owner_id: owner_id.to_owned(),
            expires_at_unix_ms: now_unix_ms.saturating_add(ttl.as_millis()),
            fencing_token: next,
        };
        state.leases.insert(resource_id.to_owned(), lease.clone());
        Ok(LeaseAcquireOutcome::Acquired(lease))
    }

    fn renew(
        &self,
        lease: &ExecutionLease,
        now_unix_ms: u128,
        ttl: std::time::Duration,
    ) -> Result<Option<ExecutionLease>, ReliabilityStoreError> {
        if ttl.is_zero() {
            return Err(ReliabilityStoreError::new(
                "lease TTL must be greater than zero",
            ));
        }
        let mut state = self
            .state
            .lock()
            .map_err(|e| ReliabilityStoreError::new(e.to_string()))?;
        let Some(current) = state.leases.get(&lease.resource_id) else {
            return Ok(None);
        };
        if current.owner_id != lease.owner_id
            || current.fencing_token != lease.fencing_token
            || current.expires_at_unix_ms <= now_unix_ms
        {
            return Ok(None);
        }
        let renewed = ExecutionLease {
            expires_at_unix_ms: now_unix_ms.saturating_add(ttl.as_millis()),
            ..current.clone()
        };
        state
            .leases
            .insert(lease.resource_id.clone(), renewed.clone());
        Ok(Some(renewed))
    }

    fn release(&self, lease: &ExecutionLease) -> Result<bool, ReliabilityStoreError> {
        let mut state = self
            .state
            .lock()
            .map_err(|e| ReliabilityStoreError::new(e.to_string()))?;
        let matches = state.leases.get(&lease.resource_id).is_some_and(|current| {
            current.owner_id == lease.owner_id && current.fencing_token == lease.fencing_token
        });
        if matches {
            state.leases.remove(&lease.resource_id);
        }
        Ok(matches)
    }
}

/// In-memory idempotency ledger. A key is reserved once and never reused,
/// including after failure; operators should issue a new logical key for a new operation.
#[derive(Debug, Default)]
pub struct InMemoryIdempotencyStore {
    entries: Mutex<BTreeMap<String, IdempotencyEntry>>,
}

impl IdempotencyStore for InMemoryIdempotencyStore {
    fn reserve(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<IdempotencyReservation, ReliabilityStoreError> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|e| ReliabilityStoreError::new(e.to_string()))?;
        if let Some(existing) = entries.get(key) {
            return Ok(IdempotencyReservation::AlreadyExists(existing.clone()));
        }
        entries.insert(
            key.to_owned(),
            IdempotencyEntry {
                key: key.to_owned(),
                execution_id: execution_id.to_owned(),
                state: IdempotencyState::InProgress,
                updated_at_unix_ms: now_unix_ms,
            },
        );
        Ok(IdempotencyReservation::Reserved)
    }

    fn mark_succeeded(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError> {
        self.update(key, execution_id, IdempotencyState::Succeeded, now_unix_ms)
    }

    fn mark_failed(
        &self,
        key: &str,
        execution_id: &str,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError> {
        self.update(key, execution_id, IdempotencyState::Failed, now_unix_ms)
    }

    fn get(&self, key: &str) -> Result<Option<IdempotencyEntry>, ReliabilityStoreError> {
        let entries = self
            .entries
            .lock()
            .map_err(|e| ReliabilityStoreError::new(e.to_string()))?;
        Ok(entries.get(key).cloned())
    }
}

impl InMemoryIdempotencyStore {
    fn update(
        &self,
        key: &str,
        execution_id: &str,
        status: IdempotencyState,
        now_unix_ms: u128,
    ) -> Result<(), ReliabilityStoreError> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|e| ReliabilityStoreError::new(e.to_string()))?;
        let Some(entry) = entries.get_mut(key) else {
            return Err(ReliabilityStoreError::new(
                "idempotency key was not reserved",
            ));
        };
        if entry.execution_id != execution_id {
            return Err(ReliabilityStoreError::new(
                "idempotency reservation owner mismatch",
            ));
        }
        entry.state = status;
        entry.updated_at_unix_ms = now_unix_ms;
        Ok(())
    }
}

#[cfg(test)]
mod reliability_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn leases_are_exclusive_and_expiry_increments_fencing_token() {
        let store = InMemoryExecutionLeaseStore::default();
        let first = match store
            .acquire("execution-a", "worker-a", 100, Duration::from_millis(50))
            .unwrap()
        {
            LeaseAcquireOutcome::Acquired(lease) => lease,
            LeaseAcquireOutcome::Held(_) => panic!("first lease should be acquired"),
        };
        assert!(matches!(
            store
                .acquire("execution-a", "worker-b", 120, Duration::from_millis(50))
                .unwrap(),
            LeaseAcquireOutcome::Held(_)
        ));
        let second = match store
            .acquire("execution-a", "worker-b", 151, Duration::from_millis(50))
            .unwrap()
        {
            LeaseAcquireOutcome::Acquired(lease) => lease,
            LeaseAcquireOutcome::Held(_) => panic!("expired lease should be reclaimable"),
        };
        assert!(second.fencing_token > first.fencing_token);
        assert!(
            !store.release(&first).unwrap(),
            "stale owner cannot release newer lease"
        );
        assert!(store.release(&second).unwrap());
    }

    #[test]
    fn lease_renewal_requires_current_unexpired_fencing_token() {
        let store = InMemoryExecutionLeaseStore::default();
        let lease = match store
            .acquire("job", "worker", 10, Duration::from_millis(100))
            .unwrap()
        {
            LeaseAcquireOutcome::Acquired(lease) => lease,
            LeaseAcquireOutcome::Held(_) => unreachable!(),
        };
        assert!(store
            .renew(&lease, 50, Duration::from_millis(100))
            .unwrap()
            .is_some());
        assert!(store
            .renew(&lease, 151, Duration::from_millis(100))
            .unwrap()
            .is_none());
    }

    #[test]
    fn idempotency_key_is_reserved_once_and_transitions_terminally() {
        let store = InMemoryIdempotencyStore::default();
        assert_eq!(
            store.reserve("key-1", "execution-1", 1).unwrap(),
            IdempotencyReservation::Reserved
        );
        assert!(matches!(
            store.reserve("key-1", "execution-2", 2).unwrap(),
            IdempotencyReservation::AlreadyExists(_)
        ));
        store.mark_succeeded("key-1", "execution-1", 3).unwrap();
        assert_eq!(
            store.get("key-1").unwrap().unwrap().state,
            IdempotencyState::Succeeded
        );
    }
}

#[cfg(test)]
mod worker_directory_tests {
    use super::*;

    use dco_runtime::{WorkerDescriptor, WorkerSkill};

    #[test]
    fn worker_directory_upserts_lists_and_removes_workers() {
        let directory = InMemoryWorkerDirectory::default();
        let worker = WorkerDescriptor::new(
            "worker-a",
            vec![WorkerSkill::new("text.uppercase", "1.0.0")],
            4,
            100,
        );
        directory.upsert(worker.clone()).unwrap();
        assert_eq!(directory.list_workers().unwrap(), vec![worker.clone()]);

        let updated = WorkerDescriptor {
            active_executions: 2,
            last_seen_unix_ms: 200,
            ..worker
        };
        directory.upsert(updated.clone()).unwrap();
        assert_eq!(directory.list_workers().unwrap(), vec![updated]);
        assert!(directory.remove("worker-a").unwrap());
        assert!(!directory.remove("worker-a").unwrap());
        assert!(directory.list_workers().unwrap().is_empty());
    }

    #[test]
    fn worker_directory_rejects_empty_worker_ids() {
        let directory = InMemoryWorkerDirectory::default();
        let worker = WorkerDescriptor::new(
            " ",
            vec![WorkerSkill::new("text.uppercase", "1.0.0")],
            1,
            100,
        );
        assert!(directory.upsert(worker).is_err());
    }
}

#[cfg(test)]
mod workflow_journal_tests {
    use super::*;

    use dco_runtime::{
        ReconciledNodeOutcome, WorkflowJournalRecord, WorkflowJournalStore, WorkflowNodeRecord,
        WorkflowNodeStatus, WorkflowRecoveryManager, WorkflowStatus,
    };
    use std::time::Duration;

    #[test]
    fn journal_round_trips_workflow_and_node_snapshots() {
        let store = InMemoryWorkflowJournalStore::default();
        let workflow = WorkflowJournalRecord::running("task-1", "workflow-1", 1);
        store.save_workflow(workflow.clone()).unwrap();
        let mut node =
            WorkflowNodeRecord::pending("task-1", "workflow-1", "node-1", "demo.echo", "1.0.0");
        node.mark_running();
        store.save_node(node.clone()).unwrap();

        assert_eq!(
            store.get_workflow("workflow-1").unwrap().unwrap().status,
            WorkflowStatus::Running
        );
        assert_eq!(
            store
                .get_node("workflow-1", "node-1")
                .unwrap()
                .unwrap()
                .status,
            WorkflowNodeStatus::Running
        );
    }

    #[test]
    fn journal_fencing_rejects_delayed_writes_from_previous_coordinator() {
        let store = InMemoryWorkflowJournalStore::default();
        let workflow = WorkflowJournalRecord::running("task-fence", "workflow-fence", 1);
        store.save_workflow(workflow.clone()).unwrap();
        store
            .claim_workflow(&workflow, workflow.clone(), "coordinator-a", 10)
            .unwrap();

        let mut node = WorkflowNodeRecord::pending(
            "task-fence",
            "workflow-fence",
            "node-1",
            "demo.echo",
            "1.0.0",
        );
        node.mark_running();
        store
            .save_node_fenced(node.clone(), "coordinator-a", 10)
            .unwrap();

        let owner_a_workflow = store.get_workflow("workflow-fence").unwrap().unwrap();
        store
            .claim_workflow(
                &owner_a_workflow,
                owner_a_workflow.clone(),
                "coordinator-b",
                11,
            )
            .unwrap();

        let mut delayed_workflow = workflow;
        delayed_workflow.finish(WorkflowStatus::Succeeded, None);
        assert!(store.save_workflow(delayed_workflow.clone()).is_err());
        assert!(matches!(
            store.save_workflow_fenced(delayed_workflow, "coordinator-a", 10),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));

        node.finish(
            WorkflowNodeStatus::Succeeded,
            Some("local".to_owned()),
            None,
        );
        assert!(store.save_node(node.clone()).is_err());
        assert!(matches!(
            store.save_node_fenced(node, "coordinator-a", 10),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));

        let current = store.get_workflow("workflow-fence").unwrap().unwrap();
        assert_eq!(current.coordinator_id.as_deref(), Some("coordinator-b"));
        assert_eq!(current.fencing_token, Some(11));
        assert_eq!(current.status, WorkflowStatus::Running);
    }

    #[test]
    fn stale_running_node_is_reported_and_requires_explicit_reconciliation() {
        let store = InMemoryWorkflowJournalStore::default();
        let mut workflow = WorkflowJournalRecord::running("task-1", "workflow-1", 1);
        workflow.updated_at_unix_ms = 1_000;
        store.save_workflow(workflow).unwrap();

        let mut node =
            WorkflowNodeRecord::pending("task-1", "workflow-1", "node-1", "demo.echo", "1.0.0");
        node.mark_running();
        node.started_at_unix_ms = Some(1_000);
        store.save_node(node).unwrap();

        let manager = WorkflowRecoveryManager::new(Duration::from_millis(500));
        let findings = manager.scan(&store, 2_000).unwrap();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].node.status, WorkflowNodeStatus::Running);

        let reconciled = manager
            .reconcile_node(
                &store,
                "workflow-1",
                "node-1",
                ReconciledNodeOutcome::Succeeded,
                "worker control plane confirmed terminal success",
            )
            .unwrap();
        assert_eq!(reconciled.status, WorkflowNodeStatus::Succeeded);
        assert_eq!(
            reconciled.reconciliation_evidence.as_deref(),
            Some("worker control plane confirmed terminal success")
        );
        assert!(manager.scan(&store, 2_000).unwrap().is_empty());
    }

    #[test]
    fn reconciliation_rejects_stale_node_snapshot() {
        let store = InMemoryWorkflowJournalStore::default();
        let workflow = WorkflowJournalRecord::running("task-cas", "workflow-cas", 1);
        store.save_workflow(workflow.clone()).unwrap();

        let mut original =
            WorkflowNodeRecord::pending("task-cas", "workflow-cas", "node-1", "demo.echo", "1.0.0");
        original.mark_running();
        store.save_node(original.clone()).unwrap();

        let mut stale_reconciled = original.clone();
        stale_reconciled.finish(
            WorkflowNodeStatus::Succeeded,
            Some("worker-a".to_owned()),
            None,
        );
        stale_reconciled.reconciliation_evidence = Some("worker reported success".to_owned());

        let mut changed = original.clone();
        changed.status = WorkflowNodeStatus::OutcomeUnknown;
        store.save_node(changed.clone()).unwrap();

        assert!(store
            .save_node_reconciled(&workflow, &original, stale_reconciled)
            .is_err());
        assert_eq!(
            store
                .get_node("workflow-cas", "node-1")
                .unwrap()
                .unwrap()
                .status,
            WorkflowNodeStatus::OutcomeUnknown
        );
    }

    #[test]
    fn reconciliation_rejects_stale_workflow_snapshot() {
        let store = InMemoryWorkflowJournalStore::default();
        let workflow = WorkflowJournalRecord::running("task-cas", "workflow-cas", 1);
        store.save_workflow(workflow.clone()).unwrap();

        let mut node =
            WorkflowNodeRecord::pending("task-cas", "workflow-cas", "node-1", "demo.echo", "1.0.0");
        node.mark_running();
        store.save_node(node.clone()).unwrap();

        let mut reconciled = node.clone();
        reconciled.finish(
            WorkflowNodeStatus::Succeeded,
            Some("worker-a".to_owned()),
            None,
        );
        reconciled.reconciliation_evidence = Some("worker reported success".to_owned());

        let mut changed_workflow = workflow.clone();
        changed_workflow.error = Some("concurrent workflow mutation".to_owned());
        store.save_workflow(changed_workflow).unwrap();

        assert!(store
            .save_node_reconciled(&workflow, &node, reconciled)
            .is_err());
        assert_eq!(
            store
                .get_node("workflow-cas", "node-1")
                .unwrap()
                .unwrap()
                .status,
            WorkflowNodeStatus::Running
        );
    }

    #[test]
    fn pending_nodes_are_not_misclassified_as_dispatched_work() {
        let store = InMemoryWorkflowJournalStore::default();
        let mut workflow = WorkflowJournalRecord::running("task-1", "workflow-1", 1);
        workflow.updated_at_unix_ms = 1_000;
        workflow.finish(WorkflowStatus::Failed, Some("coordinator stopped".into()));
        workflow.updated_at_unix_ms = 1_000;
        store.save_workflow(workflow).unwrap();
        store
            .save_node(WorkflowNodeRecord::pending(
                "task-1",
                "workflow-1",
                "node-1",
                "demo.echo",
                "1.0.0",
            ))
            .unwrap();

        let manager = WorkflowRecoveryManager::new(Duration::from_millis(500));
        let findings = manager.scan(&store, 2_000).unwrap();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].node.status, WorkflowNodeStatus::Pending);
    }
}

#[cfg(test)]
mod jsonl_workflow_journal_tests {
    use super::*;
    use dco_runtime::{
        ReconciledNodeOutcome, WorkflowJournalRecord, WorkflowJournalStore, WorkflowNodeRecord,
        WorkflowNodeStatus, WorkflowRecoveryManager, WorkflowStatus,
    };
    use std::time::Duration;

    #[test]
    fn jsonl_workflow_journal_recovers_latest_node_state_after_reopen() {
        let path = std::env::temp_dir().join(format!(
            "dco-workflow-journal-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        {
            let store = JsonlWorkflowJournalStore::open(&path).unwrap();
            store
                .save_workflow(WorkflowJournalRecord::running("task-1", "wf-1", 1))
                .unwrap();
            let mut node =
                WorkflowNodeRecord::pending("task-1", "wf-1", "n-1", "demo.echo", "1.0.0");
            store.save_node(node.clone()).unwrap();
            node.mark_running();
            store.save_node(node).unwrap();
        }
        {
            let store = JsonlWorkflowJournalStore::open(&path).unwrap();
            let node = store.get_node("wf-1", "n-1").unwrap().unwrap();
            assert_eq!(node.status, WorkflowNodeStatus::Running);
            assert_eq!(store.get_workflow("wf-1").unwrap().unwrap().node_count, 1);
        }
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_workflow_journal_rejects_delayed_stale_owner_writes() {
        let path = std::env::temp_dir().join(format!(
            "dco-workflow-fence-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        let store = JsonlWorkflowJournalStore::open(&path).unwrap();
        let workflow = WorkflowJournalRecord::running("task-fence", "wf-fence", 1);
        store.save_workflow(workflow.clone()).unwrap();
        store
            .claim_workflow(&workflow, workflow.clone(), "coordinator-a", 21)
            .unwrap();

        let mut node =
            WorkflowNodeRecord::pending("task-fence", "wf-fence", "n-1", "demo.echo", "1.0.0");
        node.mark_running();
        store
            .save_node_fenced(node.clone(), "coordinator-a", 21)
            .unwrap();

        let owner_a_workflow = store.get_workflow("wf-fence").unwrap().unwrap();
        store
            .claim_workflow(
                &owner_a_workflow,
                owner_a_workflow.clone(),
                "coordinator-b",
                22,
            )
            .unwrap();

        let mut current_node = node.clone();
        current_node.mark_running();
        store
            .save_node_fenced(current_node, "coordinator-b", 22)
            .unwrap();

        let mut delayed_workflow = workflow;
        delayed_workflow.finish(WorkflowStatus::Succeeded, None);
        assert!(store.save_workflow(delayed_workflow.clone()).is_err());
        assert!(matches!(
            store.save_workflow_fenced(delayed_workflow, "coordinator-a", 21),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));

        let mut delayed_node = node;
        delayed_node.finish(
            WorkflowNodeStatus::Succeeded,
            Some("local".to_owned()),
            None,
        );
        assert!(store.save_node(delayed_node.clone()).is_err());
        assert!(matches!(
            store.save_node_fenced(delayed_node, "coordinator-a", 21),
            Err(WorkflowJournalFenceError::StaleCoordinator)
        ));
        let current = store.get_workflow("wf-fence").unwrap().unwrap();
        assert_eq!(current.coordinator_id.as_deref(), Some("coordinator-b"));
        assert_eq!(current.fencing_token, Some(22));

        drop(store);
        let reopened = JsonlWorkflowJournalStore::open(&path).unwrap();
        let persisted = reopened.get_workflow("wf-fence").unwrap().unwrap();
        assert_eq!(persisted.coordinator_id.as_deref(), Some("coordinator-b"));
        assert_eq!(persisted.fencing_token, Some(22));
        let persisted_node = reopened.get_node("wf-fence", "n-1").unwrap().unwrap();
        assert_eq!(
            persisted_node.coordinator_id.as_deref(),
            Some("coordinator-b")
        );
        assert_eq!(persisted_node.fencing_token, Some(22));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_reconciliation_rejects_stale_node_snapshot() {
        let path = std::env::temp_dir().join(format!(
            "dco-workflow-journal-cas-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        {
            let store = JsonlWorkflowJournalStore::open(&path).unwrap();
            let workflow = WorkflowJournalRecord::running("task-cas", "workflow-cas", 1);
            store.save_workflow(workflow.clone()).unwrap();

            let mut original = WorkflowNodeRecord::pending(
                "task-cas",
                "workflow-cas",
                "node-1",
                "demo.echo",
                "1.0.0",
            );
            original.mark_running();
            store.save_node(original.clone()).unwrap();

            let mut stale_reconciled = original.clone();
            stale_reconciled.finish(
                WorkflowNodeStatus::Succeeded,
                Some("worker-a".to_owned()),
                None,
            );
            stale_reconciled.reconciliation_evidence = Some("worker reported success".to_owned());

            let mut changed = original.clone();
            changed.status = WorkflowNodeStatus::OutcomeUnknown;
            store.save_node(changed).unwrap();

            assert!(store
                .save_node_reconciled(&workflow, &original, stale_reconciled)
                .is_err());

            let manager = WorkflowRecoveryManager::new(Duration::from_millis(1));
            let reconciled = manager
                .reconcile_node(
                    &store,
                    "workflow-cas",
                    "node-1",
                    ReconciledNodeOutcome::Succeeded,
                    "original worker ledger confirmed success",
                )
                .unwrap();
            assert_eq!(reconciled.status, WorkflowNodeStatus::Succeeded);
        }
        {
            let reopened = JsonlWorkflowJournalStore::open(&path).unwrap();
            assert_eq!(
                reopened
                    .get_node("workflow-cas", "node-1")
                    .unwrap()
                    .unwrap()
                    .status,
                WorkflowNodeStatus::Succeeded
            );
        }
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn in_memory_policy_audit_sink_preserves_decision_metadata() {
        let sink = InMemoryPolicyAuditSink::default();
        let event = PolicyAuditEvent {
            task_id: "task-1".into(),
            execution_id: "execution-1".into(),
            skill_id: "reports.read".into(),
            principal_id: Some("service:reports".into()),
            tenant_id: Some("tenant-a".into()),
            requesting_agent_id: Some("agent-a".into()),
            required_permissions: vec!["records:read".into()],
            resource_attribute_keys: vec!["account_id".into()],
            policy_version: Some(3),
            decision: dco_security::PolicyAuditDecision::Denied,
            denial_reason: Some(dco_security::PolicyDenialReason::PrincipalNotGranted),
            decided_at_unix_ms: 123,
        };
        sink.record(event.clone()).unwrap();
        assert_eq!(sink.events().unwrap(), vec![event]);
    }
    #[test]
    fn policy_governance_requires_independent_approvals_before_publish() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyGovernance,
            PolicyGovernanceConfig, VersionedIdentityPolicy,
        };
        use std::sync::Arc;

        let store = Arc::new(InMemoryPolicyChangeStore::default());
        let governance =
            PolicyGovernance::new(store.clone(), PolicyGovernanceConfig::new(2).unwrap());
        let initial =
            IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]);
        let policy = VersionedIdentityPolicy::new(initial);
        let proposed = IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read").for_skill("reports.read"),
        )]);

        governance
            .propose(
                "change-1",
                "admin:author",
                "Narrow report access",
                1,
                proposed,
                10,
            )
            .unwrap();
        assert!(governance.approve("change-1", "admin:author", 11).is_err());
        let first = governance
            .approve("change-1", "admin:reviewer-a", 12)
            .unwrap();
        assert_eq!(first.status, PolicyChangeStatus::PendingApproval);
        assert!(governance.publish("change-1", &policy, 13).is_err());

        let approved = governance
            .approve("change-1", "admin:reviewer-b", 14)
            .unwrap();
        assert_eq!(approved.status, PolicyChangeStatus::Approved);
        let published = governance.publish("change-1", &policy, 15).unwrap();
        assert_eq!(published.status, PolicyChangeStatus::Published);
        assert_eq!(published.published_version, Some(2));
        assert_eq!(policy.current_version().unwrap(), 2);
        assert_eq!(
            policy.snapshot().unwrap().last_change_id(),
            Some("change-1")
        );
    }

    #[test]
    fn policy_change_store_reports_revision_conflicts_explicitly() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyChangeStore, PolicyChangeStoreError,
            PolicyGovernance, PolicyGovernanceConfig,
        };
        use std::sync::Arc;

        let store = Arc::new(InMemoryPolicyChangeStore::default());
        let governance =
            PolicyGovernance::new(store.clone(), PolicyGovernanceConfig::new(1).unwrap());
        let original = governance
            .propose(
                "change-cas",
                "admin:author",
                "Grant report access",
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                10,
            )
            .unwrap();

        governance
            .approve("change-cas", "admin:reviewer", 11)
            .unwrap();

        let mut stale_snapshot = original;
        stale_snapshot.revision = 2;
        assert_eq!(
            store.compare_and_swap("change-cas", 1, stale_snapshot),
            Err(PolicyChangeStoreError::RevisionConflict)
        );
    }

    #[test]
    fn policy_governance_expires_approved_proposals_before_publication() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyGovernance,
            PolicyGovernanceConfig, PolicyGovernanceError, VersionedIdentityPolicy,
        };
        use std::sync::Arc;

        let store = Arc::new(InMemoryPolicyChangeStore::default());
        let config = PolicyGovernanceConfig::new(1)
            .unwrap()
            .with_proposal_ttl_ms(10)
            .unwrap();
        let governance = PolicyGovernance::new(store, config);
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new(std::iter::empty::<(
            String,
            CapabilityGrant,
        )>()));

        governance
            .propose(
                "change-expiring",
                "admin:author",
                "Grant report access",
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                100,
            )
            .unwrap();
        let approved = governance
            .approve("change-expiring", "admin:reviewer", 105)
            .unwrap();
        assert_eq!(approved.status, PolicyChangeStatus::Approved);
        assert_eq!(approved.expires_at_unix_ms, Some(110));

        assert_eq!(
            governance.publish("change-expiring", &policy, 110),
            Err(PolicyGovernanceError::ProposalExpired)
        );
        let expired = governance.get("change-expiring").unwrap().unwrap();
        assert_eq!(expired.status, PolicyChangeStatus::Expired);
        assert_eq!(expired.revision, 3);
        assert_eq!(policy.current_version().unwrap(), 1);
    }

    #[test]
    fn policy_governance_rejects_stale_proposal_and_records_state() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyGovernance,
            PolicyGovernanceConfig, VersionedIdentityPolicy,
        };
        use std::sync::Arc;

        let store = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = PolicyGovernance::new(store, PolicyGovernanceConfig::new(1).unwrap());
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new([(
            "service:reports",
            CapabilityGrant::new("records:read"),
        )]));
        governance
            .propose(
                "change-stale",
                "admin:author",
                "Change report grants",
                1,
                IdentityPolicy::new([] as [(String, CapabilityGrant); 0]),
                1,
            )
            .unwrap();
        policy
            .replace(
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:write"))]),
            )
            .unwrap();
        governance
            .approve("change-stale", "admin:reviewer", 2)
            .unwrap();
        assert!(governance.publish("change-stale", &policy, 3).is_err());
        assert_eq!(
            governance.get("change-stale").unwrap().unwrap().status,
            PolicyChangeStatus::Stale
        );
        assert_eq!(policy.current_version().unwrap(), 2);
    }

    #[test]
    fn jsonl_policy_change_store_reopens_latest_governance_state() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyChangeStore,
            PolicyGovernance, PolicyGovernanceConfig,
        };
        use std::sync::Arc;

        let path = std::env::temp_dir().join(format!(
            "dco-policy-changes-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        {
            let store = Arc::new(JsonlPolicyChangeStore::open(&path).unwrap());
            let governance = PolicyGovernance::new(store, PolicyGovernanceConfig::new(1).unwrap());
            governance
                .propose(
                    "change-jsonl",
                    "admin:author",
                    "Add report access",
                    1,
                    IdentityPolicy::new([(
                        "service:reports",
                        CapabilityGrant::new("records:read"),
                    )]),
                    100,
                )
                .unwrap();
            let approved = governance
                .approve("change-jsonl", "admin:reviewer", 110)
                .unwrap();
            assert_eq!(approved.status, PolicyChangeStatus::Approved);
        }
        {
            let reopened = JsonlPolicyChangeStore::open(&path).unwrap();
            let record = reopened.get("change-jsonl").unwrap().unwrap();
            assert_eq!(record.status, PolicyChangeStatus::Approved);
            assert_eq!(record.approvals.len(), 1);
            assert_eq!(record.revision, 2);

            let history = reopened.history("change-jsonl").unwrap();
            assert_eq!(
                history
                    .iter()
                    .map(|snapshot| snapshot.revision)
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );
            assert_eq!(history[0].status, PolicyChangeStatus::PendingApproval);
            assert_eq!(history[1].status, PolicyChangeStatus::Approved);
        }
        let _ = fs::remove_file(path);
    }

    #[test]
    fn policy_governance_overview_is_read_only_and_reports_expiry_due() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyGovernance,
            PolicyGovernanceConfig,
        };
        use std::sync::Arc;

        let store = Arc::new(InMemoryPolicyChangeStore::default());
        let config = PolicyGovernanceConfig::new(1)
            .unwrap()
            .with_proposal_ttl_ms(10)
            .unwrap();
        let governance = PolicyGovernance::new(store, config);
        let policy =
            IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]);

        governance
            .propose(
                "pending",
                "admin:a",
                "Pending change",
                1,
                policy.clone(),
                100,
            )
            .unwrap();
        governance
            .propose("approved", "admin:b", "Approved change", 1, policy, 105)
            .unwrap();
        governance
            .approve("approved", "admin:reviewer", 106)
            .unwrap();

        let overview = governance.overview(110).unwrap();
        assert_eq!(overview.total_proposals, 2);
        assert_eq!(overview.pending_approval, 1);
        assert_eq!(overview.approved, 1);
        assert_eq!(overview.expired_awaiting_transition, 1);
        assert_eq!(overview.expired, 0);

        // Inspection reports expiry without mutating the persisted lifecycle.
        assert_eq!(
            governance.get("pending").unwrap().unwrap().status,
            PolicyChangeStatus::PendingApproval
        );
        assert_eq!(
            governance.get("approved").unwrap().unwrap().status,
            PolicyChangeStatus::Approved
        );
    }

    #[test]
    fn in_memory_policy_change_store_retains_revision_history() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyGovernance, PolicyGovernanceConfig,
        };
        use std::sync::Arc;

        let store = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = PolicyGovernance::new(store, PolicyGovernanceConfig::new(1).unwrap());
        governance
            .propose(
                "change-memory",
                "admin:author",
                "Add report access",
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                100,
            )
            .unwrap();
        governance
            .approve("change-memory", "admin:reviewer", 110)
            .unwrap();

        let history = governance.history("change-memory").unwrap();
        assert_eq!(
            history
                .iter()
                .map(|snapshot| snapshot.revision)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn policy_governance_resumes_interrupted_publication_without_reapplying() {
        use dco_security::{
            CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyChangeStore,
            PolicyGovernance, PolicyGovernanceConfig, VersionedIdentityPolicy,
        };
        use std::sync::Arc;

        let store = Arc::new(InMemoryPolicyChangeStore::default());
        let governance =
            PolicyGovernance::new(store.clone(), PolicyGovernanceConfig::new(1).unwrap());
        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new(std::iter::empty::<(
            String,
            CapabilityGrant,
        )>()));
        let proposed =
            IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]);
        let proposal = governance
            .propose(
                "change-recovery",
                "admin:author",
                "Grant report access",
                1,
                proposed,
                1,
            )
            .unwrap();
        governance
            .approve("change-recovery", "admin:reviewer", 2)
            .unwrap();

        // Simulate a crash after the policy snapshot changed but before the
        // governance record could be advanced from Publishing to Published.
        let mut publishing = governance.get("change-recovery").unwrap().unwrap();
        publishing.status = PolicyChangeStatus::Publishing;
        publishing.revision += 1;
        publishing.updated_at_unix_ms = 3;
        store
            .compare_and_swap("change-recovery", 2, publishing)
            .unwrap();
        policy
            .replace_for_change(1, proposal.proposal_id.clone(), proposal.proposed_policy)
            .unwrap();

        let recovered = governance
            .resume_publication("change-recovery", &policy, 4)
            .unwrap();
        assert_eq!(recovered.status, PolicyChangeStatus::Published);
        assert_eq!(recovered.published_version, Some(2));
        assert_eq!(policy.current_version().unwrap(), 2);
    }
}

#[cfg(test)]
mod phase_4_8_governance_integration_tests {
    use super::*;
    use dco_core::{ExecutionMode, SkillContext, SkillManifest};
    use dco_security::{
        CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyEngine, PolicyGovernance,
        PolicyGovernanceAccessError, PolicyGovernanceAccessRequest, PolicyGovernanceAction,
        PolicyGovernanceActor, PolicyGovernanceAdmin, PolicyGovernanceAdminError,
        PolicyGovernanceAuthorizer, PolicyGovernanceConfig, VersionedIdentityPolicy,
    };
    use std::collections::HashSet;
    use std::sync::Arc;

    struct AllowActions(HashSet<(String, PolicyGovernanceAction)>);

    impl PolicyGovernanceAuthorizer for AllowActions {
        fn authorize(
            &self,
            request: &PolicyGovernanceAccessRequest,
        ) -> Result<(), PolicyGovernanceAccessError> {
            if self
                .0
                .contains(&(request.principal_id.clone(), request.action))
            {
                Ok(())
            } else {
                Err(PolicyGovernanceAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                })
            }
        }
    }

    #[test]
    fn governed_policy_publication_is_authorized_persisted_and_activates_grants() {
        let path = std::env::temp_dir().join(format!(
            "dco-phase48-governance-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);

        let policy = VersionedIdentityPolicy::new(IdentityPolicy::new(Vec::<(
            String,
            CapabilityGrant,
        )>::new()));
        let context =
            SkillContext::new("task", "execution", Vec::new()).with_principal_id("service:reports");
        let manifest = SkillManifest::new(
            "reports.read",
            "Read report records",
            "1.0.0",
            ExecutionMode::Deterministic,
            vec!["records:read".to_owned()],
        );
        assert!(policy.authorize(&manifest, &context).is_err());

        let allowed = HashSet::from([
            ("admin:author".to_owned(), PolicyGovernanceAction::Propose),
            ("admin:reviewer".to_owned(), PolicyGovernanceAction::Approve),
            (
                "admin:publisher".to_owned(),
                PolicyGovernanceAction::Publish,
            ),
        ]);
        let authorizer = Arc::new(AllowActions(allowed));

        {
            let store = Arc::new(JsonlPolicyChangeStore::open(&path).unwrap());
            let governance = Arc::new(PolicyGovernance::new(
                store.clone(),
                PolicyGovernanceConfig::new(1).unwrap(),
            ));
            let admin = PolicyGovernanceAdmin::new(governance, authorizer.clone());
            let author = PolicyGovernanceActor::new("admin:author").unwrap();
            let reviewer = PolicyGovernanceActor::new("admin:reviewer").unwrap();
            let publisher = PolicyGovernanceActor::new("admin:publisher").unwrap();
            let unauthorized = PolicyGovernanceActor::new("admin:observer").unwrap();

            admin
                .propose(
                    &author,
                    "phase48-change",
                    "Grant report read access",
                    1,
                    IdentityPolicy::new([(
                        "service:reports",
                        CapabilityGrant::new("records:read"),
                    )]),
                    100,
                )
                .unwrap();
            admin.approve(&reviewer, "phase48-change", 110).unwrap();

            let denied = admin.publish(&unauthorized, "phase48-change", &policy, 120);
            assert!(matches!(
                denied,
                Err(PolicyGovernanceAdminError::Access(
                    PolicyGovernanceAccessError::AccessDenied {
                        action: PolicyGovernanceAction::Publish,
                        ..
                    }
                ))
            ));
            assert_eq!(policy.current_version(), Ok(1));
            assert_eq!(
                store.get("phase48-change").unwrap().unwrap().status,
                PolicyChangeStatus::Approved
            );

            let published = admin
                .publish(&publisher, "phase48-change", &policy, 130)
                .unwrap();
            assert_eq!(published.status, PolicyChangeStatus::Published);
            assert_eq!(published.published_version, Some(2));
            assert_eq!(policy.authorize(&manifest, &context), Ok(()));
        }

        let reopened = JsonlPolicyChangeStore::open(&path).unwrap();
        let history = reopened.history("phase48-change").unwrap();
        assert_eq!(
            history
                .iter()
                .map(|record| record.revision)
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(
            history.last().unwrap().status,
            PolicyChangeStatus::Published
        );
        assert_eq!(history.last().unwrap().published_version, Some(2));
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_9_policy_durability_tests {
    use super::*;
    use dco_security::{
        CapabilityGrant, IdentityPolicy, PolicyGovernance, PolicyGovernanceAccessError,
        PolicyGovernanceAccessRequest, PolicyGovernanceAction, PolicyGovernanceActor,
        PolicyGovernanceAdmin, PolicyGovernanceAuthorizer, PolicyGovernanceConfig,
        PolicyGovernanceError, PolicySnapshotStore, PolicySnapshotStoreError,
        VersionedIdentityPolicy, VersionedPolicyRecord,
    };
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct AllowGovernanceActions(HashSet<(String, PolicyGovernanceAction)>);

    impl PolicyGovernanceAuthorizer for AllowGovernanceActions {
        fn authorize(
            &self,
            request: &PolicyGovernanceAccessRequest,
        ) -> Result<(), PolicyGovernanceAccessError> {
            if self
                .0
                .contains(&(request.principal_id.clone(), request.action))
            {
                Ok(())
            } else {
                Err(PolicyGovernanceAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                })
            }
        }
    }

    struct CommitThenFailOnce {
        inner: JsonlPolicySnapshotStore,
        fail_after_commit: AtomicBool,
    }

    impl PolicySnapshotStore for CommitThenFailOnce {
        fn load(
            &self,
        ) -> Result<Option<dco_security::VersionedPolicyRecord>, PolicySnapshotStoreError> {
            self.inner.load()
        }

        fn initialize(
            &self,
            initial: dco_security::VersionedPolicyRecord,
        ) -> Result<dco_security::VersionedPolicyRecord, PolicySnapshotStoreError> {
            self.inner.initialize(initial)
        }

        fn compare_and_swap(
            &self,
            expected_version: u64,
            next: dco_security::VersionedPolicyRecord,
        ) -> Result<(), PolicySnapshotStoreError> {
            self.inner.compare_and_swap(expected_version, next)?;
            if self.fail_after_commit.swap(false, Ordering::SeqCst) {
                return Err(PolicySnapshotStoreError::Backend(
                    "simulated interruption after durable policy commit".to_owned(),
                ));
            }
            Ok(())
        }
    }

    #[test]
    fn jsonl_policy_snapshot_store_reopens_latest_generation() {
        let path = std::env::temp_dir().join(format!(
            "dco-policy-snapshot-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        let initial = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        {
            let store = JsonlPolicySnapshotStore::open(&path).unwrap();
            let policy =
                VersionedIdentityPolicy::load_or_initialize(initial.clone(), &store).unwrap();
            assert_eq!(policy.current_version().unwrap(), 1);
            policy
                .replace_for_change_durable(
                    1,
                    "snapshot-change",
                    IdentityPolicy::new([(
                        "service:reports",
                        CapabilityGrant::new("records:read"),
                    )]),
                    &store,
                )
                .unwrap();
            assert_eq!(store.load().unwrap().unwrap().version, 2);
        }
        {
            let store = JsonlPolicySnapshotStore::open(&path).unwrap();
            let policy = VersionedIdentityPolicy::load_or_initialize(initial, &store).unwrap();
            let snapshot = policy.snapshot().unwrap();
            assert_eq!(snapshot.version(), 2);
            assert_eq!(snapshot.last_change_id(), Some("snapshot-change"));
            assert_eq!(
                snapshot.grants_for("service:reports")[0].permission,
                "records:read"
            );
        }
        let _ = fs::remove_file(path);
    }

    #[test]
    fn durable_publication_recovers_after_policy_commit_before_ledger_completion() {
        let ledger_path = std::env::temp_dir().join(format!(
            "dco-policy-ledger-recovery-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let policy_path = std::env::temp_dir().join(format!(
            "dco-policy-snapshot-recovery-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&ledger_path);
        let _ = fs::remove_file(&policy_path);

        let empty_policy = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let allow = Arc::new(AllowGovernanceActions(HashSet::from([
            (
                "admin:publisher".to_owned(),
                PolicyGovernanceAction::Publish,
            ),
            (
                "admin:publisher".to_owned(),
                PolicyGovernanceAction::ResumePublication,
            ),
        ])));
        let actor = PolicyGovernanceActor::new("admin:publisher").unwrap();

        {
            let ledger = Arc::new(JsonlPolicyChangeStore::open(&ledger_path).unwrap());
            let governance = Arc::new(PolicyGovernance::new(
                ledger,
                PolicyGovernanceConfig::new(1).unwrap(),
            ));
            governance
                .propose(
                    "durable-recovery",
                    "admin:author",
                    "Grant report read access",
                    1,
                    IdentityPolicy::new([(
                        "service:reports",
                        CapabilityGrant::new("records:read"),
                    )]),
                    100,
                )
                .unwrap();
            governance
                .approve("durable-recovery", "admin:reviewer", 110)
                .unwrap();

            let snapshot_store = JsonlPolicySnapshotStore::open(&policy_path).unwrap();
            let policy =
                VersionedIdentityPolicy::load_or_initialize(empty_policy.clone(), &snapshot_store)
                    .unwrap();
            let faulting_store = CommitThenFailOnce {
                inner: snapshot_store,
                fail_after_commit: AtomicBool::new(true),
            };
            let admin = PolicyGovernanceAdmin::new(governance, allow.clone());

            let result =
                admin.publish_durable(&actor, "durable-recovery", &policy, &faulting_store, 120);
            assert!(matches!(
                result,
                Err(dco_security::PolicyGovernanceAdminError::Governance(
                    PolicyGovernanceError::Policy(_)
                ))
            ));
            // The durable store committed, but the old process did not expose
            // the new generation in its in-memory policy after the ambiguous error.
            assert_eq!(policy.current_version().unwrap(), 1);
        }

        {
            let ledger = Arc::new(JsonlPolicyChangeStore::open(&ledger_path).unwrap());
            let governance = Arc::new(PolicyGovernance::new(
                ledger.clone(),
                PolicyGovernanceConfig::new(1).unwrap(),
            ));
            let snapshot_store = JsonlPolicySnapshotStore::open(&policy_path).unwrap();
            let policy =
                VersionedIdentityPolicy::load_or_initialize(empty_policy, &snapshot_store).unwrap();
            assert_eq!(policy.current_version().unwrap(), 2);
            let admin = PolicyGovernanceAdmin::new(governance, allow);
            let recovered = admin
                .resume_publication_durable(
                    &actor,
                    "durable-recovery",
                    &policy,
                    &snapshot_store,
                    130,
                )
                .unwrap();
            assert_eq!(
                recovered.status,
                dco_security::PolicyChangeStatus::Published
            );
            assert_eq!(recovered.published_version, Some(2));
            assert_eq!(recovered.revision, 4);
            let snapshot = policy.snapshot().unwrap();
            assert_eq!(snapshot.version(), 2);
            assert_eq!(snapshot.last_change_id(), Some("durable-recovery"));
            let persisted = ledger.get("durable-recovery").unwrap().unwrap();
            assert_eq!(
                persisted.status,
                dco_security::PolicyChangeStatus::Published
            );
            assert_eq!(persisted.revision, 4);
        }

        let _ = fs::remove_file(ledger_path);
        let _ = fs::remove_file(policy_path);
    }

    #[test]
    fn durable_policy_store_rejects_stale_generation_without_overwrite() {
        let store = InMemoryPolicySnapshotStore::default();
        let initial = VersionedPolicyRecord {
            version: 1,
            policy: IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new()),
            last_change_id: None,
        };
        store.initialize(initial).unwrap();
        let next = VersionedPolicyRecord {
            version: 2,
            policy: IdentityPolicy::new([(
                "service:reports",
                CapabilityGrant::new("records:read"),
            )]),
            last_change_id: Some("change-a".to_owned()),
        };
        store.compare_and_swap(1, next.clone()).unwrap();
        assert_eq!(
            store.compare_and_swap(
                1,
                VersionedPolicyRecord {
                    version: 2,
                    policy: IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new()),
                    last_change_id: Some("stale-change".to_owned()),
                }
            ),
            Err(PolicySnapshotStoreError::RevisionConflict)
        );
        assert_eq!(store.load().unwrap(), Some(next));
    }
}

#[cfg(test)]
mod phase_4_10_policy_consistency_tests {
    use super::*;
    use dco_security::{
        CapabilityGrant, IdentityPolicy, PolicyChangeStatus, PolicyGovernance,
        PolicyGovernanceAccessError, PolicyGovernanceAccessRequest, PolicyGovernanceAction,
        PolicyGovernanceActor, PolicyGovernanceAdmin, PolicyGovernanceAuthorizer,
        PolicyGovernanceConfig, PolicyGovernanceConsistencyStatus, PolicyGovernanceHealthEvent,
        PolicyGovernanceHealthEventMode, PolicyGovernanceHealthEventSink,
        PolicyGovernanceHealthEventTransitionKind, PolicyGovernanceHealthFinding,
        PolicyGovernanceHealthReasonCode, PolicyGovernanceHealthSeverity,
        PolicyGovernanceHealthStatus, VersionedIdentityPolicy,
    };
    use std::collections::HashSet;
    use std::sync::Arc;

    struct ActionAuthorizer(HashSet<(String, PolicyGovernanceAction)>);

    impl PolicyGovernanceAuthorizer for ActionAuthorizer {
        fn authorize(
            &self,
            request: &PolicyGovernanceAccessRequest,
        ) -> Result<(), PolicyGovernanceAccessError> {
            if self
                .0
                .contains(&(request.principal_id.clone(), request.action))
            {
                Ok(())
            } else {
                Err(PolicyGovernanceAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                })
            }
        }
    }

    #[test]
    fn durable_policy_and_published_ledger_inspect_as_consistent() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = PolicyGovernance::new(ledger, PolicyGovernanceConfig::new(1).unwrap());
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let policy = VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();

        governance
            .propose(
                "consistency-ok",
                "admin:author",
                "Grant read",
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                10,
            )
            .unwrap();
        governance
            .approve("consistency-ok", "admin:reviewer", 11)
            .unwrap();
        governance
            .publish_durable("consistency-ok", &policy, &snapshot_store, 12)
            .unwrap();

        let report = governance
            .inspect_consistency(&policy, &snapshot_store)
            .unwrap();
        assert_eq!(report.status, PolicyGovernanceConsistencyStatus::Consistent);
        assert_eq!(report.active_policy_version, 2);
        assert_eq!(report.durable_policy_version, Some(2));
        assert_eq!(
            report.active_policy_change_id.as_deref(),
            Some("consistency-ok")
        );
    }

    #[test]
    fn interrupted_publication_is_detected_and_requires_authorized_reconciliation() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            ledger.clone(),
            PolicyGovernanceConfig::new(1).unwrap(),
        ));
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let policy = VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();

        governance
            .propose(
                "consistency-pending",
                "admin:author",
                "Grant read",
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                10,
            )
            .unwrap();
        governance
            .approve("consistency-pending", "admin:reviewer", 11)
            .unwrap();

        // Put the ledger in Publishing, then commit the policy snapshot as if
        // the process stopped before writing Published.
        let mut record = ledger.get("consistency-pending").unwrap().unwrap();
        let expected_revision = record.revision;
        record.status = PolicyChangeStatus::Publishing;
        record.revision += 1;
        record.updated_at_unix_ms = 12;
        ledger
            .compare_and_swap("consistency-pending", expected_revision, record)
            .unwrap();
        policy
            .replace_for_change_durable(
                1,
                "consistency-pending",
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                &snapshot_store,
            )
            .unwrap();

        let report = governance
            .inspect_consistency(&policy, &snapshot_store)
            .unwrap();
        assert_eq!(
            report.status,
            PolicyGovernanceConsistencyStatus::PublicationPending
        );

        let authorizer = Arc::new(ActionAuthorizer(HashSet::from([(
            "admin:reconciler".to_owned(),
            PolicyGovernanceAction::ReadConsistency,
        )])));
        let admin = PolicyGovernanceAdmin::new(governance, authorizer);
        let actor = PolicyGovernanceActor::new("admin:reconciler").unwrap();
        let authorized_report = admin
            .inspect_consistency(&actor, &policy, &snapshot_store)
            .unwrap();
        assert_eq!(
            authorized_report.status,
            PolicyGovernanceConsistencyStatus::PublicationPending
        );

        let denied = admin.reconcile_publication_durable(
            &actor,
            "consistency-pending",
            &policy,
            &snapshot_store,
            13,
        );
        assert!(matches!(
            denied,
            Err(dco_security::PolicyGovernanceAdminError::Access(
                PolicyGovernanceAccessError::AccessDenied {
                    action: PolicyGovernanceAction::ReconcilePublication,
                    ..
                }
            ))
        ));
        assert_eq!(
            ledger.get("consistency-pending").unwrap().unwrap().status,
            PolicyChangeStatus::Publishing
        );

        // Grant reconciliation independently; it completes the ledger without
        // applying a second policy generation.
        let authorizer = Arc::new(ActionAuthorizer(HashSet::from([
            (
                "admin:reconciler".to_owned(),
                PolicyGovernanceAction::ReadConsistency,
            ),
            (
                "admin:reconciler".to_owned(),
                PolicyGovernanceAction::ReconcilePublication,
            ),
        ])));
        let admin = PolicyGovernanceAdmin::new(
            Arc::new(PolicyGovernance::new(
                ledger.clone(),
                PolicyGovernanceConfig::new(1).unwrap(),
            )),
            authorizer,
        );
        admin
            .reconcile_publication_durable(
                &actor,
                "consistency-pending",
                &policy,
                &snapshot_store,
                14,
            )
            .unwrap();
        assert_eq!(policy.current_version().unwrap(), 2);
        assert_eq!(
            ledger.get("consistency-pending").unwrap().unwrap().status,
            PolicyChangeStatus::Published
        );
    }

    #[test]
    fn inspection_detects_in_memory_policy_drift_from_durable_snapshot() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = PolicyGovernance::new(ledger, PolicyGovernanceConfig::new(1).unwrap());
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let policy = VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();

        policy
            .replace(
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
            )
            .unwrap();

        let report = governance
            .inspect_consistency(&policy, &snapshot_store)
            .unwrap();
        assert_eq!(
            report.status,
            PolicyGovernanceConsistencyStatus::InMemoryPolicyOutOfSync
        );
        assert_eq!(report.active_policy_version, 2);
        assert_eq!(report.durable_policy_version, Some(1));
    }

    #[test]
    fn inspection_detects_governance_ledger_ahead_of_restored_policy() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance =
            PolicyGovernance::new(ledger.clone(), PolicyGovernanceConfig::new(1).unwrap());
        let published_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let publishing_policy =
            VersionedIdentityPolicy::load_or_initialize(empty.clone(), &published_store).unwrap();
        governance
            .propose(
                "ledger-ahead",
                "admin:author",
                "Grant read",
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                10,
            )
            .unwrap();
        governance
            .approve("ledger-ahead", "admin:reviewer", 11)
            .unwrap();
        governance
            .publish_durable("ledger-ahead", &publishing_policy, &published_store, 12)
            .unwrap();

        // A separately restored stale snapshot is inspected against the
        // already-published governance ledger.
        let stale_store = InMemoryPolicySnapshotStore::default();
        let stale_policy =
            VersionedIdentityPolicy::load_or_initialize(empty, &stale_store).unwrap();
        let report = governance
            .inspect_consistency(&stale_policy, &stale_store)
            .unwrap();
        assert_eq!(
            report.status,
            PolicyGovernanceConsistencyStatus::LedgerAheadOfPolicy
        );
    }

    #[test]
    fn operational_health_reports_stale_publication_and_expired_proposal_without_mutation() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            ledger.clone(),
            PolicyGovernanceConfig::new(1)
                .unwrap()
                .with_proposal_ttl_ms(5)
                .unwrap(),
        ));
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let policy = VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();

        governance
            .propose(
                "health-expired",
                "admin:author",
                "Expired pending proposal",
                1,
                IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new()),
                10,
            )
            .unwrap();
        governance
            .propose(
                "health-publishing",
                "admin:author",
                "Interrupted publication",
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
                20,
            )
            .unwrap();
        governance
            .approve("health-publishing", "admin:reviewer", 21)
            .unwrap();

        let mut publishing = ledger.get("health-publishing").unwrap().unwrap();
        let expected_revision = publishing.revision;
        publishing.status = PolicyChangeStatus::Publishing;
        publishing.revision += 1;
        publishing.updated_at_unix_ms = 22;
        ledger
            .compare_and_swap("health-publishing", expected_revision, publishing)
            .unwrap();

        // Health reads are separately authorized. They do not implicitly
        // grant proposal-read or publication-reconciliation capabilities.
        let actor = PolicyGovernanceActor::new("admin:observer").unwrap();
        let denied_admin = PolicyGovernanceAdmin::new(
            governance.clone(),
            Arc::new(ActionAuthorizer(HashSet::new())),
        );
        assert!(denied_admin
            .inspect_health(&actor, &policy, &snapshot_store, 100, 50)
            .is_err());

        let admin = PolicyGovernanceAdmin::new(
            governance.clone(),
            Arc::new(ActionAuthorizer(HashSet::from([(
                "admin:observer".to_owned(),
                PolicyGovernanceAction::ReadHealth,
            )]))),
        );
        let report = admin
            .inspect_health(&actor, &policy, &snapshot_store, 100, 50)
            .unwrap();

        assert_eq!(
            report.status,
            PolicyGovernanceHealthStatus::AttentionRequired
        );
        assert_eq!(report.overview.expired_awaiting_transition, 1);
        assert!(report.findings.iter().any(|finding| matches!(
            finding,
            PolicyGovernanceHealthFinding::ExpiredProposalAwaitingTransition {
                proposal_id,
                status: PolicyChangeStatus::PendingApproval,
                expires_at_unix_ms: 15,
            } if proposal_id == "health-expired"
        )));
        assert!(report.findings.iter().any(|finding| matches!(
            finding,
            PolicyGovernanceHealthFinding::StalePublication {
                proposal_id,
                age_ms: 78,
            } if proposal_id == "health-publishing"
        )));
        assert_eq!(
            ledger.get("health-expired").unwrap().unwrap().status,
            PolicyChangeStatus::PendingApproval
        );
        assert_eq!(
            ledger.get("health-publishing").unwrap().unwrap().status,
            PolicyChangeStatus::Publishing
        );
    }

    #[test]
    fn operational_health_ignores_future_timestamps_and_rejects_zero_threshold() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance =
            PolicyGovernance::new(ledger.clone(), PolicyGovernanceConfig::new(1).unwrap());
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let policy = VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();

        governance
            .propose(
                "health-future",
                "admin:author",
                "Future-dated publishing proposal",
                1,
                IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new()),
                500,
            )
            .unwrap();
        let mut record = ledger.get("health-future").unwrap().unwrap();
        let revision = record.revision;
        record.status = PolicyChangeStatus::Publishing;
        record.revision += 1;
        record.updated_at_unix_ms = 600;
        ledger
            .compare_and_swap("health-future", revision, record)
            .unwrap();

        assert!(governance
            .inspect_health(&policy, &snapshot_store, 100, 0)
            .is_err());
        let report = governance
            .inspect_health(&policy, &snapshot_store, 550, 50)
            .unwrap();
        assert_eq!(
            report.status,
            PolicyGovernanceHealthStatus::AttentionRequired
        );
        assert_eq!(
            report.consistency.status,
            PolicyGovernanceConsistencyStatus::PublicationPending
        );
        assert!(!report.findings.iter().any(|finding| matches!(
            finding,
            PolicyGovernanceHealthFinding::StalePublication { .. }
        )));
        assert_eq!(
            ledger.get("health-future").unwrap().unwrap().status,
            PolicyChangeStatus::Publishing
        );
    }

    #[test]
    fn health_event_sink_deduplicates_repeated_scans_and_resolves_cleared_alerts() {
        let sink = InMemoryPolicyGovernanceHealthEventSink::default();
        let event = PolicyGovernanceHealthEvent {
            dedupe_key: "policy_governance.stale_publication:proposal-1".to_owned(),
            reason_code: PolicyGovernanceHealthReasonCode::StalePublication,
            severity: PolicyGovernanceHealthSeverity::Warning,
            proposal_id: Some("proposal-1".to_owned()),
            observed_at_unix_ms: 10,
        };

        sink.synchronize(10, std::slice::from_ref(&event)).unwrap();
        let mut repeated = event.clone();
        repeated.observed_at_unix_ms = 20;
        sink.synchronize(20, &[repeated]).unwrap();

        assert_eq!(sink.active_events().unwrap().len(), 1);
        assert_eq!(sink.transitions().unwrap().len(), 1);
        assert_eq!(
            sink.transitions().unwrap()[0].kind,
            PolicyGovernanceHealthEventTransitionKind::Detected
        );

        sink.synchronize(30, &[]).unwrap();
        assert!(sink.active_events().unwrap().is_empty());
        assert_eq!(sink.transitions().unwrap().len(), 2);
        assert_eq!(
            sink.transitions().unwrap()[1].kind,
            PolicyGovernanceHealthEventTransitionKind::Resolved
        );

        // If the same condition reappears after resolution, it is a new alert
        // lifecycle, not a duplicate of the old active alert.
        sink.synchronize(40, &[event]).unwrap();
        assert_eq!(sink.active_events().unwrap().len(), 1);
        assert_eq!(sink.transitions().unwrap().len(), 3);
        assert_eq!(
            sink.transitions().unwrap()[2].kind,
            PolicyGovernanceHealthEventTransitionKind::Detected
        );
    }

    struct FailingHealthEventSink;

    impl PolicyGovernanceHealthEventSink for FailingHealthEventSink {
        fn synchronize(
            &self,
            _observed_at_unix_ms: u128,
            _active_events: &[PolicyGovernanceHealthEvent],
        ) -> Result<(), String> {
            Err("event backend unavailable".to_owned())
        }
    }

    #[test]
    fn health_event_delivery_mode_controls_sink_failure_behavior() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = PolicyGovernance::new(ledger, PolicyGovernanceConfig::new(1).unwrap());
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let policy = VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();

        let best_effort = governance.inspect_health_with_events(
            &policy,
            &snapshot_store,
            100,
            50,
            &FailingHealthEventSink,
            PolicyGovernanceHealthEventMode::BestEffort,
        );
        assert_eq!(
            best_effort.unwrap().status,
            PolicyGovernanceHealthStatus::Healthy
        );

        let required = governance.inspect_health_with_events(
            &policy,
            &snapshot_store,
            101,
            50,
            &FailingHealthEventSink,
            PolicyGovernanceHealthEventMode::Required,
        );
        assert!(matches!(
            required,
            Err(dco_security::PolicyGovernanceError::HealthEventDelivery(message))
                if message == "event backend unavailable"
        ));
    }

    #[test]
    fn authorized_health_event_inspection_uses_read_health_permission() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = Arc::new(PolicyGovernance::new(
            ledger,
            PolicyGovernanceConfig::new(1).unwrap(),
        ));
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let policy = VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();
        let actor = PolicyGovernanceActor::new("admin:health").unwrap();
        let admin = PolicyGovernanceAdmin::new(
            governance,
            Arc::new(ActionAuthorizer(HashSet::from([(
                "admin:health".to_owned(),
                PolicyGovernanceAction::ReadHealth,
            )]))),
        );
        let sink = InMemoryPolicyGovernanceHealthEventSink::default();

        let report = admin
            .inspect_health_with_events(
                &actor,
                &policy,
                &snapshot_store,
                &sink,
                dco_security::PolicyGovernanceHealthEventOptions {
                    now_unix_ms: 100,
                    stale_publication_after_ms: 50,
                    mode: PolicyGovernanceHealthEventMode::Required,
                },
            )
            .unwrap();

        assert_eq!(report.status, PolicyGovernanceHealthStatus::Healthy);
        assert!(sink.active_events().unwrap().is_empty());
    }

    #[test]
    fn health_scan_emits_one_alert_and_resolves_it_after_policy_state_recovers() {
        let ledger = Arc::new(InMemoryPolicyChangeStore::default());
        let governance = PolicyGovernance::new(ledger, PolicyGovernanceConfig::new(1).unwrap());
        let snapshot_store = InMemoryPolicySnapshotStore::default();
        let empty = IdentityPolicy::new(Vec::<(String, CapabilityGrant)>::new());
        let drifted =
            VersionedIdentityPolicy::load_or_initialize(empty.clone(), &snapshot_store).unwrap();
        drifted
            .replace(
                1,
                IdentityPolicy::new([("service:reports", CapabilityGrant::new("records:read"))]),
            )
            .unwrap();

        let sink = InMemoryPolicyGovernanceHealthEventSink::default();
        for timestamp in [100, 200] {
            let report = governance
                .inspect_health_with_events(
                    &drifted,
                    &snapshot_store,
                    timestamp,
                    50,
                    &sink,
                    PolicyGovernanceHealthEventMode::Required,
                )
                .unwrap();
            assert_eq!(
                report.status,
                PolicyGovernanceHealthStatus::AttentionRequired
            );
        }
        assert_eq!(sink.active_events().unwrap().len(), 1);
        assert_eq!(sink.transitions().unwrap().len(), 1);
        assert_eq!(
            sink.transitions().unwrap()[0].kind,
            PolicyGovernanceHealthEventTransitionKind::Detected
        );

        // Reconstructing the in-memory policy from the authoritative durable
        // snapshot clears the drift finding; the next complete alert snapshot
        // resolves the previously active alert.
        let recovered =
            VersionedIdentityPolicy::load_or_initialize(empty, &snapshot_store).unwrap();
        let report = governance
            .inspect_health_with_events(
                &recovered,
                &snapshot_store,
                300,
                50,
                &sink,
                PolicyGovernanceHealthEventMode::Required,
            )
            .unwrap();
        assert_eq!(report.status, PolicyGovernanceHealthStatus::Healthy);
        assert!(sink.active_events().unwrap().is_empty());
        assert_eq!(sink.transitions().unwrap().len(), 2);
        assert_eq!(
            sink.transitions().unwrap()[1].kind,
            PolicyGovernanceHealthEventTransitionKind::Resolved
        );
    }

    #[derive(Debug)]
    struct FailAfterBytesWriter {
        inner: File,
        remaining: usize,
    }

    impl Write for FailAfterBytesWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.remaining == 0 {
                return Err(io::Error::other("injected partial-write failure"));
            }
            let count = bytes.len().min(self.remaining);
            let written = self.inner.write(&bytes[..count])?;
            self.remaining = self.remaining.saturating_sub(written);
            Ok(written)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }

    impl HealthEventJournalWriter for FailAfterBytesWriter {
        fn sync_data(&mut self) -> io::Result<()> {
            self.inner.sync_data()
        }
    }

    #[derive(Debug)]
    struct FailSyncWriter {
        inner: File,
    }

    impl Write for FailSyncWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.inner.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }

    impl HealthEventJournalWriter for FailSyncWriter {
        fn sync_data(&mut self) -> io::Result<()> {
            Err(io::Error::other("injected sync failure"))
        }
    }

    fn journal_test_path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "dco-health-events-{label}-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ))
    }

    fn test_health_event() -> PolicyGovernanceHealthEvent {
        PolicyGovernanceHealthEvent {
            dedupe_key: "policy_governance.stale_publication:proposal-fault".to_owned(),
            reason_code: PolicyGovernanceHealthReasonCode::StalePublication,
            severity: PolicyGovernanceHealthSeverity::Warning,
            proposal_id: Some("proposal-fault".to_owned()),
            observed_at_unix_ms: 10,
        }
    }

    #[test]
    fn jsonl_health_event_sink_poisoned_after_partial_append_and_rejects_truncated_reopen() {
        let path = journal_test_path("partial-write");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        let append_file = OpenOptions::new().append(true).open(&path).unwrap();
        {
            let mut state = sink.state.lock().unwrap();
            state.writer = Box::new(FailAfterBytesWriter {
                inner: append_file,
                remaining: 12,
            });
        }

        let event = test_health_event();
        assert!(sink
            .synchronize(10, std::slice::from_ref(&event))
            .unwrap_err()
            .contains("injected partial-write failure"));
        assert!(sink.active_events().unwrap().is_empty());
        assert!(sink.transitions().unwrap().is_empty());
        assert!(sink
            .synchronize(20, std::slice::from_ref(&event))
            .unwrap_err()
            .contains("uncertain write state"));

        drop(sink);
        let reopen_error = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap_err();
        assert!(reopen_error
            .to_string()
            .contains("invalid health-event journal entry"));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_health_event_sink_replays_complete_entry_after_sync_failure() {
        let path = journal_test_path("sync-failure");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        let append_file = OpenOptions::new().append(true).open(&path).unwrap();
        {
            let mut state = sink.state.lock().unwrap();
            state.writer = Box::new(FailSyncWriter { inner: append_file });
        }

        let event = test_health_event();
        assert!(sink
            .synchronize(10, std::slice::from_ref(&event))
            .unwrap_err()
            .contains("injected sync failure"));
        // The current instance does not publish a possibly non-durable state.
        assert!(sink.active_events().unwrap().is_empty());
        assert!(sink.transitions().unwrap().is_empty());
        assert!(sink
            .synchronize(20, std::slice::from_ref(&event))
            .unwrap_err()
            .contains("uncertain write state"));

        drop(sink);
        // The complete line is visible in this test filesystem, so reopening
        // replays it as the authoritative journal state.
        let reopened = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        assert_eq!(reopened.active_events().unwrap(), vec![event]);
        let transitions = reopened.transitions().unwrap();
        assert_eq!(transitions.len(), 1);
        assert_eq!(
            transitions[0].kind,
            PolicyGovernanceHealthEventTransitionKind::Detected
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_health_event_sink_rejects_truncated_tail_without_mutating_file() {
        let path = journal_test_path("truncated-tail");
        let _ = fs::remove_file(&path);
        {
            let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
            let event = test_health_event();
            sink.synchronize(10, std::slice::from_ref(&event)).unwrap();
        }
        let original_len = fs::metadata(&path).unwrap().len();
        {
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(br#"{"observed_at_unix_ms":"#).unwrap();
            file.flush().unwrap();
        }
        let corrupted_len = fs::metadata(&path).unwrap().len();
        assert!(corrupted_len > original_len);

        let error = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap_err();
        assert!(error
            .to_string()
            .contains("invalid health-event journal entry"));
        assert_eq!(fs::metadata(&path).unwrap().len(), corrupted_len);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_health_event_sink_reopens_active_state_and_transition_history() {
        let path = std::env::temp_dir().join(format!(
            "dco-health-events-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);

        let event = PolicyGovernanceHealthEvent {
            dedupe_key: "policy_governance.stale_publication:proposal-42".to_owned(),
            reason_code: PolicyGovernanceHealthReasonCode::StalePublication,
            severity: PolicyGovernanceHealthSeverity::Warning,
            proposal_id: Some("proposal-42".to_owned()),
            observed_at_unix_ms: 10,
        };

        {
            let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
            sink.synchronize(10, std::slice::from_ref(&event)).unwrap();

            let mut repeated = event.clone();
            repeated.observed_at_unix_ms = 20;
            sink.synchronize(20, &[repeated]).unwrap();
            assert_eq!(sink.transitions().unwrap().len(), 1);

            sink.synchronize(30, &[]).unwrap();
            assert!(sink.active_events().unwrap().is_empty());
            assert_eq!(sink.transitions().unwrap().len(), 2);
        }

        {
            let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
            assert!(sink.active_events().unwrap().is_empty());
            let transitions = sink.transitions().unwrap();
            assert_eq!(transitions.len(), 2);
            assert_eq!(
                transitions[0].kind,
                PolicyGovernanceHealthEventTransitionKind::Detected
            );
            assert_eq!(
                transitions[1].kind,
                PolicyGovernanceHealthEventTransitionKind::Resolved
            );

            // A recurrence after reopening is a fresh detection lifecycle.
            sink.synchronize(40, std::slice::from_ref(&event)).unwrap();
            assert_eq!(sink.active_events().unwrap().len(), 1);
            assert_eq!(sink.transitions().unwrap().len(), 3);
        }

        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_health_event_sink_backup_and_restore_preserve_state() {
        let source_path = journal_test_path("backup-source");
        let backup_path = journal_test_path("backup-copy");
        let restored_path = journal_test_path("backup-restored");
        for path in [&source_path, &backup_path, &restored_path] {
            let _ = fs::remove_file(path);
        }

        let event = test_health_event();
        {
            let sink = JsonlPolicyGovernanceHealthEventSink::open(&source_path).unwrap();
            sink.synchronize(10, std::slice::from_ref(&event)).unwrap();
            sink.backup_to(&backup_path).unwrap();
            assert_eq!(sink.active_events().unwrap(), vec![event.clone()]);
            assert_eq!(sink.transitions().unwrap().len(), 1);
        }

        let backup_integrity =
            JsonlPolicyGovernanceHealthEventSink::verify_integrity(&backup_path).unwrap();
        let restored =
            JsonlPolicyGovernanceHealthEventSink::restore_from_backup(&backup_path, &restored_path)
                .unwrap();
        let restored_integrity =
            JsonlPolicyGovernanceHealthEventSink::verify_integrity(&restored_path).unwrap();
        assert_eq!(restored_integrity.final_hash, backup_integrity.final_hash);
        assert_eq!(restored.active_events().unwrap(), vec![event]);
        assert_eq!(restored.transitions().unwrap().len(), 1);
        assert!(JsonlPolicyGovernanceHealthEventSink::restore_from_backup(
            &backup_path,
            &restored_path
        )
        .is_err());

        drop(restored);
        let _ = fs::remove_file(source_path);
        let _ = fs::remove_file(backup_path);
        let _ = fs::remove_file(restored_path);
    }

    #[test]
    fn jsonl_health_event_sink_retained_copy_keeps_active_alerts_and_recent_transitions() {
        let source_path = journal_test_path("retention-source");
        let retained_path = journal_test_path("retention-copy");
        let _ = fs::remove_file(&source_path);
        let _ = fs::remove_file(&retained_path);

        let event = test_health_event();
        let mut recurring = event.clone();
        recurring.observed_at_unix_ms = 40;

        {
            let sink = JsonlPolicyGovernanceHealthEventSink::open(&source_path).unwrap();
            sink.synchronize(10, std::slice::from_ref(&event)).unwrap();
            sink.synchronize(20, &[]).unwrap();
            sink.synchronize(40, std::slice::from_ref(&recurring))
                .unwrap();
            assert_eq!(sink.transitions().unwrap().len(), 3);
            sink.write_retained_copy(&retained_path, 30, 50).unwrap();
            assert_eq!(sink.transitions().unwrap().len(), 3);
        }

        let integrity =
            JsonlPolicyGovernanceHealthEventSink::verify_integrity(&retained_path).unwrap();
        assert_eq!(integrity.chained_entries, 1);
        let retained = JsonlPolicyGovernanceHealthEventSink::open(&retained_path).unwrap();
        assert_eq!(retained.active_events().unwrap(), vec![recurring]);
        let transitions = retained.transitions().unwrap();
        assert_eq!(transitions.len(), 1);
        assert_eq!(
            transitions[0].kind,
            PolicyGovernanceHealthEventTransitionKind::Detected
        );
        assert_eq!(transitions[0].transitioned_at_unix_ms, 40);

        drop(retained);
        let _ = fs::remove_file(source_path);
        let _ = fs::remove_file(retained_path);
    }

    #[test]
    fn jsonl_health_event_sink_refuses_backup_and_retention_when_poisoned() {
        let source_path = journal_test_path("poisoned-backup-source");
        let backup_path = journal_test_path("poisoned-backup-target");
        let retained_path = journal_test_path("poisoned-retained-target");
        for path in [&source_path, &backup_path, &retained_path] {
            let _ = fs::remove_file(path);
        }

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&source_path).unwrap();
        let append_file = OpenOptions::new().append(true).open(&source_path).unwrap();
        {
            let mut state = sink.state.lock().unwrap();
            state.writer = Box::new(FailAfterBytesWriter {
                inner: append_file,
                remaining: 4,
            });
        }
        let event = test_health_event();
        assert!(sink.synchronize(10, std::slice::from_ref(&event)).is_err());
        assert!(sink.backup_to(&backup_path).is_err());
        assert!(sink.write_retained_copy(&retained_path, 0, 20).is_err());
        drop(sink);

        let _ = fs::remove_file(source_path);
        let _ = fs::remove_file(backup_path);
        let _ = fs::remove_file(retained_path);
    }

    #[test]
    fn health_event_sha256_uses_standard_digest() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn jsonl_health_event_sink_verifies_hash_chain_and_detects_payload_tampering() {
        let path = std::env::temp_dir().join(format!(
            "dco-health-events-integrity-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        let event = test_health_event();
        sink.synchronize(10, std::slice::from_ref(&event)).unwrap();
        sink.synchronize(20, std::slice::from_ref(&event)).unwrap();

        let report = JsonlPolicyGovernanceHealthEventSink::verify_integrity(&path).unwrap();
        assert_eq!(report.total_entries, 2);
        assert_eq!(report.legacy_entries, 0);
        assert_eq!(report.chained_entries, 2);
        assert!(report.final_hash.is_some());
        drop(sink);

        let original = fs::read_to_string(&path).unwrap();
        let tampered = original.replacen(
            r#""observed_at_unix_ms":10"#,
            r#""observed_at_unix_ms":11"#,
            1,
        );
        fs::write(&path, tampered).unwrap();
        let error = JsonlPolicyGovernanceHealthEventSink::verify_integrity(&path).unwrap_err();
        assert!(error.to_string().contains("entry hash mismatch"));
        assert!(JsonlPolicyGovernanceHealthEventSink::open(&path).is_err());

        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_health_event_sink_detects_missing_or_reordered_chain_entries() {
        let path = std::env::temp_dir().join(format!(
            "dco-health-events-sequence-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        let event = test_health_event();
        sink.synchronize(10, std::slice::from_ref(&event)).unwrap();
        sink.synchronize(20, std::slice::from_ref(&event)).unwrap();
        drop(sink);

        let lines: Vec<_> = fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        fs::write(&path, format!("{}\n", lines[1])).unwrap();
        let error = JsonlPolicyGovernanceHealthEventSink::verify_integrity(&path).unwrap_err();
        assert!(error.to_string().contains("sequence mismatch"));

        fs::write(&path, format!("{}\n{}\n", lines[1], lines[0])).unwrap();
        assert!(JsonlPolicyGovernanceHealthEventSink::verify_integrity(&path).is_err());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_health_event_sink_reads_legacy_entries_and_reports_uncovered_history() {
        let path = std::env::temp_dir().join(format!(
            "dco-health-events-legacy-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        let legacy = serde_json::json!({
            "observed_at_unix_ms": 5,
            "active_events": [],
            "transitions": []
        });
        fs::write(&path, format!("{legacy}\n")).unwrap();

        let report = JsonlPolicyGovernanceHealthEventSink::verify_integrity(&path).unwrap();
        assert_eq!(report.total_entries, 1);
        assert_eq!(report.legacy_entries, 1);
        assert_eq!(report.chained_entries, 0);
        assert!(report.final_hash.is_none());

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        sink.synchronize(10, &[]).unwrap();
        let report = JsonlPolicyGovernanceHealthEventSink::verify_integrity(&path).unwrap();
        assert_eq!(report.legacy_entries, 1);
        assert_eq!(report.chained_entries, 1);
        drop(sink);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_health_event_sink_rejects_duplicate_keys_without_mutation() {
        let path = std::env::temp_dir().join(format!(
            "dco-health-events-duplicate-{}-{}.jsonl",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        let event = PolicyGovernanceHealthEvent {
            dedupe_key: "policy_governance.consistency_degraded".to_owned(),
            reason_code: PolicyGovernanceHealthReasonCode::ConsistencyDegraded,
            severity: PolicyGovernanceHealthSeverity::Critical,
            proposal_id: None,
            observed_at_unix_ms: 10,
        };

        assert!(sink
            .synchronize(10, &[event.clone(), event.clone()])
            .is_err());
        assert!(sink.active_events().unwrap().is_empty());
        assert!(sink.transitions().unwrap().is_empty());
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_17_external_anchor_tests {
    use super::*;

    fn journal_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-17-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn event(key: &str, _reason: &str) -> PolicyGovernanceHealthEvent {
        PolicyGovernanceHealthEvent {
            dedupe_key: key.to_owned(),
            reason_code: dco_security::PolicyGovernanceHealthReasonCode::ConsistencyDegraded,
            severity: dco_security::PolicyGovernanceHealthSeverity::Warning,
            proposal_id: None,
            observed_at_unix_ms: 1,
        }
    }

    #[test]
    fn external_anchor_verifies_prefix_and_reports_newer_unanchored_entries() {
        let path = journal_path("prefix");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        sink.synchronize(10, &[event("alert-a", "reason-a")])
            .unwrap();

        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        let first = anchor_health_event_journal(&path, "production-alerts", &anchors).unwrap();
        assert_eq!(first.chained_entries, 1);

        sink.synchronize(
            20,
            &[event("alert-a", "reason-a"), event("alert-b", "reason-b")],
        )
        .unwrap();

        let verification =
            verify_health_event_journal_anchor(&path, "production-alerts", &anchors).unwrap();
        assert_eq!(verification.anchor, first);
        assert_eq!(verification.unanchored_entries, 1);

        let second = anchor_health_event_journal(&path, "production-alerts", &anchors).unwrap();
        assert_eq!(second.chained_entries, 2);
        assert_eq!(
            verify_health_event_journal_anchor(&path, "production-alerts", &anchors)
                .unwrap()
                .unanchored_entries,
            0
        );
        drop(sink);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn external_anchor_rejects_rollback_and_divergent_history() {
        let original = journal_path("original");
        let truncated = journal_path("truncated");
        let divergent = journal_path("divergent");
        for path in [&original, &truncated, &divergent] {
            let _ = fs::remove_file(path);
        }

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&original).unwrap();
        sink.synchronize(10, &[event("alert-a", "reason-a")])
            .unwrap();
        sink.synchronize(20, &[event("alert-b", "reason-b")])
            .unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&original, "alerts", &anchors).unwrap();
        drop(sink);

        let contents = fs::read_to_string(&original).unwrap();
        let first_line = contents.lines().next().unwrap().to_owned();
        fs::write(&truncated, format!("{first_line}\n")).unwrap();
        assert!(
            verify_health_event_journal_anchor(&truncated, "alerts", &anchors)
                .unwrap_err()
                .contains("rollback")
        );

        let fork = JsonlPolicyGovernanceHealthEventSink::open(&divergent).unwrap();
        fork.synchronize(10, &[event("different-alert", "different-reason")])
            .unwrap();
        fork.synchronize(20, &[event("different-alert", "different-reason")])
            .unwrap();
        drop(fork);
        assert!(
            verify_health_event_journal_anchor(&divergent, "alerts", &anchors)
                .unwrap_err()
                .contains("does not match")
        );
        for path in [&original, &truncated, &divergent] {
            let _ = fs::remove_file(path);
        }
    }

    #[test]
    fn anchor_compare_and_swap_rejects_stale_writers() {
        let store = InMemoryHealthEventJournalAnchorStore::default();
        let first = HealthEventJournalAnchor {
            journal_id: "alerts".into(),
            chained_entries: 1,
            final_hash: "a".repeat(64),
        };
        store
            .compare_and_set("alerts", None, first.clone())
            .unwrap();
        let stale = HealthEventJournalAnchor {
            journal_id: "alerts".into(),
            chained_entries: 2,
            final_hash: "b".repeat(64),
        };
        assert!(store
            .compare_and_set("alerts", None, stale)
            .unwrap_err()
            .contains("conflict"));
        assert_eq!(store.load("alerts").unwrap(), Some(first));
    }

    #[test]
    fn external_anchor_rejects_empty_journal_id_and_missing_anchor() {
        let path = journal_path("empty");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        assert!(anchor_health_event_journal(&path, " ", &anchors)
            .unwrap_err()
            .contains("journal_id"));
        assert!(
            verify_health_event_journal_anchor(&path, "missing", &anchors)
                .unwrap_err()
                .contains("no external anchor")
        );
        drop(sink);
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_18_operational_recovery_tests {
    use super::*;

    fn journal_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-18-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn event(key: &str) -> PolicyGovernanceHealthEvent {
        PolicyGovernanceHealthEvent {
            dedupe_key: key.to_owned(),
            reason_code: dco_security::PolicyGovernanceHealthReasonCode::ConsistencyDegraded,
            severity: dco_security::PolicyGovernanceHealthSeverity::Warning,
            proposal_id: None,
            observed_at_unix_ms: 1,
        }
    }

    #[test]
    fn recovery_assessment_distinguishes_missing_anchor_verified_and_unanchored_suffix() {
        let path = journal_path("assessment");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();

        let missing = inspect_health_event_journal_recovery(&path, "alerts", &anchors).unwrap();
        assert_eq!(
            missing.status,
            HealthEventJournalRecoveryStatus::NoExternalAnchor
        );

        anchor_health_event_journal(&path, "alerts", &anchors).unwrap();
        let verified = inspect_health_event_journal_recovery(&path, "alerts", &anchors).unwrap();
        assert_eq!(verified.status, HealthEventJournalRecoveryStatus::Verified);
        assert_eq!(verified.unanchored_entries, Some(0));

        sink.synchronize(20, &[event("alert-a"), event("alert-b")])
            .unwrap();
        let pending = inspect_health_event_journal_recovery(&path, "alerts", &anchors).unwrap();
        assert_eq!(
            pending.status,
            HealthEventJournalRecoveryStatus::VerifiedWithUnanchoredEntries
        );
        assert_eq!(pending.unanchored_entries, Some(1));

        drop(sink);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn anchored_restore_rejects_unanchored_suffix_unless_explicitly_preserved() {
        let source = journal_path("restore-source");
        let exact_backup = journal_path("restore-exact-backup");
        let exact_destination = journal_path("restore-exact-destination");
        let backup = journal_path("restore-backup");
        let strict_destination = journal_path("restore-strict");
        let accepted_destination = journal_path("restore-accepted");
        for path in [
            &source,
            &exact_backup,
            &exact_destination,
            &backup,
            &strict_destination,
            &accepted_destination,
        ] {
            let _ = fs::remove_file(path);
        }

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&source).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&source, "alerts", &anchors).unwrap();
        sink.backup_to(&exact_backup).unwrap();

        let exact = restore_health_event_journal_from_backup_with_anchor(
            &exact_backup,
            &exact_destination,
            "alerts",
            &anchors,
            UnanchoredJournalEntryPolicy::Reject,
        )
        .unwrap();
        assert_eq!(exact.verification.unanchored_entries, 0);
        assert_eq!(exact.sink.active_events().unwrap().len(), 1);
        drop(exact);

        sink.synchronize(20, &[event("alert-a"), event("alert-b")])
            .unwrap();
        sink.backup_to(&backup).unwrap();
        drop(sink);

        let rejected = restore_health_event_journal_from_backup_with_anchor(
            &backup,
            &strict_destination,
            "alerts",
            &anchors,
            UnanchoredJournalEntryPolicy::Reject,
        );
        assert!(rejected.unwrap_err().contains("unanchored entries"));
        assert!(!strict_destination.exists());

        let restored = restore_health_event_journal_from_backup_with_anchor(
            &backup,
            &accepted_destination,
            "alerts",
            &anchors,
            UnanchoredJournalEntryPolicy::PreserveAndReport,
        )
        .unwrap();
        assert_eq!(restored.verification.unanchored_entries, 1);
        assert_eq!(restored.sink.active_events().unwrap().len(), 2);
        drop(restored);

        for path in [
            &source,
            &exact_backup,
            &exact_destination,
            &backup,
            &strict_destination,
            &accepted_destination,
        ] {
            let _ = fs::remove_file(path);
        }
    }

    #[test]
    fn anchored_restore_rejects_rollback_backup_without_creating_destination() {
        let source = journal_path("rollback-source");
        let old_backup = journal_path("rollback-backup");
        let destination = journal_path("rollback-destination");
        for path in [&source, &old_backup, &destination] {
            let _ = fs::remove_file(path);
        }

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&source).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        sink.backup_to(&old_backup).unwrap();
        sink.synchronize(20, &[event("alert-a"), event("alert-b")])
            .unwrap();

        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&source, "alerts", &anchors).unwrap();
        drop(sink);

        let result = restore_health_event_journal_from_backup_with_anchor(
            &old_backup,
            &destination,
            "alerts",
            &anchors,
            UnanchoredJournalEntryPolicy::PreserveAndReport,
        );
        assert!(result.unwrap_err().contains("rollback"));
        assert!(!destination.exists());

        for path in [&source, &old_backup, &destination] {
            let _ = fs::remove_file(path);
        }
    }

    #[test]
    fn legacy_prefix_is_not_accepted_for_external_anchor_recovery() {
        let path = journal_path("legacy-prefix");
        let backup = journal_path("legacy-prefix-backup");
        let destination = journal_path("legacy-prefix-restore");
        for candidate in [&path, &backup, &destination] {
            let _ = fs::remove_file(candidate);
        }

        let legacy_entry = JsonlHealthEventEntry {
            observed_at_unix_ms: 1,
            active_events: Vec::new(),
            transitions: Vec::new(),
            schema_version: None,
            sequence: None,
            previous_hash: None,
            entry_hash: None,
        };
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&legacy_entry).unwrap()),
        )
        .unwrap();

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        sink.backup_to(&backup).unwrap();
        drop(sink);

        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        assert!(anchor_health_event_journal(&path, "alerts", &anchors)
            .unwrap_err()
            .contains("legacy entries"));

        let assessment = inspect_health_event_journal_recovery(&path, "alerts", &anchors).unwrap();
        assert_eq!(
            assessment.status,
            HealthEventJournalRecoveryStatus::Rejected
        );

        let restore = restore_health_event_journal_from_backup_with_anchor(
            &backup,
            &destination,
            "alerts",
            &anchors,
            UnanchoredJournalEntryPolicy::PreserveAndReport,
        );
        assert!(restore.unwrap_err().contains("legacy entries"));
        assert!(!destination.exists());

        for candidate in [&path, &backup, &destination] {
            let _ = fs::remove_file(candidate);
        }
    }

    #[test]
    fn recovery_assessment_rejects_tampered_journal() {
        let path = journal_path("tampered");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&path, "alerts", &anchors).unwrap();
        drop(sink);

        let contents = fs::read_to_string(&path).unwrap();
        let modified = contents.replacen("alert-a", "alert-z", 1);
        fs::write(&path, modified).unwrap();

        let assessment = inspect_health_event_journal_recovery(&path, "alerts", &anchors).unwrap();
        assert_eq!(
            assessment.status,
            HealthEventJournalRecoveryStatus::Rejected
        );
        assert!(assessment.issue.is_some());
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_19_recovery_authorization_tests {
    use super::*;
    use std::collections::HashSet;

    #[derive(Default)]
    struct TestRecoveryAuthorizer {
        grants: Mutex<HashSet<(String, HealthEventJournalRecoveryAction, String)>>,
    }

    impl TestRecoveryAuthorizer {
        fn grant(
            &self,
            principal_id: &str,
            action: HealthEventJournalRecoveryAction,
            journal_id: &str,
        ) {
            self.grants.lock().unwrap().insert((
                principal_id.to_owned(),
                action,
                journal_id.to_owned(),
            ));
        }
    }

    impl HealthEventJournalRecoveryAuthorizer for TestRecoveryAuthorizer {
        fn authorize(
            &self,
            request: &HealthEventJournalRecoveryAccessRequest,
        ) -> Result<(), HealthEventJournalRecoveryAccessError> {
            let allowed = self.grants.lock().unwrap().contains(&(
                request.principal_id.clone(),
                request.action,
                request.journal_id.clone(),
            ));
            if allowed {
                Ok(())
            } else {
                Err(HealthEventJournalRecoveryAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                    journal_id: request.journal_id.clone(),
                })
            }
        }
    }

    fn journal_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-19-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn event(key: &str) -> PolicyGovernanceHealthEvent {
        PolicyGovernanceHealthEvent {
            dedupe_key: key.to_owned(),
            reason_code: dco_security::PolicyGovernanceHealthReasonCode::ConsistencyDegraded,
            severity: dco_security::PolicyGovernanceHealthSeverity::Warning,
            proposal_id: None,
            observed_at_unix_ms: 1,
        }
    }

    #[test]
    fn recovery_inspection_requires_its_own_permission() {
        let path = journal_path("inspect");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();

        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&path, "alerts", &anchors).unwrap();

        let authorizer = Arc::new(TestRecoveryAuthorizer::default());
        let admin = HealthEventJournalRecoveryAdmin::new(authorizer.clone());
        let actor = PolicyGovernanceActor::new("operator-a").unwrap();

        let denied = admin
            .inspect(&actor, &path, "alerts", &anchors)
            .unwrap_err();
        assert!(matches!(
            denied,
            HealthEventJournalRecoveryAdminError::Access(
                HealthEventJournalRecoveryAccessError::AccessDenied {
                    action: HealthEventJournalRecoveryAction::Inspect,
                    ..
                }
            )
        ));

        authorizer.grant(
            "operator-a",
            HealthEventJournalRecoveryAction::Inspect,
            "alerts",
        );
        let report = admin.inspect(&actor, &path, "alerts", &anchors).unwrap();
        assert_eq!(report.status, HealthEventJournalRecoveryStatus::Verified);

        drop(sink);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn preserving_unanchored_entries_requires_additional_permission_before_copy() {
        let source = journal_path("source");
        let backup = journal_path("backup");
        let denied_destination = journal_path("denied-destination");
        let allowed_destination = journal_path("allowed-destination");
        for path in [&source, &backup, &denied_destination, &allowed_destination] {
            let _ = fs::remove_file(path);
        }

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&source).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&source, "alerts", &anchors).unwrap();
        sink.synchronize(20, &[event("alert-a"), event("alert-b")])
            .unwrap();
        sink.backup_to(&backup).unwrap();
        drop(sink);

        let authorizer = Arc::new(TestRecoveryAuthorizer::default());
        authorizer.grant(
            "operator-a",
            HealthEventJournalRecoveryAction::RestoreBackup,
            "alerts",
        );
        let admin = HealthEventJournalRecoveryAdmin::new(authorizer.clone());
        let actor = PolicyGovernanceActor::new("operator-a").unwrap();

        let denied = admin
            .restore_backup(
                &actor,
                &backup,
                &denied_destination,
                "alerts",
                &anchors,
                UnanchoredJournalEntryPolicy::PreserveAndReport,
            )
            .unwrap_err();
        assert!(matches!(
            denied,
            HealthEventJournalRecoveryAdminError::Access(
                HealthEventJournalRecoveryAccessError::AccessDenied {
                    action: HealthEventJournalRecoveryAction::PreserveUnanchoredEntries,
                    ..
                }
            )
        ));
        assert!(!denied_destination.exists());

        authorizer.grant(
            "operator-a",
            HealthEventJournalRecoveryAction::PreserveUnanchoredEntries,
            "alerts",
        );
        let restored = admin
            .restore_backup(
                &actor,
                &backup,
                &allowed_destination,
                "alerts",
                &anchors,
                UnanchoredJournalEntryPolicy::PreserveAndReport,
            )
            .unwrap();
        assert_eq!(restored.verification.unanchored_entries, 1);
        assert_eq!(restored.sink.active_events().unwrap().len(), 2);
        drop(restored);

        for path in [&source, &backup, &denied_destination, &allowed_destination] {
            let _ = fs::remove_file(path);
        }
    }

    struct UnavailableRecoveryAuthorizer;

    impl HealthEventJournalRecoveryAuthorizer for UnavailableRecoveryAuthorizer {
        fn authorize(
            &self,
            _request: &HealthEventJournalRecoveryAccessRequest,
        ) -> Result<(), HealthEventJournalRecoveryAccessError> {
            Err(HealthEventJournalRecoveryAccessError::Unavailable(
                "host authorization service unavailable".to_owned(),
            ))
        }
    }

    #[test]
    fn unavailable_recovery_authorizer_fails_closed() {
        let path = journal_path("unavailable");
        let _ = fs::remove_file(&path);
        let sink = JsonlPolicyGovernanceHealthEventSink::open(&path).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&path, "alerts", &anchors).unwrap();

        let admin = HealthEventJournalRecoveryAdmin::new(Arc::new(UnavailableRecoveryAuthorizer));
        let actor = PolicyGovernanceActor::new("operator-a").unwrap();
        let result = admin.inspect(&actor, &path, "alerts", &anchors);
        assert!(matches!(
            result,
            Err(HealthEventJournalRecoveryAdminError::Access(
                HealthEventJournalRecoveryAccessError::Unavailable(_)
            ))
        ));

        drop(sink);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn recovery_restore_denial_does_not_create_destination() {
        let source = journal_path("denied-source");
        let backup = journal_path("denied-backup");
        let destination = journal_path("denied-restore");
        for path in [&source, &backup, &destination] {
            let _ = fs::remove_file(path);
        }

        let sink = JsonlPolicyGovernanceHealthEventSink::open(&source).unwrap();
        sink.synchronize(10, &[event("alert-a")]).unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&source, "alerts", &anchors).unwrap();
        sink.backup_to(&backup).unwrap();
        drop(sink);

        let authorizer = Arc::new(TestRecoveryAuthorizer::default());
        let admin = HealthEventJournalRecoveryAdmin::new(authorizer);
        let actor = PolicyGovernanceActor::new("operator-a").unwrap();

        let denied = admin
            .restore_backup(
                &actor,
                &backup,
                &destination,
                "alerts",
                &anchors,
                UnanchoredJournalEntryPolicy::Reject,
            )
            .unwrap_err();
        assert!(matches!(
            denied,
            HealthEventJournalRecoveryAdminError::Access(
                HealthEventJournalRecoveryAccessError::AccessDenied {
                    action: HealthEventJournalRecoveryAction::RestoreBackup,
                    ..
                }
            )
        ));
        assert!(!destination.exists());

        for path in [&source, &backup, &destination] {
            let _ = fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod phase_4_20_recovery_audit_tests {
    use super::*;
    use std::collections::HashSet;

    #[derive(Default)]
    struct TestAuthorizer {
        grants: Mutex<HashSet<(String, HealthEventJournalRecoveryAction, String)>>,
    }

    impl TestAuthorizer {
        fn grant(
            &self,
            principal: &str,
            action: HealthEventJournalRecoveryAction,
            journal_id: &str,
        ) {
            self.grants.lock().unwrap().insert((
                principal.to_owned(),
                action,
                journal_id.to_owned(),
            ));
        }
    }

    impl HealthEventJournalRecoveryAuthorizer for TestAuthorizer {
        fn authorize(
            &self,
            request: &HealthEventJournalRecoveryAccessRequest,
        ) -> Result<(), HealthEventJournalRecoveryAccessError> {
            if self.grants.lock().unwrap().contains(&(
                request.principal_id.clone(),
                request.action,
                request.journal_id.clone(),
            )) {
                Ok(())
            } else {
                Err(HealthEventJournalRecoveryAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                    journal_id: request.journal_id.clone(),
                })
            }
        }
    }

    struct FailingAuditSink {
        fail_at: usize,
        calls: Mutex<usize>,
    }

    impl HealthEventJournalRecoveryAuditSink for FailingAuditSink {
        fn record(&self, _event: HealthEventJournalRecoveryAuditEvent) -> Result<(), String> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            if *calls == self.fail_at {
                Err("injected audit failure".to_owned())
            } else {
                Ok(())
            }
        }
    }

    fn path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-20-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn actor() -> PolicyGovernanceActor {
        PolicyGovernanceActor::new("recovery-operator").unwrap()
    }

    #[test]
    fn successful_inspection_records_authorization_and_operation_lifecycle() {
        let journal = path("lifecycle-journal");
        let audit_path = path("lifecycle-audit");
        let _ = fs::remove_file(&journal);
        let _ = fs::remove_file(&audit_path);

        let journal_sink = JsonlPolicyGovernanceHealthEventSink::open(&journal).unwrap();
        drop(journal_sink);

        let authorizer = Arc::new(TestAuthorizer::default());
        authorizer.grant(
            "recovery-operator",
            HealthEventJournalRecoveryAction::Inspect,
            "alerts",
        );
        let audit = Arc::new(JsonlHealthEventJournalRecoveryAuditSink::open(&audit_path).unwrap());
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit.clone(),
            HealthEventJournalRecoveryAuditMode::Required,
        );

        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        let report = admin
            .inspect(&actor(), &journal, "alerts", &anchors)
            .unwrap();
        assert_eq!(
            report.status,
            HealthEventJournalRecoveryStatus::NoExternalAnchor
        );

        let events = audit.events().unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(
            events.iter().map(|event| event.outcome).collect::<Vec<_>>(),
            vec![
                HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted,
                HealthEventJournalRecoveryAuditOutcome::OperationStarted,
                HealthEventJournalRecoveryAuditOutcome::OperationSucceeded,
            ]
        );
        assert!(events
            .iter()
            .all(|event| event.principal_id == "recovery-operator"));
        assert!(events.iter().all(|event| event.journal_id == "alerts"));
        assert!(events.iter().all(|event| event.failure.is_none()));

        drop(admin);
        drop(audit);
        let reopened = JsonlHealthEventJournalRecoveryAuditSink::open(&audit_path).unwrap();
        assert_eq!(reopened.events().unwrap().len(), 3);

        let _ = fs::remove_file(journal);
        let _ = fs::remove_file(audit_path);
    }

    #[test]
    fn preserve_restore_records_its_separate_authorization_and_selected_mode() {
        let source = path("preserve-source");
        let backup = path("preserve-backup");
        let destination = path("preserve-destination");
        let audit_path = path("preserve-audit");
        for candidate in [&source, &backup, &destination, &audit_path] {
            let _ = fs::remove_file(candidate);
        }

        let source_sink = JsonlPolicyGovernanceHealthEventSink::open(&source).unwrap();
        source_sink
            .synchronize(
                10,
                &[PolicyGovernanceHealthEvent {
                    dedupe_key: "health-alert".to_owned(),
                    reason_code:
                        dco_security::PolicyGovernanceHealthReasonCode::ConsistencyDegraded,
                    severity: dco_security::PolicyGovernanceHealthSeverity::Warning,
                    proposal_id: None,
                    observed_at_unix_ms: 10,
                }],
            )
            .unwrap();
        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        anchor_health_event_journal(&source, "alerts", &anchors).unwrap();
        source_sink.backup_to(&backup).unwrap();
        drop(source_sink);

        let authorizer = Arc::new(TestAuthorizer::default());
        authorizer.grant(
            "recovery-operator",
            HealthEventJournalRecoveryAction::RestoreBackup,
            "alerts",
        );
        authorizer.grant(
            "recovery-operator",
            HealthEventJournalRecoveryAction::PreserveUnanchoredEntries,
            "alerts",
        );
        let audit = Arc::new(JsonlHealthEventJournalRecoveryAuditSink::open(&audit_path).unwrap());
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit.clone(),
            HealthEventJournalRecoveryAuditMode::Required,
        );

        let restored = admin
            .restore_backup(
                &actor(),
                &backup,
                &destination,
                "alerts",
                &anchors,
                UnanchoredJournalEntryPolicy::PreserveAndReport,
            )
            .unwrap();
        drop(restored);

        let events = audit.events().unwrap();
        assert_eq!(events.len(), 4);
        assert_eq!(
            events[0].action,
            HealthEventJournalRecoveryAction::RestoreBackup
        );
        assert_eq!(
            events[0].outcome,
            HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted
        );
        assert_eq!(
            events[1].action,
            HealthEventJournalRecoveryAction::PreserveUnanchoredEntries
        );
        assert_eq!(
            events[1].outcome,
            HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted
        );
        assert_eq!(
            events[2].outcome,
            HealthEventJournalRecoveryAuditOutcome::OperationStarted
        );
        assert_eq!(
            events[2].restore_mode,
            Some(HealthEventJournalRecoveryAuditRestoreMode::PreserveAndReport)
        );
        assert_eq!(
            events[3].outcome,
            HealthEventJournalRecoveryAuditOutcome::OperationSucceeded
        );

        drop(admin);
        drop(audit);
        for candidate in [&source, &backup, &destination, &audit_path] {
            let _ = fs::remove_file(candidate);
        }
    }

    #[test]
    fn denied_authorization_is_audited_without_starting_operation() {
        let journal = path("denied-journal");
        let audit_path = path("denied-audit");
        let _ = fs::remove_file(&journal);
        let _ = fs::remove_file(&audit_path);

        let audit = Arc::new(JsonlHealthEventJournalRecoveryAuditSink::open(&audit_path).unwrap());
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            Arc::new(TestAuthorizer::default()),
            audit.clone(),
            HealthEventJournalRecoveryAuditMode::Required,
        );
        let anchors = InMemoryHealthEventJournalAnchorStore::default();

        let result = admin.inspect(&actor(), &journal, "alerts", &anchors);
        assert!(matches!(
            result,
            Err(HealthEventJournalRecoveryAdminError::Access(
                HealthEventJournalRecoveryAccessError::AccessDenied { .. }
            ))
        ));
        let events = audit.events().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].outcome,
            HealthEventJournalRecoveryAuditOutcome::AuthorizationDenied
        );
        assert_eq!(
            events[0].failure,
            Some(HealthEventJournalRecoveryAuditFailure::AccessDenied)
        );

        drop(admin);
        drop(audit);
        let _ = fs::remove_file(journal);
        let _ = fs::remove_file(audit_path);
    }

    #[test]
    fn required_audit_failure_before_operation_prevents_inspection() {
        let journal = path("preflight-failure-journal");
        let _ = fs::remove_file(&journal);
        let authorizer = Arc::new(TestAuthorizer::default());
        authorizer.grant(
            "recovery-operator",
            HealthEventJournalRecoveryAction::Inspect,
            "alerts",
        );
        let audit = Arc::new(FailingAuditSink {
            fail_at: 2,
            calls: Mutex::new(0),
        });
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit,
            HealthEventJournalRecoveryAuditMode::Required,
        );

        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        let result = admin.inspect(&actor(), &journal, "alerts", &anchors);
        assert!(matches!(
            result,
            Err(HealthEventJournalRecoveryAdminError::AuditDelivery {
                operation_completed: false,
                ..
            })
        ));
        assert!(!journal.exists());
        let _ = fs::remove_file(journal);
    }

    #[test]
    fn malformed_recovery_audit_journal_is_rejected_on_reopen() {
        let audit_path = path("malformed-audit");
        let _ = fs::remove_file(&audit_path);
        fs::write(&audit_path, b"{\"incomplete\":").unwrap();
        let result = JsonlHealthEventJournalRecoveryAuditSink::open(&audit_path);
        assert!(result.is_err());
        let contents = fs::read(&audit_path).unwrap();
        assert_eq!(contents, b"{\"incomplete\":");
        let _ = fs::remove_file(audit_path);
    }

    #[test]
    fn terminal_audit_failure_reports_that_operation_completed() {
        let journal = path("terminal-failure-journal");
        let _ = fs::remove_file(&journal);
        let authorizer = Arc::new(TestAuthorizer::default());
        authorizer.grant(
            "recovery-operator",
            HealthEventJournalRecoveryAction::Inspect,
            "alerts",
        );
        let audit = Arc::new(FailingAuditSink {
            fail_at: 3,
            calls: Mutex::new(0),
        });
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit,
            HealthEventJournalRecoveryAuditMode::Required,
        );

        let anchors = InMemoryHealthEventJournalAnchorStore::default();
        let result = admin.inspect(&actor(), &journal, "alerts", &anchors);
        assert!(matches!(
            result,
            Err(HealthEventJournalRecoveryAdminError::AuditDelivery {
                operation_completed: true,
                ..
            })
        ));
        let _ = fs::remove_file(journal);
    }
}

/// Independently stored checkpoint for a recovery-audit hash chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthEventJournalRecoveryAuditAnchor {
    pub journal_id: String,
    pub sequence: u64,
    pub final_hash: String,
}

/// Host-provided compare-and-swap storage for recovery-audit anchors.
///
/// Production implementations should store this outside the journal's failure
/// and administrative domain, with atomic conditional updates.
pub trait HealthEventJournalRecoveryAuditAnchorStore: Send + Sync {
    fn load(
        &self,
        journal_id: &str,
    ) -> Result<Option<HealthEventJournalRecoveryAuditAnchor>, String>;

    fn compare_and_set(
        &self,
        journal_id: &str,
        expected: Option<&HealthEventJournalRecoveryAuditAnchor>,
        next: HealthEventJournalRecoveryAuditAnchor,
    ) -> Result<(), String>;
}

/// Verification of a recovery-audit journal against its external checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalRecoveryAuditAnchorVerification {
    pub anchor: HealthEventJournalRecoveryAuditAnchor,
    pub integrity: HealthEventJournalRecoveryAuditIntegrityReport,
    pub unanchored_entries: u64,
}

/// In-memory anchor adapter for tests and single-process development only.
#[derive(Default)]
pub struct InMemoryHealthEventJournalRecoveryAuditAnchorStore {
    anchors: Mutex<BTreeMap<String, HealthEventJournalRecoveryAuditAnchor>>,
}

/// Advance the external checkpoint to the current verified journal head.
///
/// The existing checkpoint must still be an exact prefix of the journal.
/// This operation never moves an anchor backwards or across a divergent fork.
pub fn anchor_health_event_journal_recovery_audit(
    path: impl AsRef<Path>,
    journal_id: &str,
    store: &dyn HealthEventJournalRecoveryAuditAnchorStore,
) -> Result<HealthEventJournalRecoveryAuditAnchor, String> {
    if journal_id.trim().is_empty() {
        return Err("journal_id must not be empty".to_owned());
    }

    let integrity = JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(path)
        .map_err(|error| format!("recovery audit integrity verification failed: {error}"))?;
    if integrity.legacy_entries > 0 {
        return Err(
            "cannot anchor a recovery audit journal containing legacy entries outside the integrity chain"
                .to_owned(),
        );
    }
    let final_hash = integrity.final_hash.clone().ok_or_else(|| {
        "cannot anchor a recovery audit journal with no chained entries".to_owned()
    })?;

    let current = store.load(journal_id)?;
    if let Some(existing) = current.as_ref() {
        if existing.journal_id != journal_id {
            return Err(
                "stored recovery audit anchor journal_id does not match request".to_owned(),
            );
        }
        if existing.sequence == 0 {
            return Err("stored recovery audit anchor has an invalid zero sequence".to_owned());
        }
        let index = usize::try_from(existing.sequence - 1)
            .map_err(|_| "stored recovery audit anchor sequence is too large".to_owned())?;
        let checkpoint = integrity.checkpoints.get(index).ok_or_else(|| {
            "recovery audit rollback detected: journal is shorter than stored anchor".to_owned()
        })?;
        if checkpoint.sequence != existing.sequence || checkpoint.entry_hash != existing.final_hash
        {
            return Err(
                "recovery audit journal diverges from its previously stored anchor".to_owned(),
            );
        }
    }

    let next = HealthEventJournalRecoveryAuditAnchor {
        journal_id: journal_id.to_owned(),
        sequence: integrity.chained_entries,
        final_hash,
    };
    if current.as_ref() == Some(&next) {
        return Ok(next);
    }
    store.compare_and_set(journal_id, current.as_ref(), next.clone())?;
    Ok(next)
}

/// Verify that the journal contains the exact externally anchored prefix.
/// Valid entries after that prefix are reported, not silently trusted.
pub fn verify_health_event_journal_recovery_audit_anchor(
    path: impl AsRef<Path>,
    journal_id: &str,
    store: &dyn HealthEventJournalRecoveryAuditAnchorStore,
) -> Result<HealthEventJournalRecoveryAuditAnchorVerification, String> {
    if journal_id.trim().is_empty() {
        return Err("journal_id must not be empty".to_owned());
    }
    let anchor = store
        .load(journal_id)?
        .ok_or_else(|| "no external recovery audit anchor exists for this journal".to_owned())?;
    if anchor.journal_id != journal_id {
        return Err("stored recovery audit anchor journal_id does not match request".to_owned());
    }
    if anchor.sequence == 0 {
        return Err("stored recovery audit anchor has an invalid zero sequence".to_owned());
    }

    let integrity = JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(path)
        .map_err(|error| format!("recovery audit integrity verification failed: {error}"))?;
    if integrity.legacy_entries > 0 {
        return Err(
            "recovery audit journal contains legacy entries outside the externally anchored integrity chain"
                .to_owned(),
        );
    }
    let index = usize::try_from(anchor.sequence - 1)
        .map_err(|_| "stored recovery audit anchor sequence is too large".to_owned())?;
    let checkpoint = integrity.checkpoints.get(index).ok_or_else(|| {
        "recovery audit rollback detected: journal is shorter than stored anchor".to_owned()
    })?;
    if checkpoint.sequence != anchor.sequence || checkpoint.entry_hash != anchor.final_hash {
        return Err(
            "recovery audit journal does not match its externally anchored prefix".to_owned(),
        );
    }

    Ok(HealthEventJournalRecoveryAuditAnchorVerification {
        unanchored_entries: integrity.chained_entries - anchor.sequence,
        anchor,
        integrity,
    })
}

impl HealthEventJournalRecoveryAuditAnchorStore
    for InMemoryHealthEventJournalRecoveryAuditAnchorStore
{
    fn load(
        &self,
        journal_id: &str,
    ) -> Result<Option<HealthEventJournalRecoveryAuditAnchor>, String> {
        Ok(self
            .anchors
            .lock()
            .map_err(|error| error.to_string())?
            .get(journal_id)
            .cloned())
    }

    fn compare_and_set(
        &self,
        journal_id: &str,
        expected: Option<&HealthEventJournalRecoveryAuditAnchor>,
        next: HealthEventJournalRecoveryAuditAnchor,
    ) -> Result<(), String> {
        if next.journal_id != journal_id {
            return Err("next recovery audit anchor journal_id does not match key".to_owned());
        }
        let mut anchors = self.anchors.lock().map_err(|error| error.to_string())?;
        let current = anchors.get(journal_id);
        if current != expected {
            return Err("recovery audit anchor compare-and-set conflict".to_owned());
        }
        anchors.insert(journal_id.to_owned(), next);
        Ok(())
    }
}

const RECOVERY_AUDIT_ANCHOR_JOURNAL_SCHEMA_VERSION: u32 = 1;
const RECOVERY_AUDIT_ANCHOR_GENESIS_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// Integrity summary for the local JSONL recovery-audit anchor transition log.
/// Legacy Phase 4.24 entries remain readable but are reported outside the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalRecoveryAuditAnchorIntegrityReport {
    pub total_entries: u64,
    pub legacy_entries: u64,
    pub chained_entries: u64,
    pub final_hash: Option<String>,
    pub checkpoints: Vec<HealthEventJournalRecoveryAuditAnchorCheckpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthEventJournalRecoveryAuditAnchorCheckpoint {
    pub sequence: u64,
    pub entry_hash: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct RecoveryAuditAnchorJournalEntry {
    journal_id: String,
    expected: Option<HealthEventJournalRecoveryAuditAnchor>,
    next: HealthEventJournalRecoveryAuditAnchor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entry_hash: Option<String>,
}

#[derive(Serialize)]
struct RecoveryAuditAnchorHashPayload<'a> {
    schema_version: u32,
    sequence: u64,
    previous_hash: &'a str,
    journal_id: &'a str,
    expected: &'a Option<HealthEventJournalRecoveryAuditAnchor>,
    next: &'a HealthEventJournalRecoveryAuditAnchor,
}

fn recovery_audit_anchor_entry_hash(
    sequence: u64,
    previous_hash: &str,
    journal_id: &str,
    expected: &Option<HealthEventJournalRecoveryAuditAnchor>,
    next: &HealthEventJournalRecoveryAuditAnchor,
) -> Result<String, String> {
    let payload = RecoveryAuditAnchorHashPayload {
        schema_version: RECOVERY_AUDIT_ANCHOR_JOURNAL_SCHEMA_VERSION,
        sequence,
        previous_hash,
        journal_id,
        expected,
        next,
    };
    let bytes = serde_json::to_vec(&payload).map_err(|error| error.to_string())?;
    Ok(sha256_hex(&bytes))
}

struct RecoveryAuditAnchorJournalState {
    writer: File,
    anchors: BTreeMap<String, HealthEventJournalRecoveryAuditAnchor>,
    legacy_entries: u64,
    chained_entries: u64,
    last_hash: Option<String>,
    checkpoints: Vec<HealthEventJournalRecoveryAuditAnchorCheckpoint>,
    poisoned: bool,
}

struct RestoredRecoveryAuditAnchorJournal {
    anchors: BTreeMap<String, HealthEventJournalRecoveryAuditAnchor>,
    report: HealthEventJournalRecoveryAuditAnchorIntegrityReport,
}

fn read_recovery_audit_anchor_journal(
    path: &Path,
) -> Result<RestoredRecoveryAuditAnchorJournal, String> {
    let mut anchors = BTreeMap::new();
    let mut legacy_entries = 0u64;
    let mut chained_entries = 0u64;
    let mut last_hash = None::<String>;
    let mut checkpoints = Vec::new();
    let mut chain_started = false;

    if path.exists() {
        let file = File::open(path).map_err(|error| error.to_string())?;
        for (line_number, line) in BufReader::new(file).lines().enumerate() {
            let line = line.map_err(|error| error.to_string())?;
            if line.trim().is_empty() {
                return Err(format!(
                    "empty recovery audit anchor journal entry at line {}",
                    line_number + 1
                ));
            }
            let entry: RecoveryAuditAnchorJournalEntry =
                serde_json::from_str(&line).map_err(|error| {
                    format!(
                        "invalid recovery audit anchor journal entry at line {}: {error}",
                        line_number + 1
                    )
                })?;

            let metadata = (
                entry.schema_version,
                entry.sequence,
                entry.previous_hash.as_deref(),
                entry.entry_hash.as_deref(),
            );
            let (schema_version, sequence, previous_hash, entry_hash) = metadata;
            match (schema_version, sequence, previous_hash, entry_hash) {
                (None, None, None, None) => {
                    if chain_started {
                        return Err(format!(
                            "legacy recovery audit anchor entry appears after integrity chain began at line {}",
                            line_number + 1
                        ));
                    }
                    legacy_entries = legacy_entries.saturating_add(1);
                }
                (Some(version), Some(sequence), Some(previous_hash), Some(entry_hash)) => {
                    chain_started = true;
                    if version != RECOVERY_AUDIT_ANCHOR_JOURNAL_SCHEMA_VERSION {
                        return Err(format!(
                            "unsupported recovery audit anchor journal schema version at line {}",
                            line_number + 1
                        ));
                    }
                    let expected_sequence = chained_entries.checked_add(1).ok_or_else(|| {
                        "recovery audit anchor journal sequence exhausted".to_owned()
                    })?;
                    if sequence != expected_sequence {
                        return Err(format!(
                            "recovery audit anchor journal sequence mismatch at line {}",
                            line_number + 1
                        ));
                    }
                    let expected_previous = last_hash
                        .as_deref()
                        .unwrap_or(RECOVERY_AUDIT_ANCHOR_GENESIS_HASH);
                    if previous_hash != expected_previous {
                        return Err(format!(
                            "recovery audit anchor journal predecessor mismatch at line {}",
                            line_number + 1
                        ));
                    }
                    let computed = recovery_audit_anchor_entry_hash(
                        sequence,
                        previous_hash,
                        &entry.journal_id,
                        &entry.expected,
                        &entry.next,
                    )?;
                    if entry_hash != computed.as_str() {
                        return Err(format!(
                            "recovery audit anchor journal hash mismatch at line {}",
                            line_number + 1
                        ));
                    }
                    chained_entries = sequence;
                    last_hash = Some(computed.clone());
                    checkpoints.push(HealthEventJournalRecoveryAuditAnchorCheckpoint {
                        sequence,
                        entry_hash: computed,
                    });
                }
                _ => {
                    return Err(format!(
                        "incomplete recovery audit anchor integrity metadata at line {}",
                        line_number + 1
                    ));
                }
            }

            apply_recovery_audit_anchor_transition(&mut anchors, &entry).map_err(|error| {
                format!(
                    "invalid recovery audit anchor transition at line {}: {error}",
                    line_number + 1
                )
            })?;
        }
    }

    let report = HealthEventJournalRecoveryAuditAnchorIntegrityReport {
        total_entries: legacy_entries.saturating_add(chained_entries),
        legacy_entries,
        chained_entries,
        final_hash: last_hash,
        checkpoints,
    };
    Ok(RestoredRecoveryAuditAnchorJournal { anchors, report })
}

/// Append-only, synchronously persisted recovery-audit anchor store.
///
/// Reopening replays and validates every compare-and-swap transition. This
/// adapter is intended for a single process/adapter instance; it does not
/// provide cross-process locking or a distributed transaction. Production
/// multi-writer deployments should implement the anchor-store trait with a
/// shared transactional service in a separate trust boundary.
pub struct JsonlHealthEventJournalRecoveryAuditAnchorStore {
    path: PathBuf,
    state: Mutex<RecoveryAuditAnchorJournalState>,
}

impl JsonlHealthEventJournalRecoveryAuditAnchorStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }

        let restored = read_recovery_audit_anchor_journal(&path)?;
        let writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|error| error.to_string())?;

        Ok(Self {
            path,
            state: Mutex::new(RecoveryAuditAnchorJournalState {
                writer,
                anchors: restored.anchors,
                legacy_entries: restored.report.legacy_entries,
                chained_entries: restored.report.chained_entries,
                last_hash: restored.report.final_hash,
                checkpoints: restored.report.checkpoints,
                poisoned: false,
            }),
        })
    }

    fn ensure_healthy(state: &RecoveryAuditAnchorJournalState) -> Result<(), String> {
        if state.poisoned {
            Err("recovery audit anchor journal is poisoned; reopen before use".to_owned())
        } else {
            Ok(())
        }
    }

    fn append(writer: &mut File, entry: &RecoveryAuditAnchorJournalEntry) -> Result<(), String> {
        let bytes = serde_json::to_vec(entry).map_err(|error| error.to_string())?;
        writer
            .write_all(&bytes)
            .and_then(|_| writer.write_all(b"\n"))
            .and_then(|_| writer.flush())
            .and_then(|_| writer.sync_data())
            .map_err(|error| error.to_string())
    }

    /// Recompute and return the integrity report for the persisted journal.
    pub fn verify_integrity(
        path: impl AsRef<Path>,
    ) -> Result<HealthEventJournalRecoveryAuditAnchorIntegrityReport, String> {
        read_recovery_audit_anchor_journal(path.as_ref()).map(|restored| restored.report)
    }

    /// Return the integrity state currently held by this open adapter.
    pub fn integrity_report(
        &self,
    ) -> Result<HealthEventJournalRecoveryAuditAnchorIntegrityReport, String> {
        let state = self.state.lock().map_err(|error| error.to_string())?;
        Self::ensure_healthy(&state)?;
        Ok(HealthEventJournalRecoveryAuditAnchorIntegrityReport {
            total_entries: state.legacy_entries.saturating_add(state.chained_entries),
            legacy_entries: state.legacy_entries,
            chained_entries: state.chained_entries,
            final_hash: state.last_hash.clone(),
            checkpoints: state.checkpoints.clone(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn validate_recovery_audit_anchor(
    journal_id: &str,
    anchor: &HealthEventJournalRecoveryAuditAnchor,
) -> Result<(), String> {
    if journal_id.trim().is_empty() || anchor.journal_id != journal_id {
        return Err("recovery audit anchor journal_id does not match storage key".to_owned());
    }
    if anchor.sequence == 0 {
        return Err("recovery audit anchor sequence must be greater than zero".to_owned());
    }
    if anchor.final_hash.len() != 64
        || !anchor
            .final_hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(
            "recovery audit anchor final_hash must be 64 lowercase hexadecimal characters"
                .to_owned(),
        );
    }
    Ok(())
}

fn apply_recovery_audit_anchor_transition(
    anchors: &mut BTreeMap<String, HealthEventJournalRecoveryAuditAnchor>,
    entry: &RecoveryAuditAnchorJournalEntry,
) -> Result<(), String> {
    validate_recovery_audit_anchor(&entry.journal_id, &entry.next)?;
    if anchors.get(&entry.journal_id) != entry.expected.as_ref() {
        return Err("recovery audit anchor journal contains a stale or reordered compare-and-swap transition".to_owned());
    }
    if let Some(previous) = entry.expected.as_ref() {
        validate_recovery_audit_anchor(&entry.journal_id, previous)?;
        if entry.next.sequence <= previous.sequence {
            return Err("recovery audit anchor journal cannot move an anchor backwards or leave its sequence unchanged".to_owned());
        }
    }
    anchors.insert(entry.journal_id.clone(), entry.next.clone());
    Ok(())
}

impl HealthEventJournalRecoveryAuditAnchorStore
    for JsonlHealthEventJournalRecoveryAuditAnchorStore
{
    fn load(
        &self,
        journal_id: &str,
    ) -> Result<Option<HealthEventJournalRecoveryAuditAnchor>, String> {
        let state = self.state.lock().map_err(|error| error.to_string())?;
        Self::ensure_healthy(&state)?;
        Ok(state.anchors.get(journal_id).cloned())
    }

    fn compare_and_set(
        &self,
        journal_id: &str,
        expected: Option<&HealthEventJournalRecoveryAuditAnchor>,
        next: HealthEventJournalRecoveryAuditAnchor,
    ) -> Result<(), String> {
        let mut state = self.state.lock().map_err(|error| error.to_string())?;
        Self::ensure_healthy(&state)?;
        if state.anchors.get(journal_id) != expected {
            return Err("recovery audit anchor compare-and-set conflict".to_owned());
        }
        validate_recovery_audit_anchor(journal_id, &next)?;
        if let Some(previous) = expected {
            validate_recovery_audit_anchor(journal_id, previous)?;
            if next.sequence <= previous.sequence {
                return Err(
                    "recovery audit anchor cannot move backwards or leave its sequence unchanged"
                        .to_owned(),
                );
            }
        }

        let sequence = state
            .chained_entries
            .checked_add(1)
            .ok_or_else(|| "recovery audit anchor journal sequence exhausted".to_owned())?;
        let previous_hash = state
            .last_hash
            .clone()
            .unwrap_or_else(|| RECOVERY_AUDIT_ANCHOR_GENESIS_HASH.to_owned());
        let expected_value = expected.cloned();
        let entry_hash = recovery_audit_anchor_entry_hash(
            sequence,
            &previous_hash,
            journal_id,
            &expected_value,
            &next,
        )?;
        let entry = RecoveryAuditAnchorJournalEntry {
            journal_id: journal_id.to_owned(),
            expected: expected_value,
            next: next.clone(),
            schema_version: Some(RECOVERY_AUDIT_ANCHOR_JOURNAL_SCHEMA_VERSION),
            sequence: Some(sequence),
            previous_hash: Some(previous_hash),
            entry_hash: Some(entry_hash.clone()),
        };
        if let Err(error) = Self::append(&mut state.writer, &entry) {
            state.poisoned = true;
            return Err(format!(
                "recovery audit anchor journal append failed; reopen before retrying: {error}"
            ));
        }
        state.anchors.insert(journal_id.to_owned(), next);
        state.chained_entries = sequence;
        state.last_hash = Some(entry_hash.clone());
        state
            .checkpoints
            .push(HealthEventJournalRecoveryAuditAnchorCheckpoint {
                sequence,
                entry_hash,
            });
        Ok(())
    }
}

#[cfg(test)]
mod phase_4_21_recovery_audit_integrity_tests {
    use super::*;

    fn temp_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-21-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn audit_event(
        principal: &str,
        outcome: HealthEventJournalRecoveryAuditOutcome,
        observed_at_unix_ms: u128,
    ) -> HealthEventJournalRecoveryAuditEvent {
        HealthEventJournalRecoveryAuditEvent {
            principal_id: principal.to_owned(),
            journal_id: "governance-alerts".to_owned(),
            action: HealthEventJournalRecoveryAction::Inspect,
            outcome,
            restore_mode: None,
            failure: None,
            observed_at_unix_ms,
        }
    }

    #[test]
    fn recovery_audit_hash_chain_survives_reopen_and_verifies() {
        let path = temp_path("roundtrip");
        let _ = fs::remove_file(&path);

        {
            let sink = JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap();
            sink.record(audit_event(
                "operator-a",
                HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted,
                10,
            ))
            .unwrap();
            sink.record(audit_event(
                "operator-a",
                HealthEventJournalRecoveryAuditOutcome::OperationStarted,
                11,
            ))
            .unwrap();
            sink.record(audit_event(
                "operator-a",
                HealthEventJournalRecoveryAuditOutcome::OperationSucceeded,
                12,
            ))
            .unwrap();

            let report = sink.integrity_report().unwrap();
            assert_eq!(report.total_entries, 3);
            assert_eq!(report.legacy_entries, 0);
            assert_eq!(report.chained_entries, 3);
            assert_eq!(report.checkpoints.len(), 3);
            assert!(report.final_hash.is_some());
        }

        let verified = JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(&path).unwrap();
        assert_eq!(verified.chained_entries, 3);
        assert_eq!(verified.legacy_entries, 0);
        assert_eq!(verified.checkpoints[0].sequence, 1);
        assert_eq!(verified.checkpoints[2].sequence, 3);

        let reopened = JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap();
        assert_eq!(reopened.events().unwrap().len(), 3);
        assert_eq!(reopened.integrity_report().unwrap(), verified);

        drop(reopened);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn recovery_audit_verifier_detects_payload_tampering() {
        let path = temp_path("tamper");
        let _ = fs::remove_file(&path);

        let sink = JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap();
        sink.record(audit_event(
            "operator-a",
            HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted,
            10,
        ))
        .unwrap();
        drop(sink);

        let contents = fs::read_to_string(&path).unwrap();
        let mut value: serde_json::Value = serde_json::from_str(contents.trim()).unwrap();
        value["event"]["principal_id"] = serde_json::Value::String("operator-b".to_owned());
        fs::write(&path, format!("{value}\n")).unwrap();

        let error = JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(&path).unwrap_err();
        assert!(error.contains("hash mismatch"));

        let _ = fs::remove_file(path);
    }

    #[test]
    fn recovery_audit_verifier_detects_reordered_and_missing_entries() {
        let path = temp_path("reorder");
        let _ = fs::remove_file(&path);

        let sink = JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap();
        for index in 0..3 {
            sink.record(audit_event(
                "operator-a",
                HealthEventJournalRecoveryAuditOutcome::OperationStarted,
                10 + index,
            ))
            .unwrap();
        }
        drop(sink);

        let lines: Vec<_> = fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        fs::write(&path, format!("{}\n{}\n", lines[1], lines[0])).unwrap();
        let reordered =
            JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(&path).unwrap_err();
        assert!(reordered.contains("sequence mismatch"));

        fs::write(&path, format!("{}\n{}\n", lines[0], lines[2])).unwrap();
        let missing =
            JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(&path).unwrap_err();
        assert!(missing.contains("sequence mismatch"));

        let _ = fs::remove_file(path);
    }

    #[test]
    fn legacy_recovery_audit_records_remain_readable_and_are_reported() {
        let path = temp_path("legacy");
        let _ = fs::remove_file(&path);

        let legacy = audit_event(
            "operator-legacy",
            HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted,
            1,
        );
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&legacy).unwrap()),
        )
        .unwrap();

        {
            let sink = JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap();
            let report = sink.integrity_report().unwrap();
            assert_eq!(report.total_entries, 1);
            assert_eq!(report.legacy_entries, 1);
            assert_eq!(report.chained_entries, 0);
            assert!(report.final_hash.is_none());

            sink.record(audit_event(
                "operator-new",
                HealthEventJournalRecoveryAuditOutcome::OperationStarted,
                2,
            ))
            .unwrap();

            let report = sink.integrity_report().unwrap();
            assert_eq!(report.total_entries, 2);
            assert_eq!(report.legacy_entries, 1);
            assert_eq!(report.chained_entries, 1);
        }

        let verified = JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(&path).unwrap();
        assert_eq!(verified.legacy_entries, 1);
        assert_eq!(verified.chained_entries, 1);

        let _ = fs::remove_file(path);
    }

    #[test]
    fn legacy_recovery_audit_record_after_chain_is_rejected() {
        let path = temp_path("legacy-after-chain");
        let _ = fs::remove_file(&path);

        let sink = JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap();
        sink.record(audit_event(
            "operator-new",
            HealthEventJournalRecoveryAuditOutcome::OperationStarted,
            2,
        ))
        .unwrap();
        drop(sink);

        let legacy = audit_event(
            "operator-legacy",
            HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted,
            1,
        );
        use std::io::Write as _;
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(file, "{}", serde_json::to_string(&legacy).unwrap()).unwrap();

        let error = JsonlHealthEventJournalRecoveryAuditSink::verify_integrity(&path).unwrap_err();
        assert!(error.contains("legacy recovery audit record appears after"));

        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_22_recovery_audit_anchor_tests {
    use super::*;

    fn temp_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-22-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn event(principal: &str, observed_at: u128) -> HealthEventJournalRecoveryAuditEvent {
        HealthEventJournalRecoveryAuditEvent {
            principal_id: principal.to_owned(),
            journal_id: "recovery-audit".to_owned(),
            action: HealthEventJournalRecoveryAction::Inspect,
            outcome: HealthEventJournalRecoveryAuditOutcome::OperationSucceeded,
            restore_mode: None,
            failure: None,
            observed_at_unix_ms: observed_at,
        }
    }

    #[test]
    fn recovery_audit_anchor_reports_unanchored_suffix_and_advances_explicitly() {
        let path = temp_path("suffix");
        let _ = fs::remove_file(&path);
        let sink = JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap();
        sink.record(event("operator-a", 10)).unwrap();

        let anchors = InMemoryHealthEventJournalRecoveryAuditAnchorStore::default();
        let first =
            anchor_health_event_journal_recovery_audit(&path, "recovery-audit", &anchors).unwrap();
        assert_eq!(first.sequence, 1);

        sink.record(event("operator-b", 20)).unwrap();
        let verification =
            verify_health_event_journal_recovery_audit_anchor(&path, "recovery-audit", &anchors)
                .unwrap();
        assert_eq!(verification.anchor, first);
        assert_eq!(verification.unanchored_entries, 1);

        let second =
            anchor_health_event_journal_recovery_audit(&path, "recovery-audit", &anchors).unwrap();
        assert_eq!(second.sequence, 2);
        assert_eq!(
            verify_health_event_journal_recovery_audit_anchor(&path, "recovery-audit", &anchors)
                .unwrap()
                .unanchored_entries,
            0
        );
        drop(sink);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn recovery_audit_anchor_rejects_rollback_and_divergent_fork() {
        let original = temp_path("original");
        let rollback = temp_path("rollback");
        let fork = temp_path("fork");
        for path in [&original, &rollback, &fork] {
            let _ = fs::remove_file(path);
        }

        let sink = JsonlHealthEventJournalRecoveryAuditSink::open(&original).unwrap();
        sink.record(event("operator-a", 10)).unwrap();
        sink.record(event("operator-b", 20)).unwrap();
        let anchors = InMemoryHealthEventJournalRecoveryAuditAnchorStore::default();
        anchor_health_event_journal_recovery_audit(&original, "recovery-audit", &anchors).unwrap();
        drop(sink);

        let contents = fs::read_to_string(&original).unwrap();
        let first_line = contents.lines().next().unwrap();
        fs::write(&rollback, format!("{first_line}\n")).unwrap();
        assert!(verify_health_event_journal_recovery_audit_anchor(
            &rollback,
            "recovery-audit",
            &anchors
        )
        .unwrap_err()
        .contains("rollback"));

        let fork_sink = JsonlHealthEventJournalRecoveryAuditSink::open(&fork).unwrap();
        fork_sink.record(event("different-operator", 10)).unwrap();
        fork_sink.record(event("operator-b", 20)).unwrap();
        drop(fork_sink);
        assert!(
            anchor_health_event_journal_recovery_audit(&fork, "recovery-audit", &anchors)
                .unwrap_err()
                .contains("diverges")
        );

        for path in [&original, &rollback, &fork] {
            let _ = fs::remove_file(path);
        }
    }

    #[test]
    fn recovery_audit_anchor_rejects_legacy_entries_and_stale_cas() {
        let path = temp_path("legacy");
        let _ = fs::remove_file(&path);
        let legacy = event("legacy-operator", 1);
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&legacy).unwrap()),
        )
        .unwrap();
        let anchors = InMemoryHealthEventJournalRecoveryAuditAnchorStore::default();
        assert!(
            anchor_health_event_journal_recovery_audit(&path, "recovery-audit", &anchors)
                .unwrap_err()
                .contains("legacy entries")
        );

        let first = HealthEventJournalRecoveryAuditAnchor {
            journal_id: "recovery-audit".to_owned(),
            sequence: 1,
            final_hash: "a".repeat(64),
        };
        let second = HealthEventJournalRecoveryAuditAnchor {
            journal_id: "recovery-audit".to_owned(),
            sequence: 2,
            final_hash: "b".repeat(64),
        };
        anchors
            .compare_and_set("recovery-audit", None, first.clone())
            .unwrap();
        assert!(anchors
            .compare_and_set("recovery-audit", None, second)
            .unwrap_err()
            .contains("conflict"));
        assert_eq!(anchors.load("recovery-audit").unwrap(), Some(first));
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_23_recovery_audit_anchor_admin_tests {
    use super::*;
    use std::collections::HashSet;

    #[derive(Default)]
    struct AnchorAdminAuthorizer {
        grants: Mutex<BTreeMap<String, HashSet<HealthEventJournalRecoveryAction>>>,
    }

    impl AnchorAdminAuthorizer {
        fn grant(&self, principal: &str, action: HealthEventJournalRecoveryAction) {
            self.grants
                .lock()
                .unwrap()
                .entry(principal.to_owned())
                .or_default()
                .insert(action);
        }
    }

    impl HealthEventJournalRecoveryAuthorizer for AnchorAdminAuthorizer {
        fn authorize(
            &self,
            request: &HealthEventJournalRecoveryAccessRequest,
        ) -> Result<(), HealthEventJournalRecoveryAccessError> {
            if self
                .grants
                .lock()
                .unwrap()
                .get(&request.principal_id)
                .is_some_and(|actions| actions.contains(&request.action))
            {
                Ok(())
            } else {
                Err(HealthEventJournalRecoveryAccessError::AccessDenied {
                    principal_id: request.principal_id.clone(),
                    action: request.action,
                    journal_id: request.journal_id.clone(),
                })
            }
        }
    }

    struct FailingAnchorAdminAuditSink {
        fail_at: usize,
        calls: Mutex<usize>,
    }

    impl HealthEventJournalRecoveryAuditSink for FailingAnchorAdminAuditSink {
        fn record(&self, _event: HealthEventJournalRecoveryAuditEvent) -> Result<(), String> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            if *calls == self.fail_at {
                Err("injected audit failure".to_owned())
            } else {
                Ok(())
            }
        }
    }

    fn temp_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-23-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn actor() -> PolicyGovernanceActor {
        PolicyGovernanceActor::new("anchor-operator").unwrap()
    }

    fn seed_audit_journal(path: &Path) {
        let sink = JsonlHealthEventJournalRecoveryAuditSink::open(path).unwrap();
        sink.record(HealthEventJournalRecoveryAuditEvent {
            principal_id: "bootstrap".to_owned(),
            journal_id: "recovery-audit".to_owned(),
            action: HealthEventJournalRecoveryAction::Inspect,
            outcome: HealthEventJournalRecoveryAuditOutcome::OperationSucceeded,
            restore_mode: None,
            failure: None,
            observed_at_unix_ms: 1,
        })
        .unwrap();
    }

    #[test]
    fn anchor_advancement_requires_its_own_permission() {
        let path = temp_path("permission");
        let _ = fs::remove_file(&path);
        seed_audit_journal(&path);

        let authorizer = Arc::new(AnchorAdminAuthorizer::default());
        authorizer.grant("anchor-operator", HealthEventJournalRecoveryAction::Inspect);
        let audit = Arc::new(JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap());
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit.clone(),
            HealthEventJournalRecoveryAuditMode::Required,
        );
        let anchors = InMemoryHealthEventJournalRecoveryAuditAnchorStore::default();

        let error = admin
            .advance_recovery_audit_anchor(&actor(), &path, "recovery-audit", &anchors)
            .unwrap_err();
        assert!(matches!(
            error,
            HealthEventJournalRecoveryAdminError::Access(
                HealthEventJournalRecoveryAccessError::AccessDenied {
                    action: HealthEventJournalRecoveryAction::AdvanceRecoveryAuditAnchor,
                    ..
                }
            )
        ));
        assert!(anchors.load("recovery-audit").unwrap().is_none());
        assert_eq!(
            audit.events().unwrap().last().unwrap().outcome,
            HealthEventJournalRecoveryAuditOutcome::AuthorizationDenied
        );

        drop(admin);
        drop(audit);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn authorized_anchor_lifecycle_is_audited_and_terminal_record_is_unanchored() {
        let path = temp_path("lifecycle");
        let _ = fs::remove_file(&path);
        seed_audit_journal(&path);

        let authorizer = Arc::new(AnchorAdminAuthorizer::default());
        authorizer.grant(
            "anchor-operator",
            HealthEventJournalRecoveryAction::AdvanceRecoveryAuditAnchor,
        );
        authorizer.grant(
            "anchor-operator",
            HealthEventJournalRecoveryAction::InspectRecoveryAuditAnchor,
        );
        let audit = Arc::new(JsonlHealthEventJournalRecoveryAuditSink::open(&path).unwrap());
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit.clone(),
            HealthEventJournalRecoveryAuditMode::Required,
        );
        let anchors = InMemoryHealthEventJournalRecoveryAuditAnchorStore::default();

        let anchor = admin
            .advance_recovery_audit_anchor(&actor(), &path, "recovery-audit", &anchors)
            .unwrap();
        assert_eq!(anchor.sequence, 3);
        let after_advance =
            verify_health_event_journal_recovery_audit_anchor(&path, "recovery-audit", &anchors)
                .unwrap();
        assert_eq!(after_advance.unanchored_entries, 1);

        let inspected = admin
            .inspect_recovery_audit_anchor(&actor(), &path, "recovery-audit", &anchors)
            .unwrap();
        assert_eq!(inspected.unanchored_entries, 3);

        let events = audit.events().unwrap();
        assert_eq!(
            events[1].action,
            HealthEventJournalRecoveryAction::AdvanceRecoveryAuditAnchor
        );
        assert_eq!(
            events[1].outcome,
            HealthEventJournalRecoveryAuditOutcome::AuthorizationGranted
        );
        assert_eq!(
            events[2].outcome,
            HealthEventJournalRecoveryAuditOutcome::OperationStarted
        );
        assert_eq!(
            events[3].outcome,
            HealthEventJournalRecoveryAuditOutcome::OperationSucceeded
        );
        assert_eq!(
            events[4].action,
            HealthEventJournalRecoveryAction::InspectRecoveryAuditAnchor
        );
        assert_eq!(
            events[6].outcome,
            HealthEventJournalRecoveryAuditOutcome::OperationSucceeded
        );

        drop(admin);
        drop(audit);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn required_start_audit_failure_prevents_anchor_advancement() {
        let path = temp_path("start-failure");
        let _ = fs::remove_file(&path);
        seed_audit_journal(&path);

        let authorizer = Arc::new(AnchorAdminAuthorizer::default());
        authorizer.grant(
            "anchor-operator",
            HealthEventJournalRecoveryAction::AdvanceRecoveryAuditAnchor,
        );
        let audit = Arc::new(FailingAnchorAdminAuditSink {
            fail_at: 2,
            calls: Mutex::new(0),
        });
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit,
            HealthEventJournalRecoveryAuditMode::Required,
        );
        let anchors = InMemoryHealthEventJournalRecoveryAuditAnchorStore::default();

        let error = admin
            .advance_recovery_audit_anchor(&actor(), &path, "recovery-audit", &anchors)
            .unwrap_err();
        assert!(matches!(
            error,
            HealthEventJournalRecoveryAdminError::AuditDelivery {
                operation_completed: false,
                ..
            }
        ));
        assert!(anchors.load("recovery-audit").unwrap().is_none());

        let _ = fs::remove_file(path);
    }

    #[test]
    fn terminal_audit_failure_reports_successful_anchor_advancement() {
        let path = temp_path("terminal-failure");
        let _ = fs::remove_file(&path);
        seed_audit_journal(&path);

        let authorizer = Arc::new(AnchorAdminAuthorizer::default());
        authorizer.grant(
            "anchor-operator",
            HealthEventJournalRecoveryAction::AdvanceRecoveryAuditAnchor,
        );
        let audit = Arc::new(FailingAnchorAdminAuditSink {
            fail_at: 3,
            calls: Mutex::new(0),
        });
        let admin = HealthEventJournalRecoveryAdmin::with_audit(
            authorizer,
            audit,
            HealthEventJournalRecoveryAuditMode::Required,
        );
        let anchors = InMemoryHealthEventJournalRecoveryAuditAnchorStore::default();

        let error = admin
            .advance_recovery_audit_anchor(&actor(), &path, "recovery-audit", &anchors)
            .unwrap_err();
        assert!(matches!(
            error,
            HealthEventJournalRecoveryAdminError::AuditDelivery {
                operation_completed: true,
                ..
            }
        ));
        assert!(anchors.load("recovery-audit").unwrap().is_some());

        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_24_durable_recovery_audit_anchor_store_tests {
    use super::*;

    fn temp_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-24-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn anchor(
        journal_id: &str,
        sequence: u64,
        hash: char,
    ) -> HealthEventJournalRecoveryAuditAnchor {
        HealthEventJournalRecoveryAuditAnchor {
            journal_id: journal_id.to_owned(),
            sequence,
            final_hash: hash.to_string().repeat(64),
        }
    }

    #[test]
    fn jsonl_recovery_audit_anchor_store_survives_reopen() {
        let path = temp_path("reopen");
        let _ = fs::remove_file(&path);
        let first = anchor("audit-a", 1, 'a');
        let second = anchor("audit-a", 2, 'b');
        {
            let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
            store
                .compare_and_set("audit-a", None, first.clone())
                .unwrap();
            store
                .compare_and_set("audit-a", Some(&first), second.clone())
                .unwrap();
            store
                .compare_and_set("audit-b", None, anchor("audit-b", 1, 'c'))
                .unwrap();
        }

        let reopened = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        assert_eq!(reopened.load("audit-a").unwrap(), Some(second));
        assert_eq!(
            reopened.load("audit-b").unwrap(),
            Some(anchor("audit-b", 1, 'c'))
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_recovery_audit_anchor_store_enforces_cas_and_monotonicity() {
        let path = temp_path("cas");
        let _ = fs::remove_file(&path);
        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        let first = anchor("audit", 3, 'a');
        store.compare_and_set("audit", None, first.clone()).unwrap();

        assert!(store
            .compare_and_set("audit", None, anchor("audit", 4, 'b'))
            .unwrap_err()
            .contains("conflict"));
        assert!(store
            .compare_and_set("audit", Some(&first), anchor("audit", 3, 'b'))
            .unwrap_err()
            .contains("backwards"));
        assert_eq!(store.load("audit").unwrap(), Some(first));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_recovery_audit_anchor_store_rejects_malformed_history_without_repair() {
        let path = temp_path("malformed");
        let _ = fs::remove_file(&path);
        fs::write(&path, b"{not-json}\n").unwrap();
        let before = fs::read(&path).unwrap();

        assert!(JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_recovery_audit_anchor_store_rejects_reordered_transition_history() {
        let path = temp_path("reordered");
        let _ = fs::remove_file(&path);
        let first = anchor("audit", 1, 'a');
        let second = anchor("audit", 2, 'b');
        let first_entry = RecoveryAuditAnchorJournalEntry {
            journal_id: "audit".to_owned(),
            expected: None,
            next: first,
            schema_version: None,
            sequence: None,
            previous_hash: None,
            entry_hash: None,
        };
        // This transition claims that the journal is still uninitialized even
        // though the preceding record has already established an anchor.
        let reordered_entry = RecoveryAuditAnchorJournalEntry {
            journal_id: "audit".to_owned(),
            expected: None,
            next: second,
            schema_version: None,
            sequence: None,
            previous_hash: None,
            entry_hash: None,
        };
        let mut bytes = serde_json::to_vec(&first_entry).unwrap();
        bytes.push(b'\n');
        bytes.extend(serde_json::to_vec(&reordered_entry).unwrap());
        bytes.push(b'\n');
        fs::write(&path, &bytes).unwrap();

        assert!(JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).is_err());
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_recovery_audit_anchor_store_rejects_invalid_anchor_values() {
        let path = temp_path("invalid");
        let _ = fs::remove_file(&path);
        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        let invalid = HealthEventJournalRecoveryAuditAnchor {
            journal_id: "audit".to_owned(),
            sequence: 1,
            final_hash: "not-a-sha256".to_owned(),
        };
        assert!(store.compare_and_set("audit", None, invalid).is_err());
        assert_eq!(store.load("audit").unwrap(), None);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn jsonl_recovery_audit_anchor_store_poisons_after_append_failure() {
        let path = temp_path("poison");
        let _ = fs::remove_file(&path);
        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        {
            let mut state = store.state.lock().unwrap();
            // A read-only handle makes the next append fail deterministically
            // without touching the on-disk journal.
            state.writer = File::open(&path).unwrap();
        }

        let error = store
            .compare_and_set("audit", None, anchor("audit", 1, 'a'))
            .unwrap_err();
        assert!(error.contains("reopen before retrying"));
        assert!(store.load("audit").unwrap_err().contains("poisoned"));
        assert!(store.integrity_report().unwrap_err().contains("poisoned"));
        drop(store);

        let reopened = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        assert_eq!(reopened.load("audit").unwrap(), None);
        reopened
            .compare_and_set("audit", None, anchor("audit", 1, 'a'))
            .unwrap();
        drop(reopened);
        let _ = fs::remove_file(path);
    }
}

#[cfg(test)]
mod phase_4_25_recovery_audit_anchor_integrity_tests {
    use super::*;

    fn temp_path(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-phase-4-25-{label}-{}-{}.jsonl",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    fn anchor(
        journal_id: &str,
        sequence: u64,
        hash: char,
    ) -> HealthEventJournalRecoveryAuditAnchor {
        HealthEventJournalRecoveryAuditAnchor {
            journal_id: journal_id.to_owned(),
            sequence,
            final_hash: hash.to_string().repeat(64),
        }
    }

    fn append_anchor(
        store: &JsonlHealthEventJournalRecoveryAuditAnchorStore,
        journal_id: &str,
        expected: Option<&HealthEventJournalRecoveryAuditAnchor>,
        next: HealthEventJournalRecoveryAuditAnchor,
    ) {
        store.compare_and_set(journal_id, expected, next).unwrap();
    }

    #[test]
    fn recovery_audit_anchor_hash_chain_survives_reopen_and_verifies() {
        let path = temp_path("roundtrip");
        let _ = fs::remove_file(&path);
        let first = anchor("audit-a", 1, 'a');
        let second = anchor("audit-a", 2, 'b');
        {
            let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
            append_anchor(&store, "audit-a", None, first.clone());
            append_anchor(&store, "audit-a", Some(&first), second.clone());
            append_anchor(&store, "audit-b", None, anchor("audit-b", 1, 'c'));

            let report = store.integrity_report().unwrap();
            assert_eq!(report.total_entries, 3);
            assert_eq!(report.legacy_entries, 0);
            assert_eq!(report.chained_entries, 3);
            assert_eq!(report.checkpoints.len(), 3);
            assert!(report.final_hash.is_some());
        }

        let verified =
            JsonlHealthEventJournalRecoveryAuditAnchorStore::verify_integrity(&path).unwrap();
        assert_eq!(verified.chained_entries, 3);
        assert_eq!(verified.checkpoints[0].sequence, 1);
        assert_eq!(verified.checkpoints[2].sequence, 3);
        let reopened = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        assert_eq!(reopened.load("audit-a").unwrap(), Some(second));
        assert_eq!(reopened.integrity_report().unwrap(), verified);
        drop(reopened);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn recovery_audit_anchor_verifier_detects_payload_tampering() {
        let path = temp_path("tamper");
        let _ = fs::remove_file(&path);
        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        store
            .compare_and_set("audit", None, anchor("audit", 1, 'a'))
            .unwrap();
        drop(store);

        let contents = fs::read_to_string(&path).unwrap();
        let mut value: serde_json::Value = serde_json::from_str(contents.trim()).unwrap();
        value["next"]["final_hash"] = serde_json::Value::String("b".repeat(64));
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&value).unwrap()),
        )
        .unwrap();

        assert!(
            JsonlHealthEventJournalRecoveryAuditAnchorStore::verify_integrity(&path)
                .unwrap_err()
                .contains("hash mismatch")
        );
        assert!(JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).is_err());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn recovery_audit_anchor_verifier_detects_reordered_and_missing_entries() {
        let path = temp_path("reordered");
        let _ = fs::remove_file(&path);

        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        let first = anchor("audit-a", 1, 'a');
        let second = anchor("audit-a", 2, 'b');
        append_anchor(&store, "audit-a", None, first.clone());
        append_anchor(&store, "audit-a", Some(&first), second.clone());
        append_anchor(&store, "audit-a", Some(&second), anchor("audit-a", 3, 'c'));
        drop(store);

        let lines: Vec<_> = fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), 3);

        fs::write(&path, format!("{}\n{}\n", lines[1], lines[0])).unwrap();
        let reordered =
            JsonlHealthEventJournalRecoveryAuditAnchorStore::verify_integrity(&path).unwrap_err();
        assert!(reordered.contains("sequence mismatch"));

        fs::write(&path, format!("{}\n{}\n", lines[0], lines[2])).unwrap();
        let missing =
            JsonlHealthEventJournalRecoveryAuditAnchorStore::verify_integrity(&path).unwrap_err();
        assert!(missing.contains("sequence mismatch"));

        let _ = fs::remove_file(path);
    }

    #[test]
    fn legacy_recovery_audit_anchor_records_remain_readable_and_reported() {
        let path = temp_path("legacy");
        let _ = fs::remove_file(&path);
        let legacy = serde_json::json!({
            "journal_id": "audit",
            "expected": null,
            "next": anchor("audit", 1, 'a')
        });
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&legacy).unwrap()),
        )
        .unwrap();

        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        assert_eq!(store.load("audit").unwrap(), Some(anchor("audit", 1, 'a')));
        let report = store.integrity_report().unwrap();
        assert_eq!(report.legacy_entries, 1);
        assert_eq!(report.chained_entries, 0);
        drop(store);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn legacy_recovery_audit_anchor_record_after_chain_is_rejected() {
        let path = temp_path("legacy-after-chain");
        let _ = fs::remove_file(&path);
        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        store
            .compare_and_set("audit", None, anchor("audit", 1, 'a'))
            .unwrap();
        drop(store);

        let legacy = serde_json::json!({
            "journal_id": "other",
            "expected": null,
            "next": anchor("other", 1, 'b')
        });
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(file, "{}", serde_json::to_string(&legacy).unwrap()).unwrap();
        file.sync_data().unwrap();

        assert!(
            JsonlHealthEventJournalRecoveryAuditAnchorStore::verify_integrity(&path)
                .unwrap_err()
                .contains("legacy")
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn chained_writes_extend_a_legacy_prefix() {
        let path = temp_path("legacy-prefix");
        let _ = fs::remove_file(&path);
        let legacy = serde_json::json!({
            "journal_id": "audit",
            "expected": null,
            "next": anchor("audit", 1, 'a')
        });
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&legacy).unwrap()),
        )
        .unwrap();

        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        let first = anchor("audit", 1, 'a');
        append_anchor(&store, "audit", Some(&first), anchor("audit", 2, 'b'));

        let report = store.integrity_report().unwrap();
        assert_eq!(report.total_entries, 2);
        assert_eq!(report.legacy_entries, 1);
        assert_eq!(report.chained_entries, 1);
        assert_eq!(report.checkpoints.len(), 1);
        assert_eq!(report.checkpoints[0].sequence, 1);
        drop(store);

        let reopened = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        assert_eq!(
            reopened.load("audit").unwrap(),
            Some(anchor("audit", 2, 'b'))
        );
        assert_eq!(reopened.integrity_report().unwrap(), report);
        drop(reopened);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn partial_integrity_metadata_is_rejected_without_repair() {
        let path = temp_path("partial-metadata");
        let _ = fs::remove_file(&path);
        let partial = serde_json::json!({
            "journal_id": "audit",
            "expected": null,
            "next": anchor("audit", 1, 'a'),
            "schema_version": RECOVERY_AUDIT_ANCHOR_JOURNAL_SCHEMA_VERSION,
            "sequence": 1
        });
        let contents = format!("{}\n", serde_json::to_string(&partial).unwrap());
        fs::write(&path, &contents).unwrap();

        assert!(
            JsonlHealthEventJournalRecoveryAuditAnchorStore::verify_integrity(&path)
                .unwrap_err()
                .contains("incomplete")
        );
        assert!(JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), contents);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn recovery_audit_anchor_verifier_detects_broken_predecessor_link() {
        let path = temp_path("predecessor");
        let _ = fs::remove_file(&path);
        let store = JsonlHealthEventJournalRecoveryAuditAnchorStore::open(&path).unwrap();
        let first = anchor("audit", 1, 'a');
        append_anchor(&store, "audit", None, first.clone());
        append_anchor(&store, "audit", Some(&first), anchor("audit", 2, 'b'));
        drop(store);

        let lines: Vec<_> = fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        let mut second_entry: RecoveryAuditAnchorJournalEntry =
            serde_json::from_str(&lines[1]).unwrap();
        second_entry.previous_hash = Some("f".repeat(64));
        second_entry.entry_hash = Some(
            recovery_audit_anchor_entry_hash(
                second_entry.sequence.unwrap(),
                second_entry.previous_hash.as_deref().unwrap(),
                &second_entry.journal_id,
                &second_entry.expected,
                &second_entry.next,
            )
            .unwrap(),
        );
        fs::write(
            &path,
            format!(
                "{}\n{}\n",
                lines[0],
                serde_json::to_string(&second_entry).unwrap()
            ),
        )
        .unwrap();

        assert!(
            JsonlHealthEventJournalRecoveryAuditAnchorStore::verify_integrity(&path)
                .unwrap_err()
                .contains("predecessor mismatch")
        );
        let _ = fs::remove_file(path);
    }
}
