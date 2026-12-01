//! Shared transactional coordination adapters for multi-coordinator DCO
//! deployments. The file-backed store provides atomic compare-and-set,
//! fencing-friendly versioning, schema migration, retention and backup/restore
//! for local shared-filesystem deployments.

mod alerts;
mod idempotency;
mod lease;
mod policy;
mod store;
mod workflow;

pub use alerts::SharedPolicyGovernanceHealthEventSink;
pub use idempotency::SharedIdempotencyStore;
pub use lease::SharedExecutionLeaseStore;
pub use policy::{SharedPolicyChangeStore, SharedPolicySnapshotStore};
pub use store::{
    CasUpdate, CoordinationError, CoordinationStore, FileCoordinationStore, VersionedValue,
    CURRENT_SCHEMA_VERSION,
};
pub use workflow::SharedWorkflowJournalStore;

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;

    use dco_runtime::{
        ExecutionLeaseStore, IdempotencyReservation, IdempotencyState, IdempotencyStore,
        LeaseAcquireOutcome, WorkflowJournalRecord, WorkflowJournalStore, WorkflowStatus,
    };
    use dco_security::{
        IdentityPolicy, PolicyChangeRecord, PolicyChangeStatus, PolicyChangeStore,
        PolicyGovernanceHealthEvent, PolicyGovernanceHealthEventSink,
        PolicyGovernanceHealthReasonCode, PolicyGovernanceHealthSeverity, PolicySnapshotStore,
        VersionedPolicyRecord,
    };
    use serde_json::json;

    fn temp_root(label: &str) -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        std::env::temp_dir().join(format!(
            "dco-coordination-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn open_store(root: &PathBuf) -> Arc<dyn CoordinationStore> {
        Arc::new(FileCoordinationStore::open(root).unwrap())
    }

    #[test]
    fn multi_instance_compare_and_set_has_one_winner() {
        let root = temp_root("cas");
        let first = open_store(&root);
        let second = open_store(&root);
        let barrier = Arc::new(Barrier::new(3));
        let mut handles = Vec::new();
        for (store, value) in [(first, "first"), (second, "second")] {
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                store.compare_and_set("counter", None, json!(value))
            }));
        }
        barrier.wait();
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(CoordinationError::Conflict(_))))
                .count(),
            1
        );
        let entry = FileCoordinationStore::open(&root)
            .unwrap()
            .get("counter")
            .unwrap()
            .unwrap();
        assert_eq!(entry.version, 1);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn schema_backup_restore_and_retention_work() {
        let root = temp_root("backup");
        let backup = root.with_extension("backup.json");
        let store = FileCoordinationStore::open(&root).unwrap();
        assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
        store
            .compare_and_set("keep", None, json!({ "value": 1 }))
            .unwrap();
        store.backup(&backup).unwrap();

        store
            .compare_and_set("keep", Some(1), json!({ "value": 2 }))
            .unwrap();
        store.restore(&backup).unwrap();
        let restored = store.get("keep").unwrap().unwrap();
        assert_eq!(restored.version, 1);
        assert_eq!(restored.value["value"], 1);

        let future = u128::MAX;
        assert_eq!(store.prune_before("keep", future).unwrap(), 1);
        assert!(store.get("keep").unwrap().is_none());
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_file(backup);
    }

    #[test]
    fn stale_lock_and_orphaned_temp_file_are_recovered_safely() {
        let root = temp_root("recovery");
        std::fs::create_dir_all(&root).unwrap();
        let lock_path = root.join("state.lock");
        std::fs::write(&lock_path, "stale lock").unwrap();
        let lock_file = std::fs::OpenOptions::new()
            .write(true)
            .open(&lock_path)
            .unwrap();
        let old = std::time::SystemTime::now() - Duration::from_secs(120);
        lock_file
            .set_times(std::fs::FileTimes::new().set_modified(old))
            .unwrap();
        drop(lock_file);

        let orphan = root.join(".state.tmp-orphan");
        std::fs::write(&orphan, b"{partial").unwrap();

        let store = FileCoordinationStore::open_with_limits(
            &root,
            Duration::from_secs(1),
            Duration::from_secs(30),
        )
        .unwrap();
        store
            .compare_and_set("recovered", None, json!({ "ok": true }))
            .unwrap();
        assert_eq!(store.get("recovered").unwrap().unwrap().value["ok"], true);
        assert!(!lock_path.exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn shared_leases_enforce_exclusivity_and_increase_fencing() {
        let root = temp_root("leases");
        let first = SharedExecutionLeaseStore::new(open_store(&root));
        let second = SharedExecutionLeaseStore::new(open_store(&root));

        let acquired = first
            .acquire("worker-a", "coordinator-a", 1_000, Duration::from_secs(1))
            .unwrap();
        let LeaseAcquireOutcome::Acquired(first_lease) = acquired else {
            panic!("first coordinator should acquire");
        };
        assert_eq!(first_lease.fencing_token, 1);
        assert!(matches!(
            second
                .acquire("worker-a", "coordinator-b", 1_000, Duration::from_secs(1))
                .unwrap(),
            LeaseAcquireOutcome::Held(_)
        ));

        assert!(first.release(&first_lease).unwrap());
        let acquired = second
            .acquire("worker-a", "coordinator-b", 2_000, Duration::from_secs(1))
            .unwrap();
        let LeaseAcquireOutcome::Acquired(second_lease) = acquired else {
            panic!("second coordinator should acquire after release");
        };
        assert_eq!(second_lease.fencing_token, 2);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn shared_idempotency_reserves_once_and_marks_terminal_state() {
        let root = temp_root("idempotency");
        let first = SharedIdempotencyStore::new(open_store(&root));
        let second = SharedIdempotencyStore::new(open_store(&root));
        assert_eq!(
            first.reserve("key-1", "exec-1", 10).unwrap(),
            IdempotencyReservation::Reserved
        );
        assert!(matches!(
            second.reserve("key-1", "exec-2", 11).unwrap(),
            IdempotencyReservation::AlreadyExists(_)
        ));
        first.mark_succeeded("key-1", "exec-1", 12).unwrap();
        let entry = second.get("key-1").unwrap().unwrap();
        assert_eq!(entry.state, IdempotencyState::Succeeded);
        assert!(second.mark_failed("key-1", "exec-2", 13).is_err());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn shared_policy_snapshot_and_change_stores_reject_stale_writes() {
        let root = temp_root("policy");
        let first = SharedPolicySnapshotStore::new(open_store(&root));
        let second = SharedPolicySnapshotStore::new(open_store(&root));
        let initial = VersionedPolicyRecord {
            version: 1,
            policy: IdentityPolicy::new(Vec::<(String, dco_security::CapabilityGrant)>::new()),
            last_change_id: None,
        };
        let initialized = first.initialize(initial.clone()).unwrap();
        assert_eq!(initialized.version, 1);
        let existing = second.initialize(initial).unwrap();
        assert_eq!(existing.version, 1);

        let next = VersionedPolicyRecord {
            version: 2,
            policy: IdentityPolicy::new(Vec::<(String, dco_security::CapabilityGrant)>::new()),
            last_change_id: Some("change-1".to_owned()),
        };
        first.compare_and_swap(1, next.clone()).unwrap();
        assert!(matches!(
            second.compare_and_swap(1, next),
            Err(dco_security::PolicySnapshotStoreError::RevisionConflict)
        ));

        let change_store = SharedPolicyChangeStore::new(open_store(&root));
        let proposal = PolicyChangeRecord {
            proposal_id: "proposal-1".to_owned(),
            revision: 1,
            submitted_by: "admin-a".to_owned(),
            summary: "increase scope".to_owned(),
            expected_policy_version: 2,
            proposed_policy: IdentityPolicy::new(
                Vec::<(String, dco_security::CapabilityGrant)>::new(),
            ),
            status: PolicyChangeStatus::PendingApproval,
            approvals: Vec::new(),
            rejection_reason: None,
            rejected_by: None,
            published_version: None,
            expires_at_unix_ms: None,
            created_at_unix_ms: 10,
            updated_at_unix_ms: 10,
        };
        change_store.create(proposal.clone()).unwrap();
        assert!(matches!(
            change_store.create(proposal.clone()),
            Err(dco_security::PolicyChangeStoreError::AlreadyExists)
        ));
        let mut next_proposal = proposal.clone();
        next_proposal.revision = 2;
        change_store
            .compare_and_swap("proposal-1", 1, next_proposal)
            .unwrap();
        assert!(matches!(
            change_store.compare_and_swap("proposal-1", 1, proposal),
            Err(dco_security::PolicyChangeStoreError::RevisionConflict)
        ));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn shared_alert_sink_replaces_and_resolves_active_set() {
        let root = temp_root("alerts");
        let first = SharedPolicyGovernanceHealthEventSink::new(open_store(&root));
        let second = SharedPolicyGovernanceHealthEventSink::new(open_store(&root));
        let event = PolicyGovernanceHealthEvent {
            dedupe_key: "stale-publication:proposal-1".to_owned(),
            reason_code: PolicyGovernanceHealthReasonCode::StalePublication,
            severity: PolicyGovernanceHealthSeverity::Warning,
            proposal_id: Some("proposal-1".to_owned()),
            observed_at_unix_ms: 100,
        };
        first
            .synchronize(100, std::slice::from_ref(&event))
            .unwrap();
        assert_eq!(second.active_events().unwrap(), vec![event]);
        second.synchronize(200, &[]).unwrap();
        assert!(first.active_events().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn shared_workflow_journal_enforces_claim_fencing() {
        let root = temp_root("workflow");
        let store = SharedWorkflowJournalStore::new(open_store(&root));
        let workflow = WorkflowJournalRecord::running("task-1", "execution-1", 1);
        store.save_workflow(workflow.clone()).unwrap();
        assert_eq!(
            store.get_workflow("execution-1").unwrap(),
            Some(workflow.clone())
        );

        store
            .claim_workflow(&workflow, workflow.clone(), "coordinator-a", 1)
            .unwrap();
        let claimed = store.get_workflow("execution-1").unwrap().unwrap();
        assert_eq!(claimed.coordinator_id.as_deref(), Some("coordinator-a"));
        assert_eq!(claimed.fencing_token, Some(1));
        assert_eq!(store.list_workflows().unwrap().len(), 1);

        let mut next = claimed.clone();
        next.status = WorkflowStatus::Succeeded;
        assert!(store
            .save_workflow_fenced(next.clone(), "coordinator-b", 1)
            .is_err());
        store
            .save_workflow_fenced(next, "coordinator-a", 1)
            .unwrap();
        let _ = std::fs::remove_dir_all(root);
    }
}
