//! The recovery fence: what a partition does after it may have lost
//! confirmed `replicated` writes.
//!
//! A `replicated` write is confirmed once it is in memory on 2 of 3 nodes.
//! If both of the nodes that held it lose power within one background sync
//! interval, a confirmed write can be gone, even though the third node never
//! went down. A worker that was told its step completed may then keep running
//! the run past a step the journal no longer holds.
//!
//! A process crash keeps the page cache, so it loses nothing; only a reboot
//! does. A journal is marked when it took unsynced writes after its last
//! clean close and the kernel's boot id has changed since. A write is lost
//! only if every node that held it lost it, and those nodes are a majority,
//! so every majority after the loss contains a marked node. A new leader
//! therefore runs the fence when its own journal or any node that voted for
//! it is marked. Before it accepts any other write it appends, for every
//! unreleased lease in the partition's lease index, the same records a lost
//! lease gets: a failure for every activation the lease left open, then a
//! fenced `run.lease_expired`. The worker's next fenced write is refused, and
//! dispatch reassigns the run, which resumes from the journal that survived.
//!
//! The fence does not consume an attempt: the run lost work through no fault
//! of its own, as in an infrastructure failover.

use std::collections::HashMap;

use bytes::Bytes;

use crate::activation::ActivationState;
use crate::activation_authority::RunLeaseEntry;
use crate::error::{EngineError, EngineResult};
use crate::lease_fence::{LeaseExpiryReason, LeaseFence, LeaseFenceKind, RUN_LEASE_EXPIRED_EVENT};
use crate::types::{Offset, Record};

/// Metadata key on the `run.lease_expired` the fence writes, valued with the
/// epoch of the leader that wrote it. It tells metrics and the projection a
/// fence revocation from a real lease loss, and the projection does not count
/// the attempt. Reserved: ingress strips it from every caller-provided write.
pub const RECOVERY_FENCE_META: &str = "agnt5_recovery_fence";

/// Where the kernel publishes the id of the current boot. Containers see the
/// host's value, so it changes exactly when the machine reboots.
pub const BOOT_ID_PATH: &str = "/proc/sys/kernel/random/boot_id";

/// Leases the fence reads from the lease index, and revokes, per batch.
pub const LEASE_PAGE: usize = 256;

/// The current kernel boot id, or `None` where the kernel does not publish
/// one (not Linux). Without it no journal is ever marked.
pub fn current_boot_id() -> Option<String> {
    let id = std::fs::read_to_string(BOOT_ID_PATH).ok()?;
    let id = id.trim();
    (!id.is_empty()).then(|| id.to_string())
}

/// Whether a journal must be marked on open: it took unsynced writes after
/// its last clean close, and the machine has rebooted since its last open.
///
/// A journal with no recorded boot was last opened by a runtime that synced
/// every write, and one that never took an unsynced write (every write
/// `strict`) has nothing a reboot could lose, so neither is marked.
pub fn must_mark(
    last_boot_id: Option<&str>,
    took_unsynced_writes: bool,
    current_boot_id: &str,
) -> bool {
    took_unsynced_writes && last_boot_id.is_some_and(|last| last != current_boot_id)
}

/// An unreleased lease in a journal's lease index, on a run whose terminal
/// gate is still open.
#[derive(Clone, Debug, PartialEq)]
pub struct UnreleasedLease {
    pub project_id: String,
    pub run_id: String,
    pub lease: RunLeaseEntry,
}

/// Whether `record` is a fence revocation. It must also carry a lease fence,
/// which only the runtime writes, so a client cannot pass a record off as one
/// by copying the key.
pub fn is_fence_record(record: &Record) -> bool {
    record.event_type == RUN_LEASE_EXPIRED_EVENT
        && record.metadata.contains_key(RECOVERY_FENCE_META)
        && crate::lease_fence::is_lease_fenced(record)
}

/// The records that revoke `lease`, in append order: a failure for every
/// activation in `open_activations`, the run's activations the lease left
/// open, then the `run.lease_expired` fenced by the lease itself. This is
/// what a lost lease gets on the normal path, so the run resumes the same
/// way; the fence's key keeps the attempt from counting.
///
/// The revocation is fenced by the lease it releases, so the journal applies
/// the batch only while that lease is still the run's current, unreleased
/// one. The reason is `worker_disconnect`, which every runtime version
/// accepts and which releases the lease without comparing clocks.
pub fn revocation_records(
    lease: &UnreleasedLease,
    open_activations: &[ActivationState],
    leader_epoch: u64,
    now_ms: i64,
) -> EngineResult<Vec<Record>> {
    let timestamp_ns = now_ms.saturating_mul(1_000_000);
    let mut records = crate::activation::lease_loss_failures(open_activations, timestamp_ns)
        .map_err(EngineError::from)?;
    let mut record = Record {
        offset: Offset::ZERO,
        project_id: lease.project_id.clone(),
        run_id: lease.run_id.clone(),
        event_type: RUN_LEASE_EXPIRED_EVENT.to_string(),
        data: Bytes::new(),
        timestamp_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: HashMap::new(),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    };
    LeaseFence {
        kind: LeaseFenceKind::LeaseExpiry,
        lease_id: lease.lease.lease_id.clone(),
        worker_id: lease.lease.worker_id.clone(),
        session_hash: lease.lease.session_hash.clone(),
        attempt: lease.lease.attempt,
        received_at_ms: now_ms,
        expiry_reason: Some(LeaseExpiryReason::WorkerDisconnect),
    }
    .stamp(&mut record);
    // After the stamp, which clears every reserved key before it writes the
    // fence's own.
    record
        .metadata
        .insert(RECOVERY_FENCE_META.to_string(), leader_epoch.to_string());
    records.push(record);
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease_fence::lease_fence;

    fn lease() -> UnreleasedLease {
        UnreleasedLease {
            project_id: "project".to_string(),
            run_id: "run-2".to_string(),
            lease: RunLeaseEntry {
                lease_id: "b".to_string(),
                attempt: 2,
                worker_id: "worker-b".to_string(),
                session_hash: "session".to_string(),
                ..Default::default()
            },
        }
    }

    #[test]
    fn a_journal_is_marked_only_after_unsynced_writes_and_a_reboot() {
        assert!(must_mark(Some("boot-a"), true, "boot-b"));
        // A process crash keeps the page cache.
        assert!(!must_mark(Some("boot-a"), true, "boot-a"));
        // Every write was strict, or a clean close synced them all.
        assert!(!must_mark(Some("boot-a"), false, "boot-b"));
        // Last opened by a runtime that synced every write.
        assert!(!must_mark(None, true, "boot-b"));
    }

    #[test]
    fn a_revocation_is_fenced_by_the_lease_it_releases() {
        let records = revocation_records(&lease(), &[], 7, 1_000).unwrap();
        assert_eq!(records.len(), 1);
        assert!(is_fence_record(&records[0]));
        assert_eq!(
            records[0]
                .metadata
                .get(RECOVERY_FENCE_META)
                .map(String::as_str),
            Some("7")
        );
        let fence = lease_fence(&records[0]).unwrap().unwrap();
        assert_eq!(fence.kind, LeaseFenceKind::LeaseExpiry);
        assert_eq!(fence.lease_id, "b");
        assert_eq!(fence.worker_id, "worker-b");
        assert_eq!(fence.attempt, 2);
        assert_eq!(
            fence.expiry_reason,
            Some(LeaseExpiryReason::WorkerDisconnect)
        );
        assert_eq!(records[0].run_id, "run-2");
    }

    #[test]
    fn a_caller_cannot_forge_a_fence_record() {
        let mut record = revocation_records(&lease(), &[], 7, 1_000)
            .unwrap()
            .remove(0);
        // What a caller's write looks like after ingress: every reserved key
        // goes, this one with the lease fence.
        crate::lease_fence::strip_reserved_fence_metadata(&mut record.metadata);
        assert!(!record.metadata.contains_key(RECOVERY_FENCE_META));
        // And the key without a lease fence is not a fence record.
        record
            .metadata
            .insert(RECOVERY_FENCE_META.to_string(), "7".to_string());
        assert!(!is_fence_record(&record));
    }

    #[test]
    fn a_lease_key_decodes_back_to_its_run() {
        let key = crate::activation_authority::run_lease_key("project", "run-1");
        assert_eq!(
            crate::activation_authority::decode_run_lease_key(&key),
            Some(("project".to_string(), "run-1".to_string()))
        );
        assert_eq!(
            crate::activation_authority::decode_run_lease_key(b"other"),
            None
        );
    }
}
