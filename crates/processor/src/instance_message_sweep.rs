//! The sweep of agent instances' message retention (OUT-39).
//!
//! The message fold drops an instance's expired messages, and forgets the
//! ones that have answered expired for 30 days, when the instance records a
//! new message. An instance that stops sending would keep them, text and
//! all, for good. So the fold also notes, per partition, when each
//! instance's retention next has work, and the partition's leader reads the
//! notes that are due and journals one `instance.messages_swept` per
//! instance. The fold runs retention for it by the record's own time, so
//! every replica drops the same messages, and nothing is deleted outside
//! the journal.

use std::collections::BTreeMap;

use engine_core::error::EngineResult;
use engine_core::instance_messages::messages_swept_record;
use engine_core::instance_placement::parse_inbox_run_id;
use engine_core::storage_contract::InstanceSupervisorStore;
use engine_core::traits::Segment;
use tracing::warn;

/// How many due notes one pass reads. The rest wait for the next pass.
pub const SWEEP_NOTES_PER_PASS: usize = 100;

/// Journal a sweep for each instance with retention due at `now_ms`, and
/// return how many were appended. A sweep appended again before the first
/// is applied, by the next pass or a new leader, finds nothing left to do.
pub async fn sweep_once<M: InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    store: &M,
    segment: &dyn Segment,
    now_ms: i64,
) -> EngineResult<usize> {
    let due = store
        .scan_due_instance_message_sweeps(partition_id, now_ms, SWEEP_NOTES_PER_PASS)
        .await?;
    let mut by_inbox: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for (due_at_ms, inbox_run_id) in due {
        by_inbox.entry(inbox_run_id).or_default().push(due_at_ms);
    }
    let mut appended = 0;
    for (inbox_run_id, due_at_ms) in by_inbox {
        let Some(identity) = parse_inbox_run_id(&inbox_run_id) else {
            warn!(
                partition_id,
                inbox_run_id, "message sweep note names no inbox; skipped"
            );
            continue;
        };
        let record = messages_swept_record(
            identity.instance_key().project_id.as_str(),
            &inbox_run_id,
            due_at_ms,
            now_ms,
        );
        segment.append_batch(&[record]).await?;
        appended += 1;
    }
    Ok(appended)
}
