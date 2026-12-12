//! A dead letter's retry or discard, decided where the instance is folded.
//!
//! The customer's backend asks through the API, whose gateway appends
//! `instance.dead_letter_retry` or `instance.dead_letter_discard` on the
//! instance's inbox and waits for the decision kept under the call's op id.
//! A retry puts the event back on the waiting list as the same item, and the
//! supervisor places it by when it was first accepted. A discard deletes the
//! entry and the event's content; the record is the discarded outcome.
//!
//! Every replica reads the same store at the same record, so all decide the
//! same, and an op id already decided changes nothing again.

use engine_core::error::EngineResult;
use engine_core::instance::{
    InstanceError, InstanceEvent, InstanceKey, InstanceRecord, StoredInboxItem, MAX_WAITING_ITEMS,
};
use engine_core::instance_dead_letters::{
    DeadLetterEntry, DeadLetterOp, DeadLetterOpOutcome, StoredDeadLetterOp,
    DEAD_LETTER_DISCARD_EVENT, DEAD_LETTER_RETRY_EVENT,
};
use engine_core::instance_placement::parse_inbox_run_id;
use engine_core::storage_contract::ProjectionStateReader;
use engine_core::types::Record;
use tracing::warn;

use super::instances::{instance_ops, InstanceChange};
use super::StoreOp;

/// The instance and the op a retry or discard record names, or `None` for
/// any other record.
pub fn dead_letter_op(
    record: &Record,
) -> Option<Result<(InstanceKey, DeadLetterOp), InstanceError>> {
    if record.event_type != DEAD_LETTER_RETRY_EVENT
        && record.event_type != DEAD_LETTER_DISCARD_EVENT
    {
        return None;
    }
    Some((|| {
        let key = parse_inbox_run_id(&record.run_id)
            .ok_or_else(|| InstanceError::Invalid("record is not under an inbox id".into()))?
            .instance_key();
        let op: DeadLetterOp = serde_json::from_slice(&record.data)
            .map_err(|error| InstanceError::Invalid(error.to_string()))?;
        Ok((key, op))
    })())
}

/// What the store holds that a decision reads.
#[derive(Debug, Default)]
pub struct DeadLetterOpState {
    /// The op id was already decided.
    pub decided: bool,
    pub entry: Option<DeadLetterEntry>,
    /// The entry's event as its stored inbox item keeps it.
    pub stored: Option<StoredInboxItem>,
    /// The instance's record.
    pub instance: Option<Vec<u8>>,
}

/// The writes that decide one retry or discard, given what the store holds.
/// Nothing is written for an op id already decided. Every other op writes
/// its decision, including one that changes nothing.
pub fn decide(
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    op: &DeadLetterOp,
    state: DeadLetterOpState,
) -> Result<Vec<StoreOp>, InstanceError> {
    if state.decided {
        return Ok(Vec::new());
    }
    let retry = record.event_type == DEAD_LETTER_RETRY_EVENT;
    let mut ops = Vec::new();
    let DeadLetterOpState {
        entry,
        stored,
        instance,
        ..
    } = state;
    let outcome = match (entry, retry) {
        (None, _) => DeadLetterOpOutcome::NotFound,
        (Some(entry), false) => {
            ops.push(delete_entry(partition_id, key, &entry));
            ops.push(StoreOp::DeleteInboxItemContent {
                key: key.clone(),
                item_id: entry.event.item_id.clone(),
            });
            DeadLetterOpOutcome::Discarded
        }
        (Some(entry), true) => retried(
            record,
            partition_id,
            key,
            &entry,
            stored,
            instance,
            &mut ops,
        )?,
    };
    ops.push(StoreOp::PutInstanceDeadLetterOp {
        key: key.clone(),
        op_id: op.op_id.clone(),
        data: serde_json::to_vec(&StoredDeadLetterOp {
            event_type: record.event_type.clone(),
            event_id: op.event_id.clone(),
            outcome,
        })
        .map_err(|error| InstanceError::Encoding(error.to_string()))?,
    });
    Ok(ops)
}

/// A retry of a dead letter that exists: its event waits again, unless the
/// inbox holds its waiting limit. An event whose content is gone can't be
/// taken by a run, so it can't be retried either.
fn retried(
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    entry: &DeadLetterEntry,
    stored: Option<StoredInboxItem>,
    instance: Option<Vec<u8>>,
    ops: &mut Vec<StoreOp>,
) -> Result<DeadLetterOpOutcome, InstanceError> {
    let (Some(stored), Some(instance)) = (stored, instance) else {
        return Ok(DeadLetterOpOutcome::NotFound);
    };
    if InstanceRecord::decode(&instance)?.waiting_item_ids.len() >= MAX_WAITING_ITEMS {
        return Ok(DeadLetterOpOutcome::InboxFull);
    }
    let change = InstanceChange {
        key: key.clone(),
        event: InstanceEvent::ItemRetried {
            item_id: entry.event.item_id.clone(),
            conversation_id: stored.item.conversation_id,
        },
    };
    // The fold refuses only a record past its size limit: a full inbox too.
    match instance_ops(record, partition_id, Some(&instance), &change) {
        Ok(fold_ops) => {
            ops.extend(fold_ops);
            ops.push(delete_entry(partition_id, key, entry));
            Ok(DeadLetterOpOutcome::Retried)
        }
        Err(InstanceError::RecordTooLarge { .. }) => Ok(DeadLetterOpOutcome::InboxFull),
        Err(error) => Err(error),
    }
}

fn delete_entry(partition_id: u32, key: &InstanceKey, entry: &DeadLetterEntry) -> StoreOp {
    StoreOp::DeleteInstanceDeadLetter {
        partition_id,
        key: key.clone(),
        event_id: entry.event.event_id.clone(),
        order: entry.order,
        expires_at_ms: entry.expires_at_ms(),
    }
}

/// The hook for a retry or discard record: `None` for any other record. One
/// it can't read, or that the fold refuses, is logged and writes nothing, the
/// same on every replica, so it can never stall the partition; its call
/// answers once its wait runs out.
pub async fn project_record<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
) -> EngineResult<Option<Vec<StoreOp>>> {
    let Some(parsed) = dead_letter_op(record) else {
        return Ok(None);
    };
    let (key, op) = match parsed {
        Ok(parsed) => parsed,
        Err(error) => {
            refused(record, &error);
            return Ok(Some(Vec::new()));
        }
    };
    let mut state = DeadLetterOpState {
        decided: store
            .load_projection_instance_dead_letter_op(&key, &op.op_id)
            .await?
            .is_some(),
        ..DeadLetterOpState::default()
    };
    if !state.decided {
        state.entry = store
            .load_projection_instance_dead_letter(&key, &op.event_id)
            .await?
            .and_then(|bytes| serde_json::from_slice(&bytes).ok());
        if let Some(entry) = &state.entry {
            state.stored = store
                .load_projection_inbox_item(&key, &entry.event.item_id)
                .await?
                .and_then(|bytes| serde_json::from_slice(&bytes).ok());
            state.instance = store.load_projection_instance(&key).await?;
        }
    }
    match decide(record, partition_id, &key, &op, state) {
        Ok(ops) => Ok(Some(ops)),
        Err(error) => {
            refused(record, &error);
            Ok(Some(Vec::new()))
        }
    }
}

fn refused(record: &Record, error: &InstanceError) {
    warn!(
        run_id = %record.run_id,
        event_type = %record.event_type,
        error = %error,
        "dead letter retry or discard refused"
    );
}
