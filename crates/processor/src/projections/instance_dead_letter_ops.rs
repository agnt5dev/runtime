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
//! same, and an op id already decided changes nothing again, unless it was
//! refused for a full inbox, which is decided again.
//!
//! The leader's sweep appends the two records that bound what is kept: a
//! discard marked expired for a dead letter whose retention ended, which
//! also tells the project, and a record that forgets decisions whose window
//! passed. Both are decided against the record's own time, so a repeated or
//! late record changes nothing more.

use engine_core::error::EngineResult;
use engine_core::instance::{
    InstanceError, InstanceEvent, InstanceKey, InstanceRecord, StoredInboxItem, MAX_WAITING_ITEMS,
};
use engine_core::instance_dead_letters::{
    dead_letter_expiry_op_id, DeadLetterEntry, DeadLetterOp, DeadLetterOpOutcome, DiscardReason,
    ExpiredDeadLetterOps, StoredDeadLetterOp, DEAD_LETTER_DISCARD_EVENT,
    DEAD_LETTER_OPS_EXPIRED_EVENT, DEAD_LETTER_OP_RETENTION_MS, DEAD_LETTER_RETRY_EVENT,
    MAX_EXPIRED_PER_SWEEP,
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
    /// What the op id was already decided as, if anything.
    pub decided: Option<StoredDeadLetterOp>,
    pub entry: Option<DeadLetterEntry>,
    /// The entry's event as its stored inbox item keeps it.
    pub stored: Option<StoredInboxItem>,
    /// The instance's record.
    pub instance: Option<Vec<u8>>,
}

/// The record's own time, the clock every replica decides retention by.
fn record_ms(record: &Record) -> i64 {
    (record.timestamp_ns / 1_000_000).max(0)
}

/// The writes that decide one retry or discard, given what the store holds.
/// Nothing is written for an op id already decided for good. Every other op
/// writes its decision, including one that changes nothing, except a retry
/// refused for a full inbox: that passes once the inbox drains, so it is
/// kept nowhere and the same call made again is decided afresh.
pub fn decide(
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    op: &DeadLetterOp,
    state: DeadLetterOpState,
) -> Result<Vec<StoreOp>, InstanceError> {
    if op.reason == Some(DiscardReason::Expired) {
        return Ok(expire(record, partition_id, key, op, state.entry.as_ref()));
    }
    if state
        .decided
        .as_ref()
        .is_some_and(|decided| decided.outcome.is_final())
    {
        return Ok(Vec::new());
    }
    let decided_at_ms = record_ms(record);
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
    if !outcome.is_final() {
        return Ok(ops);
    }
    let decision = StoredDeadLetterOp {
        event_type: record.event_type.clone(),
        event_id: op.event_id.clone(),
        outcome,
        first_decided_at_ms: Some(decided_at_ms),
    };
    ops.push(StoreOp::PutInstanceDeadLetterOp {
        partition_id,
        key: key.clone(),
        op_id: op.op_id.clone(),
        expires_at_ms: decided_at_ms.saturating_add(DEAD_LETTER_OP_RETENTION_MS),
        data: serde_json::to_vec(&decision)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?,
    });
    Ok(ops)
}

/// The sweep's discard of a dead letter whose retention ended: its entry and
/// content go. Only the dead letter the sweep read is discarded, and only
/// once its retention has ended by the record's time, so a dead letter of
/// the same event after a retry, or a sweep's record applied twice, changes
/// nothing. No decision is kept: nobody waits on it, and a kept decision
/// would need sweeping in turn.
fn expire(
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    op: &DeadLetterOp,
    entry: Option<&DeadLetterEntry>,
) -> Vec<StoreOp> {
    match entry {
        Some(entry)
            if entry.expires_at_ms() <= record_ms(record)
                && op.op_id
                    == dead_letter_expiry_op_id(&entry.event.event_id, entry.expires_at_ms()) =>
        {
            vec![
                delete_entry(partition_id, key, entry),
                StoreOp::DeleteInboxItemContent {
                    key: key.clone(),
                    item_id: entry.event.item_id.clone(),
                },
            ]
        }
        _ => Vec::new(),
    }
}

/// The instance and the decisions a forget record names, or `None` for any
/// other record.
pub fn expired_ops(
    record: &Record,
) -> Option<Result<(InstanceKey, ExpiredDeadLetterOps), InstanceError>> {
    if record.event_type != DEAD_LETTER_OPS_EXPIRED_EVENT {
        return None;
    }
    Some((|| {
        let key = parse_inbox_run_id(&record.run_id)
            .ok_or_else(|| InstanceError::Invalid("record is not under an inbox id".into()))?
            .instance_key();
        let ops: ExpiredDeadLetterOps = serde_json::from_slice(&record.data)
            .map_err(|error| InstanceError::Invalid(error.to_string()))?;
        Ok((key, ops))
    })())
}

/// The deletes that forget the kept decisions, given what the store holds
/// under each op id: only a decision whose window has passed by the record's
/// time goes. A decision kept before decisions had a time has no index key
/// and is never named.
pub fn forget(
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    decisions: Vec<(String, Option<StoredDeadLetterOp>)>,
) -> Vec<StoreOp> {
    let now_ms = record_ms(record);
    decisions
        .into_iter()
        .filter_map(|(op_id, decided)| {
            let expires_at_ms = decided?.expires_at_ms()?;
            (expires_at_ms <= now_ms).then(|| StoreOp::DeleteInstanceDeadLetterOp {
                partition_id,
                key: key.clone(),
                op_id,
                expires_at_ms,
            })
        })
        .collect()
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
    if let Some(parsed) = expired_ops(record) {
        return match parsed {
            Ok((key, expired)) => {
                let mut decisions = Vec::new();
                for op_id in expired.op_ids.into_iter().take(MAX_EXPIRED_PER_SWEEP) {
                    let decided = load_decision(store, &key, &op_id).await?;
                    decisions.push((op_id, decided));
                }
                Ok(Some(forget(record, partition_id, &key, decisions)))
            }
            Err(error) => {
                refused(record, &error);
                Ok(Some(Vec::new()))
            }
        };
    }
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
        decided: load_decision(store, &key, &op.op_id).await?,
        ..DeadLetterOpState::default()
    };
    if !state
        .decided
        .as_ref()
        .is_some_and(|decided| decided.outcome.is_final())
    {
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
    // What the project is told of an expired dead letter is read before the
    // decision deletes it.
    let expiring = (op.reason == Some(DiscardReason::Expired))
        .then(|| {
            state
                .entry
                .clone()
                .map(|entry| (entry, state.stored.clone()))
        })
        .flatten();
    match decide(record, partition_id, &key, &op, state) {
        Ok(mut ops) => {
            if let (Some((entry, stored)), false) = (expiring, ops.is_empty()) {
                ops.extend(
                    expired_notice(store, record, partition_id, &key, &entry, stored.as_ref())
                        .await?,
                );
            }
            Ok(Some(ops))
        }
        Err(error) => {
            refused(record, &error);
            Ok(Some(Vec::new()))
        }
    }
}

/// The decision kept under an op id. One that can't be read is treated as
/// none, so the call made again is decided afresh rather than answered
/// from bytes nobody can read.
async fn load_decision<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    op_id: &str,
) -> EngineResult<Option<StoredDeadLetterOp>> {
    Ok(store
        .load_projection_instance_dead_letter_op(key, op_id)
        .await?
        .and_then(|bytes| serde_json::from_slice(&bytes).ok()))
}

/// The match work that delivers `event.dead_letter_expired` to the project's
/// webhook subscriptions selecting it. A project with no event configuration
/// yet has nobody to tell. The event's key is the dead letter's item id and
/// place, so one expiry is one event however often its record is applied.
async fn expired_notice<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    entry: &DeadLetterEntry,
    stored: Option<&StoredInboxItem>,
) -> EngineResult<Vec<StoreOp>> {
    use engine_core::runtime_events::{
        Configuration, Event, MatchIntent, ProjectEventSource, DEAD_LETTER_EXPIRED_EVENT_TYPE,
    };
    use engine_core::runtime_work::{RuntimeWork, WorkKind};
    let Some(identity) = parse_inbox_run_id(&record.run_id) else {
        return Ok(Vec::new());
    };
    let Some(head) = store
        .load_projection_event_configuration(partition_id, &key.project_id)
        .await?
    else {
        return Ok(Vec::new());
    };
    head.validate()?;
    let configuration: Configuration = serde_json::from_value(head.payload)
        .map_err(|error| engine_core::error::EngineError::Storage(error.to_string()))?;
    let (_, offset) = engine_core::partition_offset::decode_offset(record.offset);
    let Some(event) = Event::from_instance_event(
        &configuration,
        key,
        &record.run_id,
        ProjectEventSource {
            event_type: DEAD_LETTER_EXPIRED_EVENT_TYPE.into(),
            event_key: format!("{}:{}", entry.event.item_id, entry.order),
            data: entry.expired_payload(&identity, stored, record_ms(record)),
        },
        partition_id,
        offset,
        record.timestamp_ns,
    ) else {
        return Ok(Vec::new());
    };
    let work = RuntimeWork {
        partition_id,
        project_id: record.project_id.clone(),
        run_id: record.run_id.clone(),
        work_id: event.event_id.clone(),
        kind: WorkKind::EventMatch,
        version: 0,
        due_at_ms: 0,
        lease: None,
        terminal: false,
        payload: serde_json::to_value(MatchIntent {
            event,
            configuration,
        })
        .map_err(|error| engine_core::error::EngineError::Storage(error.to_string()))?,
    };
    Ok(vec![StoreOp::PutRuntimeWork(work)])
}

fn refused(record: &Record, error: &InstanceError) {
    warn!(
        run_id = %record.run_id,
        event_type = %record.event_type,
        error = %error,
        "dead letter retry or discard refused"
    );
}
