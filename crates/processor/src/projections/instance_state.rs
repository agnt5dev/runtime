//! An agent instance's durable state.
//!
//! A change is one `instance.state_change` on the instance's inbox. This fold
//! decides it as the record is applied, reading only the store and the
//! record, so every replica decides the same and writes the same bytes. Each
//! failure is stored as the change's result with nothing else written. In
//! order:
//!
//! 1. a repeat: a stored result under the change id (or the API edit id)
//!    stands, and nothing is written;
//! 2. the generation: a record for an older generation is refused;
//! 3. the run change limit, for a run's change;
//! 4. the kind, against the changing run's own keyspace only, so another
//!    run's ephemeral value never blocks this run's durable change;
//! 5. the version a change expects;
//! 6. the operation itself;
//! 7. the value and total limits;
//! 8. no change: an equal durable `set`, or a run's `delete` of a missing key;
//! 9. commit: a durable change makes the next state version, its value, a
//!    change-log entry and a key-log entry; an ephemeral one writes only the
//!    run's keyspace.
//!
//! The same instance hook stores a stamped run's starting version and cause
//! when its start is applied, and clears what the run kept when it ends.

use engine_core::error::{EngineError, EngineResult};
use engine_core::instance::{InstanceKey, RunStart};
use engine_core::instance_placement::parse_inbox_run_id;
use engine_core::instance_state::{
    is_durable_run, is_outside_key, outside_refusal, precheck, value_limit_refusal, value_size,
    Actor, ChangeOutcome, ChangeResult, Expect, InstanceStateScan, InstanceStateSlot, KeptRead,
    KeptReadsCount, Label, LogEntry, Reason, Refusal, RunSlot, RunStateMeta, StateChange,
    StateKeyCount, StateMeta, StateOp, StateReads, StoredEdit, StoredValue,
    INSTANCE_STATE_CHANGE_EVENT, INSTANCE_STATE_READS_EVENT, MAX_KEPT_READS_PER_RUN,
    MAX_KEPT_READ_BYTES_PER_RUN, MAX_RUN_STATE_CHANGES, MAX_STATE_KEYS, MAX_STATE_TOTAL_BYTES,
    MAX_STATE_VALUE_BYTES,
};
use engine_core::storage_contract::ProjectionStateReader;
use engine_core::types::Record;
use serde::{de::DeserializeOwned, Serialize};
use tracing::warn;

use crate::projections::StoreOp;

/// No run keeps more than this many entries: 100 changes, their ephemeral
/// values and its kept reads, at most [`MAX_KEPT_READS_PER_RUN`], stay well
/// under it.
const RUN_SCAN_LIMIT: usize = 100_000;

/// The writes for an `instance.state_change` or `instance.state_reads` on an
/// instance's inbox, or `None` for any other record.
pub async fn project_record<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
) -> EngineResult<Option<Vec<StoreOp>>> {
    let is_change = record.event_type == INSTANCE_STATE_CHANGE_EVENT;
    if !is_change && record.event_type != INSTANCE_STATE_READS_EVENT {
        return Ok(None);
    }
    let Some(identity) = parse_inbox_run_id(&record.run_id) else {
        return Ok(None);
    };
    let key = identity.instance_key();
    let result = if is_change {
        match serde_json::from_slice::<StateChange>(&record.data) {
            Ok(change) => apply_change(store, record, &key, identity.generation(), &change).await,
            Err(error) => {
                warn!(run_id = %record.run_id, error = %error, "instance state change unreadable");
                Ok(Vec::new())
            }
        }
    } else {
        match serde_json::from_slice::<StateReads>(&record.data) {
            Ok(reads) => keep_reads(store, &key, &reads.run_id, &reads.reads).await,
            Err(error) => {
                warn!(run_id = %record.run_id, error = %error, "instance state reads unreadable");
                Ok(Vec::new())
            }
        }
    };
    match result {
        Ok(ops) => Ok(Some(ops)),
        // A store without instances keeps no state; the record changes
        // nothing there and must not stall the partition.
        Err(EngineError::InvalidArgument(error)) => {
            warn!(run_id = %record.run_id, error = %error, "instance state not kept");
            Ok(Some(Vec::new()))
        }
        Err(error) => Err(error),
    }
}

fn encode<T: Serialize>(value: &T) -> EngineResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|error| EngineError::Internal(error.to_string()))
}

async fn load<R: ProjectionStateReader + ?Sized, T: DeserializeOwned>(
    store: &R,
    key: &InstanceKey,
    slot: &InstanceStateSlot,
) -> EngineResult<Option<T>> {
    store
        .load_projection_instance_state(key, slot)
        .await?
        .map(|data| {
            serde_json::from_slice(&data)
                .map_err(|error| EngineError::Internal(format!("instance state entry: {error}")))
        })
        .transpose()
}

fn put<T: Serialize>(
    key: &InstanceKey,
    slot: InstanceStateSlot,
    value: &T,
) -> EngineResult<StoreOp> {
    Ok(StoreOp::PutInstanceState {
        key: key.clone(),
        slot,
        data: encode(value)?,
    })
}

/// Keep each read the record carries, once: the first answer stands. A run
/// keeps at most [`MAX_KEPT_READS_PER_RUN`] reads and
/// [`MAX_KEPT_READ_BYTES_PER_RUN`] bytes of answers; a read past either isn't
/// kept, so a later attempt reads it afresh rather than the run's keyspace
/// growing without end.
async fn keep_reads<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    run_id: &str,
    reads: &[KeptRead],
) -> EngineResult<Vec<StoreOp>> {
    let mut ops = Vec::new();
    if reads.is_empty() {
        return Ok(ops);
    }
    let count_slot = InstanceStateSlot::Run(run_id.to_string(), RunSlot::ReadsKept);
    let mut count: KeptReadsCount = load(store, key, &count_slot).await?.unwrap_or_default();
    let mut counted = false;
    let mut seen = std::collections::HashSet::new();
    for read in reads {
        if read.read_id.is_empty() || read.read_id.contains('\0') || !seen.insert(&read.read_id) {
            continue;
        }
        let slot = InstanceStateSlot::Run(run_id.to_string(), RunSlot::Read(read.read_id.clone()));
        if store
            .load_projection_instance_state(key, &slot)
            .await?
            .is_some()
        {
            continue;
        }
        let bytes = read.result.len() as u64;
        if count.reads >= MAX_KEPT_READS_PER_RUN
            || count.bytes.saturating_add(bytes) > MAX_KEPT_READ_BYTES_PER_RUN
        {
            warn!(
                run_id,
                read_id = %read.read_id,
                kept_reads = count.reads,
                kept_bytes = count.bytes,
                "run is past its kept reads limit; the read is not kept"
            );
            continue;
        }
        count.reads += 1;
        count.bytes = count.bytes.saturating_add(bytes);
        counted = true;
        ops.push(StoreOp::PutInstanceState {
            key: key.clone(),
            slot,
            data: read.result.clone(),
        });
    }
    if counted {
        ops.push(put(key, count_slot, &count)?);
    }
    Ok(ops)
}

/// How many durable keys the instance holds. An instance whose state was
/// written before the count existed is counted once from its values, which
/// the total limit keeps to about a megabyte.
async fn key_count<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    meta: &StateMeta,
) -> EngineResult<u64> {
    if let Some(count) = load::<_, StateKeyCount>(store, key, &InstanceStateSlot::KeyCount).await? {
        return Ok(count.keys);
    }
    if meta.state_version == 0 {
        return Ok(0);
    }
    let rows = store
        .scan_projection_instance_state(
            key,
            &InstanceStateScan::Values {
                prefix: String::new(),
                after: None,
            },
            usize::try_from(MAX_STATE_KEYS)
                .unwrap_or(usize::MAX)
                .saturating_add(1),
        )
        .await?;
    Ok(rows.len() as u64)
}

/// Where a change's result is kept: under the run for a run's change, under
/// the edit id for an API edit.
fn result_slot(change: &StateChange) -> InstanceStateSlot {
    match &change.actor {
        Actor::Run { run_id, .. } => {
            InstanceStateSlot::Run(run_id.clone(), RunSlot::Change(change.change_id.clone()))
        }
        Actor::Api { edit_id, .. } => InstanceStateSlot::Edit(edit_id.clone()),
    }
}

fn store_result(
    key: &InstanceKey,
    change: &StateChange,
    result: &ChangeResult,
) -> EngineResult<StoreOp> {
    match &change.actor {
        Actor::Run { .. } => put(key, result_slot(change), result),
        Actor::Api { .. } => put(
            key,
            result_slot(change),
            &StoredEdit {
                content_hash: change.content_hash.clone().unwrap_or_default(),
                result: result.clone(),
            },
        ),
    }
}

/// The value a change targets, and whether it is the run's ephemeral one.
struct Target {
    value: Option<StoredValue>,
    ephemeral: bool,
}

async fn apply_change<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    generation: u64,
    change: &StateChange,
) -> EngineResult<Vec<StoreOp>> {
    let run_id = change.actor.run_id().map(str::to_string);
    let mut ops = match &run_id {
        Some(run_id) => keep_reads(store, key, run_id, &change.reads).await?,
        None => Vec::new(),
    };
    // 1. A repeat stands as first decided.
    if store
        .load_projection_instance_state(key, &result_slot(change))
        .await?
        .is_some()
    {
        return Ok(ops);
    }
    let offset = record.offset.0;
    let meta: StateMeta = load(store, key, &InstanceStateSlot::Meta)
        .await?
        .unwrap_or_default();
    let op_key = change.op.key().unwrap_or_default().to_string();
    let refuse = |ops: &mut Vec<StoreOp>, refusal: Refusal, current: Option<u64>| {
        let mut result = ChangeResult::refused(&op_key, refusal, meta.state_version, offset);
        result.current_version = current;
        ops.push(store_result(key, change, &result)?);
        Ok::<_, EngineError>(())
    };

    // 2. A deleted generation's run can't change the next generation.
    let record_generation = change.generation.min(generation);
    if record_generation < meta.generation {
        refuse(
            &mut ops,
            Refusal::new(
                Reason::Generation,
                "the change is for an instance that was deleted",
            ),
            None,
        )?;
        return Ok(ops);
    }

    // 3. The run change limit.
    let run_meta_slot = run_id
        .as_ref()
        .map(|run_id| InstanceStateSlot::Run(run_id.clone(), RunSlot::Meta));
    let mut run_meta: RunStateMeta = match &run_meta_slot {
        Some(slot) => load(store, key, slot).await?.unwrap_or_default(),
        None => RunStateMeta::default(),
    };
    if run_id.is_some() && run_meta.changes >= MAX_RUN_STATE_CHANGES {
        refuse(
            &mut ops,
            Refusal::new(
                Reason::RunChangeLimit,
                format!(
                    "the run has made {MAX_RUN_STATE_CHANGES} state changes, the run change limit"
                ),
            ),
            None,
        )?;
        return Ok(ops);
    }
    if let Err(refusal) = precheck(change) {
        refuse(&mut ops, refusal, None)?;
        return Ok(ops);
    }

    if let StateOp::ClearEphemeral = change.op {
        let Some(run_id) = &run_id else {
            refuse(
                &mut ops,
                Refusal::new(Reason::KindEphemeral, "an API edit has no ephemeral values"),
                None,
            )?;
            return Ok(ops);
        };
        let rows = store
            .scan_projection_instance_state(
                key,
                &InstanceStateScan::RunEphemeral {
                    run_id: run_id.clone(),
                    prefix: String::new(),
                },
                RUN_SCAN_LIMIT,
            )
            .await?;
        for (slot, _) in rows {
            ops.push(StoreOp::DeleteInstanceState {
                key: key.clone(),
                slot,
            });
        }
        run_meta.changes += 1;
        if let Some(slot) = run_meta_slot {
            ops.push(put(key, slot, &run_meta)?);
        }
        let result = ChangeResult {
            outcome: ChangeOutcome::Applied,
            reason: None,
            message: String::new(),
            key: String::new(),
            value_version: None,
            state_version: meta.state_version,
            current_version: None,
            ephemeral: true,
            offset,
        };
        ops.push(store_result(key, change, &result)?);
        return Ok(ops);
    }

    // 4. The kind, from this run's own keyspace.
    let ephemeral_slot = run_id
        .as_ref()
        .map(|run_id| InstanceStateSlot::Run(run_id.clone(), RunSlot::Ephemeral(op_key.clone())));
    let ephemeral: Option<StoredValue> = match &ephemeral_slot {
        Some(slot) => load(store, key, slot).await?,
        None => None,
    };
    let value_slot = InstanceStateSlot::Value(op_key.clone());
    let durable: Option<StoredValue> = load(store, key, &value_slot).await?;
    let target = match &change.op {
        StateOp::Set {
            ephemeral: true, ..
        } => {
            if durable.is_some() {
                refuse(
                    &mut ops,
                    Refusal::new(
                        Reason::KindDurable,
                        format!(
                            "key {op_key:?} holds a durable value, so it can't take an ephemeral one"
                        ),
                    ),
                    None,
                )?;
                return Ok(ops);
            }
            Target {
                value: ephemeral,
                ephemeral: true,
            }
        }
        StateOp::Set { .. } => {
            if ephemeral.is_some() {
                refuse(
                    &mut ops,
                    Refusal::new(
                        Reason::KindEphemeral,
                        format!(
                            "key {op_key:?} holds this run's ephemeral value, so it can't take a durable one"
                        ),
                    ),
                    None,
                )?;
                return Ok(ops);
            }
            Target {
                value: durable,
                ephemeral: false,
            }
        }
        // Edit, append and delete follow the kind the key already holds.
        _ => match ephemeral {
            Some(value) => Target {
                value: Some(value),
                ephemeral: true,
            },
            None => Target {
                value: durable,
                ephemeral: false,
            },
        },
    };
    // Only the runtime creates keys under `outside/`.
    if target.value.is_none()
        && is_outside_key(&op_key)
        && !matches!(change.op, StateOp::Delete { .. })
    {
        refuse(&mut ops, outside_refusal(&op_key), None)?;
        return Ok(ops);
    }

    // 5. The version.
    let current_version = target.value.as_ref().and_then(|value| value.value_version);
    match change.expect {
        Expect::Any => {}
        // Deleting with "new" names a value that can't exist: it conflicts
        // like any other version for a key with no value.
        Expect::New if matches!(change.op, StateOp::Delete { .. }) => {
            refuse(
                &mut ops,
                Refusal::new(
                    Reason::StaleVersion,
                    format!("key {op_key:?}: a delete must name the value's version, not \"new\""),
                ),
                current_version,
            )?;
            return Ok(ops);
        }
        Expect::New => {
            if target.value.is_some() {
                refuse(
                    &mut ops,
                    Refusal::new(
                        Reason::Exists,
                        format!("key {op_key:?} already has a value"),
                    ),
                    current_version,
                )?;
                return Ok(ops);
            }
        }
        Expect::Version(expected) => {
            if target.value.is_none() || current_version != Some(expected) {
                let message = match current_version {
                    Some(current) => format!(
                        "key {op_key:?} is at version {current}, not the expected {expected}"
                    ),
                    None => format!("key {op_key:?} has no value at version {expected}"),
                };
                refuse(
                    &mut ops,
                    Refusal::new(Reason::StaleVersion, message),
                    current_version,
                )?;
                return Ok(ops);
            }
        }
    }

    // 6. The operation.
    let current = target.value.as_ref().map(|value| &value.value);
    let new_value: Option<serde_json::Value> = match &change.op {
        StateOp::Set { value, .. } => Some(value.clone()),
        StateOp::Delete { .. } => None,
        StateOp::Edit {
            old_text, new_text, ..
        } => {
            let Some(current) = current else {
                refuse(
                    &mut ops,
                    Refusal::new(
                        Reason::NoValue,
                        format!("key {op_key:?} has no value to edit"),
                    ),
                    None,
                )?;
                return Ok(ops);
            };
            let Some(text) = current.as_str() else {
                refuse(&mut ops, not_text(&op_key), None)?;
                return Ok(ops);
            };
            let count = if old_text.is_empty() {
                text.chars().count() + 1
            } else {
                text.matches(old_text.as_str()).count()
            };
            match count {
                1 => Some(serde_json::Value::String(text.replacen(
                    old_text.as_str(),
                    new_text,
                    1,
                ))),
                0 => {
                    refuse(
                        &mut ops,
                        Refusal::new(
                            Reason::TextNotFound,
                            format!("the text to replace was not found in {op_key:?}"),
                        ),
                        None,
                    )?;
                    return Ok(ops);
                }
                count => {
                    refuse(
                        &mut ops,
                        Refusal::new(
                            Reason::TextAmbiguous,
                            format!(
                                "the text to replace occurs {count} times in {op_key:?}; it must occur once"
                            ),
                        ),
                        None,
                    )?;
                    return Ok(ops);
                }
            }
        }
        StateOp::Append { text, .. } => match current {
            None => Some(serde_json::Value::String(text.clone())),
            Some(serde_json::Value::String(current)) => {
                Some(serde_json::Value::String(format!("{current}{text}")))
            }
            Some(_) => {
                refuse(&mut ops, not_text(&op_key), None)?;
                return Ok(ops);
            }
        },
        StateOp::ClearEphemeral => unreachable!("handled above"),
    };

    // 7. The limits.
    let old_size = target.value.as_ref().map(|value| value.size).unwrap_or(0);
    let new_size = new_value.as_ref().map(value_size).unwrap_or(0);
    if new_size > MAX_STATE_VALUE_BYTES {
        refuse(&mut ops, value_limit_refusal(&op_key, new_size), None)?;
        return Ok(ops);
    }
    let total = if target.ephemeral {
        meta.total_bytes
    } else {
        meta.total_bytes.saturating_sub(old_size) + new_size
    };
    if !target.ephemeral && new_size > old_size && total > MAX_STATE_TOTAL_BYTES {
        refuse(
            &mut ops,
            Refusal::new(
                Reason::TotalLimit,
                format!(
                    "the instance's values would be {total} bytes, past the total limit of {MAX_STATE_TOTAL_BYTES} bytes"
                ),
            ),
            None,
        )?;
        return Ok(ops);
    }
    // The key limit, so a listing of every key is never cut short.
    let adds_key = !target.ephemeral && target.value.is_none() && new_value.is_some();
    let removes_key = !target.ephemeral && target.value.is_some() && new_value.is_none();
    let keys = if adds_key || removes_key {
        Some(key_count(store, key, &meta).await?)
    } else {
        None
    };
    if adds_key && keys.is_some_and(|keys| keys >= MAX_STATE_KEYS) {
        refuse(
            &mut ops,
            Refusal::new(
                Reason::TotalLimit,
                format!(
                    "the instance already holds {MAX_STATE_KEYS} keys, the key limit; delete keys or keep related values under one key"
                ),
            ),
            None,
        )?;
        return Ok(ops);
    }

    let model_proposed = change.actor.model_proposed();
    let label = match change.actor {
        // Labels arrive with untrusted content; until then a run's write is
        // unknown, as content written before labels existed is.
        Actor::Run { .. } => Label::Unknown,
        Actor::Api { .. } => Label::Trusted,
    };
    let mut result = ChangeResult {
        outcome: ChangeOutcome::Applied,
        reason: None,
        message: String::new(),
        key: op_key.clone(),
        value_version: None,
        state_version: meta.state_version,
        current_version: None,
        ephemeral: target.ephemeral,
        offset,
    };

    // 8. No change.
    let unchanged = match (&new_value, current) {
        (Some(new), Some(current)) => !target.ephemeral && new == current,
        // A delete of a missing key, which only a run can ask without a
        // version.
        (None, None) => true,
        _ => false,
    };
    if unchanged {
        result.outcome = ChangeOutcome::Unchanged;
        result.value_version = current_version;
        if let Some(slot) = run_meta_slot {
            run_meta.changes += 1;
            ops.push(put(key, slot, &run_meta)?);
        }
        ops.push(store_result(key, change, &result)?);
        return Ok(ops);
    }

    // 9. Commit.
    if target.ephemeral {
        let slot = ephemeral_slot.expect("only a run has ephemeral values");
        match new_value {
            Some(value) => ops.push(put(
                key,
                slot,
                &StoredValue {
                    value,
                    value_version: None,
                    label,
                    size: new_size,
                    named_key: None,
                    model_proposed,
                },
            )?),
            None => ops.push(StoreOp::DeleteInstanceState {
                key: key.clone(),
                slot,
            }),
        }
    } else {
        let version = meta.state_version + 1;
        match new_value {
            Some(value) => {
                ops.push(put(
                    key,
                    value_slot,
                    &StoredValue {
                        value,
                        value_version: Some(version),
                        label,
                        size: new_size,
                        named_key: None,
                        model_proposed,
                    },
                )?);
                result.value_version = Some(version);
            }
            None => ops.push(StoreOp::DeleteInstanceState {
                key: key.clone(),
                slot: value_slot,
            }),
        }
        let cause = match &change.actor {
            Actor::Run { .. } => run_meta.cause_text(),
            Actor::Api { .. } => change.cause.clone(),
        };
        ops.push(put(
            key,
            InstanceStateSlot::Log(version),
            &LogEntry {
                version,
                keys: vec![op_key.clone()],
                actor: change.actor.clone(),
                cause,
                at_ns: record.timestamp_ns,
                model_proposed,
                offset,
            },
        )?);
        ops.push(StoreOp::PutInstanceState {
            key: key.clone(),
            slot: InstanceStateSlot::KeyLog(op_key.clone(), version),
            data: Vec::new(),
        });
        ops.push(put(
            key,
            InstanceStateSlot::Meta,
            &StateMeta {
                generation: meta.generation.max(record_generation),
                state_version: version,
                total_bytes: total,
            },
        )?);
        if let Some(keys) = keys {
            let keys = if adds_key {
                keys + 1
            } else {
                keys.saturating_sub(1)
            };
            ops.push(put(
                key,
                InstanceStateSlot::KeyCount,
                &StateKeyCount { keys },
            )?);
        }
        result.state_version = version;
    }
    if let Some(slot) = run_meta_slot {
        run_meta.changes += 1;
        ops.push(put(key, slot, &run_meta)?);
    }
    ops.push(store_result(key, change, &result)?);
    Ok(ops)
}

fn not_text(key: &str) -> Refusal {
    Refusal::new(
        Reason::NotText,
        format!("the value of {key:?} isn't text, so it can't be edited or appended to"),
    )
}

/// When a run stamped durable starts, keep the instance's state version as
/// its starting version, and the items it took as its changes' cause. Kept
/// once: a later apply of the same start changes nothing.
pub async fn run_started<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    start: &RunStart,
) -> EngineResult<Vec<StoreOp>> {
    if !is_durable_run(&record.metadata) {
        return Ok(Vec::new());
    }
    let slot = InstanceStateSlot::Run(start.run_id.clone(), RunSlot::Meta);
    let existing: Option<RunStateMeta> = match load(store, key, &slot).await {
        Ok(existing) => existing,
        Err(EngineError::InvalidArgument(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    if existing
        .as_ref()
        .is_some_and(|meta| meta.starting_version.is_some())
    {
        return Ok(Vec::new());
    }
    let meta: StateMeta = load(store, key, &InstanceStateSlot::Meta)
        .await?
        .unwrap_or_default();
    let mut run_meta = existing.unwrap_or_default();
    run_meta.starting_version = Some(meta.state_version);
    run_meta.cause = start.item_ids.clone();
    Ok(vec![put(key, slot, &run_meta)?])
}

/// When a run ends for good, its ephemeral values, change count, change
/// results and kept reads go. Its durable changes stay, and so does its
/// starting version, for its details. The run's slots are read as keys only,
/// so a run that kept many large reads isn't loaded whole into one apply.
pub async fn run_ended<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    run_id: &str,
) -> EngineResult<Vec<StoreOp>> {
    let meta_slot = InstanceStateSlot::Run(run_id.to_string(), RunSlot::Meta);
    let meta: Option<RunStateMeta> =
        match store.load_projection_instance_state(key, &meta_slot).await {
            Ok(data) => data.map(|data| serde_json::from_slice(&data).unwrap_or_default()),
            Err(EngineError::InvalidArgument(_)) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
    let rows = match store
        .scan_projection_instance_state(
            key,
            &InstanceStateScan::Run {
                run_id: run_id.to_string(),
            },
            RUN_SCAN_LIMIT,
        )
        .await
    {
        Ok(rows) => rows,
        Err(EngineError::InvalidArgument(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut ops = Vec::new();
    for (slot, _) in rows {
        if let InstanceStateSlot::Run(_, RunSlot::Meta) = &slot {
            if let Some(starting_version) = meta.as_ref().and_then(|meta| meta.starting_version) {
                ops.push(put(
                    key,
                    slot,
                    &RunStateMeta {
                        changes: 0,
                        starting_version: Some(starting_version),
                        cause: Vec::new(),
                    },
                )?);
                continue;
            }
        }
        ops.push(StoreOp::DeleteInstanceState {
            key: key.clone(),
            slot,
        });
    }
    Ok(ops)
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_core::instance_placement::{inbox_run_id, instance_run_id, InstanceIdentity};
    use engine_core::instance_state::{
        api_change_id, api_content_hash, run_change_id, state_change_record, state_reads_record,
        INSTANCE_STATE_DURABLE, META_INSTANCE_STATE,
    };
    use engine_core::types::Offset;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    /// An instance's state in memory, with the scans the fold uses.
    #[derive(Default)]
    struct Memory {
        state: Mutex<BTreeMap<String, (InstanceStateSlot, Vec<u8>)>>,
        offset: Mutex<u64>,
    }

    fn sort_key(slot: &InstanceStateSlot) -> String {
        match slot {
            InstanceStateSlot::Meta => "meta".into(),
            InstanceStateSlot::Value(key) => format!("value\0{key}"),
            InstanceStateSlot::Log(version) => format!("log\0{version:020}"),
            InstanceStateSlot::KeyLog(key, version) => format!("keylog\0{key}\0{version:020}"),
            InstanceStateSlot::Run(run, slot) => match slot {
                RunSlot::Meta => format!("run\0{run}\0m"),
                RunSlot::Ephemeral(key) => format!("run\0{run}\0e{key}"),
                RunSlot::Change(id) => format!("run\0{run}\0c{id}"),
                RunSlot::Read(id) => format!("run\0{run}\0r{id}"),
                RunSlot::ReadsKept => format!("run\0{run}\0n"),
            },
            InstanceStateSlot::Edit(id) => format!("edit\0{id}"),
            InstanceStateSlot::KeyCount => "keycount".into(),
        }
    }

    impl Memory {
        fn apply(&self, ops: &[StoreOp]) {
            let mut state = self.state.lock().unwrap();
            for op in ops {
                match op {
                    StoreOp::PutInstanceState { slot, data, .. } => {
                        state.insert(sort_key(slot), (slot.clone(), data.clone()));
                    }
                    StoreOp::DeleteInstanceState { slot, .. } => {
                        state.remove(&sort_key(slot));
                    }
                    other => panic!("unexpected op {other:?}"),
                }
            }
        }

        fn get<T: DeserializeOwned>(&self, slot: &InstanceStateSlot) -> Option<T> {
            self.state
                .lock()
                .unwrap()
                .get(&sort_key(slot))
                .map(|(_, data)| serde_json::from_slice(data).unwrap())
        }

        fn has(&self, slot: &InstanceStateSlot) -> bool {
            self.state.lock().unwrap().contains_key(&sort_key(slot))
        }

        fn next_offset(&self) -> Offset {
            let mut offset = self.offset.lock().unwrap();
            *offset += 1;
            Offset(*offset)
        }
    }

    #[async_trait::async_trait]
    impl ProjectionStateReader for Memory {
        async fn load_projection_run(&self, _: &str, _: &str) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_activation(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_approval(
            &self,
            _: &str,
            _: &str,
        ) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_signal(&self, _: &str, _: &str) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_timer(&self, _: &str, _: &str) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_job(&self, _: &str, _: &str) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_batch(&self, _: &str, _: &str) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_session(&self, _: &str, _: &str) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_message(&self, _: &str, _: &str) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn load_projection_instance_state(
            &self,
            _: &InstanceKey,
            slot: &InstanceStateSlot,
        ) -> EngineResult<Option<Vec<u8>>> {
            Ok(self
                .state
                .lock()
                .unwrap()
                .get(&sort_key(slot))
                .map(|(_, data)| data.clone()))
        }
        async fn scan_projection_instance_state(
            &self,
            _: &InstanceKey,
            scan: &InstanceStateScan,
            limit: usize,
        ) -> EngineResult<engine_core::instance_state::InstanceStateRows> {
            let state = self.state.lock().unwrap();
            let rows = state.values().filter(|(slot, _)| match (scan, slot) {
                (
                    InstanceStateScan::RunEphemeral { run_id, prefix },
                    InstanceStateSlot::Run(run, RunSlot::Ephemeral(key)),
                ) => run == run_id && key.starts_with(prefix.as_str()),
                (InstanceStateScan::Run { run_id }, InstanceStateSlot::Run(run, _)) => {
                    run == run_id
                }
                (InstanceStateScan::Values { prefix, .. }, InstanceStateSlot::Value(key)) => {
                    key.starts_with(prefix.as_str())
                }
                _ => false,
            });
            // As the store does, a run's scan carries keys only.
            let keys_only = matches!(scan, InstanceStateScan::Run { .. });
            Ok(rows
                .take(limit)
                .map(|(slot, data)| {
                    (
                        slot.clone(),
                        if keys_only { Vec::new() } else { data.clone() },
                    )
                })
                .collect())
        }
    }

    fn identity() -> InstanceIdentity {
        InstanceIdentity::new("p", "production", "support", "u_alex", 1).unwrap()
    }

    fn key() -> InstanceKey {
        identity().instance_key()
    }

    fn inbox() -> String {
        inbox_run_id(&identity(), 0, 1).unwrap()
    }

    fn run(sequence: u64) -> String {
        instance_run_id(&identity(), sequence, 0, 1).unwrap()
    }

    /// A run's change from `step`, made by handler code unless `model`.
    fn by_run(run_id: &str, step: &str, op: StateOp, expect: Expect, model: bool) -> StateChange {
        StateChange {
            change_id: run_change_id(run_id, step),
            op,
            expect,
            actor: Actor::Run {
                run_id: run_id.to_string(),
                step_key: step.to_string(),
                tool_step: model.then(|| "tool:call_1".to_string()),
                model_proposed: model,
            },
            cause: None,
            generation: 1,
            content_hash: None,
            reads: Vec::new(),
        }
    }

    fn by_api(edit_id: &str, op: StateOp, expect: Expect, cause: Option<&str>) -> StateChange {
        StateChange {
            change_id: api_change_id(&key(), edit_id),
            content_hash: Some(api_content_hash(&op, &expect, cause)),
            op,
            expect,
            actor: Actor::Api {
                caller: "user-9".into(),
                edit_id: edit_id.into(),
            },
            cause: cause.map(str::to_string),
            generation: 1,
            reads: Vec::new(),
        }
    }

    fn set(key: &str, value: serde_json::Value) -> StateOp {
        StateOp::Set {
            key: key.into(),
            value,
            ephemeral: false,
        }
    }

    fn set_ephemeral(key: &str, value: serde_json::Value) -> StateOp {
        StateOp::Set {
            key: key.into(),
            value,
            ephemeral: true,
        }
    }

    /// Apply a change as the processor would, and return its stored result.
    async fn apply(memory: &Memory, change: &StateChange) -> ChangeResult {
        let mut record = state_change_record("p", &inbox(), change, 1_000).unwrap();
        record.offset = memory.next_offset();
        let ops = project_record(memory, &record).await.unwrap().unwrap();
        memory.apply(&ops);
        match &change.actor {
            Actor::Run { run_id, .. } => memory
                .get(&InstanceStateSlot::Run(
                    run_id.clone(),
                    RunSlot::Change(change.change_id.clone()),
                ))
                .expect("a run's change keeps its result"),
            Actor::Api { edit_id, .. } => {
                memory
                    .get::<StoredEdit>(&InstanceStateSlot::Edit(edit_id.clone()))
                    .expect("an API edit keeps its result")
                    .result
            }
        }
    }

    /// A record carrying a run's start, stamped durable or not.
    fn start_record(stamped: bool) -> Record {
        let reads = StateReads {
            run_id: run(0),
            reads: Vec::new(),
        };
        let mut record = state_reads_record("p", &inbox(), &reads, 1).unwrap();
        record.event_type = "run.queued".into();
        if stamped {
            record
                .metadata
                .insert(META_INSTANCE_STATE.into(), INSTANCE_STATE_DURABLE.into());
        }
        record
    }

    fn value(memory: &Memory, key: &str) -> Option<StoredValue> {
        memory.get(&InstanceStateSlot::Value(key.to_string()))
    }

    fn state_version(memory: &Memory) -> u64 {
        memory
            .get::<StateMeta>(&InstanceStateSlot::Meta)
            .unwrap_or_default()
            .state_version
    }

    fn log(memory: &Memory, version: u64) -> LogEntry {
        memory.get(&InstanceStateSlot::Log(version)).unwrap()
    }

    #[tokio::test]
    async fn a_new_instance_is_at_version_zero() {
        let memory = Memory::default();
        assert_eq!(state_version(&memory), 0);
        assert!(value(&memory, "notes").is_none());
    }

    #[tokio::test]
    async fn changes_get_the_next_version() {
        let memory = Memory::default();
        let r = run(0);
        let first = apply(
            &memory,
            &by_run(
                &r,
                "a/state:set:notes:h1:0",
                set("notes", "a".into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(first.outcome, ChangeOutcome::Applied);
        assert_eq!((first.value_version, first.state_version), (Some(1), 1));
        let second = apply(
            &memory,
            &by_run(
                &r,
                "a/state:set:orders/1:h2:0",
                set("orders/1", serde_json::json!({"refund": "re_1"})),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!((second.value_version, second.state_version), (Some(2), 2));
        assert_eq!(value(&memory, "notes").unwrap().value_version, Some(1));
        assert_eq!(state_version(&memory), 2);
    }

    #[tokio::test]
    async fn two_keys_from_one_version_both_commit() {
        let memory = Memory::default();
        apply(
            &memory,
            &by_api("e0", set("x", 0.into()), Expect::New, None),
        )
        .await;
        apply(
            &memory,
            &by_api("e1", set("y", 0.into()), Expect::New, None),
        )
        .await;
        // Both read at version 2: x at 1, y at 2.
        let x = apply(
            &memory,
            &by_api("e2", set("x", 1.into()), Expect::Version(1), None),
        )
        .await;
        let y = apply(
            &memory,
            &by_api("e3", set("y", 1.into()), Expect::Version(2), None),
        )
        .await;
        assert_eq!((x.outcome, x.state_version), (ChangeOutcome::Applied, 3));
        assert_eq!((y.outcome, y.state_version), (ChangeOutcome::Applied, 4));
    }

    #[tokio::test]
    async fn same_key_second_conflicts() {
        let memory = Memory::default();
        apply(
            &memory,
            &by_api("e0", set("x", 0.into()), Expect::New, None),
        )
        .await;
        let first = apply(
            &memory,
            &by_api("e1", set("x", 1.into()), Expect::Version(1), None),
        )
        .await;
        let second = apply(
            &memory,
            &by_api("e2", set("x", 2.into()), Expect::Version(1), None),
        )
        .await;
        assert_eq!(first.outcome, ChangeOutcome::Applied);
        assert_eq!(second.outcome, ChangeOutcome::Conflict);
        assert_eq!(second.reason, Some(Reason::StaleVersion));
        assert_eq!(second.current_version, Some(2));
        assert_eq!(value(&memory, "x").unwrap().value, serde_json::json!(1));
    }

    #[tokio::test]
    async fn expect_version_rules() {
        let memory = Memory::default();
        let r = run(0);
        // `new` on an empty key creates it (MEM-40).
        let created = apply(
            &memory,
            &by_run(&r, "s:1", set("k", "a".into()), Expect::New, false),
        )
        .await;
        assert_eq!(created.outcome, ChangeOutcome::Applied);
        // The current version replaces (MEM-39).
        let replaced = apply(
            &memory,
            &by_run(&r, "s:2", set("k", "b".into()), Expect::Version(1), false),
        )
        .await;
        assert_eq!(replaced.outcome, ChangeOutcome::Applied);
        // `new` on a value conflicts (MEM-41).
        let exists = apply(
            &memory,
            &by_run(&r, "s:3", set("k", "c".into()), Expect::New, false),
        )
        .await;
        assert_eq!(
            (exists.outcome, exists.reason),
            (ChangeOutcome::Conflict, Some(Reason::Exists))
        );
        // A stale version conflicts (MEM-42).
        let stale = apply(
            &memory,
            &by_run(&r, "s:4", set("k", "c".into()), Expect::Version(1), false),
        )
        .await;
        assert_eq!(
            (stale.outcome, stale.reason),
            (ChangeOutcome::Conflict, Some(Reason::StaleVersion))
        );
        // No version never conflicts (MEM-289), whatever changed since.
        apply(
            &memory,
            &by_api("e1", set("k", "api".into()), Expect::Version(2), None),
        )
        .await;
        let any = apply(
            &memory,
            &by_run(&r, "s:5", set("k", "run".into()), Expect::Any, false),
        )
        .await;
        assert_eq!(any.outcome, ChangeOutcome::Applied);
        assert_eq!(value(&memory, "k").unwrap().value, serde_json::json!("run"));
    }

    #[tokio::test]
    async fn edit_and_append() {
        let memory = Memory::default();
        let r = run(0);
        let step = |n: u32| format!("s:{n}");
        let edit = |old: &str, new: &str| StateOp::Edit {
            key: "notes".into(),
            old_text: old.into(),
            new_text: new.into(),
        };
        let append = |text: &str| StateOp::Append {
            key: "notes".into(),
            text: text.into(),
        };
        // Edit of no value is refused (MEM-219).
        let none = apply(
            &memory,
            &by_run(&r, &step(0), edit("a", "b"), Expect::Any, false),
        )
        .await;
        assert_eq!(none.reason, Some(Reason::NoValue));
        assert_eq!(state_version(&memory), 0);
        // Append to no value creates it (MEM-48), then adds (MEM-47).
        apply(
            &memory,
            &by_run(&r, &step(1), append("one\n"), Expect::Any, false),
        )
        .await;
        apply(
            &memory,
            &by_run(&r, &step(2), append("two\n"), Expect::Any, false),
        )
        .await;
        assert_eq!(
            value(&memory, "notes").unwrap().value,
            serde_json::json!("one\ntwo\n")
        );
        // One exact occurrence is replaced (MEM-43).
        let one = apply(
            &memory,
            &by_run(&r, &step(3), edit("two", "2"), Expect::Any, false),
        )
        .await;
        assert_eq!(one.outcome, ChangeOutcome::Applied);
        assert_eq!(
            value(&memory, "notes").unwrap().value,
            serde_json::json!("one\n2\n")
        );
        // Not found (MEM-44) and found twice (MEM-45) are refused, unchanged.
        let missing = apply(
            &memory,
            &by_run(&r, &step(4), edit("three", "3"), Expect::Any, false),
        )
        .await;
        assert_eq!(missing.reason, Some(Reason::TextNotFound));
        let twice = apply(
            &memory,
            &by_run(&r, &step(5), edit("\n", ";"), Expect::Any, false),
        )
        .await;
        assert_eq!(twice.reason, Some(Reason::TextAmbiguous));
        assert!(twice.message.contains("2 times"), "{}", twice.message);
        assert_eq!(
            value(&memory, "notes").unwrap().value,
            serde_json::json!("one\n2\n")
        );
        // A stale edit conflicts (MEM-46).
        let stale = apply(
            &memory,
            &by_run(&r, &step(6), edit("one", "1"), Expect::Version(1), false),
        )
        .await;
        assert_eq!(stale.outcome, ChangeOutcome::Conflict);
        // Append succeeds whatever changed since (MEM-49).
        apply(
            &memory,
            &by_api("e1", set("notes", "api\n".into()), Expect::Version(3), None),
        )
        .await;
        let after = apply(
            &memory,
            &by_run(&r, &step(7), append("three\n"), Expect::Any, false),
        )
        .await;
        assert_eq!(after.outcome, ChangeOutcome::Applied);
        assert_eq!(
            value(&memory, "notes").unwrap().value,
            serde_json::json!("api\nthree\n")
        );
        // A value that isn't text is refused (MEM-291).
        apply(
            &memory,
            &by_run(&r, &step(8), set("count", 1.into()), Expect::Any, false),
        )
        .await;
        let not_text = apply(
            &memory,
            &by_run(
                &r,
                &step(9),
                StateOp::Append {
                    key: "count".into(),
                    text: "x".into(),
                },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(not_text.reason, Some(Reason::NotText));
    }

    #[tokio::test]
    async fn the_second_concurrent_edit_of_one_text_is_not_found() {
        let memory = Memory::default();
        let r = run(0);
        apply(
            &memory,
            &by_run(
                &r,
                "s:0",
                set("notes", "todo: ship".into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        let edit = |new: &str| StateOp::Edit {
            key: "notes".into(),
            old_text: "todo: ship".into(),
            new_text: new.into(),
        };
        let first = apply(
            &memory,
            &by_run(&r, "t1/s:edit", edit("done: ship"), Expect::Any, false),
        )
        .await;
        let second = apply(
            &memory,
            &by_run(&r, "t2/s:edit", edit("dropped: ship"), Expect::Any, false),
        )
        .await;
        assert_eq!(first.outcome, ChangeOutcome::Applied);
        assert_eq!(second.reason, Some(Reason::TextNotFound));
    }

    #[tokio::test]
    async fn delete_rules() {
        let memory = Memory::default();
        let r = run(0);
        apply(
            &memory,
            &by_run(&r, "s:0", set("a", 1.into()), Expect::Any, false),
        )
        .await;
        apply(
            &memory,
            &by_run(&r, "s:1", set("b", 1.into()), Expect::Any, false),
        )
        .await;
        // A stale or missing version conflicts (MEM-52).
        let stale = apply(
            &memory,
            &by_run(
                &r,
                "s:2",
                StateOp::Delete { key: "a".into() },
                Expect::Version(2),
                false,
            ),
        )
        .await;
        assert_eq!(stale.outcome, ChangeOutcome::Conflict);
        let missing = apply(
            &memory,
            &by_run(
                &r,
                "s:3",
                StateOp::Delete { key: "zz".into() },
                Expect::Version(1),
                false,
            ),
        )
        .await;
        assert_eq!(missing.outcome, ChangeOutcome::Conflict);
        // Any version for a key with no value conflicts, "new" too (MEM-52).
        let new_missing = apply(
            &memory,
            &by_run(
                &r,
                "s:3b",
                StateOp::Delete { key: "zz".into() },
                Expect::New,
                false,
            ),
        )
        .await;
        assert_eq!(new_missing.outcome, ChangeOutcome::Conflict);
        // A run's delete of a missing key makes no version (MEM-51).
        let quiet = apply(
            &memory,
            &by_run(
                &r,
                "s:4",
                StateOp::Delete { key: "zz".into() },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(quiet.outcome, ChangeOutcome::Unchanged);
        assert_eq!(state_version(&memory), 2);
        // Without a version, or with the current one, it removes (MEM-50).
        let gone = apply(
            &memory,
            &by_run(
                &r,
                "s:5",
                StateOp::Delete { key: "a".into() },
                Expect::Version(1),
                false,
            ),
        )
        .await;
        assert_eq!(gone.outcome, ChangeOutcome::Applied);
        assert!(value(&memory, "a").is_none());
        // A change to Y with a version succeeds after X changed (MEM-53).
        let other = apply(
            &memory,
            &by_run(&r, "s:6", set("b", 2.into()), Expect::Version(2), false),
        )
        .await;
        assert_eq!(other.outcome, ChangeOutcome::Applied);
    }

    #[tokio::test]
    async fn an_equal_set_makes_no_version() {
        let memory = Memory::default();
        let r = run(0);
        apply(
            &memory,
            &by_run(
                &r,
                "s:0",
                set("k", serde_json::json!({"a": 1})),
                Expect::Any,
                false,
            ),
        )
        .await;
        let again = apply(
            &memory,
            &by_run(
                &r,
                "s:1",
                set("k", serde_json::json!({"a": 1})),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(again.outcome, ChangeOutcome::Unchanged);
        assert_eq!(again.value_version, Some(1));
        assert_eq!(state_version(&memory), 1);
    }

    #[tokio::test]
    async fn a_repeated_step_returns_the_first_result() {
        let memory = Memory::default();
        let r = run(0);
        let change = by_run(&r, "s:0", set("k", 1.into()), Expect::Any, false);
        let first = apply(&memory, &change).await;
        apply(
            &memory,
            &by_api("e1", set("k", 2.into()), Expect::Version(1), None),
        )
        .await;
        let again = apply(&memory, &change).await;
        assert_eq!(first, again);
        assert_eq!(state_version(&memory), 2);
        assert_eq!(value(&memory, "k").unwrap().value, serde_json::json!(2));
    }

    #[tokio::test]
    async fn a_repeated_edit_id_returns_the_first_version() {
        let memory = Memory::default();
        let change = by_api("e1", set("k", 1.into()), Expect::New, Some("onboarding"));
        let first = apply(&memory, &change).await;
        let again = apply(&memory, &change).await;
        assert_eq!(first, again);
        assert_eq!(state_version(&memory), 1);
    }

    #[tokio::test]
    async fn a_loop_of_sets_makes_one_version_each_and_history_lists_them() {
        let memory = Memory::default();
        let r = run(0);
        for n in 0..5 {
            apply(
                &memory,
                &by_run(
                    &r,
                    &format!("s:set:counter:h{n}:0"),
                    set("counter", n.into()),
                    Expect::Any,
                    false,
                ),
            )
            .await;
        }
        assert_eq!(state_version(&memory), 5);
        for version in 1..=5 {
            assert_eq!(log(&memory, version).keys, vec!["counter".to_string()]);
            assert!(memory.has(&InstanceStateSlot::KeyLog("counter".into(), version)));
        }
        assert_eq!(
            value(&memory, "counter").unwrap().value,
            serde_json::json!(4)
        );
    }

    #[tokio::test]
    async fn limits() {
        let memory = Memory::default();
        let r = run(0);
        // A value past the value limit, durable or ephemeral (MEM-91, MEM-92).
        let big = serde_json::Value::String("x".repeat(MAX_STATE_VALUE_BYTES as usize));
        let refused = apply(
            &memory,
            &by_run(&r, "s:big", set("big", big.clone()), Expect::Any, false),
        )
        .await;
        assert_eq!(refused.reason, Some(Reason::ValueLimit));
        assert!(refused.message.contains("\"big\"") && refused.message.contains("65536"));
        assert!(value(&memory, "big").is_none());
        // Append past the value limit is refused, the value unchanged.
        let near = serde_json::Value::String("x".repeat(MAX_STATE_VALUE_BYTES as usize - 10));
        apply(
            &memory,
            &by_run(&r, "s:near", set("near", near.clone()), Expect::Any, false),
        )
        .await;
        let grown = apply(
            &memory,
            &by_run(
                &r,
                "s:grow",
                StateOp::Append {
                    key: "near".into(),
                    text: "y".repeat(20),
                },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(grown.reason, Some(Reason::ValueLimit));
        assert_eq!(value(&memory, "near").unwrap().value, near);
        // The total limit (MEM-93).
        let chunk = serde_json::Value::String("x".repeat(60 * 1024));
        let mut refused_total = None;
        for n in 0..20 {
            let result = apply(
                &memory,
                &by_api(
                    &format!("t{n}"),
                    set(&format!("chunk/{n}"), chunk.clone()),
                    Expect::New,
                    None,
                ),
            )
            .await;
            if result.outcome == ChangeOutcome::Refused {
                refused_total = Some(result);
                break;
            }
        }
        let refused_total = refused_total.expect("the total limit refuses");
        assert_eq!(refused_total.reason, Some(Reason::TotalLimit));
        let meta: StateMeta = memory.get(&InstanceStateSlot::Meta).unwrap();
        assert!(meta.total_bytes <= MAX_STATE_TOTAL_BYTES);
    }

    #[tokio::test]
    async fn a_runaway_loop_stops_at_the_change_limit_and_the_next_run_goes_on() {
        let memory = Memory::default();
        let r = run(0);
        for n in 0..MAX_RUN_STATE_CHANGES {
            let result = apply(
                &memory,
                &by_run(
                    &r,
                    &format!("s:{n}"),
                    set_ephemeral("i", n.into()),
                    Expect::Any,
                    false,
                ),
            )
            .await;
            assert_eq!(result.outcome, ChangeOutcome::Applied, "change {n}");
        }
        let limit = apply(
            &memory,
            &by_run(&r, "s:over", set("k", 1.into()), Expect::Any, false),
        )
        .await;
        assert_eq!(limit.reason, Some(Reason::RunChangeLimit));
        assert_eq!(
            limit.reason.and_then(Reason::limit),
            Some("run_change_limit")
        );
        // The next run's first change is accepted (MEM-95).
        let next = apply(
            &memory,
            &by_run(&run(1), "s:0", set("k", 1.into()), Expect::Any, false),
        )
        .await;
        assert_eq!(next.outcome, ChangeOutcome::Applied);
    }

    #[tokio::test]
    async fn ephemeral_values() {
        let memory = Memory::default();
        let r = run(0);
        // It reads back in its run, makes no version (MEM-277, MEM-279).
        let result = apply(
            &memory,
            &by_run(
                &r,
                "s:0",
                set_ephemeral("scratch", "x".into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(
            (result.outcome, result.ephemeral, result.value_version),
            (ChangeOutcome::Applied, true, None)
        );
        assert_eq!(state_version(&memory), 0);
        let stored: StoredValue = memory
            .get(&InstanceStateSlot::Run(
                r.clone(),
                RunSlot::Ephemeral("scratch".into()),
            ))
            .unwrap();
        assert_eq!(stored.value, serde_json::json!("x"));
        // One key, one kind (MEM-281).
        let durable = apply(
            &memory,
            &by_run(&r, "s:1", set("scratch", "y".into()), Expect::Any, false),
        )
        .await;
        assert_eq!(durable.reason, Some(Reason::KindEphemeral));
        apply(
            &memory,
            &by_run(&r, "s:2", set("notes", "n".into()), Expect::Any, false),
        )
        .await;
        let eph = apply(
            &memory,
            &by_run(
                &r,
                "s:3",
                set_ephemeral("notes", "m".into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(eph.reason, Some(Reason::KindDurable));
        // Edit and append follow the key's kind (MEM-296).
        apply(
            &memory,
            &by_run(
                &r,
                "s:4",
                StateOp::Append {
                    key: "scratch".into(),
                    text: "z".into(),
                },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(state_version(&memory), 1);
        // Delete of an ephemeral key frees it (MEM-282).
        let deleted = apply(
            &memory,
            &by_run(
                &r,
                "s:5",
                StateOp::Delete {
                    key: "scratch".into(),
                },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(
            (deleted.outcome, deleted.ephemeral),
            (ChangeOutcome::Applied, true)
        );
        assert_eq!(state_version(&memory), 1);
        let now_durable = apply(
            &memory,
            &by_run(&r, "s:6", set("scratch", "d".into()), Expect::Any, false),
        )
        .await;
        assert_eq!(now_durable.outcome, ChangeOutcome::Applied);
    }

    #[tokio::test]
    async fn ephemeral_follows_value_and_run_limits_not_total() {
        let memory = Memory::default();
        let r = run(0);
        let chunk = serde_json::Value::String("x".repeat(60 * 1024));
        for n in 0..17 {
            apply(
                &memory,
                &by_api(
                    &format!("t{n}"),
                    set(&format!("chunk/{n}"), chunk.clone()),
                    Expect::New,
                    None,
                ),
            )
            .await;
        }
        let total: StateMeta = memory.get(&InstanceStateSlot::Meta).unwrap();
        assert!(total.total_bytes + 60 * 1024 > MAX_STATE_TOTAL_BYTES);
        let eph = apply(
            &memory,
            &by_run(&r, "s:0", set_ephemeral("big", chunk), Expect::Any, false),
        )
        .await;
        assert_eq!(eph.outcome, ChangeOutcome::Applied);
    }

    #[tokio::test]
    async fn clear_removes_only_ephemeral() {
        let memory = Memory::default();
        let r = run(0);
        apply(
            &memory,
            &by_run(&r, "s:0", set("notes", "n".into()), Expect::Any, false),
        )
        .await;
        apply(
            &memory,
            &by_run(&r, "s:1", set_ephemeral("a", 1.into()), Expect::Any, false),
        )
        .await;
        apply(
            &memory,
            &by_run(&r, "s:2", set_ephemeral("b", 1.into()), Expect::Any, false),
        )
        .await;
        let cleared = apply(
            &memory,
            &by_run(&r, "s:3", StateOp::ClearEphemeral, Expect::Any, false),
        )
        .await;
        assert_eq!(cleared.outcome, ChangeOutcome::Applied);
        assert!(!memory.has(&InstanceStateSlot::Run(
            r.clone(),
            RunSlot::Ephemeral("a".into())
        )));
        assert!(!memory.has(&InstanceStateSlot::Run(
            r.clone(),
            RunSlot::Ephemeral("b".into())
        )));
        assert!(value(&memory, "notes").is_some());
        assert_eq!(state_version(&memory), 1);
    }

    #[tokio::test]
    async fn a_waiting_runs_ephemeral_key_survives_another_runs_durable_set() {
        let memory = Memory::default();
        let waiting = run(0);
        let other = run(1);
        apply(
            &memory,
            &by_run(
                &waiting,
                "s:0",
                set_ephemeral("draft", "mine".into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        // Another run's durable set isn't blocked by it (MEM-315).
        let set_by_other = apply(
            &memory,
            &by_run(
                &other,
                "s:0",
                set("draft", "theirs".into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(set_by_other.outcome, ChangeOutcome::Applied);
        let kept: StoredValue = memory
            .get(&InstanceStateSlot::Run(
                waiting.clone(),
                RunSlot::Ephemeral("draft".into()),
            ))
            .unwrap();
        assert_eq!(kept.value, serde_json::json!("mine"));
        // Its own durable change to that key is refused (MEM-281).
        let refused = apply(
            &memory,
            &by_run(
                &waiting,
                "s:1",
                set("draft", "final".into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(refused.reason, Some(Reason::KindEphemeral));
    }

    #[tokio::test]
    async fn no_change_creates_a_key_under_outside_but_an_existing_one_changes() {
        let memory = Memory::default();
        let r = run(0);
        let created = apply(
            &memory,
            &by_run(&r, "s:0", set("outside/x", 1.into()), Expect::Any, false),
        )
        .await;
        assert_eq!(created.reason, Some(Reason::ReservedPrefix));
        let appended = apply(
            &memory,
            &by_run(
                &r,
                "s:1",
                StateOp::Append {
                    key: "outside/x".into(),
                    text: "t".into(),
                },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(appended.reason, Some(Reason::ReservedPrefix));
        // A key there that has a value (written by the runtime in slice 3)
        // follows the usual rules (MEM-213).
        memory.apply(&[put(
            &key(),
            InstanceStateSlot::Value("outside/y".into()),
            &StoredValue {
                value: "u".into(),
                value_version: Some(1),
                label: Label::Untrusted,
                size: 3,
                named_key: Some("notes".into()),
                model_proposed: true,
            },
        )
        .unwrap()]);
        let deleted = apply(
            &memory,
            &by_run(
                &r,
                "s:2",
                StateOp::Delete {
                    key: "outside/y".into(),
                },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(deleted.outcome, ChangeOutcome::Applied);
    }

    #[tokio::test]
    async fn actors_causes_labels_and_the_model_proposed_mark() {
        let memory = Memory::default();
        let r = run(0);
        // The run's start keeps its items as its cause.
        let start = start_record(true);
        let ops = run_started(
            &memory,
            &start,
            &key(),
            &RunStart {
                run_id: r.clone(),
                sequence: 0,
                item_ids: vec!["item-1".into(), "item-2".into()],
                thread_id: None,
            },
        )
        .await
        .unwrap();
        memory.apply(&ops);
        // A tool call's change names its tool step and is model-proposed
        // (MEM-65, MEM-299).
        apply(
            &memory,
            &by_run(
                &r,
                "tool:call_1/state:set:a:h:0",
                set("a", 1.into()),
                Expect::Any,
                true,
            ),
        )
        .await;
        let tool = log(&memory, 1);
        assert_eq!(tool.actor.display(), format!("run:{r}/tool:call_1"));
        assert!(tool.model_proposed);
        assert_eq!(tool.cause.as_deref(), Some("items:item-1,item-2"));
        assert!(value(&memory, "a").unwrap().model_proposed);
        // Handler code names its own step and isn't (MEM-66).
        apply(
            &memory,
            &by_run(
                &r,
                "act/state:set:b:h:0",
                set("b", 1.into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        let code = log(&memory, 2);
        assert_eq!(code.actor.display(), format!("run:{r}/act/state:set:b:h:0"));
        assert!(!code.model_proposed);
        // A run's write is unknown before labels (MEM-109).
        assert_eq!(value(&memory, "b").unwrap().label, Label::Unknown);
        // An API edit names its caller and cause and is trusted (MEM-67,
        // MEM-70, MEM-216), never model-proposed.
        apply(
            &memory,
            &by_api(
                "e1",
                set("c", 1.into()),
                Expect::New,
                Some("set during onboarding"),
            ),
        )
        .await;
        let api = log(&memory, 3);
        assert_eq!(api.actor.display(), "api:user-9");
        assert_eq!(api.cause.as_deref(), Some("set during onboarding"));
        assert_eq!(api.edit_id(), Some("e1"));
        assert!(!api.model_proposed);
        assert_eq!(value(&memory, "c").unwrap().label, Label::Trusted);
    }

    #[tokio::test]
    async fn the_starting_version_is_the_version_at_apply_and_kept() {
        let memory = Memory::default();
        apply(
            &memory,
            &by_api("e1", set("k", 1.into()), Expect::New, None),
        )
        .await;
        apply(
            &memory,
            &by_api("e2", set("k", 2.into()), Expect::Version(1), None),
        )
        .await;
        let r = run(0);
        let start = start_record(true);
        let run_start = RunStart {
            run_id: r.clone(),
            sequence: 0,
            item_ids: vec!["i".into()],
            thread_id: None,
        };
        memory.apply(
            &run_started(&memory, &start, &key(), &run_start)
                .await
                .unwrap(),
        );
        let meta = |memory: &Memory| {
            memory
                .get::<RunStateMeta>(&InstanceStateSlot::Run(r.clone(), RunSlot::Meta))
                .unwrap()
        };
        assert_eq!(meta(&memory).starting_version, Some(2));
        // A later change and a repeated apply leave it.
        apply(
            &memory,
            &by_api("e3", set("k", 3.into()), Expect::Version(2), None),
        )
        .await;
        memory.apply(
            &run_started(&memory, &start, &key(), &run_start)
                .await
                .unwrap(),
        );
        assert_eq!(meta(&memory).starting_version, Some(2));
        // An unstamped run gets none (MEM-3, MEM-8).
        let plain = RunStart {
            run_id: run(1),
            ..run_start.clone()
        };
        assert!(run_started(&memory, &start_record(false), &key(), &plain)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_runs_end_clears_its_keyspace_but_keeps_its_starting_version() {
        let memory = Memory::default();
        let r = run(0);
        let start = start_record(true);
        memory.apply(
            &run_started(
                &memory,
                &start,
                &key(),
                &RunStart {
                    run_id: r.clone(),
                    sequence: 0,
                    item_ids: vec!["i".into()],
                    thread_id: None,
                },
            )
            .await
            .unwrap(),
        );
        let mut with_read = by_run(&r, "s:0", set("notes", "n".into()), Expect::Any, false);
        with_read.reads.push(KeptRead {
            read_id: "a/state:get:notes:0".into(),
            result: b"kept".to_vec(),
        });
        apply(&memory, &with_read).await;
        apply(
            &memory,
            &by_run(
                &r,
                "s:1",
                set_ephemeral("scratch", 1.into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        memory.apply(&run_ended(&memory, &key(), &r).await.unwrap());
        // Gone when the run ends (MEM-278), durable changes stay (MEM-89).
        assert!(!memory.has(&InstanceStateSlot::Run(
            r.clone(),
            RunSlot::Ephemeral("scratch".into())
        )));
        assert!(!memory.has(&InstanceStateSlot::Run(
            r.clone(),
            RunSlot::Read("a/state:get:notes:0".into())
        )));
        assert!(value(&memory, "notes").is_some());
        let meta: RunStateMeta = memory
            .get(&InstanceStateSlot::Run(r.clone(), RunSlot::Meta))
            .unwrap();
        assert_eq!((meta.starting_version, meta.changes), (Some(0), 0));
    }

    #[tokio::test]
    async fn reads_are_kept_once_from_a_change_or_a_batch() {
        let memory = Memory::default();
        let r = run(0);
        let read = |id: &str, result: &[u8]| KeptRead {
            read_id: id.into(),
            result: result.to_vec(),
        };
        let mut change = by_run(&r, "s:0", set("k", 1.into()), Expect::Any, false);
        change.reads = vec![read("a/state:get:k:0", b"first")];
        apply(&memory, &change).await;
        let reads = StateReads {
            run_id: r.clone(),
            reads: vec![
                read("a/state:get:k:0", b"second"),
                read("a/state:keys::0", b"listing"),
            ],
        };
        let mut record = state_reads_record("p", &inbox(), &reads, 1).unwrap();
        record.offset = memory.next_offset();
        memory.apply(&project_record(&memory, &record).await.unwrap().unwrap());
        let kept = |id: &str| {
            memory
                .state
                .lock()
                .unwrap()
                .get(&sort_key(&InstanceStateSlot::Run(
                    r.clone(),
                    RunSlot::Read(id.into()),
                )))
                .map(|(_, data)| data.clone())
        };
        assert_eq!(kept("a/state:get:k:0").as_deref(), Some(&b"first"[..]));
        assert_eq!(kept("a/state:keys::0").as_deref(), Some(&b"listing"[..]));
    }

    #[tokio::test]
    async fn a_change_from_a_deleted_generations_run_is_refused() {
        let memory = Memory::default();
        memory.apply(&[put(
            &key(),
            InstanceStateSlot::Meta,
            &StateMeta {
                generation: 2,
                state_version: 4,
                total_bytes: 0,
            },
        )
        .unwrap()]);
        let r = run(0);
        let result = apply(
            &memory,
            &by_run(&r, "s:0", set("k", 1.into()), Expect::Any, false),
        )
        .await;
        assert_eq!(result.reason, Some(Reason::Generation));
        assert!(value(&memory, "k").is_none());
    }

    #[tokio::test]
    async fn other_records_are_not_the_folds() {
        let memory = Memory::default();
        let mut record = start_record(false);
        record.event_type = "inbox.item".into();
        assert!(project_record(&memory, &record).await.unwrap().is_none());
    }
    // The key limit keeps every listing whole: a new key past it is
    // refused, a change to a key the instance holds still applies, and a
    // delete makes room again.
    #[tokio::test]
    async fn a_new_key_past_the_key_limit_is_refused() {
        let memory = Memory::default();
        let r = run(0);
        for n in 0..MAX_STATE_KEYS {
            let ops = vec![put(
                &key(),
                InstanceStateSlot::Value(format!("seen/{n}")),
                &StoredValue {
                    value: true.into(),
                    value_version: Some(1),
                    label: Label::Unknown,
                    size: 4,
                    named_key: None,
                    model_proposed: false,
                },
            )
            .unwrap()];
            memory.apply(&ops);
        }
        // State written before the count existed: the first change that adds
        // a key counts the instance's values.
        memory.apply(&[put(
            &key(),
            InstanceStateSlot::Meta,
            &StateMeta {
                generation: 1,
                state_version: 1,
                total_bytes: 4 * MAX_STATE_KEYS,
            },
        )
        .unwrap()]);
        let refused = apply(
            &memory,
            &by_run(
                &r,
                "s:new",
                set("seen/new", true.into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(refused.outcome, ChangeOutcome::Refused);
        assert_eq!(refused.reason, Some(Reason::TotalLimit));
        assert!(refused.message.contains("key limit"), "{}", refused.message);
        assert!(value(&memory, "seen/new").is_none());

        let changed = apply(
            &memory,
            &by_run(&r, "s:old", set("seen/0", false.into()), Expect::Any, false),
        )
        .await;
        assert_eq!(changed.outcome, ChangeOutcome::Applied);
        let deleted = apply(
            &memory,
            &by_run(
                &r,
                "s:del",
                StateOp::Delete {
                    key: "seen/1".into(),
                },
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(deleted.outcome, ChangeOutcome::Applied);
        let added = apply(
            &memory,
            &by_run(
                &r,
                "s:new2",
                set("seen/new", true.into()),
                Expect::Any,
                false,
            ),
        )
        .await;
        assert_eq!(added.outcome, ChangeOutcome::Applied);
        assert_eq!(
            memory
                .get::<StateKeyCount>(&InstanceStateSlot::KeyCount)
                .map(|count| count.keys),
            Some(MAX_STATE_KEYS)
        );
    }

    // A run that reads in a loop keeps at most its kept-reads limits; a read
    // past them isn't kept, and one already kept stays as first answered.
    #[tokio::test]
    async fn a_run_keeps_reads_only_up_to_its_limits() {
        let memory = Memory::default();
        let r = run(0);
        let keep = |reads: Vec<KeptRead>| {
            let reads = StateReads {
                run_id: r.clone(),
                reads,
            };
            let mut record = state_reads_record("p", &inbox(), &reads, 1).unwrap();
            record.offset = memory.next_offset();
            record
        };
        let read = |n: u64, len: usize| KeptRead {
            read_id: format!("a/state:get:k:{n}"),
            result: vec![1; len],
        };
        let kept = |n: u64| {
            memory.has(&InstanceStateSlot::Run(
                r.clone(),
                RunSlot::Read(format!("a/state:get:k:{n}")),
            ))
        };
        for batch in 0..(MAX_KEPT_READS_PER_RUN / 100 + 1) {
            let record = keep((0..100).map(|n| read(batch * 100 + n, 8)).collect());
            memory.apply(&project_record(&memory, &record).await.unwrap().unwrap());
        }
        assert!(kept(MAX_KEPT_READS_PER_RUN - 1));
        assert!(!kept(MAX_KEPT_READS_PER_RUN), "past the count limit");

        // The byte limit, on a run of its own.
        let r = run(1);
        let keep = |reads: Vec<KeptRead>| {
            let reads = StateReads {
                run_id: r.clone(),
                reads,
            };
            let mut record = state_reads_record("p", &inbox(), &reads, 1).unwrap();
            record.offset = memory.next_offset();
            record
        };
        let megabyte = 1024 * 1024;
        let per_run = MAX_KEPT_READ_BYTES_PER_RUN / megabyte;
        for n in 0..=per_run {
            let record = keep(vec![read(n, megabyte as usize)]);
            memory.apply(&project_record(&memory, &record).await.unwrap().unwrap());
        }
        let kept = |n: u64| {
            memory.has(&InstanceStateSlot::Run(
                r.clone(),
                RunSlot::Read(format!("a/state:get:k:{n}")),
            ))
        };
        assert!(kept(per_run - 1));
        assert!(!kept(per_run), "past the byte limit");
        // The run's end clears its count with the rest of its keyspace.
        memory.apply(&run_ended(&memory, &key(), &r).await.unwrap());
        assert!(!memory.has(&InstanceStateSlot::Run(r.clone(), RunSlot::ReadsKept)));
        assert!(!kept(0));
    }
}
