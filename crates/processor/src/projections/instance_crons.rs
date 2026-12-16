//! Crons on an instance.
//!
//! A key names one cron within its instance. The instance projection keeps a
//! cron index beside the instance record: for each key, the cron's
//! definition, its version, whether it is active, the occurrence pending in
//! the due index, the last one that fired, and the items it delivered that no
//! run has taken yet. Every change to the index commits with the journal
//! record that causes it:
//!
//! - a `cron.set` creates the cron at version 1, or sets it at the next
//!   version, and writes its first occurrence's timer. One whose definition
//!   equals the cron's changes nothing and keeps its version. Its result is
//!   kept under the set's id;
//! - an occurrence's `timer.fired` advances the cron to the next occurrence
//!   the leader worked out, only if the cron is active, at that version, and
//!   names that occurrence as pending. Anything else writes nothing;
//! - the occurrence's `inbox.item` waits only if the cron names that
//!   occurrence as its last fire, and joins the cron's waiting items;
//! - an accepted start that takes a cron's item removes it from the cron's
//!   waiting items;
//! - a set that replaces a cron takes its pending occurrence off the due
//!   index as replaced. Items already delivered stay, with their version;
//! - a `cron.cancel` marks the cron cancelled, takes its pending occurrence
//!   off the due index, and withdraws every item of it still waiting, so a
//!   cancel recorded before a run takes an event always wins. Its result is
//!   kept under the cancel's id.
//!
//! The fold never works out an occurrence: each instant comes from the
//! record, fixed by the writer that appended it. It reads only the projected
//! state and the journal record, so every replica decides the same.

use std::collections::BTreeMap;

use engine_core::error::{EngineError, EngineResult};
use engine_core::instance::{
    InboxItem, InstanceEvent, InstanceKey, InstanceRecord, RunStart, StoredInboxItem,
};
use engine_core::instance_cron::{
    occurrence_of_source, occurrence_timer_id, CronCancel, CronCancelOutcome, CronFire,
    CronFireOutcome, CronHeld, CronOccurrence, CronOccurrenceRef, CronSet, CronSetOutcome,
    CronState, InstanceCronEntry, StoredCronCancel, StoredCronSet, CRON_CANCEL_EVENT,
    CRON_HELD_EVENT, CRON_SET_EVENT, MAX_ACTIVE_CRONS,
};
use engine_core::instance_placement::parse_inbox_run_id;
use engine_core::storage_contract::ProjectionStateReader;
use engine_core::types::Record;
use engine_proto::Timer;
use prost::Message;
use tracing::warn;

use crate::projections::instance_timers::{delete_timer_row, load_timer, FiredItem};
use crate::projections::instances::{instance_ops, InstanceChange};
use crate::projections::StoreOp;

/// The writes for a `cron.set`, a `cron.cancel`, a `cron.held` or an
/// occurrence's `timer.fired` on an instance's inbox, or `None` for any other
/// record.
pub async fn project_record<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
) -> EngineResult<Option<Vec<StoreOp>>> {
    let fire = CronFire::from_record(record);
    if fire.is_none()
        && record.event_type != CRON_SET_EVENT
        && record.event_type != CRON_CANCEL_EVENT
        && record.event_type != CRON_HELD_EVENT
    {
        return Ok(None);
    }
    let Some(identity) = parse_inbox_run_id(&record.run_id) else {
        return Ok(None);
    };
    let key = identity.instance_key();
    let result = match &fire {
        Some(fire) => fired(store, record, &key, fire).await,
        None if record.event_type == CRON_HELD_EVENT => match CronHeld::from_record(record) {
            Some((timer_id, hold)) => held(store, record, &key, timer_id, &hold).await,
            None => {
                warn!(run_id = %record.run_id, "cron hold refused");
                Ok(Vec::new())
            }
        },
        None if record.event_type == CRON_CANCEL_EVENT => {
            match serde_json::from_slice::<CronCancel>(&record.data) {
                Ok(cancel) => self::cancel(store, record, partition_id, &key, &cancel).await,
                Err(error) => {
                    warn!(run_id = %record.run_id, error = %error, "cron cancel refused");
                    Ok(Vec::new())
                }
            }
        }
        None => match serde_json::from_slice::<CronSet>(&record.data) {
            Ok(cron_set) => set(store, record, &key, &cron_set).await,
            Err(error) => {
                warn!(run_id = %record.run_id, error = %error, "cron set refused");
                Ok(Vec::new())
            }
        },
    };
    match result {
        Ok(ops) => Ok(Some(ops)),
        // A store without instances keeps no cron index; nothing fires.
        Err(EngineError::InvalidArgument(error)) => {
            warn!(run_id = %record.run_id, error = %error, "instance cron not kept");
            Ok(Some(Vec::new()))
        }
        Err(error) => Err(error),
    }
}

async fn set<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    cron_set: &CronSet,
) -> EngineResult<Vec<StoreOp>> {
    // A repeated set was decided the first time and changes nothing.
    if store
        .load_projection_instance_cron_set(key, &cron_set.set_id)
        .await?
        .is_some()
    {
        return Ok(Vec::new());
    }
    let mut ops = Vec::new();
    let existing = load_entry(store, key, &cron_set.key).await?;
    let (outcome, entry) = match existing {
        Some(entry)
            if entry.state == CronState::Active && entry.definition == cron_set.definition =>
        {
            (CronSetOutcome::Unchanged, entry)
        }
        existing
            if existing
                .as_ref()
                .is_none_or(|entry| entry.state != CronState::Active)
                && active_crons(store, key).await? >= MAX_ACTIVE_CRONS =>
        {
            // A new cron past the limit changes nothing; a replacement of
            // one of the instance's crons is accepted at the limit.
            ops.push(StoreOp::PutInstanceCronSet {
                key: key.clone(),
                set_id: cron_set.set_id.clone(),
                data: encode(&StoredCronSet {
                    key: cron_set.key.clone(),
                    outcome: CronSetOutcome::LimitReached,
                    cron: None,
                })?,
            });
            return Ok(ops);
        }
        existing => {
            // The replaced version's due occurrence is dropped: the new
            // version applies from its first occurrence after the set.
            // Its row goes rather than staying as replaced: a cron whose
            // definition changes on every run would otherwise leave a row
            // per run.
            if let Some(pending) = existing
                .as_ref()
                .filter(|entry| entry.state == CronState::Active)
                .and_then(|entry| entry.pending.as_ref())
            {
                ops.extend(delete_timer_row(store, &record.project_id, &pending.timer_id).await?);
            }
            let version = existing.as_ref().map_or(1, |entry| entry.version + 1);
            let pending = cron_set
                .next_occurrence_ns
                .map(|instant_ns| CronOccurrenceRef {
                    timer_id: occurrence_timer_id(
                        &record.run_id,
                        &cron_set.key,
                        version,
                        instant_ns,
                    ),
                    instant_ns,
                    held: false,
                });
            let entry = InstanceCronEntry {
                key: cron_set.key.clone(),
                definition: cron_set.definition.clone(),
                version,
                state: CronState::Active,
                set_id: cron_set.set_id.clone(),
                set_at_ns: record.timestamp_ns,
                set_by_run_id: cron_set.set_by_run_id.clone(),
                run_template: cron_set.run_template.clone(),
                pending,
                // Events already delivered keep the version they fired from.
                last_fire: existing.as_ref().and_then(|entry| entry.last_fire.clone()),
                last_fired_at_ns: existing.as_ref().and_then(|entry| entry.last_fired_at_ns),
                through_ns: existing.as_ref().and_then(|entry| entry.through_ns),
                create_instance: cron_set.create_instance,
                waiting_item_ids: existing
                    .map(|entry| entry.waiting_item_ids)
                    .unwrap_or_default(),
            };
            if let Some(pending) = &entry.pending {
                ops.push(occurrence_timer(record, &entry, pending)?);
            }
            ops.push(put_entry(key, &entry)?);
            (CronSetOutcome::Set, entry)
        }
    };
    ops.push(StoreOp::PutInstanceCronSet {
        key: key.clone(),
        set_id: cron_set.set_id.clone(),
        data: encode(&StoredCronSet {
            key: cron_set.key.clone(),
            outcome,
            cron: Some(answered(entry)),
        })?,
    });
    Ok(ops)
}

/// The copy of a cron a set's or cancel's result keeps: what its answer
/// shows. A run may set its crons on every run, and every set keeps a
/// result, so the run template and the waiting events, which no answer
/// shows, aren't copied into each one.
fn answered(mut entry: InstanceCronEntry) -> InstanceCronEntry {
    entry.run_template = BTreeMap::new();
    entry.waiting_item_ids = Vec::new();
    entry
}

async fn cancel<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    cancel: &CronCancel,
) -> EngineResult<Vec<StoreOp>> {
    // A repeated cancel step was decided the first time; it changes nothing,
    // even if the key was set again since.
    if store
        .load_projection_instance_cron_cancel(key, &cancel.cancel_id)
        .await?
        .is_some()
    {
        return Ok(Vec::new());
    }
    let mut ops = Vec::new();
    let (outcome, cron) = match load_entry(store, key, &cancel.key).await? {
        None => (CronCancelOutcome::NotFound, None),
        Some(entry) if entry.state == CronState::Cancelled => {
            (CronCancelOutcome::AlreadyCancelled, Some(entry))
        }
        Some(mut entry) => {
            if let Some(pending) = entry.pending.take() {
                ops.extend(delete_timer_row(store, &record.project_id, &pending.timer_id).await?);
            }
            let waiting = std::mem::take(&mut entry.waiting_item_ids);
            ops.extend(withdraw_items(store, record, partition_id, key, &waiting).await?);
            entry.state = CronState::Cancelled;
            ops.push(put_entry(key, &entry)?);
            (CronCancelOutcome::Cancelled, Some(entry))
        }
    };
    ops.push(StoreOp::PutInstanceCronCancel {
        key: key.clone(),
        cancel_id: cancel.cancel_id.clone(),
        data: encode(&StoredCronCancel {
            key: cancel.key.clone(),
            outcome,
            cron: cron.map(answered),
        })?,
    });
    Ok(ops)
}

/// The writes that withdraw each of a cron's items still waiting: the
/// instance record without them, its obligation, and their stored content.
/// Each withdrawal folds the record the one before it wrote, so the last
/// write of the record has them all out.
async fn withdraw_items<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    item_ids: &[String],
) -> EngineResult<Vec<StoreOp>> {
    let mut ops = Vec::new();
    if item_ids.is_empty() {
        return Ok(ops);
    }
    let mut instance = store.load_projection_instance(key).await?;
    for item_id in item_ids {
        // A run took it already: nothing to withdraw.
        let waits = instance
            .as_deref()
            .and_then(|data| InstanceRecord::decode(data).ok())
            .is_some_and(|instance| instance.waiting_item_ids.contains(item_id));
        if !waits {
            continue;
        }
        let change = InstanceChange {
            key: key.clone(),
            event: InstanceEvent::ItemWithdrawn {
                item_id: item_id.clone(),
                conversation_id: crate::projections::instances::item_thread(store, key, item_id)
                    .await?,
            },
        };
        // A waiting item means the instance exists, so a refusal here is a
        // corrupt record. Failing the apply is safer than recording a cancel
        // whose event still waits.
        let step =
            instance_ops(record, partition_id, instance.as_deref(), &change).map_err(|error| {
                EngineError::Internal(format!("cron item {item_id} not withdrawn: {error}"))
            })?;
        if let Some(StoreOp::PutInstance { data, .. }) = step
            .iter()
            .find(|op| matches!(op, StoreOp::PutInstance { .. }))
        {
            instance = Some(data.clone());
        }
        ops.extend(step);
        ops.extend(occurrence_row_of_item(store, &record.project_id, key, item_id).await?);
        ops.push(StoreOp::DeleteInboxItemContent {
            key: key.clone(),
            item_id: item_id.clone(),
        });
    }
    Ok(ops)
}

/// The write that deletes the occurrence row behind a cron's item, read from
/// the item's stored content, once nothing will read the row again.
async fn occurrence_row_of_item<R: ProjectionStateReader + ?Sized>(
    store: &R,
    project_id: &str,
    key: &InstanceKey,
    item_id: &str,
) -> EngineResult<Vec<StoreOp>> {
    let Some(stored) = store
        .load_projection_inbox_item(key, item_id)
        .await?
        .and_then(|data| serde_json::from_slice::<StoredInboxItem>(&data).ok())
    else {
        return Ok(Vec::new());
    };
    match occurrence_of_source(&stored.item.source_id) {
        Some(timer_id) => delete_timer_row(store, project_id, timer_id).await,
        None => Ok(Vec::new()),
    }
}

async fn fired<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    fire: &CronFire,
) -> EngineResult<Vec<StoreOp>> {
    let timer_id = record
        .metadata
        .get("timer_id")
        .map(String::as_str)
        .unwrap_or_default();
    let Some(mut entry) = load_entry(store, key, &fire.key).await? else {
        return Ok(Vec::new());
    };
    // A fire that lost to a cancel or a replacement, or that repeats one
    // already applied, writes nothing.
    let names_this_occurrence = entry.state == CronState::Active
        && entry.version == fire.version
        && entry
            .pending
            .as_ref()
            .is_some_and(|pending| pending.timer_id == timer_id);
    if !names_this_occurrence {
        // A repeat of a fire whose event still waits keeps the row: the run
        // that takes the event finds its cron through it.
        let item_id = engine_core::instance_placement::inbox_item_id(
            &record.run_id,
            &engine_core::instance_cron::cron_source_id(timer_id),
        );
        if entry.waiting_item_ids.contains(&item_id) {
            return Ok(Vec::new());
        }
        // Otherwise its row goes. A fire that lost to a cancel or a
        // replacement finds the row already deleted, and the timer
        // projection has just written it again as fired, from the record
        // alone, so the row is named from the record, not read from the
        // store.
        return Ok(vec![StoreOp::DeleteInstanceTimer {
            timer_id: timer_id.to_string(),
            run_id: record.run_id.clone(),
            fire_at_ns: 0,
        }]);
    }
    let fired = entry.pending.take();
    if fire.count > 0 {
        entry.through_ns = Some(entry.through_ns.map_or(fire.last_occurrence_ns, |through| {
            through.max(fire.last_occurrence_ns)
        }));
    }
    // A skipped stretch delivered nothing, so it isn't the cron's last fire;
    // its `timer.fired` is the record of it.
    if fire.outcome == CronFireOutcome::Fired {
        // Named by the first occurrence its event stands for, which is past
        // the timer's own instant when a replacement's floor moved it.
        entry.last_fire = fired.map(|occurrence| CronOccurrenceRef {
            held: false,
            instant_ns: fire.first_occurrence_ns,
            ..occurrence
        });
        entry.last_fired_at_ns = Some(record.timestamp_ns);
    }
    // The next occurrence is the leader's, as recorded; one not after this
    // occurrence would fire it again, so the chain stops instead.
    entry.pending = fire
        .next_occurrence_ns
        .filter(|next| *next > fire.instant_ns)
        .map(|instant_ns| CronOccurrenceRef {
            timer_id: occurrence_timer_id(&record.run_id, &entry.key, entry.version, instant_ns),
            instant_ns,
            held: false,
        });
    let mut ops = Vec::new();
    if let Some(pending) = &entry.pending {
        ops.push(occurrence_timer(record, &entry, pending)?);
    }
    ops.push(put_entry(key, &entry)?);
    // An occurrence that delivered nothing has no item to read its row: the
    // row goes now. One that delivered keeps its row until a run takes the
    // item or it is withdrawn.
    if fire.outcome != CronFireOutcome::Fired {
        ops.extend(delete_timer_row(store, &record.project_id, timer_id).await?);
    }
    Ok(ops)
}

/// Mark a cron's pending occurrence held, in its entry and in its timer row,
/// so whichever leader fires it delivers one event for every occurrence
/// since. A hold of an occurrence the cron has moved past writes nothing.
async fn held<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    timer_id: &str,
    hold: &CronHeld,
) -> EngineResult<Vec<StoreOp>> {
    let Some(mut entry) = load_entry(store, key, &hold.key).await? else {
        return Ok(Vec::new());
    };
    if entry.state != CronState::Active || entry.version != hold.version {
        return Ok(Vec::new());
    }
    let Some(pending) = entry
        .pending
        .as_mut()
        .filter(|pending| pending.timer_id == timer_id && !pending.held)
    else {
        return Ok(Vec::new());
    };
    pending.held = true;
    let pending = pending.clone();
    Ok(vec![
        occurrence_timer(record, &entry, &pending)?,
        put_entry(key, &entry)?,
    ])
}

/// How many of an instance's crons are active.
async fn active_crons<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
) -> EngineResult<usize> {
    let mut active = 0;
    for data in store.list_projection_instance_crons(key).await? {
        let entry: InstanceCronEntry = serde_json::from_slice(&data)
            .map_err(|error| EngineError::Internal(format!("decode instance cron: {error}")))?;
        if entry.state == CronState::Active {
            active += 1;
        }
    }
    Ok(active)
}

/// Decide a cron occurrence's `inbox.item` as it is applied: it waits only if
/// its cron names that occurrence as the last one fired. Anything else (a
/// fire that wrote nothing, a cancelled or replaced cron, a row someone
/// rewrote) fails closed.
pub async fn fired_item<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    item: &InboxItem,
) -> EngineResult<FiredItem> {
    let Some(timer_id) = occurrence_of_source(&item.source_id) else {
        return Ok(FiredItem::Withdrawn);
    };
    let Some(occurrence) = load_occurrence(store, &record.project_id, timer_id).await? else {
        return Ok(FiredItem::Withdrawn);
    };
    match load_entry(store, key, &occurrence.key).await? {
        Some(mut entry)
            if entry.state == CronState::Active
                && entry
                    .last_fire
                    .as_ref()
                    .is_some_and(|last| last.timer_id == timer_id) =>
        {
            if !entry.waiting_item_ids.contains(&item.item_id) {
                entry.waiting_item_ids.push(item.item_id.clone());
            }
            Ok(FiredItem::Waits(vec![put_entry(key, &entry)?]))
        }
        // A fire the cron no longer names deleted its row already, so a
        // withdrawn item leaves no row behind.
        _ => Ok(FiredItem::Withdrawn),
    }
}

/// The writes for an accepted start: each cron item the run takes leaves its
/// cron's waiting items.
pub async fn items_taken<R: ProjectionStateReader + ?Sized>(
    store: &R,
    project_id: &str,
    key: &InstanceKey,
    start: &RunStart,
) -> EngineResult<Vec<StoreOp>> {
    // One run can take several items of one cron: each removal builds on
    // the one before, and the last write of the entry has them all.
    let mut changed: BTreeMap<String, InstanceCronEntry> = BTreeMap::new();
    let mut rows = Vec::new();
    for item_id in &start.item_ids {
        let Some(stored) = store
            .load_projection_inbox_item(key, item_id)
            .await?
            .and_then(|data| serde_json::from_slice::<StoredInboxItem>(&data).ok())
        else {
            continue;
        };
        let Some(timer_id) = occurrence_of_source(&stored.item.source_id) else {
            continue;
        };
        let Some(occurrence) = load_occurrence(store, project_id, timer_id).await? else {
            continue;
        };
        let entry = match changed.remove(&occurrence.key) {
            Some(entry) => Some(entry),
            None => load_entry(store, key, &occurrence.key).await?,
        };
        if let Some(mut entry) = entry {
            entry.waiting_item_ids.retain(|waiting| waiting != item_id);
            changed.insert(occurrence.key.clone(), entry);
        }
        // The run has the event now, and nothing reads the row again.
        rows.extend(delete_timer_row(store, project_id, timer_id).await?);
    }
    let mut ops = changed
        .values()
        .map(|entry| put_entry(key, entry))
        .collect::<EngineResult<Vec<_>>>()?;
    ops.extend(rows);
    Ok(ops)
}

/// The occurrence a cron timer row carries.
async fn load_occurrence<R: ProjectionStateReader + ?Sized>(
    store: &R,
    project_id: &str,
    timer_id: &str,
) -> EngineResult<Option<CronOccurrence>> {
    Ok(load_timer(store, project_id, timer_id)
        .await?
        .and_then(|timer| CronOccurrence::from_schedule_payload(&timer.schedule_payload)))
}

/// The timer row and due entry of a cron's pending occurrence, written as the
/// timer projection writes one for a `timer.scheduled`. Its payload copies
/// the cron's definition and version, so the poller fires from the row alone.
fn occurrence_timer(
    record: &Record,
    entry: &InstanceCronEntry,
    pending: &CronOccurrenceRef,
) -> EngineResult<StoreOp> {
    let occurrence = CronOccurrence {
        key: entry.key.clone(),
        version: entry.version,
        definition: entry.definition.clone(),
        run_template: entry.run_template.clone(),
        instant_ns: pending.instant_ns,
        held: pending.held,
        after_ns: entry
            .through_ns
            .filter(|through| *through >= pending.instant_ns),
        create_instance: entry.create_instance,
    };
    let timer = Timer {
        timer_id: pending.timer_id.clone(),
        run_id: record.run_id.clone(),
        project_id: record.project_id.clone(),
        status: "scheduled".to_string(),
        timer_key: occurrence.timer_key(),
        schedule_type: "absolute".to_string(),
        fire_at: Some(prost_types::Timestamp {
            seconds: pending.instant_ns.div_euclid(1_000_000_000),
            nanos: pending.instant_ns.rem_euclid(1_000_000_000) as i32,
        }),
        schedule_payload: occurrence
            .schedule_payload()
            .map_err(|error| EngineError::Internal(error.to_string()))?,
        ..Default::default()
    };
    Ok(StoreOp::PutTimer {
        timer_id: pending.timer_id.clone(),
        run_id: record.run_id.clone(),
        status: "scheduled".to_string(),
        fire_at_ns: pending.instant_ns,
        data: timer.encode_to_vec(),
    })
}

pub(crate) async fn load_entry<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    cron_key: &str,
) -> EngineResult<Option<InstanceCronEntry>> {
    // A corrupt entry must not read as a free key.
    store
        .load_projection_instance_cron(key, cron_key)
        .await?
        .map(|data| {
            serde_json::from_slice(&data).map_err(|error| {
                EngineError::Internal(format!("instance cron {cron_key}: {error}"))
            })
        })
        .transpose()
}

fn put_entry(key: &InstanceKey, entry: &InstanceCronEntry) -> EngineResult<StoreOp> {
    Ok(StoreOp::PutInstanceCron {
        key: key.clone(),
        cron_key: entry.key.clone(),
        data: encode(entry)?,
    })
}

fn encode<T: serde::Serialize>(value: &T) -> EngineResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|error| EngineError::Internal(error.to_string()))
}
