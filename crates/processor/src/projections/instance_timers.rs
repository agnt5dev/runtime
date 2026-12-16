//! Instance timers by key.
//!
//! A key names one timer within its instance, whichever run set it. The
//! instance projection keeps a key index beside the instance record: for each
//! key, the timer it names and where that timer is (pending, fired with its
//! item waiting, taken by a run, or cancelled). Every change to the index
//! commits with the journal record that causes it:
//!
//! - a keyed `timer.scheduled` replaces the key's timer: a pending one leaves
//!   the due index, and a fired one's waiting item is withdrawn;
//! - a fired timer's `inbox.item` marks its key fired. It waits only if the
//!   key still names that timer as pending; any other item of a keyed timer
//!   never waits;
//! - an accepted start that takes the item marks its key taken, which frees it;
//! - an `instance.timer_cancel` cancels the key's timer: a pending one leaves
//!   the due index and a fired one's item is withdrawn, so a cancel recorded
//!   before a run takes the event always wins. Its result is kept under the
//!   cancel's id;
//! - a key the index has never named may name follow-ups set before timers
//!   had keys. A set replaces them and a cancel cancels them, and the key then
//!   names what was found, so the search happens once per key.
//!
//! The fold is deterministic: it reads only the projected state and the
//! journal record, so every replica decides the same.

use engine_core::error::{EngineError, EngineResult};
use engine_core::instance::{is_derived_instance_timer_key, is_instance_timer_id};
use engine_core::instance::{
    FollowupPayload, InboxItem, InstanceEvent, InstanceKey, InstanceTimerCancel,
    InstanceTimerCancelOutcome, InstanceTimerEntry, InstanceTimerState, RunStart,
    ScheduledInstanceTimer, StoredInboxItem, StoredInstanceTimerCancel,
    INSTANCE_TIMER_CANCEL_EVENT, INSTANCE_TIMER_KEY_PREFIX, MAX_PENDING_INSTANCE_TIMERS,
    TIMER_STATUS_REFUSED,
};
use engine_core::instance_placement::parse_inbox_run_id;
use engine_core::storage_contract::ProjectionStateReader;
use engine_core::types::Record;
use engine_proto::Timer;
use prost::Message;
use tracing::warn;

use crate::projections::instances::{instance_ops, InstanceChange};
use crate::projections::StoreOp;

/// The timer projection's status for a timer that a later set of its key
/// replaced. Like "canceled", it is off the due index and never fires.
pub const TIMER_STATUS_REPLACED: &str = "replaced";
/// The timer projection's status for a cancelled timer.
pub const TIMER_STATUS_CANCELED: &str = "canceled";

/// The writes for a keyed `timer.scheduled` or an `instance.timer_cancel` on
/// an instance's inbox, or `None` for any other record.
pub async fn project_record<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
) -> EngineResult<Option<Vec<StoreOp>>> {
    if let Some(ops) = settled_hold(store, record).await? {
        return Ok(Some(ops));
    }
    let scheduled = ScheduledInstanceTimer::from_record(record);
    if scheduled.is_none() && record.event_type != INSTANCE_TIMER_CANCEL_EVENT {
        return Ok(None);
    }
    let Some(identity) = parse_inbox_run_id(&record.run_id) else {
        return Ok(None);
    };
    let key = identity.instance_key();
    let result = match &scheduled {
        Some(scheduled) => set(store, record, partition_id, &key, scheduled).await,
        None => match serde_json::from_slice::<InstanceTimerCancel>(&record.data) {
            Ok(cancel) => self::cancel(store, record, partition_id, &key, &cancel).await,
            Err(error) => {
                warn!(run_id = %record.run_id, error = %error, "instance timer cancel refused");
                Ok(Vec::new())
            }
        },
    };
    let ops = match result {
        Ok(ops) => ops,
        // A store without instances keeps no key index; the timer still
        // stands in the timer projection, as a follow-up does.
        Err(EngineError::InvalidArgument(error)) => {
            warn!(run_id = %record.run_id, error = %error, "instance timer key not kept");
            Vec::new()
        }
        Err(error) => return Err(error),
    };
    Ok(Some(ops))
}

/// The writes for an ingress hold's `timer.fired` or `timer.expired`: its row
/// goes, or `None` for any other record. The row carries the whole held
/// event, and a full inbox gets one per delivery, so keeping fired and
/// expired ones would grow without end. Nothing reads one again: a fired
/// hold's item went in with the fire, and the journal keeps the hold's slot.
async fn settled_hold<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
) -> EngineResult<Option<Vec<StoreOp>>> {
    if !matches!(record.event_type.as_str(), "timer.fired" | "timer.expired") {
        return Ok(None);
    }
    let Some(timer_id) = record
        .metadata
        .get("timer_id")
        .filter(|timer_id| timer_id.starts_with(HOLD_TIMER_ID_PREFIX))
    else {
        return Ok(None);
    };
    let Some(identity) = parse_inbox_run_id(&record.run_id) else {
        return Ok(None);
    };
    // Only a store that keeps instances keeps holds, and only it may be
    // asked to delete an instance's timer row.
    match store
        .load_projection_instance(&identity.instance_key())
        .await
    {
        Ok(_) => {}
        Err(EngineError::InvalidArgument(_)) => return Ok(Some(Vec::new())),
        Err(error) => return Err(error),
    }
    delete_timer_row(store, &record.project_id, timer_id)
        .await
        .map(Some)
}

/// The id every ingress hold's timer starts with.
const HOLD_TIMER_ID_PREFIX: &str = "hold-";

async fn set<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    scheduled: &ScheduledInstanceTimer,
) -> EngineResult<Vec<StoreOp>> {
    let mut ops = Vec::new();
    let existing = load_entry(store, key, &scheduled.key).await?;
    // The pending limit: a set that would add a pending timer is refused when
    // the instance already has the limit pending. Only its own row changes,
    // to `refused`, so the key, the timer it names and a fired timer's
    // waiting event stay as they were. Replacing a pending timer doesn't
    // change the count, so it is accepted at the limit.
    let adds_pending = existing.as_ref().is_none_or(|entry| {
        entry.timer_id != scheduled.timer_id && entry.state != InstanceTimerState::Pending
    });
    if adds_pending {
        let (pending, index_ops) = pending_timers(store, key).await?;
        ops.extend(index_ops);
        if pending >= MAX_PENDING_INSTANCE_TIMERS {
            ops.extend(refuse(record));
            return Ok(ops);
        }
    }
    match existing {
        // The same timer applied again: the index already names it.
        Some(entry) if entry.timer_id == scheduled.timer_id => return Ok(ops),
        Some(entry) if entry.state == InstanceTimerState::Pending => {
            ops.extend(
                settle_timer(
                    store,
                    &record.project_id,
                    &entry.timer_id,
                    TIMER_STATUS_REPLACED,
                )
                .await?,
            );
        }
        Some(entry) if entry.state == InstanceTimerState::Fired => {
            // The old event must never reach a run once the new timer is
            // set, so its item leaves the inbox in this same write.
            if let Some(item_id) = &entry.item_id {
                ops.extend(withdraw_item(store, record, partition_id, key, item_id).await?);
            }
        }
        // Taken or cancelled: the key is free.
        Some(_) => {}
        // A follow-up set before timers had keys may hold the key: the new
        // timer replaces it as it would a keyed one.
        None => {
            let legacy = legacy_followups(store, record, key, &scheduled.key).await?;
            for timer in &legacy.pending {
                ops.extend(
                    settle_timer(
                        store,
                        &record.project_id,
                        &timer.timer_id,
                        TIMER_STATUS_REPLACED,
                    )
                    .await?,
                );
            }
            for (_, item_id) in &legacy.waiting {
                ops.extend(withdraw_item(store, record, partition_id, key, item_id).await?);
            }
        }
    }
    ops.push(put_entry(
        key,
        &scheduled.key,
        &InstanceTimerEntry {
            timer_id: scheduled.timer_id.clone(),
            state: InstanceTimerState::Pending,
            due_at_ns: scheduled.due_at_ns,
            thread_id: scheduled.thread_id.clone(),
            set_at_ns: scheduled.set_at_ns,
            set_by_run_id: scheduled.set_by_run_id.clone(),
            item_id: None,
            taken_by_run_id: None,
        },
    )?);
    Ok(ops)
}

/// How many timers an instance has pending, held ones included, counted up
/// to the limit, and the writes that complete its pending index if it isn't
/// yet. Follow-ups set before timers had keys aren't in the index and don't
/// count.
///
/// The count runs inside the partition's serial apply, and an instance keeps
/// every key it ever set, a new one for each unkeyed set. So it counts the
/// pending index, which holds only pending keys, and stops at the limit.
async fn pending_timers<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
) -> EngineResult<(usize, Vec<StoreOp>)> {
    if let Some(pending) = store
        .count_projection_instance_pending_timers(key, MAX_PENDING_INSTANCE_TIMERS)
        .await?
    {
        return Ok((pending, Vec::new()));
    }
    // Keys pending since before the index existed aren't in it: read the
    // whole key index this once, put each pending key in the pending index,
    // and mark it complete in the same write, as every replica does at the
    // same record.
    let mut pending = 0;
    let mut ops = Vec::new();
    for (timer_key, data) in store.list_projection_instance_timer_keys(key).await? {
        // A corrupt entry counts as pending: the limit must hold even then.
        let state = serde_json::from_slice::<InstanceTimerEntry>(&data)
            .map(|entry| entry.state)
            .unwrap_or(InstanceTimerState::Pending);
        if state == InstanceTimerState::Pending {
            pending += 1;
            ops.push(StoreOp::PutInstanceTimerKey {
                key: key.clone(),
                timer_key,
                data,
                pending: true,
            });
        }
    }
    ops.push(StoreOp::PutInstanceTimerPendingIndexed { key: key.clone() });
    Ok((pending, ops))
}

/// The refused set's own timer row, `refused`, built from its record. It is
/// dispatched after the timer projection's `scheduled` row for the same
/// record, in the same batch, so it takes the timer off the due index before
/// the poller can see it.
fn refuse(record: &Record) -> Vec<StoreOp> {
    crate::projections::timers::project(record, None)
        .into_iter()
        .filter_map(|op| match op {
            StoreOp::PutTimer {
                timer_id,
                run_id,
                fire_at_ns,
                data,
                ..
            } => {
                let mut timer = Timer::decode(data.as_slice()).ok()?;
                timer.status = TIMER_STATUS_REFUSED.to_string();
                Some(StoreOp::PutTimer {
                    timer_id,
                    run_id,
                    status: TIMER_STATUS_REFUSED.to_string(),
                    fire_at_ns,
                    data: timer.encode_to_vec(),
                })
            }
            _ => None,
        })
        .collect()
}

async fn cancel<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    cancel: &InstanceTimerCancel,
) -> EngineResult<Vec<StoreOp>> {
    // A repeated cancel step was decided the first time; it changes nothing,
    // even if the key was set again since.
    if store
        .load_projection_instance_timer_cancel(key, &cancel.cancel_id)
        .await?
        .is_some()
    {
        return Ok(Vec::new());
    }
    let mut ops = Vec::new();
    let (outcome, timer) = match load_entry(store, key, &cancel.key).await? {
        Some(mut entry) => {
            let outcome = match entry.state {
                InstanceTimerState::Pending => {
                    ops.extend(
                        settle_timer(
                            store,
                            &record.project_id,
                            &entry.timer_id,
                            TIMER_STATUS_CANCELED,
                        )
                        .await?,
                    );
                    InstanceTimerCancelOutcome::CancelledPending
                }
                InstanceTimerState::Fired => {
                    if let Some(item_id) = &entry.item_id {
                        ops.extend(withdraw_item(store, record, partition_id, key, item_id).await?);
                    }
                    InstanceTimerCancelOutcome::CancelledFired
                }
                InstanceTimerState::Taken => InstanceTimerCancelOutcome::AlreadyTaken,
                InstanceTimerState::Cancelled => InstanceTimerCancelOutcome::AlreadyCancelled,
            };
            if matches!(
                outcome,
                InstanceTimerCancelOutcome::CancelledPending
                    | InstanceTimerCancelOutcome::CancelledFired
            ) {
                entry.state = InstanceTimerState::Cancelled;
                ops.push(put_entry(key, &cancel.key, &entry)?);
            }
            (outcome, Some(entry))
        }
        None => {
            let (legacy_ops, outcome, timer) =
                cancel_legacy_followups(store, record, partition_id, key, &cancel.key).await?;
            ops.extend(legacy_ops);
            // The key now names what the cancel found, so a later cancel of
            // it answers already cancelled without searching again.
            if let Some(entry) = &timer {
                ops.push(put_entry(key, &cancel.key, entry)?);
            }
            (outcome, timer)
        }
    };
    ops.push(StoreOp::PutInstanceTimerCancel {
        key: key.clone(),
        cancel_id: cancel.cancel_id.clone(),
        data: serde_json::to_vec(&StoredInstanceTimerCancel {
            key: cancel.key.clone(),
            outcome,
            timer,
        })
        .map_err(|error| EngineError::Internal(error.to_string()))?,
    });
    Ok(ops)
}

/// The follow-ups a run set before timers had keys under `timer_key`, which
/// the index has never named: their `timer_key` is `followup:{key}`, on the
/// same inbox. A key the runtime derived never had one, so it isn't searched.
struct LegacyFollowups {
    /// Still due, oldest id first.
    pending: Vec<Timer>,
    /// Fired, with the item each delivered still waiting.
    waiting: Vec<(Timer, String)>,
}

async fn legacy_followups<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    timer_key: &str,
) -> EngineResult<LegacyFollowups> {
    let mut found = LegacyFollowups {
        pending: Vec::new(),
        waiting: Vec::new(),
    };
    if is_derived_instance_timer_key(timer_key) {
        return Ok(found);
    }
    let legacy_key = format!("followup:{timer_key}");
    let mut timers: Vec<Timer> = store
        .load_projection_run_timers(&record.project_id, &record.run_id)
        .await?
        .iter()
        .filter_map(|data| Timer::decode(data.as_slice()).ok())
        .filter(|timer| timer.timer_key == legacy_key)
        .collect();
    if timers.is_empty() {
        return Ok(found);
    }
    // Every replica must decide the same, in the same order.
    timers.sort_by(|a, b| a.timer_id.cmp(&b.timer_id));
    let waiting = store
        .load_projection_instance(key)
        .await?
        .and_then(|data| engine_core::instance::InstanceRecord::decode(&data).ok())
        .map(|instance| instance.waiting_item_ids)
        .unwrap_or_default();
    for timer in timers {
        match timer.status.as_str() {
            "scheduled" => found.pending.push(timer),
            "fired" => {
                let item_id = engine_core::instance_placement::inbox_item_id(
                    &record.run_id,
                    &engine_core::instance::followup_source_id(&timer.timer_id),
                );
                if waiting.contains(&item_id) {
                    found.waiting.push((timer, item_id));
                }
            }
            _ => {}
        }
    }
    Ok(found)
}

/// Cancel the legacy follow-ups under a key the index has never named. Every
/// one still pending is cancelled; failing that, one that fired and whose
/// item still waits has the item withdrawn. One a run already took isn't
/// found: nothing recorded which run took it.
async fn cancel_legacy_followups<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    timer_key: &str,
) -> EngineResult<(
    Vec<StoreOp>,
    InstanceTimerCancelOutcome,
    Option<InstanceTimerEntry>,
)> {
    let legacy = legacy_followups(store, record, key, timer_key).await?;
    let mut ops = Vec::new();
    if let Some(first) = legacy.pending.first() {
        for timer in &legacy.pending {
            ops.extend(
                settle_timer(
                    store,
                    &record.project_id,
                    &timer.timer_id,
                    TIMER_STATUS_CANCELED,
                )
                .await?,
            );
        }
        return Ok((
            ops,
            InstanceTimerCancelOutcome::CancelledPending,
            Some(legacy_entry(first, None)),
        ));
    }
    if let Some((timer, item_id)) = legacy.waiting.first() {
        ops.extend(withdraw_item(store, record, partition_id, key, item_id).await?);
        return Ok((
            ops,
            InstanceTimerCancelOutcome::CancelledFired,
            Some(legacy_entry(timer, Some(item_id.clone()))),
        ));
    }
    Ok((ops, InstanceTimerCancelOutcome::NotFound, None))
}

/// A legacy follow-up as a cancel answers it, cancelled.
fn legacy_entry(timer: &Timer, item_id: Option<String>) -> InstanceTimerEntry {
    let payload = FollowupPayload::from_schedule_payload(&timer.schedule_payload);
    InstanceTimerEntry {
        timer_id: timer.timer_id.clone(),
        state: InstanceTimerState::Cancelled,
        due_at_ns: timer
            .fire_at
            .as_ref()
            .map_or(0, |at| at.seconds * 1_000_000_000 + i64::from(at.nanos)),
        thread_id: payload
            .map(|payload| payload.conversation_id)
            .unwrap_or_default(),
        set_at_ns: 0,
        set_by_run_id: String::new(),
        item_id,
        taken_by_run_id: None,
    }
}

/// What becomes of a fired follow-up's item as it arrives.
#[derive(Debug, PartialEq)]
pub enum FiredItem {
    /// The timer was replaced or cancelled before its fire was applied, or
    /// its key no longer names it: the item never waits.
    Withdrawn,
    /// The item waits; these writes commit with it.
    Waits(Vec<StoreOp>),
}

/// Decide a timer's `inbox.item` as it is applied. Any item that didn't come
/// from a timer waits as it always has.
pub async fn fired_item<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    item: &InboxItem,
) -> EngineResult<FiredItem> {
    let Some(timer_id) = item.source_id.strip_prefix("followup:") else {
        return Ok(FiredItem::Waits(Vec::new()));
    };
    let timer = load_timer(store, &record.project_id, timer_id).await?;
    let timer_key = timer.as_ref().and_then(|timer| {
        timer
            .timer_key
            .strip_prefix(INSTANCE_TIMER_KEY_PREFIX)
            .map(str::to_string)
    });
    if timer_key.is_none() && !is_instance_timer_id(timer_id) {
        // A follow-up set before timers had keys: only its own status can
        // stop it.
        let settled = timer.as_ref().is_some_and(|timer| {
            matches!(
                timer.status.as_str(),
                TIMER_STATUS_REPLACED | TIMER_STATUS_CANCELED
            )
        });
        return Ok(if settled {
            FiredItem::Withdrawn
        } else {
            FiredItem::Waits(Vec::new())
        });
    }
    // A keyed timer's item waits only while its key names it as pending.
    // Anything else (replaced, cancelled, fired already, or a row someone
    // rewrote) fails closed, so a cancelled timer's event never reaches a run.
    let Some(timer_key) = timer_key else {
        return Ok(FiredItem::Withdrawn);
    };
    match load_entry(store, key, &timer_key).await? {
        Some(mut entry)
            if entry.timer_id == timer_id && entry.state == InstanceTimerState::Pending =>
        {
            entry.state = InstanceTimerState::Fired;
            entry.item_id = Some(item.item_id.clone());
            Ok(FiredItem::Waits(vec![put_entry(key, &timer_key, &entry)?]))
        }
        _ => Ok(FiredItem::Withdrawn),
    }
}

/// The writes for an accepted start: each timer whose item the run takes is
/// taken by that run, which frees its key for a new timer.
pub async fn items_taken<R: ProjectionStateReader + ?Sized>(
    store: &R,
    project_id: &str,
    key: &InstanceKey,
    start: &RunStart,
) -> EngineResult<Vec<StoreOp>> {
    let mut ops = Vec::new();
    for item_id in &start.item_ids {
        let Some(stored) = store
            .load_projection_inbox_item(key, item_id)
            .await?
            .and_then(|data| serde_json::from_slice::<StoredInboxItem>(&data).ok())
        else {
            continue;
        };
        let Some(timer_id) = stored.item.source_id.strip_prefix("followup:") else {
            continue;
        };
        let Some(timer) = load_timer(store, project_id, timer_id).await? else {
            continue;
        };
        let Some(timer_key) = timer.timer_key.strip_prefix(INSTANCE_TIMER_KEY_PREFIX) else {
            continue;
        };
        if let Some(mut entry) = load_entry(store, key, timer_key).await? {
            if entry.timer_id == timer_id && entry.state == InstanceTimerState::Fired {
                entry.state = InstanceTimerState::Taken;
                entry.taken_by_run_id = Some(start.run_id.clone());
                ops.push(put_entry(key, timer_key, &entry)?);
            }
        }
    }
    Ok(ops)
}

/// The writes that withdraw a waiting item: the instance record without it,
/// its obligation if nothing else waits, and its stored content.
pub(crate) async fn withdraw_item<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    item_id: &str,
) -> EngineResult<Vec<StoreOp>> {
    let existing = store.load_projection_instance(key).await?;
    let change = InstanceChange {
        key: key.clone(),
        event: InstanceEvent::ItemWithdrawn {
            item_id: item_id.to_string(),
            conversation_id: crate::projections::instances::item_thread(store, key, item_id)
                .await?,
        },
    };
    // A waiting item means the instance exists, so a refusal here is a
    // corrupt record. Failing the apply is safer than recording a cancel that
    // says the event was withdrawn while it still waits.
    let mut ops =
        instance_ops(record, partition_id, existing.as_deref(), &change).map_err(|error| {
            EngineError::Internal(format!("instance item {item_id} not withdrawn: {error}"))
        })?;
    ops.push(StoreOp::DeleteInboxItemContent {
        key: key.clone(),
        item_id: item_id.to_string(),
    });
    Ok(ops)
}

/// Take a pending timer off the due index for good, as replaced or cancelled.
/// A timer that already fired, or was settled, is left as it is.
pub(crate) async fn settle_timer<R: ProjectionStateReader + ?Sized>(
    store: &R,
    project_id: &str,
    timer_id: &str,
    status: &str,
) -> EngineResult<Vec<StoreOp>> {
    let Some(mut timer) = load_timer(store, project_id, timer_id).await? else {
        return Ok(Vec::new());
    };
    if timer.status != "scheduled" {
        return Ok(Vec::new());
    }
    timer.status = status.to_string();
    let fire_at_ns = timer
        .fire_at
        .as_ref()
        .map_or(0, |at| at.seconds * 1_000_000_000 + i64::from(at.nanos));
    Ok(vec![StoreOp::PutTimer {
        timer_id: timer.timer_id.clone(),
        run_id: timer.run_id.clone(),
        status: status.to_string(),
        fire_at_ns,
        data: timer.encode_to_vec(),
    }])
}

/// The write that deletes a timer's row with its indexes, or nothing when the
/// store has no row for it.
pub(crate) async fn delete_timer_row<R: ProjectionStateReader + ?Sized>(
    store: &R,
    project_id: &str,
    timer_id: &str,
) -> EngineResult<Vec<StoreOp>> {
    Ok(load_timer(store, project_id, timer_id)
        .await?
        .map(|timer| delete_timer(&timer))
        .into_iter()
        .collect())
}

/// The write that deletes `timer`'s row, its run index and any due entry.
pub(crate) fn delete_timer(timer: &Timer) -> StoreOp {
    StoreOp::DeleteInstanceTimer {
        timer_id: timer.timer_id.clone(),
        run_id: timer.run_id.clone(),
        fire_at_ns: timer
            .fire_at
            .as_ref()
            .map_or(0, |at| at.seconds * 1_000_000_000 + i64::from(at.nanos)),
    }
}

pub(crate) async fn load_timer<R: ProjectionStateReader + ?Sized>(
    store: &R,
    project_id: &str,
    timer_id: &str,
) -> EngineResult<Option<Timer>> {
    Ok(store
        .load_projection_timer(project_id, timer_id)
        .await?
        .and_then(|data| Timer::decode(data.as_slice()).ok()))
}

pub(crate) async fn load_entry<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    timer_key: &str,
) -> EngineResult<Option<InstanceTimerEntry>> {
    // A corrupt entry must not read as a free key.
    store
        .load_projection_instance_timer_key(key, timer_key)
        .await?
        .map(|data| {
            serde_json::from_slice(&data).map_err(|error| {
                EngineError::Internal(format!("instance timer key {timer_key}: {error}"))
            })
        })
        .transpose()
}

pub(crate) fn put_entry(
    key: &InstanceKey,
    timer_key: &str,
    entry: &InstanceTimerEntry,
) -> EngineResult<StoreOp> {
    Ok(StoreOp::PutInstanceTimerKey {
        key: key.clone(),
        timer_key: timer_key.to_string(),
        data: serde_json::to_vec(entry)
            .map_err(|error| EngineError::Internal(error.to_string()))?,
        pending: entry.state == InstanceTimerState::Pending,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_core::instance::{
        instance_timer_record, InstanceTimerRequest, META_INSTANCE_INBOX_RUN_ID,
    };
    use engine_core::instance_placement::{inbox_run_id, instance_run_id, InstanceIdentity};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn identity() -> InstanceIdentity {
        InstanceIdentity::new("project-1", "env-1", "support", "u_alex", 1).unwrap()
    }

    fn entry(state: InstanceTimerState) -> Vec<u8> {
        serde_json::to_vec(&InstanceTimerEntry {
            timer_id: "timer-0".into(),
            state,
            due_at_ns: 1,
            thread_id: "api".into(),
            set_at_ns: 1,
            set_by_run_id: "run".into(),
            item_id: None,
            taken_by_run_id: None,
        })
        .unwrap()
    }

    /// A key index as the store keeps it: its entries, and the pending count
    /// its pending index gives once complete.
    struct KeyIndex {
        entries: Vec<(String, Vec<u8>)>,
        indexed: Option<usize>,
        listed: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ProjectionStateReader for KeyIndex {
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
        async fn load_projection_instance_timer_key(
            &self,
            _: &InstanceKey,
            _: &str,
        ) -> EngineResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn list_projection_instance_timer_keys(
            &self,
            _: &InstanceKey,
        ) -> EngineResult<Vec<(String, Vec<u8>)>> {
            self.listed.fetch_add(1, Ordering::Relaxed);
            Ok(self.entries.clone())
        }
        async fn count_projection_instance_pending_timers(
            &self,
            _: &InstanceKey,
            limit: usize,
        ) -> EngineResult<Option<usize>> {
            Ok(self.indexed.map(|count| count.min(limit)))
        }
    }

    /// A run's set of a timer under a key the runtime derived, so no legacy
    /// follow-up is searched for.
    fn set_record() -> Record {
        let identity = identity();
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let metadata = HashMap::from([
            (META_INSTANCE_INBOX_RUN_ID.to_string(), inbox),
            ("deployment_id".to_string(), "dep-1".to_string()),
            ("component_type".to_string(), "agent".to_string()),
            ("component_name".to_string(), "support".to_string()),
        ]);
        instance_timer_record(
            "project-1",
            &instance_run_id(&identity, 1, 0, 1).unwrap(),
            &metadata,
            &InstanceTimerRequest {
                key: None,
                delay_ms: 600_000,
                content: serde_json::json!({"message": "later"}),
                step_key: "wake".to_string(),
                thread_id: "api".to_string(),
            },
            1_000_000_000,
        )
        .unwrap()
    }

    fn settled_history(count: usize) -> Vec<(String, Vec<u8>)> {
        (0..count)
            .map(|n| (format!("step-{n:032x}"), entry(InstanceTimerState::Taken)))
            .collect()
    }

    // An instance that has set thousands of timers, all long since taken,
    // keeps every key, but once its pending index is complete a new set
    // counts that index and never reads the settled history.
    #[tokio::test]
    async fn a_set_counts_the_pending_index_not_the_whole_key_history() {
        let store = KeyIndex {
            entries: settled_history(5_000),
            indexed: Some(3),
            listed: AtomicUsize::new(0),
        };
        let ops = project_record(&store, &set_record(), 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(store.listed.load(Ordering::Relaxed), 0);
        assert!(ops
            .iter()
            .any(|op| matches!(op, StoreOp::PutInstanceTimerKey { pending: true, .. })));
    }

    // Keys pending since before the pending index existed are found once, by
    // the old scan, and put in the index with the mark that completes it, in
    // the same write; settled keys stay out.
    #[tokio::test]
    async fn the_first_set_completes_the_pending_index() {
        let mut entries = settled_history(3);
        entries.push(("old-a".into(), entry(InstanceTimerState::Pending)));
        entries.push(("old-b".into(), entry(InstanceTimerState::Pending)));
        let store = KeyIndex {
            entries,
            indexed: None,
            listed: AtomicUsize::new(0),
        };
        let ops = project_record(&store, &set_record(), 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(store.listed.load(Ordering::Relaxed), 1);
        let indexed: Vec<&str> = ops
            .iter()
            .filter_map(|op| match op {
                StoreOp::PutInstanceTimerKey {
                    timer_key,
                    pending: true,
                    ..
                } if timer_key.starts_with("old-") => Some(timer_key.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(indexed, ["old-a", "old-b"]);
        assert!(ops
            .iter()
            .any(|op| matches!(op, StoreOp::PutInstanceTimerPendingIndexed { .. })));
    }

    // At the limit, counted from the index, a new key is refused.
    #[tokio::test]
    async fn the_limit_holds_when_counted_from_the_index() {
        let store = KeyIndex {
            entries: Vec::new(),
            indexed: Some(MAX_PENDING_INSTANCE_TIMERS),
            listed: AtomicUsize::new(0),
        };
        let ops = project_record(&store, &set_record(), 0)
            .await
            .unwrap()
            .unwrap();
        assert!(ops
            .iter()
            .all(|op| !matches!(op, StoreOp::PutInstanceTimerKey { .. })));
        assert!(ops.iter().any(|op| matches!(
            op,
            StoreOp::PutTimer { status, .. } if status == TIMER_STATUS_REFUSED
        )));
    }
}
