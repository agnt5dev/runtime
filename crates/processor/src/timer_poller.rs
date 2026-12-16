//! The timer poller: fires each partition's due timers from its leader.
//!
//! Each partition has its own poller, which runs only while its node leads
//! the partition and replay has caught up (ADR-006, ADR-019), gated like the
//! terminal and instance supervisors it shares a task with. It reads its
//! partition's due timers from the materialized store and fires each by
//! appending `timer.fired` to the partition's journal; the processor applies
//! it. Only the poller reads the due index and only the journal writes to it,
//! so the single-writer model holds.
//!
//! A timer belongs to its run's partition. The store keeps a due index per
//! partition, so a backlog on one partition can't delay another's timers.
//! Timers scheduled before that index existed are only in the global one;
//! each leader also drains its share of those, on a slower beat. A store
//! without a per-partition index (the single-partition open-source stores)
//! is read through the global index, filtered to the partition.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use engine_core::error::EngineResult;
use engine_core::routing::partition_for_run;
use engine_core::storage_contract::{InstanceSupervisorStore, TimerWorkStore};
use engine_core::traits::{DueTimerCursor, Segment};
use engine_core::types::{Offset, Record};
use engine_proto::Timer;
use prost::Message;

/// Configuration for a partition's timer poller.
#[derive(Debug, Clone, Copy)]
pub struct TimerPollerConfig {
    /// How often to poll for due timers.
    pub poll_interval: Duration,
    /// Maximum timers to fire per poll cycle.
    pub batch_size: usize,
    /// Every how many polls the global index is also read, for timers
    /// scheduled before the per-partition index existed.
    pub legacy_every: u32,
    /// Most entries of the partition's due index one poll reads, counting
    /// timers it can't fire yet. It bounds a poll's work when many timers
    /// are held; the next poll carries on from where this one stopped.
    pub scan_budget: usize,
}

impl Default for TimerPollerConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            batch_size: 100,
            legacy_every: 30,
            scan_budget: 1_000,
        }
    }
}

/// What one poll did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TimerPass {
    pub due: usize,
    pub fired: usize,
    /// Follow-ups and ingress holds held because their instance's inbox is
    /// full.
    pub held: usize,
    /// Ingress holds discarded, with a record, after waiting out the
    /// retention.
    pub expired: usize,
}

/// Run one partition's timer poller until cancelled. It fires timers only
/// while this node leads the partition and replay has caught up.
#[allow(clippy::too_many_arguments)]
pub async fn run_partition_timer_poller<M: TimerWorkStore + InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    node_id: String,
    store: Arc<M>,
    segment: Arc<dyn Segment>,
    replay_ready: watch::Receiver<bool>,
    is_leader: watch::Receiver<bool>,
    cancel: CancellationToken,
    config: TimerPollerConfig,
) {
    let partition_count = crate::instance_supervisor::partition_count(segment.as_ref());
    info!(
        partition_id,
        node_id,
        partition_count,
        poll_interval_ms = config.poll_interval.as_millis() as u64,
        "timer poller starting"
    );
    let mut tick = tokio::time::interval(config.poll_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut polls: u32 = 0;
    let mut resume_after: Option<DueTimerCursor> = None;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tick.tick() => {}
        }
        if !*replay_ready.borrow() || !*is_leader.borrow() {
            // A node that no longer leads must not leave its last backlog
            // reading standing for the partition.
            crate::metrics::record_timer_backlog(partition_id, 0, 0, false);
            resume_after = None;
            continue;
        }
        let legacy = config.legacy_every > 0 && polls.is_multiple_of(config.legacy_every);
        polls = polls.wrapping_add(1);
        match poll_partition_from(
            partition_id,
            partition_count,
            store.as_ref(),
            segment.as_ref(),
            config,
            legacy,
            now_unix_ns(),
            resume_after.take(),
        )
        .await
        {
            Ok((pass, resume)) => {
                if pass.fired > 0 {
                    debug!(partition_id, ?pass, "timers fired");
                }
                resume_after = resume;
            }
            Err(error) => error!(partition_id, error = %error, "timer poll failed"),
        }
    }
    info!(partition_id, node_id, "timer poller stopped");
}

pub(crate) fn now_unix_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64
}

/// One poll of one partition, from its oldest due timer: read its due timers
/// and fire each that is still scheduled. `legacy` also reads the global
/// index for this partition's timers scheduled before the per-partition
/// index existed.
pub async fn poll_partition_once<M: TimerWorkStore + InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    partition_count: usize,
    store: &M,
    segment: &dyn Segment,
    config: TimerPollerConfig,
    legacy: bool,
    now_ns: i64,
) -> EngineResult<TimerPass> {
    poll_partition_from(
        partition_id,
        partition_count,
        store,
        segment,
        config,
        legacy,
        now_ns,
        None,
    )
    .await
    .map(|(pass, _)| pass)
}

/// One poll of one partition, starting just past `resume_after` in its due
/// index when given.
///
/// Timers that can't fire yet (held for a full inbox, or failing) stay due
/// at the front of the index, so a poll reads on past them, page by page,
/// until it has fired a batch, reached the end of what is due, or read
/// `scan_budget` entries. When the budget runs out first, it returns where it
/// stopped, and the next poll resumes there, so no number of stuck timers
/// keeps the partition's other timers from firing. Otherwise the next poll
/// starts from the oldest again.
#[allow(clippy::too_many_arguments)]
pub async fn poll_partition_from<M: TimerWorkStore + InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    partition_count: usize,
    store: &M,
    segment: &dyn Segment,
    config: TimerPollerConfig,
    legacy: bool,
    now_ns: i64,
    resume_after: Option<DueTimerCursor>,
) -> EngineResult<(TimerPass, Option<DueTimerCursor>)> {
    let limit = config.batch_size.max(1);
    let budget = config.scan_budget.max(limit);
    let mut poll = PartitionPoll {
        partition_id,
        now_ns,
        seen: HashSet::new(),
        inbox_full: HashMap::new(),
        pass: TimerPass::default(),
        oldest_fire_at_ns: None,
    };

    let mut cursor = resume_after;
    let mut scanned = 0usize;
    let mut resume = None;
    let mut saturated = false;
    let mut global = legacy;
    loop {
        let Some(page) = store
            .scan_due_timers_for_partition(partition_id, now_ns, cursor.as_ref(), limit)
            .await?
        else {
            global = true;
            break;
        };
        let timers = decode_all(&page);
        scanned += page.len();
        if let Some(last) = timers.last() {
            cursor = Some(DueTimerCursor {
                fire_at_ns: fire_at_ns(last).unwrap_or(0),
                project_id: last.project_id.clone(),
                timer_id: last.timer_id.clone(),
            });
        }
        poll.process(store, segment, timers).await;
        if page.len() < limit {
            break;
        }
        if poll.pass.fired + poll.pass.expired >= limit {
            saturated = true;
            break;
        }
        if scanned >= budget {
            saturated = true;
            resume = cursor;
            break;
        }
    }
    if global {
        // The global index holds every partition's timers; only this
        // partition's are this leader's to fire. Reading a batch per
        // partition keeps the others' timers from crowding this one's out.
        let global_limit = limit.saturating_mul(partition_count.max(1));
        let page = store.scan_due_timers(now_ns, global_limit).await?;
        saturated |= page.len() >= global_limit;
        let timers = decode_all(&page)
            .into_iter()
            .filter(|timer| {
                partition_for_run(&timer.run_id, partition_count) == partition_id as usize
            })
            .collect();
        poll.process(store, segment, timers).await;
    }

    crate::metrics::record_timer_backlog(
        partition_id,
        poll.pass.due as u64,
        poll.oldest_fire_at_ns
            .map(|fire_at| now_ns.saturating_sub(fire_at).max(0) as u64 / 1_000_000)
            .unwrap_or(0),
        saturated,
    );
    Ok((poll.pass, resume))
}

/// What one poll has seen and done so far, across the pages it reads.
struct PartitionPoll {
    partition_id: u32,
    now_ns: i64,
    seen: HashSet<(String, String)>,
    /// Whether each inbox run's instance is full, read once per poll: its
    /// held timers are often many on the same instance.
    inbox_full: HashMap<String, bool>,
    pass: TimerPass,
    oldest_fire_at_ns: Option<i64>,
}

impl PartitionPoll {
    async fn process<M: TimerWorkStore + InstanceSupervisorStore + ?Sized>(
        &mut self,
        store: &M,
        segment: &dyn Segment,
        timers: Vec<Timer>,
    ) {
        let partition_id = self.partition_id;
        let now_ns = self.now_ns;
        for timer in timers {
            if !self
                .seen
                .insert((timer.project_id.clone(), timer.timer_id.clone()))
                || timer.status != "scheduled"
            {
                continue;
            }
            self.pass.due += 1;
            if let Some(fire_at) = fire_at_ns(&timer) {
                self.oldest_fire_at_ns = Some(
                    self.oldest_fire_at_ns
                        .map_or(fire_at, |oldest| oldest.min(fire_at)),
                );
            }
            let timer = &timer;
            // An ingress hold that never found room is discarded, with a
            // record, rather than delivered weeks late.
            if let Some(held) =
                engine_core::instance_hold::HeldItem::from_schedule_payload(&timer.schedule_payload)
                    .filter(|held| held.expired(now_ns))
            {
                match expire_hold(segment, timer, &held, now_ns).await {
                    Ok(()) => self.pass.expired += 1,
                    Err(error) => error!(
                        partition_id,
                        timer_id = %timer.timer_id,
                        error = %error,
                        "failed to expire an ingress hold"
                    ),
                }
                continue;
            }
            // A wait's expiry ends what is still waiting and resumes the run
            // (PERM-88).
            if let Some(expiry) = engine_core::tool_policy::ApprovalExpiry::from_schedule_payload(
                &timer.schedule_payload,
            ) {
                match expire_wait(store, segment, timer, &expiry, now_ns).await {
                    Ok(()) => self.pass.fired += 1,
                    Err(error) => warn!(
                        partition_id,
                        timer_id = %timer.timer_id,
                        error = %error,
                        "approval expiry not written yet; retrying on the next poll"
                    ),
                }
                continue;
            }
            let full = match self.inbox_full.get(&timer.run_id) {
                Some(full) => *full,
                None => {
                    let full = inbox_full_for(store, timer).await;
                    if delivers_an_item(timer) {
                        self.inbox_full.insert(timer.run_id.clone(), full);
                    }
                    full
                }
            };
            if full {
                // Held, not dropped: it fires once the instance has room.
                self.pass.held += 1;
                // A cron occurrence's hold is recorded, so whichever leader
                // fires it once there is room delivers one event for every
                // occurrence since instead of treating them as missed.
                if let Err(error) = hold_occurrence(segment, timer, now_ns).await {
                    error!(
                        partition_id,
                        timer_id = %timer.timer_id,
                        error = %error,
                        "failed to record a held cron occurrence"
                    );
                }
                continue;
            }
            // The index can lag the projection by a record: a timer already
            // fired or canceled is skipped, and a repeat fire is a no-op in
            // the journal, which keeps one decision per timer generation.
            match fire_timer(segment, timer, now_ns).await {
                Ok(()) => self.pass.fired += 1,
                Err(error) => error!(
                    partition_id,
                    timer_id = %timer.timer_id,
                    error = %error,
                    "failed to fire timer"
                ),
            }
        }
    }
}

/// Whether the instance a follow-up or an ingress hold delivers to already
/// has as many items waiting as an inbox may hold. Its item would be refused
/// by the fold, so the timer waits in the due index until the instance has
/// room.
async fn inbox_full_for<M: InstanceSupervisorStore + ?Sized>(store: &M, timer: &Timer) -> bool {
    if !store.supports_instances() || !delivers_an_item(timer) {
        return false;
    }
    let Some(identity) = engine_core::instance_placement::parse_inbox_run_id(&timer.run_id) else {
        return false;
    };
    match store.load_instance(&identity.instance_key()).await {
        Ok(Some(data)) => {
            engine_core::instance::InstanceRecord::decode(&data).is_ok_and(|record| {
                record.waiting_item_ids.len() >= engine_core::instance::MAX_WAITING_ITEMS
            })
        }
        _ => false,
    }
}

/// Whether a timer delivers an item to an instance's inbox when it fires.
fn delivers_an_item(timer: &Timer) -> bool {
    engine_core::instance::FollowupPayload::from_schedule_payload(&timer.schedule_payload).is_some()
        || engine_core::instance_hold::HeldItem::from_schedule_payload(&timer.schedule_payload)
            .is_some()
        || engine_core::instance_cron::CronOccurrence::from_schedule_payload(
            &timer.schedule_payload,
        )
        .is_some()
}

fn decode_all(timers: &[Vec<u8>]) -> Vec<Timer> {
    timers
        .iter()
        .filter_map(|data| match Timer::decode(data.as_slice()) {
            Ok(timer) => Some(timer),
            Err(error) => {
                warn!(error = %error, "failed to decode timer, skipping");
                None
            }
        })
        .collect()
}

fn fire_at_ns(timer: &Timer) -> Option<i64> {
    timer.fire_at.as_ref().map(|fire_at| {
        fire_at
            .seconds
            .saturating_mul(1_000_000_000)
            .saturating_add(i64::from(fire_at.nanos))
    })
}

/// Append `cron.held` for a cron occurrence due on a full inbox, unless its
/// row already says it is held. The journal keeps the first hold of an
/// occurrence, so a repeat before the row catches up is a no-op.
async fn hold_occurrence(segment: &dyn Segment, timer: &Timer, now_ns: i64) -> EngineResult<()> {
    let Some(occurrence) =
        engine_core::instance_cron::CronOccurrence::from_schedule_payload(&timer.schedule_payload)
            .filter(|occurrence| !occurrence.held)
    else {
        return Ok(());
    };
    let held = engine_core::instance_cron::cron_held_record(
        &timer.project_id,
        &timer.run_id,
        &timer.timer_id,
        &occurrence,
        now_ns,
    )
    .map_err(|error| engine_core::error::EngineError::Internal(error.to_string()))?;
    segment.append_batch(std::slice::from_ref(&held)).await?;
    Ok(())
}

/// Fire a wait's expiry timer: one batch of its `timer.fired`, `expired` for
/// each request still waiting, and the run's resume request
/// (`tool_policy::expiry_batch`). The requests are read as projected; one an
/// answer took first, but not yet projected, makes the journal refuse the
/// batch whole, and the next poll reads again and leaves it out (PERM-82).
async fn expire_wait<M: TimerWorkStore + InstanceSupervisorStore + ?Sized>(
    store: &M,
    segment: &dyn Segment,
    timer: &Timer,
    expiry: &engine_core::tool_policy::ApprovalExpiry,
    now_ns: i64,
) -> EngineResult<()> {
    let fired = fired_record(timer, now_ns);
    let Some(run) = store
        .load_instance_run(&timer.project_id, &timer.run_id)
        .await?
        .and_then(|data| engine_proto::Run::decode(data.as_slice()).ok())
    else {
        // No run to resume: the timer only fires.
        warn!(timer_id = %timer.timer_id, run_id = %timer.run_id, "approval expiry without its run");
        segment.append_batch(&[fired]).await?;
        return Ok(());
    };
    let mut waiting = Vec::with_capacity(expiry.request_ids.len());
    for request_id in &expiry.request_ids {
        let ended = store
            .load_approval(&timer.project_id, request_id)
            .await?
            .and_then(|data| engine_proto::Approval::decode(data.as_slice()).ok())
            .is_some_and(|approval| approval.run_id == run.run_id && approval.status != "pending");
        if !ended {
            waiting.push(request_id.clone());
        }
    }
    let batch = engine_core::tool_policy::expiry_batch(fired, &run, &expiry.wait_id, &waiting);
    segment.append_batch(&batch).await?;
    debug!(timer_id = %timer.timer_id, expired = waiting.len(), "approval wait expired");
    Ok(())
}

fn fired_record(timer: &Timer, now_ns: i64) -> Record {
    let mut metadata = HashMap::new();
    metadata.insert("timer_id".to_string(), timer.timer_id.clone());
    metadata.insert("timer_key".to_string(), timer.timer_key.clone());
    if !timer.waiting_step.is_empty() {
        metadata.insert("waiting_step".to_string(), timer.waiting_step.clone());
    }
    if !timer.component_id.is_empty() {
        metadata.insert("component_id".to_string(), timer.component_id.clone());
    }
    let payload = serde_json::json!({
        "timer_id": timer.timer_id,
        "timer_key": timer.timer_key,
        "fired_at_ns": now_ns,
    });
    Record {
        offset: Offset::ZERO,
        project_id: timer.project_id.clone(),
        run_id: timer.run_id.clone(),
        event_type: "timer.fired".to_string(),
        data: Bytes::from(serde_json::to_vec(&payload).unwrap_or_default()),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    }
}

/// Fire a single timer by appending a timer.fired event to the journal.
async fn fire_timer(segment: &dyn Segment, timer: &Timer, now_ns: i64) -> EngineResult<()> {
    // A cron occurrence fires with the next occurrence after this leader's
    // clock, which the fold takes as given, and the item it delivers.
    if let Some(occurrence) =
        engine_core::instance_cron::CronOccurrence::from_schedule_payload(&timer.schedule_payload)
    {
        let batch = engine_core::instance_cron::fire_occurrence(
            &timer.project_id,
            &timer.run_id,
            &timer.timer_id,
            &occurrence,
            now_ns,
        )
        .map_err(|error| engine_core::error::EngineError::Internal(error.to_string()))?;
        segment.append_batch(&batch).await?;
        debug!(timer_id = %timer.timer_id, cron = %occurrence.key, "cron occurrence fired");
        return Ok(());
    }
    let record = fired_record(timer, now_ns);

    // A follow-up delivers an item to its instance's inbox in the same
    // append, so the timer is never fired without its item or the item
    // delivered twice: both are on the inbox, in one partition, and a retry
    // repeats both and the journal keeps the first.
    let mut batch = vec![record];
    if let Some(held) =
        engine_core::instance_hold::HeldItem::from_schedule_payload(&timer.schedule_payload)
    {
        // The held item goes in unchanged, under its first source id, so the
        // journal keeps it once however often it was held or redelivered.
        match engine_core::instance_hold::held_item_record(
            &timer.project_id,
            &timer.run_id,
            &held,
            now_ns,
        ) {
            Ok(item) => batch.push(item),
            Err(error) => warn!(
                timer_id = %timer.timer_id,
                error = %error,
                "ingress hold fired without its item"
            ),
        }
    } else if let Some(followup) =
        engine_core::instance::FollowupPayload::from_schedule_payload(&timer.schedule_payload)
    {
        match engine_core::instance::followup_item_record(
            &timer.project_id,
            &timer.run_id,
            &timer.timer_id,
            &followup,
            now_ns,
        ) {
            Ok(item) => batch.push(item),
            Err(error) => warn!(
                timer_id = %timer.timer_id,
                error = %error,
                "follow-up timer fired without its item"
            ),
        }
    }
    segment.append_batch(&batch).await?;
    debug!(timer_id = %timer.timer_id, items = batch.len() - 1, "timer fired");
    Ok(())
}

/// Discard an ingress hold that waited out the retention: `timer.expired`
/// on its inbox records that its event was never accepted.
async fn expire_hold(
    segment: &dyn Segment,
    timer: &Timer,
    held: &engine_core::instance_hold::HeldItem,
    now_ns: i64,
) -> EngineResult<()> {
    let item_id = held.item.get("item_id").cloned().unwrap_or_default();
    let source_id = held.item.get("source_id").cloned().unwrap_or_default();
    warn!(
        timer_id = %timer.timer_id,
        %source_id,
        "ingress hold discarded after the retention; its event was never accepted"
    );
    let payload = serde_json::json!({
        "timer_id": timer.timer_id,
        "timer_key": timer.timer_key,
        "expired_at_ns": now_ns,
        "reason": "hold_retention",
        "item_id": item_id,
        "source_id": source_id,
    });
    let record = Record {
        offset: Offset::ZERO,
        project_id: timer.project_id.clone(),
        run_id: timer.run_id.clone(),
        event_type: "timer.expired".to_string(),
        data: Bytes::from(serde_json::to_vec(&payload).unwrap_or_default()),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: HashMap::from([
            ("timer_id".to_string(), timer.timer_id.clone()),
            ("timer_key".to_string(), timer.timer_key.clone()),
        ]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    };
    segment.append_batch(&[record]).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_work_store::MemoryWorkStore;
    use engine_journal_memory::MemorySegment;

    const NOW_NS: i64 = 10_000_000_000;

    fn config() -> TimerPollerConfig {
        TimerPollerConfig {
            poll_interval: Duration::from_millis(50),
            batch_size: 10,
            legacy_every: 30,
            scan_budget: 100,
        }
    }

    fn put(store: &MemoryWorkStore, timer_id: &str, run_id: &str, status: &str) {
        let timer = Timer {
            timer_id: timer_id.to_string(),
            run_id: run_id.to_string(),
            project_id: "t1".to_string(),
            timer_key: "sleep_step".to_string(),
            waiting_step: "step_2".to_string(),
            status: status.to_string(),
            fire_at: Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            }),
            ..Default::default()
        };
        // The due index holds it as scheduled; its record says `status`.
        store.put_timer(
            "t1",
            timer_id,
            "scheduled",
            1_000_000_000,
            timer.encode_to_vec(),
        );
    }

    async fn poll(
        segment: &MemorySegment,
        store: &MemoryWorkStore,
        partition: u32,
        count: usize,
    ) -> TimerPass {
        poll_partition_once(partition, count, store, segment, config(), false, NOW_NS)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn fires_due_timer() {
        let segment = MemorySegment::new(0);
        let store = MemoryWorkStore::new();
        put(&store, "tmr-1", "r1", "scheduled");

        assert_eq!(
            poll(&segment, &store, 0, 1).await,
            TimerPass {
                due: 1,
                fired: 1,
                ..TimerPass::default()
            }
        );
        let records = segment.read_range(Offset(0), Offset(1)).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].event_type, "timer.fired");
        assert_eq!(records[0].run_id, "r1");
        assert_eq!(records[0].project_id, "t1");
        assert_eq!(records[0].metadata.get("timer_id").unwrap(), "tmr-1");
    }

    #[tokio::test]
    async fn skips_already_fired_timer() {
        let segment = MemorySegment::new(0);
        let store = MemoryWorkStore::new();
        // Still in the due index, already fired in its record: the
        // processor hasn't removed the index entry yet.
        put(&store, "tmr-1", "r1", "fired");
        assert_eq!(poll(&segment, &store, 0, 1).await.fired, 0);
        assert_eq!(segment.tail_offset().await.unwrap(), Offset(0));
    }

    #[tokio::test]
    async fn no_due_timers_is_noop() {
        let segment = MemorySegment::new(0);
        let store = MemoryWorkStore::new();
        assert_eq!(poll(&segment, &store, 0, 1).await, TimerPass::default());
        assert_eq!(segment.tail_offset().await.unwrap(), Offset(0));
    }

    #[tokio::test]
    async fn only_a_caught_up_leader_fires() {
        let segment: Arc<MemorySegment> = Arc::new(MemorySegment::new(0));
        let store = Arc::new(MemoryWorkStore::new());
        put(&store, "tmr-1", "r1", "scheduled");
        let (ready_tx, ready) = watch::channel(true);
        let (leader_tx, is_leader) = watch::channel(false);
        let cancel = CancellationToken::new();
        let poller = tokio::spawn(run_partition_timer_poller(
            0,
            "node-1".into(),
            store.clone(),
            segment.clone() as Arc<dyn Segment>,
            ready,
            is_leader,
            cancel.clone(),
            TimerPollerConfig {
                poll_interval: Duration::from_millis(10),
                ..config()
            },
        ));
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            segment.tail_offset().await.unwrap(),
            Offset(0),
            "a follower fires nothing"
        );

        // Leading but still replaying: nothing yet.
        ready_tx.send(false).unwrap();
        leader_tx.send(true).unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(segment.tail_offset().await.unwrap(), Offset(0));

        ready_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while segment.tail_offset().await.unwrap() == Offset(0) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the caught-up leader fires");
        cancel.cancel();
        poller.await.unwrap();
    }

    /// A store whose one instance's inbox is full.
    struct FullInbox(Arc<MemoryWorkStore>);

    #[async_trait::async_trait]
    impl TimerWorkStore for FullInbox {
        async fn scan_due_timers(&self, now_ns: i64, limit: usize) -> EngineResult<Vec<Vec<u8>>> {
            self.0.scan_due_timers(now_ns, limit).await
        }
    }

    #[async_trait::async_trait]
    impl InstanceSupervisorStore for FullInbox {
        fn supports_instances(&self) -> bool {
            true
        }
        async fn load_instance(
            &self,
            key: &engine_core::instance::InstanceKey,
        ) -> EngineResult<Option<Vec<u8>>> {
            let mut record = engine_core::instance::InstanceRecord::new(key.clone(), 1);
            record.waiting_item_ids = (0..engine_core::instance::MAX_WAITING_ITEMS)
                .map(|n| format!("{n:08}-0000-0000-0000-000000000000"))
                .collect();
            Ok(Some(record.encode().unwrap()))
        }
    }

    #[tokio::test]
    async fn a_followup_into_a_full_inbox_is_held_not_fired() {
        use engine_core::instance_placement::{inbox_run_id, InstanceIdentity};
        let identity = InstanceIdentity::new("t1", "env-1", "support", "u_1", 1).unwrap();
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let memory = Arc::new(MemoryWorkStore::new());
        let timer = Timer {
            timer_id: "followup-tmr".into(),
            run_id: inbox,
            project_id: "t1".into(),
            status: "scheduled".into(),
            fire_at: Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            }),
            schedule_payload: serde_json::to_vec(&serde_json::json!({
                "followup": {"conversation_id": "api", "content": "check again"},
            }))
            .unwrap(),
            ..Default::default()
        };
        memory.put_timer(
            "t1",
            "followup-tmr",
            "scheduled",
            1_000_000_000,
            timer.encode_to_vec(),
        );
        let segment = MemorySegment::new(0);
        let pass = poll_partition_once(
            0,
            1,
            &FullInbox(memory.clone()),
            &segment,
            config(),
            false,
            NOW_NS,
        )
        .await
        .unwrap();
        assert_eq!(
            pass,
            TimerPass {
                due: 1,
                held: 1,
                ..TimerPass::default()
            }
        );
        assert_eq!(segment.tail_offset().await.unwrap(), Offset(0));
        // With room (a store that keeps no instances reads as room), it fires.
        let pass = poll_partition_once(0, 1, memory.as_ref(), &segment, config(), false, NOW_NS)
            .await
            .unwrap();
        assert_eq!(pass.fired, 1);
    }

    // Without a per-partition index, each leader fires only the timers of
    // runs on its own partition, so two leaders never fire the same timer.
    #[tokio::test]
    async fn a_leader_fires_only_its_own_partitions_timers() {
        let store = MemoryWorkStore::new();
        let runs: Vec<String> = (0..16).map(|n| format!("run-{n}")).collect();
        for (n, run) in runs.iter().enumerate() {
            put(&store, &format!("tmr-{n}"), run, "scheduled");
        }
        let mut fired = Vec::new();
        for partition in 0..4u32 {
            let segment = MemorySegment::new(0);
            let pass = poll(&segment, &store, partition, 4).await;
            let tail = segment.tail_offset().await.unwrap();
            let records = segment.read_range(Offset(0), tail).await.unwrap();
            assert_eq!(records.len(), pass.fired);
            for record in records {
                assert_eq!(partition_for_run(&record.run_id, 4), partition as usize);
                fired.push(record.run_id);
            }
        }
        fired.sort();
        let mut expected = runs.clone();
        expected.sort();
        assert_eq!(fired, expected, "every timer fired once, by its own leader");
    }

    /// An ingress hold for `u_123`'s `review` instance, first held at
    /// `held_at_ns`, as the gateway appends it.
    fn put_hold(store: &MemoryWorkStore, held_at_ns: i64) -> (Timer, Record) {
        use engine_core::instance_placement::{inbox_item_id, inbox_run_id, InstanceIdentity};
        let identity = InstanceIdentity::new("t1", "env-1", "review", "u_123", 1).unwrap();
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let source_id = "/ingress/github/gh-1:d-1";
        let item = engine_core::instance::InboxItem {
            item_id: inbox_item_id(&inbox, source_id),
            source_id: source_id.into(),
            inbox_key: "u_123".into(),
            generation: 1,
            conversation_id: "42".into(),
            channel: "event".into(),
            create_if_absent: false,
        };
        let mut data = serde_json::to_value(&item).unwrap();
        data["content"] = serde_json::json!({"event": {"id": "d-1"}});
        let item = Record {
            offset: Offset::ZERO,
            project_id: "t1".into(),
            run_id: inbox,
            event_type: "inbox.item".into(),
            data: serde_json::to_vec(&data).unwrap().into(),
            timestamp_ns: 0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: HashMap::from([(
                engine_core::journal_contract::META_INBOX_SOURCE_ID.to_string(),
                source_id.to_string(),
            )]),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        };
        let scheduled = engine_core::instance_hold::hold_timer_record(&item, held_at_ns).unwrap();
        let schedule: serde_json::Value = serde_json::from_slice(&scheduled.data).unwrap();
        let timer = Timer {
            timer_id: scheduled.metadata["timer_id"].clone(),
            timer_key: scheduled.metadata["timer_key"].clone(),
            run_id: item.run_id.clone(),
            project_id: "t1".into(),
            status: "scheduled".into(),
            fire_at: Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            }),
            schedule_payload: serde_json::to_vec(&schedule["schedule_payload"]).unwrap(),
            ..Default::default()
        };
        store.put_timer(
            "t1",
            &timer.timer_id,
            "scheduled",
            1_000_000_000,
            timer.encode_to_vec(),
        );
        (timer, item)
    }

    // EVT-76: a GitHub event refused by a full inbox is held, not dropped,
    // and once the inbox has room it goes in as the item it was, under its
    // first source id, so the journal accepts it once.
    #[tokio::test]
    async fn a_full_inbox_holds_a_github_event_and_accepts_it_once() {
        let memory = Arc::new(MemoryWorkStore::new());
        let (_, item) = put_hold(&memory, NOW_NS);
        let segment = MemorySegment::new(0);
        let pass = poll_partition_once(
            0,
            1,
            &FullInbox(memory.clone()),
            &segment,
            config(),
            false,
            NOW_NS,
        )
        .await
        .unwrap();
        assert_eq!(pass.held, 1);
        assert_eq!(segment.tail_offset().await.unwrap(), Offset(0));

        let pass = poll_partition_once(0, 1, memory.as_ref(), &segment, config(), false, NOW_NS)
            .await
            .unwrap();
        assert_eq!(pass.fired, 1);
        let records = segment.read_range(Offset(0), Offset(2)).await.unwrap();
        assert_eq!(records[0].event_type, "timer.fired");
        assert_eq!(records[1].event_type, "inbox.item");
        assert_eq!(records[1].run_id, item.run_id);
        assert_eq!(records[1].data, item.data);
        assert_eq!(records[1].metadata, item.metadata);
        engine_core::journal_contract::validate_append_records(&records).unwrap();
    }

    // EVT-76: the inbox drained and a redelivery appended the item itself
    // before the hold fired. The hold then fires with the same item in the
    // same append: the journal keeps the item once and records the fire, so
    // the hold isn't retried for the retention and then expired as "never
    // accepted" for an event that was.
    #[tokio::test]
    async fn a_hold_fires_after_a_redelivery_already_added_its_item() {
        let memory = Arc::new(MemoryWorkStore::new());
        let (timer, item) = put_hold(&memory, NOW_NS);
        let segment = MemorySegment::new(0);
        segment
            .append_batch(std::slice::from_ref(&item))
            .await
            .unwrap();

        let pass = poll_partition_once(0, 1, memory.as_ref(), &segment, config(), false, NOW_NS)
            .await
            .unwrap();
        assert_eq!(pass.fired, 1);
        let records = segment.read_range(Offset(0), Offset(10)).await.unwrap();
        let kinds: Vec<&str> = records.iter().map(|r| r.event_type.as_str()).collect();
        assert_eq!(kinds, ["inbox.item", "timer.fired"], "{records:?}");
        assert_eq!(records[1].metadata["timer_id"], timer.timer_id);
        assert_eq!(records[0].data, item.data);
    }

    // EVT-76: a hold still waiting at the end of the retention is discarded
    // with a record, not delivered.
    #[tokio::test]
    async fn an_expired_hold_is_discarded_with_a_record() {
        let memory = Arc::new(MemoryWorkStore::new());
        let (timer, _) = put_hold(
            &memory,
            NOW_NS - engine_core::instance_hold::HOLD_RETENTION_NS,
        );
        let segment = MemorySegment::new(0);
        let pass = poll_partition_once(
            0,
            1,
            &FullInbox(memory.clone()),
            &segment,
            config(),
            false,
            NOW_NS,
        )
        .await
        .unwrap();
        assert_eq!(
            pass,
            TimerPass {
                due: 1,
                expired: 1,
                ..TimerPass::default()
            }
        );
        let records = segment.read_range(Offset(0), Offset(1)).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].event_type, "timer.expired");
        assert_eq!(records[0].metadata["timer_id"], timer.timer_id);
        let data: serde_json::Value = serde_json::from_slice(&records[0].data).unwrap();
        assert_eq!(data["reason"], "hold_retention");
        assert_eq!(data["source_id"], "/ingress/github/gh-1:d-1");
        engine_core::journal_contract::validate_append_records(&records).unwrap();
    }

    const EXPIRY_RUN: &str = "61676e35-0000-8000-8000-000000000001";

    /// A paused instance run waiting on `wait-1` with requests `req-1` and
    /// `req-2`, its expiry timer due, and the requests as projected.
    fn waiting_on_expiry(store: &MemoryWorkStore, statuses: &[(&str, &str)]) {
        use engine_core::tool_policy as policy;
        let run = engine_proto::Run {
            project_id: "t1".into(),
            run_id: EXPIRY_RUN.into(),
            component_name: "pr-followup".into(),
            status: "paused".into(),
            input_data: br#"{"conversation_id":"pr-42"}"#.to_vec(),
            ..Default::default()
        };
        store.put_run("t1", EXPIRY_RUN, run.encode_to_vec());
        let requests = vec!["req-1".to_string(), "req-2".to_string()];
        let scheduled =
            policy::approval_expiry_timer("t1", EXPIRY_RUN, "wait-1", &requests, 1_000_000_000, 0)
                .unwrap();
        for op in crate::projections::timers::project(&scheduled, None) {
            if let crate::projections::StoreOp::PutTimer {
                timer_id,
                status,
                fire_at_ns,
                data,
                ..
            } = op
            {
                store.put_timer("t1", &timer_id, &status, fire_at_ns, data);
            }
        }
        for (request_id, status) in statuses {
            store.put_approval(
                "t1",
                request_id,
                engine_proto::Approval {
                    approval_id: request_id.to_string(),
                    run_id: EXPIRY_RUN.into(),
                    project_id: "t1".into(),
                    status: status.to_string(),
                    ..Default::default()
                }
                .encode_to_vec(),
            );
        }
    }

    fn answer(request_id: &str, decision: &str) -> Record {
        use engine_core::tool_policy as policy;
        Record {
            offset: Offset::ZERO,
            project_id: "t1".into(),
            run_id: EXPIRY_RUN.into(),
            event_type: "approval.resolved".into(),
            data: Bytes::from_static(b"{}"),
            timestamp_ns: 1,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: HashMap::from([
                (policy::META_APPROVAL_ID.to_string(), request_id.to_string()),
                (policy::META_DECISION.to_string(), decision.to_string()),
                (
                    policy::META_APPROVAL_KIND.to_string(),
                    policy::APPROVAL_KIND_TOOL_POLICY.to_string(),
                ),
                (policy::META_WAIT_ID.to_string(), "wait-1".to_string()),
            ]),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        }
    }

    async fn appended(segment: &MemorySegment) -> Vec<Record> {
        let tail = segment.tail_offset().await.unwrap();
        segment.read_range(Offset(0), tail).await.unwrap()
    }

    fn expired_ids(records: &[Record]) -> Vec<String> {
        records
            .iter()
            .filter(|record| {
                record.event_type == "approval.resolved"
                    && record.metadata.get("decision").map(String::as_str) == Some("expired")
            })
            .map(|record| record.metadata["approval_id"].clone())
            .collect()
    }

    // PERM-88: at its expiry, each request still waiting ends `expired`, and
    // the run's leader is asked to resume it once, in the timer's batch.
    #[tokio::test]
    async fn an_expiry_ends_the_waits_requests_and_resumes_the_run() {
        let segment = MemorySegment::new(0);
        let store = MemoryWorkStore::new();
        waiting_on_expiry(&store, &[("req-1", "pending"), ("req-2", "pending")]);
        assert_eq!(poll(&segment, &store, 0, 1).await.fired, 1);
        let records = appended(&segment).await;
        let types: Vec<&str> = records.iter().map(|r| r.event_type.as_str()).collect();
        assert_eq!(
            types,
            [
                "timer.fired",
                "approval.resolved",
                "approval.resolved",
                engine_core::instance::INSTANCE_RESUME_REQUESTED_EVENT
            ]
        );
        assert_eq!(expired_ids(&records), ["req-1", "req-2"]);
    }

    // PERM-82: an answer that took a request first wins its slot. The
    // expiry's batch is refused whole while the answer isn't projected, and
    // once it is, the expiry ends only the request left.
    #[tokio::test]
    async fn an_answer_first_is_left_out_of_the_expiry() {
        let segment = MemorySegment::new(0);
        let store = MemoryWorkStore::new();
        waiting_on_expiry(&store, &[("req-1", "pending"), ("req-2", "pending")]);
        segment
            .append_batch(&[answer("req-1", "approved")])
            .await
            .unwrap();

        assert_eq!(poll(&segment, &store, 0, 1).await.fired, 0, "refused");
        assert_eq!(appended(&segment).await.len(), 1, "nothing written");

        waiting_on_expiry(&store, &[("req-1", "approved")]);
        assert_eq!(poll(&segment, &store, 0, 1).await.fired, 1);
        let records = appended(&segment).await;
        assert_eq!(expired_ids(&records), ["req-2"]);
        assert_eq!(
            records
                .iter()
                .filter(|r| r.event_type == engine_core::instance::INSTANCE_RESUME_REQUESTED_EVENT)
                .count(),
            1
        );
    }

    // A wait already answered in full, or a run cancelled first, leaves its
    // timer nothing but to fire.
    #[tokio::test]
    async fn an_expiry_with_nothing_waiting_only_fires() {
        let segment = MemorySegment::new(0);
        let store = MemoryWorkStore::new();
        waiting_on_expiry(&store, &[("req-1", "approved"), ("req-2", "cancelled")]);
        assert_eq!(poll(&segment, &store, 0, 1).await.fired, 1);
        let records = appended(&segment).await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].event_type, "timer.fired");
    }
}
