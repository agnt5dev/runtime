//! The partition processor's hook for a node-local archive index.
//!
//! The index is derived state kept outside the projection store, so the
//! processor only hands it each committed record, in journal order, after the
//! record's projection commit. It never waits on the index for correctness: a
//! hook that falls behind or fails leaves the projection, and so readiness,
//! untouched.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use engine_core::error::{EngineError, EngineResult};
use engine_core::partition_offset::decode_offset;
use engine_core::traits::RecordStream;
use engine_core::types::Record;
use tokio::sync::{watch, Semaphore};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// The first wait before retrying a failed catch-up; it doubles up to
/// [`CATCH_UP_RETRY_MAX`].
const CATCH_UP_RETRY_MIN: Duration = Duration::from_secs(1);
const CATCH_UP_RETRY_MAX: Duration = Duration::from_secs(60);

/// Receives every committed record of a partition, after its projection
/// commit, in journal order.
#[async_trait]
pub trait ArchiveIndexHook: Send + Sync {
    /// The first partition-local offset the index still needs, or `None`
    /// when it has stored nothing for the partition yet.
    fn resume_offset(&self, partition_id: u32) -> Option<u64>;

    /// The index has stored nothing for the partition: start it at
    /// `first_offset`, where the projection resumes, without the records
    /// before it. Those runs were archived before the index existed, and
    /// reading them would replay the partition's whole retained journal.
    fn start_at(&self, partition_id: u32, first_offset: u64);

    /// The journal no longer holds `needed`: it starts at `retained_floor`.
    /// The index can't fill that hole from this journal, so it must stop
    /// answering for the partition.
    fn journal_gap(&self, partition_id: u32, needed: u64, retained_floor: u64);

    /// One committed record at partition-local `offset`. Failures stay inside
    /// the index; the processor carries on either way.
    async fn record_committed(&self, partition_id: u32, offset: u64, record: &Record);

    /// Whether the index is loading a copy of itself and takes no records
    /// until [`loaded`](Self::loaded). The processor then holds its records
    /// back, as for an index behind it, and reads them again from the
    /// journal once the load ends.
    fn loading(&self) -> bool {
        false
    }

    /// Wait until no load is under way. `true` when the load left the
    /// index with a copy's offsets: a partition it has no offset for then
    /// reads its journal from the start, rather than starting where the
    /// projection resumes.
    async fn loaded(&self) -> bool {
        false
    }
}

/// Where an [`ArchiveIndexCatchUp`] stands.
#[derive(Debug, Clone, Copy)]
struct Handover {
    /// The highest offset the projection has committed; `None` before the
    /// first.
    committed_through: Option<u64>,
    /// Once the catch-up has fed the hook everything below it, the offset
    /// from which the processor feeds the hook itself. `None` until then.
    live_from: Option<u64>,
}

/// The journal a catch-up reads, opened at the first offset the hook needs.
pub enum CatchUpJournal {
    Open(RecordStream),
    /// The journal no longer holds that offset. The opener has told the
    /// hook ([`ArchiveIndexHook::journal_gap`]), so the catch-up stops.
    Trimmed,
}

/// How a background catch-up ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpOutcome {
    /// The hook holds every record through the projection's position and
    /// the processor feeds it again.
    CaughtUp { records: u64 },
    /// The journal no longer holds what the hook needs; it stays behind.
    Trimmed,
    /// The attempt ended first.
    Cancelled,
}

/// Wraps a hook whose index is behind where the projection resumes, so the
/// processor replays without waiting for it.
///
/// The processor feeds this in place of the hook. Until the catch-up hands
/// over, the records it commits are held back from the hook, and
/// [`run`](Self::run), in the background once replay is done, feeds the hook
/// from the journal instead: what it lacked, then what the processor
/// committed meanwhile. It stops at the projection's position, and the
/// processor carries on from the next record. So the hook still gets each
/// record once, in journal order, after its projection commit. Nothing is
/// buffered: held-back records are read again from the journal.
pub struct ArchiveIndexCatchUp {
    hook: Arc<dyn ArchiveIndexHook>,
    state: watch::Sender<Handover>,
}

impl ArchiveIndexCatchUp {
    /// `projection_start` is the first offset the processor will commit,
    /// past the first offset the hook needs.
    pub fn new(hook: Arc<dyn ArchiveIndexHook>, projection_start: u64) -> Arc<Self> {
        Arc::new(Self {
            hook,
            state: watch::Sender::new(Handover {
                committed_through: projection_start.checked_sub(1),
                live_from: None,
            }),
        })
    }

    /// Catch the hook up in the background:
    /// 1. wait until the projection has committed every record below
    ///    `replay_target`, so reading history never competes with replay;
    /// 2. hand over at once when the hook already holds everything the
    ///    projection has committed, as for a partition with no records since
    ///    the index's export;
    /// 3. otherwise take a permit from `permits`, which bounds how many
    ///    partitions on the node read history at once while it serves;
    /// 4. read the journal from the first offset the hook needs, opened by
    ///    `open`, until the catch-up reaches the projection, and hand over
    ///    there, letting the permit go.
    ///
    /// No catch-up holds a permit while it waits for a new record: an idle
    /// partition holding the only one would keep every other partition's
    /// index behind, and the index answers only once all are current.
    ///
    /// A failed read is retried, with backoff, from where the hook got to,
    /// so one transient error doesn't leave the index behind until a
    /// restart.
    pub async fn run<F, Fut>(
        &self,
        partition_id: u32,
        replay_target: u64,
        permits: &Semaphore,
        open: F,
        cancel: &CancellationToken,
    ) -> CatchUpOutcome
    where
        F: Fn(u64) -> Fut,
        Fut: Future<Output = EngineResult<CatchUpJournal>>,
    {
        if !self.wait_for_replay(replay_target, cancel).await {
            return CatchUpOutcome::Cancelled;
        }
        let started_at = Instant::now();
        let mut waited = Duration::ZERO;
        let mut first_from = None;
        let mut fed = 0u64;
        let mut retry_in = CATCH_UP_RETRY_MIN;
        // The permit bounds history reads only, so it is taken once there is
        // history to read, let go during a failed read's backoff, and goes
        // when the catch-up returns.
        let mut permit = None;
        loop {
            // Where the hook got to, which a failed try moves forward. A
            // hook with nothing stored for the partition holds none of its
            // history, so it reads the journal from the start.
            let from = self.hook.resume_offset(partition_id).unwrap_or(0);
            let first_from = *first_from.get_or_insert(from);
            // Nothing committed is missing from the hook, so hand over now.
            // Reading the journal here would wait on its tail for the next
            // record, holding the permit for as long as the partition stays
            // idle. The check runs under the processor's hold-back lock: a
            // record committed before it is read below, one after it is fed
            // by the processor.
            if self.hand_over_if(
                |committed_through| committed_through.is_none_or(|through| from > through),
                from,
            ) {
                return caught_up(partition_id, first_from, fed, started_at, waited);
            }
            // No need to check again once the permit is held: only this
            // catch-up moves the hook, and the projection only moves on, so
            // a partition with something to read still has it.
            if permit.is_none() {
                let asked_at = Instant::now();
                permit = tokio::select! {
                    _ = cancel.cancelled() => return CatchUpOutcome::Cancelled,
                    acquired = permits.acquire() => match acquired {
                        Ok(acquired) => Some(acquired),
                        Err(_) => return CatchUpOutcome::Cancelled,
                    },
                };
                waited += asked_at.elapsed();
            }
            let through = self.state.borrow().committed_through;
            info!(
                partition_id,
                from,
                through = ?through,
                records = through.map_or(0, |through| through.saturating_add(1).saturating_sub(from)),
                "Archive index catching up on the journal in the background"
            );
            // Opening may read object storage; an attempt that ended stops
            // waiting for it.
            let opened = tokio::select! {
                biased;
                _ = cancel.cancelled() => return CatchUpOutcome::Cancelled,
                opened = open(from) => opened,
            };
            let result = match opened {
                Ok(CatchUpJournal::Open(stream)) => {
                    self.feed_history(partition_id, stream, &mut fed, cancel)
                        .await
                }
                Ok(CatchUpJournal::Trimmed) => return CatchUpOutcome::Trimmed,
                Err(error) => Err(error),
            };
            match result {
                Ok(true) => return caught_up(partition_id, first_from, fed, started_at, waited),
                Ok(false) => {
                    debug!(
                        partition_id,
                        records = fed,
                        "archive index catch-up cancelled"
                    );
                    return CatchUpOutcome::Cancelled;
                }
                Err(error) => {
                    warn!(
                        partition_id,
                        from,
                        records = fed,
                        %error,
                        retry_in_ms = retry_in.as_millis() as u64,
                        "Archive index catch-up failed; retrying from where it got to"
                    );
                    // A read that keeps failing, say on a record that never
                    // decodes, must not keep the node's other partitions
                    // from their catch-ups while it backs off.
                    drop(permit.take());
                    tokio::select! {
                        _ = cancel.cancelled() => return CatchUpOutcome::Cancelled,
                        _ = tokio::time::sleep(retry_in) => {}
                    }
                    retry_in = (retry_in * 2).min(CATCH_UP_RETRY_MAX);
                }
            }
        }
    }

    /// Wait until the projection has committed every record below
    /// `replay_target`. Returns `false` when cancelled.
    async fn wait_for_replay(&self, replay_target: u64, cancel: &CancellationToken) -> bool {
        let mut state = self.state.subscribe();
        tokio::select! {
            _ = cancel.cancelled() => false,
            reached = state.wait_for(|state| state.committed_through.map_or(0, |through| through.saturating_add(1)) >= replay_target) => reached.is_ok(),
        }
    }

    /// Feed the hook `stream`, which starts at the first offset it needs,
    /// until it reaches the projection, then hand the hook to the processor
    /// and return `true`; `false` when cancelled first. Counts into `fed`.
    async fn feed_history(
        &self,
        partition_id: u32,
        mut stream: RecordStream,
        fed: &mut u64,
        cancel: &CancellationToken,
    ) -> EngineResult<bool> {
        loop {
            // Cancellation first, so an attempt that ended stops feeding even
            // while its journal still has records ready.
            let item = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(false),
                item = stream.next() => item,
            };
            let record = match item {
                Some(record) => record?,
                None => {
                    return Err(EngineError::Storage(format!(
                        "partition {partition_id} journal ended before the archive index caught up"
                    )))
                }
            };
            let (_, offset) = decode_offset(record.offset);
            // The projection hasn't committed this record yet, so the
            // processor will hand it over after it does.
            if self.hand_over_if(
                |committed_through| committed_through.is_none_or(|through| offset > through),
                offset,
            ) {
                return Ok(true);
            }
            self.hook
                .record_committed(partition_id, offset, &record)
                .await;
            *fed += 1;
            // Caught up with the projection: the processor takes the next one.
            if self.hand_over_if(
                |committed_through| committed_through.is_some_and(|through| offset >= through),
                offset.saturating_add(1),
            ) {
                return Ok(true);
            }
        }
    }

    /// Hand the hook to the processor from `live_from` if `ready` holds for
    /// the projection's committed offset, checked under the same lock the
    /// processor holds back records under, so no record falls between.
    fn hand_over_if(&self, ready: impl FnOnce(Option<u64>) -> bool, live_from: u64) -> bool {
        self.state.send_if_modified(|state| {
            if state.live_from.is_none() && ready(state.committed_through) {
                state.live_from = Some(live_from);
                true
            } else {
                false
            }
        })
    }
}

/// Log a hand-over and return its outcome. `elapsed_ms` runs from the end
/// of replay to the hand-over: `waited_ms` of it waiting for a permit, and
/// `read_ms` reading the journal, backoff included.
fn caught_up(
    partition_id: u32,
    from: u64,
    records: u64,
    started_at: Instant,
    waited: Duration,
) -> CatchUpOutcome {
    let elapsed = started_at.elapsed();
    info!(
        partition_id,
        from,
        records,
        waited_ms = waited.as_millis() as u64,
        read_ms = elapsed.saturating_sub(waited).as_millis() as u64,
        elapsed_ms = elapsed.as_millis() as u64,
        "Archive index caught up with the projection"
    );
    CatchUpOutcome::CaughtUp { records }
}

#[async_trait]
impl ArchiveIndexHook for ArchiveIndexCatchUp {
    fn resume_offset(&self, partition_id: u32) -> Option<u64> {
        self.hook.resume_offset(partition_id)
    }

    fn start_at(&self, partition_id: u32, first_offset: u64) {
        self.hook.start_at(partition_id, first_offset);
    }

    fn journal_gap(&self, partition_id: u32, needed: u64, retained_floor: u64) {
        self.hook.journal_gap(partition_id, needed, retained_floor);
    }

    fn loading(&self) -> bool {
        self.hook.loading()
    }

    async fn loaded(&self) -> bool {
        self.hook.loaded().await
    }

    async fn record_committed(&self, partition_id: u32, offset: u64, record: &Record) {
        let mut feed = false;
        self.state.send_if_modified(|state| match state.live_from {
            Some(live_from) => {
                feed = offset >= live_from;
                false
            }
            None if state
                .committed_through
                .is_none_or(|through| offset > through) =>
            {
                state.committed_through = Some(offset);
                true
            }
            None => false,
        });
        if feed {
            self.hook
                .record_committed(partition_id, offset, record)
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// Records what it is fed. Its resume offset follows what it was fed,
    /// as the archive index's in-memory applied offset does.
    struct Recorder {
        seen: Mutex<Vec<u64>>,
        stored: Option<u64>,
        /// Feeding this offset waits until it is released.
        block_at: Option<u64>,
        release: watch::Sender<bool>,
        gaps: Mutex<Vec<(u64, u64)>>,
    }

    impl Recorder {
        fn new(stored: u64) -> Arc<Self> {
            Self::blocking_at(stored, None)
        }

        /// A hook that has stored nothing for the partition.
        fn empty() -> Arc<Self> {
            Arc::new(Self {
                seen: Mutex::new(Vec::new()),
                stored: None,
                block_at: None,
                release: watch::Sender::new(false),
                gaps: Mutex::new(Vec::new()),
            })
        }

        fn blocking_at(stored: u64, block_at: Option<u64>) -> Arc<Self> {
            Arc::new(Self {
                seen: Mutex::new(Vec::new()),
                stored: Some(stored),
                block_at,
                release: watch::Sender::new(false),
                gaps: Mutex::new(Vec::new()),
            })
        }

        fn seen(&self) -> Vec<u64> {
            self.seen.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ArchiveIndexHook for Recorder {
        fn resume_offset(&self, _partition_id: u32) -> Option<u64> {
            self.seen
                .lock()
                .unwrap()
                .last()
                .map(|last| last + 1)
                .or(self.stored)
        }
        fn start_at(&self, _partition_id: u32, _first_offset: u64) {}
        fn journal_gap(&self, _partition_id: u32, needed: u64, retained_floor: u64) {
            self.gaps.lock().unwrap().push((needed, retained_floor));
        }
        async fn record_committed(&self, _partition_id: u32, offset: u64, _record: &Record) {
            if Some(offset) == self.block_at {
                let _ = self
                    .release
                    .subscribe()
                    .wait_for(|released| *released)
                    .await;
            }
            self.seen.lock().unwrap().push(offset);
        }
    }

    fn record(local: u64) -> Record {
        Record {
            offset: engine_core::partition_offset::encode_offset(3, local).unwrap(),
            project_id: "p".into(),
            run_id: "r".into(),
            event_type: "run.started".into(),
            data: Bytes::new(),
            timestamp_ns: 0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: HashMap::new(),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        }
    }

    /// Partition 3's journal from `from`; a live tail never ends.
    fn journal(from: u64) -> RecordStream {
        Box::pin(tokio_stream::iter((from..).map(|local| Ok(record(local)))))
    }

    async fn open_journal(from: u64) -> EngineResult<CatchUpJournal> {
        Ok(CatchUpJournal::Open(journal(from)))
    }

    async fn commit(catch_up: &ArchiveIndexCatchUp, offsets: std::ops::RangeInclusive<u64>) {
        for offset in offsets {
            catch_up.record_committed(3, offset, &record(offset)).await;
        }
    }

    fn one_permit() -> Semaphore {
        Semaphore::new(1)
    }

    #[tokio::test]
    async fn the_processor_commits_without_the_hook_until_the_catch_up_reaches_it() {
        // The index needs 4 onward; the projection resumes at 8.
        let hook = Recorder::new(4);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        commit(&catch_up, 8..=10).await;
        assert!(hook.seen().is_empty(), "held back, not waited on");

        let outcome = catch_up
            .run(
                3,
                11,
                &one_permit(),
                open_journal,
                &CancellationToken::new(),
            )
            .await;
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 7 }, "4..=10");
        commit(&catch_up, 9..=12).await;
        assert_eq!(hook.seen(), (4..=12).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn records_the_processor_commits_while_the_catch_up_feeds_are_neither_lost_nor_doubled() {
        let hook = Recorder::blocking_at(4, Some(6));
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        let cancel = CancellationToken::new();
        let running = {
            let catch_up = catch_up.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move {
                catch_up
                    .run(3, 8, &one_permit(), open_journal, &cancel)
                    .await
            })
        };
        // The catch-up is stuck feeding 6 while the projection moves to 11.
        while hook.seen() != vec![4, 5] {
            tokio::task::yield_now().await;
        }
        commit(&catch_up, 8..=11).await;
        hook.release.send_replace(true);
        assert_eq!(
            running.await.unwrap(),
            CatchUpOutcome::CaughtUp { records: 8 },
            "4..=11: it follows the projection past where it started"
        );
        commit(&catch_up, 12..=13).await;
        assert_eq!(hook.seen(), (4..=13).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_hook_with_nothing_stored_reads_the_journal_from_its_start() {
        // A projection starting at 0: nothing is committed yet, so offset 0
        // is not taken for committed.
        let hook = Recorder::empty();
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 0);
        commit(&catch_up, 0..=2).await;
        assert!(hook.seen().is_empty(), "held back");
        let outcome = catch_up
            .run(3, 3, &one_permit(), open_journal, &CancellationToken::new())
            .await;
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 3 });
        commit(&catch_up, 3..=4).await;
        assert_eq!(hook.seen(), (0..=4).collect::<Vec<_>>());

        // With nothing committed at all it hands over at once.
        let hook = Recorder::empty();
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 0);
        let outcome = catch_up
            .run(3, 0, &one_permit(), open_journal, &CancellationToken::new())
            .await;
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 0 });
        commit(&catch_up, 0..=1).await;
        assert_eq!(hook.seen(), vec![0, 1]);
    }

    #[tokio::test]
    async fn the_catch_up_waits_for_replay_and_for_a_permit() {
        let hook = Recorder::new(5);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        let permits = Arc::new(Semaphore::new(0));
        let running = {
            let catch_up = catch_up.clone();
            let permits = permits.clone();
            tokio::spawn(async move {
                catch_up
                    .run(3, 10, &permits, open_journal, &CancellationToken::new())
                    .await
            })
        };
        commit(&catch_up, 8..=8).await;
        tokio::task::yield_now().await;
        assert!(hook.seen().is_empty(), "replay hasn't reached 9 yet");
        commit(&catch_up, 9..=9).await;
        tokio::task::yield_now().await;
        assert!(hook.seen().is_empty(), "another partition holds the permit");
        permits.add_permits(1);
        assert_eq!(
            running.await.unwrap(),
            CatchUpOutcome::CaughtUp { records: 5 }
        );
        assert_eq!(hook.seen(), (5..=9).collect::<Vec<_>>());
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_read_is_retried_from_where_the_hook_got_to() {
        let hook = Recorder::new(4);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 10);
        let opened = Arc::new(Mutex::new(Vec::new()));
        let open = |from: u64| {
            let opened = opened.clone();
            async move {
                let tries = {
                    let mut opened = opened.lock().unwrap();
                    opened.push(from);
                    opened.len()
                };
                match tries {
                    1 => Err(EngineError::Storage("object store unavailable".into())),
                    // Ends after two records, as a journal read that breaks.
                    2 => Ok(CatchUpJournal::Open(Box::pin(tokio_stream::iter(
                        [4, 5].map(|local| Ok(record(local))),
                    )) as RecordStream)),
                    _ => Ok(CatchUpJournal::Open(journal(from))),
                }
            }
        };
        let outcome = catch_up
            .run(3, 10, &one_permit(), open, &CancellationToken::new())
            .await;
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 6 });
        assert_eq!(*opened.lock().unwrap(), vec![4, 4, 6]);
        assert_eq!(hook.seen(), (4..=9).collect::<Vec<_>>());
        commit(&catch_up, 10..=10).await;
        assert_eq!(hook.seen().last(), Some(&10));
    }

    #[tokio::test]
    async fn a_trimmed_journal_stops_the_catch_up_and_keeps_the_hook_held_back() {
        let hook = Recorder::new(4);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        let trimmed = |from: u64| {
            let hook = hook.clone();
            async move {
                hook.journal_gap(3, from, 6);
                Ok(CatchUpJournal::Trimmed)
            }
        };
        let outcome = catch_up
            .run(3, 8, &one_permit(), trimmed, &CancellationToken::new())
            .await;
        assert_eq!(outcome, CatchUpOutcome::Trimmed);
        assert_eq!(*hook.gaps.lock().unwrap(), vec![(4, 6)]);
        commit(&catch_up, 8..=9).await;
        assert!(hook.seen().is_empty(), "no hole: nothing past the gap");
    }

    /// Partition 3's committed tail from `from`: the records through
    /// `through`, then nothing until a new record commits, which in these
    /// tests never happens.
    fn idle_tail(from: u64, through: u64) -> RecordStream {
        Box::pin(
            tokio_stream::iter((from..=through).map(|local| Ok(record(local))))
                .chain(tokio_stream::pending()),
        )
    }

    /// Wait until `running` has finished or holds the only permit.
    async fn until_finished_or_holding(
        running: &tokio::task::JoinHandle<CatchUpOutcome>,
        permits: &Semaphore,
    ) {
        // Bounded, so a catch-up that never gets this far fails the test
        // rather than hanging it.
        for _ in 0..10_000 {
            if running.is_finished() || permits.available_permits() == 0 {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("the catch-up neither finished nor took the permit");
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_partition_hands_over_at_once_and_never_blocks_other_partitions() {
        let permits = Arc::new(Semaphore::new(1));
        // Partition 0 after an export load: the index has everything through
        // 7, the projection too, and no new record arrives.
        let idle_hook = Recorder::new(8);
        let idle = ArchiveIndexCatchUp::new(idle_hook.clone(), 8);
        let opened = Arc::new(Mutex::new(Vec::new()));
        let idle_running = {
            let (idle, permits, opened) = (idle.clone(), permits.clone(), opened.clone());
            tokio::spawn(async move {
                let open = |from: u64| {
                    opened.lock().unwrap().push(from);
                    async move { Ok(CatchUpJournal::Open(idle_tail(from, 7))) }
                };
                idle.run(3, 8, &permits, open, &CancellationToken::new())
                    .await
            })
        };
        until_finished_or_holding(&idle_running, &permits).await;

        // A busy partition behind the projection must still catch up.
        let busy_hook = Recorder::new(4);
        let busy = ArchiveIndexCatchUp::new(busy_hook.clone(), 8);
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            busy.run(3, 8, &permits, open_journal, &CancellationToken::new()),
        )
        .await
        .expect("the idle partition must not hold the only permit");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 4 });
        assert_eq!(busy_hook.seen(), (4..=7).collect::<Vec<_>>());

        assert_eq!(
            idle_running.await.unwrap(),
            CatchUpOutcome::CaughtUp { records: 0 }
        );
        assert!(
            opened.lock().unwrap().is_empty(),
            "nothing to catch up, so no journal read"
        );
        // The processor feeds the idle partition's next record itself.
        commit(&idle, 8..=9).await;
        assert_eq!(idle_hook.seen(), vec![8, 9]);
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_partition_waiting_behind_a_busy_one_hands_over_without_the_permit() {
        // Another partition holds the only permit for a long history read.
        let permits = Semaphore::new(0);
        let hook = Recorder::new(8);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            catch_up.run(3, 8, &permits, open_journal, &CancellationToken::new()),
        )
        .await
        .expect("an idle partition needs no permit");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 0 });
        commit(&catch_up, 8..=8).await;
        assert_eq!(hook.seen(), vec![8]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_partition_with_nothing_committed_hands_over_without_the_permit() {
        let permits = Semaphore::new(0);
        let hook = Recorder::empty();
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 0);
        let tail = |from: u64| async move { Ok(CatchUpJournal::Open(idle_tail(from, 0))) };
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            catch_up.run(3, 0, &permits, tail, &CancellationToken::new()),
        )
        .await
        .expect("nothing committed, so nothing to read");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 0 });
        commit(&catch_up, 0..=1).await;
        assert_eq!(hook.seen(), vec![0, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_index_ahead_of_the_projection_hands_over_where_it_got_to() {
        // A load left the index at 12 while the projection resumes at 8.
        let permits = Semaphore::new(0);
        let hook = Recorder::new(12);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            catch_up.run(3, 8, &permits, open_journal, &CancellationToken::new()),
        )
        .await
        .expect("nothing to read");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 0 });
        commit(&catch_up, 8..=13).await;
        assert_eq!(hook.seen(), vec![12, 13], "what it holds is not fed again");
    }

    #[tokio::test(start_paused = true)]
    async fn a_partition_whose_read_keeps_failing_lets_another_catch_up() {
        let permits = Arc::new(Semaphore::new(1));
        let failing_hook = Recorder::new(4);
        let failing = ArchiveIndexCatchUp::new(failing_hook.clone(), 8);
        let cancel = CancellationToken::new();
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let failing_running = {
            let (failing, permits, cancel, reads) = (
                failing.clone(),
                permits.clone(),
                cancel.clone(),
                reads.clone(),
            );
            tokio::spawn(async move {
                // A record that never decodes: every read fails at once.
                let open = |_from: u64| {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    async move {
                        Ok(CatchUpJournal::Open(Box::pin(tokio_stream::iter([Err(
                            EngineError::Storage("record does not decode".into()),
                        )]))
                            as RecordStream))
                    }
                };
                failing.run(3, 8, &permits, open, &cancel).await
            })
        };
        // Its first read has failed and it is backing off.
        for _ in 0..10_000 {
            if reads.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);

        let other_hook = Recorder::new(2);
        let other = ArchiveIndexCatchUp::new(other_hook.clone(), 6);
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            other.run(3, 6, &permits, open_journal, &CancellationToken::new()),
        )
        .await
        .expect("a failing read must not keep the permit through its backoff");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 4 });
        assert!(!failing_running.is_finished(), "it keeps retrying");
        cancel.cancel();
        assert_eq!(failing_running.await.unwrap(), CatchUpOutcome::Cancelled);
        assert!(failing_hook.seen().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_stops_the_catch_up_while_it_opens_the_journal() {
        let hook = Recorder::new(4);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        let cancel = CancellationToken::new();
        let never_opens = |_from: u64| std::future::pending::<EngineResult<CatchUpJournal>>();
        let running = {
            let (catch_up, cancel) = (catch_up.clone(), cancel.clone());
            tokio::spawn(async move {
                catch_up
                    .run(3, 8, &one_permit(), never_opens, &cancel)
                    .await
            })
        };
        tokio::task::yield_now().await;
        cancel.cancel();
        let outcome = tokio::time::timeout(Duration::from_secs(600), running)
            .await
            .expect("cancelling ends the wait for the journal")
            .unwrap();
        assert_eq!(outcome, CatchUpOutcome::Cancelled);
    }

    /// A hook whose first resume-offset read lets the processor commit the
    /// next record, so it lands between the catch-up reading where the hook
    /// got to and checking whether anything is left to read.
    struct CommitsOnResume {
        inner: Arc<Recorder>,
        catch_up: std::sync::OnceLock<std::sync::Weak<ArchiveIndexCatchUp>>,
        commit: u64,
        fired: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl ArchiveIndexHook for CommitsOnResume {
        fn resume_offset(&self, partition_id: u32) -> Option<u64> {
            let resume = self.inner.resume_offset(partition_id);
            if !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let catch_up = self.catch_up.get().and_then(std::sync::Weak::upgrade);
                let catch_up = catch_up.expect("catch-up set before it runs");
                // Held back, so the commit never waits on the hook.
                futures_util::FutureExt::now_or_never(catch_up.record_committed(
                    partition_id,
                    self.commit,
                    &record(self.commit),
                ))
                .expect("a held-back commit doesn't wait");
            }
            resume
        }
        fn start_at(&self, partition_id: u32, first_offset: u64) {
            self.inner.start_at(partition_id, first_offset);
        }
        fn journal_gap(&self, partition_id: u32, needed: u64, retained_floor: u64) {
            self.inner.journal_gap(partition_id, needed, retained_floor);
        }
        async fn record_committed(&self, partition_id: u32, offset: u64, record: &Record) {
            self.inner
                .record_committed(partition_id, offset, record)
                .await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_record_committed_as_an_idle_partition_hands_over_is_fed_once() {
        // The record lands just before the check: the catch-up reads it from
        // the journal and hands over after it.
        let recorder = Recorder::new(8);
        let hook = Arc::new(CommitsOnResume {
            inner: recorder.clone(),
            catch_up: std::sync::OnceLock::new(),
            commit: 8,
            fired: std::sync::atomic::AtomicBool::new(false),
        });
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        hook.catch_up.set(Arc::downgrade(&catch_up)).unwrap();
        let tail = |from: u64| async move { Ok(CatchUpJournal::Open(idle_tail(from, 8))) };
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            catch_up.run(3, 8, &one_permit(), tail, &CancellationToken::new()),
        )
        .await
        .expect("the record is in the journal");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 1 });
        commit(&catch_up, 8..=9).await;
        assert_eq!(recorder.seen(), vec![8, 9], "8 once, from the journal");

        // The record lands just after the check: the processor feeds it.
        let recorder = Recorder::new(8);
        let catch_up = ArchiveIndexCatchUp::new(recorder.clone(), 8);
        let tail = |from: u64| async move { Ok(CatchUpJournal::Open(idle_tail(from, 7))) };
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            catch_up.run(3, 8, &one_permit(), tail, &CancellationToken::new()),
        )
        .await
        .expect("nothing to read");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 0 });
        commit(&catch_up, 8..=9).await;
        assert_eq!(recorder.seen(), vec![8, 9], "8 once, from the processor");
    }

    #[tokio::test(start_paused = true)]
    async fn a_partition_that_reads_its_history_then_reaches_an_idle_tail_lets_the_permit_go() {
        let permits = Arc::new(Semaphore::new(1));
        // The index needs 4..=7; the projection stops at 7 and the
        // partition then goes idle.
        let first_hook = Recorder::new(4);
        let first = ArchiveIndexCatchUp::new(first_hook.clone(), 8);
        let first_running = {
            let (first, permits) = (first.clone(), permits.clone());
            tokio::spawn(async move {
                let tail = |from: u64| async move { Ok(CatchUpJournal::Open(idle_tail(from, 7))) };
                first
                    .run(3, 8, &permits, tail, &CancellationToken::new())
                    .await
            })
        };
        until_finished_or_holding(&first_running, &permits).await;

        let second_hook = Recorder::new(2);
        let second = ArchiveIndexCatchUp::new(second_hook.clone(), 6);
        let outcome = tokio::time::timeout(
            Duration::from_secs(600),
            second.run(3, 6, &permits, open_journal, &CancellationToken::new()),
        )
        .await
        .expect("a caught-up partition must not keep the permit");
        assert_eq!(outcome, CatchUpOutcome::CaughtUp { records: 4 });
        assert_eq!(
            first_running.await.unwrap(),
            CatchUpOutcome::CaughtUp { records: 4 }
        );
        assert_eq!(first_hook.seen(), (4..=7).collect::<Vec<_>>());
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn cancelling_stops_the_catch_up_before_and_during_its_read() {
        // Before: replay never finishes.
        let hook = Recorder::new(4);
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 8);
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert_eq!(
            catch_up
                .run(3, 9, &one_permit(), open_journal, &cancel)
                .await,
            CatchUpOutcome::Cancelled
        );
        assert!(hook.seen().is_empty());

        // During: the journal always has records ready.
        let hook = Recorder::blocking_at(4, Some(6));
        let catch_up = ArchiveIndexCatchUp::new(hook.clone(), 100);
        let cancel = CancellationToken::new();
        let running = {
            let catch_up = catch_up.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move {
                catch_up
                    .run(3, 100, &one_permit(), open_journal, &cancel)
                    .await
            })
        };
        while hook.seen() != vec![4, 5] {
            tokio::task::yield_now().await;
        }
        cancel.cancel();
        hook.release.send_replace(true);
        assert_eq!(running.await.unwrap(), CatchUpOutcome::Cancelled);
        assert_eq!(hook.seen(), vec![4, 5, 6], "nothing after the cancel");
    }
}
