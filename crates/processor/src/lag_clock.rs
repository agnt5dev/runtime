//! Shared per-node replication-lag clock.
//!
//! The partition processor stamps `last_applied_record_ts_ms` on every
//! record it tails. The service reads it on each `list_runs` call and
//! reports `now − last_applied_ts` as `replication_lag_ms` on the
//! response.
//!
//! The runs list is eventually consistent (replication lag — typically a few ms in
//! healthy HA), and clients render a staleness banner above some
//! threshold instead of the runtime trying to hide the lag.
//!
//! # Why a shared atomic vs. an OTel gauge read
//!
//! OTel gauges write-only; reading back the last value isn't part of
//! the API. Wrapping a shared `AtomicI64` keeps the read path
//! lock-free (single load) and side-steps a metrics-registry round
//! trip per RPC. The OTel `processor_lag` gauges are a different
//! signal: per-partition lag behind the segment tail, sampled on a
//! timer (see `processor_lag`).

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

/// Wall-clock timestamp (ms since epoch) of the most recent record
/// the local node has applied. `0` means "no record applied yet" and
/// is the safe default — callers report `replication_lag_ms = 0`
/// rather than `now_ms` (which would alarm) until the first record
/// lands.
#[derive(Clone, Default, Debug)]
pub struct LagClock(Arc<AtomicI64>, AppliedOffsets);

/// The newest offset each local partition has committed to the store, for
/// reads that must see a write: a read waits until its partition is applied
/// through the offset the write returned.
#[derive(Clone, Default, Debug)]
struct AppliedOffsets(Arc<std::sync::RwLock<std::collections::HashMap<u32, Arc<AtomicU64>>>>);

impl LagClock {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `partition_id` has committed the record at `offset` (the
    /// journal's encoded offset). Called after the projection commit, so a
    /// reader that sees the offset sees the record's writes.
    pub fn record_applied_offset(&self, partition_id: u32, offset: u64) {
        let (_, local) =
            engine_core::partition_offset::decode_offset(engine_core::types::Offset(offset));
        let slot = self
            .1
             .0
            .read()
            .ok()
            .and_then(|slots| slots.get(&partition_id).cloned());
        let slot = match slot {
            Some(slot) => slot,
            None => match self.1 .0.write() {
                Ok(mut slots) => slots.entry(partition_id).or_default().clone(),
                Err(_) => return,
            },
        };
        slot.fetch_max(local + 1, Ordering::Release);
    }

    /// Start `partition_id` at the local offset its processor resumes from:
    /// everything below it was committed before this process started. The
    /// offsets live only in memory, so without this an idle partition
    /// would look unapplied after a restart until its next record.
    pub fn seed_applied_through(&self, partition_id: u32, local_exclusive: u64) {
        if let Ok(mut slots) = self.1 .0.write() {
            slots
                .entry(partition_id)
                .or_default()
                .fetch_max(local_exclusive, Ordering::Release);
        }
    }

    /// How far `partition_id` is committed, as the exclusive local offset:
    /// every record below it is visible in the store. Zero before its first
    /// record.
    pub fn applied_through(&self, partition_id: u32) -> u64 {
        self.1
             .0
            .read()
            .ok()
            .and_then(|slots| {
                slots
                    .get(&partition_id)
                    .map(|slot| slot.load(Ordering::Acquire))
            })
            .unwrap_or(0)
    }

    /// Like [`applied_through`](Self::applied_through), but `None` until
    /// the partition's processor has started and seeded it. Something
    /// compared with the projection must not take "nothing seen yet" for
    /// "nothing committed": a processor still waiting to replay hasn't said
    /// how far its projection is.
    pub fn applied_through_if_known(&self, partition_id: u32) -> Option<u64> {
        self.1 .0.read().ok().and_then(|slots| {
            slots
                .get(&partition_id)
                .map(|slot| slot.load(Ordering::Acquire))
        })
    }

    /// Update the last-applied timestamp. Called by the partition
    /// processor after a record is projected. `record_ts_ms` is the
    /// record's own timestamp (not `now`), so the lag the service
    /// computes reflects "how stale the data actually is" rather than
    /// "when did the last tick happen."
    ///
    /// Uses `Relaxed` ordering: the value is monotonically increasing
    /// in the common case, and a single read returning a slightly
    /// stale value is harmless (the next call updates it). No CAS,
    /// no memory fencing.
    pub fn record_applied(&self, record_ts_ms: i64) {
        self.0.store(record_ts_ms, Ordering::Relaxed);
    }

    /// Read the last-applied timestamp. Caller computes
    /// `now_ms - last_applied_ms` to get the lag. Returns `0` when no
    /// record has been applied yet.
    pub fn last_applied_ms(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Compute lag against `now_ms`. Returns `0` when the clock is
    /// unset (no records applied yet) or when `now_ms` is somehow
    /// behind the recorded timestamp (clock skew).
    pub fn lag_ms(&self, now_ms: i64) -> i64 {
        let last = self.last_applied_ms();
        if last == 0 {
            return 0;
        }
        (now_ms - last).max(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restarted_partition_starts_where_it_resumes() {
        let clock = LagClock::default();
        clock.seed_applied_through(2, 41);
        assert_eq!(clock.applied_through(2), 41);
        assert_eq!(clock.applied_through(1), 0);
        // Seeded at zero is known; never seeded is not.
        clock.seed_applied_through(3, 0);
        assert_eq!(clock.applied_through_if_known(3), Some(0));
        assert_eq!(clock.applied_through_if_known(1), None);
        assert_eq!(clock.applied_through_if_known(2), Some(41));
        // A record below the seed doesn't move it back.
        clock.record_applied_offset(
            2,
            engine_core::partition_offset::encode_offset(2, 7)
                .unwrap()
                .0,
        );
        assert_eq!(clock.applied_through(2), 41);
    }

    #[test]
    fn applied_offsets_are_per_partition_and_only_move_forward() {
        let clock = LagClock::new();
        let at = |partition, local| {
            engine_core::partition_offset::encode_offset(partition, local)
                .unwrap()
                .0
        };
        assert_eq!(clock.applied_through(3), 0);
        clock.record_applied_offset(3, at(3, 10));
        clock.clone().record_applied_offset(3, at(3, 7));
        clock.record_applied_offset(4, at(4, 0));
        assert_eq!(clock.applied_through(3), 11);
        assert_eq!(clock.applied_through(4), 1);
    }

    #[test]
    fn unset_lag_is_zero() {
        let clock = LagClock::new();
        assert_eq!(clock.last_applied_ms(), 0);
        assert_eq!(clock.lag_ms(1_000_000), 0);
    }

    #[test]
    fn lag_tracks_now_minus_last_applied() {
        let clock = LagClock::new();
        clock.record_applied(100_000);
        assert_eq!(clock.lag_ms(150_000), 50_000);
    }

    #[test]
    fn lag_clamps_clock_skew_to_zero() {
        // Defensive: if the recorded ts is somehow ahead of `now`
        // (clocks disagreed across processes), the lag clamps to 0
        // rather than wrapping into a huge value.
        let clock = LagClock::new();
        clock.record_applied(200_000);
        assert_eq!(clock.lag_ms(100_000), 0);
    }

    #[test]
    fn last_applied_overwrite_takes_latest_value() {
        // Producers may stamp ts out of order in tests; the clock
        // simply takes the latest store. Callers don't depend on
        // monotonicity (lag computation is `now - last`, where any
        // stale `last` just over-estimates lag — a safe direction).
        let clock = LagClock::new();
        clock.record_applied(100);
        clock.record_applied(50);
        assert_eq!(clock.last_applied_ms(), 50);
    }
}
