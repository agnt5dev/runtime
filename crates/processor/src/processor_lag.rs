//! Partition processor lag gauges.
//!
//! Each partition processor reports how far it trails its segment's committed
//! tail, in records (`agnt5.runtime.processor.lag`) and in wall-clock seconds
//! (`agnt5.runtime.processor.lag.seconds`). Lag is measured against the
//! committed tail, not the local tail: a follower holds records the quorum has
//! not certified yet, and the processor may not apply those, so counting them
//! would show lag on a node that has applied everything it is allowed to.
//! The local tail is already reported by `agnt5.runtime.partition.tail_offset`.
//!
//! It samples both on a timer rather
//! than when it applies records. A gauge keeps its last value until the next
//! sample, so a sample taken only while records flow holds a restart's
//! catch-up lag for as long as a quiet partition takes to see more records,
//! and never moves on a processor that has stopped applying records.

use std::sync::Arc;
use std::time::Duration;

use engine_core::traits::Segment;
use opentelemetry::KeyValue;

/// How often each partition processor samples its lag. Shorter than the
/// 15-second metric export interval, so every export carries a fresh value.
pub(crate) const SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LagSample {
    /// Committed records that the processor has not applied yet.
    pub records: u64,
    /// Zero once the processor has applied every committed record;
    /// otherwise the age of the newest record it has applied. `None` when the
    /// processor is behind but has applied nothing in this attempt, so there
    /// is no record to measure from.
    pub seconds: Option<u64>,
}

/// Compute lag from the committed tail (one past the newest committed record)
/// and the local offset of the next record the processor will apply.
///
/// While the processor is behind, the age of the newest applied record is an
/// upper bound on how stale its projections are, and it keeps growing if the
/// processor stops applying records.
pub(crate) fn lag_sample(
    committed_tail: u64,
    next_offset: u64,
    last_applied_timestamp_ns: Option<i64>,
    now_ns: i64,
) -> LagSample {
    let records = committed_tail.saturating_sub(next_offset);
    let seconds = if records == 0 {
        Some(0)
    } else {
        last_applied_timestamp_ns
            .map(|timestamp_ns| (now_ns.saturating_sub(timestamp_ns).max(0) / 1_000_000_000) as u64)
    };
    LagSample { records, seconds }
}

/// Read the partition's committed tail and compute a lag sample. `None` when
/// the tail read fails.
pub(crate) async fn read_lag_sample(
    segment: &Arc<dyn Segment>,
    next_offset: u64,
    last_applied_timestamp_ns: Option<i64>,
    now_ns: i64,
) -> Option<LagSample> {
    let committed_tail = segment.committed_tail_offset().await.ok()?;
    Some(lag_sample(
        committed_tail.0,
        next_offset,
        last_applied_timestamp_ns,
        now_ns,
    ))
}

/// Read the partition's committed tail and record both lag gauges. A failed
/// tail read skips this sample; the next tick tries again.
pub(crate) async fn record_lag_sample(
    segment: &Arc<dyn Segment>,
    next_offset: u64,
    last_applied_timestamp_ns: Option<i64>,
    attrs: &[KeyValue],
) {
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0);
    let Some(sample) =
        read_lag_sample(segment, next_offset, last_applied_timestamp_ns, now_ns).await
    else {
        return;
    };
    let metrics = crate::metrics::processor_metrics();
    metrics.processor_lag.record(sample.records, attrs);
    if let Some(seconds) = sample.seconds {
        metrics.processor_lag_seconds.record(seconds, attrs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use engine_core::error::EngineResult;
    use engine_core::traits::RecordStream;
    use engine_core::types::{Offset, Record};

    const SECOND_NS: i64 = 1_000_000_000;

    /// A follower's view of a partition: it holds records past the committed
    /// tail that the quorum has not certified yet.
    struct FollowerSegment {
        local_tail: u64,
        committed_tail: u64,
    }

    #[async_trait::async_trait]
    impl Segment for FollowerSegment {
        async fn append_batch_with_durability(
            &self,
            records: &[engine_core::types::Record],
            _durability: Option<engine_core::journal_durability::JournalDurability>,
        ) -> engine_core::error::EngineResult<engine_core::traits::AppendOutcome> {
            // Only the replicated journal acts on the level; this one
            // writes as it always does.
            self.append_batch_with_outcome(records).await
        }

        async fn append_batch(&self, _records: &[Record]) -> EngineResult<Vec<Offset>> {
            unimplemented!("lag sampling only reads tails")
        }

        async fn tail(&self, _from: Offset) -> EngineResult<RecordStream> {
            unimplemented!("lag sampling only reads tails")
        }

        async fn read_range(&self, _from: Offset, _to: Offset) -> EngineResult<Vec<Record>> {
            unimplemented!("lag sampling only reads tails")
        }

        async fn tail_offset(&self) -> EngineResult<Offset> {
            Ok(Offset(self.local_tail))
        }

        async fn committed_tail_offset(&self) -> EngineResult<Offset> {
            Ok(Offset(self.committed_tail))
        }

        async fn seal(&self) -> EngineResult<()> {
            unimplemented!("lag sampling only reads tails")
        }

        async fn trim(&self, _through: Offset) -> EngineResult<()> {
            unimplemented!("lag sampling only reads tails")
        }
    }

    #[tokio::test]
    async fn uncertified_records_past_the_committed_tail_are_not_lag() {
        // The node has applied every committed record; the three records past
        // the committed tail are not certified yet, so it may not apply them.
        let segment: Arc<dyn Segment> = Arc::new(FollowerSegment {
            local_tail: 103,
            committed_tail: 100,
        });
        let now = 10_000 * SECOND_NS;
        let sample = read_lag_sample(&segment, 100, Some(now - 30 * SECOND_NS), now)
            .await
            .expect("tail read succeeds");
        assert_eq!(
            sample,
            LagSample {
                records: 0,
                seconds: Some(0),
            }
        );
    }

    #[tokio::test]
    async fn lag_counts_committed_records_not_yet_applied() {
        let segment: Arc<dyn Segment> = Arc::new(FollowerSegment {
            local_tail: 103,
            committed_tail: 100,
        });
        let now = 10_000 * SECOND_NS;
        let sample = read_lag_sample(&segment, 90, Some(now - 7 * SECOND_NS), now)
            .await
            .expect("tail read succeeds");
        assert_eq!(
            sample,
            LagSample {
                records: 10,
                seconds: Some(7),
            }
        );
    }

    #[test]
    fn caught_up_processor_reports_zero_lag_however_old_its_last_record() {
        // A processor that restarted, caught up on a backlog, and then saw
        // a quiet partition: its newest applied record is 395 seconds old,
        // but it has applied everything there is.
        let now = 10_000 * SECOND_NS;
        let sample = lag_sample(4_590_702, 4_590_702, Some(now - 395 * SECOND_NS), now);
        assert_eq!(
            sample,
            LagSample {
                records: 0,
                seconds: Some(0),
            }
        );
    }

    #[test]
    fn processor_behind_the_tail_reports_the_age_of_its_newest_record() {
        let now = 10_000 * SECOND_NS;
        let sample = lag_sample(150, 100, Some(now - 42 * SECOND_NS), now);
        assert_eq!(
            sample,
            LagSample {
                records: 50,
                seconds: Some(42),
            }
        );
    }

    #[test]
    fn stalled_processor_reports_growing_lag() {
        let applied_at = 10_000 * SECOND_NS;
        let first = lag_sample(150, 100, Some(applied_at), applied_at + 10 * SECOND_NS);
        let later = lag_sample(150, 100, Some(applied_at), applied_at + 400 * SECOND_NS);
        assert_eq!(first.seconds, Some(10));
        assert_eq!(later.seconds, Some(400));
    }

    #[test]
    fn processor_behind_with_nothing_applied_leaves_seconds_unknown() {
        let sample = lag_sample(150, 100, None, 10_000 * SECOND_NS);
        assert_eq!(
            sample,
            LagSample {
                records: 50,
                seconds: None,
            }
        );
    }

    #[test]
    fn record_timestamp_ahead_of_local_clock_reports_zero_seconds() {
        let now = 10_000 * SECOND_NS;
        let sample = lag_sample(150, 100, Some(now + 5 * SECOND_NS), now);
        assert_eq!(sample.seconds, Some(0));
    }

    #[test]
    fn next_offset_past_the_tail_reports_zero_records() {
        let sample = lag_sample(100, 120, None, 10_000 * SECOND_NS);
        assert_eq!(sample.records, 0);
        assert_eq!(sample.seconds, Some(0));
    }
}
