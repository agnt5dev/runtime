//! How fast a suspended run gets back onto a worker once something wakes it.
//!
//! A run that waits (on a durable sleep, a signal, an approval) is paused. The
//! event that wakes it is committed first: `timer.fired` from the timer
//! poller, or `signal.received`, which the gateway appends in one batch with
//! the `run.resumed` it causes. A `run.resumed` puts the run back in the
//! queue, and a `run.assigned` hands it to a worker. The partition processor
//! sees all of these records in journal order, so it can time the wait from
//! the records alone, without reading storage.
//!
//! A wake counts only if the run was paused when it was applied, and a resume
//! is matched to its wake by id: a timer's resume carries the `timer_id` of
//! the `timer.fired`, a signal's resume the `signal_id` of the
//! `signal.received`. A wake no resume names, such as a signal the run wasn't
//! waiting for or a timer from an older pause, is never used. A resume that
//! names no wake this tracker holds (an approval answer, a manual resume, an
//! agent instance's leader deciding to resume) is timed from its own record,
//! as `other`.
//!
//! Both ends of the wait are record timestamps: the waking record's, stamped
//! by the runtime node that wrote it just before it was appended, and the
//! `run.assigned` record's, stamped when a worker claimed the resumed run. The
//! journal carries no commit time, and these are the closest stand-ins: each
//! precedes its record's commit by one replication round trip.
//!
//! The end is the assignment, not `run.started`: the Python and Go SDKs don't
//! write `run.started` when they resume a workflow, so it can't mark the end
//! for every run.
//!
//! The tracker holds one small entry per waiting run. It is bounded: when
//! full it stops tracking new waits and counts them, and a wait it isn't
//! tracking just isn't sampled.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use engine_core::types::Record;

/// Most waits one partition processor tracks at once.
pub(crate) const DEFAULT_RESUME_TRACKER_CAPACITY: usize = 16_384;

/// A wait that has seen a wake but no resume for this long is dropped by
/// [`ResumeLatencyTracker::prune`]. The age runs from when the tracker took
/// the wait, and later wakes don't renew it, so an agent instance's inbox
/// that a cron keeps waking can't hold its slot forever. A run already made
/// ready is never aged out: it may wait a long time for a worker, and that
/// wait is what the histogram is for.
pub(crate) const UNREADY_WAIT_MAX_AGE_NS: i64 = 60 * 60 * 1_000_000_000;

/// What woke a suspended run. A closed set, so the `cause` label stays
/// bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeCause {
    Signal,
    Timer,
    /// A child run finishing. No path resumes a parent on a child's
    /// completion yet, since a parent waits for its children inside its own
    /// activation; the value keeps the label set stable for when one does.
    Child,
    /// Anything else that resumed the run: an approval answer, a manual
    /// resume, an agent instance's leader deciding to resume.
    Other,
}

impl ResumeCause {
    pub fn as_label(self) -> &'static str {
        match self {
            Self::Signal => "signal",
            Self::Timer => "timer",
            Self::Child => "child",
            Self::Other => "other",
        }
    }
}

/// What one applied record means for a run's wait. Ids are kept as hashes
/// so a step stays small and copyable; two different ids of one run
/// colliding is vanishingly unlikely, and would only mislabel one sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeStep {
    /// An event that can wake the paused run, with the id its resume names.
    Woken { cause: ResumeCause, wake_id: u64 },
    /// The run was made ready to run again, naming the wake it answers.
    Resumed {
        timer_id: Option<u64>,
        signal_id: Option<u64>,
    },
    /// A worker took the run.
    Assigned,
    /// The run paused again or ended, so any wait being tracked is over.
    Ended,
}

fn id_key(id: &str) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    id.hash(&mut hasher);
    hasher.finish()
}

/// Classify a record that the processor has just applied.
///
/// `paused_before` is whether the run was paused before this record: a timer
/// or signal reaching a run that isn't waiting wakes nothing. The run status
/// is the run's projected status after the record: a `run.resumed` or
/// `run.assigned` the projection didn't accept leaves no matching status and
/// doesn't count.
pub fn resume_step(
    record: &Record,
    paused_before: bool,
    projected_run_status: Option<&str>,
) -> Option<ResumeStep> {
    let id = |key: &str| record.metadata.get(key).map(|id| id_key(id));
    match record.event_type.as_str() {
        "timer.fired" if paused_before => Some(ResumeStep::Woken {
            cause: ResumeCause::Timer,
            wake_id: id("timer_id")?,
        }),
        "signal.received" if paused_before => Some(ResumeStep::Woken {
            cause: ResumeCause::Signal,
            wake_id: id("signal_id")?,
        }),
        "run.resumed" if projected_run_status == Some("queued") => Some(ResumeStep::Resumed {
            timer_id: id("timer_id"),
            signal_id: id("signal_id"),
        }),
        "run.assigned" if projected_run_status == Some("assigned") => Some(ResumeStep::Assigned),
        "run.paused" | "workflow.paused" | "run.completed" | "run.failed" | "run.cancelled" => {
            Some(ResumeStep::Ended)
        }
        _ => None,
    }
}

/// Whether a step needs to know if the run was paused before its record,
/// which costs decoding the stored run. Only wakes do.
pub(crate) fn needs_pause_state(event_type: &str) -> bool {
    matches!(event_type, "timer.fired" | "signal.received")
}

/// One timed wait: what woke the run and how long it took to reach a worker.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ResumeSample {
    pub cause: ResumeCause,
    pub duration_ms: f64,
}

#[derive(Debug, Clone, Copy)]
struct Wake {
    id: u64,
    at_ns: i64,
}

#[derive(Debug, Clone, Copy)]
struct Ready {
    cause: ResumeCause,
    woken_at_ns: i64,
}

#[derive(Debug, Clone, Copy)]
struct Wait {
    /// The latest timer and signal that reached the paused run.
    timer: Option<Wake>,
    signal: Option<Wake>,
    /// Set once a `run.resumed` has made the run ready.
    ready: Option<Ready>,
    /// When this tracker took the wait, by this node's clock.
    tracked_since_ns: i64,
}

impl Wait {
    fn new(tracked_since_ns: i64) -> Self {
        Self {
            timer: None,
            signal: None,
            ready: None,
            tracked_since_ns,
        }
    }

    /// The wake a resume names, if the run had one: of the two kinds, the
    /// later if both match.
    fn matching(&self, timer_id: Option<u64>, signal_id: Option<u64>) -> Option<Ready> {
        let timer = self
            .timer
            .filter(|wake| Some(wake.id) == timer_id)
            .map(|wake| (ResumeCause::Timer, wake.at_ns));
        let signal = self
            .signal
            .filter(|wake| Some(wake.id) == signal_id)
            .map(|wake| (ResumeCause::Signal, wake.at_ns));
        [timer, signal]
            .into_iter()
            .flatten()
            .max_by_key(|(_, at_ns)| *at_ns)
            .map(|(cause, woken_at_ns)| Ready { cause, woken_at_ns })
    }
}

/// The waits of one partition's runs, from wake to assignment.
#[derive(Debug)]
pub struct ResumeLatencyTracker {
    waits: HashMap<String, Wait>,
    capacity: usize,
    /// Waits not tracked because the tracker was full, since last taken.
    skipped: u64,
}

impl Default for ResumeLatencyTracker {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_RESUME_TRACKER_CAPACITY)
    }
}

impl ResumeLatencyTracker {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            waits: HashMap::new(),
            capacity,
            skipped: 0,
        }
    }

    /// Waits being tracked.
    pub fn len(&self) -> usize {
        self.waits.len()
    }

    pub fn is_empty(&self) -> bool {
        self.waits.is_empty()
    }

    /// Waits skipped because the tracker was full since the last call.
    pub(crate) fn take_skipped(&mut self) -> u64 {
        std::mem::take(&mut self.skipped)
    }

    /// Note one applied record of `run_id`, stamped `timestamp_ns`, applied
    /// at `now_ns` by this node's clock. Returns a sample when the record ends
    /// a wait this tracker timed.
    pub fn observe(
        &mut self,
        run_id: &str,
        step: ResumeStep,
        timestamp_ns: i64,
        now_ns: i64,
    ) -> Option<ResumeSample> {
        match step {
            ResumeStep::Woken { cause, wake_id } => {
                let wait = self.entry(run_id, now_ns)?;
                // A run already made ready keeps the wake that readied it.
                if wait.ready.is_none() {
                    let wake = Some(Wake {
                        id: wake_id,
                        at_ns: timestamp_ns,
                    });
                    match cause {
                        ResumeCause::Timer => wait.timer = wake,
                        _ => wait.signal = wake,
                    }
                }
                None
            }
            ResumeStep::Resumed {
                timer_id,
                signal_id,
            } => {
                let wait = self.entry(run_id, now_ns)?;
                // A repeated resume leaves the first one's timing.
                if wait.ready.is_none() {
                    wait.ready = Some(wait.matching(timer_id, signal_id).unwrap_or(Ready {
                        cause: ResumeCause::Other,
                        woken_at_ns: timestamp_ns,
                    }));
                    wait.timer = None;
                    wait.signal = None;
                }
                None
            }
            ResumeStep::Assigned => {
                let ready = self.waits.remove(run_id)?.ready?;
                Some(ResumeSample {
                    cause: ready.cause,
                    duration_ms: crate::metrics::span_ms(ready.woken_at_ns, timestamp_ns)?,
                })
            }
            ResumeStep::Ended => {
                self.waits.remove(run_id);
                None
            }
        }
    }

    /// Drop waits that saw a wake but no resume within
    /// [`UNREADY_WAIT_MAX_AGE_NS`] of being tracked, and give back memory
    /// after a burst. The processor calls this on its own timer rather than
    /// per record, so each record stays O(1).
    pub(crate) fn prune(&mut self, now_ns: i64) {
        let oldest = now_ns.saturating_sub(UNREADY_WAIT_MAX_AGE_NS);
        self.waits
            .retain(|_, wait| wait.ready.is_some() || wait.tracked_since_ns >= oldest);
        if self.waits.len() < self.waits.capacity() / 4 {
            self.waits.shrink_to(self.waits.len() * 2);
        }
    }

    fn entry(&mut self, run_id: &str, now_ns: i64) -> Option<&mut Wait> {
        if !self.waits.contains_key(run_id) {
            if self.waits.len() >= self.capacity {
                self.skipped += 1;
                return None;
            }
            self.waits.insert(run_id.to_owned(), Wait::new(now_ns));
        }
        self.waits.get_mut(run_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytes::Bytes;
    use engine_core::types::Offset;

    const MS: i64 = 1_000_000;
    const T0: i64 = 1_700_000_000_000 * MS;
    const MINUTE: i64 = 60_000 * MS;

    fn record(event_type: &str, metadata: &[(&str, &str)]) -> Record {
        Record {
            offset: Offset(0),
            project_id: "p".to_string(),
            run_id: "run-1".to_string(),
            event_type: event_type.to_string(),
            data: Bytes::new(),
            timestamp_ns: T0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: metadata
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
            data_type: "json".to_string(),
            data_checksum: None,
            data_compressed: false,
        }
    }

    fn timer(id: &str) -> ResumeStep {
        ResumeStep::Woken {
            cause: ResumeCause::Timer,
            wake_id: id_key(id),
        }
    }

    fn signal(id: &str) -> ResumeStep {
        ResumeStep::Woken {
            cause: ResumeCause::Signal,
            wake_id: id_key(id),
        }
    }

    fn resumed(timer_id: Option<&str>, signal_id: Option<&str>) -> ResumeStep {
        ResumeStep::Resumed {
            timer_id: timer_id.map(id_key),
            signal_id: signal_id.map(id_key),
        }
    }

    /// Feed `steps` at the given offsets from T0, all applied at T0.
    fn run(tracker: &mut ResumeLatencyTracker, steps: &[(ResumeStep, i64)]) -> Vec<ResumeSample> {
        steps
            .iter()
            .filter_map(|(step, at)| tracker.observe("run-1", *step, T0 + at, T0))
            .collect()
    }

    fn sample(cause: ResumeCause, duration_ms: f64) -> ResumeSample {
        ResumeSample { cause, duration_ms }
    }

    #[test]
    fn classifies_wakes_only_for_a_paused_run_and_only_accepted_transitions() {
        let fired = record("timer.fired", &[("timer_id", "t1")]);
        assert_eq!(resume_step(&fired, true, None), Some(timer("t1")));
        assert_eq!(resume_step(&fired, false, None), None);
        let received = record("signal.received", &[("signal_id", "s1")]);
        assert_eq!(resume_step(&received, true, None), Some(signal("s1")));
        assert_eq!(resume_step(&received, false, None), None);
        assert_eq!(resume_step(&record("timer.fired", &[]), true, None), None);

        let resume = record("run.resumed", &[("timer_id", "t1")]);
        assert_eq!(
            resume_step(&resume, false, Some("queued")),
            Some(resumed(Some("t1"), None))
        );
        assert_eq!(resume_step(&resume, false, None), None);
        assert_eq!(resume_step(&resume, false, Some("started")), None);
        let assigned = record("run.assigned", &[]);
        assert_eq!(
            resume_step(&assigned, false, Some("assigned")),
            Some(ResumeStep::Assigned)
        );
        assert_eq!(resume_step(&assigned, false, None), None);
        for ended in [
            "run.paused",
            "workflow.paused",
            "run.completed",
            "run.failed",
            "run.cancelled",
        ] {
            assert_eq!(
                resume_step(&record(ended, &[]), false, None),
                Some(ResumeStep::Ended),
                "{ended}"
            );
        }
        assert_eq!(
            resume_step(&record("run.started", &[]), false, Some("started")),
            None
        );
        assert!(needs_pause_state("timer.fired") && needs_pause_state("signal.received"));
        assert!(!needs_pause_state("run.resumed"));
    }

    #[test]
    fn cause_labels_are_the_four_bounded_values() {
        let labels: Vec<_> = [
            ResumeCause::Signal,
            ResumeCause::Timer,
            ResumeCause::Child,
            ResumeCause::Other,
        ]
        .into_iter()
        .map(ResumeCause::as_label)
        .collect();
        assert_eq!(labels, ["signal", "timer", "child", "other"]);
    }

    #[test]
    fn times_a_timer_wake_from_the_fired_record_to_the_assignment() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[
                (ResumeStep::Ended, -5_000 * MS),
                (timer("t1"), 0),
                (resumed(Some("t1"), None), 2 * MS),
                (ResumeStep::Assigned, 7 * MS),
            ],
        );
        assert_eq!(samples, [sample(ResumeCause::Timer, 7.0)]);
        assert!(tracker.is_empty());
    }

    #[test]
    fn times_a_signal_from_the_signal_record() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[
                (signal("s1"), 0),
                (resumed(None, Some("s1")), 1),
                (ResumeStep::Assigned, 3 * MS + MS / 2),
            ],
        );
        assert_eq!(samples, [sample(ResumeCause::Signal, 3.5)]);
    }

    #[test]
    fn an_unmatched_signal_then_an_approval_resume_is_other_timed_from_the_resume() {
        // Paused on an approval, the run gets a signal it isn't waiting for;
        // the approval is answered twenty minutes later.
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[
                (ResumeStep::Ended, -MS),
                (signal("foo"), 0),
                (resumed(None, None), 20 * MINUTE),
                (ResumeStep::Assigned, 20 * MINUTE + 5 * MS),
            ],
        );
        assert_eq!(samples, [sample(ResumeCause::Other, 5.0)]);
    }

    #[test]
    fn a_timer_from_an_older_pause_is_not_matched() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[
                (timer("stale"), 0),
                (resumed(Some("current"), None), 10 * MINUTE),
                (ResumeStep::Assigned, 10 * MINUTE + 4 * MS),
            ],
        );
        assert_eq!(samples, [sample(ResumeCause::Other, 4.0)]);
    }

    #[test]
    fn a_resume_matches_its_own_wake_when_both_kinds_arrived() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[
                (timer("t1"), 0),
                (signal("s1"), 10 * MS),
                (resumed(Some("t1"), None), 11 * MS),
                (timer("t2"), 12 * MS),
                (ResumeStep::Assigned, 15 * MS),
            ],
        );
        assert_eq!(samples, [sample(ResumeCause::Timer, 15.0)]);
    }

    #[test]
    fn a_resume_with_no_known_wake_is_timed_from_itself_as_other() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[(resumed(None, None), 0), (ResumeStep::Assigned, 40 * MS)],
        );
        assert_eq!(samples, [sample(ResumeCause::Other, 40.0)]);
    }

    #[test]
    fn a_wake_that_never_resumed_the_run_gives_no_sample() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[(timer("t1"), 0), (ResumeStep::Assigned, MS)],
        );
        assert!(samples.is_empty());
        assert!(tracker.is_empty());
    }

    #[test]
    fn a_duplicate_delivery_gives_one_sample() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[
                (timer("t1"), 0),
                (resumed(Some("t1"), None), MS),
                (resumed(Some("t1"), None), 2 * MS),
                (ResumeStep::Assigned, 3 * MS),
                (ResumeStep::Assigned, 4 * MS),
            ],
        );
        assert_eq!(samples, [sample(ResumeCause::Timer, 3.0)]);
    }

    #[test]
    fn pausing_or_ending_forgets_the_wait() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[
                (timer("t1"), 0),
                (resumed(Some("t1"), None), MS),
                (ResumeStep::Ended, 2 * MS),
                (ResumeStep::Assigned, 3 * MS),
            ],
        );
        assert!(samples.is_empty());
        assert!(tracker.is_empty());
    }

    #[test]
    fn clock_skew_and_a_missing_timestamp_give_no_sample() {
        let mut tracker = ResumeLatencyTracker::default();
        let samples = run(
            &mut tracker,
            &[(resumed(None, None), 0), (ResumeStep::Assigned, -2 * MS)],
        );
        assert!(samples.is_empty());

        tracker.observe("run-2", resumed(None, None), 0, T0);
        assert_eq!(tracker.observe("run-2", ResumeStep::Assigned, T0, T0), None);
    }

    #[test]
    fn a_full_tracker_counts_and_skips_new_waits_and_keeps_timing_the_ones_it_has() {
        let mut tracker = ResumeLatencyTracker::with_capacity(2);
        tracker.observe("run-1", timer("a"), T0, T0);
        tracker.observe("run-2", timer("b"), T0, T0);
        tracker.observe("run-3", timer("c"), T0, T0);
        tracker.observe("run-3", resumed(Some("c"), None), T0, T0);
        assert_eq!(tracker.len(), 2);
        assert_eq!(tracker.take_skipped(), 2);
        assert_eq!(tracker.take_skipped(), 0);
        assert_eq!(
            tracker.observe("run-3", ResumeStep::Assigned, T0 + MS, T0),
            None
        );

        tracker.observe("run-1", resumed(Some("a"), None), T0, T0);
        assert!(tracker
            .observe("run-1", ResumeStep::Assigned, T0 + 2 * MS, T0)
            .is_some());
        tracker.observe("run-4", resumed(None, None), T0, T0);
        assert_eq!(tracker.len(), 2);
    }

    #[test]
    fn prune_ages_out_only_unready_waits_by_when_they_were_tracked() {
        let mut tracker = ResumeLatencyTracker::default();
        // An inbox a cron keeps waking: later wakes don't renew its age.
        tracker.observe("cron-inbox", timer("tick-1"), T0, T0);
        tracker.observe(
            "cron-inbox",
            timer("tick-2"),
            T0 + 50 * MINUTE,
            T0 + 50 * MINUTE,
        );
        // A run made ready long ago, still waiting for a worker.
        tracker.observe("ready", resumed(None, None), T0, T0);
        tracker.observe("fresh", timer("t"), T0 + 30 * MINUTE, T0 + 30 * MINUTE);

        tracker.prune(T0 + UNREADY_WAIT_MAX_AGE_NS + MS);

        assert_eq!(tracker.len(), 2);
        assert!(tracker
            .observe(
                "ready",
                ResumeStep::Assigned,
                T0 + 2 * UNREADY_WAIT_MAX_AGE_NS,
                T0
            )
            .is_some());
        tracker.observe("fresh", resumed(Some("t"), None), T0 + 31 * MINUTE, T0);
        assert!(tracker
            .observe("fresh", ResumeStep::Assigned, T0 + 32 * MINUTE, T0)
            .is_some());
        assert_eq!(
            tracker.observe("cron-inbox", ResumeStep::Assigned, T0, T0),
            None
        );
    }

    #[test]
    fn prune_gives_back_memory_after_a_burst() {
        let mut tracker = ResumeLatencyTracker::default();
        for n in 0..4_096 {
            tracker.observe(&format!("run-{n}"), timer("t"), T0, T0);
        }
        let burst = tracker.waits.capacity();
        tracker.prune(T0 + UNREADY_WAIT_MAX_AGE_NS + MS);
        assert!(tracker.is_empty());
        assert!(tracker.waits.capacity() < burst);
    }
}
