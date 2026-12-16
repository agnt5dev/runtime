//! A run's end and its events: a run whose start kept them deletes them when
//! they are done, and dead-letters them when it failed for good or a run
//! limit ended it. These feed journal records through the run projection and
//! the instance fold, as the processor does, into a small in-memory store.

use super::*;
use crate::projections::instance_dead_letter_ops::{
    dead_letter_op, decide, forget, DeadLetterOpState,
};
use crate::projections::runs;
use engine_core::instance_dead_letters::{
    DeadLetterOp, DeadLetterOpOutcome, DeadLetterReason, StoredDeadLetterOp,
    DEAD_LETTER_DISCARD_EVENT, DEAD_LETTER_RETRY_EVENT, META_INSTANCE_EVENTS_KEPT,
};
use engine_core::instance_placement::{
    inbox_item_id, inbox_run_id, instance_run_id, InstanceIdentity,
};
use engine_core::types::Offset;
use std::collections::{BTreeMap, HashMap};

fn identity() -> InstanceIdentity {
    InstanceIdentity::new("project-1", "env-1", "support", "u_123", 1).unwrap()
}

fn inbox() -> String {
    inbox_run_id(&identity(), 0, 1).unwrap()
}

fn item_id(n: u64) -> String {
    inbox_item_id(&inbox(), &format!("source-{n}"))
}

fn run(sequence: u64) -> String {
    instance_run_id(&identity(), sequence, 0, 1).unwrap()
}

/// A journal record at `offset`, written `offset` seconds after the epoch.
fn journal(
    run_id: &str,
    event_type: &str,
    data: serde_json::Value,
    metadata: &[(&str, &str)],
    offset: u64,
) -> Record {
    Record {
        offset: Offset(offset),
        project_id: "project-1".into(),
        run_id: run_id.into(),
        event_type: event_type.into(),
        data: serde_json::to_vec(&data).unwrap().into(),
        timestamp_ns: offset as i64 * 1_000_000_000,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: metadata
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        data_type: "json".into(),
        data_checksum: None,
        data_compressed: false,
    }
}

fn item(n: u64, offset: u64) -> Record {
    journal(
        &inbox(),
        INBOX_ITEM_EVENT,
        serde_json::json!({
            "item_id": item_id(n),
            "source_id": format!("source-{n}"),
            "inbox_key": "u_123",
            "generation": 1,
            "conversation_id": "api",
            "channel": "api",
            "create_if_absent": true,
            "content": {"message": format!("message {n}")},
        }),
        &[],
        offset,
    )
}

/// The leader's start of run `sequence` taking `items`, kept or not, with
/// any `extra` metadata.
fn start(sequence: u64, items: &[u64], kept: bool, extra: &[(&str, &str)], offset: u64) -> Record {
    let inbox = inbox();
    let sequence_text = sequence.to_string();
    let item_ids = items
        .iter()
        .map(|n| item_id(*n))
        .collect::<Vec<_>>()
        .join(",");
    let mut metadata = vec![
        (META_INSTANCE_DECISION, INSTANCE_DECISION_START),
        (META_INSTANCE_INBOX_RUN_ID, inbox.as_str()),
        (META_INSTANCE_SEQUENCE, sequence_text.as_str()),
        (META_INSTANCE_ITEM_IDS, item_ids.as_str()),
        ("component_type", "agent"),
        ("component_name", "support"),
        ("deployment_id", "dep-1"),
    ];
    if kept {
        metadata.push((META_INSTANCE_EVENTS_KEPT, "true"));
    }
    metadata.extend_from_slice(extra);
    journal(
        &run(sequence),
        "run.queued",
        serde_json::json!({}),
        &metadata,
        offset,
    )
}

fn started(sequence: u64, offset: u64) -> Record {
    journal(
        &run(sequence),
        "run.started",
        serde_json::json!({}),
        &[],
        offset,
    )
}

fn failed(sequence: u64, metadata: &[(&str, &str)], offset: u64) -> Record {
    journal(
        &run(sequence),
        "run.failed",
        serde_json::json!({"error_code": "TOOL_ERROR", "error_message": "the tool broke"}),
        metadata,
        offset,
    )
}

fn ending(sequence: u64, event_type: &str, metadata: &[(&str, &str)], offset: u64) -> Record {
    journal(
        &run(sequence),
        event_type,
        serde_json::json!({}),
        metadata,
        offset,
    )
}

/// One replica's store, fed records in journal order.
#[derive(Default)]
struct Replica {
    instance: Option<Vec<u8>>,
    runs: HashMap<String, Vec<u8>>,
    content: BTreeMap<String, Vec<u8>>,
    /// By event id.
    dead_letters: BTreeMap<String, DeadLetterEntry>,
    /// Retry and discard decisions, by op id.
    decisions: BTreeMap<String, StoredDeadLetterOp>,
    writes: Vec<String>,
}

impl Replica {
    fn fed(records: &[Record]) -> Self {
        let mut replica = Self::default();
        for record in records {
            replica.feed(record);
        }
        replica
    }

    fn feed(&mut self, record: &Record) {
        let before_run = self.runs.get(&record.run_id).cloned();
        let result = if record.run_id == inbox() {
            ProjectionResult { ops: Vec::new() }
        } else {
            runs::project(record, before_run.as_deref())
        };
        let ops = if let Some(parsed) = dead_letter_op(record) {
            // As `instance_dead_letter_ops::project_record` reads the store.
            let (key, op) = parsed.unwrap();
            let entry = self.dead_letters.get(&op.event_id).cloned();
            let state = DeadLetterOpState {
                decided: self.decisions.get(&op.op_id).cloned(),
                stored: entry.as_ref().and_then(|entry| {
                    self.content
                        .get(&entry.event.item_id)
                        .map(|bytes| serde_json::from_slice(bytes).unwrap())
                }),
                entry,
                instance: self.instance.clone(),
            };
            decide(record, 0, &key, &op, state).unwrap()
        } else if let Some(parsed) = run_start(record) {
            let (key, start) = parsed.unwrap();
            apply_start(record, 0, self.instance.as_deref(), &key, &start)
                .unwrap()
                .ops
        } else {
            match instance_change(record, before_run.as_deref(), &result).unwrap() {
                Some(mut change) => {
                    // As `project_record` does, from the store.
                    if let InstanceEvent::RunEnded(end) = &mut change.event {
                        end.events = end
                            .item_ids
                            .iter()
                            .map(|item_id| {
                                let stored = self.content.get(item_id).map(|bytes| {
                                    serde_json::from_slice::<StoredInboxItem>(bytes).unwrap()
                                });
                                KeptEvent::of(item_id, stored.as_ref())
                            })
                            .collect();
                    }
                    instance_ops(record, 0, self.instance.as_deref(), &change).unwrap()
                }
                None => Vec::new(),
            }
        };
        if let Some(data) = result.run_data() {
            self.runs.insert(record.run_id.clone(), data.to_vec());
        }
        for op in ops {
            self.writes.push(format!("{op:?}"));
            match op {
                StoreOp::PutInstance { data, .. } => self.instance = Some(data),
                StoreOp::PutInboxItemContent { item_id, data, .. } => {
                    self.content.insert(item_id, data);
                }
                StoreOp::DeleteInboxItemContent { item_id, .. } => {
                    self.content.remove(&item_id);
                }
                StoreOp::PutInstanceDeadLetter { event_id, data, .. } => {
                    self.dead_letters
                        .insert(event_id, serde_json::from_slice(&data).unwrap());
                }
                StoreOp::DeleteInstanceDeadLetter { event_id, .. } => {
                    self.dead_letters.remove(&event_id);
                }
                StoreOp::PutInstanceDeadLetterOp { op_id, data, .. } => {
                    self.decisions
                        .insert(op_id, serde_json::from_slice(&data).unwrap());
                }
                _ => {}
            }
        }
    }

    fn record(&self) -> InstanceRecord {
        InstanceRecord::decode(self.instance.as_deref().unwrap()).unwrap()
    }

    fn kept(&self, n: u64) -> bool {
        self.content.contains_key(&item_id(n))
    }

    fn decision(&self, op_id: &str) -> DeadLetterOpOutcome {
        self.decisions[op_id].outcome
    }

    fn dead_letter(&self, n: u64) -> &DeadLetterEntry {
        self.dead_letters
            .get(&format!("source-{n}"))
            .unwrap_or_else(|| panic!("item {n} is not dead-lettered: {:?}", self.dead_letters))
    }
}

/// Two items, a kept start taking both, its start, and a third item that
/// arrives while it runs.
fn running_with_two_events(kept: bool) -> Vec<Record> {
    vec![
        item(1, 1),
        item(2, 2),
        start(0, &[1, 2], kept, &[], 3),
        started(0, 4),
        item(3, 5),
    ]
}

#[test]
fn a_stamped_start_keeps_its_items_content() {
    let replica = Replica::fed(&running_with_two_events(true));
    assert!(replica.kept(1) && replica.kept(2));
    assert_eq!(replica.record().active_run_id, Some(run(0)));
    // The record still says the run took them.
    assert_eq!(replica.record().waiting_item_ids, vec![item_id(3)]);
}

#[test]
fn an_accepted_item_keeps_the_offset_that_accepted_it() {
    let replica = Replica::fed(&[item(1, 7)]);
    let stored: StoredInboxItem = serde_json::from_slice(&replica.content[&item_id(1)]).unwrap();
    assert_eq!(stored.accepted_offset, Some(7));
}

#[test]
fn a_final_failure_dead_letters_the_runs_events_and_the_next_run_starts() {
    let mut records = running_with_two_events(true);
    records.push(failed(0, &[], 6));
    let mut replica = Replica::fed(&records);
    assert_eq!(replica.dead_letters.len(), 2);
    for n in [1, 2] {
        assert!(replica.kept(n), "a dead letter's event keeps its content");
        let entry = replica.dead_letter(n);
        assert_eq!(entry.cause.reason, DeadLetterReason::RunFailed);
    }
    // The run's turn is over, and the item that waited is next.
    let record = replica.record();
    assert_eq!(record.active_run_id, None);
    assert_eq!(record.waiting_item_ids, vec![item_id(3)]);
    replica.feed(&start(1, &[3], true, &[], 7));
    assert_eq!(replica.record().active_run_id, Some(run(1)));
}

#[test]
fn a_dead_letter_names_its_run_and_reason() {
    let mut records = running_with_two_events(true);
    records.push(failed(0, &[], 6));
    let replica = Replica::fed(&records);
    let first = replica.dead_letter(1);
    assert_eq!(first.event.item_id, item_id(1));
    assert_eq!(first.event.event_id, "source-1");
    assert_eq!(first.event.thread_id, "api");
    assert_eq!(first.event.channel, "api");
    assert_eq!(first.run_id, run(0));
    assert_eq!(first.cause.error_code.as_deref(), Some("TOOL_ERROR"));
    assert_eq!(first.cause.error_message.as_deref(), Some("the tool broke"));
    assert_eq!(first.dead_lettered_at_ms, 6_000);
    // The run's events keep their order within it, after anything that
    // ended earlier.
    assert!(first.order < replica.dead_letter(2).order);
}

#[test]
fn a_failure_with_attempts_left_dead_letters_nothing() {
    let mut records = running_with_two_events(true);
    records.push(failed(0, &[("attempt", "0"), ("max_attempts", "3")], 6));
    let replica = Replica::fed(&records);
    assert!(replica.dead_letters.is_empty());
    assert!(replica.kept(1) && replica.kept(2));
    assert_eq!(replica.record().active_run_id, Some(run(0)));
}

#[test]
fn an_unstamped_run_dead_letters_nothing() {
    let mut records = running_with_two_events(false);
    let replica = Replica::fed(&records);
    assert!(
        !replica.kept(1) && !replica.kept(2),
        "an unstamped start deletes its items' content, as before"
    );
    records.push(failed(0, &[], 6));
    let replica = Replica::fed(&records);
    assert!(replica.dead_letters.is_empty());
}

#[test]
fn a_run_past_its_time_limit_dead_letters_its_events_as_run_time_limit() {
    let mut records = running_with_two_events(true);
    records.push(journal(
        &run(0),
        "run.failed",
        serde_json::json!({
            "error_code": "RUN_DEADLINE_EXCEEDED",
            "error_message": "the run reached its time limit",
        }),
        &[
            ("attempt", "0"),
            ("max_attempts", "3"),
            ("workerless_retryable", "false"),
            ("terminal_reason", "run_time_limit"),
        ],
        6,
    ));
    let replica = Replica::fed(&records);
    let entry = replica.dead_letter(1);
    assert_eq!(entry.cause.reason, DeadLetterReason::RunTimeLimit);
    assert_eq!(
        entry.cause.error_code.as_deref(),
        Some("RUN_DEADLINE_EXCEEDED")
    );
}

#[test]
fn a_run_the_cost_cap_cancels_dead_letters_its_events_as_run_cost_cap() {
    let mut records = running_with_two_events(true);
    records.push(ending(
        0,
        "run.cancelled",
        &[("terminal_reason", "run_cost_cap")],
        6,
    ));
    let replica = Replica::fed(&records);
    assert_eq!(
        replica.dead_letter(2).cause.reason,
        DeadLetterReason::RunCostCap
    );
    assert!(replica.kept(1) && replica.kept(2));
}

#[test]
fn a_completed_runs_kept_events_are_deleted() {
    let mut records = running_with_two_events(true);
    records.push(ending(0, "run.completed", &[], 6));
    let replica = Replica::fed(&records);
    assert!(replica.dead_letters.is_empty());
    assert!(!replica.kept(1) && !replica.kept(2));
    assert!(replica.kept(3), "the waiting item keeps its content");
}

#[test]
fn a_cancelled_runs_events_are_done_not_dead_lettered() {
    let mut records = running_with_two_events(true);
    records.push(ending(0, "run.cancelled", &[], 6));
    let replica = Replica::fed(&records);
    assert!(replica.dead_letters.is_empty());
    assert!(!replica.kept(1) && !replica.kept(2));
}

#[test]
fn a_waiting_run_keeps_its_events_until_it_ends() {
    let mut records = vec![
        item(1, 1),
        start(0, &[1], true, &[(META_INSTANCE_THREAD_ID, "pr-42")], 2),
        started(0, 3),
        ending(
            0,
            "run.paused",
            &[(META_INSTANCE_WAIT, INSTANCE_WAIT_RELEASE)],
            4,
        ),
    ];
    let replica = Replica::fed(&records);
    assert_eq!(replica.record().active_run_id, None);
    assert_eq!(replica.record().waiting_runs[0].run_id, run(0));
    assert!(replica.kept(1));

    records.push(ending(0, "run.cancelled", &[], 5));
    let replica = Replica::fed(&records);
    assert!(replica.record().waiting_runs.is_empty());
    assert!(!replica.kept(1), "its end found it among the waiting runs");
}

// A start the fold rejected never took its items: they still wait, and its
// run's end must leave their content alone.
#[test]
fn a_rejected_starts_end_leaves_its_waiting_events_alone() {
    let mut records = running_with_two_events(true);
    records.push(start(1, &[3], true, &[], 6));
    records.push(ending(1, "run.cancelled", &[], 7));
    let replica = Replica::fed(&records);
    assert_eq!(replica.record().active_run_id, Some(run(0)));
    assert_eq!(replica.record().waiting_item_ids, vec![item_id(3)]);
    assert!(replica.kept(3));
}

#[test]
fn replicas_folding_dead_letters_store_the_same_bytes() {
    let mut records = running_with_two_events(true);
    records.push(failed(0, &[], 6));
    records.push(start(1, &[3], true, &[], 7));
    records.push(ending(
        1,
        "run.cancelled",
        &[("terminal_reason", "run_cost_cap")],
        8,
    ));
    let one = Replica::fed(&records);
    let two = Replica::fed(&records);
    assert_eq!(one.dead_letters.len(), 3);
    assert_eq!(one.writes, two.writes);
}

/// The backend's retry or discard of event `n`'s dead letter, by `op_id`.
fn op(event_type: &str, op_id: &str, n: u64, offset: u64) -> Record {
    let op = DeadLetterOp {
        op_id: op_id.to_string(),
        event_id: format!("source-{n}"),
        reason: None,
    };
    journal(
        &inbox(),
        event_type,
        serde_json::to_value(&op).unwrap(),
        &[],
        offset,
    )
}

/// Run 0 took events 1 and 2 and failed for good; event 3 waits.
fn dead_lettered() -> Vec<Record> {
    let mut records = running_with_two_events(true);
    records.push(failed(0, &[], 6));
    records
}

#[test]
fn a_retried_dead_letter_is_the_same_event_and_one_more_run_takes_it() {
    let mut records = dead_lettered();
    records.push(op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 7));
    let mut replica = Replica::fed(&records);
    assert_eq!(replica.decision("op-1"), DeadLetterOpOutcome::Retried);
    assert!(!replica.dead_letters.contains_key("source-1"));
    assert!(replica.dead_letters.contains_key("source-2"));
    assert!(replica.kept(1), "the retried event keeps its content");
    // The same item id waits again; the supervisor places it by when it was
    // first accepted.
    assert_eq!(
        replica.record().waiting_item_ids,
        vec![item_id(3), item_id(1)]
    );

    // One more run takes it, and its end records cleanly under the same id.
    replica.feed(&start(1, &[1, 3], true, &[], 8));
    assert_eq!(replica.record().active_run_id, Some(run(1)));
    assert!(replica.record().waiting_item_ids.is_empty());
    replica.feed(&ending(1, "run.completed", &[], 9));
    assert_eq!(replica.record().active_run_id, None);
    assert!(!replica.kept(1) && !replica.kept(3));
    assert_eq!(replica.dead_letters.len(), 1);
}

#[test]
fn a_retry_with_the_same_key_answers_once() {
    let mut records = dead_lettered();
    records.push(op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 7));
    let once = Replica::fed(&records);
    records.push(op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 8));
    let twice = Replica::fed(&records);
    assert_eq!(twice.decision("op-1"), DeadLetterOpOutcome::Retried);
    assert_eq!(
        once.writes, twice.writes,
        "the second record writes nothing"
    );
}

#[test]
fn a_retry_into_a_full_inbox_is_refused_and_changes_nothing() {
    let mut replica = Replica::fed(&dead_lettered());
    let mut full = replica.record();
    full.waiting_item_ids = (0..engine_core::instance::MAX_WAITING_ITEMS)
        .map(|n| format!("i{n}"))
        .collect();
    replica.instance = Some(full.encode().unwrap());
    let before = replica.writes.len();
    replica.feed(&op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 7));
    assert_eq!(
        replica.writes.len(),
        before,
        "a passing refusal is kept nowhere"
    );
    assert_eq!(replica.record(), full);
    assert!(replica.dead_letters.contains_key("source-1"));
}

#[test]
fn a_discarded_dead_letter_leaves_the_queue_and_its_content() {
    let mut records = dead_lettered();
    records.push(op(DEAD_LETTER_DISCARD_EVENT, "op-1", 2, 7));
    let replica = Replica::fed(&records);
    assert_eq!(replica.decision("op-1"), DeadLetterOpOutcome::Discarded);
    assert!(!replica.dead_letters.contains_key("source-2"));
    assert!(!replica.kept(2));
    assert!(replica.kept(1), "another dead letter keeps its content");
    assert_eq!(replica.record().waiting_item_ids, vec![item_id(3)]);
}

#[test]
fn retrying_or_discarding_a_missing_dead_letter_is_not_found() {
    let mut records = dead_lettered();
    records.push(op(DEAD_LETTER_RETRY_EVENT, "op-1", 9, 7));
    records.push(op(DEAD_LETTER_DISCARD_EVENT, "op-2", 2, 8));
    records.push(op(DEAD_LETTER_DISCARD_EVENT, "op-3", 2, 9));
    records.push(op(DEAD_LETTER_RETRY_EVENT, "op-4", 2, 10));
    let replica = Replica::fed(&records);
    assert_eq!(replica.decision("op-1"), DeadLetterOpOutcome::NotFound);
    assert_eq!(replica.decision("op-2"), DeadLetterOpOutcome::Discarded);
    assert_eq!(replica.decision("op-3"), DeadLetterOpOutcome::NotFound);
    assert_eq!(replica.decision("op-4"), DeadLetterOpOutcome::NotFound);
    assert_eq!(replica.record().waiting_item_ids, vec![item_id(3)]);
}

#[test]
fn replicas_retrying_and_discarding_store_the_same_bytes() {
    let mut records = dead_lettered();
    records.push(op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 7));
    records.push(op(DEAD_LETTER_DISCARD_EVENT, "op-2", 2, 8));
    let one = Replica::fed(&records);
    let two = Replica::fed(&records);
    assert!(one.dead_letters.is_empty());
    assert_eq!(one.writes, two.writes);
}

#[test]
fn a_retry_refused_for_a_full_inbox_is_decided_again_once_it_drains() {
    let mut replica = Replica::fed(&dead_lettered());
    let drained = replica.instance.clone();
    let mut full = replica.record();
    full.waiting_item_ids = (0..engine_core::instance::MAX_WAITING_ITEMS)
        .map(|n| format!("i{n}"))
        .collect();
    replica.instance = Some(full.encode().unwrap());
    replica.feed(&op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 7));
    assert!(!replica.decisions.contains_key("op-1"));

    // The caller retries its 429 with the same key once the inbox drained.
    replica.instance = drained.clone();
    replica.feed(&op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 8));
    assert_eq!(replica.decision("op-1"), DeadLetterOpOutcome::Retried);
    assert!(!replica.dead_letters.contains_key("source-1"));
    assert_eq!(replica.decisions["op-1"].first_decided_at_ms, Some(8_000));

    // A final answer stands for the same call made again.
    let before = replica.writes.len();
    replica.feed(&op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 9));
    assert_eq!(replica.writes.len(), before);
}

/// The sweep's discard of event `n`'s dead letter, as the leader builds it,
/// at journal `offset`.
fn expiry(replica: &Replica, n: u64, offset: u64) -> Record {
    let expires_at_ms = replica.dead_letter(n).expires_at_ms();
    let mut record = crate::instance_supervisor::dead_letter_expiry_record(
        "project-1",
        &inbox(),
        &format!("source-{n}"),
        expires_at_ms,
    )
    .unwrap();
    record.offset = Offset(offset);
    record
}

#[test]
fn a_dead_letter_past_retention_is_discarded_once() {
    let mut replica = Replica::fed(&dead_lettered());
    let swept = expiry(&replica, 1, 7);
    assert_eq!(
        swept.timestamp_ns / 1_000_000,
        6_000 + engine_core::instance_dead_letters::DEAD_LETTER_RETENTION_MS,
        "the discard is dated when the retention ended"
    );
    replica.feed(&swept);
    assert!(!replica.dead_letters.contains_key("source-1"));
    assert!(!replica.kept(1), "its content goes with it");
    assert!(replica.dead_letters.contains_key("source-2"));
    assert!(
        replica.decisions.is_empty(),
        "nobody waits on a sweep's decision"
    );

    // The same record applied again changes nothing.
    let before = replica.writes.len();
    replica.feed(&swept);
    assert_eq!(replica.writes.len(), before);
}

#[test]
fn a_sweep_discards_only_the_dead_letter_it_read_once_its_retention_ended() {
    let mut replica = Replica::fed(&dead_lettered());
    let before = replica.writes.len();
    // Dated before the retention ended.
    let mut early = expiry(&replica, 1, 7);
    early.timestamp_ns -= 1_000_000;
    replica.feed(&early);
    // For an earlier dead letter of the same event.
    let mut other = crate::instance_supervisor::dead_letter_expiry_record(
        "project-1",
        &inbox(),
        "source-1",
        replica.dead_letter(1).expires_at_ms() - 1,
    )
    .unwrap();
    other.timestamp_ns = expiry(&replica, 1, 8).timestamp_ns;
    other.offset = Offset(8);
    replica.feed(&other);
    assert_eq!(replica.writes.len(), before);
    assert!(replica.dead_letters.contains_key("source-1"));
    assert!(replica.kept(1));
}

#[test]
fn a_sweep_forgets_only_decisions_past_their_window() {
    let key = identity().instance_key();
    let week = engine_core::instance_dead_letters::DEAD_LETTER_OP_RETENTION_MS;
    let decided = |first: Option<i64>| StoredDeadLetterOp {
        event_type: DEAD_LETTER_RETRY_EVENT.into(),
        event_id: "source-1".into(),
        outcome: DeadLetterOpOutcome::Retried,
        first_decided_at_ms: first,
    };
    let at = |ms: i64| {
        let mut record = journal(&inbox(), "x", serde_json::json!({}), &[], 1);
        record.timestamp_ns = ms * 1_000_000;
        record
    };
    let decisions = || {
        vec![
            ("due".to_string(), Some(decided(Some(1_000)))),
            ("later".to_string(), Some(decided(Some(2_000)))),
            ("old".to_string(), Some(decided(None))),
            ("gone".to_string(), None),
        ]
    };
    assert!(forget(&at(1_000 + week - 1), 0, &key, decisions()).is_empty());
    let ops = forget(&at(1_000 + week), 0, &key, decisions());
    assert_eq!(ops.len(), 1);
    assert!(matches!(
        &ops[0],
        StoreOp::DeleteInstanceDeadLetterOp { op_id, expires_at_ms, .. }
            if op_id == "due" && *expires_at_ms == 1_000 + week
    ));
}

#[test]
fn a_full_inbox_kept_by_an_older_build_is_decided_again() {
    let mut replica = Replica::fed(&dead_lettered());
    replica.decisions.insert(
        "op-1".into(),
        StoredDeadLetterOp {
            event_type: DEAD_LETTER_RETRY_EVENT.into(),
            event_id: "source-1".into(),
            outcome: DeadLetterOpOutcome::InboxFull,
            first_decided_at_ms: None,
        },
    );
    replica.feed(&op(DEAD_LETTER_RETRY_EVENT, "op-1", 1, 7));
    assert_eq!(replica.decision("op-1"), DeadLetterOpOutcome::Retried);
}
