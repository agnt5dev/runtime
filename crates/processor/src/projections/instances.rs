//! Instance projection.
//!
//! Folds an instance's journal records into its one live record. The fold is
//! pure: it reads only the current record and the journal record, so every
//! replica that applies the same journal in the same order reaches the same
//! record, byte for byte.
//!
//! The obligation hook ([`project_record`]) runs for every journal record the
//! processor applies. It folds instance records and the endings of
//! instance-owned runs into the record, and in the same store write keeps the
//! instance's obligation: present exactly while the instance is idle, not
//! stopped, and has items waiting, which is when its leader must decide.

use engine_core::error::{EngineError, EngineResult};
use engine_core::instance::{
    thread_hash, validate_generation, validate_id, validate_item_id, validate_principals,
    InboxItem, InstanceCreated, InstanceError, InstanceEvent, InstanceKey, InstanceRecord,
    PendingResume, RunEnd, RunStart, StoredInboxItem, StoredPrincipals, StoredResumeRequest,
    WaitingRun, INBOX_ITEM_EVENT, INSTANCE_CREATED_EVENT, INSTANCE_DECISION_HOLD,
    INSTANCE_DECISION_RESUME, INSTANCE_DECISION_START, INSTANCE_MESSAGE_EVENT,
    INSTANCE_PRINCIPALS_SET_EVENT, INSTANCE_RESUME_REQUESTED_EVENT, INSTANCE_STOPPED_EVENT,
    INSTANCE_STOP_LIFTED_EVENT, INSTANCE_WAIT_RELEASE, MAX_WAITING_RUNS, META_INSTANCE_DECISION,
    META_INSTANCE_INBOX_RUN_ID, META_INSTANCE_ITEM_IDS, META_INSTANCE_RESUME_REQUEST_OFFSET,
    META_INSTANCE_SEQUENCE, META_INSTANCE_THREAD_ID, META_INSTANCE_WAIT,
};
use engine_core::instance_dead_letters::{
    dead_letter_order, events_kept, DeadLetterCause, DeadLetterEntry, KeptEvent,
    TERMINAL_REASON_META,
};
use engine_core::instance_placement::{is_instance_run_id, parse_inbox_run_id};
use engine_core::storage_contract::ProjectionStateReader;
use engine_core::types::Record;
use engine_proto::Run;
use prost::Message;
use tracing::warn;

use crate::projections::{ProjectionResult, StoreOp};
use crate::run_state_machine::RunStatus;

/// What applying a run start does to the instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartOutcome {
    /// The run takes its items and the instance's turn. Only an accepted start
    /// may be dispatched to a worker.
    Accepted,
    /// The start was for the next sequence, but the instance changed between
    /// the supervisor's decision and its append. The sequence is used up, the
    /// items keep waiting, and the rejection triggers a fresh decision.
    Rejected(StartRejection),
    /// The start isn't for the next sequence. Its sequence was already used up
    /// by an earlier start, or was never one the supervisor could choose. The
    /// record doesn't change at all, so a duplicate applies as a no-op.
    Stale { expected: u64, got: u64 },
}

/// Why a start for the next sequence was rejected when applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartRejection {
    /// An operator stopped the instance.
    Stopped,
    /// Another run holds the instance's turn, including one still retrying.
    ActiveRun { run_id: String },
    /// A run already took this item, or it never arrived.
    ItemNotWaiting { item_id: String },
    /// A run waits for a signal in the start's thread, so the thread's events
    /// wait behind that signal. A start that names no thread is
    /// refused while any run waits, since it can't be checked against them.
    ThreadWaiting,
    /// The start couldn't be read or checked; it is never dispatched.
    Invalid,
    /// A resume for a run that isn't the active one, a pause that isn't
    /// waiting, or a request already applied.
    ResumeNotPending,
}

/// Apply one instance journal record to the instance's current record.
///
/// Returns the new record, or an error when the journal record is malformed,
/// names a different instance or generation, arrives for an instance in the
/// wrong state (a creation for one that exists; anything but a creation or a
/// trusted item for one that doesn't), or would make the record larger than
/// its 64 KiB limit. On an error the current record is left as it was.
pub fn fold(
    existing: Option<InstanceRecord>,
    event: &InstanceEvent,
) -> Result<InstanceRecord, InstanceError> {
    let record = match (existing, event) {
        (None, InstanceEvent::Created(created)) => create(created)?,
        (Some(record), InstanceEvent::Created(_)) => {
            return Err(InstanceError::AlreadyExists {
                generation: record.generation,
            })
        }
        // The customer's authenticated backend creates an instance on first
        // use. Its gateway can't tell whether the instance exists, so the
        // item says it may create one, and the fold decides here.
        (None, InstanceEvent::ItemAccepted { key, item }) if item.create_if_absent => {
            let mut record = create(&InstanceCreated {
                key: key.clone(),
                generation: item.generation,
                principals: Vec::new(),
            })?;
            accept_item(&mut record, key, item)?;
            record
        }
        (None, other) => {
            return Err(InstanceError::Missing {
                event: other.name(),
            })
        }
        (Some(mut record), event) => {
            apply(&mut record, event)?;
            record
        }
    };
    // Encoding is the size check, so the limit is on the exact bytes stored.
    record.encode()?;
    Ok(record)
}

/// Check a run start against the record at the point it is applied. The
/// sequence is checked first: a start for a sequence already used up must
/// change nothing, even if the instance is stopped or busy by then. Then: not
/// stopped, no run active, no run waiting in its thread, and every item still
/// waiting. The projection that
/// dispatches a start uses this too, so only an accepted start reaches a
/// worker.
pub fn check_start(record: &InstanceRecord, start: &RunStart) -> StartOutcome {
    if start.sequence != record.next_run_sequence {
        return StartOutcome::Stale {
            expected: record.next_run_sequence,
            got: start.sequence,
        };
    }
    if record.stopped {
        return StartOutcome::Rejected(StartRejection::Stopped);
    }
    if let Some(run_id) = &record.active_run_id {
        return StartOutcome::Rejected(StartRejection::ActiveRun {
            run_id: run_id.clone(),
        });
    }
    if !record.waiting_runs.is_empty() {
        let thread_waits = start
            .thread_id
            .as_deref()
            .is_none_or(|thread| record.waiting_in_thread(&thread_hash(thread)).is_some());
        if thread_waits {
            return StartOutcome::Rejected(StartRejection::ThreadWaiting);
        }
    }
    if let Some(item_id) = start
        .item_ids
        .iter()
        .find(|item_id| !record.waiting_item_ids.contains(item_id))
    {
        return StartOutcome::Rejected(StartRejection::ItemNotWaiting {
            item_id: item_id.clone(),
        });
    }
    StartOutcome::Accepted
}

fn create(created: &InstanceCreated) -> Result<InstanceRecord, InstanceError> {
    created.key.validate()?;
    validate_generation(created.generation)?;
    validate_principals(&created.principals)?;
    Ok(InstanceRecord::new(created.key.clone(), created.generation))
}

fn apply(record: &mut InstanceRecord, event: &InstanceEvent) -> Result<(), InstanceError> {
    match event {
        InstanceEvent::Created(_) => unreachable!("creation is handled by fold"),
        InstanceEvent::ItemAccepted { key, item } => accept_item(record, key, item)?,
        InstanceEvent::RunStarted(start) => {
            validate_start(start)?;
            match check_start(record, start) {
                StartOutcome::Accepted => {
                    record
                        .waiting_item_ids
                        .retain(|item_id| !start.item_ids.contains(item_id));
                    record.active_run_id = Some(start.run_id.clone());
                    record.next_run_sequence += 1;
                }
                // The run id is derived from the sequence, so the sequence is
                // used up even though the run never starts: the next decision
                // gets a new id instead of colliding with this one.
                StartOutcome::Rejected(_) => {
                    record.next_run_sequence += 1;
                    record.rejected_decisions += 1;
                }
                // Not counted as a rejection: this sequence was already
                // decided, and that decision already triggered whatever
                // followed. Counting it would only change later resume and
                // attempt ids, and a duplicate must apply as a no-op.
                StartOutcome::Stale { .. } => {}
            }
        }
        InstanceEvent::RunEnded(end) => {
            // A waiting run that ends, such as one cancelled while it waits,
            // leaves the list. An ending for any other run, such as a
            // cancelled start that was rejected and never ran, leaves the
            // instance as it is.
            if record.active_run_id.as_deref() == Some(end.run_id.as_str()) {
                record.active_run_id = None;
                record.resume_requested = None;
                record.active_paused = false;
                record.approvals_waiting.clear();
            } else {
                record
                    .waiting_runs
                    .retain(|waiting| waiting.run_id != end.run_id);
            }
        }
        InstanceEvent::RunPaused { run_id } => {
            if record.active_run_id.as_deref() == Some(run_id.as_str()) {
                record.active_paused = true;
            }
        }
        InstanceEvent::RunWaiting {
            run_id,
            thread_id,
            held_items,
            wait_id,
        } => {
            if record.active_run_id.as_deref() == Some(run_id.as_str()) {
                let thread_hash = thread_hash(thread_id);
                // Past the limit the run stays the active run, paused. So
                // does one with a request already standing, which stays on
                // the active run's path.
                let release = record.waiting_runs.len() < MAX_WAITING_RUNS
                    && record.resume_requested.is_none()
                    && record.waiting_in_thread(&thread_hash).is_none();
                if release {
                    record.waiting_runs.push(WaitingRun {
                        run_id: run_id.clone(),
                        thread_hash,
                        held_items: *held_items,
                        resume_request_offset: None,
                        // The run's open approval requests go with it, with
                        // the wait they belong to.
                        unanswered_requests: std::mem::take(&mut record.approvals_waiting).len()
                            as u64,
                        wait_id: wait_id.clone(),
                    });
                    record.active_run_id = None;
                    record.active_paused = false;
                } else {
                    record.active_paused = true;
                }
            }
        }
        InstanceEvent::RunHeld(hold) => {
            // The hold is the run's resume request too, unless a request
            // already stands (it can't while the run held an attempt).
            if record.active_run_id.as_deref() == Some(hold.run_id.as_str()) {
                record.active_paused = true;
                if record.resume_requested.is_none() {
                    record.resume_requested = Some(hold.clone());
                }
            }
        }
        InstanceEvent::ResumeRequested(request) => {
            // Only the active run or a waiting run can be resumed, and one
            // request per pause: the first stands until it is applied or the
            // run ends.
            if record.active_run_id.as_deref() == Some(request.run_id.as_str()) {
                if record.resume_requested.is_none() {
                    record.resume_requested = Some(request.clone());
                }
            } else if let Some(waiting) = record
                .waiting_runs
                .iter_mut()
                .find(|waiting| waiting.run_id == request.run_id)
            {
                if waiting.resume_request_offset.is_none() {
                    waiting.resume_request_offset = Some(request.request_offset);
                }
            }
        }
        InstanceEvent::ResumeApplied(request) => {
            if record.resume_requested.as_ref() == Some(request) {
                record.resume_requested = None;
                // The resumed run is queued for a new attempt.
                record.active_paused = false;
                record.approvals_waiting.clear();
            } else if record.active_run_id.is_none()
                && record.waiting_run(&request.run_id).is_some_and(|waiting| {
                    waiting.resume_request_offset == Some(request.request_offset)
                })
            {
                // The waiting run is the active run again, the same run. It
                // takes no items.
                record
                    .waiting_runs
                    .retain(|waiting| waiting.run_id != request.run_id);
                record.active_run_id = Some(request.run_id.clone());
                record.active_paused = false;
            }
        }
        InstanceEvent::ApprovalWaiting {
            run_id,
            request_ids,
        } => {
            let mut waiting = request_ids.clone();
            waiting.sort_unstable();
            waiting.dedup();
            // Only the active run commits a wait: a waiting run holds no
            // lease, and the mark that moves a run aside comes after its
            // wait in one batch.
            if record.active_run_id.as_deref() == Some(run_id.as_str()) {
                // An answer may be applied before its wait only if the wait
                // is replayed; whatever is already answered stays answered.
                record.approvals_waiting = waiting;
            }
        }
        // An answer counts against the run's wait wherever the run waits: on
        // the active slot, or in the list of waiting runs. A waiting run
        // keeps a count, not ids, so only an answer naming its wait counts.
        InstanceEvent::ApprovalAnswered {
            run_id,
            request_id,
            wait_id,
        } => {
            if record.active_run_id.as_deref() == Some(run_id.as_str()) {
                record.approvals_waiting.retain(|id| id != request_id);
            } else if let Some(waiting_run) = waiting_run_mut(record, run_id) {
                if wait_id.is_some() && waiting_run.wait_id == *wait_id {
                    waiting_run.unanswered_requests =
                        waiting_run.unanswered_requests.saturating_sub(1);
                }
            }
        }
        InstanceEvent::Stopped => record.stopped = true,
        InstanceEvent::StopLifted => record.stopped = false,
        InstanceEvent::MessageRecorded { at_ns } => record.note_message(*at_ns),
        // The list is kept beside the record, which doesn't change: a run
        // already started keeps going, and the next one reads the new list.
        InstanceEvent::PrincipalsSet(set) => validate_principals(&set.principals)?,
        InstanceEvent::ItemWithdrawn {
            item_id,
            conversation_id,
        } => {
            let waited = record.waiting_item_ids.contains(item_id);
            record.waiting_item_ids.retain(|waiting| waiting != item_id);
            // An item in a waiting run's thread was counted as held there.
            // Left in the count, it would hide a ready item in another thread
            // from the leader until the waiting run resumes.
            if let (true, Some(conversation_id)) = (waited, conversation_id) {
                let thread_hash = thread_hash(conversation_id);
                if let Some(waiting) = record
                    .waiting_runs
                    .iter_mut()
                    .find(|waiting| waiting.thread_hash == thread_hash)
                {
                    waiting.held_items = waiting.held_items.saturating_sub(1);
                }
            }
        }
        InstanceEvent::ItemRetried {
            item_id,
            conversation_id,
        } => wait(record, item_id, conversation_id),
    }
    Ok(())
}

fn waiting_run_mut<'a>(record: &'a mut InstanceRecord, run_id: &str) -> Option<&'a mut WaitingRun> {
    record
        .waiting_runs
        .iter_mut()
        .find(|waiting| waiting.run_id == run_id)
}

fn accept_item(
    record: &mut InstanceRecord,
    key: &InstanceKey,
    item: &InboxItem,
) -> Result<(), InstanceError> {
    item.validate()?;
    if *key != record.key || item.inbox_key != record.key.inbox_key {
        return Err(InstanceError::Invalid(
            "inbox.item names a different instance".into(),
        ));
    }
    // An item for another generation was meant for a deleted instance, or for
    // one not created yet; neither may land in this one.
    if item.generation != record.generation {
        return Err(InstanceError::Invalid(format!(
            "inbox.item is for generation {}, the instance is at {}",
            item.generation, record.generation
        )));
    }
    // Items wait while the instance is stopped too; only the start is held.
    wait(record, &item.item_id, &item.conversation_id);
    Ok(())
}

/// Put an item on the waiting list, accepted or retried. An id already
/// waiting is the same item applied again.
fn wait(record: &mut InstanceRecord, item_id: &str, conversation_id: &str) {
    if record
        .waiting_item_ids
        .iter()
        .any(|waiting| waiting == item_id)
    {
        return;
    }
    record.waiting_item_ids.push(item_id.to_string());
    // An item for a waiting run's thread waits behind its signal.
    if !record.waiting_runs.is_empty() {
        let thread_hash = thread_hash(conversation_id);
        if let Some(waiting) = record
            .waiting_runs
            .iter_mut()
            .find(|waiting| waiting.thread_hash == thread_hash)
        {
            waiting.held_items += 1;
        }
    }
}

/// A start the supervisor could never have built: these are refused as
/// malformed, not counted as rejected decisions.
fn validate_start(start: &RunStart) -> Result<(), InstanceError> {
    validate_id("run_id", &start.run_id)?;
    if start.item_ids.is_empty() {
        return Err(InstanceError::Invalid(
            "a run start takes at least one item".into(),
        ));
    }
    for (index, item_id) in start.item_ids.iter().enumerate() {
        validate_item_id(item_id)?;
        if start.item_ids[..index].contains(item_id) {
            return Err(InstanceError::Invalid(format!(
                "a run start names item {item_id} twice"
            )));
        }
    }
    Ok(())
}

/// The instance a journal record changes, and how.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstanceChange {
    pub key: InstanceKey,
    pub event: InstanceEvent,
}

/// Find the instance change a journal record makes, if any.
///
/// The instance's own records (`instance.created`, `inbox.item`, stop and
/// lift) live under its inbox id, which names the instance. An instance-owned
/// run's ending is found from the run as projected: it ends for good when its
/// status becomes completed, failed or cancelled (a failure with attempts left
/// is still retrying), and its run carries the inbox it belongs to.
pub fn instance_change(
    record: &Record,
    existing_run: Option<&[u8]>,
    run_result: &ProjectionResult,
) -> Result<Option<InstanceChange>, InstanceError> {
    if matches!(
        record.event_type.as_str(),
        INSTANCE_CREATED_EVENT
            | INBOX_ITEM_EVENT
            | INSTANCE_STOPPED_EVENT
            | INSTANCE_STOP_LIFTED_EVENT
            | INSTANCE_PRINCIPALS_SET_EVENT
    ) {
        let key = parse_inbox_run_id(&record.run_id)
            .ok_or_else(|| InstanceError::Invalid("record is not under an inbox id".into()))?
            .instance_key();
        return Ok(
            InstanceEvent::from_journal(&key, &record.event_type, &record.data)?
                .map(|event| InstanceChange { key, event }),
        );
    }
    // A message on the inbox counts toward the instance's hourly limit. It
    // is folded at its record's time, so every replica keeps the same times.
    if record.event_type == INSTANCE_MESSAGE_EVENT {
        let Some(identity) = parse_inbox_run_id(&record.run_id) else {
            return Ok(None);
        };
        return Ok(Some(InstanceChange {
            key: identity.instance_key(),
            event: InstanceEvent::MessageRecorded {
                at_ns: record.timestamp_ns,
            },
        }));
    }
    if !is_instance_run_id(&record.run_id) {
        return Ok(None);
    }
    if let Some(event) = approval_event(record) {
        let key = instance_of_run(existing_run)
            .ok_or_else(|| InstanceError::Invalid("approval names no instance run".into()))?;
        return Ok(Some(InstanceChange { key, event }));
    }
    if record.event_type == INSTANCE_RESUME_REQUESTED_EVENT {
        let key = existing_run
            .and_then(|data| Run::decode(data).ok())
            .and_then(|run| run.metadata.get(META_INSTANCE_INBOX_RUN_ID).cloned())
            .and_then(|inbox| parse_inbox_run_id(&inbox))
            .ok_or_else(|| InstanceError::Invalid("resume names no instance run".into()))?
            .instance_key();
        return Ok(Some(InstanceChange {
            key,
            event: InstanceEvent::ResumeRequested(PendingResume {
                run_id: record.run_id.clone(),
                request_offset: record.offset.0,
            }),
        }));
    }
    // The engine service marked this pause as one that releases the instance.
    let marked_release = record.event_type == "run.paused"
        && record
            .metadata
            .get(META_INSTANCE_WAIT)
            .is_some_and(|wait| wait == INSTANCE_WAIT_RELEASE);
    let before = existing_run.and_then(|data| Run::decode(data).ok());
    // A pull worker reports a pause as workflow.paused, then run.paused, and
    // the run is already paused by the second. That one changes no run, but
    // its mark still releases the instance, so it is read against the run as
    // it stands.
    let Some(run) = run_result
        .run_data()
        .and_then(|data| Run::decode(data).ok())
        .or_else(|| marked_release.then(|| before.clone()).flatten())
    else {
        return Ok(None);
    };
    let ended = |status: &str| {
        matches!(
            RunStatus::from_str(status),
            Some(RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled)
        )
    };
    let paused = |status: &str| RunStatus::from_str(status) == Some(RunStatus::Paused);
    let was = |test: &dyn Fn(&str) -> bool| before.as_ref().is_some_and(|run| test(&run.status));
    let held = record.event_type == "run.paused"
        && record
            .metadata
            .get(META_INSTANCE_DECISION)
            .is_some_and(|decision| decision == INSTANCE_DECISION_HOLD);
    // Only a run whose start named its thread can wait without the instance.
    let released_thread = (marked_release && !held)
        .then(|| run.metadata.get(META_INSTANCE_THREAD_ID))
        .flatten()
        .filter(|thread| !thread.is_empty());
    let event = if ended(&run.status) && !was(&ended) {
        InstanceEvent::RunEnded(RunEnd {
            run_id: record.run_id.clone(),
            item_ids: run
                .metadata
                .get(META_INSTANCE_ITEM_IDS)
                .map(|ids| ids.split(',').map(str::to_string).collect())
                .unwrap_or_default(),
            events_kept: events_kept(&run.metadata),
            // A cancel's record says why the runtime cancelled it; the run
            // keeps only a failure's.
            dead_letter: DeadLetterCause::of_ended_run(
                &run.status,
                record
                    .metadata
                    .get(TERMINAL_REASON_META)
                    .or_else(|| run.metadata.get(TERMINAL_REASON_META))
                    .map(String::as_str),
                &run.error_code,
                &run.error_message,
            ),
            // Read from the store by `project_record`.
            events: Vec::new(),
        })
    } else if paused(&run.status) && released_thread.is_some() {
        // Folding it twice changes nothing: the fold moves the run aside only
        // while it is the active run.
        InstanceEvent::RunWaiting {
            run_id: record.run_id.clone(),
            thread_id: released_thread.cloned().unwrap_or_default(),
            held_items: 0,
            wait_id: wait_id_of(record),
        }
    } else if paused(&run.status) && !was(&paused) {
        // A resume is the leader's and is folded where it is applied, so only
        // the pause is found here.
        if held {
            InstanceEvent::RunHeld(PendingResume {
                run_id: record.run_id.clone(),
                request_offset: record.offset.0,
            })
        } else {
            InstanceEvent::RunPaused {
                run_id: record.run_id.clone(),
            }
        }
    } else {
        return Ok(None);
    };
    let key = run
        .metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .and_then(|inbox| parse_inbox_run_id(inbox))
        .ok_or_else(|| InstanceError::Invalid("instance run names no inbox".into()))?
        .instance_key();
    Ok(Some(InstanceChange { key, event }))
}

/// The approval wait a record names, if it names one.
fn wait_id_of(record: &Record) -> Option<String> {
    record
        .metadata
        .get(engine_core::tool_policy::META_WAIT_ID)
        .filter(|wait_id| !wait_id.is_empty())
        .cloned()
}

/// The instance an instance-owned run belongs to, from the run as projected.
fn instance_of_run(existing_run: Option<&[u8]>) -> Option<InstanceKey> {
    existing_run
        .and_then(|data| Run::decode(data).ok())
        .and_then(|run| run.metadata.get(META_INSTANCE_INBOX_RUN_ID).cloned())
        .and_then(|inbox| parse_inbox_run_id(&inbox))
        .map(|identity| identity.instance_key())
}

/// A tool-policy wait or answer, which only the runtime writes. A resolution
/// without the tool policy's kind is another approval's and changes nothing.
fn approval_event(record: &Record) -> Option<InstanceEvent> {
    use engine_core::tool_policy::{APPROVAL_WAITING_EVENT, META_APPROVAL_ID};
    match record.event_type.as_str() {
        APPROVAL_WAITING_EVENT => {
            let data: serde_json::Value = serde_json::from_slice(&record.data).ok()?;
            let request_ids = data["requests"]
                .as_array()?
                .iter()
                .filter_map(|request| request["request_id"].as_str().map(str::to_string))
                .collect();
            Some(InstanceEvent::ApprovalWaiting {
                run_id: record.run_id.clone(),
                request_ids,
            })
        }
        "approval.resolved" if engine_core::tool_policy::is_tool_policy_record(record) => {
            Some(InstanceEvent::ApprovalAnswered {
                run_id: record.run_id.clone(),
                request_id: record.metadata.get(META_APPROVAL_ID)?.clone(),
                wait_id: wait_id_of(record),
            })
        }
        _ => None,
    }
}

/// Whether the instance's leader must decide what it does next.
///
/// A stopped instance needs one only to hold its active run while that run
/// holds an attempt; a paused or waiting run holds none, and nothing resumes
/// until the lift. With no active run, it needs one when a ready
/// item may wait or a waiting run has a resume request.
pub fn needs_decision(record: &InstanceRecord) -> bool {
    if record.stopped {
        return record.active_run_id.is_some() && !record.active_paused;
    }
    match (&record.active_run_id, &record.resume_requested) {
        (None, _) => {
            record.ready_item_may_wait() || record.waiting_runs.iter().any(WaitingRun::resume_ready)
        }
        // A wait resumes only once every request in it is answered.
        (Some(active), Some(resume)) => {
            *active == resume.run_id && record.approvals_waiting.is_empty()
        }
        (Some(_), None) => false,
    }
}

fn had_request(before: &Option<PendingResume>, request: &PendingResume) -> bool {
    before.as_ref() == Some(request)
}

/// The resume request a waiting run has, if it is waiting and has one.
fn waiting_request(record: Option<&InstanceRecord>, run_id: &str) -> Option<u64> {
    record?.waiting_run(run_id)?.resume_request_offset
}

/// The waiting runs the leader may resume: asked for, with every request of
/// their wait answered.
fn ready_waiting_runs(record: Option<&InstanceRecord>) -> Vec<&str> {
    record
        .map(|record| {
            record
                .waiting_runs
                .iter()
                .filter(|waiting| waiting.resume_ready())
                .map(|waiting| waiting.run_id.as_str())
                .collect()
        })
        .unwrap_or_default()
}

/// What a stamped run's end does with the events it kept: deletes their
/// content when they are done, or leaves it where it is and puts an entry for
/// each in the instance's dead-letter queue, at the ending record's place and
/// time, so every replica writes the same bytes.
fn kept_events_ops(
    record: &Record,
    partition_id: u32,
    key: &InstanceKey,
    end: &RunEnd,
) -> Result<Vec<StoreOp>, InstanceError> {
    let Some(cause) = &end.dead_letter else {
        return Ok(end
            .item_ids
            .iter()
            .map(|item_id| StoreOp::DeleteInboxItemContent {
                key: key.clone(),
                item_id: item_id.clone(),
            })
            .collect());
    };
    let dead_lettered_at_ms = record.timestamp_ns.div_euclid(1_000_000);
    let mut ops = Vec::with_capacity(end.item_ids.len());
    for (index, item_id) in end.item_ids.iter().enumerate() {
        let event = end
            .events
            .iter()
            .find(|event| &event.item_id == item_id)
            .cloned()
            .unwrap_or_else(|| KeptEvent::of(item_id, None));
        let entry = DeadLetterEntry {
            event,
            run_id: end.run_id.clone(),
            cause: cause.clone(),
            dead_lettered_at_ms,
            order: dead_letter_order(record.offset.0, index),
        };
        ops.push(StoreOp::PutInstanceDeadLetter {
            partition_id,
            key: key.clone(),
            event_id: entry.event.event_id.clone(),
            order: entry.order,
            expires_at_ms: entry.expires_at_ms(),
            data: serde_json::to_vec(&entry)
                .map_err(|error| InstanceError::Encoding(error.to_string()))?,
        });
    }
    crate::metrics::record_instance_dead_lettered(
        partition_id,
        cause.reason.as_str(),
        end.item_ids.len() as u64,
    );
    Ok(ops)
}

/// The store writes for one instance change, given the record as it was.
///
/// The obligation is written when the instance starts needing a decision and
/// deleted when it stops needing one, so it records when the need began and
/// the start delay can be measured from it. A change the fold refuses writes
/// nothing; the caller reports it.
pub fn instance_ops(
    record: &Record,
    partition_id: u32,
    existing: Option<&[u8]>,
    change: &InstanceChange,
) -> Result<Vec<StoreOp>, InstanceError> {
    let before = existing.map(InstanceRecord::decode).transpose()?;
    let needed_before = before.as_ref().is_some_and(needs_decision);
    let before_resume = before
        .as_ref()
        .and_then(|record| record.resume_requested.clone());
    let before_waiting: Vec<WaitingRun> = before
        .as_ref()
        .map(|record| record.waiting_runs.clone())
        .unwrap_or_default();
    let mut waiting_request_recorded = false;
    if let InstanceEvent::ResumeRequested(request) = &change.event {
        waiting_request_recorded = waiting_request(before.as_ref(), &request.run_id).is_none();
    }
    let ready_before: Vec<String> = ready_waiting_runs(before.as_ref())
        .into_iter()
        .map(str::to_string)
        .collect();
    // Only the run that has the instance's turn, or one waiting aside, took
    // events still kept for it: any other ending, such as a rejected start's,
    // took none.
    let kept_events_end = match &change.event {
        InstanceEvent::RunEnded(end) if end.events_kept => before
            .as_ref()
            .filter(|record| {
                record.active_run_id.as_deref() == Some(end.run_id.as_str())
                    || record
                        .waiting_runs
                        .iter()
                        .any(|waiting| waiting.run_id == end.run_id)
            })
            .map(|_| end),
        _ => None,
    };
    let after = fold(before, &change.event)?;
    // A waiting run became resumable: its request arrived with its wait
    // complete, or its wait's last answer arrived after its request.
    let newly_ready = ready_waiting_runs(Some(&after))
        .iter()
        .any(|run_id| !ready_before.iter().any(|ready| ready == run_id));
    waiting_request_recorded &= matches!(
        &change.event,
        InstanceEvent::ResumeRequested(request)
            if waiting_request(Some(&after), &request.run_id) == Some(request.request_offset)
    );
    let mut ops = vec![StoreOp::PutInstance {
        key: change.key.clone(),
        data: after.encode()?,
    }];
    if let InstanceEvent::RunWaiting { run_id, .. } = &change.event {
        if after.active_run_id.as_deref() == Some(run_id.as_str()) {
            crate::metrics::record_instance_wait_kept_active(partition_id);
        }
    }
    ops.extend(waiting_count_op(
        partition_id,
        &change.key,
        before_waiting.len(),
        after.waiting_runs.len(),
    ));
    if let Some(end) = kept_events_end {
        ops.extend(kept_events_ops(record, partition_id, &change.key, end)?);
    }
    if let InstanceEvent::ItemAccepted { item, .. } = &change.event {
        // The item waits beside the record until a run takes it, with its
        // content and the metadata the run will carry.
        let content = serde_json::from_slice::<serde_json::Value>(&record.data)
            .ok()
            .and_then(|mut data| data.get_mut("content").map(serde_json::Value::take))
            .unwrap_or(serde_json::Value::Null);
        let stored = StoredInboxItem {
            item: item.clone(),
            content,
            run_metadata: record
                .metadata
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            accepted_offset: Some(record.offset.0),
        };
        ops.push(StoreOp::PutInboxItemContent {
            key: change.key.clone(),
            item_id: item.item_id.clone(),
            data: serde_json::to_vec(&stored)
                .map_err(|error| InstanceError::Encoding(error.to_string()))?,
        });
    }
    // The principals an explicit creation names, with the create call's id,
    // or a change's whole new list. An instance its first event made has no
    // entry, and none. The create id lets a retried create be answered from
    // here rather than from the instance's whole journal; a change drops it,
    // and a create retried after one reads the journal.
    let principals = match &change.event {
        InstanceEvent::Created(created) => Some(StoredPrincipals {
            principals: created.principals.clone(),
            create_id: record
                .metadata
                .get(engine_core::instance::META_INSTANCE_CREATE_ID)
                .cloned(),
        }),
        InstanceEvent::PrincipalsSet(set) => Some(StoredPrincipals {
            principals: set.principals.clone(),
            create_id: None,
        }),
        _ => None,
    };
    if let Some(principals) = principals {
        ops.push(StoreOp::PutInstancePrincipals {
            key: change.key.clone(),
            data: serde_json::to_vec(&principals)
                .map_err(|error| InstanceError::Encoding(error.to_string()))?,
        });
    }
    if let InstanceEvent::ResumeRequested(request) = &change.event {
        if after.resume_requested.as_ref() == Some(request) && !had_request(&before_resume, request)
        {
            ops.push(StoreOp::PutInstanceResumeRequest {
                key: change.key.clone(),
                data: serde_json::to_vec(&StoredResumeRequest::from_record(record))
                    .map_err(|error| InstanceError::Encoding(error.to_string()))?,
            });
        }
    }
    if let InstanceEvent::RunHeld(hold) = &change.event {
        if after.resume_requested.as_ref() == Some(hold) && !had_request(&before_resume, hold) {
            ops.push(StoreOp::PutInstanceResumeRequest {
                key: change.key.clone(),
                data: serde_json::to_vec(&hold_resume_request(record))
                    .map_err(|error| InstanceError::Encoding(error.to_string()))?,
            });
        }
    }
    if before_resume.is_some() && after.resume_requested.is_none() {
        ops.push(StoreOp::DeleteInstanceResumeRequest {
            key: change.key.clone(),
        });
    }
    if waiting_request_recorded {
        ops.push(StoreOp::PutInstanceWaitingResumeRequest {
            key: change.key.clone(),
            run_id: record.run_id.clone(),
            data: serde_json::to_vec(&StoredResumeRequest::from_record(record))
                .map_err(|error| InstanceError::Encoding(error.to_string()))?,
        });
    }
    // A waiting run that left the list with its request unapplied, such as
    // one cancelled while it waited, takes its request with it.
    for waiting in &before_waiting {
        if waiting.resume_request_offset.is_some()
            && waiting_request(Some(&after), &waiting.run_id).is_none()
        {
            ops.push(StoreOp::DeleteInstanceWaitingResumeRequest {
                key: change.key.clone(),
                run_id: waiting.run_id.clone(),
            });
        }
    }
    // A waiting run that becomes resumable rewrites an obligation already
    // standing, such as one for another thread's ready items, so the
    // decision's delay is measured from its request, or from its wait's last
    // answer when that comes after.
    let needed_after = needs_decision(&after);
    if needed_after && (!needed_before || newly_ready) {
        ops.push(put_obligation(
            partition_id,
            &change.key,
            change.event.name(),
            record,
        )?);
    } else if needed_before && !needed_after {
        ops.push(StoreOp::DeleteInstanceObligation {
            partition_id,
            key: change.key.clone(),
        });
    }
    Ok(ops)
}

/// The obligation for the instance's leader to decide, with the record that
/// raised it, from which the decision's delay is measured.
fn put_obligation(
    partition_id: u32,
    key: &InstanceKey,
    trigger: &str,
    record: &Record,
) -> Result<StoreOp, InstanceError> {
    Ok(StoreOp::PutInstanceObligation {
        partition_id,
        key: key.clone(),
        data: serde_json::to_vec(&serde_json::json!({
            "trigger": trigger,
            "offset": record.offset.0,
            "timestamp_ns": record.timestamp_ns,
        }))
        .map_err(|error| InstanceError::Encoding(error.to_string()))?,
    })
}

/// The write that keeps the partition's count of an instance's waiting runs,
/// when the count changed. Nothing is written while none wait, so hold mode
/// writes nothing new.
fn waiting_count_op(
    partition_id: u32,
    key: &InstanceKey,
    before: usize,
    after: usize,
) -> Option<StoreOp> {
    match (before == after, after) {
        (true, _) => None,
        (false, 0) => Some(StoreOp::DeleteInstanceWaitingCount {
            partition_id,
            key: key.clone(),
        }),
        (false, count) => Some(StoreOp::PutInstanceWaitingCount {
            partition_id,
            key: key.clone(),
            count: count as u64,
        }),
    }
}

/// The `run.resumed` a lift continues a held run with: no answer, and the
/// run's own metadata from the hold, without the hold's fence and mark. The
/// resumed run is queued for a new attempt on the same deployment, which
/// replays what the stopped attempt recorded.
fn hold_resume_request(hold: &Record) -> StoredResumeRequest {
    let mut metadata = hold.metadata.clone();
    engine_core::lease_fence::strip_stale_resume_metadata(&mut metadata);
    engine_core::instance::strip_instance_decision(&mut metadata);
    metadata.insert(
        engine_core::instance::META_INSTANCE_RESUME_LIFT.to_string(),
        "true".to_string(),
    );
    let mut request = StoredResumeRequest::from_record(&Record {
        data: Default::default(),
        metadata,
        ..hold.clone()
    });
    request.request_offset = hold.offset.0;
    request
}

/// The obligation hook for one journal record: load the instance it changes,
/// fold the change, and return the writes that commit with the record's other
/// projections. A change the fold refuses is logged and writes nothing, the
/// same on every replica, so it can never stall the partition.
pub async fn project_record<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    existing_run: Option<&[u8]>,
    run_result: &ProjectionResult,
) -> EngineResult<Vec<StoreOp>> {
    // A keyed timer's set is on the inbox, but changes the key index, not
    // the instance record.
    if let Some(ops) =
        crate::projections::instance_timers::project_record(store, record, partition_id).await?
    {
        return Ok(ops);
    }
    // A state change or kept reads are on the inbox too, and change only the
    // instance's state.
    if let Some(ops) = crate::projections::instance_state::project_record(store, record).await? {
        return Ok(ops);
    }
    // So are a cron's set and cancel and an occurrence's fire: they change
    // the cron index.
    if let Some(ops) =
        crate::projections::instance_crons::project_record(store, record, partition_id).await?
    {
        return Ok(ops);
    }
    // And a dead letter's retry or discard.
    if let Some(ops) =
        crate::projections::instance_dead_letter_ops::project_record(store, record, partition_id)
            .await?
    {
        return Ok(ops);
    }
    let change = match instance_change(record, existing_run, run_result) {
        Ok(Some(change)) => change,
        Ok(None) => return Ok(Vec::new()),
        Err(error) => {
            crate::metrics::record_instance_change_refused(partition_id, "unreadable");
            warn!(
                run_id = %record.run_id,
                event_type = %record.event_type,
                error = %error,
                "instance record refused"
            );
            return Ok(Vec::new());
        }
    };
    let mut change = change;
    let existing = match store.load_projection_instance(&change.key).await {
        Ok(existing) => existing,
        // A store without instances (the open-source runtime's) refuses the
        // read. The record changes nothing there, and must not stall the
        // partition.
        Err(EngineError::InvalidArgument(error)) => {
            crate::metrics::record_instance_change_refused(partition_id, "unsupported");
            warn!(
                run_id = %record.run_id,
                event_type = %record.event_type,
                error = %error,
                "instance record refused: this store keeps no agent instances"
            );
            return Ok(Vec::new());
        }
        Err(error) => return Err(error),
    };
    // A timer's item waits only if the timer is still the one its key names,
    // and a cron's only if the cron names its occurrence as the last fired.
    let mut timer_ops = Vec::new();
    if let InstanceEvent::ItemAccepted { key, item } = &change.event {
        let fired = if engine_core::instance_cron::occurrence_of_source(&item.source_id).is_some() {
            crate::projections::instance_crons::fired_item(store, record, key, item).await?
        } else {
            crate::projections::instance_timers::fired_item(store, record, key, item).await?
        };
        match fired {
            crate::projections::instance_timers::FiredItem::Withdrawn => return Ok(Vec::new()),
            crate::projections::instance_timers::FiredItem::Waits(ops) => timer_ops = ops,
        }
    }
    if let InstanceEvent::RunWaiting {
        run_id,
        thread_id,
        held_items,
        ..
    } = &mut change.event
    {
        *held_items =
            thread_items(store, &change.key, existing.as_deref(), run_id, thread_id).await?;
    }
    if let InstanceEvent::RunEnded(end) = &mut change.event {
        if end.events_kept && end.dead_letter.is_some() {
            end.events = ended_events(store, &change.key, &end.item_ids).await?;
        }
    }
    match instance_ops(record, partition_id, existing.as_deref(), &change) {
        Ok(mut ops) => {
            // Only once the item is accepted does its key say fired.
            ops.extend(timer_ops);
            // A run that ends leaves its ephemeral state behind.
            if let InstanceEvent::RunEnded(end) = &change.event {
                ops.extend(
                    crate::projections::instance_state::run_ended(store, &change.key, &end.run_id)
                        .await?,
                );
            }
            Ok(ops)
        }
        Err(error) => {
            crate::metrics::record_instance_change_refused(partition_id, change.event.name());
            warn!(
                run_id = %record.run_id,
                event_type = %record.event_type,
                instance_agent = %change.key.agent_name,
                error = %error,
                "instance change refused"
            );
            Ok(Vec::new())
        }
    }
}

/// A dead-lettering run's events as their stored items describe them. Every
/// replica reads the same store at the same record, so they agree.
async fn ended_events<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    item_ids: &[String],
) -> EngineResult<Vec<KeptEvent>> {
    let mut events = Vec::with_capacity(item_ids.len());
    for item_id in item_ids {
        let stored = store
            .load_projection_inbox_item(key, item_id)
            .await?
            .and_then(|bytes| serde_json::from_slice::<StoredInboxItem>(&bytes).ok());
        events.push(KeptEvent::of(item_id, stored.as_ref()));
    }
    Ok(events)
}

/// How many of the instance's waiting items are in `thread_id`, read from
/// their stored content, when `run_id` is the active run about to wait. Every
/// replica reads the same store at the same record, so they count the same.
/// An item whose content can't be read isn't counted; that can only leave the
/// leader a decision that starts nothing.
/// The thread of a waiting item, from its stored content; `None` when that
/// is gone or unreadable.
pub(crate) async fn item_thread<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    item_id: &str,
) -> EngineResult<Option<String>> {
    Ok(store
        .load_projection_inbox_item(key, item_id)
        .await?
        .and_then(|stored| serde_json::from_slice::<StoredInboxItem>(&stored).ok())
        .map(|stored| stored.item.conversation_id))
}

async fn thread_items<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    existing: Option<&[u8]>,
    run_id: &str,
    thread_id: &str,
) -> EngineResult<u64> {
    let Some(record) = existing.and_then(|data| InstanceRecord::decode(data).ok()) else {
        return Ok(0);
    };
    if record.active_run_id.as_deref() != Some(run_id) {
        return Ok(0);
    }
    let mut count = 0;
    for item_id in &record.waiting_item_ids {
        let Some(stored) = store.load_projection_inbox_item(key, item_id).await? else {
            continue;
        };
        if serde_json::from_slice::<StoredInboxItem>(&stored)
            .is_ok_and(|stored| stored.item.conversation_id == thread_id)
        {
            count += 1;
        }
    }
    Ok(count)
}

/// A supervisor's start, read back from its `run.queued`.
pub fn run_start(record: &Record) -> Option<Result<(InstanceKey, RunStart), InstanceError>> {
    if record.event_type != "run.queued"
        || record
            .metadata
            .get(META_INSTANCE_DECISION)
            .map(String::as_str)
            != Some(INSTANCE_DECISION_START)
    {
        return None;
    }
    Some((|| {
        let invalid = |what: &str| InstanceError::Invalid(format!("instance start {what}"));
        if !is_instance_run_id(&record.run_id) {
            return Err(invalid("is not for an instance run id"));
        }
        let key = record
            .metadata
            .get(META_INSTANCE_INBOX_RUN_ID)
            .and_then(|inbox| parse_inbox_run_id(inbox))
            .ok_or_else(|| invalid("names no inbox"))?
            .instance_key();
        let sequence = record
            .metadata
            .get(META_INSTANCE_SEQUENCE)
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| invalid("has no sequence"))?;
        let item_ids = record
            .metadata
            .get(META_INSTANCE_ITEM_IDS)
            .map(|ids| ids.split(',').map(str::to_string).collect::<Vec<_>>())
            .ok_or_else(|| invalid("takes no items"))?;
        let thread_id = record
            .metadata
            .get(META_INSTANCE_THREAD_ID)
            .filter(|thread| !thread.is_empty())
            .cloned();
        Ok((
            key,
            RunStart {
                run_id: record.run_id.clone(),
                sequence,
                item_ids,
                thread_id,
            },
        ))
    })())
}

/// The re-check on apply of a supervisor's start.
#[derive(Debug)]
pub struct StartApplied {
    pub outcome: StartOutcome,
    /// The instance's writes, which commit with the record.
    pub ops: Vec<StoreOp>,
}

impl StartApplied {
    /// Only an accepted start becomes a run that is dispatched.
    pub fn accepted(&self) -> bool {
        self.outcome == StartOutcome::Accepted
    }
}

/// Decide, as the record is applied, whether a supervisor's start takes
/// effect. Every replica decides the same way from the same record and
/// journal. An accepted start takes the instance's turn and its items. A
/// rejected one uses up its sequence, takes nothing, and leaves a fresh
/// obligation when the instance still needs a decision, so the supervisor
/// decides again under a new run id. A stale one changes nothing.
pub fn apply_start(
    record: &Record,
    partition_id: u32,
    existing: Option<&[u8]>,
    key: &InstanceKey,
    start: &RunStart,
) -> Result<StartApplied, InstanceError> {
    validate_start(start)?;
    let before =
        existing
            .map(InstanceRecord::decode)
            .transpose()?
            .ok_or(InstanceError::Missing {
                event: "run started",
            })?;
    let outcome = check_start(&before, start);
    if matches!(outcome, StartOutcome::Stale { .. }) {
        return Ok(StartApplied {
            outcome,
            ops: Vec::new(),
        });
    }
    let needed_before = needs_decision(&before);
    let after = fold(Some(before), &InstanceEvent::RunStarted(start.clone()))?;
    let mut ops = vec![StoreOp::PutInstance {
        key: key.clone(),
        data: after.encode()?,
    }];
    // A start stamped to keep its events leaves their content until the run
    // ends, when it is deleted or dead-lettered.
    if outcome == StartOutcome::Accepted && !events_kept(&record.metadata) {
        for item_id in &start.item_ids {
            ops.push(StoreOp::DeleteInboxItemContent {
                key: key.clone(),
                item_id: item_id.clone(),
            });
        }
    }
    if needs_decision(&after) {
        // Written again even if one exists, so the supervisor wakes for the
        // fresh decision instead of waiting for its sweep.
        ops.push(put_obligation(partition_id, key, "start rejected", record)?);
    } else if needed_before {
        ops.push(StoreOp::DeleteInstanceObligation {
            partition_id,
            key: key.clone(),
        });
    }
    Ok(StartApplied { outcome, ops })
}

/// The leader's resume, read back from its `run.resumed`.
pub fn run_resume(record: &Record) -> Option<Result<(InstanceKey, PendingResume), InstanceError>> {
    if record.event_type != "run.resumed"
        || record
            .metadata
            .get(META_INSTANCE_DECISION)
            .map(String::as_str)
            != Some(INSTANCE_DECISION_RESUME)
    {
        return None;
    }
    Some((|| {
        let invalid = |what: &str| InstanceError::Invalid(format!("instance resume {what}"));
        let key = record
            .metadata
            .get(META_INSTANCE_INBOX_RUN_ID)
            .and_then(|inbox| parse_inbox_run_id(inbox))
            .ok_or_else(|| invalid("names no inbox"))?
            .instance_key();
        let request_offset = record
            .metadata
            .get(META_INSTANCE_RESUME_REQUEST_OFFSET)
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| invalid("names no request"))?;
        Ok((
            key,
            PendingResume {
                run_id: record.run_id.clone(),
                request_offset,
            },
        ))
    })())
}

/// Decide, as the record is applied, whether the leader's resume takes
/// effect. The instance isn't stopped, the run is still paused, and this is
/// the request pending for it, by one of two paths: the run is the active
/// run, paused; or it is a waiting run and
/// no run is active, when it becomes the active run again.
/// A waiting run's resume while another run is active is rejected and its
/// request stays, so it goes ahead once that run ends. A rejected resume raises
/// the rejected count, so the leader's next attempt gets a fresh idempotency
/// slot, and leaves a fresh obligation while the request still stands.
pub fn apply_resume(
    record: &Record,
    partition_id: u32,
    existing: Option<&[u8]>,
    existing_run: Option<&[u8]>,
    key: &InstanceKey,
    request: &PendingResume,
) -> Result<StartApplied, InstanceError> {
    let before =
        existing
            .map(InstanceRecord::decode)
            .transpose()?
            .ok_or(InstanceError::Missing {
                event: "resume applied",
            })?;
    let paused = existing_run
        .and_then(|data| Run::decode(data).ok())
        .is_some_and(|run| RunStatus::from_str(&run.status) == Some(RunStatus::Paused));
    let active_path = before.active_run_id.as_deref() == Some(request.run_id.as_str())
        && before.resume_requested.as_ref() == Some(request);
    // A waiting run's resume also needs its wait complete. Answers only ever
    // complete a wait, so the leader never decides one early; this refuses a
    // decision that would.
    let waiting_path = waiting_request(Some(&before), &request.run_id)
        == Some(request.request_offset)
        && before
            .waiting_run(&request.run_id)
            .is_some_and(WaitingRun::resume_ready);
    let outcome = if before.stopped {
        StartOutcome::Rejected(StartRejection::Stopped)
    } else if !paused || !(active_path || waiting_path) {
        StartOutcome::Rejected(StartRejection::ResumeNotPending)
    } else if let (true, Some(active)) = (waiting_path, &before.active_run_id) {
        StartOutcome::Rejected(StartRejection::ActiveRun {
            run_id: active.clone(),
        })
    } else {
        StartOutcome::Accepted
    };
    let needed_before = needs_decision(&before);
    let waiting_before = before.waiting_runs.len();
    let mut ops = Vec::new();
    let after = if outcome == StartOutcome::Accepted {
        ops.push(if active_path {
            StoreOp::DeleteInstanceResumeRequest { key: key.clone() }
        } else {
            StoreOp::DeleteInstanceWaitingResumeRequest {
                key: key.clone(),
                run_id: request.run_id.clone(),
            }
        });
        fold(Some(before), &InstanceEvent::ResumeApplied(request.clone()))?
    } else {
        let mut after = before;
        after.rejected_decisions += 1;
        after
    };
    ops.insert(
        0,
        StoreOp::PutInstance {
            key: key.clone(),
            data: after.encode()?,
        },
    );
    ops.extend(waiting_count_op(
        partition_id,
        key,
        waiting_before,
        after.waiting_runs.len(),
    ));
    if needs_decision(&after) {
        ops.push(put_obligation(
            partition_id,
            key,
            "resume rejected",
            record,
        )?);
    } else if needed_before {
        ops.push(StoreOp::DeleteInstanceObligation {
            partition_id,
            key: key.clone(),
        });
    }
    Ok(StartApplied { outcome, ops })
}

/// The re-check on apply for one journal record: a supervisor's start or
/// resume. `None` for any other record. A decision that can't be read or
/// checked is refused, the same on every replica: it never runs.
pub async fn check_decision_on_apply<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
    existing_run: Option<&[u8]>,
) -> EngineResult<Option<StartApplied>> {
    let refused = |error: InstanceError| {
        warn!(run_id = %record.run_id, error = %error, "instance decision refused on apply");
        StartApplied {
            outcome: StartOutcome::Rejected(StartRejection::Invalid),
            ops: Vec::new(),
        }
    };
    if let Some(parsed) = run_resume(record) {
        let (key, request) = match parsed {
            Ok(parsed) => parsed,
            Err(error) => return Ok(Some(refused(error))),
        };
        let existing = match store.load_projection_instance(&key).await {
            Ok(existing) => existing,
            Err(EngineError::InvalidArgument(error)) => {
                return Ok(Some(refused(InstanceError::Invalid(error))))
            }
            Err(error) => return Err(error),
        };
        let applied = match apply_resume(
            record,
            partition_id,
            existing.as_deref(),
            existing_run,
            &key,
            &request,
        ) {
            Ok(applied) => applied,
            Err(error) => refused(error),
        };
        record_applied(partition_id, "resume", &applied.outcome);
        return Ok(Some(applied));
    }
    let applied = check_start_on_apply(store, record, partition_id).await?;
    if let Some(applied) = &applied {
        record_applied(partition_id, "start", &applied.outcome);
    }
    Ok(applied)
}

fn record_applied(partition_id: u32, kind: &'static str, outcome: &StartOutcome) {
    crate::metrics::record_instance_decision_applied(
        partition_id,
        kind,
        applied_outcome(kind, outcome),
    );
}

/// The outcome label of a checked decision. A resume refused because another
/// run is active can only be a waiting run's: the leader decided it before
/// another thread's start reached its store, which happens on one leader in
/// normal operation. Its request stands and the run resumes once that run
/// ends, so it is deferred, not one of the refusals an operator is alerted on.
fn applied_outcome(kind: &str, outcome: &StartOutcome) -> &'static str {
    match outcome {
        StartOutcome::Accepted => "accepted",
        StartOutcome::Rejected(StartRejection::ActiveRun { .. }) if kind == "resume" => "deferred",
        StartOutcome::Rejected(StartRejection::Invalid) => "invalid",
        StartOutcome::Rejected(_) => "rejected",
        StartOutcome::Stale { .. } => "stale",
    }
}

/// The re-check for one journal record, or `None` when the record isn't a
/// supervisor's start. A start that can't be read or checked is refused, the
/// same on every replica: it is never dispatched.
pub async fn check_start_on_apply<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    partition_id: u32,
) -> EngineResult<Option<StartApplied>> {
    let Some(parsed) = run_start(record) else {
        return Ok(None);
    };
    let refused = |error: InstanceError| {
        warn!(run_id = %record.run_id, error = %error, "instance start refused on apply");
        StartApplied {
            outcome: StartOutcome::Rejected(StartRejection::Invalid),
            ops: Vec::new(),
        }
    };
    let (key, start) = match parsed {
        Ok(parsed) => parsed,
        Err(error) => return Ok(Some(refused(error))),
    };
    let existing = match store.load_projection_instance(&key).await {
        Ok(existing) => existing,
        // A store without instances refuses the read: the start is refused,
        // never dispatched, and the partition goes on.
        Err(EngineError::InvalidArgument(error)) => {
            return Ok(Some(refused(InstanceError::Invalid(error))))
        }
        Err(error) => return Err(error),
    };
    let mut applied = match apply_start(record, partition_id, existing.as_deref(), &key, &start) {
        Ok(applied) => applied,
        Err(error) => refused(error),
    };
    if applied.accepted() {
        // A timer whose event the run takes is done with its key.
        applied.ops.extend(
            crate::projections::instance_timers::items_taken(
                store,
                &record.project_id,
                &key,
                &start,
            )
            .await?,
        );
        applied.ops.extend(
            crate::projections::instance_crons::items_taken(
                store,
                &record.project_id,
                &key,
                &start,
            )
            .await?,
        );
        // A run stamped durable keeps the state version it starts from.
        applied.ops.extend(
            crate::projections::instance_state::run_started(store, record, &key, &start).await?,
        );
    }
    Ok(Some(applied))
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_core::instance::{InstanceStatus, RunEnd, MAX_INSTANCE_RECORD_BYTES};

    fn key() -> InstanceKey {
        key_with_inbox("user-alex")
    }

    fn key_with_inbox(inbox_key: &str) -> InstanceKey {
        InstanceKey {
            project_id: "project-1".into(),
            environment_id: "production".into(),
            agent_name: "support".into(),
            inbox_key: inbox_key.into(),
        }
    }

    /// The item id for item number `n`: a UUID, as the gateway writes.
    fn id(n: u64) -> String {
        format!("{n:08x}-0000-4000-8000-{n:012x}")
    }

    fn created() -> InstanceEvent {
        InstanceEvent::Created(InstanceCreated {
            key: key(),
            generation: 1,
            principals: Vec::new(),
        })
    }

    fn inbox_item(key: &InstanceKey, n: u64, create_if_absent: bool) -> InstanceEvent {
        InstanceEvent::ItemAccepted {
            key: key.clone(),
            item: InboxItem {
                item_id: id(n),
                source_id: format!("source-{n}"),
                inbox_key: key.inbox_key.clone(),
                generation: 1,
                conversation_id: "default".into(),
                channel: "api".into(),
                create_if_absent,
            },
        }
    }

    fn item(n: u64) -> InstanceEvent {
        inbox_item(&key(), n, false)
    }

    fn trusted_item(n: u64) -> InstanceEvent {
        inbox_item(&key(), n, true)
    }

    fn start(run_id: &str, sequence: u64, items: &[u64]) -> InstanceEvent {
        InstanceEvent::RunStarted(RunStart {
            run_id: run_id.into(),
            sequence,
            item_ids: items.iter().map(|n| id(*n)).collect(),
            thread_id: None,
        })
    }

    fn end(run_id: &str) -> InstanceEvent {
        InstanceEvent::RunEnded(RunEnd {
            run_id: run_id.into(),
            ..RunEnd::default()
        })
    }

    fn fold_all(events: &[InstanceEvent]) -> InstanceRecord {
        events
            .iter()
            .fold(None, |record, event| Some(fold(record, event).unwrap()))
            .unwrap()
    }

    fn modify(event: InstanceEvent, change: impl FnOnce(&mut InboxItem)) -> InstanceEvent {
        let InstanceEvent::ItemAccepted { key, mut item } = event else {
            unreachable!()
        };
        change(&mut item);
        InstanceEvent::ItemAccepted { key, item }
    }

    #[test]
    fn creation_makes_an_idle_record() {
        let record = fold(None, &created()).unwrap();
        assert_eq!(record, InstanceRecord::new(key(), 1));
        assert_eq!(record.status(), InstanceStatus::Idle);
    }

    #[test]
    fn creation_is_refused_for_an_existing_instance() {
        let record = fold_all(&[created()]);
        assert_eq!(
            fold(Some(record), &created()),
            Err(InstanceError::AlreadyExists { generation: 1 })
        );
    }

    #[test]
    fn creation_is_refused_with_a_bad_identity() {
        let mut bad_key = key();
        bad_key.agent_name = String::new();
        for event in [
            InstanceEvent::Created(InstanceCreated {
                key: bad_key,
                generation: 1,
                principals: Vec::new(),
            }),
            InstanceEvent::Created(InstanceCreated {
                key: key(),
                generation: 0,
                principals: Vec::new(),
            }),
        ] {
            assert!(matches!(fold(None, &event), Err(InstanceError::Invalid(_))));
        }
    }

    #[test]
    fn a_trusted_item_creates_the_instance_and_waits_in_it() {
        let record = fold(None, &trusted_item(1)).unwrap();
        let mut expected = InstanceRecord::new(key(), 1);
        expected.waiting_item_ids = vec![id(1)];
        assert_eq!(record, expected);

        // Once the instance exists, the flag changes nothing.
        let record = fold(Some(record), &trusted_item(2)).unwrap();
        assert_eq!(record.waiting_item_ids, vec![id(1), id(2)]);
        assert_eq!(record.generation, 1);
    }

    #[test]
    fn a_trusted_item_takes_its_generation_from_the_item() {
        let event = modify(trusted_item(1), |item| item.generation = 3);
        assert_eq!(fold(None, &event).unwrap().generation, 3);
    }

    // OUT-17: the fold keeps the times of the last hundred messages, so the
    // hundred-and-first in an hour is refused and one an hour after the
    // oldest is accepted again.
    #[test]
    fn the_message_time_ring_keeps_the_last_hundred() {
        const HOUR: i64 = 3_600 * 1_000_000_000;
        let mut record = fold_all(&[created()]);
        for i in 0..100 {
            assert!(!record.message_rate_exceeded(1_000 + i), "{i}");
            record = fold(
                Some(record),
                &InstanceEvent::MessageRecorded { at_ns: 1_000 + i },
            )
            .unwrap();
        }
        assert_eq!(record.recent_message_times_ns.len(), 100);
        assert!(record.message_rate_exceeded(1_100));
        assert!(record.message_rate_exceeded(999 + HOUR));
        assert!(!record.message_rate_exceeded(1_000 + HOUR));
        // The ring never holds more than a hundred, oldest dropped first.
        let record = fold(
            Some(record),
            &InstanceEvent::MessageRecorded { at_ns: 2 * HOUR },
        )
        .unwrap();
        assert_eq!(record.recent_message_times_ns.len(), 100);
        assert_eq!(record.recent_message_times_ns[0], 1_001);
        // An instance that never sent encodes as before.
        let fresh = fold_all(&[created()]);
        let encoded = String::from_utf8(fresh.encode().unwrap()).unwrap();
        assert!(!encoded.contains("recent_message_times_ns"));
    }

    #[test]
    fn records_that_cant_create_are_refused_before_creation() {
        for event in [
            item(1),
            start("run-0", 0, &[1]),
            end("run-0"),
            InstanceEvent::Stopped,
            InstanceEvent::StopLifted,
        ] {
            assert!(matches!(
                fold(None, &event),
                Err(InstanceError::Missing { .. })
            ));
        }
    }

    #[test]
    fn items_wait_in_arrival_order_and_a_repeat_is_absorbed() {
        let record = fold_all(&[created(), item(1), item(2), item(1), item(3)]);
        assert_eq!(record.waiting_item_ids, vec![id(1), id(2), id(3)]);
    }

    #[test]
    fn a_bad_item_is_refused() {
        let record = fold_all(&[created()]);
        let cases = [
            modify(item(1), |item| item.item_id = "item-1".into()),
            modify(item(1), |item| item.item_id = id(0xabc).to_uppercase()),
            modify(item(1), |item| item.channel = String::new()),
            // The payload's inbox key disagrees with the instance's.
            modify(item(1), |item| item.inbox_key = "user-sam".into()),
            // The record arrived on another instance's key.
            inbox_item(&key_with_inbox("user-sam"), 1, false),
            // Meant for another generation of this instance.
            modify(item(1), |item| item.generation = 2),
        ];
        for event in cases {
            assert!(
                matches!(
                    fold(Some(record.clone()), &event),
                    Err(InstanceError::Invalid(_))
                ),
                "{event:?}"
            );
        }
        // Creating from an item validates the same way.
        let bad = modify(trusted_item(1), |item| item.item_id = "item-1".into());
        assert!(matches!(fold(None, &bad), Err(InstanceError::Invalid(_))));
    }

    #[test]
    fn an_accepted_start_takes_its_items_and_the_next_sequence() {
        let record = fold_all(&[
            created(),
            item(1),
            item(2),
            item(3),
            start("run-0", 0, &[2]),
        ]);
        assert_eq!(record.active_run_id.as_deref(), Some("run-0"));
        assert_eq!(record.waiting_item_ids, vec![id(1), id(3)]);
        assert_eq!(record.next_run_sequence, 1);
        assert_eq!(record.rejected_decisions, 0);
        assert_eq!(record.status(), InstanceStatus::Running);
    }

    #[test]
    fn a_rejected_start_uses_up_its_sequence_and_counts_a_rejection() {
        let waiting = fold_all(&[created(), item(1), item(2)]);
        let running = fold(Some(waiting.clone()), &start("run-0", 0, &[1])).unwrap();
        let stopped = fold(Some(waiting.clone()), &InstanceEvent::Stopped).unwrap();
        let cases = [
            (
                running,
                start("run-1", 1, &[2]),
                StartRejection::ActiveRun {
                    run_id: "run-0".into(),
                },
            ),
            (stopped, start("run-0", 0, &[1]), StartRejection::Stopped),
            (
                waiting,
                start("run-0", 0, &[1, 9]),
                StartRejection::ItemNotWaiting { item_id: id(9) },
            ),
        ];
        for (before, event, rejection) in cases {
            let InstanceEvent::RunStarted(run_start) = &event else {
                unreachable!()
            };
            assert_eq!(
                check_start(&before, run_start),
                StartOutcome::Rejected(rejection)
            );
            let after = fold(Some(before.clone()), &event).unwrap();
            let mut expected = before;
            expected.next_run_sequence += 1;
            expected.rejected_decisions += 1;
            assert_eq!(after, expected);
        }
    }

    #[test]
    fn a_start_for_another_sequence_changes_nothing() {
        // Sequence 0 was accepted, sequence 1 rejected; both are used up.
        let record = fold_all(&[
            created(),
            item(1),
            item(2),
            start("run-0", 0, &[1]),
            start("run-1", 1, &[2]),
        ]);
        assert_eq!(record.next_run_sequence, 2);
        assert_eq!(record.rejected_decisions, 1);
        for event in [
            // A duplicate of the accepted start.
            start("run-0", 0, &[1]),
            // A second decision for the rejected sequence.
            start("run-1b", 1, &[2]),
            // A sequence the supervisor couldn't have chosen yet.
            start("run-5", 5, &[2]),
        ] {
            let InstanceEvent::RunStarted(run_start) = &event else {
                unreachable!()
            };
            assert!(matches!(
                check_start(&record, run_start),
                StartOutcome::Stale { expected: 2, .. }
            ));
            assert_eq!(fold(Some(record.clone()), &event).unwrap(), record);
        }
    }

    #[test]
    fn a_stale_start_is_a_no_op_even_while_stopped() {
        let record = fold_all(&[
            created(),
            item(1),
            start("run-0", 0, &[1]),
            InstanceEvent::Stopped,
        ]);
        assert_eq!(
            fold(Some(record.clone()), &start("run-0", 0, &[1])).unwrap(),
            record
        );
    }

    #[test]
    fn a_malformed_start_is_refused_not_rejected() {
        let record = fold_all(&[created(), item(1)]);
        let not_a_uuid = InstanceEvent::RunStarted(RunStart {
            run_id: "run-0".into(),
            sequence: 0,
            item_ids: vec!["item-1".into()],
            thread_id: None,
        });
        for event in [
            start("run-0", 0, &[]),
            start("run-0", 0, &[1, 1]),
            start("", 0, &[1]),
            not_a_uuid,
        ] {
            assert!(matches!(
                fold(Some(record.clone()), &event),
                Err(InstanceError::Invalid(_))
            ));
        }
    }

    #[test]
    fn only_the_active_runs_end_frees_the_turn() {
        let running = fold_all(&[created(), item(1), item(2), start("run-0", 0, &[1])]);
        let other = fold(Some(running.clone()), &end("run-9")).unwrap();
        assert_eq!(other, running);
        let idle = fold(Some(running), &end("run-0")).unwrap();
        assert_eq!(idle.active_run_id, None);
        let next = fold(Some(idle), &start("run-1", 1, &[2])).unwrap();
        assert_eq!(next.active_run_id.as_deref(), Some("run-1"));
        assert!(next.waiting_item_ids.is_empty());
    }

    #[test]
    fn a_stop_holds_the_active_run_and_a_lift_releases_it() {
        let running = fold_all(&[created(), item(1), start("run-0", 0, &[1])]);
        let stopped = fold(Some(running), &InstanceEvent::Stopped).unwrap();
        assert_eq!(stopped.status(), InstanceStatus::Stopped);
        assert_eq!(stopped.active_run_id.as_deref(), Some("run-0"));
        let stopped_again = fold(Some(stopped.clone()), &InstanceEvent::Stopped).unwrap();
        assert_eq!(stopped_again, stopped);
        let lifted = fold(Some(stopped), &InstanceEvent::StopLifted).unwrap();
        assert_eq!(lifted.status(), InstanceStatus::Running);
        let lifted_again = fold(Some(lifted.clone()), &InstanceEvent::StopLifted).unwrap();
        assert_eq!(lifted_again, lifted);
    }

    fn held(run_id: &str, offset: u64) -> PendingResume {
        PendingResume {
            run_id: run_id.into(),
            request_offset: offset,
        }
    }

    #[test]
    fn a_stop_needs_a_hold_only_while_the_run_holds_an_attempt() {
        let running = fold_all(&[created(), item(1), start("run-0", 0, &[1])]);
        assert!(!needs_decision(&running));
        let stopped = fold(Some(running), &InstanceEvent::Stopped).unwrap();
        assert!(needs_decision(&stopped), "the running attempt must be held");

        // The hold pauses the run and is its resume request.
        let hold = held("run-0", 7);
        let holding = fold(Some(stopped), &InstanceEvent::RunHeld(hold.clone())).unwrap();
        assert!(holding.active_paused);
        assert_eq!(holding.resume_requested, Some(hold.clone()));
        assert!(!needs_decision(&holding), "nothing to do until the lift");

        // The lift asks the leader to continue the run.
        let lifted = fold(Some(holding), &InstanceEvent::StopLifted).unwrap();
        assert!(needs_decision(&lifted));
        let resumed = fold(Some(lifted), &InstanceEvent::ResumeApplied(hold)).unwrap();
        assert!(!resumed.active_paused);
        assert_eq!(resumed.resume_requested, None);
        assert!(!needs_decision(&resumed));
        assert_eq!(resumed.active_run_id.as_deref(), Some("run-0"));
    }

    #[test]
    fn a_stop_of_a_paused_run_holds_nothing_and_its_answer_waits_for_the_lift() {
        let paused = fold_all(&[
            created(),
            item(1),
            start("run-0", 0, &[1]),
            InstanceEvent::RunPaused {
                run_id: "run-0".into(),
            },
        ]);
        assert!(paused.active_paused);
        let stopped = fold(Some(paused), &InstanceEvent::Stopped).unwrap();
        assert!(!needs_decision(&stopped));
        let answered = fold(
            Some(stopped),
            &InstanceEvent::ResumeRequested(held("run-0", 9)),
        )
        .unwrap();
        assert!(!needs_decision(&answered), "no resume while stopped");
        let lifted = fold(Some(answered), &InstanceEvent::StopLifted).unwrap();
        assert!(needs_decision(&lifted));
    }

    #[test]
    fn a_pause_or_hold_of_another_run_changes_nothing() {
        let running = fold_all(&[created(), item(1), start("run-0", 0, &[1])]);
        for event in [
            InstanceEvent::RunPaused {
                run_id: "run-9".into(),
            },
            InstanceEvent::RunHeld(held("run-9", 3)),
        ] {
            assert_eq!(fold(Some(running.clone()), &event).unwrap(), running);
        }
    }

    #[test]
    fn an_ending_clears_a_held_run() {
        let held_run = fold_all(&[
            created(),
            item(1),
            start("run-0", 0, &[1]),
            InstanceEvent::Stopped,
            InstanceEvent::RunHeld(held("run-0", 7)),
            end("run-0"),
        ]);
        assert!(!held_run.active_paused);
        assert_eq!(held_run.resume_requested, None);
        assert_eq!(held_run.active_run_id, None);
    }

    // A start rejected during a stop must not strand its item: after the
    // lift, the supervisor's next decision, at the next sequence, takes it.
    #[test]
    fn a_rejected_start_leaves_its_items_for_the_next_decision() {
        let record = fold_all(&[
            created(),
            item(1),
            InstanceEvent::Stopped,
            start("run-0", 0, &[1]),
            InstanceEvent::StopLifted,
        ]);
        assert_eq!(record.rejected_decisions, 1);
        assert_eq!(record.next_run_sequence, 1);
        assert_eq!(record.waiting_item_ids, vec![id(1)]);
        let record = fold(Some(record), &start("run-1", 1, &[1])).unwrap();
        assert_eq!(record.active_run_id.as_deref(), Some("run-1"));
        assert_eq!(record.next_run_sequence, 2);
        assert!(record.waiting_item_ids.is_empty());
    }

    #[test]
    fn replicas_folding_the_same_journal_store_the_same_bytes() {
        let journal = [
            trusted_item(1),
            item(2),
            start("run-0", 0, &[1]),
            start("run-x", 1, &[2]),
            start("run-0", 0, &[1]),
            end("run-0"),
            InstanceEvent::Stopped,
            item(3),
            InstanceEvent::StopLifted,
            start("run-2", 2, &[2, 3]),
        ];
        let first = fold_all(&journal).encode().unwrap();
        let second = fold_all(&journal).encode().unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn a_full_inbox_of_1000_items_fits_the_limit() {
        let mut record = fold_all(&[created()]);
        for n in 0..1_000 {
            record = fold(Some(record), &item(n)).unwrap();
        }
        assert!(record.encode().unwrap().len() < MAX_INSTANCE_RECORD_BYTES);
    }

    #[test]
    fn the_size_limit_allows_exactly_64_kib_and_refuses_one_byte_more() {
        // Item ids are all 36 bytes, so each waiting item after the first adds
        // the same 39 bytes (`,"<id>"`). Fill the inbox as far as it goes with
        // a one-byte inbox key, then lengthen the key by the bytes left over,
        // so that the last item lands the record exactly on the limit.
        let filled = |inbox_key: &str, count: u64| {
            let mut record = InstanceRecord::new(key_with_inbox(inbox_key), 1);
            record.waiting_item_ids = (0..count).map(id).collect();
            record
        };
        let size = |record: &InstanceRecord| serde_json::to_vec(record).unwrap().len();
        let first = size(&filled("k", 1));
        let per_item = size(&filled("k", 2)) - first;
        let count = 1 + (MAX_INSTANCE_RECORD_BYTES - first) / per_item;
        let slack = MAX_INSTANCE_RECORD_BYTES - size(&filled("k", count as u64));
        assert!(slack < per_item);

        let last_item =
            |inbox_key: &str| inbox_item(&key_with_inbox(inbox_key), count as u64 - 1, false);
        let at_limit_key = "k".repeat(1 + slack);
        let at_limit = fold(
            Some(filled(&at_limit_key, count as u64 - 1)),
            &last_item(&at_limit_key),
        )
        .unwrap();
        assert_eq!(at_limit.encode().unwrap().len(), MAX_INSTANCE_RECORD_BYTES);

        let over_key = "k".repeat(2 + slack);
        assert_eq!(
            fold(
                Some(filled(&over_key, count as u64 - 1)),
                &last_item(&over_key)
            ),
            Err(InstanceError::RecordTooLarge {
                limit: MAX_INSTANCE_RECORD_BYTES,
                actual: MAX_INSTANCE_RECORD_BYTES + 1,
            })
        );
        let message = InstanceError::RecordTooLarge {
            limit: MAX_INSTANCE_RECORD_BYTES,
            actual: MAX_INSTANCE_RECORD_BYTES + 1,
        }
        .to_string();
        assert_eq!(
            message,
            "instance record is 65537 bytes, over the 65536-byte limit"
        );
    }

    // --- A waiting run frees the instance ---

    fn in_thread(event: InstanceEvent, thread: &str) -> InstanceEvent {
        modify(event, |item| item.conversation_id = thread.into())
    }

    fn start_in(run_id: &str, sequence: u64, items: &[u64], thread: &str) -> InstanceEvent {
        InstanceEvent::RunStarted(RunStart {
            run_id: run_id.into(),
            sequence,
            item_ids: items.iter().map(|n| id(*n)).collect(),
            thread_id: Some(thread.into()),
        })
    }

    fn waits(run_id: &str, thread: &str) -> InstanceEvent {
        InstanceEvent::RunWaiting {
            run_id: run_id.into(),
            thread_id: thread.into(),
            held_items: 0,
            wait_id: None,
        }
    }

    /// A released pause for an approval wait, `wait-1`.
    fn approval_waits(run_id: &str, thread: &str) -> InstanceEvent {
        InstanceEvent::RunWaiting {
            run_id: run_id.into(),
            thread_id: thread.into(),
            held_items: 0,
            wait_id: Some("wait-1".into()),
        }
    }

    fn requested(run_id: &str, offset: u64) -> InstanceEvent {
        InstanceEvent::ResumeRequested(held(run_id, offset))
    }

    /// Run `run-0` in thread A started with item 1 and is now waiting; item 2
    /// waits in thread B.
    fn a_waits_b_ready() -> InstanceRecord {
        fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            in_thread(item(2), "B"),
            waits("run-0", "A"),
        ])
    }

    #[test]
    fn a_released_pause_frees_the_instance() {
        let record = a_waits_b_ready();
        assert_eq!(record.active_run_id, None);
        assert!(!record.active_paused);
        assert_eq!(
            record.waiting_runs,
            vec![WaitingRun {
                run_id: "run-0".into(),
                thread_hash: thread_hash("A"),
                held_items: 0,
                resume_request_offset: None,
                unanswered_requests: 0,
                wait_id: None,
            }]
        );
        assert_eq!(record.status(), engine_core::instance::InstanceStatus::Idle);
        // Thread B's item is ready, so the leader must decide, and B's run
        // starts while A's waits.
        assert!(needs_decision(&record));
        let next = fold(Some(record), &start_in("run-1", 1, &[2], "B")).unwrap();
        assert_eq!(next.active_run_id.as_deref(), Some("run-1"));
        assert_eq!(next.waiting_runs.len(), 1);
    }

    #[test]
    fn an_unstamped_pause_keeps_the_run_active() {
        let running = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            in_thread(item(2), "B"),
        ]);
        let paused = fold(
            Some(running),
            &InstanceEvent::RunPaused {
                run_id: "run-0".into(),
            },
        )
        .unwrap();
        assert_eq!(paused.active_run_id.as_deref(), Some("run-0"));
        assert!(paused.active_paused);
        assert!(paused.waiting_runs.is_empty());
        assert!(
            !needs_decision(&paused),
            "nothing starts beside a paused run"
        );
        // With no waiting runs the record leaves the field out, so a build
        // that doesn't know it still reads the record.
        let bytes = String::from_utf8(paused.encode().unwrap()).unwrap();
        assert!(!bytes.contains("waiting_runs"), "{bytes}");
    }

    #[test]
    fn a_pause_of_another_run_releases_nothing() {
        let running = fold_all(&[created(), item(1), start_in("run-0", 0, &[1], "A")]);
        let after = fold(Some(running.clone()), &waits("run-9", "A")).unwrap();
        assert_eq!(after, running);
    }

    #[test]
    fn a_start_for_a_waiting_thread_is_rejected_on_apply() {
        let record = fold(Some(a_waits_b_ready()), &in_thread(item(3), "A")).unwrap();
        let in_a = RunStart {
            run_id: "run-1".into(),
            sequence: 1,
            item_ids: vec![id(3)],
            thread_id: Some("A".into()),
        };
        assert_eq!(
            check_start(&record, &in_a),
            StartOutcome::Rejected(StartRejection::ThreadWaiting)
        );
        // A start that names no thread can't be checked, so it is refused
        // while any run waits.
        let unnamed = RunStart {
            thread_id: None,
            ..in_a.clone()
        };
        assert_eq!(
            check_start(&record, &unnamed),
            StartOutcome::Rejected(StartRejection::ThreadWaiting)
        );
        let rejected = fold(Some(record), &InstanceEvent::RunStarted(in_a)).unwrap();
        assert_eq!(rejected.active_run_id, None);
        assert_eq!(rejected.next_run_sequence, 2);
        assert_eq!(rejected.rejected_decisions, 1);
        assert!(rejected.waiting_item_ids.contains(&id(3)));
    }

    #[test]
    fn events_for_a_waiting_thread_need_no_decision() {
        let record = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            waits("run-0", "A"),
        ]);
        assert!(!needs_decision(&record));
        // A later event in the waiting thread starts nothing...
        let held_back = fold(Some(record), &in_thread(item(2), "A")).unwrap();
        assert_eq!(held_back.waiting_runs[0].held_items, 1);
        assert!(!needs_decision(&held_back));
        // ...but one in another thread is ready.
        let ready = fold(Some(held_back.clone()), &in_thread(item(3), "B")).unwrap();
        assert!(needs_decision(&ready));
        // The same item applied again is counted once.
        let again = fold(Some(held_back.clone()), &in_thread(item(2), "A")).unwrap();
        assert_eq!(again, held_back);
    }

    // INB-70, INB-77: an item withdrawn from a waiting run's thread leaves
    // that thread's held count, so an item in another thread is ready.
    #[test]
    fn a_withdrawn_item_leaves_its_threads_held_count() {
        let record = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            waits("run-0", "A"),
            in_thread(item(2), "A"),
        ]);
        let withdraw = InstanceEvent::ItemWithdrawn {
            item_id: id(2),
            conversation_id: Some("A".into()),
        };
        let withdrawn = fold(Some(record), &withdraw).unwrap();
        assert!(withdrawn.waiting_item_ids.is_empty());
        assert_eq!(withdrawn.waiting_runs[0].held_items, 0);
        // Withdrawn again, it is no longer waiting, so nothing changes.
        assert_eq!(fold(Some(withdrawn.clone()), &withdraw).unwrap(), withdrawn);
        let ready = fold(Some(withdrawn), &in_thread(item(3), "B")).unwrap();
        assert!(needs_decision(&ready));
    }

    #[test]
    fn a_waiting_runs_request_resumes_it_as_the_active_run_and_takes_no_items() {
        let record = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            waits("run-0", "A"),
            in_thread(item(2), "A"),
        ]);
        assert!(!needs_decision(&record));
        let asked = fold(Some(record), &requested("run-0", 40)).unwrap();
        assert_eq!(asked.waiting_runs[0].resume_request_offset, Some(40));
        assert!(needs_decision(&asked), "the request needs the leader");
        // The first request stands.
        let twice = fold(Some(asked.clone()), &requested("run-0", 41)).unwrap();
        assert_eq!(twice, asked);

        let resumed = fold(
            Some(asked),
            &InstanceEvent::ResumeApplied(held("run-0", 40)),
        )
        .unwrap();
        assert_eq!(resumed.active_run_id.as_deref(), Some("run-0"));
        assert!(!resumed.active_paused);
        assert!(resumed.waiting_runs.is_empty());
        assert_eq!(resumed.next_run_sequence, 1, "a resume is not a new run");
        // The thread's later event waits for the run after this one.
        assert_eq!(resumed.waiting_item_ids, vec![id(2)]);
        assert!(!needs_decision(&resumed));
        let ended = fold(Some(resumed), &end("run-0")).unwrap();
        assert!(needs_decision(&ended));
    }

    #[test]
    fn a_waiting_run_resumes_only_with_no_run_active() {
        let record = fold_all(
            &[
                a_waits_b_ready_events(),
                vec![start_in("run-1", 1, &[2], "B"), requested("run-0", 40)],
            ]
            .concat(),
        );
        // Run-1 is active, so the request waits for it.
        assert!(!needs_decision(&record));
        let applied = fold(
            Some(record.clone()),
            &InstanceEvent::ResumeApplied(held("run-0", 40)),
        )
        .unwrap();
        assert_eq!(applied, record);
        let ended = fold(Some(record), &end("run-1")).unwrap();
        assert!(needs_decision(&ended), "the waiting run goes next");
    }

    fn approval_wait(run_id: &str, requests: &[&str]) -> InstanceEvent {
        InstanceEvent::ApprovalWaiting {
            run_id: run_id.into(),
            request_ids: requests.iter().map(|id| id.to_string()).collect(),
        }
    }

    fn answered(run_id: &str, request_id: &str) -> InstanceEvent {
        answered_for(run_id, request_id, "wait-1")
    }

    fn answered_for(run_id: &str, request_id: &str, wait_id: &str) -> InstanceEvent {
        InstanceEvent::ApprovalAnswered {
            run_id: run_id.into(),
            request_id: request_id.into(),
            wait_id: Some(wait_id.into()),
        }
    }

    // INB-70, PERM-115, PERM-65: a released approval wait frees the instance
    // and takes its open requests with it, so the run is resumable only once
    // its last request is answered, wherever it waits.
    #[test]
    fn a_released_approval_wait_takes_its_open_requests_with_it() {
        let waiting = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            in_thread(item(2), "B"),
            approval_wait("run-0", &["req-a", "req-b"]),
            approval_waits("run-0", "A"),
        ]);
        assert_eq!(waiting.active_run_id, None);
        assert!(
            waiting.approvals_waiting.is_empty(),
            "the active slot keeps none of them"
        );
        assert_eq!(waiting.waiting_runs[0].unanswered_requests, 2);
        assert!(needs_decision(&waiting), "thread B's item is ready");

        // B's run starts; A's first answer arrives while B is active.
        let busy = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            in_thread(item(2), "B"),
            approval_wait("run-0", &["req-a", "req-b"]),
            approval_waits("run-0", "A"),
            start_in("run-1", 1, &[2], "B"),
            answered("run-0", "req-a"),
            requested("run-0", 40),
        ]);
        assert_eq!(busy.waiting_runs[0].unanswered_requests, 1);
        assert_eq!(busy.waiting_runs[0].resume_request_offset, Some(40));
        assert!(!busy.waiting_runs[0].resume_ready());
        // An answer for the active run doesn't count against A's wait.
        let other = fold(Some(busy.clone()), &answered("run-1", "req-x")).unwrap();
        assert_eq!(other.waiting_runs[0].unanswered_requests, 1);

        // B ends: A's wait is still open, so nothing is decided.
        let idle = fold(Some(busy), &end("run-1")).unwrap();
        assert!(!needs_decision(&idle), "half a wait resumes nothing");
        // A's last answer completes it, and the leader must resume A.
        let complete = fold(Some(idle), &answered("run-0", "req-b")).unwrap();
        assert!(complete.waiting_runs[0].resume_ready());
        assert!(needs_decision(&complete));
        let resumed = fold(
            Some(complete),
            &InstanceEvent::ResumeApplied(held("run-0", 40)),
        )
        .unwrap();
        assert_eq!(resumed.active_run_id.as_deref(), Some("run-0"));
        assert!(resumed.approvals_waiting.is_empty());
        assert!(resumed.waiting_runs.is_empty());
    }

    // PERM-65: a waiting run's count belongs to one wait. A resolution that
    // names another wait, or none, such as a later expiry of an older
    // wait's request, leaves it alone, so the run never resumes early.
    #[test]
    fn an_answer_for_another_wait_leaves_a_waiting_runs_count_alone() {
        let waiting = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            approval_wait("run-0", &["req-a", "req-b"]),
            approval_waits("run-0", "A"),
            requested("run-0", 40),
        ]);
        assert_eq!(waiting.waiting_runs[0].wait_id.as_deref(), Some("wait-1"));
        assert_eq!(waiting.waiting_runs[0].unanswered_requests, 2);

        let other_wait = fold(
            Some(waiting.clone()),
            &answered_for("run-0", "req-a", "wait-0"),
        )
        .unwrap();
        assert_eq!(other_wait.waiting_runs[0].unanswered_requests, 2);
        let no_wait = fold(
            Some(waiting.clone()),
            &InstanceEvent::ApprovalAnswered {
                run_id: "run-0".into(),
                request_id: "req-a".into(),
                wait_id: None,
            },
        )
        .unwrap();
        assert_eq!(no_wait.waiting_runs[0].unanswered_requests, 2);

        // The wait's own answer still counts.
        let own = fold(Some(waiting), &answered("run-0", "req-a")).unwrap();
        assert_eq!(own.waiting_runs[0].unanswered_requests, 1);
    }

    // PERM-115's off path: a wait whose pause isn't marked keeps its run
    // the active run, with its requests on the active slot, as before.
    #[test]
    fn an_unmarked_approval_wait_keeps_its_requests_on_the_active_run() {
        let held_wait = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            in_thread(item(2), "B"),
            approval_wait("run-0", &["req-a", "req-b"]),
            InstanceEvent::RunPaused {
                run_id: "run-0".into(),
            },
            answered("run-0", "req-a"),
        ]);
        assert_eq!(held_wait.active_run_id.as_deref(), Some("run-0"));
        assert!(held_wait.active_paused);
        assert_eq!(held_wait.approvals_waiting, ["req-b"]);
        assert!(held_wait.waiting_runs.is_empty());
        assert!(!needs_decision(&held_wait));
    }

    fn a_waits_b_ready_events() -> Vec<InstanceEvent> {
        vec![
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            in_thread(item(2), "B"),
            waits("run-0", "A"),
        ]
    }

    #[test]
    fn a_waiting_run_that_ends_leaves_the_list() {
        let record = fold(Some(a_waits_b_ready()), &requested("run-0", 40)).unwrap();
        let ended = fold(Some(record), &end("run-0")).unwrap();
        assert!(ended.waiting_runs.is_empty());
        assert!(needs_decision(&ended), "thread B's item is still ready");
    }

    #[test]
    fn a_stopped_instance_resumes_no_waiting_run_until_the_lift() {
        let record = fold_all(&[
            created(),
            in_thread(item(1), "A"),
            start_in("run-0", 0, &[1], "A"),
            waits("run-0", "A"),
            InstanceEvent::Stopped,
            requested("run-0", 40),
        ]);
        assert!(!needs_decision(&record), "a waiting run holds no attempt");
        let lifted = fold(Some(record), &InstanceEvent::StopLifted).unwrap();
        assert!(needs_decision(&lifted));
    }

    #[test]
    fn several_threads_wait_at_once() {
        let mut record = fold_all(&[created()]);
        for n in 0..3u64 {
            let thread = format!("thread-{n}");
            let run = format!("run-{n}");
            record = fold(Some(record), &in_thread(item(n), &thread)).unwrap();
            record = fold(Some(record), &start_in(&run, n, &[n], &thread)).unwrap();
            assert_eq!(record.active_run_id.as_deref(), Some(run.as_str()));
            record = fold(Some(record), &waits(&run, &thread)).unwrap();
            assert_eq!(record.active_run_id, None);
        }
        let waiting: Vec<_> = record.waiting_runs.iter().map(|w| &w.run_id).collect();
        assert_eq!(waiting, ["run-0", "run-1", "run-2"]);
        // Each resumes on its own request, oldest request first is the
        // leader's choice; the record only keeps them.
        record = fold(Some(record), &requested("run-2", 50)).unwrap();
        record = fold(Some(record), &requested("run-0", 51)).unwrap();
        assert_eq!(record.waiting_runs[0].resume_request_offset, Some(51));
        assert_eq!(record.waiting_runs[2].resume_request_offset, Some(50));
    }

    /// An instance with `MAX_WAITING_RUNS` runs waiting, each in its own
    /// thread, and nothing active.
    fn full_of_waiting_runs() -> InstanceRecord {
        let mut record = fold_all(&[created()]);
        for n in 0..engine_core::instance::MAX_WAITING_RUNS as u64 {
            let thread = format!("thread-{n}");
            let run = format!("run-{n}");
            record = fold(Some(record), &in_thread(item(n), &thread)).unwrap();
            record = fold(Some(record), &start_in(&run, n, &[n], &thread)).unwrap();
            record = fold(Some(record), &waits(&run, &thread)).unwrap();
        }
        record
    }

    #[test]
    fn the_65th_wait_keeps_the_run_active_and_resumes_by_the_active_path() {
        let full = full_of_waiting_runs();
        assert_eq!(
            full.waiting_runs.len(),
            engine_core::instance::MAX_WAITING_RUNS
        );
        let n = engine_core::instance::MAX_WAITING_RUNS as u64;
        let mut record = fold(Some(full), &in_thread(item(n), "last")).unwrap();
        record = fold(Some(record), &start_in("run-last", n, &[n], "last")).unwrap();
        record = fold(Some(record), &waits("run-last", "last")).unwrap();
        // Past the limit, the run stays the active run, paused.
        assert_eq!(record.active_run_id.as_deref(), Some("run-last"));
        assert!(record.active_paused);
        assert_eq!(
            record.waiting_runs.len(),
            engine_core::instance::MAX_WAITING_RUNS
        );
        assert!(!needs_decision(&record));
        // Its signal resumes it by the active run's request.
        record = fold(Some(record), &requested("run-last", 90)).unwrap();
        assert_eq!(record.resume_requested, Some(held("run-last", 90)));
        assert!(needs_decision(&record));
        record = fold(
            Some(record),
            &InstanceEvent::ResumeApplied(held("run-last", 90)),
        )
        .unwrap();
        assert_eq!(record.active_run_id.as_deref(), Some("run-last"));
        assert!(!record.active_paused);
        assert_eq!(record.resume_requested, None);
    }

    #[test]
    fn a_full_inbox_and_64_waiting_runs_with_requests_fit_the_record() {
        // The longest identity the record accepts, so nothing real is larger.
        let long = "k".repeat(engine_core::instance::MAX_INSTANCE_ID_BYTES);
        let mut record = InstanceRecord::new(
            InstanceKey {
                project_id: long.clone(),
                environment_id: long.clone(),
                agent_name: long.clone(),
                inbox_key: long,
            },
            u64::MAX,
        );
        record.waiting_item_ids = (0..engine_core::instance::MAX_WAITING_ITEMS as u64)
            .map(id)
            .collect();
        record.next_run_sequence = u64::MAX;
        record.rejected_decisions = u64::MAX;
        // Instance run ids are UUIDs, like item ids.
        record.waiting_runs = (0..engine_core::instance::MAX_WAITING_RUNS as u64)
            .map(|n| WaitingRun {
                run_id: id(u64::MAX - n),
                thread_hash: thread_hash(&n.to_string()),
                held_items: u64::MAX,
                resume_request_offset: Some(u64::MAX),
                unanswered_requests: u64::MAX,
                // A wait id is a SHA-256 in hex.
                wait_id: Some("f".repeat(64)),
            })
            .collect();
        let size = record.encode().unwrap().len();
        assert!(
            size < MAX_INSTANCE_RECORD_BYTES,
            "{size} bytes leaves no room under the limit"
        );
    }

    #[test]
    fn replicas_folding_waiting_runs_store_the_same_bytes() {
        let journal = [
            a_waits_b_ready_events(),
            vec![
                in_thread(item(3), "A"),
                start_in("run-1", 1, &[2], "B"),
                requested("run-0", 40),
                end("run-1"),
                InstanceEvent::ResumeApplied(held("run-0", 40)),
            ],
        ]
        .concat();
        assert_eq!(
            fold_all(&journal).encode().unwrap(),
            fold_all(&journal).encode().unwrap()
        );
    }
}

#[cfg(test)]
mod obligation_hook_tests {
    use super::*;
    use crate::projections::runs;
    use engine_core::instance_placement::{inbox_run_id, instance_run_id, InstanceIdentity};
    use engine_core::types::Offset;
    use std::collections::HashMap;

    fn identity() -> InstanceIdentity {
        InstanceIdentity::new("project-1", "env-1", "support", "u_123", 1).unwrap()
    }

    fn inbox() -> String {
        inbox_run_id(&identity(), 0, 1).unwrap()
    }

    fn key() -> InstanceKey {
        identity().instance_key()
    }

    fn journal(run_id: &str, event_type: &str, data: serde_json::Value, offset: u64) -> Record {
        Record {
            offset: Offset(offset),
            project_id: "project-1".into(),
            run_id: run_id.into(),
            event_type: event_type.into(),
            data: serde_json::to_vec(&data).unwrap().into(),
            timestamp_ns: offset as i64 * 1_000,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: HashMap::new(),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        }
    }

    fn item_id(n: u64) -> String {
        engine_core::instance_placement::inbox_item_id(&inbox(), &format!("source-{n}"))
    }

    // A message on the inbox is found as the instance's change.
    #[test]
    fn an_inbox_message_is_a_message_recorded_change() {
        let mut message = item_record(1);
        message.event_type = INSTANCE_MESSAGE_EVENT.to_string();
        message.timestamp_ns = 42;
        let change = instance_change(&message, None, &ProjectionResult { ops: vec![] })
            .unwrap()
            .unwrap();
        assert_eq!(change.event, InstanceEvent::MessageRecorded { at_ns: 42 });
    }

    fn item_record(n: u64) -> Record {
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
            n,
        )
    }

    /// Apply journal records through the hook in order, as the processor
    /// would, returning the ops of the last one and the record after it.
    fn apply(records: &[(Record, Option<InstanceEvent>)]) -> (Vec<StoreOp>, Option<Vec<u8>>) {
        let mut stored: Option<Vec<u8>> = None;
        let mut last = Vec::new();
        for (record, event) in records {
            let event = match event {
                Some(event) => event.clone(),
                None => InstanceEvent::from_journal(&key(), &record.event_type, &record.data)
                    .unwrap()
                    .unwrap(),
            };
            let change = InstanceChange { key: key(), event };
            last = instance_ops(record, 0, stored.as_deref(), &change).unwrap();
            for op in &last {
                if let StoreOp::PutInstance { data, .. } = op {
                    stored = Some(data.clone());
                }
            }
        }
        (last, stored)
    }

    fn obligation(ops: &[StoreOp]) -> Option<bool> {
        ops.iter().find_map(|op| match op {
            StoreOp::PutInstanceObligation { .. } => Some(true),
            StoreOp::DeleteInstanceObligation { .. } => Some(false),
            _ => None,
        })
    }

    fn start(run_id: &str, sequence: u64, items: &[u64]) -> Option<InstanceEvent> {
        Some(InstanceEvent::RunStarted(RunStart {
            run_id: run_id.into(),
            sequence,
            item_ids: items.iter().map(|n| item_id(*n)).collect(),
            thread_id: None,
        }))
    }

    fn ended(run_id: &str) -> Option<InstanceEvent> {
        Some(InstanceEvent::RunEnded(RunEnd {
            run_id: run_id.into(),
            ..RunEnd::default()
        }))
    }

    fn control(event_type: &str, offset: u64) -> (Record, Option<InstanceEvent>) {
        (
            journal(&inbox(), event_type, serde_json::json!({}), offset),
            None,
        )
    }

    #[test]
    fn a_first_item_creates_the_instance_keeps_its_content_and_needs_a_decision() {
        let (ops, stored) = apply(&[(item_record(1), None)]);
        let record = InstanceRecord::decode(&stored.unwrap()).unwrap();
        assert_eq!(record.waiting_item_ids, vec![item_id(1)]);
        let stored = ops
            .iter()
            .find_map(|op| match op {
                StoreOp::PutInboxItemContent {
                    item_id: id, data, ..
                } => Some((
                    id.clone(),
                    serde_json::from_slice::<StoredInboxItem>(data).unwrap(),
                )),
                _ => None,
            })
            .unwrap();
        assert_eq!(stored.0, item_id(1));
        assert_eq!(
            stored.1.content,
            serde_json::json!({"message": "message 1"})
        );
        assert_eq!(stored.1.item.item_id, item_id(1));
        let Some(StoreOp::PutInstanceObligation { data, .. }) = ops
            .iter()
            .find(|op| matches!(op, StoreOp::PutInstanceObligation { .. }))
        else {
            panic!("no obligation: {ops:?}");
        };
        let data: serde_json::Value = serde_json::from_slice(data).unwrap();
        assert_eq!(data["trigger"], INBOX_ITEM_EVENT);
        assert_eq!(data["offset"], 1);
    }

    #[test]
    fn the_obligation_is_written_once_when_the_need_begins() {
        let (ops, _) = apply(&[(item_record(1), None), (item_record(2), None)]);
        assert_eq!(
            obligation(&ops),
            None,
            "a second item keeps the first's obligation"
        );
    }

    #[test]
    fn stop_clears_the_obligation_and_lift_restores_it() {
        let (ops, _) = apply(&[(item_record(1), None), control(INSTANCE_STOPPED_EVENT, 2)]);
        assert_eq!(obligation(&ops), Some(false));
        let (ops, _) = apply(&[
            (item_record(1), None),
            control(INSTANCE_STOPPED_EVENT, 2),
            control(INSTANCE_STOP_LIFTED_EVENT, 3),
        ]);
        assert_eq!(obligation(&ops), Some(true));
    }

    #[test]
    fn a_run_ending_with_items_waiting_needs_the_next_decision() {
        let run = "61676e35-0100-8000-8000-000000000001";
        let started = (
            journal(run, "run.queued", serde_json::json!({}), 2),
            start(run, 0, &[1]),
        );
        let (ops, _) = apply(&[(item_record(1), None), started.clone()]);
        assert_eq!(obligation(&ops), Some(false), "the start takes the turn");

        // An item arriving mid-run waits; the run ending makes the next decision due.
        let (ops, _) = apply(&[
            (item_record(1), None),
            started.clone(),
            (item_record(2), None),
        ]);
        assert_eq!(obligation(&ops), None);
        let ending = (
            journal(run, "run.completed", serde_json::json!({}), 4),
            ended(run),
        );
        let (ops, stored) = apply(&[
            (item_record(1), None),
            started.clone(),
            (item_record(2), None),
            ending.clone(),
        ]);
        assert_eq!(obligation(&ops), Some(true));
        let record = InstanceRecord::decode(&stored.unwrap()).unwrap();
        assert_eq!(record.active_run_id, None);

        // With nothing waiting, an ending needs no decision.
        let (ops, _) = apply(&[(item_record(1), None), started, ending]);
        assert_eq!(obligation(&ops), None);
    }

    #[test]
    fn a_change_the_fold_refuses_writes_nothing() {
        let mut untrusted = item_record(1);
        let mut data: serde_json::Value = serde_json::from_slice(&untrusted.data).unwrap();
        data["create_if_absent"] = serde_json::json!(false);
        untrusted.data = serde_json::to_vec(&data).unwrap().into();
        let event = InstanceEvent::from_journal(&key(), INBOX_ITEM_EVENT, &untrusted.data)
            .unwrap()
            .unwrap();
        let change = InstanceChange { key: key(), event };
        assert!(instance_ops(&untrusted, 0, None, &change).is_err());
    }

    fn principals(names: &[&str]) -> serde_json::Value {
        serde_json::json!(names
            .iter()
            .map(|name| serde_json::json!({"user_id": name, "role": "maintainer"}))
            .collect::<Vec<_>>())
    }

    fn created_with(names: &[&str], offset: u64) -> (Record, Option<InstanceEvent>) {
        (
            journal(
                &inbox(),
                INSTANCE_CREATED_EVENT,
                serde_json::json!({"key": key(), "generation": 1, "principals": principals(names)}),
                offset,
            ),
            None,
        )
    }

    fn principals_set(names: &[&str], offset: u64) -> (Record, Option<InstanceEvent>) {
        (
            journal(
                &inbox(),
                INSTANCE_PRINCIPALS_SET_EVENT,
                serde_json::json!({"principals": principals(names)}),
                offset,
            ),
            None,
        )
    }

    fn stored_principals(ops: &[StoreOp]) -> Option<Vec<String>> {
        ops.iter().find_map(|op| match op {
            StoreOp::PutInstancePrincipals { data, .. } => Some(
                serde_json::from_slice::<StoredPrincipals>(data)
                    .unwrap()
                    .principals
                    .into_iter()
                    .map(|principal| principal.user_id)
                    .collect(),
            ),
            _ => None,
        })
    }

    // INST-60, INST-61: an explicit create makes the instance and keeps the
    // principals it names beside the record.
    #[test]
    fn a_create_keeps_its_principals_beside_the_record() {
        let (ops, stored) = apply(&[created_with(&["u_dana", "u_lee"], 1)]);
        let record = InstanceRecord::decode(&stored.unwrap()).unwrap();
        assert_eq!(record.generation, 1);
        assert_eq!(
            stored_principals(&ops),
            Some(vec!["u_dana".to_string(), "u_lee".to_string()])
        );
    }

    // INST-60: a create for a key with a live instance changes nothing, its
    // principals included, whether the first event or a create made it.
    #[test]
    fn a_second_create_is_instance_exists_and_changes_nothing() {
        for first in [(item_record(1), None), created_with(&["u_dana"], 1)] {
            let (_, stored) = apply(&[first]);
            let (record, event) = created_with(&["u_mallory"], 2);
            let event = event.unwrap_or_else(|| {
                InstanceEvent::from_journal(&key(), &record.event_type, &record.data)
                    .unwrap()
                    .unwrap()
            });
            let change = InstanceChange { key: key(), event };
            assert!(matches!(
                instance_ops(&record, 0, stored.as_deref(), &change),
                Err(InstanceError::AlreadyExists { generation: 1 })
            ));
        }
    }

    // INST-65: a change replaces the whole list and leaves the record, so a
    // run already active keeps going and the change reaches the next run.
    #[test]
    fn a_principals_change_replaces_the_list_and_leaves_the_record() {
        let (_, before) = apply(&[
            created_with(&["u_dana"], 1),
            (item_record(2), None),
            (
                journal("decide", "run.queued", serde_json::json!({}), 3),
                start("run-0", 0, &[2]),
            ),
        ]);
        let (ops, after) = apply(&[
            created_with(&["u_dana"], 1),
            (item_record(2), None),
            (
                journal("decide", "run.queued", serde_json::json!({}), 3),
                start("run-0", 0, &[2]),
            ),
            principals_set(&["u_lee", "u_kim"], 4),
        ]);
        assert_eq!(before, after);
        assert_eq!(
            stored_principals(&ops),
            Some(vec!["u_lee".to_string(), "u_kim".to_string()])
        );
    }

    // INST-65: a change for a key with no instance changes nothing.
    #[test]
    fn a_principals_change_for_a_missing_instance_changes_nothing() {
        let (record, _) = principals_set(&["u_lee"], 1);
        let event = InstanceEvent::from_journal(&key(), &record.event_type, &record.data)
            .unwrap()
            .unwrap();
        let change = InstanceChange { key: key(), event };
        assert!(matches!(
            instance_ops(&record, 0, None, &change),
            Err(InstanceError::Missing { .. })
        ));
    }

    // INST-61: a list the gateway would refuse is refused by the fold too.
    #[test]
    fn a_principals_list_the_rules_refuse_changes_nothing() {
        let (_, stored) = apply(&[created_with(&["u_dana"], 1)]);
        let (record, _) = principals_set(&["u_lee", "u_lee"], 2);
        let event = InstanceEvent::from_journal(&key(), &record.event_type, &record.data)
            .unwrap()
            .unwrap();
        let change = InstanceChange { key: key(), event };
        assert!(instance_ops(&record, 0, stored.as_deref(), &change).is_err());
    }

    #[test]
    fn a_principals_change_resolves_to_its_instance() {
        let empty = ProjectionResult { ops: vec![] };
        let (record, _) = principals_set(&["u_lee"], 1);
        let change = instance_change(&record, None, &empty).unwrap().unwrap();
        assert_eq!(change.key, key());
        assert!(matches!(change.event, InstanceEvent::PrincipalsSet(_)));
    }

    #[test]
    fn instance_records_resolve_to_their_instance_and_others_to_none() {
        let empty = ProjectionResult { ops: vec![] };
        let change = instance_change(&item_record(1), None, &empty)
            .unwrap()
            .unwrap();
        assert_eq!(change.key, key());
        assert!(matches!(change.event, InstanceEvent::ItemAccepted { .. }));

        let plain = journal("run-1", "run.completed", serde_json::json!({}), 1);
        assert_eq!(instance_change(&plain, None, &empty).unwrap(), None);

        let mut stray = item_record(1);
        stray.run_id = "run-1".into();
        assert!(instance_change(&stray, None, &empty).is_err());
    }

    // --- Every way a run ends ---------------------------------------------
    //
    // About 14 sites write a record that ends a run, and all of them reach the
    // instance through the one run projection. The hook reads the run's
    // projected status, so what matters is the record each site writes and the
    // status the run was in. Each row below is one site's record. A new
    // run-ending record must be added here.

    fn instance_run() -> String {
        instance_run_id(&identity(), 0, 0, 1).unwrap()
    }

    fn run_record(event_type: &str, metadata: &[(&str, &str)], offset: u64) -> Record {
        let mut record = journal(&instance_run(), event_type, serde_json::json!({}), offset);
        record.metadata = metadata
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        record
    }

    /// The run as projected after these records, in order.
    fn project_run(records: &[Record]) -> Option<Vec<u8>> {
        records.iter().fold(None, |run, record| {
            runs::project(record, run.as_deref())
                .run_data()
                .map(<[u8]>::to_vec)
                .or(run)
        })
    }

    fn queued() -> Record {
        let inbox = inbox();
        run_record(
            "run.queued",
            &[
                (META_INSTANCE_INBOX_RUN_ID, inbox.as_str()),
                ("component_type", "agent"),
                ("component_name", "support"),
                ("workspace_id", "workspace-1"),
                ("deployment_id", "dep-1"),
            ],
            10,
        )
    }

    fn prior(status: &str) -> Vec<Record> {
        let mut records = vec![queued()];
        match status {
            "queued" => {}
            "started" => records.push(run_record("run.started", &[], 11)),
            "paused" => {
                records.push(run_record("run.started", &[], 11));
                records.push(run_record("run.paused", &[], 12));
            }
            "retry_delayed" => {
                records.push(run_record("run.started", &[], 11));
                records.push(run_record(
                    "run.failed",
                    &[("attempt", "0"), ("max_attempts", "3")],
                    12,
                ));
            }
            other => panic!("no prior status {other}"),
        }
        records
    }

    /// The run as it stands before the ending record.
    fn prior_run(status: &str) -> Option<Vec<u8>> {
        if status != "terminalizing" {
            return project_run(&prior(status));
        }
        // A supervisor-authored ending consumes the reservation its
        // `run.terminalizing` made, with the same outcome.
        let mut run = Run::decode(project_run(&prior("started")).unwrap().as_slice()).unwrap();
        run.status = "terminalizing".into();
        for (key, value) in RESERVED {
            run.metadata.insert(key.to_string(), value.to_string());
        }
        Some(run.encode_to_vec())
    }

    const RESERVED: &[(&str, &str)] = &[
        ("terminal_reservation_id", "res-1"),
        ("terminal_outcome", "timeout"),
    ];

    #[test]
    fn every_run_ending_record_ends_the_instances_run() {
        let exhausted: &[(&str, &str)] = &[("attempt", "2"), ("max_attempts", "3")];
        let not_retryable: &[(&str, &str)] = &[
            ("attempt", "0"),
            ("max_attempts", "3"),
            ("workerless_retryable", "false"),
        ];
        let retrying: &[(&str, &str)] = &[("attempt", "0"), ("max_attempts", "3")];
        let cancel_op: &[(&str, &str)] = &[("cancel_operation_id", "op-1")];
        let reserved = RESERVED;

        // (site, prior status, ending event, its metadata, ends the run)
        // (site, prior status, event type, metadata, whether it ends the run)
        type Row<'a> = (&'a str, &'a str, &'a str, &'a [(&'a str, &'a str)], bool);
        let table: &[Row] = &[
            (
                "gateway cancel",
                "started",
                "run.cancelled",
                cancel_op,
                true,
            ),
            (
                "gateway cancel before start",
                "queued",
                "run.cancelled",
                cancel_op,
                true,
            ),
            (
                "gateway cancel while paused",
                "paused",
                "run.cancelled",
                cancel_op,
                true,
            ),
            (
                "gateway batch cancel",
                "started",
                "run.cancelled",
                &[],
                true,
            ),
            (
                "gateway eval child cancel",
                "queued",
                "run.cancelled",
                &[],
                true,
            ),
            (
                "service worker completion",
                "started",
                "run.completed",
                &[],
                true,
            ),
            (
                "service worker failure, attempts used up",
                "started",
                "run.failed",
                exhausted,
                true,
            ),
            (
                "service guardrail failure",
                "started",
                "run.failed",
                not_retryable,
                true,
            ),
            (
                "coordinator push-worker completion",
                "terminalizing",
                "run.completed",
                reserved,
                true,
            ),
            (
                "coordinator failed dispatch",
                "queued",
                "run.failed",
                &[],
                true,
            ),
            (
                "coordinator dead-letter on expiry",
                "started",
                "run.failed",
                exhausted,
                true,
            ),
            (
                "processor orchestrator failure",
                "started",
                "run.failed",
                &[],
                true,
            ),
            (
                "processor retired deployment",
                "queued",
                "run.cancelled",
                &[],
                true,
            ),
            (
                "processor debounce cancel",
                "queued",
                "run.cancelled",
                &[],
                true,
            ),
            (
                "processor terminal supervisor",
                "terminalizing",
                "run.failed",
                reserved,
                true,
            ),
            (
                "terminal supervisor during a retry delay",
                "retry_delayed",
                "run.cancelled",
                &[],
                true,
            ),
            (
                "runtime server workerless completion",
                "started",
                "run.completed",
                &[],
                true,
            ),
            (
                "open-source server cancel",
                "started",
                "run.cancelled",
                cancel_op,
                true,
            ),
            (
                "open-source lease sweeper",
                "started",
                "run.failed",
                exhausted,
                true,
            ),
            // Not endings: the run keeps the instance's turn.
            (
                "failure with attempts left",
                "started",
                "run.failed",
                retrying,
                false,
            ),
            ("pause", "started", "run.paused", &[], false),
            ("terminalizing", "started", "run.terminalizing", &[], false),
            (
                "lease expiry, redelivered",
                "started",
                "run.lease_expired",
                &[],
                false,
            ),
        ];
        for (site, status, event_type, metadata, ends) in table {
            let before = prior_run(status);
            let ending = run_record(event_type, metadata, 20);
            let result = runs::project(&ending, before.as_deref());
            let change = instance_change(&ending, before.as_deref(), &result)
                .unwrap_or_else(|error| panic!("{site}: {error}"))
                // A pause changes the instance too, but doesn't end its run.
                .filter(|change| matches!(change.event, InstanceEvent::RunEnded(_)));
            assert_eq!(
                change.is_some(),
                *ends,
                "{site}: {event_type} from {status} -> {:?}",
                result
                    .run_data()
                    .and_then(|data| Run::decode(data).ok())
                    .map(|run| run.status)
            );
            if let Some(change) = change {
                assert_eq!(change.key, key(), "{site}");
                let InstanceEvent::RunEnded(end) = &change.event else {
                    unreachable!("{site}: filtered to endings");
                };
                assert_eq!(end.run_id, instance_run(), "{site}");
            }
        }
    }

    /// The open-source stores' state reader: no instances.
    struct NoInstances;

    #[async_trait::async_trait]
    impl ProjectionStateReader for NoInstances {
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
    }

    // On a store without instances, an instance record or a start changes
    // nothing and never stalls the partition.
    #[tokio::test]
    async fn a_store_without_instances_refuses_without_stalling() {
        let item = item_record(1);
        let result = runs::project(&item, None);
        assert_eq!(
            project_record(&NoInstances, &item, 0, None, &result)
                .await
                .unwrap(),
            Vec::new()
        );
        let mut start = run_record("run.queued", &[], 3);
        start.metadata.insert(
            META_INSTANCE_DECISION.to_string(),
            INSTANCE_DECISION_START.to_string(),
        );
        start
            .metadata
            .insert(META_INSTANCE_SEQUENCE.to_string(), "0".to_string());
        start
            .metadata
            .insert(META_INSTANCE_ITEM_IDS.to_string(), item_id(1));
        start
            .metadata
            .insert(META_INSTANCE_INBOX_RUN_ID.to_string(), inbox());
        let applied = check_decision_on_apply(&NoInstances, &start, 0, None)
            .await
            .unwrap()
            .expect("a start is checked");
        assert!(!applied.accepted());
        assert!(applied.ops.is_empty());
    }

    #[test]
    fn a_released_pause_is_found_from_the_run() {
        let mut started = queued();
        started
            .metadata
            .insert(META_INSTANCE_THREAD_ID.to_string(), "pr-42".to_string());
        let threaded = project_run(&[started, run_record("run.started", &[], 11)]);
        let unthreaded = project_run(&prior("started"));
        let change = |before: &Option<Vec<u8>>, metadata: &[(&str, &str)]| {
            let pause = run_record("run.paused", metadata, 12);
            let result = runs::project(&pause, before.as_deref());
            instance_change(&pause, before.as_deref(), &result)
                .unwrap()
                .unwrap()
                .event
        };
        let release = (META_INSTANCE_WAIT, INSTANCE_WAIT_RELEASE);
        assert_eq!(
            change(&threaded, &[release]),
            InstanceEvent::RunWaiting {
                run_id: instance_run(),
                thread_id: "pr-42".into(),
                held_items: 0,
                wait_id: None,
            }
        );
        // An unmarked pause, and a marked one of a run whose start named no
        // thread, keep the run active and paused.
        let paused = InstanceEvent::RunPaused {
            run_id: instance_run(),
        };
        assert_eq!(change(&threaded, &[]), paused);
        assert_eq!(change(&unthreaded, &[release]), paused);
        // The leader's hold is a hold, whatever else it carries.
        assert!(matches!(
            change(
                &threaded,
                &[(META_INSTANCE_DECISION, INSTANCE_DECISION_HOLD), release]
            ),
            InstanceEvent::RunHeld(_)
        ));
    }

    // A waiting run's resume that lands while another thread's run is active
    // is routine on one leader: the leader decided it before the other start
    // reached its store. The request stands and the run resumes after, so it
    // counts as deferred, apart from the refusals an operator is alerted on.
    #[test]
    fn a_waiting_runs_resume_refused_for_an_active_run_counts_as_deferred() {
        let active = StartOutcome::Rejected(StartRejection::ActiveRun {
            run_id: "run-1".into(),
        });
        assert_eq!(applied_outcome("resume", &active), "deferred");
        assert_eq!(applied_outcome("start", &active), "rejected");
        assert_eq!(
            applied_outcome("resume", &StartOutcome::Rejected(StartRejection::Stopped)),
            "rejected"
        );
        assert_eq!(
            applied_outcome("resume", &StartOutcome::Accepted),
            "accepted"
        );
    }

    // A pull worker reports a pause as workflow.paused, then run.paused. The
    // first already leaves the run paused, so the marked run.paused changes
    // no run status, but it still releases the instance.
    #[test]
    fn a_marked_pause_after_a_workflow_pause_still_releases_the_instance() {
        let mut started = queued();
        started
            .metadata
            .insert(META_INSTANCE_THREAD_ID.to_string(), "pr-42".to_string());
        let running = project_run(&[started, run_record("run.started", &[], 11)]);
        let workflow_pause = run_record("workflow.paused", &[], 12);
        let result = runs::project(&workflow_pause, running.as_deref());
        assert_eq!(
            instance_change(&workflow_pause, running.as_deref(), &result)
                .unwrap()
                .unwrap()
                .event,
            InstanceEvent::RunPaused {
                run_id: instance_run(),
            }
        );
        let paused = result.run_data().map(<[u8]>::to_vec).or(running);
        let pause = run_record(
            "run.paused",
            &[(META_INSTANCE_WAIT, INSTANCE_WAIT_RELEASE)],
            13,
        );
        let result = runs::project(&pause, paused.as_deref());
        assert_eq!(
            instance_change(&pause, paused.as_deref(), &result)
                .unwrap()
                .map(|change| change.event),
            Some(InstanceEvent::RunWaiting {
                run_id: instance_run(),
                thread_id: "pr-42".into(),
                held_items: 0,
                wait_id: None,
            })
        );
        // Its unmarked twin changes nothing.
        let plain = run_record("run.paused", &[], 13);
        let result = runs::project(&plain, paused.as_deref());
        assert_eq!(
            instance_change(&plain, paused.as_deref(), &result)
                .unwrap()
                .map(|change| change.event),
            None
        );
    }

    fn waits(offset: u64) -> (Record, Option<InstanceEvent>) {
        (
            journal(&instance_run(), "run.paused", serde_json::json!({}), offset),
            Some(InstanceEvent::RunWaiting {
                run_id: instance_run(),
                thread_id: "api".into(),
                held_items: 0,
                wait_id: Some("wait-1".into()),
            }),
        )
    }

    fn resume_requested(offset: u64) -> (Record, Option<InstanceEvent>) {
        (
            journal(
                &instance_run(),
                INSTANCE_RESUME_REQUESTED_EVENT,
                serde_json::json!({"answer": "yes"}),
                offset,
            ),
            Some(InstanceEvent::ResumeRequested(PendingResume {
                run_id: instance_run(),
                request_offset: offset,
            })),
        )
    }

    #[test]
    fn a_waiting_runs_request_is_kept_by_run_and_goes_when_the_run_ends() {
        let run = instance_run();
        let queued = journal(&run, "run.queued", serde_json::json!({}), 2);
        let started = || {
            vec![
                (item_record(1), None),
                (queued.clone(), start(&run, 0, &[1])),
                // Item 3 is in the run's thread but arrived before it began
                // to wait, so the record can't tell it is held back.
                (item_record(3), None),
                waits(4),
            ]
        };
        let (ops, _) = apply(&started());
        assert_eq!(obligation(&ops), Some(true), "item 3 may be ready");

        let mut asked = started();
        asked.push(resume_requested(5));
        let (ops, stored) = apply(&asked);
        let kept = ops.iter().find_map(|op| match op {
            StoreOp::PutInstanceWaitingResumeRequest { run_id, data, .. } => {
                Some((run_id.clone(), data.clone()))
            }
            _ => None,
        });
        let (kept_for, data) = kept.expect("the request is kept");
        assert_eq!(kept_for, run);
        let request: StoredResumeRequest = serde_json::from_slice(&data).unwrap();
        assert_eq!(request.request_offset, 5);
        assert!(
            !ops.iter()
                .any(|op| matches!(op, StoreOp::PutInstanceResumeRequest { .. })),
            "a waiting run's request isn't the active run's"
        );
        // The obligation already stood; it is written again so the decision's
        // delay runs from the request.
        assert_eq!(obligation(&ops), Some(true));
        let record = InstanceRecord::decode(&stored.unwrap()).unwrap();
        assert_eq!(record.waiting_runs[0].resume_request_offset, Some(5));

        // A repeated request keeps the first and writes nothing new.
        let mut again = asked.clone();
        again.push(resume_requested(6));
        let (ops, _) = apply(&again);
        assert!(!ops
            .iter()
            .any(|op| matches!(op, StoreOp::PutInstanceWaitingResumeRequest { .. })));

        // Cancelled while it waits: it leaves, and its request with it.
        let mut cancelled = asked;
        cancelled.push((
            journal(&run, "run.cancelled", serde_json::json!({}), 7),
            ended(&run),
        ));
        let (ops, stored) = apply(&cancelled);
        assert!(ops.iter().any(|op| matches!(
            op,
            StoreOp::DeleteInstanceWaitingResumeRequest { run_id, .. } if *run_id == run
        )));
        assert!(InstanceRecord::decode(&stored.unwrap())
            .unwrap()
            .waiting_runs
            .is_empty());
    }

    #[test]
    fn a_resume_waits_for_the_active_run_to_end() {
        let run = instance_run();
        let other = instance_run_id(&identity(), 1, 0, 1).unwrap();
        let mut record = InstanceRecord::new(key(), 1);
        record.next_run_sequence = 2;
        record.active_run_id = Some(other.clone());
        record.waiting_runs = vec![WaitingRun {
            run_id: run.clone(),
            thread_hash: thread_hash("api"),
            held_items: 0,
            resume_request_offset: Some(40),
            unanswered_requests: 0,
            wait_id: None,
        }];
        let paused = project_run(&prior("paused"));
        let request = PendingResume {
            run_id: run.clone(),
            request_offset: 40,
        };
        let resume = journal(&run, "run.resumed", serde_json::json!({}), 50);
        let applied = |record: &InstanceRecord| {
            apply_resume(
                &resume,
                0,
                Some(&record.encode().unwrap()),
                paused.as_deref(),
                &key(),
                &request,
            )
            .unwrap()
        };
        let stored = |ops: &[StoreOp]| {
            ops.iter()
                .find_map(|op| match op {
                    StoreOp::PutInstance { data, .. } => {
                        Some(InstanceRecord::decode(data).unwrap())
                    }
                    _ => None,
                })
                .unwrap()
        };

        // Another run is active: the resume is rejected, counted,
        // and its request stays for when that run ends.
        let rejected = applied(&record);
        assert_eq!(
            rejected.outcome,
            StartOutcome::Rejected(StartRejection::ActiveRun { run_id: other })
        );
        let after = stored(&rejected.ops);
        assert_eq!(after.rejected_decisions, 1);
        assert_eq!(after.waiting_runs[0].resume_request_offset, Some(40));
        assert!(!rejected
            .ops
            .iter()
            .any(|op| matches!(op, StoreOp::DeleteInstanceWaitingResumeRequest { .. })));

        // A stopped instance resumes nothing.
        let mut stopped = record.clone();
        stopped.active_run_id = None;
        stopped.stopped = true;
        assert_eq!(
            applied(&stopped).outcome,
            StartOutcome::Rejected(StartRejection::Stopped)
        );

        // Once the active run has ended, the same run is the active run
        // again, and its request goes.
        let mut idle = record;
        idle.active_run_id = None;
        let accepted = applied(&idle);
        assert!(accepted.accepted());
        assert!(accepted.ops.iter().any(|op| matches!(
            op,
            StoreOp::DeleteInstanceWaitingResumeRequest { run_id, .. } if *run_id == run
        )));
        let after = stored(&accepted.ops);
        assert_eq!(after.active_run_id.as_deref(), Some(run.as_str()));
        assert!(after.waiting_runs.is_empty());
        assert_eq!(after.next_run_sequence, 2, "a resume is not a new run");

        // An approval wait with a request still unanswered is refused on
        // apply, so a resume decided from a stale view can't take it early.
        let mut open = idle;
        open.waiting_runs[0].unanswered_requests = 1;
        let refused = applied(&open);
        assert_eq!(
            refused.outcome,
            StartOutcome::Rejected(StartRejection::ResumeNotPending)
        );
        assert_eq!(stored(&refused.ops).waiting_runs[0].unanswered_requests, 1);
    }

    fn resolved(request_id: &str, offset: u64) -> (Record, Option<InstanceEvent>) {
        (
            journal(
                &instance_run(),
                "approval.resolved",
                serde_json::json!({}),
                offset,
            ),
            Some(InstanceEvent::ApprovalAnswered {
                run_id: instance_run(),
                request_id: request_id.into(),
                wait_id: Some("wait-1".into()),
            }),
        )
    }

    // PERM-65 for a waiting run: its resume request appears to the leader
    // only when the wait is complete. The first answer's request raises no
    // obligation; the last answer does, so the decision's delay runs from it.
    #[test]
    fn a_waiting_runs_last_answer_raises_its_obligation() {
        let run = instance_run();
        let mut records = vec![
            (item_record(1), None),
            (
                journal(&run, "run.queued", serde_json::json!({}), 2),
                start(&run, 0, &[1]),
            ),
            (
                journal(&run, "approval.waiting", serde_json::json!({}), 3),
                Some(InstanceEvent::ApprovalWaiting {
                    run_id: run.clone(),
                    request_ids: vec!["req-a".into(), "req-b".into()],
                }),
            ),
            waits(4),
        ];
        let (ops, _) = apply(&records);
        assert_eq!(obligation(&ops), None, "nothing to decide while it waits");

        records.extend([resolved("req-a", 5), resume_requested(6)]);
        let (ops, stored) = apply(&records);
        assert_eq!(obligation(&ops), None, "half a wait resumes nothing");
        assert!(
            ops.iter()
                .any(|op| matches!(op, StoreOp::PutInstanceWaitingResumeRequest { .. })),
            "the request is kept for when the wait completes"
        );
        let waiting = InstanceRecord::decode(&stored.unwrap()).unwrap();
        assert_eq!(waiting.waiting_runs[0].unanswered_requests, 1);

        records.push(resolved("req-b", 7));
        let (ops, stored) = apply(&records);
        assert_eq!(obligation(&ops), Some(true), "the last answer completes it");
        let complete = InstanceRecord::decode(&stored.unwrap()).unwrap();
        assert!(complete.waiting_runs[0].resume_ready());
    }

    #[test]
    fn a_repeated_ending_ends_the_run_once() {
        let mut records = prior("started");
        records.push(run_record("run.completed", &[], 20));
        let ended_run = project_run(&records);
        let again = run_record("run.completed", &[], 21);
        let result = runs::project(&again, ended_run.as_deref());
        assert_eq!(
            instance_change(&again, ended_run.as_deref(), &result).unwrap(),
            None
        );
    }

    #[test]
    fn a_plain_run_never_touches_an_instance() {
        let mut ending = run_record("run.completed", &[], 20);
        ending.run_id = "0190d4a8-0000-7000-8000-000000000001".into();
        let result = runs::project(&ending, None);
        assert_eq!(instance_change(&ending, None, &result).unwrap(), None);
    }
}

#[cfg(test)]
#[path = "instance_dead_letter_tests.rs"]
mod dead_letter_tests;
