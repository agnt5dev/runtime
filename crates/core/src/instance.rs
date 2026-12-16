//! The always-on agent instance: its record, and the journal records that
//! change it.
//!
//! An instance is one agent working for one user over many runs. Its record
//! is a projection of the instance's journal records, kept on the instance's
//! partition and changed only by that partition's leader. The fold that
//! builds it lives in the processor's instance projection.
//!
//! The record holds only what the supervisor needs to decide the next run and
//! what the projection needs to check that decision when it is applied: who
//! the instance is, whether it is stopped, its active run, its waiting item
//! ids, its run sequence and its count of rejected decisions. Item content is
//! never in the instance record, which keeps the record under a fixed size.
//! It arrives in the item's journal record, and the projection keeps waiting
//! items' content beside the record in the materialized store (ADR-026), so a
//! long-idle instance can wake after its journal is trimmed without reading
//! object storage.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The largest an encoded instance record may be. The record holds ids and
/// counters only, so the per-instance limits keep it under this; a record
/// that would grow past it is refused rather than written.
pub const MAX_INSTANCE_RECORD_BYTES: usize = 64 * 1024;

/// How many items may wait in one inbox before the gateway refuses more. The
/// record's size limit holds about 1,700 waiting ids; the gap absorbs items
/// admitted by gateways reading a slightly stale record, so an item the
/// gateway acknowledged is not refused by the fold.
pub const MAX_WAITING_ITEMS: usize = 1_000;

/// How many runs of one instance may wait for a signal at once. A
/// run that starts waiting past it stays the active run, paused. A fixed
/// count rather than a size check, so the
/// record always has room for a full inbox: 64 waiting runs, each with a
/// resume request, take about 9 KiB beside the 39 KiB of 1,000 waiting items.
pub const MAX_WAITING_RUNS: usize = 64;

/// The longest identity part, run id or other id the record accepts. Long
/// enough for any external user id, short enough to bound the record.
pub const MAX_INSTANCE_ID_BYTES: usize = 256;

/// An instance was created through the instance API.
pub const INSTANCE_CREATED_EVENT: &str = "instance.created";
/// An item was accepted into an instance's inbox.
pub const INBOX_ITEM_EVENT: &str = "inbox.item";
/// Run metadata naming the inbox of the instance that owns the run. The
/// supervisor stamps it on every run it starts, so the run projection can find
/// the instance when the run ends.
pub const META_INSTANCE_INBOX_RUN_ID: &str = "instance_inbox_run_id";
/// An answer, signal or timer asked to resume an instance's paused run. The
/// leader decides the resume; the path that got the answer only records it.
pub const INSTANCE_RESUME_REQUESTED_EVENT: &str = "instance.resume_requested";
/// An operator stopped the instance.
pub const INSTANCE_STOPPED_EVENT: &str = "instance.stopped";
/// A run cancelled a timer on its instance by key. Appended by the runtime on
/// the instance's inbox; the projection decides the result as it applies it.
pub const INSTANCE_TIMER_CANCEL_EVENT: &str = "instance.timer_cancel";
/// An operator lifted the instance's stop.
pub const INSTANCE_STOP_LIFTED_EVENT: &str = "instance.stop_lifted";
/// The customer's backend replaced the instance's principals.
pub const INSTANCE_PRINCIPALS_SET_EVENT: &str = "instance.principals_set";

/// The most principals one instance may have (INST-61).
pub const MAX_PRINCIPALS: usize = 1_000;
/// The longest a principal's role may be (INST-61).
pub const MAX_PRINCIPAL_ROLE_BYTES: usize = 64;

/// Why an instance record or an instance journal record was refused.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum InstanceError {
    /// The record would be larger than [`MAX_INSTANCE_RECORD_BYTES`].
    #[error("instance record is {actual} bytes, over the {limit}-byte limit")]
    RecordTooLarge { limit: usize, actual: usize },

    /// A record that can't create an instance arrived for one that has none.
    #[error("no instance record exists to apply {event} to")]
    Missing { event: &'static str },

    /// A creation arrived for an instance that already has a record.
    #[error("instance already exists at generation {generation}")]
    AlreadyExists { generation: u64 },

    /// The journal record is malformed, or names a different instance.
    #[error("invalid instance journal record: {0}")]
    Invalid(String),

    /// The bytes could not be encoded or decoded.
    #[error("instance record encoding: {0}")]
    Encoding(String),

    /// A timer's delay is past [`MAX_INSTANCE_TIMER_DELAY_MS`].
    #[error("a timer can be due at most {longest_delay_ms} ms ahead; this one asks {delay_ms} ms")]
    TimerTooFar {
        delay_ms: i64,
        longest_delay_ms: i64,
    },
}

/// Which instance a record belongs to: one agent, in one environment of one
/// project, for one inbox key (such as a user id). The generation is kept on
/// the record rather than here, because a deleted and recreated instance
/// lives under the same key.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct InstanceKey {
    pub project_id: String,
    pub environment_id: String,
    pub agent_name: String,
    pub inbox_key: String,
}

impl InstanceKey {
    /// Every part is non-empty, bounded, and free of the NUL byte that
    /// separates key parts in the materialized store.
    pub fn validate(&self) -> Result<(), InstanceError> {
        for (name, value) in [
            ("project_id", &self.project_id),
            ("environment_id", &self.environment_id),
            ("agent_name", &self.agent_name),
            ("inbox_key", &self.inbox_key),
        ] {
            validate_id(name, value)?;
        }
        Ok(())
    }
}

/// What the instance is doing, as the leader and its controls see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstanceStatus {
    /// No active run; the next waiting item can start one.
    Idle,
    /// A run is active, including one that failed and is still retrying.
    Running,
    /// An operator stopped it. Any active run is held, and nothing starts.
    Stopped,
}

/// The one live record of an instance, on its partition.
///
/// Field order is the serialized order, so two replicas that fold the same
/// journal write the same bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceRecord {
    pub key: InstanceKey,
    /// Counts up each time an instance for this key is deleted and created
    /// again, so nothing from an earlier instance matches this one. Starts at 1.
    pub generation: u64,
    /// Set by an operator's stop, cleared by its lift.
    pub stopped: bool,
    /// The run that holds the instance's one turn. It stays set while the run
    /// retries, and clears only when the run has ended for good.
    pub active_run_id: Option<String>,
    /// Ids of accepted items no run has taken yet, oldest first. Each is a
    /// UUID, 36 bytes, so 1,000 waiting items take about 39 KiB.
    pub waiting_item_ids: Vec<String>,
    /// The sequence number the next run start must carry. Every start applied
    /// at this number uses it up, accepted or rejected, so a run's id, which
    /// is derived from its sequence, is never reused for a different decision.
    pub next_run_sequence: u64,
    /// How many starts were rejected when applied. Resume and attempt ids
    /// carry it, so a decision retried after a rejection gets a fresh id.
    pub rejected_decisions: u64,
    /// A resume asked for the active run and not yet applied: the leader must
    /// decide it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_requested: Option<PendingResume>,
    /// The active run is paused: waiting for an answer, signal or timer, or
    /// held by its leader for an operator stop. A paused run holds no attempt,
    /// so a stop has nothing to cancel.
    #[serde(default, skip_serializing_if = "is_false")]
    pub active_paused: bool,
    /// The tool-policy requests of the active run's approval wait that no one
    /// has answered yet. The leader resumes the run only once it is empty, so
    /// a wait resumes once, after its last answer (PERM-65).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approvals_waiting: Vec<String>,
    /// Runs waiting for a signal, in the order they started waiting. None of
    /// them is the active run, so another thread's run can start while they
    /// wait, and none can start in their threads. At most
    /// [`MAX_WAITING_RUNS`]. Left out when empty, so a record with no waiting
    /// runs stays readable by a build that doesn't know the field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_runs: Vec<WaitingRun>,
    /// When the instance's last [`MAX_MESSAGES_PER_HOUR`] messages were
    /// recorded, oldest first: what the hourly limit counts. Left out when
    /// empty, so an instance that never sent encodes as before.
    ///
    /// [`MAX_MESSAGES_PER_HOUR`]: crate::instance_send::MAX_MESSAGES_PER_HOUR
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_message_times_ns: Vec<i64>,
}

impl InstanceRecord {
    /// Whether the hourly message limit refuses a send at `now_ns`: the
    /// instance has sent the limit's number of messages, and the oldest of
    /// them is less than an hour old.
    pub fn message_rate_exceeded(&self, now_ns: i64) -> bool {
        use crate::instance_send::{MAX_MESSAGES_PER_HOUR, MESSAGE_RATE_WINDOW_NS};
        self.recent_message_times_ns.len() >= MAX_MESSAGES_PER_HOUR
            && self.recent_message_times_ns
                [self.recent_message_times_ns.len() - MAX_MESSAGES_PER_HOUR]
                > now_ns.saturating_sub(MESSAGE_RATE_WINDOW_NS)
    }

    /// Note a message recorded at `at_ns`, keeping the newest
    /// [`MAX_MESSAGES_PER_HOUR`](crate::instance_send::MAX_MESSAGES_PER_HOUR).
    pub fn note_message(&mut self, at_ns: i64) {
        use crate::instance_send::MAX_MESSAGES_PER_HOUR;
        self.recent_message_times_ns.push(at_ns);
        let excess = self
            .recent_message_times_ns
            .len()
            .saturating_sub(MAX_MESSAGES_PER_HOUR);
        self.recent_message_times_ns.drain(..excess);
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// A run of the instance that is waiting for a signal: an answer, a signal or
/// a timer. It holds no attempt and no exclusive access; its signal resumes
/// it as the active run again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WaitingRun {
    pub run_id: String,
    /// [`thread_hash`] of the run's thread, so an entry's size doesn't depend
    /// on how long the thread id is.
    pub thread_hash: String,
    /// How many of the waiting items are in this run's thread. The record
    /// keeps no item's thread, so the hook counts the thread's items from
    /// their stored content when the run starts waiting, and adds each item
    /// accepted for the thread after. Those items wait for the run after this
    /// one, so the leader has nothing to start for them.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub held_items: u64,
    /// The offset of the resume request that asked for this run, once one
    /// has. The first request stands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_request_offset: Option<u64>,
    /// How many requests of the run's approval wait no one has answered yet.
    /// The wait's open requests move here from the record's
    /// `approvals_waiting` when the run starts waiting, so a wait with
    /// several requests resumes only after its last answer (PERM-65).
    ///
    /// A count, not the ids: a wait has no limit on its requests yet, and 64
    /// waiting runs' ids could outgrow the record. The count is exact because
    /// the journal takes one resolution per request, in the request's own
    /// slot, and only the runtime writes one, for a request of the run's
    /// current wait. Left out at zero, so a run waiting for anything else
    /// encodes as before.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unanswered_requests: u64,
    /// The approval wait those requests belong to, set with them. Only an
    /// answer that names this wait counts against them, so a resolution of
    /// any other wait's request, such as a later expiry, can't. A wait id is
    /// 64 hex characters, so the record's size bound holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_id: Option<String>,
}

impl WaitingRun {
    /// Whether the leader may resume this run: a request asked for it, and
    /// every request of its approval wait, if it has one, is answered.
    pub fn resume_ready(&self) -> bool {
        self.resume_request_offset.is_some() && self.unanswered_requests == 0
    }
}

/// The name a thread is kept under in the record: 32 hex characters of the
/// SHA-256 of its id.
pub fn thread_hash(thread_id: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(thread_id.as_bytes())[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A request to resume the instance's active run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingResume {
    pub run_id: String,
    /// The offset of the request's journal record. Names this pause's resume
    /// apart from any earlier one of the same run.
    pub request_offset: u64,
}

impl InstanceRecord {
    /// A new, idle instance with nothing waiting.
    pub fn new(key: InstanceKey, generation: u64) -> Self {
        Self {
            key,
            generation,
            stopped: false,
            active_run_id: None,
            waiting_item_ids: Vec::new(),
            next_run_sequence: 0,
            rejected_decisions: 0,
            resume_requested: None,
            active_paused: false,
            approvals_waiting: Vec::new(),
            waiting_runs: Vec::new(),
            recent_message_times_ns: Vec::new(),
        }
    }

    /// The waiting run with this id, if it is one.
    pub fn waiting_run(&self, run_id: &str) -> Option<&WaitingRun> {
        self.waiting_runs
            .iter()
            .find(|waiting| waiting.run_id == run_id)
    }

    /// The waiting run in this thread, if one waits there.
    pub fn waiting_in_thread(&self, thread_hash: &str) -> Option<&WaitingRun> {
        self.waiting_runs
            .iter()
            .find(|waiting| waiting.thread_hash == thread_hash)
    }

    /// Whether some waiting item is ready: more items wait than the waiting
    /// runs' threads hold. See [`WaitingRun::held_items`].
    pub fn ready_item_may_wait(&self) -> bool {
        let held: u64 = self
            .waiting_runs
            .iter()
            .map(|waiting| waiting.held_items)
            .sum();
        self.waiting_item_ids.len() as u64 > held
    }

    pub fn status(&self) -> InstanceStatus {
        if self.stopped {
            InstanceStatus::Stopped
        } else if self.active_run_id.is_some() {
            InstanceStatus::Running
        } else {
            InstanceStatus::Idle
        }
    }

    /// Serialize the record, refusing one over [`MAX_INSTANCE_RECORD_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, InstanceError> {
        let bytes =
            serde_json::to_vec(self).map_err(|error| InstanceError::Encoding(error.to_string()))?;
        if bytes.len() > MAX_INSTANCE_RECORD_BYTES {
            return Err(InstanceError::RecordTooLarge {
                limit: MAX_INSTANCE_RECORD_BYTES,
                actual: bytes.len(),
            });
        }
        Ok(bytes)
    }

    /// Read a stored record. Unknown fields are refused, so a binary never
    /// rewrites a record written by a newer one and silently drops its fields.
    pub fn decode(bytes: &[u8]) -> Result<Self, InstanceError> {
        serde_json::from_slice(bytes).map_err(|error| InstanceError::Encoding(error.to_string()))
    }
}

/// Payload of an `instance.created` record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceCreated {
    pub key: InstanceKey,
    pub generation: u64,
    /// The principals the create named. A creation written before principals
    /// existed reads as none, and an empty list isn't written, so a build that
    /// doesn't know the field reads the record as before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub principals: Vec<Principal>,
}

/// One of an instance's principals: one of the customer's user ids, with the
/// role the customer gave it. The runtime treats every principal alike; the
/// role is only recorded and shown (INST-61).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Principal {
    pub user_id: String,
    pub role: String,
}

/// Payload of an `instance.principals_set` record: the instance's whole new
/// list, which replaces the old one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrincipalsSet {
    pub principals: Vec<Principal>,
}

/// Run metadata naming the create call an `instance.created` came from: its
/// Idempotency-Key, or an id the gateway makes. A retried create finds its
/// own record by it, in the journal or beside the instance's record.
pub const META_INSTANCE_CREATE_ID: &str = "instance_create_id";

/// An instance's principals as kept beside its record: the list its creation
/// or its latest change set. The record itself never holds them, since a full
/// list is larger than the record's size limit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredPrincipals {
    pub principals: Vec<Principal>,
    /// The id of the create call that made the instance, while the list is
    /// still the one it named. `None` once a change replaced the list, and
    /// for an entry written before ids were kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create_id: Option<String>,
}

/// Check a list of principals (INST-61): at most [`MAX_PRINCIPALS`], each
/// person once, each user id by the key rules and each role 1 to
/// [`MAX_PRINCIPAL_ROLE_BYTES`] bytes with no control characters.
pub fn validate_principals(principals: &[Principal]) -> Result<(), InstanceError> {
    if principals.len() > MAX_PRINCIPALS {
        return Err(InstanceError::Invalid(format!(
            "an instance has at most {MAX_PRINCIPALS} principals, and the list names {}",
            principals.len()
        )));
    }
    let mut seen = std::collections::HashSet::with_capacity(principals.len());
    for principal in principals {
        crate::instance_placement::validate_inbox_key(&principal.user_id).map_err(|error| {
            InstanceError::Invalid(format!(
                "principal user id {:?}: {error}",
                principal.user_id
            ))
        })?;
        let role = &principal.role;
        if role.is_empty()
            || role.len() > MAX_PRINCIPAL_ROLE_BYTES
            || role.chars().any(char::is_control)
        {
            return Err(InstanceError::Invalid(format!(
                "principal {:?}'s role must be 1 to {MAX_PRINCIPAL_ROLE_BYTES} bytes with no \
                 control characters",
                principal.user_id
            )));
        }
        if !seen.insert(principal.user_id.as_str()) {
            return Err(InstanceError::Invalid(format!(
                "principal {:?} is named twice",
                principal.user_id
            )));
        }
    }
    Ok(())
}

/// Payload of an `inbox.item` record. The item's content travels in the same
/// journal record and is kept beside the instance record while it waits; only
/// `item_id` goes into the instance record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxItem {
    /// A UUID in lowercase hyphenated form.
    pub item_id: String,
    /// Where the item came from, such as an event id. A duplicate delivery is
    /// absorbed at append by the journal's idempotency, not by the record,
    /// which would otherwise have to remember every source it has seen.
    pub source_id: String,
    /// The instance's inbox key. Project, environment and agent come from the
    /// record the item arrives on.
    pub inbox_key: String,
    /// The generation of the instance the item is for.
    pub generation: u64,
    /// The caller's conversation id, or a default the gateway picks.
    pub conversation_id: String,
    /// How the item arrived, such as "api", "chat", "batch", "mcp" or "event".
    pub channel: String,
    /// Set when the caller is the customer's authenticated backend, which
    /// creates instances on first use. The gateway can't know whether the
    /// instance exists, so the fold creates it when it doesn't. An item
    /// without it, for an instance that doesn't exist, is refused.
    pub create_if_absent: bool,
}

impl InboxItem {
    pub fn validate(&self) -> Result<(), InstanceError> {
        validate_item_id(&self.item_id)?;
        for (name, value) in [
            ("source_id", &self.source_id),
            ("inbox_key", &self.inbox_key),
            ("conversation_id", &self.conversation_id),
            ("channel", &self.channel),
        ] {
            validate_id(name, value)?;
        }
        validate_generation(self.generation)
    }
}

/// A waiting item as the store keeps it beside its instance: the item, its
/// content, and the metadata its run will carry. The map is ordered, so every
/// replica stores the same bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredInboxItem {
    pub item: InboxItem,
    pub content: serde_json::Value,
    pub run_metadata: std::collections::BTreeMap<String, String>,
    /// The journal offset of the record that accepted it, so an event put
    /// back from the dead-letter queue waits in its original place. Items
    /// accepted before it was kept have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_offset: Option<u64>,
}

/// A resume request as the store keeps it beside its instance: the
/// `run.resumed` the path would have written, for the leader to append.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredResumeRequest {
    pub run_id: String,
    pub request_offset: u64,
    /// The would-be `run.resumed` payload, base64.
    pub data_b64: String,
    pub metadata: std::collections::BTreeMap<String, String>,
}

impl StoredResumeRequest {
    /// Keep a deferred request, as its journal record carried it.
    pub fn from_record(record: &crate::types::Record) -> Self {
        use base64::Engine;
        Self {
            run_id: record.run_id.clone(),
            request_offset: record.offset.0,
            data_b64: base64::engine::general_purpose::STANDARD.encode(&record.data),
            metadata: record
                .metadata
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        }
    }

    /// The request's original `run.resumed` payload.
    pub fn data(&self) -> Result<Vec<u8>, InstanceError> {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD
            .decode(&self.data_b64)
            .map_err(|error| InstanceError::Encoding(error.to_string()))
    }
}

/// Run metadata on the leader's `run.resumed`: the request it applies and the
/// instance's rejected-decision count, which together name its idempotency
/// slot, so a resume refused during a stop isn't blocked after the lift.
pub const META_INSTANCE_RESUME_REQUEST_OFFSET: &str = "instance_resume_request_offset";
pub const META_INSTANCE_REJECTED_DECISIONS: &str = "instance_rejected_decisions";
/// Run metadata on the leader's `run.resumed` that continues a run held for a
/// stop. It carries no answer, so a pushed attempt is sent the run's original
/// input, as a retry is.
pub const META_INSTANCE_RESUME_LIFT: &str = "instance_resume_lift";
/// Metadata on a worker's `run.paused` saying the run releases the instance
/// while it waits for its signal. The engine service sets it when it accepts
/// the pause, so the fold reads the decision from the journal, never from a
/// setting.
pub const META_INSTANCE_WAIT: &str = "instance_wait";
/// The value of [`META_INSTANCE_WAIT`] for a run that releases the instance.
pub const INSTANCE_WAIT_RELEASE: &str = "release";
/// Run metadata naming the thread an instance run serves: the conversation
/// of the items it started with. The supervisor stamps it on every start.
pub const META_INSTANCE_THREAD_ID: &str = "instance_thread_id";

/// A run's instance key, whatever its kind: the user id for a `user` agent,
/// the repository or other value for a `resource` agent. `user_id` is kept
/// for `user` only, since the SDK reads it as a person.
pub const META_INSTANCE_KEY: &str = "instance_key";

/// The key kind of the instance a run belongs to, as `KeyKind::as_str`
/// spells it. An item without one is a `user` item: every item queued before
/// other kinds existed is.
pub const META_INSTANCE_KEY_KIND: &str = "instance_key_kind";

/// For an instance-owned run, turn a path's `run.resumed` into a request the
/// leader decides. Every path that resumes a paused run (a signal, an approval
/// answer, a timer) calls this just before it appends; the leader never does,
/// so any decision marker on the record was copied from the run's metadata
/// (a timer's resume clones it) and is removed. Other records are left as they
/// are. Returns whether the record was deferred.
pub fn defer_instance_resume(record: &mut crate::types::Record) -> bool {
    if record.event_type != "run.resumed"
        || !crate::instance_placement::is_instance_run_id(&record.run_id)
    {
        return false;
    }
    strip_instance_decision(&mut record.metadata);
    record.event_type = INSTANCE_RESUME_REQUESTED_EVENT.to_string();
    true
}

/// Remove the leader's decision markers, which a record copied from a run's
/// metadata inherits from the run's last decision.
pub fn strip_instance_decision(metadata: &mut std::collections::HashMap<String, String>) {
    for key in [
        META_INSTANCE_DECISION,
        META_INSTANCE_SEQUENCE,
        META_INSTANCE_ITEM_IDS,
        META_INSTANCE_RESUME_REQUEST_OFFSET,
        META_INSTANCE_REJECTED_DECISIONS,
        META_INSTANCE_RESUME_LIFT,
        META_INSTANCE_WAIT,
    ] {
        metadata.remove(key);
    }
}

/// Run metadata marking a `run.queued` as the instance supervisor's decision.
/// The append guard admits a start of an instance-owned run only with it.
pub const META_INSTANCE_DECISION: &str = "instance_decision";
/// The value of [`META_INSTANCE_DECISION`] for a run start.
pub const INSTANCE_DECISION_START: &str = "start";
/// The value of [`META_INSTANCE_DECISION`] for resuming a paused run.
pub const INSTANCE_DECISION_RESUME: &str = "resume";
/// The value of [`META_INSTANCE_DECISION`] on the leader's `run.paused` that
/// holds the active run of a stopped instance. It is fenced by the attempt's
/// lease, with the `operator_stop` expiry reason, so it ends that attempt.
pub const INSTANCE_DECISION_HOLD: &str = "hold";
/// The run's sequence number in its instance.
pub const META_INSTANCE_SEQUENCE: &str = "instance_sequence";
/// The ids of the items the run takes, comma-separated, oldest first.
pub const META_INSTANCE_ITEM_IDS: &str = "instance_item_ids";

/// The supervisor's decision to start run `sequence` with these items. It
/// reaches the fold from the supervisor's `run.queued` for an instance-owned
/// run, so it has no event type of its own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunStart {
    pub run_id: String,
    pub sequence: u64,
    /// The waiting items the run takes, in the order they arrived.
    pub item_ids: Vec<String>,
    /// The thread the run serves. Starts decided before threads were kept
    /// name none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
}

/// A run of the instance ended for good. It reaches the fold from the run
/// projection when a run reaches a final status; a `run.failed` with attempts
/// left is not an ending.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunEnd {
    pub run_id: String,
    /// The events the run took.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub item_ids: Vec<String>,
    /// Its start kept those events' content until it ended.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub events_kept: bool,
    /// Why it left its events undone, when it did: they go to the instance's
    /// dead-letter queue. `None` when they are done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter: Option<crate::instance_dead_letters::DeadLetterCause>,
    /// The dead-lettered events as their stored items describe them, read
    /// from the store before the fold writes their entries.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<crate::instance_dead_letters::KeptEvent>,
}

/// A journal record that changes an instance, as the fold sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstanceEvent {
    Created(InstanceCreated),
    /// `key` is the instance the item's record arrived on; the fold checks it
    /// against the item and, when it creates the instance, uses it.
    ItemAccepted {
        key: InstanceKey,
        item: InboxItem,
    },
    RunStarted(RunStart),
    RunEnded(RunEnd),
    /// The active run paused on its own, to wait for an answer, signal or
    /// timer.
    RunPaused {
        run_id: String,
    },
    /// The active run paused to wait for a signal and releases the instance
    /// while it waits: its pause was marked [`INSTANCE_WAIT_RELEASE`].
    RunWaiting {
        run_id: String,
        thread_id: String,
        /// The waiting items already in the run's thread, which the hook
        /// counts from their stored content; the record keeps no item's
        /// thread.
        held_items: u64,
        /// The approval wait the pause is for, from the mark, when it is one.
        wait_id: Option<String>,
    },
    /// The leader held the active run for an operator stop. The hold is also
    /// the run's resume request: the lift continues the run as a new attempt.
    RunHeld(PendingResume),
    /// A path asked to resume the active run.
    ResumeRequested(PendingResume),
    /// The leader's resume of the active run was applied.
    ResumeApplied(PendingResume),
    Stopped,
    StopLifted,
    /// A waiting item was withdrawn before any run took it: its timer was
    /// replaced or cancelled after it fired. Folded from the record that
    /// replaced or cancelled the timer; it has no journal record of its own.
    /// `conversation_id` is its thread, read from its stored content, `None`
    /// when that is gone.
    ItemWithdrawn {
        item_id: String,
        conversation_id: Option<String>,
    },
    /// A dead-lettered item waits again, as the same item: the customer's
    /// backend retried it. Folded from the retry record once the projection
    /// found its dead letter. `conversation_id` is its thread, read from its
    /// stored content.
    ItemRetried {
        item_id: String,
        conversation_id: String,
    },
    /// The active run committed an approval wait on these requests.
    ApprovalWaiting {
        run_id: String,
        request_ids: Vec<String>,
    },
    /// One request of the run's approval wait was answered, or ended by a
    /// cancel. `wait_id` names the wait the answer is for.
    ApprovalAnswered {
        run_id: String,
        request_id: String,
        wait_id: Option<String>,
    },
    /// The instance recorded a message: the hourly limit counts it.
    MessageRecorded {
        at_ns: i64,
    },
    /// The customer's backend replaced the instance's principals. The record
    /// doesn't change; the list is kept beside it.
    PrincipalsSet(PrincipalsSet),
}

impl InstanceEvent {
    /// A short name for errors and logs.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Created(_) => INSTANCE_CREATED_EVENT,
            Self::ItemAccepted { .. } => INBOX_ITEM_EVENT,
            Self::RunStarted(_) => "run started",
            Self::RunEnded(_) => "run ended",
            Self::RunPaused { .. } => "run paused",
            Self::RunWaiting { .. } => "run waiting",
            Self::RunHeld(_) => "run held",
            Self::ResumeRequested(_) => INSTANCE_RESUME_REQUESTED_EVENT,
            Self::ResumeApplied(_) => "resume applied",
            Self::Stopped => INSTANCE_STOPPED_EVENT,
            Self::StopLifted => INSTANCE_STOP_LIFTED_EVENT,
            Self::ItemWithdrawn { .. } => "item withdrawn",
            Self::ItemRetried { .. } => crate::instance_dead_letters::DEAD_LETTER_RETRY_EVENT,
            Self::ApprovalWaiting { .. } => crate::tool_policy::APPROVAL_WAITING_EVENT,
            Self::ApprovalAnswered { .. } => "approval answered",
            Self::MessageRecorded { .. } => INSTANCE_MESSAGE_EVENT,
            Self::PrincipalsSet(_) => INSTANCE_PRINCIPALS_SET_EVENT,
        }
    }

    /// Decode one of the instance's own journal records from its event type
    /// and JSON data. `key` is the instance the caller resolved the record to;
    /// a payload naming another instance is refused. Returns `None` for any
    /// other event type; run starts and endings are built by the run
    /// projection instead.
    pub fn from_journal(
        key: &InstanceKey,
        event_type: &str,
        data: &[u8],
    ) -> Result<Option<Self>, InstanceError> {
        fn parse<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<T, InstanceError> {
            serde_json::from_slice(data).map_err(|error| InstanceError::Invalid(error.to_string()))
        }
        let event = match event_type {
            INSTANCE_CREATED_EVENT => {
                let created: InstanceCreated = parse(data)?;
                if created.key != *key {
                    return Err(InstanceError::Invalid(
                        "instance.created names a different instance".into(),
                    ));
                }
                Self::Created(created)
            }
            INBOX_ITEM_EVENT => Self::ItemAccepted {
                key: key.clone(),
                item: parse(data)?,
            },
            INSTANCE_STOPPED_EVENT => Self::Stopped,
            INSTANCE_STOP_LIFTED_EVENT => Self::StopLifted,
            INSTANCE_PRINCIPALS_SET_EVENT => Self::PrincipalsSet(parse(data)?),
            _ => return Ok(None),
        };
        Ok(Some(event))
    }
}

/// The key of a follow-up in a timer's schedule payload.
pub const FOLLOWUP_PAYLOAD_KEY: &str = "followup";
/// The channel of an item a follow-up delivers.
pub const FOLLOWUP_CHANNEL: &str = "followup";
/// Run template keys that name one run, not the item: the leader sets them on
/// the run it starts.
const FOLLOWUP_RUN_ONLY_METADATA: &[&str] = &["root_run_id", "session_id"];

/// What a follow-up timer delivers when it fires: an item in its instance's
/// inbox, in a conversation, carrying the run template the next start needs.
///
/// A follow-up is a timer on the instance's inbox, not on the run that asked
/// for it: a fired timer only resumes a paused run, and the instance's next
/// run is the leader's to start.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowupPayload {
    pub conversation_id: String,
    pub content: serde_json::Value,
    /// The dispatch metadata the run that takes the item carries: route,
    /// deployment pin, workspace. Copied from the run that scheduled it.
    #[serde(default)]
    pub run_template: std::collections::BTreeMap<String, String>,
}

impl FollowupPayload {
    /// The follow-up a stored timer's schedule payload carries, if any.
    pub fn from_schedule_payload(schedule_payload: &[u8]) -> Option<Self> {
        let mut payload = serde_json::from_slice::<serde_json::Value>(schedule_payload).ok()?;
        serde_json::from_value(payload.get_mut(FOLLOWUP_PAYLOAD_KEY)?.take()).ok()
    }
}

/// A run of an instance asked for a follow-up. The worker appends it on its
/// own run, under its lease; the runtime turns it, at append, into the
/// follow-up's timer on the run's inbox (see [`followup_timer_record`]).
pub const INSTANCE_FOLLOWUP_REQUESTED_EVENT: &str = "instance.followup_requested";

/// The payload of an `instance.followup_requested` record.
/// Unknown fields are allowed: the SDK sends it inside its event envelope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowupRequest {
    /// Names this follow-up within its run: the tool call's stable key. A
    /// replay of the call asks again with the same key and gets the same
    /// timer.
    pub followup_key: String,
    /// When it is due, in nanoseconds since the Unix epoch.
    pub fire_at_ns: i64,
    pub conversation_id: String,
    pub content: serde_json::Value,
}

/// The longest follow-up key.
pub const MAX_FOLLOWUP_KEY_BYTES: usize = 128;

/// The timer id of a run's follow-up: one per key, so the SDK knows it before
/// the request is appended and a replay finds the same timer.
pub fn followup_timer_id(run_id: &str, followup_key: &str) -> String {
    format!("followup-{run_id}-{followup_key}")
}

/// Item and run metadata marking an event accepted from a call that chose its
/// deployment: a dev session, a key pinned to the deployment, or a caller that
/// said so explicitly. Its run starts on that deployment instead of the
/// environment's current one, and so do its follow-ups.
pub const META_INSTANCE_DEPLOYMENT_PINNED: &str = "instance_deployment_pinned";

/// The value of [`META_INSTANCE_DEPLOYMENT_PINNED`] on a marked event. The
/// gateway writes it and the instance leader reads it through
/// [`is_instance_deployment_pinned`], so the two can't drift apart.
pub const INSTANCE_DEPLOYMENT_PINNED: &str = "true";

/// Whether a [`META_INSTANCE_DEPLOYMENT_PINNED`] value marks the event as
/// naming its deployment.
pub fn is_instance_deployment_pinned(value: Option<&str>) -> bool {
    value == Some(INSTANCE_DEPLOYMENT_PINNED)
}

/// Dispatch metadata a follow-up's run inherits from the run that asked for
/// it. Only these: never the asking run's lease, markers, attempt or trace.
pub(crate) const FOLLOWUP_TEMPLATE_KEYS: &[&str] = &[
    "deployment_id",
    META_INSTANCE_DEPLOYMENT_PINNED,
    "workspace_id",
    "tenant_id",
    "environment_id",
    "project_id",
    "component_type",
    "component_name",
    "dispatch_mode",
    "priority",
    "user_id",
    // A follow-up's run keeps its instance's key kind, so a `resource` run's
    // follow-up names no user either.
    META_INSTANCE_KEY_KIND,
];

/// The dispatch metadata an instance run's timers and crons carry, from the
/// run as projected: only [`FOLLOWUP_TEMPLATE_KEYS`].
pub fn followup_run_template(
    run_metadata: &std::collections::HashMap<String, String>,
) -> std::collections::BTreeMap<String, String> {
    FOLLOWUP_TEMPLATE_KEYS
        .iter()
        .filter_map(|key| {
            run_metadata
                .get(*key)
                .map(|value| (key.to_string(), value.clone()))
        })
        .collect()
}

/// Turn an instance run's `instance.followup_requested` into the follow-up's
/// `timer.scheduled` on the run's inbox. `run_metadata` is the asking run's,
/// as projected: the inbox and the run template come from it, not from the
/// worker, so a run can schedule follow-ups only for its own instance.
pub fn followup_timer_record(
    request: &crate::types::Record,
    run_metadata: &std::collections::HashMap<String, String>,
) -> Result<crate::types::Record, InstanceError> {
    if !crate::instance_placement::is_instance_run_id(&request.run_id) {
        return Err(InstanceError::Invalid(
            "only an agent instance's run can schedule a follow-up".into(),
        ));
    }
    let inbox_run_id = run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .filter(|inbox| crate::instance_placement::parse_inbox_run_id(inbox).is_some())
        .ok_or_else(|| InstanceError::Invalid("the run names no instance inbox".into()))?;
    let followup: FollowupRequest = serde_json::from_slice(&request.data)
        .map_err(|error| InstanceError::Invalid(format!("follow-up request: {error}")))?;
    let key = &followup.followup_key;
    validate_key("followup_key", key)?;
    if followup.fire_at_ns <= 0 {
        return Err(InstanceError::Invalid("fire_at_ns must be positive".into()));
    }
    validate_id("conversation_id", &followup.conversation_id)?;
    let timer_id = followup_timer_id(&request.run_id, key);
    let payload = FollowupPayload {
        conversation_id: followup.conversation_id,
        content: followup.content,
        run_template: FOLLOWUP_TEMPLATE_KEYS
            .iter()
            .filter_map(|key| {
                run_metadata
                    .get(*key)
                    .map(|value| (key.to_string(), value.clone()))
            })
            .collect(),
    };
    let data = serde_json::to_vec(&serde_json::json!({
        "fire_at_ns": followup.fire_at_ns,
        "schedule_payload": { FOLLOWUP_PAYLOAD_KEY: payload },
    }))
    .map_err(|error| InstanceError::Encoding(error.to_string()))?;
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: request.project_id.clone(),
        run_id: inbox_run_id.clone(),
        event_type: "timer.scheduled".to_string(),
        data: data.into(),
        timestamp_ns: request.timestamp_ns,
        step_key: None,
        correlation_id: request.correlation_id.clone(),
        parent_event_id: None,
        metadata: std::collections::HashMap::from([
            ("timer_id".to_string(), timer_id),
            ("timer_key".to_string(), format!("followup:{key}")),
            ("schedule_type".to_string(), "absolute".to_string()),
            (
                crate::journal_contract::META_FOLLOWUP_REQUESTED_BY.to_string(),
                request.run_id.clone(),
            ),
        ]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// Metadata on a keyed timer's `timer.scheduled`: the key that names it within
/// its instance, across runs. A follow-up from the legacy request has none.
pub const META_INSTANCE_TIMER_KEY: &str = "instance_timer_key";
/// The prefix of a keyed timer's `timer_key`, kept apart from the legacy
/// follow-ups' `followup:` so a cancel can tell the two apart.
pub const INSTANCE_TIMER_KEY_PREFIX: &str = "instance:";

/// A hash of the run and the step that set or cancelled a timer: the same
/// step, in any attempt of the run, gets the same one.
fn instance_timer_step_hash(run_id: &str, step_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(run_id.as_bytes());
    hasher.update([0]);
    hasher.update(step_key.as_bytes());
    hasher
        .finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A keyed timer's id: one per setting step. A retry of the step lands on the
/// same id, which the journal's `timer.scheduled` slot absorbs; another step
/// that sets the same key gets a new id, so the slot never absorbs a
/// replacement.
pub fn instance_timer_id(run_id: &str, step_key: &str) -> String {
    format!("timer-{}", instance_timer_step_hash(run_id, step_key))
}

/// The key of a timer set without one: derived from its step, so every step
/// without a key sets its own timer.
pub fn derived_instance_timer_key(run_id: &str, step_key: &str) -> String {
    format!("step-{}", instance_timer_step_hash(run_id, step_key))
}

/// Whether `timer_id` has a keyed timer's form. Only the runtime writes one;
/// a worker's own timer may not take that form.
pub fn is_instance_timer_id(timer_id: &str) -> bool {
    is_step_hash(timer_id.strip_prefix("timer-"))
}

/// Whether `key` is one the runtime derived for a timer set without a key.
/// No follow-up from before timers had keys can have one.
pub fn is_derived_instance_timer_key(key: &str) -> bool {
    is_step_hash(key.strip_prefix("step-"))
}

fn is_step_hash(hash: Option<&str>) -> bool {
    hash.is_some_and(|hash| {
        hash.len() == 32
            && hash
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

/// A cancel's id: one per cancelling step, so a retry is one cancel.
pub fn instance_timer_cancel_id(run_id: &str, step_key: &str) -> String {
    format!("cancel-{}", instance_timer_step_hash(run_id, step_key))
}

/// The shortest delay a timer takes: a shorter one is moved up to it, so a
/// run can't wake its own instance again within seconds.
pub const MIN_INSTANCE_TIMER_DELAY_MS: i64 = 60_000;
/// The longest delay a timer takes, 400 days: long enough for a yearly
/// renewal, and a later one is refused.
pub const MAX_INSTANCE_TIMER_DELAY_MS: i64 = 400 * 24 * 60 * 60 * 1_000;
/// How many timers an instance may have pending, held ones included. A set
/// of a new key past it is refused; replacing a pending timer is not, since
/// the count doesn't change.
pub const MAX_PENDING_INSTANCE_TIMERS: usize = 100;
/// The largest content a timer or a cron carries, as the JSON bytes the SDK
/// sends. It is copied into every event the timer or cron delivers, so a
/// larger payload belongs in the instance's state, passed by reference.
pub const MAX_TIMER_CONTENT_BYTES: usize = 16 * 1024;

/// The timer projection's status for a set the pending limit refused. Like a
/// replaced or cancelled timer, it is off the due index and never fires.
pub const TIMER_STATUS_REFUSED: &str = "refused";

/// What a run asks for when it sets a timer by key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstanceTimerRequest {
    /// `None` derives the key from the step.
    pub key: Option<String>,
    pub delay_ms: i64,
    pub content: serde_json::Value,
    /// The setting step's stable key within the run.
    pub step_key: String,
    pub thread_id: String,
}

/// Turn an instance run's request for a keyed timer into the timer's
/// `timer.scheduled` on the run's own inbox, due `delay_ms` after `now_ns`,
/// the runtime's clock. As for a follow-up, the inbox and the run template
/// come from the run as projected, never from the worker. The record keeps
/// the follow-up's shape, so the poller fires it into the inbox the same way.
pub fn instance_timer_record(
    project_id: &str,
    run_id: &str,
    run_metadata: &std::collections::HashMap<String, String>,
    request: &InstanceTimerRequest,
    now_ns: i64,
) -> Result<crate::types::Record, InstanceError> {
    if !crate::instance_placement::is_instance_run_id(run_id) {
        return Err(InstanceError::Invalid(
            "only an agent instance's run can set a timer on its instance".into(),
        ));
    }
    let inbox_run_id = run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .filter(|inbox| crate::instance_placement::parse_inbox_run_id(inbox).is_some())
        .ok_or_else(|| InstanceError::Invalid("the run names no instance inbox".into()))?;
    validate_id("step_key", &request.step_key)?;
    validate_id("thread_id", &request.thread_id)?;
    let key = match &request.key {
        Some(key) => key.clone(),
        None => derived_instance_timer_key(run_id, &request.step_key),
    };
    validate_key("key", &key)?;
    // The content is copied into the event the timer delivers. A set through
    // `SetInstanceTimer` is refused for its size before it gets here; this
    // holds every other way a timer is set to the same limit.
    let content_bytes = serde_json::to_vec(&request.content)
        .map_err(|error| InstanceError::Encoding(error.to_string()))?
        .len();
    if content_bytes > MAX_TIMER_CONTENT_BYTES {
        return Err(InstanceError::Invalid(format!(
            "timer content is {content_bytes} bytes; the limit is {MAX_TIMER_CONTENT_BYTES}"
        )));
    }
    if request.delay_ms < 0 {
        return Err(InstanceError::Invalid("delay must not be negative".into()));
    }
    if request.delay_ms > MAX_INSTANCE_TIMER_DELAY_MS {
        return Err(InstanceError::TimerTooFar {
            delay_ms: request.delay_ms,
            longest_delay_ms: MAX_INSTANCE_TIMER_DELAY_MS,
        });
    }
    // A shorter delay is moved up, not refused; the record's due time is the
    // moved one, so the set's answer shows it.
    let delay_ms = request.delay_ms.max(MIN_INSTANCE_TIMER_DELAY_MS);
    let fire_at_ns = delay_ms
        .checked_mul(1_000_000)
        .and_then(|delay_ns| now_ns.checked_add(delay_ns))
        .ok_or_else(|| InstanceError::Invalid("delay is too long".into()))?;
    let timer_id = instance_timer_id(run_id, &request.step_key);
    let payload = FollowupPayload {
        conversation_id: request.thread_id.clone(),
        content: request.content.clone(),
        run_template: FOLLOWUP_TEMPLATE_KEYS
            .iter()
            .filter_map(|key| {
                run_metadata
                    .get(*key)
                    .map(|value| (key.to_string(), value.clone()))
            })
            .collect(),
    };
    let data = serde_json::to_vec(&serde_json::json!({
        "fire_at_ns": fire_at_ns,
        "schedule_payload": { FOLLOWUP_PAYLOAD_KEY: payload },
    }))
    .map_err(|error| InstanceError::Encoding(error.to_string()))?;
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.clone(),
        event_type: "timer.scheduled".to_string(),
        data: data.into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: std::collections::HashMap::from([
            ("timer_id".to_string(), timer_id),
            (
                "timer_key".to_string(),
                format!("{INSTANCE_TIMER_KEY_PREFIX}{key}"),
            ),
            ("schedule_type".to_string(), "absolute".to_string()),
            // First writer wins on the timer id, as for a follow-up: a retry
            // works its due time out again, and the first one stands.
            (
                crate::journal_contract::META_FOLLOWUP_REQUESTED_BY.to_string(),
                run_id.to_string(),
            ),
            (META_INSTANCE_TIMER_KEY.to_string(), key),
        ]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// A legacy `instance.followup_requested` read as the keyed timer it asks
/// for, to go through [`instance_timer_record`] while timers by key are on.
/// That holds it to the shortest and longest delay, the content limit and,
/// in the fold, the pending limit, as a set through `ctx.timers.set` is. The
/// follow-up's key is the timer's key, and its delay runs from `now_ns`, the
/// runtime's clock, to the due time the worker asked for. The step key is
/// fixed by the follow-up's key, so a retried request lands on the same
/// timer id, as it did before.
pub fn followup_timer_request(
    request: &crate::types::Record,
    now_ns: i64,
) -> Result<InstanceTimerRequest, InstanceError> {
    let followup: FollowupRequest = serde_json::from_slice(&request.data)
        .map_err(|error| InstanceError::Invalid(format!("follow-up request: {error}")))?;
    validate_key("followup_key", &followup.followup_key)?;
    if followup.fire_at_ns <= 0 {
        return Err(InstanceError::Invalid("fire_at_ns must be positive".into()));
    }
    let delay_ms = followup.fire_at_ns.saturating_sub(now_ns).max(0) / 1_000_000;
    Ok(InstanceTimerRequest {
        step_key: format!(
            "{INSTANCE_FOLLOWUP_REQUESTED_EVENT}:{}",
            followup.followup_key
        ),
        key: Some(followup.followup_key),
        delay_ms,
        content: followup.content,
        thread_id: followup.conversation_id,
    })
}

/// Metadata on an `instance.timer_cancel`: its cancel id, the journal slot
/// that keeps a retried cancel step to one record.
pub const META_INSTANCE_TIMER_CANCEL_ID: &str = "instance_timer_cancel_id";

/// The payload of an `instance.timer_cancel`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceTimerCancel {
    pub cancel_id: String,
    pub key: String,
    pub cancelled_by_run_id: String,
}

/// Turn an instance run's cancel of a key into its `instance.timer_cancel`
/// on the run's own inbox. The projection decides the result as it applies
/// the record, and keeps it under the cancel id, one per cancelling step.
pub fn instance_timer_cancel_record(
    project_id: &str,
    run_id: &str,
    run_metadata: &std::collections::HashMap<String, String>,
    key: &str,
    step_key: &str,
    now_ns: i64,
) -> Result<crate::types::Record, InstanceError> {
    if !crate::instance_placement::is_instance_run_id(run_id) {
        return Err(InstanceError::Invalid(
            "only an agent instance's run can cancel a timer on its instance".into(),
        ));
    }
    let inbox_run_id = run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .filter(|inbox| crate::instance_placement::parse_inbox_run_id(inbox).is_some())
        .ok_or_else(|| InstanceError::Invalid("the run names no instance inbox".into()))?;
    validate_id("step_key", step_key)?;
    validate_key("key", key)?;
    let cancel = InstanceTimerCancel {
        cancel_id: instance_timer_cancel_id(run_id, step_key),
        key: key.to_string(),
        cancelled_by_run_id: run_id.to_string(),
    };
    let metadata = std::collections::HashMap::from([(
        META_INSTANCE_TIMER_CANCEL_ID.to_string(),
        cancel.cancel_id.clone(),
    )]);
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.clone(),
        event_type: INSTANCE_TIMER_CANCEL_EVENT.to_string(),
        data: serde_json::to_vec(&cancel)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// A keyed timer as its `timer.scheduled` committed it: what a retried set
/// answers, read back from the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledInstanceTimer {
    pub timer_id: String,
    pub key: String,
    pub due_at_ns: i64,
    pub set_at_ns: i64,
    pub set_by_run_id: String,
    pub thread_id: String,
    pub content: serde_json::Value,
}

impl ScheduledInstanceTimer {
    /// Read a keyed timer's `timer.scheduled`; `None` for any other record.
    pub fn from_record(record: &crate::types::Record) -> Option<Self> {
        if record.event_type != "timer.scheduled" {
            return None;
        }
        let key = record.metadata.get(META_INSTANCE_TIMER_KEY)?.clone();
        let data: serde_json::Value = serde_json::from_slice(&record.data).ok()?;
        let payload: FollowupPayload = serde_json::from_value(
            data.get("schedule_payload")?
                .get(FOLLOWUP_PAYLOAD_KEY)?
                .clone(),
        )
        .ok()?;
        Some(Self {
            timer_id: record.metadata.get("timer_id")?.clone(),
            key,
            due_at_ns: data.get("fire_at_ns")?.as_i64()?,
            set_at_ns: record.timestamp_ns,
            set_by_run_id: record
                .metadata
                .get(crate::journal_contract::META_FOLLOWUP_REQUESTED_BY)
                .cloned()
                .unwrap_or_default(),
            thread_id: payload.conversation_id,
            content: payload.content,
        })
    }
}

/// Where a keyed timer is, as its instance's key index records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstanceTimerState {
    Pending,
    /// Fired, and its item is waiting for a run.
    Fired,
    /// A run took its item; the key is free again.
    Taken,
    Cancelled,
}

impl InstanceTimerState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Fired => "fired",
            Self::Taken => "taken",
            Self::Cancelled => "cancelled",
        }
    }
}

/// The timer a key names within its instance, kept beside the instance so a
/// set or cancel from any run finds it by key. Written by the instance
/// projection only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceTimerEntry {
    pub timer_id: String,
    pub state: InstanceTimerState,
    pub due_at_ns: i64,
    pub thread_id: String,
    pub set_at_ns: i64,
    pub set_by_run_id: String,
    /// The waiting item, once the timer has fired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    /// The run that took the item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub taken_by_run_id: Option<String>,
}

/// What a cancel found, decided once when its record was applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstanceTimerCancelOutcome {
    CancelledPending,
    CancelledFired,
    AlreadyTaken,
    AlreadyCancelled,
    NotFound,
}

/// A cancel's recorded result: what a retry of the cancelling step answers,
/// even if the key was set again since.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredInstanceTimerCancel {
    pub key: String,
    pub outcome: InstanceTimerCancelOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timer: Option<InstanceTimerEntry>,
}

/// A run of an instance asked to send its user a message. The worker appends
/// it on its own run, under its lease; the runtime turns it, at append, into
/// an [`INSTANCE_MESSAGE_EVENT`] on the run's inbox.
pub const INSTANCE_MESSAGE_REQUESTED_EVENT: &str = "instance.message_requested";
/// A message an instance sent its user, on the instance's inbox. Each becomes
/// a `message` event for the project's subscriptions to deliver.
pub const INSTANCE_MESSAGE_EVENT: &str = "instance.message";
/// Metadata naming an `instance.message`'s message id, its idempotency slot.
pub const META_INSTANCE_MESSAGE_ID: &str = "instance_message_id";

/// How many of one instance's messages may wait to be delivered before a new
/// `send` is refused.
pub const MAX_HELD_MESSAGES: usize = 100;

/// The payload of an `instance.message_requested` record. Unknown fields are
/// allowed: the SDK sends it inside its event envelope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRequest {
    /// Names this message within its run: the sending call's key plus a hash
    /// of what it sends, so a replay sends nothing new and a different
    /// message at the same call is a different message.
    pub message_key: String,
    pub conversation_id: String,
    pub content: serde_json::Value,
}

/// The payload of an `instance.message` record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredMessage {
    pub message_id: String,
    pub conversation_id: String,
    pub content: serde_json::Value,
    pub sender_run_id: String,
    /// Who the message is for. A message recorded before `ctx.send` has none,
    /// and is for its instance's user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<String>,
    /// The thread the runtime put it in. A message recorded before `ctx.send`
    /// has none, and its `conversation_id` is its thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    /// The name the send gave it, shown in the history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The sending step's key within its run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_key: Option<String>,
}

impl StoredMessage {
    /// Who it goes to: the named recipient, or the inbox's own key, which is
    /// a `user` instance's user.
    pub fn recipient_or(&self, inbox_key: &str) -> String {
        self.recipient
            .clone()
            .unwrap_or_else(|| inbox_key.to_string())
    }

    /// Its thread. A message recorded before `thread_id` existed carries
    /// its thread as the conversation.
    pub fn thread(&self) -> String {
        self.thread_id
            .clone()
            .unwrap_or_else(|| self.conversation_id.clone())
    }
}

/// The id of a message a run sends: one per key.
pub fn message_id(run_id: &str, message_key: &str) -> String {
    format!("msg-{run_id}-{message_key}")
}

/// Turn an instance run's `instance.message_requested` into the message on
/// its inbox. As for a follow-up, the inbox and the dispatch metadata the
/// event is matched on come from the run as projected, never from the worker.
pub fn message_record(
    request: &crate::types::Record,
    run_metadata: &std::collections::HashMap<String, String>,
) -> Result<crate::types::Record, InstanceError> {
    if !crate::instance_placement::is_instance_run_id(&request.run_id) {
        return Err(InstanceError::Invalid(
            "only an agent instance's run can send its user a message".into(),
        ));
    }
    let inbox_run_id = run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .filter(|inbox| crate::instance_placement::parse_inbox_run_id(inbox).is_some())
        .ok_or_else(|| InstanceError::Invalid("the run names no instance inbox".into()))?;
    validate_message_inbox(inbox_run_id)?;
    let message: MessageRequest = serde_json::from_slice(&request.data)
        .map_err(|error| InstanceError::Invalid(format!("message request: {error}")))?;
    validate_key("message_key", &message.message_key)?;
    validate_id("conversation_id", &message.conversation_id)?;
    let message_id = message_id(&request.run_id, &message.message_key);
    let stored = StoredMessage {
        message_id: message_id.clone(),
        conversation_id: message.conversation_id,
        content: message.content,
        sender_run_id: request.run_id.clone(),
        recipient: None,
        thread_id: None,
        key: None,
        step_key: None,
    };
    let mut metadata: std::collections::HashMap<String, String> = FOLLOWUP_TEMPLATE_KEYS
        .iter()
        .filter_map(|key| {
            run_metadata
                .get(*key)
                .map(|value| (key.to_string(), value.clone()))
        })
        .collect();
    metadata.insert(META_INSTANCE_MESSAGE_ID.to_string(), message_id);
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: request.project_id.clone(),
        run_id: inbox_run_id.clone(),
        event_type: INSTANCE_MESSAGE_EVENT.to_string(),
        data: serde_json::to_vec(&stored)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns: request.timestamp_ns,
        step_key: None,
        correlation_id: request.correlation_id.clone(),
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// Whether messages can be sent from the instance with this inbox run id.
///
/// A message's delivery is runtime work keyed by its inbox run id, which may
/// hold at most [`MAX_WORK_IDENTITY_BYTES`](crate::runtime_work::MAX_WORK_IDENTITY_BYTES).
/// The inbox id grows with the instance's project, environment, agent and
/// key, so a long key (about 150 bytes, with UUID project and environment
/// ids) passes that bound. A message recorded from such an inbox can never be
/// projected, and its partition's processor would retry it forever, so the
/// send is refused before anything is written.
pub fn validate_message_inbox(inbox_run_id: &str) -> Result<(), InstanceError> {
    let max = crate::runtime_work::MAX_WORK_IDENTITY_BYTES;
    if inbox_run_id.len() > max {
        return Err(InstanceError::Invalid(format!(
            "this instance can't send messages: its inbox id is {} bytes, more than the {max} a \
             message's delivery can carry; use a shorter instance key",
            inbox_run_id.len()
        )));
    }
    Ok(())
}

/// A key a call names its follow-up or message by: 1 to 128 bytes of letters,
/// digits and `-_.:#`, so ids built from it stay unambiguous.
pub fn validate_key(name: &str, key: &str) -> Result<(), InstanceError> {
    if key.is_empty()
        || key.len() > MAX_FOLLOWUP_KEY_BYTES
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:#".contains(&byte))
    {
        return Err(InstanceError::Invalid(format!(
            "{name} must be 1 to {MAX_FOLLOWUP_KEY_BYTES} bytes of letters, digits and -_.:#"
        )));
    }
    Ok(())
}

/// The source of the item a follow-up delivers. One timer id per occurrence,
/// so one item per firing, however often the leader retries it.
pub fn followup_source_id(timer_id: &str) -> String {
    format!("followup:{timer_id}")
}

/// The `inbox.item` a follow-up appends when it fires, in the same append as
/// its `timer.fired`, on the instance's inbox.
pub fn followup_item_record(
    project_id: &str,
    inbox_run_id: &str,
    timer_id: &str,
    payload: &FollowupPayload,
    timestamp_ns: i64,
) -> Result<crate::types::Record, InstanceError> {
    let identity = crate::instance_placement::parse_inbox_run_id(inbox_run_id)
        .ok_or_else(|| InstanceError::Invalid("a follow-up's timer is not on an inbox".into()))?;
    let source_id = followup_source_id(timer_id);
    let item = InboxItem {
        item_id: crate::instance_placement::inbox_item_id(inbox_run_id, &source_id),
        source_id: source_id.clone(),
        inbox_key: identity.inbox_key().to_string(),
        generation: identity.generation(),
        conversation_id: payload.conversation_id.clone(),
        channel: FOLLOWUP_CHANNEL.to_string(),
        // The instance asked for it, so it exists; one deleted since then
        // must not be brought back by its own timer.
        create_if_absent: false,
    };
    item.validate()?;
    let mut data =
        serde_json::to_value(&item).map_err(|error| InstanceError::Encoding(error.to_string()))?;
    data["content"] = payload.content.clone();
    let mut metadata: std::collections::HashMap<String, String> = payload
        .run_template
        .iter()
        .filter(|(key, _)| !FOLLOWUP_RUN_ONLY_METADATA.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    metadata.insert(
        crate::journal_contract::META_INBOX_SOURCE_ID.to_string(),
        source_id,
    );
    metadata.insert("project_id".to_string(), project_id.to_string());
    metadata.insert("inbox_channel".to_string(), FOLLOWUP_CHANNEL.to_string());
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: INBOX_ITEM_EVENT.to_string(),
        data: serde_json::to_vec(&data)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// Non-empty, at most [`MAX_INSTANCE_ID_BYTES`], and without a NUL byte.
pub fn validate_id(name: &str, value: &str) -> Result<(), InstanceError> {
    if value.is_empty() || value.len() > MAX_INSTANCE_ID_BYTES || value.contains('\0') {
        return Err(InstanceError::Invalid(format!(
            "{name} must be 1 to {MAX_INSTANCE_ID_BYTES} bytes with no NUL byte"
        )));
    }
    Ok(())
}

/// A UUID in lowercase hyphenated form, such as
/// `0190a8f2-7c1e-7b3a-9f00-2c4d5e6f7a8b`. Fixing the id's size is what keeps
/// a full inbox under the record's size limit, and fixing its case means the
/// same item can't wait twice under two spellings.
pub fn validate_item_id(value: &str) -> Result<(), InstanceError> {
    let bytes = value.as_bytes();
    let well_formed = bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_digit() || (b'a'..=b'f').contains(byte),
        });
    if !well_formed {
        return Err(InstanceError::Invalid(format!(
            "item id {value:?} is not a lowercase hyphenated UUID"
        )));
    }
    Ok(())
}

/// Generations count from 1.
pub fn validate_generation(generation: u64) -> Result<(), InstanceError> {
    if generation == 0 {
        return Err(InstanceError::Invalid("generation starts at 1".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The legacy `instance.message_requested` path is refused the same way
    // as SendInstanceMessage when the inbox id is past the work bound.
    #[test]
    fn a_message_request_from_an_inbox_past_the_work_bound_is_refused() {
        use crate::instance_placement::{inbox_run_id, instance_run_id, InstanceIdentity};
        let request_on = |key: &str| {
            let identity = InstanceIdentity::new("project", "env-1", "support", key, 1).unwrap();
            let inbox = inbox_run_id(&identity, 0, 1).unwrap();
            let request = crate::types::Record {
                project_id: "project".into(),
                run_id: instance_run_id(&identity, 0, 0, 1).unwrap(),
                event_type: INSTANCE_MESSAGE_REQUESTED_EVENT.into(),
                data: serde_json::to_vec(&serde_json::json!({
                    "message_key": "send-1.ab12",
                    "conversation_id": "pr-42",
                    "content": {"text": "hi"},
                }))
                .unwrap()
                .into(),
                ..crate::types::Record::from_proto(Default::default())
            };
            let metadata = std::collections::HashMap::from([(
                META_INSTANCE_INBOX_RUN_ID.to_string(),
                inbox.clone(),
            )]);
            (inbox, message_record(&request, &metadata))
        };
        let base = request_on("k").0.len() - 1;
        let (inbox, at_bound) = request_on(&"k".repeat(256 - base));
        assert_eq!(inbox.len(), 256);
        assert!(at_bound.is_ok());
        let (inbox, past) = request_on(&"k".repeat(257 - base));
        assert_eq!(inbox.len(), 257);
        assert!(
            matches!(past, Err(InstanceError::Invalid(reason)) if reason.contains("shorter instance key"))
        );
    }

    fn key() -> InstanceKey {
        InstanceKey {
            project_id: "project-1".into(),
            environment_id: "production".into(),
            agent_name: "support".into(),
            inbox_key: "user-alex".into(),
        }
    }

    fn item() -> InboxItem {
        InboxItem {
            item_id: "0190a8f2-7c1e-7b3a-9f00-2c4d5e6f7a8b".into(),
            source_id: "evt-1".into(),
            inbox_key: "user-alex".into(),
            generation: 1,
            conversation_id: "default".into(),
            channel: "api".into(),
            create_if_absent: true,
        }
    }

    #[test]
    fn record_round_trips() {
        let mut record = InstanceRecord::new(key(), 1);
        record.active_run_id = Some("run-0".into());
        record.waiting_item_ids = vec![item().item_id];
        record.next_run_sequence = 1;
        record.rejected_decisions = 2;
        let bytes = record.encode().unwrap();
        assert_eq!(InstanceRecord::decode(&bytes).unwrap(), record);
    }

    #[test]
    fn decode_refuses_unknown_fields() {
        let mut value = serde_json::to_value(InstanceRecord::new(key(), 1)).unwrap();
        value["later_field"] = serde_json::json!(1);
        let bytes = serde_json::to_vec(&value).unwrap();
        assert!(matches!(
            InstanceRecord::decode(&bytes),
            Err(InstanceError::Encoding(_))
        ));
    }

    #[test]
    fn encode_refuses_a_record_over_the_limit() {
        let mut record = InstanceRecord::new(key(), 1);
        record.waiting_item_ids = vec!["x".repeat(MAX_INSTANCE_RECORD_BYTES)];
        assert!(matches!(
            record.encode(),
            Err(InstanceError::RecordTooLarge { limit, actual })
                if limit == MAX_INSTANCE_RECORD_BYTES && actual > limit
        ));
    }

    #[test]
    fn status_follows_stop_then_active_run() {
        let mut record = InstanceRecord::new(key(), 1);
        assert_eq!(record.status(), InstanceStatus::Idle);
        record.active_run_id = Some("run-0".into());
        assert_eq!(record.status(), InstanceStatus::Running);
        record.stopped = true;
        assert_eq!(record.status(), InstanceStatus::Stopped);
    }

    #[test]
    fn key_validation_refuses_empty_long_and_nul_parts() {
        assert!(key().validate().is_ok());
        for bad in [
            String::new(),
            "a".repeat(MAX_INSTANCE_ID_BYTES + 1),
            "a\0b".into(),
        ] {
            let mut k = key();
            k.inbox_key = bad;
            assert!(matches!(k.validate(), Err(InstanceError::Invalid(_))));
        }
    }

    #[test]
    fn item_ids_must_be_lowercase_hyphenated_uuids() {
        assert!(validate_item_id("0190a8f2-7c1e-7b3a-9f00-2c4d5e6f7a8b").is_ok());
        for bad in [
            "",
            "item-1",
            "0190A8F2-7C1E-7B3A-9F00-2C4D5E6F7A8B",
            "0190a8f27c1e7b3a9f002c4d5e6f7a8b",
            "{0190a8f2-7c1e-7b3a-9f00-2c4d5e6f7a8b}",
            "0190a8f2-7c1e-7b3a-9f00-2c4d5e6f7a8g",
            "0190a8f2-7c1e-7b3a-9f00-2c4d5e6f7a8b0",
        ] {
            assert!(
                matches!(validate_item_id(bad), Err(InstanceError::Invalid(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn item_validation_covers_every_field() {
        assert!(item().validate().is_ok());
        let cases: [fn(&mut InboxItem); 6] = [
            |item| item.item_id = "item-1".into(),
            |item| item.source_id = String::new(),
            |item| item.inbox_key = "a\0b".into(),
            |item| item.conversation_id = String::new(),
            |item| item.channel = "c".repeat(MAX_INSTANCE_ID_BYTES + 1),
            |item| item.generation = 0,
        ];
        for break_it in cases {
            let mut bad = item();
            break_it(&mut bad);
            assert!(matches!(bad.validate(), Err(InstanceError::Invalid(_))));
        }
    }

    #[test]
    fn journal_records_decode_by_event_type() {
        let created = serde_json::to_vec(&InstanceCreated {
            key: key(),
            generation: 1,
            principals: Vec::new(),
        })
        .unwrap();
        assert_eq!(
            InstanceEvent::from_journal(&key(), INSTANCE_CREATED_EVENT, &created).unwrap(),
            Some(InstanceEvent::Created(InstanceCreated {
                key: key(),
                generation: 1,
                principals: Vec::new(),
            }))
        );
        let item_data = serde_json::to_vec(&item()).unwrap();
        assert_eq!(
            InstanceEvent::from_journal(&key(), INBOX_ITEM_EVENT, &item_data).unwrap(),
            Some(InstanceEvent::ItemAccepted {
                key: key(),
                item: item()
            })
        );
        assert_eq!(
            InstanceEvent::from_journal(&key(), INSTANCE_STOPPED_EVENT, b"{}").unwrap(),
            Some(InstanceEvent::Stopped)
        );
        assert_eq!(
            InstanceEvent::from_journal(&key(), INSTANCE_STOP_LIFTED_EVENT, b"").unwrap(),
            Some(InstanceEvent::StopLifted)
        );
        assert_eq!(
            InstanceEvent::from_journal(&key(), "run.queued", b"{}").unwrap(),
            None
        );
        assert!(matches!(
            InstanceEvent::from_journal(&key(), INBOX_ITEM_EVENT, br#"{"item_id":"x"}"#),
            Err(InstanceError::Invalid(_))
        ));
        let mut other = key();
        other.agent_name = "billing".into();
        assert!(matches!(
            InstanceEvent::from_journal(&other, INSTANCE_CREATED_EVENT, &created),
            Err(InstanceError::Invalid(_))
        ));
    }

    fn principal(user_id: &str, role: &str) -> Principal {
        Principal {
            user_id: user_id.into(),
            role: role.into(),
        }
    }

    // INST-61: each principal is a user id by the key rules, with a role of 1
    // to 64 bytes and no control characters.
    #[test]
    fn a_principal_follows_the_key_rules_and_the_role_limit() {
        assert!(validate_principals(&[principal("u_dana", "maintainer")]).is_ok());
        assert!(validate_principals(&[principal(&"u".repeat(256), &"r".repeat(64))]).is_ok());
        assert!(validate_principals(&[]).is_ok());
        for bad in [
            principal("", "maintainer"),
            principal(&"u".repeat(257), "maintainer"),
            principal("u_\ndana", "maintainer"),
            principal("u_dana", ""),
            principal("u_dana", &"r".repeat(65)),
            principal("u_dana", "main\ttainer"),
        ] {
            assert!(
                matches!(
                    validate_principals(std::slice::from_ref(&bad)),
                    Err(InstanceError::Invalid(_))
                ),
                "{bad:?} should be refused"
            );
        }
    }

    // INST-61: a list longer than the principals per instance limit is
    // refused, and so is one naming a person twice.
    #[test]
    fn a_list_over_the_limit_or_naming_a_person_twice_is_refused() {
        let full: Vec<_> = (0..MAX_PRINCIPALS)
            .map(|index| principal(&format!("u_{index}"), "member"))
            .collect();
        assert!(validate_principals(&full).is_ok());
        let mut over = full;
        over.push(principal("u_one_more", "member"));
        assert!(matches!(
            validate_principals(&over),
            Err(InstanceError::Invalid(_))
        ));
        assert!(matches!(
            validate_principals(&[principal("u_dana", "a"), principal("u_dana", "b")]),
            Err(InstanceError::Invalid(_))
        ));
    }

    // INST-65: a creation written before principals existed reads as none.
    #[test]
    fn an_old_created_record_reads_as_no_principals() {
        let old = serde_json::to_vec(&serde_json::json!({"key": key(), "generation": 1})).unwrap();
        assert_eq!(
            InstanceEvent::from_journal(&key(), INSTANCE_CREATED_EVENT, &old).unwrap(),
            Some(InstanceEvent::Created(InstanceCreated {
                key: key(),
                generation: 1,
                principals: Vec::new(),
            }))
        );
        // And a creation without principals writes no field an older build
        // doesn't know.
        let written = serde_json::to_value(InstanceCreated {
            key: key(),
            generation: 1,
            principals: Vec::new(),
        })
        .unwrap();
        assert!(written.get("principals").is_none());
    }

    #[test]
    fn a_principals_change_decodes_by_event_type() {
        let data = serde_json::to_vec(&PrincipalsSet {
            principals: vec![principal("u_dana", "maintainer")],
        })
        .unwrap();
        assert_eq!(
            InstanceEvent::from_journal(&key(), INSTANCE_PRINCIPALS_SET_EVENT, &data).unwrap(),
            Some(InstanceEvent::PrincipalsSet(PrincipalsSet {
                principals: vec![principal("u_dana", "maintainer")],
            }))
        );
        assert!(matches!(
            InstanceEvent::from_journal(&key(), INSTANCE_PRINCIPALS_SET_EVENT, b"{}"),
            Err(InstanceError::Invalid(_))
        ));
    }
}

#[cfg(test)]
mod defer_tests {
    use super::*;
    use crate::instance_placement::{instance_run_id, InstanceIdentity};

    fn resumed(run_id: &str) -> crate::types::Record {
        crate::types::Record {
            offset: crate::types::Offset(42),
            project_id: "p".into(),
            run_id: run_id.into(),
            event_type: "run.resumed".into(),
            data: bytes::Bytes::from_static(br#"{"x":1}"#),
            timestamp_ns: 0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: std::collections::HashMap::from([("k".to_string(), "v".to_string())]),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        }
    }

    #[test]
    fn a_followup_delivers_one_item_the_journal_accepts_to_its_inbox() {
        use crate::instance_placement::{inbox_run_id, parse_inbox_run_id};
        let identity = InstanceIdentity::new("project-1", "env-1", "support", "u_1", 1).unwrap();
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let payload = FollowupPayload {
            conversation_id: "pr-42".into(),
            content: serde_json::json!({"message": "check the PR again"}),
            run_template: [
                ("deployment_id".to_string(), "dep-1".to_string()),
                ("root_run_id".to_string(), "a-previous-run".to_string()),
            ]
            .into_iter()
            .collect(),
        };
        let schedule =
            serde_json::to_vec(&serde_json::json!({ FOLLOWUP_PAYLOAD_KEY: payload })).unwrap();
        assert_eq!(
            FollowupPayload::from_schedule_payload(&schedule),
            Some(payload.clone())
        );
        assert_eq!(FollowupPayload::from_schedule_payload(b"{}"), None);

        let record = followup_item_record("project-1", &inbox, "tmr-1", &payload, 7).unwrap();
        crate::journal_contract::validate_append_records(std::slice::from_ref(&record)).unwrap();
        let item: InboxItem = serde_json::from_slice(&record.data).unwrap();
        assert_eq!(item.source_id, "followup:tmr-1");
        assert_eq!(item.channel, FOLLOWUP_CHANNEL);
        assert_eq!(item.conversation_id, "pr-42");
        assert!(!item.create_if_absent);
        assert_eq!(
            parse_inbox_run_id(&record.run_id).unwrap().inbox_key(),
            "u_1"
        );
        assert_eq!(record.metadata["deployment_id"], "dep-1");
        assert!(
            !record.metadata.contains_key("root_run_id"),
            "the leader names the run"
        );
        // The same timer always delivers the same item.
        let again = followup_item_record("project-1", &inbox, "tmr-1", &payload, 9).unwrap();
        assert_eq!(again.data, record.data);
        assert!(followup_item_record("project-1", "not-an-inbox", "tmr-1", &payload, 7).is_err());
    }

    /// The `timer.scheduled` a run's set of `delay_ms` becomes at `now_ns`.
    fn timer_set(delay_ms: i64, now_ns: i64) -> Result<crate::types::Record, InstanceError> {
        use crate::instance_placement::{inbox_run_id, instance_run_id};
        let identity = InstanceIdentity::new("project-1", "env-1", "support", "u_1", 1).unwrap();
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let run = instance_run_id(&identity, 0, 0, 1).unwrap();
        let run_metadata =
            std::collections::HashMap::from([(META_INSTANCE_INBOX_RUN_ID.to_string(), inbox)]);
        instance_timer_record(
            "project-1",
            &run,
            &run_metadata,
            &InstanceTimerRequest {
                key: Some("pr-42".into()),
                delay_ms,
                content: serde_json::json!({"message": "check again"}),
                step_key: "s:0".into(),
                thread_id: "pr-42".into(),
            },
            now_ns,
        )
    }

    fn due_at(record: &crate::types::Record) -> i64 {
        ScheduledInstanceTimer::from_record(record)
            .unwrap()
            .due_at_ns
    }

    // TMR-52: a delay under the shortest delay is moved up to it, and the
    // record's due time, which the set answers, is the moved one.
    #[test]
    fn a_delay_under_a_minute_is_moved_up_to_it() {
        let now = 1_000_000_000;
        for delay_ms in [0, 1, 5_000, 59_999] {
            assert_eq!(
                due_at(&timer_set(delay_ms, now).unwrap()),
                now + 60_000_000_000
            );
        }
        assert_eq!(
            due_at(&timer_set(60_001, now).unwrap()),
            now + 60_001_000_000
        );
    }

    // TMR-52: a negative delay is still refused, not moved up.
    #[test]
    fn a_negative_delay_is_still_refused() {
        assert!(matches!(timer_set(-1, 0), Err(InstanceError::Invalid(_))));
    }

    // TMR-58: past the longest delay is refused; exactly 400 days is set.
    #[test]
    fn a_delay_past_400_days_is_refused() {
        let day_ms = 24 * 60 * 60 * 1_000;
        let now = 1_000_000_000;
        assert_eq!(
            due_at(&timer_set(400 * day_ms, now).unwrap()),
            now + 400 * day_ms * 1_000_000
        );
        assert_eq!(
            timer_set(400 * day_ms + 1, now).unwrap_err(),
            InstanceError::TimerTooFar {
                delay_ms: 400 * day_ms + 1,
                longest_delay_ms: MAX_INSTANCE_TIMER_DELAY_MS,
            }
        );
        assert!(matches!(
            timer_set(i64::MAX, now),
            Err(InstanceError::TimerTooFar { .. })
        ));
    }

    #[test]
    fn a_runs_followup_request_becomes_a_timer_on_its_own_inbox() {
        use crate::instance_placement::{inbox_run_id, instance_run_id};
        let identity = InstanceIdentity::new("project-1", "env-1", "support", "u_1", 1).unwrap();
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let run = instance_run_id(&identity, 0, 0, 1).unwrap();
        let mut request = resumed(&run);
        request.event_type = INSTANCE_FOLLOWUP_REQUESTED_EVENT.into();
        request.data = serde_json::to_vec(&serde_json::json!({
            "followup_key": "call-7",
            "fire_at_ns": 5_000_000_000_i64,
            "conversation_id": "pr-42",
            "content": {"message": "check again"},
        }))
        .unwrap()
        .into();
        // The worker's own fields never reach the timer; the run's do.
        request
            .metadata
            .insert("deployment_id".into(), "forged".into());
        let run_metadata = std::collections::HashMap::from([
            (META_INSTANCE_INBOX_RUN_ID.to_string(), inbox.clone()),
            ("deployment_id".to_string(), "dep-1".to_string()),
            ("lease_id".to_string(), "lease-9".to_string()),
            (META_INSTANCE_DECISION.to_string(), "start".to_string()),
            (META_INSTANCE_KEY_KIND.to_string(), "resource".to_string()),
        ]);
        let timer = followup_timer_record(&request, &run_metadata).unwrap();
        assert_eq!(timer.run_id, inbox);
        assert_eq!(timer.event_type, "timer.scheduled");
        assert_eq!(
            timer.metadata["timer_id"],
            followup_timer_id(&run, "call-7")
        );
        crate::journal_contract::validate_append_records(std::slice::from_ref(&timer)).unwrap();
        let data: serde_json::Value = serde_json::from_slice(&timer.data).unwrap();
        let payload = FollowupPayload::from_schedule_payload(
            &serde_json::to_vec(&data["schedule_payload"]).unwrap(),
        )
        .unwrap();
        assert_eq!(payload.conversation_id, "pr-42");
        assert_eq!(
            payload
                .run_template
                .get("deployment_id")
                .map(String::as_str),
            Some("dep-1")
        );
        assert!(!payload.run_template.contains_key("lease_id"));
        assert!(!payload.run_template.contains_key(META_INSTANCE_DECISION));
        assert_eq!(
            payload
                .run_template
                .get(META_INSTANCE_KEY_KIND)
                .map(String::as_str),
            Some("resource"),
            "the follow-up keeps its instance's key kind"
        );

        // A plain run, a run without an inbox, or a bad key are refused.
        let mut plain = request.clone();
        plain.run_id = "0190d4a8-0000-7000-8000-000000000001".into();
        assert!(followup_timer_record(&plain, &run_metadata).is_err());
        assert!(followup_timer_record(&request, &std::collections::HashMap::new()).is_err());
        let mut bad_key = request.clone();
        bad_key.data = serde_json::to_vec(&serde_json::json!({
            "followup_key": "a/b", "fire_at_ns": 1, "conversation_id": "c", "content": null,
        }))
        .unwrap()
        .into();
        assert!(followup_timer_record(&bad_key, &run_metadata).is_err());
    }

    #[test]
    fn only_a_paths_resume_of_an_instance_run_is_deferred() {
        let identity = InstanceIdentity::new("p", "e", "a", "u", 1).unwrap();
        let instance_run = instance_run_id(&identity, 0, 0, 1).unwrap();

        let mut record = resumed(&instance_run);
        assert!(defer_instance_resume(&mut record));
        assert_eq!(record.event_type, INSTANCE_RESUME_REQUESTED_EVENT);

        let mut plain = resumed("0190d4a8-0000-7000-8000-000000000001");
        assert!(!defer_instance_resume(&mut plain));
        assert_eq!(plain.event_type, "run.resumed");

        // A timer's resume clones the run's metadata, and with it the
        // marker of the run's last decision: it is still a path's resume.
        for inherited in [INSTANCE_DECISION_START, INSTANCE_DECISION_RESUME] {
            let mut timer = resumed(&instance_run);
            timer
                .metadata
                .insert(META_INSTANCE_DECISION.into(), inherited.into());
            timer
                .metadata
                .insert(META_INSTANCE_SEQUENCE.into(), "0".into());
            assert!(defer_instance_resume(&mut timer));
            assert_eq!(timer.event_type, INSTANCE_RESUME_REQUESTED_EVENT);
            assert!(!timer.metadata.contains_key(META_INSTANCE_DECISION));
            assert!(!timer.metadata.contains_key(META_INSTANCE_SEQUENCE));
        }
    }

    // A retried cancel step must not write a second cancel while the
    // instance's partition is behind: the journal keeps one per cancel id.
    #[test]
    fn a_retried_cancel_takes_the_same_journal_slot() {
        use crate::journal_contract::{record_idempotency_key, validate_idempotent_duplicate};
        let identity = InstanceIdentity::new("p", "e", "a", "u", 1).unwrap();
        let run = instance_run_id(&identity, 0, 0, 1).unwrap();
        let metadata = std::collections::HashMap::from([(
            META_INSTANCE_INBOX_RUN_ID.to_string(),
            crate::instance_placement::inbox_run_id(&identity, 0, 1).unwrap(),
        )]);
        let cancel = |step: &str, now_ns: i64| {
            instance_timer_cancel_record("p", &run, &metadata, "pr-42", step, now_ns).unwrap()
        };
        let first = cancel("c:0", 1);
        let slot = record_idempotency_key(&first);
        assert!(slot.is_some());
        assert_eq!(record_idempotency_key(&cancel("c:0", 2)), slot);
        assert_ne!(record_idempotency_key(&cancel("c:1", 1)), slot);
        // The first writer wins: a retry differs only in its time.
        validate_idempotent_duplicate(&first, &cancel("c:0", 2)).unwrap();
    }

    #[test]
    fn a_stored_request_keeps_the_resume_exactly() {
        let identity = InstanceIdentity::new("p", "e", "a", "u", 1).unwrap();
        let record = resumed(&instance_run_id(&identity, 0, 0, 1).unwrap());
        let stored = StoredResumeRequest::from_record(&record);
        assert_eq!(stored.request_offset, 42);
        assert_eq!(stored.data().unwrap(), record.data.to_vec());
        assert_eq!(stored.metadata.get("k").map(String::as_str), Some("v"));
    }
}

#[cfg(test)]
mod deployment_pin_tests {
    use super::*;
    use crate::instance_placement::{inbox_run_id, instance_run_id, InstanceIdentity};

    /// A run started from an event that named its deployment, as a dev
    /// session's are, schedules a follow-up: the follow-up's item keeps the
    /// mark, so its run keeps that deployment too.
    #[test]
    fn a_followup_of_a_run_that_named_its_deployment_keeps_the_mark() {
        let identity = InstanceIdentity::new("project-1", "env-1", "support", "u_1", 1).unwrap();
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let run = instance_run_id(&identity, 0, 0, 1).unwrap();
        let request = crate::types::Record {
            offset: crate::types::Offset(42),
            project_id: "project-1".into(),
            run_id: run,
            event_type: INSTANCE_FOLLOWUP_REQUESTED_EVENT.into(),
            data: serde_json::to_vec(&serde_json::json!({
                "followup_key": "call-7",
                "fire_at_ns": 5_000_000_000_i64,
                "conversation_id": "pr-42",
                "content": {"message": "check again"},
            }))
            .unwrap()
            .into(),
            timestamp_ns: 0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: std::collections::HashMap::new(),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        };
        let run_metadata = std::collections::HashMap::from([
            (META_INSTANCE_INBOX_RUN_ID.to_string(), inbox.clone()),
            ("deployment_id".to_string(), "dev-session-dep".to_string()),
            (
                META_INSTANCE_DEPLOYMENT_PINNED.to_string(),
                "true".to_string(),
            ),
        ]);
        let timer = followup_timer_record(&request, &run_metadata).unwrap();
        let data: serde_json::Value = serde_json::from_slice(&timer.data).unwrap();
        let payload = FollowupPayload::from_schedule_payload(
            &serde_json::to_vec(&data["schedule_payload"]).unwrap(),
        )
        .unwrap();
        let item = followup_item_record("project-1", &inbox, "tmr-1", &payload, 7).unwrap();
        assert_eq!(item.metadata["deployment_id"], "dev-session-dep");
        assert_eq!(item.metadata[META_INSTANCE_DEPLOYMENT_PINNED], "true");
    }
}
