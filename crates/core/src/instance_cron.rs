//! Crons on an agent instance: the records that set and cancel one, the
//! occurrence timers that fire it, and the item each occurrence delivers.
//!
//! A cron is a chain of occurrence timers. Its instance's projection keeps one
//! pending timer, for the next occurrence, and the leader's poller fires it
//! together with working out the occurrence after it. Only writers compute an
//! occurrence (the service at set, the poller at fire), never the fold: zone
//! rules are compiled into the binary, and two replicas on different releases
//! could otherwise disagree. Each instant is fixed once in the journal.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use crate::cron::CronSchedule;
use crate::instance::{InboxItem, InstanceError, INBOX_ITEM_EVENT, META_INSTANCE_INBOX_RUN_ID};
use crate::types::{Offset, Record};

/// Sets a cron on an instance's inbox, or replaces the one with its key.
pub const CRON_SET_EVENT: &str = "cron.set";
/// Cancels a cron on an instance's inbox.
pub const CRON_CANCEL_EVENT: &str = "cron.cancel";
/// Marks an occurrence held on a full inbox, so whichever leader fires it
/// later knows it was held, not missed. Its `timer_id` metadata names the
/// occurrence, and is its journal slot.
pub const CRON_HELD_EVENT: &str = "cron.held";
/// How late past its instant an occurrence may fire and still count as on
/// time. One fired later was missed, with every later occurrence up to then,
/// and its cron's missed-fire setting decides what it delivers.
pub const MISSED_FIRE_GRACE_NS: i64 = 60_000_000_000;
/// Metadata naming a `cron.set`'s set id, its journal slot.
pub const META_CRON_SET_ID: &str = "cron_set_id";
/// Metadata naming a `cron.cancel`'s cancel id, its journal slot.
pub const META_CRON_CANCEL_ID: &str = "cron_cancel_id";
/// The channel of an item a cron delivers.
pub const CRON_CHANNEL: &str = "cron";
/// The key of an occurrence in its timer's schedule payload, and of the cron
/// fields on its `timer.fired` and its item.
pub const CRON_PAYLOAD_KEY: &str = "cron";
/// The prefix of an occurrence timer's `timer_key`.
pub const CRON_TIMER_KEY_PREFIX: &str = "cron:";
/// The prefix of an occurrence item's source id.
pub const CRON_SOURCE_PREFIX: &str = "cron:";
/// The sender of every item a cron delivers: the instance itself.
pub const CRON_SENDER: &str = "instance";

/// Run template keys a cron's item drops, beyond what a follow-up's drops: a
/// cron belongs to its instance, not to the deployment that set it, so its
/// item is never pinned, and the leader starts each occurrence's run on the
/// deployment the instance's rules pick. The setting run's `deployment_id`
/// stays only as the fallback a runtime without a control plane starts on.
const CRON_UNPINNED_KEYS: &[&str] = &[
    crate::instance::META_INSTANCE_DEPLOYMENT_PINNED,
    "root_run_id",
    "session_id",
];

/// What a cron does with occurrences it missed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissedFire {
    /// One event stands for every missed occurrence.
    #[default]
    FireOnce,
    /// No event; the skipped stretch is recorded.
    Skip,
}

impl MissedFire {
    pub fn parse(value: &str) -> Result<Self, InstanceError> {
        match value {
            "" | "fire_once" => Ok(Self::FireOnce),
            "skip" => Ok(Self::Skip),
            other => Err(InstanceError::Invalid(format!(
                "missed must be fire_once or skip, not {other:?}"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::FireOnce => "fire_once",
            Self::Skip => "skip",
        }
    }
}

/// What a cron is: when it fires and what each occurrence delivers. Two sets
/// with equal definitions are the same cron, and the second changes nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronDefinition {
    pub cron: String,
    pub timezone: String,
    pub content: serde_json::Value,
    /// The thread every occurrence joins; `None` starts one per occurrence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub missed: MissedFire,
}

impl CronDefinition {
    /// The definition's schedule, or why it can't have one.
    pub fn schedule(&self) -> Result<CronSchedule, InstanceError> {
        CronSchedule::new(&self.cron, &self.timezone).map_err(InstanceError::Invalid)
    }
}

/// The payload of a `cron.set`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronSet {
    pub set_id: String,
    pub key: String,
    pub definition: CronDefinition,
    /// The first occurrence after the set, by the writer's clock. `None` for
    /// an expression that never matches: the cron is set and never fires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_occurrence_ns: Option<i64>,
    /// The run that set it; `None` when the API did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set_by_run_id: Option<String>,
    /// The dispatch metadata each occurrence's run carries.
    #[serde(default)]
    pub run_template: BTreeMap<String, String>,
    /// Its events may create the instance. The API can set a cron on a key
    /// with no instance yet, and its first event creates it, as an API event
    /// does; a run's cron is on an instance that exists.
    #[serde(default, skip_serializing_if = "is_false")]
    pub create_instance: bool,
}

/// The payload of a `cron.cancel`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronCancel {
    pub cancel_id: String,
    pub key: String,
    /// The run that cancelled it; `None` when the API did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_by_run_id: Option<String>,
}

/// One occurrence of one version of a cron: its timer's schedule payload. It
/// copies the definition, so the poller fires from the timer row alone and an
/// event keeps the version it fired from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronOccurrence {
    pub key: String,
    pub version: u64,
    pub definition: CronDefinition,
    #[serde(default)]
    pub run_template: BTreeMap<String, String>,
    pub instant_ns: i64,
    /// Held on a full inbox: once it has room, the occurrence fires as one
    /// event for itself and every occurrence since, whatever the cron's
    /// missed-fire setting.
    #[serde(default, skip_serializing_if = "is_false")]
    pub held: bool,
    /// The last occurrence an earlier version already delivered or skipped,
    /// when it isn't before this one. A replacement set by a clock behind the
    /// leader's can start at an occurrence the old version fired; the fire
    /// delivers only what lies past this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_ns: Option<i64>,
    /// Its event may create the instance (an API-set cron's).
    #[serde(default, skip_serializing_if = "is_false")]
    pub create_instance: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl CronOccurrence {
    /// The occurrence a stored timer's schedule payload carries, if any.
    pub fn from_schedule_payload(schedule_payload: &[u8]) -> Option<Self> {
        let mut payload = serde_json::from_slice::<serde_json::Value>(schedule_payload).ok()?;
        serde_json::from_value(payload.get_mut(CRON_PAYLOAD_KEY)?.take()).ok()
    }

    /// The schedule payload of this occurrence's timer.
    pub fn schedule_payload(&self) -> Result<Vec<u8>, InstanceError> {
        serde_json::to_vec(&serde_json::json!({ CRON_PAYLOAD_KEY: self }))
            .map_err(|error| InstanceError::Encoding(error.to_string()))
    }

    /// This occurrence's timer id.
    pub fn timer_id(&self, inbox_run_id: &str) -> String {
        occurrence_timer_id(inbox_run_id, &self.key, self.version, self.instant_ns)
    }

    /// The timer key every occurrence of the cron shares.
    pub fn timer_key(&self) -> String {
        format!("{CRON_TIMER_KEY_PREFIX}{}", self.key)
    }
}

/// What a fire delivered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CronFireOutcome {
    /// One event, for the occurrences the fire stands for.
    #[default]
    Fired,
    /// No event: the cron skips missed occurrences, and this record is the
    /// only trace of them.
    Skipped,
    /// No event: an earlier version of the cron already delivered or skipped
    /// every occurrence this fire stands for. Its count is 0.
    Covered,
}

/// The cron fields on an occurrence's `timer.fired`: which occurrence fired,
/// the stretch of occurrences it stands for, what it delivered, and the next
/// occurrence the leader worked out, which the fold takes as given.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronFire {
    pub key: String,
    pub version: u64,
    pub instant_ns: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_occurrence_ns: Option<i64>,
    pub first_occurrence_ns: i64,
    pub last_occurrence_ns: i64,
    pub count: u64,
    #[serde(default)]
    pub outcome: CronFireOutcome,
}

/// A `cron.held`'s data: the occurrence held, and when the leader first
/// found its inbox full.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronHeld {
    pub key: String,
    pub version: u64,
    pub instant_ns: i64,
    pub held_at_ns: i64,
}

impl CronHeld {
    /// The held occurrence's timer id and its hold, if `record` is a
    /// `cron.held`.
    pub fn from_record(record: &Record) -> Option<(&str, Self)> {
        if record.event_type != CRON_HELD_EVENT {
            return None;
        }
        let timer_id = record
            .metadata
            .get("timer_id")
            .filter(|id| is_occurrence_timer_id(id))?;
        Some((timer_id, serde_json::from_slice(&record.data).ok()?))
    }
}

impl CronFire {
    /// The cron fields of a `timer.fired`, if it fired an occurrence.
    pub fn from_record(record: &Record) -> Option<Self> {
        if record.event_type != "timer.fired"
            || !record
                .metadata
                .get("timer_id")
                .is_some_and(|id| is_occurrence_timer_id(id))
        {
            return None;
        }
        let mut data = serde_json::from_slice::<serde_json::Value>(&record.data).ok()?;
        serde_json::from_value(data.get_mut(CRON_PAYLOAD_KEY)?.take()).ok()
    }
}

/// The cron fields in an occurrence item's data (EVT-51).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CronEventFields {
    pub key: String,
    pub version: u64,
    pub first_occurrence_ns: i64,
    pub last_occurrence_ns: i64,
    pub count: u64,
}

/// A hash of the given parts, 32 hex digits. Each part is length-prefixed, so
/// two different lists never hash alike by shifting a boundary.
fn hash_parts(parts: &[&[u8]]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher
        .finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn is_hash(hash: Option<&str>) -> bool {
    hash.is_some_and(|hash| {
        hash.len() == 32
            && hash
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

/// A run's set: one id per setting step, so a retry of the step is one set.
pub fn cron_set_id(run_id: &str, step_key: &str) -> String {
    format!(
        "cronset-{}",
        hash_parts(&[b"run", run_id.as_bytes(), step_key.as_bytes()])
    )
}

/// The set id of a set through the API: the instance's inbox and the
/// caller's `Idempotency-Key`, so a retry takes effect once.
pub fn api_cron_set_id(inbox_run_id: &str, idempotency_key: &str) -> String {
    format!(
        "cronset-{}",
        hash_parts(&[b"api", inbox_run_id.as_bytes(), idempotency_key.as_bytes()])
    )
}

/// The cancel id of a cancel through the API, as [`api_cron_set_id`].
pub fn api_cron_cancel_id(inbox_run_id: &str, idempotency_key: &str) -> String {
    format!(
        "croncancel-{}",
        hash_parts(&[b"api", inbox_run_id.as_bytes(), idempotency_key.as_bytes()])
    )
}

/// A run's cancel: one id per cancelling step.
pub fn cron_cancel_id(run_id: &str, step_key: &str) -> String {
    format!(
        "croncancel-{}",
        hash_parts(&[b"run", run_id.as_bytes(), step_key.as_bytes()])
    )
}

/// An occurrence's timer id. Every leader names an occurrence alike, and a
/// replacement's occurrences never share an id with the version before it.
pub fn occurrence_timer_id(inbox_run_id: &str, key: &str, version: u64, instant_ns: i64) -> String {
    format!(
        "cron-{}",
        hash_parts(&[
            inbox_run_id.as_bytes(),
            key.as_bytes(),
            &version.to_be_bytes(),
            &instant_ns.to_be_bytes(),
        ])
    )
}

/// Whether `timer_id` has an occurrence timer's form. Only the runtime writes
/// one; a worker's own timer may not take that form.
pub fn is_occurrence_timer_id(timer_id: &str) -> bool {
    is_hash(timer_id.strip_prefix("cron-"))
}

/// The source of the item an occurrence delivers: one per occurrence timer,
/// so one item per firing however often the leader retries it.
pub fn cron_source_id(timer_id: &str) -> String {
    format!("{CRON_SOURCE_PREFIX}{timer_id}")
}

/// The occurrence timer an item's source names, if a cron delivered it.
pub fn occurrence_of_source(source_id: &str) -> Option<&str> {
    source_id
        .strip_prefix(CRON_SOURCE_PREFIX)
        .filter(|timer_id| is_occurrence_timer_id(timer_id))
}

/// The thread an occurrence joins: the cron's named thread, or a new one per
/// occurrence, named after the cron and the occurrence's instant.
pub fn occurrence_thread_id(occurrence: &CronOccurrence) -> String {
    if let Some(thread_id) = &occurrence.definition.thread_id {
        return thread_id.clone();
    }
    format!(
        "cron:{}:{}",
        occurrence.key,
        instant_rfc3339(occurrence.instant_ns)
    )
}

/// A cron's content as its events carry it: a string is a message,
/// `{"message": <text>}`, and an object is the data as it is, as an event's
/// body is. Anything else is refused, from a run and from the API alike.
pub fn cron_content(content: serde_json::Value) -> Result<serde_json::Value, String> {
    match content {
        serde_json::Value::String(text) => Ok(serde_json::json!({ "message": text })),
        object @ serde_json::Value::Object(_) => Ok(object),
        _ => Err("content must be a JSON string or object".to_string()),
    }
}

/// An occurrence's instant as RFC 3339 in UTC, to the second.
pub fn instant_rfc3339(instant_ns: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(instant_ns)
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// What a run asks for when it sets a cron.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CronRequest {
    pub key: String,
    pub definition: CronDefinition,
    /// The setting step's stable key within the run.
    pub step_key: String,
}

/// The inbox an instance run's call acts on, from the run as projected, never
/// from the worker.
fn run_inbox<'a>(
    run_id: &str,
    run_metadata: &'a HashMap<String, String>,
    action: &str,
) -> Result<&'a String, InstanceError> {
    if !crate::instance_placement::is_instance_run_id(run_id) {
        return Err(InstanceError::Invalid(format!(
            "only an agent instance's run can {action} crons on its instance"
        )));
    }
    run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .filter(|inbox| crate::instance_placement::parse_inbox_run_id(inbox).is_some())
        .ok_or_else(|| InstanceError::Invalid("the run names no instance inbox".into()))
}

/// The instance whose crons a run may read: its own.
pub fn run_instance_key(
    run_id: &str,
    run_metadata: &HashMap<String, String>,
) -> Result<crate::instance::InstanceKey, InstanceError> {
    let inbox = run_inbox(run_id, run_metadata, "list")?;
    crate::instance_placement::parse_inbox_run_id(inbox)
        .map(|identity| identity.instance_key())
        .ok_or_else(|| InstanceError::Invalid("the run names no instance inbox".into()))
}

/// Check a definition and key as a set would, and return the definition's
/// schedule.
pub fn validate_cron(
    key: &str,
    definition: &CronDefinition,
) -> Result<CronSchedule, InstanceError> {
    crate::instance::validate_key("key", key)?;
    if let Some(thread_id) = &definition.thread_id {
        crate::instance::validate_id("thread_id", thread_id)?;
    }
    definition.schedule()
}

/// Turn an instance run's set into its `cron.set` on the run's own inbox. The
/// first occurrence is the first after `now_ns`, the runtime's clock. The run
/// template is the run's, as projected.
pub fn cron_set_record(
    project_id: &str,
    run_id: &str,
    run_metadata: &HashMap<String, String>,
    request: &CronRequest,
    now_ns: i64,
) -> Result<Record, InstanceError> {
    let inbox_run_id = run_inbox(run_id, run_metadata, "set")?;
    crate::instance::validate_id("step_key", &request.step_key)?;
    let schedule = validate_cron(&request.key, &request.definition)?;
    let set = CronSet {
        set_id: cron_set_id(run_id, &request.step_key),
        key: request.key.clone(),
        definition: request.definition.clone(),
        next_occurrence_ns: schedule.next_after(now_ns),
        set_by_run_id: Some(run_id.to_string()),
        run_template: crate::instance::followup_run_template(run_metadata),
        create_instance: false,
    };
    set_record(project_id, inbox_run_id, &set, now_ns)
}

/// A `cron.set` on `inbox_run_id`.
pub fn set_record(
    project_id: &str,
    inbox_run_id: &str,
    set: &CronSet,
    now_ns: i64,
) -> Result<Record, InstanceError> {
    Ok(Record {
        offset: Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: CRON_SET_EVENT.to_string(),
        data: serde_json::to_vec(set)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: HashMap::from([(META_CRON_SET_ID.to_string(), set.set_id.clone())]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// Turn an instance run's cancel into its `cron.cancel` on the run's own
/// inbox. The projection decides the result as it applies the record.
pub fn cron_cancel_record(
    project_id: &str,
    run_id: &str,
    run_metadata: &HashMap<String, String>,
    key: &str,
    step_key: &str,
    now_ns: i64,
) -> Result<Record, InstanceError> {
    let inbox_run_id = run_inbox(run_id, run_metadata, "cancel")?;
    crate::instance::validate_id("step_key", step_key)?;
    crate::instance::validate_key("key", key)?;
    let cancel = CronCancel {
        cancel_id: cron_cancel_id(run_id, step_key),
        key: key.to_string(),
        cancelled_by_run_id: Some(run_id.to_string()),
    };
    cancel_record(project_id, inbox_run_id, &cancel, now_ns)
}

/// A `cron.cancel` on `inbox_run_id`.
pub fn cancel_record(
    project_id: &str,
    inbox_run_id: &str,
    cancel: &CronCancel,
    now_ns: i64,
) -> Result<Record, InstanceError> {
    Ok(Record {
        offset: Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: CRON_CANCEL_EVENT.to_string(),
        data: serde_json::to_vec(cancel)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: HashMap::from([(META_CRON_CANCEL_ID.to_string(), cancel.cancel_id.clone())]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// The `inbox.item` an occurrence delivers when it fires, in the same append
/// as its `timer.fired`, on the instance's inbox.
pub fn cron_item_record(
    project_id: &str,
    inbox_run_id: &str,
    timer_id: &str,
    occurrence: &CronOccurrence,
    fields: &CronEventFields,
    timestamp_ns: i64,
) -> Result<Record, InstanceError> {
    let identity = crate::instance_placement::parse_inbox_run_id(inbox_run_id)
        .ok_or_else(|| InstanceError::Invalid("a cron's timer is not on an inbox".into()))?;
    let source_id = cron_source_id(timer_id);
    let item = InboxItem {
        item_id: crate::instance_placement::inbox_item_id(inbox_run_id, &source_id),
        source_id: source_id.clone(),
        inbox_key: identity.inbox_key().to_string(),
        generation: identity.generation(),
        conversation_id: occurrence_thread_id(occurrence),
        channel: CRON_CHANNEL.to_string(),
        // A run's cron was set on an instance that existed, and one deleted
        // since must not be brought back by its own cron. The API may set a
        // cron before the instance exists; its first event creates it.
        create_if_absent: occurrence.create_instance,
    };
    item.validate()?;
    let mut data =
        serde_json::to_value(&item).map_err(|error| InstanceError::Encoding(error.to_string()))?;
    data["content"] = occurrence.definition.content.clone();
    data[CRON_PAYLOAD_KEY] =
        serde_json::to_value(fields).map_err(|error| InstanceError::Encoding(error.to_string()))?;
    let mut metadata: HashMap<String, String> = occurrence
        .run_template
        .iter()
        .filter(|(key, _)| !CRON_UNPINNED_KEYS.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    metadata.insert(
        crate::journal_contract::META_INBOX_SOURCE_ID.to_string(),
        source_id,
    );
    metadata.insert("project_id".to_string(), project_id.to_string());
    metadata.insert("inbox_channel".to_string(), CRON_CHANNEL.to_string());
    metadata.insert("inbox_sender".to_string(), CRON_SENDER.to_string());
    Ok(Record {
        offset: Offset::ZERO,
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

/// The batch that fires an occurrence at `now_ns`, by the leader's clock:
/// its `timer.fired`, with the next occurrence, and the item it delivers.
/// Both are on the instance's inbox, in one append, so the occurrence never
/// fires without its item and a retry repeats both.
///
/// - Within the missed-fire grace, it fires for its own instant, and the
///   cron goes on from the occurrence after it.
/// - Later, it was missed, with every occurrence up to now. `fire_once`
///   delivers one item standing for them; `skip` delivers none, and the
///   `timer.fired` alone records the stretch.
/// - Held on a full inbox, it delivers one item for itself and every
///   occurrence since, whatever the setting: the instance had no room, so
///   none was missed.
///
/// Past the grace, or held, the cron goes on from the first occurrence after
/// now.
pub fn fire_occurrence(
    project_id: &str,
    inbox_run_id: &str,
    timer_id: &str,
    occurrence: &CronOccurrence,
    now_ns: i64,
) -> Result<Vec<Record>, InstanceError> {
    let instant = occurrence.instant_ns;
    let schedule = occurrence.definition.schedule().ok();
    let late = now_ns.saturating_sub(instant) > MISSED_FIRE_GRACE_NS;
    let (until_ns, next_occurrence_ns) = if late || occurrence.held {
        (
            now_ns.max(instant),
            schedule
                .as_ref()
                .and_then(|schedule| schedule.next_after(now_ns.max(instant))),
        )
    } else {
        // The next after the instant, not after now: an occurrence due by
        // now fires on the next pass instead of being passed over.
        (
            instant,
            schedule
                .as_ref()
                .and_then(|schedule| schedule.next_after(instant)),
        )
    };
    // Occurrences an earlier version delivered aren't delivered again.
    let after_ns = (instant - 1).max(occurrence.after_ns.unwrap_or(i64::MIN));
    let stretch = match &schedule {
        Some(schedule) => schedule.occurrences_between(after_ns, until_ns),
        None => (instant > after_ns).then_some(crate::cron::Stretch {
            first_ns: instant,
            last_ns: instant,
            count: 1,
        }),
    };
    let outcome = if stretch.is_none() {
        CronFireOutcome::Covered
    } else if late && !occurrence.held && occurrence.definition.missed == MissedFire::Skip {
        CronFireOutcome::Skipped
    } else {
        CronFireOutcome::Fired
    };
    let fire = CronFire {
        key: occurrence.key.clone(),
        version: occurrence.version,
        instant_ns: instant,
        next_occurrence_ns,
        first_occurrence_ns: stretch.map_or(instant, |stretch| stretch.first_ns),
        last_occurrence_ns: stretch.map_or(instant, |stretch| stretch.last_ns),
        count: stretch.map_or(0, |stretch| stretch.count),
        outcome,
    };
    let timer_key = occurrence.timer_key();
    let fired = Record {
        offset: Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: "timer.fired".to_string(),
        data: serde_json::to_vec(&serde_json::json!({
            "timer_id": timer_id,
            "timer_key": timer_key,
            "fired_at_ns": now_ns,
            CRON_PAYLOAD_KEY: fire,
        }))
        .map_err(|error| InstanceError::Encoding(error.to_string()))?
        .into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: HashMap::from([
            ("timer_id".to_string(), timer_id.to_string()),
            ("timer_key".to_string(), timer_key),
        ]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    };
    if outcome != CronFireOutcome::Fired {
        return Ok(vec![fired]);
    }
    let fields = CronEventFields {
        key: fire.key.clone(),
        version: fire.version,
        first_occurrence_ns: fire.first_occurrence_ns,
        last_occurrence_ns: fire.last_occurrence_ns,
        count: fire.count,
    };
    let item = cron_item_record(
        project_id,
        inbox_run_id,
        timer_id,
        occurrence,
        &fields,
        now_ns,
    )?;
    Ok(vec![fired, item])
}

/// The `cron.held` the leader appends when an occurrence is due on a full
/// inbox. It is first-writer-wins on the occurrence, so every later poll, from
/// any leader, is a duplicate.
pub fn cron_held_record(
    project_id: &str,
    inbox_run_id: &str,
    timer_id: &str,
    occurrence: &CronOccurrence,
    now_ns: i64,
) -> Result<Record, InstanceError> {
    let held = CronHeld {
        key: occurrence.key.clone(),
        version: occurrence.version,
        instant_ns: occurrence.instant_ns,
        held_at_ns: now_ns,
    };
    Ok(Record {
        offset: Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: CRON_HELD_EVENT.to_string(),
        data: serde_json::to_vec(&held)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: HashMap::from([
            ("timer_id".to_string(), timer_id.to_string()),
            ("timer_key".to_string(), occurrence.timer_key()),
        ]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// Whether a cron is in force.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CronState {
    Active,
    Cancelled,
}

impl CronState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Cancelled => "cancelled",
        }
    }
}

/// An occurrence the index names: its timer and its instant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronOccurrenceRef {
    pub timer_id: String,
    pub instant_ns: i64,
    /// Held on a full inbox since a leader first found it so.
    #[serde(default, skip_serializing_if = "is_false")]
    pub held: bool,
}

/// A cron as its instance's cron index keeps it, by key. Written by the
/// instance projection only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceCronEntry {
    pub key: String,
    pub definition: CronDefinition,
    pub version: u64,
    pub state: CronState,
    pub set_id: String,
    pub set_at_ns: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set_by_run_id: Option<String>,
    #[serde(default)]
    pub run_template: BTreeMap<String, String>,
    /// The next occurrence, still in the due index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<CronOccurrenceRef>,
    /// The occurrence that fired last, with when it fired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fire: Option<CronOccurrenceRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fired_at_ns: Option<i64>,
    /// The last occurrence any version of the cron delivered or skipped. A
    /// replacement's occurrences up to it are not delivered again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through_ns: Option<i64>,
    /// Its events may create the instance (an API-set cron's).
    #[serde(default, skip_serializing_if = "is_false")]
    pub create_instance: bool,
    /// Items the cron delivered that no run has taken yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_item_ids: Vec<String>,
}

/// What a set did, decided once when its record was applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CronSetOutcome {
    /// Set, or replaced at the next version.
    Set,
    /// The cron already had that definition: nothing changed.
    Unchanged,
    /// The instance already has as many active crons as it may: nothing
    /// changed.
    LimitReached,
}

/// The largest content a cron may deliver, in bytes of JSON: the timer
/// content limit, one limit for timers and crons.
pub const MAX_CRON_CONTENT_BYTES: usize = crate::instance::MAX_TIMER_CONTENT_BYTES;

/// How many active crons one instance may have. A set that replaces one of
/// them is accepted at the limit.
pub const MAX_ACTIVE_CRONS: usize = 20;

/// A set's recorded result: what a retry of the setting step answers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredCronSet {
    pub key: String,
    pub outcome: CronSetOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<InstanceCronEntry>,
}

/// What a cancel found, decided once when its record was applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CronCancelOutcome {
    Cancelled,
    AlreadyCancelled,
    NotFound,
}

/// A cancel's recorded result: what a retry of the cancelling step answers,
/// even if the key was set again since.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredCronCancel {
    pub key: String,
    pub outcome: CronCancelOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<InstanceCronEntry>,
}

#[cfg(test)]
mod tests {
    use super::*;

    // A fire's stretch fields survive the journal: the fold and a reader of
    // the record see what the leader decided.
    #[test]
    fn a_fire_carries_its_stretch_and_outcome() {
        let record = Record {
            offset: Offset::ZERO,
            project_id: "p".into(),
            run_id: INBOX.into(),
            event_type: "timer.fired".into(),
            data: serde_json::to_vec(&serde_json::json!({
                "cron": {
                    "key": "tick", "version": 1, "instant_ns": 100,
                    "next_occurrence_ns": 400,
                    "first_occurrence_ns": 100, "last_occurrence_ns": 300,
                    "count": 3, "outcome": "skipped",
                }
            }))
            .unwrap()
            .into(),
            timestamp_ns: 0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: HashMap::from([(
                "timer_id".to_string(),
                occurrence_timer_id(INBOX, "tick", 1, 100),
            )]),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        };
        let fire = CronFire::from_record(&record).unwrap();
        assert_eq!(fire.first_occurrence_ns, 100);
        assert_eq!(fire.last_occurrence_ns, 300);
        assert_eq!(fire.count, 3);
        assert_eq!(fire.outcome, CronFireOutcome::Skipped);
        assert_eq!(MISSED_FIRE_GRACE_NS, 60_000_000_000);
    }

    const INBOX: &str = "inbox::t1::env-1::support::u_1::1::0";

    fn run_metadata(inbox: &str) -> HashMap<String, String> {
        HashMap::from([
            (META_INSTANCE_INBOX_RUN_ID.to_string(), inbox.to_string()),
            ("deployment_id".to_string(), "dep-1".to_string()),
            (
                crate::instance::META_INSTANCE_DEPLOYMENT_PINNED.to_string(),
                crate::instance::INSTANCE_DEPLOYMENT_PINNED.to_string(),
            ),
            ("workspace_id".to_string(), "ws-1".to_string()),
            ("worker_id".to_string(), "w-1".to_string()),
        ])
    }

    fn definition() -> CronDefinition {
        CronDefinition {
            cron: "0 9 * * *".into(),
            timezone: "Asia/Kolkata".into(),
            content: serde_json::json!({"message": "tick"}),
            thread_id: None,
            missed: MissedFire::FireOnce,
        }
    }

    fn identity() -> crate::instance_placement::InstanceIdentity {
        crate::instance_placement::InstanceIdentity::new("t1", "env-1", "support", "u_1", 1)
            .expect("identity")
    }

    fn inbox() -> String {
        crate::instance_placement::inbox_run_id(&identity(), 0, 1).expect("inbox")
    }

    fn instance_run_id(_inbox: &str) -> String {
        crate::instance_placement::instance_run_id(&identity(), 1, 0, 1).expect("run id")
    }

    #[test]
    fn a_set_carries_its_first_occurrence_and_the_run_template() {
        let inbox = inbox();
        let run_id = instance_run_id(&inbox);
        // 2026-12-11T00:00:00Z; 09:00 in Kolkata is 03:30 UTC.
        let now = 1_796_947_200_000_000_000;
        let record = cron_set_record(
            "t1",
            &run_id,
            &run_metadata(&inbox),
            &CronRequest {
                key: "daily".into(),
                definition: definition(),
                step_key: "step-1".into(),
            },
            now,
        )
        .expect("set");
        assert_eq!(record.run_id, inbox);
        assert_eq!(record.event_type, CRON_SET_EVENT);
        let set: CronSet = serde_json::from_slice(&record.data).unwrap();
        assert_eq!(set.set_id, cron_set_id(&run_id, "step-1"));
        assert_eq!(record.metadata.get(META_CRON_SET_ID), Some(&set.set_id));
        assert_eq!(set.next_occurrence_ns, Some(now + 12_600_000_000_000));
        assert_eq!(set.set_by_run_id.as_deref(), Some(run_id.as_str()));
        // The run's lease never reaches the template.
        assert!(!set.run_template.contains_key("worker_id"));
        assert_eq!(
            set.run_template.get("workspace_id").map(String::as_str),
            Some("ws-1")
        );
    }

    #[test]
    fn a_set_refuses_a_bad_cron_a_bad_key_or_a_run_without_an_instance() {
        let inbox = inbox();
        let run_id = instance_run_id(&inbox);
        let set = |key: &str, definition: CronDefinition, run_id: &str| {
            cron_set_record(
                "t1",
                run_id,
                &run_metadata(&inbox),
                &CronRequest {
                    key: key.into(),
                    definition,
                    step_key: "step-1".into(),
                },
                0,
            )
        };
        let mut zone = definition();
        zone.timezone = "Mars/Olympus".into();
        assert!(set("daily", zone, &run_id).is_err());
        let mut expression = definition();
        expression.cron = "0 9 * *".into();
        assert!(set("daily", expression, &run_id).is_err());
        assert!(set("has space", definition(), &run_id).is_err());
        assert!(set("daily", definition(), "run-1").is_err());
    }

    #[test]
    fn an_expression_that_never_matches_is_set_with_no_occurrence() {
        let inbox = inbox();
        let run_id = instance_run_id(&inbox);
        let mut never = definition();
        never.cron = "0 0 30 2 *".into();
        let record = cron_set_record(
            "t1",
            &run_id,
            &run_metadata(&inbox),
            &CronRequest {
                key: "never".into(),
                definition: never,
                step_key: "step-1".into(),
            },
            0,
        )
        .expect("set");
        let set: CronSet = serde_json::from_slice(&record.data).unwrap();
        assert_eq!(set.next_occurrence_ns, None);
    }

    #[test]
    fn occurrence_ids_differ_by_version_and_instant() {
        let a = occurrence_timer_id(INBOX, "daily", 1, 100);
        assert!(is_occurrence_timer_id(&a));
        assert_eq!(a, occurrence_timer_id(INBOX, "daily", 1, 100));
        assert_ne!(a, occurrence_timer_id(INBOX, "daily", 2, 100));
        assert_ne!(a, occurrence_timer_id(INBOX, "daily", 1, 160));
        assert_ne!(a, occurrence_timer_id(INBOX, "weekly", 1, 100));
        assert!(!is_occurrence_timer_id("cron-1"));
        assert_eq!(occurrence_of_source(&cron_source_id(&a)), Some(a.as_str()));
        assert_eq!(occurrence_of_source("followup:timer-1"), None);
    }

    #[test]
    fn an_occurrence_round_trips_through_its_schedule_payload() {
        let occurrence = CronOccurrence {
            key: "daily".into(),
            version: 3,
            definition: definition(),
            run_template: BTreeMap::from([("workspace_id".into(), "ws-1".into())]),
            instant_ns: 1_000,
            held: false,
            after_ns: None,
            create_instance: false,
        };
        let payload = occurrence.schedule_payload().unwrap();
        assert_eq!(
            CronOccurrence::from_schedule_payload(&payload),
            Some(occurrence)
        );
        assert_eq!(CronOccurrence::from_schedule_payload(b"{}"), None);
    }

    #[test]
    fn an_occurrence_item_is_from_the_instance_and_carries_no_pin() {
        let inbox = inbox();
        let occurrence = CronOccurrence {
            key: "daily".into(),
            version: 2,
            definition: definition(),
            run_template: run_metadata(&inbox)
                .into_iter()
                .filter(|(key, _)| key != "worker_id" && key != META_INSTANCE_INBOX_RUN_ID)
                .collect(),
            // 2026-12-11T03:30:00Z
            instant_ns: 1_796_959_800_000_000_000,
            held: false,
            after_ns: None,
            create_instance: false,
        };
        let timer_id = occurrence.timer_id(&inbox);
        let fields = CronEventFields {
            key: "daily".into(),
            version: 2,
            first_occurrence_ns: occurrence.instant_ns,
            last_occurrence_ns: occurrence.instant_ns,
            count: 1,
        };
        let record = cron_item_record("t1", &inbox, &timer_id, &occurrence, &fields, 5).unwrap();
        assert_eq!(record.metadata["inbox_sender"], "instance");
        assert_eq!(record.metadata["inbox_channel"], "cron");
        assert!(!record
            .metadata
            .contains_key(crate::instance::META_INSTANCE_DEPLOYMENT_PINNED));
        assert_eq!(record.metadata["workspace_id"], "ws-1");
        let data: serde_json::Value = serde_json::from_slice(&record.data).unwrap();
        assert_eq!(data["content"], serde_json::json!({"message": "tick"}));
        assert_eq!(data["cron"]["version"], 2);
        assert_eq!(data["cron"]["count"], 1);
        assert_eq!(data["conversation_id"], "cron:daily:2026-12-11T03:30:00Z");
        assert_eq!(data["source_id"], cron_source_id(&timer_id));
        // A run's cron never brings back its instance; an API-set one's first
        // event may create it.
        assert_eq!(data["create_if_absent"], false);
        let api_set = CronOccurrence {
            create_instance: true,
            ..occurrence.clone()
        };
        let record = cron_item_record("t1", &inbox, &timer_id, &api_set, &fields, 5).unwrap();
        let data: serde_json::Value = serde_json::from_slice(&record.data).unwrap();
        assert_eq!(data["create_if_absent"], true);
    }

    const MINUTE: i64 = 60_000_000_000;
    // 2026-12-11T00:00:00Z
    const DAY: i64 = 1_796_947_200_000_000_000;

    fn every_minute(missed: MissedFire, held: bool) -> CronOccurrence {
        CronOccurrence {
            key: "tick".into(),
            version: 1,
            definition: CronDefinition {
                cron: "* * * * *".into(),
                timezone: "UTC".into(),
                content: serde_json::json!({"message": "tick"}),
                thread_id: None,
                missed,
            },
            run_template: BTreeMap::new(),
            instant_ns: DAY + MINUTE,
            held,
            after_ns: None,
            create_instance: false,
        }
    }

    fn fire_at(occurrence: &CronOccurrence, now_ns: i64) -> (CronFire, Option<CronEventFields>) {
        let inbox = inbox();
        let batch = fire_occurrence(
            "t1",
            &inbox,
            &occurrence.timer_id(&inbox),
            occurrence,
            now_ns,
        )
        .unwrap();
        let fire = CronFire::from_record(&batch[0]).unwrap();
        let fields = batch.get(1).map(|item| {
            let data: serde_json::Value = serde_json::from_slice(&item.data).unwrap();
            serde_json::from_value(data["cron"].clone()).unwrap()
        });
        assert!(batch.len() <= 2);
        (fire, fields)
    }

    // EVT-53: an occurrence fired within the grace fires as usual, for its
    // own instant, and the cron goes on from the next one.
    #[test]
    fn an_occurrence_within_the_grace_is_not_missed() {
        for missed in [MissedFire::FireOnce, MissedFire::Skip] {
            let occurrence = every_minute(missed, false);
            let (fire, fields) = fire_at(&occurrence, DAY + MINUTE + 59_000_000_000);
            assert_eq!(fire.outcome, CronFireOutcome::Fired);
            assert_eq!(fire.count, 1);
            assert_eq!(fire.next_occurrence_ns, Some(DAY + 2 * MINUTE));
            let fields = fields.expect("an event");
            assert_eq!(
                (
                    fields.first_occurrence_ns,
                    fields.last_occurrence_ns,
                    fields.count
                ),
                (DAY + MINUTE, DAY + MINUTE, 1)
            );
        }
    }

    // EVT-53: past the grace, `fire_once` adds one event standing for the
    // occurrence and every later one up to the leader's now, with the first
    // and last instants and the count.
    #[test]
    fn fire_once_adds_one_event_for_missed_occurrences() {
        let occurrence = every_minute(MissedFire::FireOnce, false);
        let (fire, fields) = fire_at(&occurrence, DAY + 11 * MINUTE + 30_000_000_000);
        assert_eq!(fire.outcome, CronFireOutcome::Fired);
        assert_eq!(
            (
                fire.first_occurrence_ns,
                fire.last_occurrence_ns,
                fire.count
            ),
            (DAY + MINUTE, DAY + 11 * MINUTE, 11)
        );
        assert_eq!(fire.next_occurrence_ns, Some(DAY + 12 * MINUTE));
        let fields = fields.expect("one event");
        assert_eq!(
            (
                fields.first_occurrence_ns,
                fields.last_occurrence_ns,
                fields.count
            ),
            (DAY + MINUTE, DAY + 11 * MINUTE, 11)
        );
    }

    // EVT-53: past the grace, `skip` adds no event; its `timer.fired`
    // records the skipped stretch once.
    #[test]
    fn skip_records_missed_occurrences() {
        let occurrence = every_minute(MissedFire::Skip, false);
        let (fire, fields) = fire_at(&occurrence, DAY + 11 * MINUTE + 30_000_000_000);
        assert!(fields.is_none(), "a skip delivers nothing");
        assert_eq!(fire.outcome, CronFireOutcome::Skipped);
        assert_eq!(
            (
                fire.first_occurrence_ns,
                fire.last_occurrence_ns,
                fire.count
            ),
            (DAY + MINUTE, DAY + 11 * MINUTE, 11)
        );
        assert_eq!(fire.next_occurrence_ns, Some(DAY + 12 * MINUTE));
    }

    // EVT-54: a held occurrence fires as one event for itself and every
    // occurrence since, whatever the missed-fire setting and however soon.
    #[test]
    fn held_occurrences_join_one_event() {
        for missed in [MissedFire::FireOnce, MissedFire::Skip] {
            let occurrence = every_minute(missed, true);
            let (fire, fields) = fire_at(&occurrence, DAY + 4 * MINUTE);
            assert_eq!(fire.outcome, CronFireOutcome::Fired);
            let fields = fields.expect("one event");
            assert_eq!(
                (
                    fields.first_occurrence_ns,
                    fields.last_occurrence_ns,
                    fields.count
                ),
                (DAY + MINUTE, DAY + 4 * MINUTE, 4)
            );
            assert_eq!(fire.next_occurrence_ns, Some(DAY + 5 * MINUTE));
        }
    }

    // EVT-61: an occurrence an earlier version already delivered adds no
    // event; a late one delivers only the occurrences past it.
    #[test]
    fn an_occurrence_an_earlier_version_delivered_adds_nothing() {
        let mut occurrence = every_minute(MissedFire::FireOnce, false);
        occurrence.after_ns = Some(DAY + MINUTE);
        let (fire, fields) = fire_at(&occurrence, DAY + MINUTE + 10_000_000_000);
        assert!(fields.is_none());
        assert_eq!(fire.outcome, CronFireOutcome::Covered);
        assert_eq!(fire.count, 0);
        assert_eq!(fire.next_occurrence_ns, Some(DAY + 2 * MINUTE));

        let (fire, fields) = fire_at(&occurrence, DAY + 4 * MINUTE);
        assert_eq!(fire.outcome, CronFireOutcome::Fired);
        let fields = fields.expect("an event for minutes 2 to 4");
        assert_eq!(
            (
                fields.first_occurrence_ns,
                fields.last_occurrence_ns,
                fields.count
            ),
            (DAY + 2 * MINUTE, DAY + 4 * MINUTE, 3)
        );
    }
}
