//! An agent instance's state: keyed JSON values that last across the
//! instance's runs, each durable change a new numbered version.
//!
//! A change is one `instance.state_change` record on the instance's inbox
//! stream, as a timer cancel is. The engine node that takes the call appends
//! it; the instance projection decides it as it applies the record, reading
//! only the store and the record, so every replica decides the same. This
//! module holds what both sides share: the record, the key rules, the limits,
//! the change ids and what the projection stores.

use serde::{Deserialize, Serialize};

use crate::instance::{InstanceKey, META_INSTANCE_INBOX_RUN_ID};

/// A run's or an API caller's change to one value.
pub const INSTANCE_STATE_CHANGE_EVENT: &str = "instance.state_change";
/// Reads a run made that no change carried, kept before its next activation.
pub const INSTANCE_STATE_READS_EVENT: &str = "instance.state_reads";
/// Metadata on an `instance.state_change`: its change id, the journal slot
/// that keeps a retried step or edit to one record.
pub const META_INSTANCE_STATE_CHANGE_ID: &str = "instance_state_change_id";
/// Metadata on a run start: the run's `ctx.state` is the instance's durable
/// state. Only the leader writes it, and the run keeps it for its whole life.
pub const META_INSTANCE_STATE: &str = "instance_state";
/// The stamp's one value.
pub const INSTANCE_STATE_DURABLE: &str = "durable";
/// The environment variable that turns durable state on.
pub const INSTANCE_STATE_MODE_ENV: &str = "AGNT5_INSTANCE_STATE_MODE";

/// A key's longest encoding.
pub const MAX_STATE_KEY_BYTES: usize = 200;
/// The value limit: a value's JSON encoding, durable or ephemeral.
pub const MAX_STATE_VALUE_BYTES: u64 = 64 * 1024;
/// The total limit: an instance's current durable values together.
pub const MAX_STATE_TOTAL_BYTES: u64 = 1024 * 1024;
/// The run change limit, durable and ephemeral together.
pub const MAX_RUN_STATE_CHANGES: u64 = 100;
/// The prefix only the runtime chooses keys under.
pub const OUTSIDE_PREFIX: &str = "outside/";
/// The key limit: an instance's current durable keys together. A listing
/// returns every key it matches up to this many, so with the limit in force
/// no listing is ever cut short. The product spec names no number; this is
/// the listing size the runtime already returned.
pub const MAX_STATE_KEYS: u64 = 10_000;
/// What a kept-reads record leaves beside its reads for the rest of the
/// record: the project, the inbox run id, the run id and the record's own
/// fields, all far smaller than this.
const KEPT_READS_RECORD_RESERVE: usize = 16 * 1024;
/// The most kept reads one request may carry, measured as the journal keeps
/// them: each answer as base64 inside JSON, a third larger than its bytes.
/// Measuring the raw bytes let a batch pass that the journal then refused.
pub const MAX_KEPT_READS_JOURNALLED_BYTES: usize =
    crate::types::MAX_JOURNAL_RECORD_BYTES - KEPT_READS_RECORD_RESERVE;
/// How many reads one run keeps. A run that waits, resumes and reads in a
/// loop would otherwise grow its keyspace until it ends; past this a read
/// is answered afresh on a later attempt. The product spec names no number.
pub const MAX_KEPT_READS_PER_RUN: u64 = 1_000;
/// How many bytes of answers one run keeps, for the same reason.
pub const MAX_KEPT_READ_BYTES_PER_RUN: u64 = 16 * 1024 * 1024;

/// What `AGNT5_INSTANCE_STATE_MODE` turns on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InstanceStateMode {
    /// Today's: no run is stamped, `ctx.state` is run state everywhere and
    /// the state routes answer 404.
    #[default]
    Run,
    /// New instance runs are stamped durable; the RPCs and routes are on.
    Durable,
}

impl InstanceStateMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Durable => "durable",
        }
    }

    /// Parse the environment's value. Unset or empty is `run`; anything else
    /// unknown stops startup rather than guessing.
    pub fn from_value(value: Option<&str>) -> Result<Self, String> {
        match value.map(str::trim).unwrap_or_default() {
            "" | "run" => Ok(Self::Run),
            "durable" => Ok(Self::Durable),
            other => Err(format!(
                "{INSTANCE_STATE_MODE_ENV} must be run or durable; got {other:?}"
            )),
        }
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_value(std::env::var(INSTANCE_STATE_MODE_ENV).ok().as_deref())
    }

    pub fn durable(self) -> bool {
        self == Self::Durable
    }
}

/// Whether a run's metadata carries the durable stamp.
pub fn is_durable_run(metadata: &std::collections::HashMap<String, String>) -> bool {
    metadata.get(META_INSTANCE_STATE).map(String::as_str) == Some(INSTANCE_STATE_DURABLE)
}

/// One change.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum StateOp {
    Set {
        key: String,
        value: serde_json::Value,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ephemeral: bool,
    },
    Delete {
        key: String,
    },
    Edit {
        key: String,
        old_text: String,
        new_text: String,
    },
    Append {
        key: String,
        text: String,
    },
    /// `ctx.state.clear()` in an instance run: the run's ephemeral values go.
    ClearEphemeral,
}

impl StateOp {
    pub fn key(&self) -> Option<&str> {
        match self {
            Self::Set { key, .. }
            | Self::Delete { key }
            | Self::Edit { key, .. }
            | Self::Append { key, .. } => Some(key),
            Self::ClearEphemeral => None,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Set { .. } => "set",
            Self::Delete { .. } => "delete",
            Self::Edit { .. } => "edit",
            Self::Append { .. } => "append",
            Self::ClearEphemeral => "clear",
        }
    }
}

/// The version a change expects the key to be at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Expect {
    /// No check: a run's own change without `expect_version`.
    Any,
    /// The key must have no value.
    New,
    /// The key's value version must be this.
    Version(u64),
}

/// Who made a change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Actor {
    Run {
        run_id: String,
        step_key: String,
        /// The tool call's step, when the change was made inside one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool_step: Option<String>,
        model_proposed: bool,
    },
    Api {
        caller: String,
        edit_id: String,
    },
}

impl Actor {
    /// The actor as the change log shows it.
    pub fn display(&self) -> String {
        match self {
            Self::Run {
                run_id,
                step_key,
                tool_step,
                ..
            } => format!("run:{run_id}/{}", tool_step.as_deref().unwrap_or(step_key)),
            Self::Api { caller, .. } => format!("api:{caller}"),
        }
    }

    pub fn run_id(&self) -> Option<&str> {
        match self {
            Self::Run { run_id, .. } => Some(run_id),
            Self::Api { .. } => None,
        }
    }

    pub fn model_proposed(&self) -> bool {
        matches!(
            self,
            Self::Run {
                model_proposed: true,
                ..
            }
        )
    }
}

/// A read a run made, with the answer it got, kept so a later attempt gets
/// the same answer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptRead {
    pub read_id: String,
    /// The answer, as the engine encoded it.
    #[serde(with = "base64_bytes")]
    pub result: Vec<u8>,
}

impl KeptRead {
    /// The bytes this read takes in a record's JSON: `{"read_id":...,
    /// "result":"<base64>"}` and the comma after it.
    pub fn journalled_bytes(&self) -> usize {
        let read_id = serde_json::to_string(&self.read_id)
            .map(|text| text.len())
            .unwrap_or(self.read_id.len().saturating_mul(6));
        let base64 = self.result.len().div_ceil(3).saturating_mul(4);
        r#"{"read_id":,"result":""},"#.len() + read_id + base64
    }
}

/// The bytes a batch of reads takes in its record's JSON.
pub fn kept_reads_journalled_bytes(reads: &[KeptRead]) -> usize {
    reads.iter().map(KeptRead::journalled_bytes).sum()
}

/// The payload of an `instance.state_change`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StateChange {
    pub change_id: String,
    pub op: StateOp,
    pub expect: Expect,
    pub actor: Actor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    /// The generation of the instance the change was made for.
    pub generation: u64,
    /// For an API edit, a hash of what it asks, so a reused edit id with
    /// other content is told apart from a retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<String>,
    /// Reads the run made since its last change.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reads: Vec<KeptRead>,
}

/// The payload of an `instance.state_reads`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateReads {
    pub run_id: String,
    pub reads: Vec<KeptRead>,
}

/// Why a change was refused or conflicted. Each name is part of the wire
/// contract: the SDKs and the HTTP API show it as the error's reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    KeyRule,
    ReservedPrefix,
    /// The key holds a durable value, and the change is ephemeral.
    KindDurable,
    /// The key holds this run's ephemeral value, and the change is durable.
    KindEphemeral,
    TextNotFound,
    TextAmbiguous,
    NoValue,
    NotText,
    ValueLimit,
    TotalLimit,
    RunChangeLimit,
    Generation,
    StaleVersion,
    Exists,
    EditIdReused,
    ExpectVersionRequired,
    NotJson,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::KeyRule => "key_rule",
            Self::ReservedPrefix => "reserved_prefix",
            Self::KindDurable => "kind_durable",
            Self::KindEphemeral => "kind_ephemeral",
            Self::TextNotFound => "text_not_found",
            Self::TextAmbiguous => "text_ambiguous",
            Self::NoValue => "no_value",
            Self::NotText => "not_text",
            Self::ValueLimit => "value_limit",
            Self::TotalLimit => "total_limit",
            Self::RunChangeLimit => "run_change_limit",
            Self::Generation => "generation",
            Self::StaleVersion => "stale_version",
            Self::Exists => "exists",
            Self::EditIdReused => "edit_id_reused",
            Self::ExpectVersionRequired => "expect_version_required",
            Self::NotJson => "not_json",
        }
    }

    /// The limit a refusal names, if it is one.
    pub fn limit(self) -> Option<&'static str> {
        match self {
            Self::ValueLimit | Self::TotalLimit | Self::RunChangeLimit => Some(self.as_str()),
            _ => None,
        }
    }

    /// A conflict, as opposed to a refusal.
    pub fn is_conflict(self) -> bool {
        matches!(self, Self::StaleVersion | Self::Exists)
    }
}

/// A refusal with the words the caller sees.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub reason: Reason,
    pub message: String,
}

impl Refusal {
    pub fn new(reason: Reason, message: impl Into<String>) -> Self {
        Self {
            reason,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.reason.as_str())
    }
}

/// Check a key a change names. A key under `outside/` that already has a
/// value may be changed; only creating one is refused, which the projection
/// checks once it knows whether the key has a value.
pub fn validate_state_key(key: &str) -> Result<(), Refusal> {
    if key.is_empty() {
        return Err(Refusal::new(Reason::KeyRule, "a key must not be empty"));
    }
    if key.len() > MAX_STATE_KEY_BYTES {
        return Err(Refusal::new(
            Reason::KeyRule,
            format!(
                "key {key:?} is {} bytes; a key is at most {MAX_STATE_KEY_BYTES} bytes",
                key.len()
            ),
        ));
    }
    if let Some(bad) = key
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '/')))
    {
        return Err(Refusal::new(
            Reason::KeyRule,
            format!(
                "key {key:?} has {bad:?}; a key may hold only letters, digits, '-', '_', '.' and '/'"
            ),
        ));
    }
    if key
        .split('/')
        .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(Refusal::new(
            Reason::KeyRule,
            format!("key {key:?} has an empty, '.' or '..' segment between slashes"),
        ));
    }
    Ok(())
}

/// Whether a key is under the prefix only the runtime chooses keys under.
pub fn is_outside_key(key: &str) -> bool {
    key.starts_with(OUTSIDE_PREFIX)
}

/// The refusal for creating a key under `outside/`.
pub fn outside_refusal(key: &str) -> Refusal {
    Refusal::new(
        Reason::ReservedPrefix,
        format!("key {key:?} is under {OUTSIDE_PREFIX}, where only the runtime creates keys"),
    )
}

/// A value's size: the bytes of its JSON encoding.
pub fn value_size(value: &serde_json::Value) -> u64 {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len() as u64)
        .unwrap_or(u64::MAX)
}

fn short_hash(parts: &[&[u8]]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
        hasher.update([0]);
    }
    hasher
        .finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A run's change id: one per step. The step key holds a hash of the call's
/// arguments, so the same step with other arguments is another change.
pub fn run_change_id(run_id: &str, step_key: &str) -> String {
    format!(
        "state-{}",
        short_hash(&[run_id.as_bytes(), step_key.as_bytes()])
    )
}

/// An API edit's change id: one per edit id within the instance.
pub fn api_change_id(key: &InstanceKey, edit_id: &str) -> String {
    format!(
        "state-api-{}",
        short_hash(&[
            key.project_id.as_bytes(),
            key.environment_id.as_bytes(),
            key.agent_name.as_bytes(),
            key.inbox_key.as_bytes(),
            edit_id.as_bytes(),
        ])
    )
}

/// What an API edit asks, hashed: the same edit id with another hash is a
/// reuse, not a retry.
pub fn api_content_hash(op: &StateOp, expect: &Expect, cause: Option<&str>) -> String {
    let encoded = serde_json::to_vec(&serde_json::json!({
        "op": op,
        "expect": expect,
        "cause": cause,
    }))
    .unwrap_or_default();
    short_hash(&[&encoded])
}

/// Check what a change asks before it is appended: the key rules, a value
/// JSON carries and the value limit for a `set`, and a version on every API
/// edit. The projection checks again, since only it knows the current value.
pub fn precheck(change: &StateChange) -> Result<(), Refusal> {
    if let Some(key) = change.op.key() {
        validate_state_key(key)?;
    }
    if let StateOp::Set { value, .. } = &change.op {
        let size = value_size(value);
        if size > MAX_STATE_VALUE_BYTES {
            return Err(value_limit_refusal(
                change.op.key().unwrap_or_default(),
                size,
            ));
        }
    }
    if matches!(change.actor, Actor::Api { .. }) && change.expect == Expect::Any {
        return Err(Refusal::new(
            Reason::ExpectVersionRequired,
            "a change from outside a run must name the version it read (expect_version)",
        ));
    }
    if let (
        Actor::Api { .. },
        StateOp::Set {
            ephemeral: true, ..
        },
    ) = (&change.actor, &change.op)
    {
        return Err(Refusal::new(
            Reason::KindEphemeral,
            "an API edit can't set an ephemeral value",
        ));
    }
    Ok(())
}

/// The refusal for a value past the value limit.
pub fn value_limit_refusal(key: &str, size: u64) -> Refusal {
    Refusal::new(
        Reason::ValueLimit,
        format!(
            "the value for {key:?} would be {size} bytes, past the value limit of {MAX_STATE_VALUE_BYTES} bytes"
        ),
    )
}

/// Build the `instance.state_change` for a change on the instance's inbox.
pub fn state_change_record(
    project_id: &str,
    inbox_run_id: &str,
    change: &StateChange,
    now_ns: i64,
) -> Result<crate::types::Record, crate::instance::InstanceError> {
    if crate::instance_placement::parse_inbox_run_id(inbox_run_id).is_none() {
        return Err(crate::instance::InstanceError::Invalid(
            "a state change must go on an instance's inbox".into(),
        ));
    }
    let data = serde_json::to_vec(change)
        .map_err(|error| crate::instance::InstanceError::Encoding(error.to_string()))?;
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: INSTANCE_STATE_CHANGE_EVENT.to_string(),
        data: data.into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: std::collections::HashMap::from([(
            META_INSTANCE_STATE_CHANGE_ID.to_string(),
            change.change_id.clone(),
        )]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// Build the `instance.state_reads` for a run's pending reads.
pub fn state_reads_record(
    project_id: &str,
    inbox_run_id: &str,
    reads: &StateReads,
    now_ns: i64,
) -> Result<crate::types::Record, crate::instance::InstanceError> {
    if crate::instance_placement::parse_inbox_run_id(inbox_run_id).is_none() {
        return Err(crate::instance::InstanceError::Invalid(
            "kept reads must go on an instance's inbox".into(),
        ));
    }
    let data = serde_json::to_vec(reads)
        .map_err(|error| crate::instance::InstanceError::Encoding(error.to_string()))?;
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: INSTANCE_STATE_READS_EVENT.to_string(),
        data: data.into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: Default::default(),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// The instance inbox a run's change goes on, from the run as projected.
pub fn run_inbox(
    run_id: &str,
    run_metadata: &std::collections::HashMap<String, String>,
) -> Result<String, crate::instance::InstanceError> {
    if !crate::instance_placement::is_instance_run_id(run_id) {
        return Err(crate::instance::InstanceError::Invalid(
            "only an agent instance's run has durable state".into(),
        ));
    }
    run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .filter(|inbox| crate::instance_placement::parse_inbox_run_id(inbox).is_some())
        .cloned()
        .ok_or_else(|| crate::instance::InstanceError::Invalid("the run names no instance".into()))
}

// ---------------------------------------------------------------------------
// What the projection stores
// ---------------------------------------------------------------------------

/// The taint label a value keeps. Slice 1 writes `unknown` for a run's write
/// and `trusted` for an API edit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Label {
    Trusted,
    Untrusted,
    Unknown,
}

impl Label {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trusted => "trusted",
            Self::Untrusted => "untrusted",
            Self::Unknown => "unknown",
        }
    }
}

/// The instance's state as a whole. Absent is version 0 with no values.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateMeta {
    pub generation: u64,
    pub state_version: u64,
    pub total_bytes: u64,
}

/// A key's current value, durable or ephemeral.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredValue {
    pub value: serde_json::Value,
    /// The value version; `None` for an ephemeral value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_version: Option<u64>,
    pub label: Label,
    pub size: u64,
    /// For a value under `outside/`, the key the run named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub named_key: Option<String>,
    pub model_proposed: bool,
}

/// One entry in the change log. It holds no values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogEntry {
    pub version: u64,
    pub keys: Vec<String>,
    pub actor: Actor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    /// The record's own timestamp, for display only.
    pub at_ns: i64,
    pub model_proposed: bool,
    pub offset: u64,
}

impl LogEntry {
    pub fn edit_id(&self) -> Option<&str> {
        match &self.actor {
            Actor::Api { edit_id, .. } => Some(edit_id),
            Actor::Run { .. } => None,
        }
    }
}

/// What the projection keeps for a run of the instance.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunStateMeta {
    /// Changes the run made, durable and ephemeral.
    pub changes: u64,
    /// The instance's state version when the run's start was applied. Only a
    /// run stamped durable has one; it never changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starting_version: Option<u64>,
    /// The ids of the items the run took: its changes' cause.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cause: Vec<String>,
}

/// How many reads a run has kept, and their answers' bytes, so the fold
/// can hold a run to its kept-reads limits without counting its keyspace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptReadsCount {
    pub reads: u64,
    pub bytes: u64,
}

/// How many durable keys the instance holds, kept beside its meta so the key
/// limit is checked without counting them. An instance whose state predates
/// it is counted once, on its first change that adds or removes a key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateKeyCount {
    pub keys: u64,
}

impl RunStateMeta {
    /// The cause a run's change records: the items it took.
    pub fn cause_text(&self) -> Option<String> {
        (!self.cause.is_empty()).then(|| format!("items:{}", self.cause.join(",")))
    }
}

/// How a change was decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeOutcome {
    Applied,
    Unchanged,
    Conflict,
    Refused,
}

/// A change's result, kept under its change id so a retry answers the same.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeResult {
    pub outcome: ChangeOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<Reason>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_version: Option<u64>,
    pub state_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_version: Option<u64>,
    #[serde(default)]
    pub ephemeral: bool,
    pub offset: u64,
}

impl ChangeResult {
    pub fn refused(key: &str, refusal: Refusal, state_version: u64, offset: u64) -> Self {
        let outcome = if refusal.reason.is_conflict() {
            ChangeOutcome::Conflict
        } else {
            ChangeOutcome::Refused
        };
        Self {
            outcome,
            reason: Some(refusal.reason),
            message: refusal.message,
            key: key.to_string(),
            value_version: None,
            state_version,
            current_version: None,
            ephemeral: false,
            offset,
        }
    }
}

/// An API edit's stored result, with the hash of what it asked.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredEdit {
    pub content_hash: String,
    pub result: ChangeResult,
}

/// Where in the store one piece of an instance's state lives.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum InstanceStateSlot {
    Meta,
    /// A key's current durable value.
    Value(String),
    /// A change-log entry by state version.
    Log(u64),
    /// That `key` changed at `version`, for history by key.
    KeyLog(String, u64),
    /// Something kept for one run until it ends.
    Run(String, RunSlot),
    /// An API edit's result by edit id.
    Edit(String),
    /// How many durable keys the instance holds: [`StateKeyCount`].
    KeyCount,
}

/// What a run's keyspace holds.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RunSlot {
    Meta,
    /// An ephemeral value by key.
    Ephemeral(String),
    /// A change's result by change id.
    Change(String),
    /// A kept read's answer by read id.
    Read(String),
    /// How many reads the run kept: [`KeptReadsCount`].
    ReadsKept,
}

/// A range of one instance's state, scanned in key order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstanceStateScan {
    /// Durable values whose key starts with `prefix`, after `after`.
    Values {
        prefix: String,
        after: Option<String>,
    },
    /// Change-log entries, newest first, before `before`.
    Log { before: Option<u64> },
    /// The versions `key` changed at, newest first, before `before`.
    KeyLog { key: String, before: Option<u64> },
    /// A run's ephemeral values whose key starts with `prefix`.
    RunEphemeral { run_id: String, prefix: String },
    /// Every slot kept for a run, to delete them when the run ends. Keys
    /// only: each row's bytes are empty, so a run that kept many large reads
    /// doesn't load them all at once just to delete them.
    Run { run_id: String },
}

/// The read side of a scan: each entry's slot and stored bytes.
pub type InstanceStateRows = Vec<(InstanceStateSlot, Vec<u8>)>;

mod base64_bytes {
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_kept_read_is_measured_as_its_json_encoding() {
        for (read_id, len) in [
            ("a/state:get:k:0", 0),
            ("q\"uote\u{1}", 1),
            ("x", 1_000_001),
        ] {
            let read = KeptRead {
                read_id: read_id.into(),
                result: vec![9; len],
            };
            let json = serde_json::to_vec(&read).unwrap();
            assert_eq!(read.journalled_bytes(), json.len() + 1, "{read_id:?} {len}");
        }
    }
    use crate::instance_placement::{inbox_run_id, InstanceIdentity};

    fn inbox() -> String {
        let identity = InstanceIdentity::new("p", "production", "support", "u_1", 1).unwrap();
        inbox_run_id(&identity, 3, 8).unwrap()
    }

    fn run_change(op: StateOp) -> StateChange {
        StateChange {
            change_id: run_change_id("run-1", "act/state:set:notes:h:0"),
            op,
            expect: Expect::Any,
            actor: Actor::Run {
                run_id: "run-1".into(),
                step_key: "act/state:set:notes:h:0".into(),
                tool_step: None,
                model_proposed: false,
            },
            cause: None,
            generation: 1,
            content_hash: None,
            reads: Vec::new(),
        }
    }

    #[test]
    fn key_rules_refuse_and_name_the_rule() {
        for good in ["notes", "orders/1", "issues/I-2717", "a.b_c-d/e.json"] {
            assert_eq!(validate_state_key(good), Ok(()), "{good}");
        }
        let long = "k".repeat(MAX_STATE_KEY_BYTES + 1);
        for (bad, says) in [
            ("", "empty"),
            (long.as_str(), "at most 200 bytes"),
            ("a b", "letters, digits"),
            ("ü", "letters, digits"),
            ("a//b", "segment"),
            ("/a", "segment"),
            ("a/", "segment"),
            ("a/./b", "segment"),
            ("../a", "segment"),
        ] {
            let refusal = validate_state_key(bad).unwrap_err();
            assert_eq!(refusal.reason, Reason::KeyRule, "{bad:?}");
            assert!(
                refusal.message.contains(says),
                "{bad:?}: {}",
                refusal.message
            );
        }
        assert_eq!(validate_state_key(&"k".repeat(MAX_STATE_KEY_BYTES)), Ok(()));
    }

    #[test]
    fn no_change_creates_a_key_under_outside() {
        assert!(is_outside_key("outside/abc"));
        assert!(!is_outside_key("notes/outside/abc"));
        assert_eq!(outside_refusal("outside/x").reason, Reason::ReservedPrefix);
    }

    #[test]
    fn a_value_past_the_limit_is_refused_naming_key_and_limit() {
        let big = serde_json::Value::String("x".repeat(MAX_STATE_VALUE_BYTES as usize));
        let refusal = precheck(&run_change(StateOp::Set {
            key: "notes".into(),
            value: big,
            ephemeral: true,
        }))
        .unwrap_err();
        assert_eq!(refusal.reason, Reason::ValueLimit);
        assert_eq!(refusal.reason.limit(), Some("value_limit"));
        assert!(refusal.message.contains("\"notes\""));
        assert!(refusal.message.contains("65536"));
    }

    #[test]
    fn an_api_edit_without_a_version_is_refused() {
        let mut change = run_change(StateOp::Delete {
            key: "notes".into(),
        });
        change.actor = Actor::Api {
            caller: "user-1".into(),
            edit_id: "e1".into(),
        };
        assert_eq!(
            precheck(&change).unwrap_err().reason,
            Reason::ExpectVersionRequired
        );
        change.expect = Expect::New;
        assert_eq!(precheck(&change), Ok(()));
    }

    #[test]
    fn change_ids_are_one_per_step_and_one_per_edit() {
        assert_eq!(run_change_id("r", "s"), run_change_id("r", "s"));
        assert_ne!(run_change_id("r", "s"), run_change_id("r", "t"));
        assert_ne!(run_change_id("r", "s"), run_change_id("q", "s"));
        // The separator keeps ("ab", "c") apart from ("a", "bc").
        assert_ne!(run_change_id("ab", "c"), run_change_id("a", "bc"));
        let key = InstanceKey {
            project_id: "p".into(),
            environment_id: "e".into(),
            agent_name: "a".into(),
            inbox_key: "k".into(),
        };
        let other = InstanceKey {
            inbox_key: "j".into(),
            ..key.clone()
        };
        assert_eq!(api_change_id(&key, "e1"), api_change_id(&key, "e1"));
        assert_ne!(api_change_id(&key, "e1"), api_change_id(&other, "e1"));
    }

    #[test]
    fn a_reused_edit_id_hashes_its_content() {
        let set = |value: i64| StateOp::Set {
            key: "k".into(),
            value: serde_json::json!(value),
            ephemeral: false,
        };
        assert_eq!(
            api_content_hash(&set(1), &Expect::New, None),
            api_content_hash(&set(1), &Expect::New, None)
        );
        assert_ne!(
            api_content_hash(&set(1), &Expect::New, None),
            api_content_hash(&set(2), &Expect::New, None)
        );
        assert_ne!(
            api_content_hash(&set(1), &Expect::New, None),
            api_content_hash(&set(1), &Expect::Version(1), None)
        );
    }

    #[test]
    fn the_record_goes_on_the_inbox_and_round_trips() {
        let mut change = run_change(StateOp::Edit {
            key: "notes".into(),
            old_text: "a".into(),
            new_text: "b".into(),
        });
        change.reads = vec![KeptRead {
            read_id: "act/state:get:notes:0".into(),
            result: vec![1, 2, 3],
        }];
        let record = state_change_record("p", &inbox(), &change, 7).unwrap();
        assert_eq!(record.run_id, inbox());
        assert_eq!(record.event_type, INSTANCE_STATE_CHANGE_EVENT);
        assert_eq!(
            record.metadata.get(META_INSTANCE_STATE_CHANGE_ID),
            Some(&change.change_id)
        );
        let back: StateChange = serde_json::from_slice(&record.data).unwrap();
        assert_eq!(back, change);
        assert!(state_change_record("p", "run-1", &change, 7).is_err());
    }

    // A retried step must not append a second change while the instance's
    // partition is behind: the journal keeps one per change id, and the
    // first writer wins even when the retry carries other reads.
    #[test]
    fn a_repeated_step_takes_the_same_journal_slot() {
        use crate::journal_contract::{record_idempotency_key, validate_idempotent_duplicate};
        let change = run_change(StateOp::Set {
            key: "notes".into(),
            value: serde_json::json!("a"),
            ephemeral: false,
        });
        let first = state_change_record("p", &inbox(), &change, 1).unwrap();
        let slot = record_idempotency_key(&first);
        assert!(slot.is_some());
        let mut retry = change.clone();
        retry.reads.push(KeptRead {
            read_id: "r".into(),
            result: vec![],
        });
        let retry = state_change_record("p", &inbox(), &retry, 2).unwrap();
        assert_eq!(record_idempotency_key(&retry), slot);
        validate_idempotent_duplicate(&first, &retry).unwrap();
        let mut other = change.clone();
        other.change_id = run_change_id("run-1", "act/state:set:notes:h:1");
        let other = state_change_record("p", &inbox(), &other, 1).unwrap();
        assert_ne!(record_idempotency_key(&other), slot);
    }

    #[test]
    fn the_mode_is_run_by_default_and_refuses_unknown_values() {
        assert_eq!(
            InstanceStateMode::from_value(None),
            Ok(InstanceStateMode::Run)
        );
        assert_eq!(
            InstanceStateMode::from_value(Some("")),
            Ok(InstanceStateMode::Run)
        );
        assert_eq!(
            InstanceStateMode::from_value(Some("run")),
            Ok(InstanceStateMode::Run)
        );
        assert_eq!(
            InstanceStateMode::from_value(Some(" durable ")),
            Ok(InstanceStateMode::Durable)
        );
        // `labelled` is slice 3's; until then it stops startup.
        assert!(InstanceStateMode::from_value(Some("labelled")).is_err());
        assert!(InstanceStateMode::from_value(Some("true")).is_err());
    }

    #[test]
    fn a_runs_actor_names_its_tool_step_inside_a_tool_call() {
        let actor = Actor::Run {
            run_id: "r".into(),
            step_key: "tool:call_1/state:set:k:h:0".into(),
            tool_step: Some("tool:call_1".into()),
            model_proposed: true,
        };
        assert_eq!(actor.display(), "run:r/tool:call_1");
        assert!(actor.model_proposed());
        let api = Actor::Api {
            caller: "user-9".into(),
            edit_id: "e".into(),
        };
        assert_eq!(api.display(), "api:user-9");
        assert!(!api.model_proposed());
    }
}
