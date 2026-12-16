//! An agent instance's dead-letter queue: the events of runs that failed for
//! good, or that the run time limit or the run cost cap ended, kept beside the
//! instance until someone retries or discards them, or their retention ends.
//!
//! A run that starts while dead letters are on keeps its events' stored
//! content until it ends. At its end the content is either deleted, when the
//! events are done, or kept where it is with a dead-letter entry beside it.
//! The entry is small; the event itself is never copied.

use serde::{Deserialize, Serialize};

/// The leader stamps this on a run's start, so its events' content is kept
/// until the run ends, whatever the flag says later. A start without it is
/// exactly what it was before dead letters existed.
pub const META_INSTANCE_EVENTS_KEPT: &str = "instance_events_kept";

/// The flag that lets the runtime write dead letters: the leader's stamp on
/// starts. Every replica reads the journal the same way whatever its own
/// flag says, so it goes on only once every replica runs a build that reads
/// what it writes.
pub const DEAD_LETTERS_ENABLED_ENV: &str = "AGNT5_INSTANCE_DEAD_LETTERS_ENABLED";

/// How long a dead letter is kept before it is discarded: 30 days.
pub const DEAD_LETTER_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// How long a retry's or discard's decision is kept under its op id, from
/// the first call that used the key: the deduplication window, 7 days, the
/// same window an event's idempotency key has. After it a call made again
/// with that key is a new call.
pub const DEAD_LETTER_OP_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// How many dead letters, and how many kept decisions, one pass of the
/// leader's sweep expires at most. The rest wait for the next pass, so a
/// backlog never makes one pass long.
pub const MAX_EXPIRED_PER_SWEEP: usize = 100;

/// Each journal record ends at most one run, and a run takes fewer events
/// than this, so `offset << ORDER_INDEX_BITS | index` is unique per event and
/// sorts by when the run ended, then by the event's place in the run.
const ORDER_INDEX_BITS: u32 = 12;

/// Where the runtime records why it ended a run, beside the error code: on
/// the ending record, and on the run once projected.
pub const TERMINAL_REASON_META: &str = "terminal_reason";

/// The longest error message an entry keeps. The run keeps the whole one.
pub const MAX_ERROR_MESSAGE_BYTES: usize = 1024;

/// Whether the flag is on: `true`/`false` or `1`/`0`, unset is off, and
/// anything else is an error.
pub fn dead_letters_enabled_from_env() -> Result<bool, String> {
    dead_letters_enabled_from_value(std::env::var(DEAD_LETTERS_ENABLED_ENV).ok().as_deref())
}

pub fn dead_letters_enabled_from_value(value: Option<&str>) -> Result<bool, String> {
    match value.map(str::trim) {
        None | Some("") => Ok(false),
        Some(value) if value.eq_ignore_ascii_case("true") || value == "1" => Ok(true),
        Some(value) if value.eq_ignore_ascii_case("false") || value == "0" => Ok(false),
        Some(other) => Err(format!(
            "{DEAD_LETTERS_ENABLED_ENV} must be true, false, 1 or 0, not {other:?}"
        )),
    }
}

/// Whether a run start was stamped to keep its events.
pub fn events_kept(metadata: &std::collections::HashMap<String, String>) -> bool {
    metadata.get(META_INSTANCE_EVENTS_KEPT).map(String::as_str) == Some("true")
}

/// A dead letter's place in its instance's queue: the journal offset of the
/// record that ended its run, then its index among the run's events.
pub fn dead_letter_order(ended_at_offset: u64, index: usize) -> u64 {
    let index = (index as u64).min((1 << ORDER_INDEX_BITS) - 1);
    (ended_at_offset << ORDER_INDEX_BITS) | index
}

/// Why a run's events went to the dead-letter queue. The limits' names are
/// the run's `terminal_reason`, so the queue and the run say the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadLetterReason {
    /// The run failed after its last attempt.
    RunFailed,
    /// The run's running time reached the run time limit.
    RunTimeLimit,
    /// The run's spend reached its run cost cap.
    RunCostCap,
}

impl DeadLetterReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RunFailed => "run_failed",
            Self::RunTimeLimit => "run_time_limit",
            Self::RunCostCap => "run_cost_cap",
        }
    }
}

/// Why a run that ended left its events undone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetterCause {
    pub reason: DeadLetterReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

impl DeadLetterCause {
    /// Why a run that reached a final status leaves its events undone, or
    /// `None` when they are done: it completed, or was cancelled for any
    /// reason but its cost cap. A failure is always final here, since one
    /// with attempts left is a retry, not an end.
    pub fn of_ended_run(
        status: &str,
        terminal_reason: Option<&str>,
        error_code: &str,
        error_message: &str,
    ) -> Option<Self> {
        let reason = match (status, terminal_reason) {
            ("cancelled", Some("run_cost_cap")) | ("failed", Some("run_cost_cap")) => {
                DeadLetterReason::RunCostCap
            }
            ("failed", Some("run_time_limit")) => DeadLetterReason::RunTimeLimit,
            ("failed", _) => DeadLetterReason::RunFailed,
            _ => return None,
        };
        let non_empty = |value: &str| (!value.is_empty()).then(|| value.to_string());
        Some(Self {
            reason,
            error_code: non_empty(error_code),
            error_message: non_empty(truncate(error_message, MAX_ERROR_MESSAGE_BYTES)),
        })
    }
}

fn truncate(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// What a dead letter shows of its event, read from the event's stored inbox
/// item when its run ends.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptEvent {
    pub item_id: String,
    /// The id the caller gave the event, or the one the gateway picked: the
    /// id the API names it by.
    pub event_id: String,
    pub thread_id: String,
    pub channel: String,
}

impl KeptEvent {
    /// The event as its stored item describes it. An item whose content
    /// can't be read is named by its item id.
    pub fn of(item_id: &str, stored: Option<&crate::instance::StoredInboxItem>) -> Self {
        match stored {
            Some(stored) => Self {
                item_id: item_id.to_string(),
                event_id: stored.item.source_id.clone(),
                thread_id: stored.item.conversation_id.clone(),
                channel: stored.item.channel.clone(),
            },
            None => Self {
                item_id: item_id.to_string(),
                event_id: item_id.to_string(),
                ..Self::default()
            },
        }
    }
}

/// One dead-lettered event, as the store keeps it beside its instance, by
/// its event id. The event's content and metadata stay in its stored inbox
/// item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetterEntry {
    #[serde(flatten)]
    pub event: KeptEvent,
    /// The run whose end dead-lettered it.
    pub run_id: String,
    #[serde(flatten)]
    pub cause: DeadLetterCause,
    /// When the record that ended the run was written.
    pub dead_lettered_at_ms: i64,
    /// Its place in the queue: see [`dead_letter_order`].
    pub order: u64,
}

impl DeadLetterEntry {
    /// When its retention ends.
    pub fn expires_at_ms(&self) -> i64 {
        self.dead_lettered_at_ms
            .saturating_add(DEAD_LETTER_RETENTION_MS)
    }

    /// What `event.dead_letter_expired` tells the project (INB-65): the
    /// agent, the instance's key kind, key and generation, the event and its
    /// thread, the run that failed and why, and when the event was
    /// dead-lettered and discarded. The key kind is read from the event's
    /// stored item; an item without one is a user's, as the supervisor reads
    /// it.
    pub fn expired_payload(
        &self,
        identity: &crate::instance_placement::InstanceIdentity,
        stored: Option<&crate::instance::StoredInboxItem>,
        discarded_at_ms: i64,
    ) -> serde_json::Value {
        let key_kind = stored
            .and_then(|stored| {
                stored
                    .run_metadata
                    .get(crate::instance::META_INSTANCE_KEY_KIND)
            })
            .map(String::as_str)
            .filter(|kind| !kind.is_empty())
            .unwrap_or("user");
        let rfc3339 = |at_ms: i64| {
            chrono::DateTime::from_timestamp_millis(at_ms)
                .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        };
        serde_json::json!({
            "agent": identity.agent(),
            "key_kind": key_kind,
            "key": identity.inbox_key(),
            // The event's own generation, which outlives a newer instance
            // under the same key.
            "generation": stored.map_or(identity.generation(), |stored| stored.item.generation),
            "event_id": self.event.event_id,
            "thread_id": self.event.thread_id,
            "run_id": self.run_id,
            "reason": self.cause.reason.as_str(),
            "error_code": self.cause.error_code,
            "error_message": self.cause.error_message,
            "dead_lettered_at": rfc3339(self.dead_lettered_at_ms),
            "discarded_at": rfc3339(discarded_at_ms),
        })
    }
}

/// The customer's backend asked to retry a dead letter: its event goes back
/// to waiting, as the same event.
pub const DEAD_LETTER_RETRY_EVENT: &str = "instance.dead_letter_retry";
/// The customer's backend asked to discard a dead letter: its entry and its
/// content go, and this record is its discarded outcome.
pub const DEAD_LETTER_DISCARD_EVENT: &str = "instance.dead_letter_discard";

/// What a retry or discard record carries. The instance is the inbox the
/// record is on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetterOp {
    /// Names the call, so the same call made twice is decided once: see
    /// [`dead_letter_op_id`].
    pub op_id: String,
    /// The dead letter's event id, as the API names it.
    pub event_id: String,
    /// Set only on the discard the leader's sweep appends when a dead
    /// letter's retention ends. A call through the API never carries it, so
    /// its records keep the bytes they had.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<DiscardReason>,
}

/// Why the runtime, not a caller, discarded a dead letter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscardReason {
    /// Its retention ended (INB-65).
    Expired,
}

/// What the projection decided for one retry or discard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadLetterOpOutcome {
    Retried,
    Discarded,
    /// The instance has no dead letter with that event id: never had, or it
    /// was already retried, discarded or expired.
    NotFound,
    /// A retry, refused because the instance's inbox holds its waiting limit.
    /// Nothing changed.
    InboxFull,
}

impl DeadLetterOpOutcome {
    /// Whether the call made again must get the same answer. A full inbox is
    /// a passing state, so it is never kept: the same call made once the
    /// inbox has drained is decided again, or a caller retrying a 429 with
    /// its key would get 429 for good. Builds before this kept it, and a kept
    /// one is decided again too.
    pub fn is_final(self) -> bool {
        !matches!(self, Self::InboxFull)
    }
}

/// A retry's or discard's decision, kept under its op id for the call that
/// waits for it and for that call made again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDeadLetterOp {
    /// [`DEAD_LETTER_RETRY_EVENT`] or [`DEAD_LETTER_DISCARD_EVENT`].
    pub event_type: String,
    pub event_id: String,
    pub outcome: DeadLetterOpOutcome,
    /// When the record with this op id was decided, which starts the key's
    /// window. `None` on a decision kept before decisions expired, which has
    /// no place in the retention index either.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_decided_at_ms: Option<i64>,
}

impl StoredDeadLetterOp {
    /// When the decision is forgotten, if it ever is.
    pub fn expires_at_ms(&self) -> Option<i64> {
        self.first_decided_at_ms
            .map(|first| first.saturating_add(DEAD_LETTER_OP_RETENTION_MS))
    }
}

/// The leader's record that forgets an instance's decisions whose window
/// has passed. The projection deletes only those still past it at the
/// record's time, so a repeated or late record changes nothing more.
pub const DEAD_LETTER_OPS_EXPIRED_EVENT: &str = "instance.dead_letter_ops_expired";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpiredDeadLetterOps {
    pub op_ids: Vec<String>,
}

/// The op id of the sweep's discard of a dead letter: it follows the event
/// and when its retention ends, so a repeated sweep appends the same bytes,
/// and a dead letter of the same event after a retry gets another.
pub fn dead_letter_expiry_op_id(event_id: &str, expires_at_ms: i64) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update((event_id.len() as u64).to_be_bytes());
    hasher.update(event_id.as_bytes());
    hasher.update(expires_at_ms.to_be_bytes());
    let digest: String = hasher
        .finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("deadletterexpiry-{digest}")
}

/// The op id of a retry or discard through the API: the same instance, call
/// and `Idempotency-Key` give the same id, so a call made again finds the
/// first one's decision instead of being decided again.
pub fn dead_letter_op_id(inbox_run_id: &str, event_type: &str, idempotency_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for part in [inbox_run_id, event_type, idempotency_key] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    let digest: String = hasher
        .finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("deadletterop-{digest}")
}

/// The retry or discard record for `op`, on the instance's inbox.
pub fn dead_letter_op_record(
    project_id: &str,
    inbox_run_id: &str,
    event_type: &str,
    op: &DeadLetterOp,
) -> Result<crate::types::Record, crate::instance::InstanceError> {
    inbox_record(project_id, inbox_run_id, event_type, op)
}

/// The sweep's record forgetting `expired`'s decisions, on the instance's
/// inbox.
pub fn dead_letter_ops_expired_record(
    project_id: &str,
    inbox_run_id: &str,
    expired: &ExpiredDeadLetterOps,
) -> Result<crate::types::Record, crate::instance::InstanceError> {
    inbox_record(
        project_id,
        inbox_run_id,
        DEAD_LETTER_OPS_EXPIRED_EVENT,
        expired,
    )
}

fn inbox_record(
    project_id: &str,
    inbox_run_id: &str,
    event_type: &str,
    data: &impl Serialize,
) -> Result<crate::types::Record, crate::instance::InstanceError> {
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: event_type.to_string(),
        data: serde_json::to_vec(data)
            .map_err(|error| crate::instance::InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns: 0,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: std::collections::HashMap::new(),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reason(status: &str, terminal_reason: Option<&str>) -> Option<DeadLetterReason> {
        DeadLetterCause::of_ended_run(status, terminal_reason, "", "").map(|cause| cause.reason)
    }

    #[test]
    fn only_a_failure_or_the_cost_cap_dead_letters_a_runs_events() {
        assert_eq!(reason("failed", None), Some(DeadLetterReason::RunFailed));
        assert_eq!(
            reason("failed", Some("run_time_limit")),
            Some(DeadLetterReason::RunTimeLimit)
        );
        assert_eq!(
            reason("cancelled", Some("run_cost_cap")),
            Some(DeadLetterReason::RunCostCap)
        );
        assert_eq!(reason("completed", None), None);
        assert_eq!(reason("cancelled", None), None);
        assert_eq!(reason("cancelled", Some("run_time_limit")), None);
    }

    #[test]
    fn an_entry_keeps_the_error_cut_to_a_kilobyte_on_a_character_boundary() {
        let message = "é".repeat(MAX_ERROR_MESSAGE_BYTES);
        let cause = DeadLetterCause::of_ended_run("failed", None, "BOOM", &message).unwrap();
        let kept = cause.error_message.unwrap();
        assert!(kept.len() <= MAX_ERROR_MESSAGE_BYTES);
        assert!(message.starts_with(&kept));
        assert_eq!(cause.error_code.as_deref(), Some("BOOM"));
    }

    #[test]
    fn orders_sort_by_the_ending_record_then_the_events_place() {
        assert!(dead_letter_order(10, 0) < dead_letter_order(10, 1));
        assert!(dead_letter_order(10, 4000) < dead_letter_order(11, 0));
    }

    #[test]
    fn the_flag_accepts_true_false_one_and_zero_and_nothing_else() {
        assert_eq!(dead_letters_enabled_from_value(None), Ok(false));
        assert_eq!(dead_letters_enabled_from_value(Some("true")), Ok(true));
        assert_eq!(dead_letters_enabled_from_value(Some("1")), Ok(true));
        assert_eq!(dead_letters_enabled_from_value(Some("false")), Ok(false));
        assert_eq!(dead_letters_enabled_from_value(Some("0")), Ok(false));
        assert!(dead_letters_enabled_from_value(Some("yes")).is_err());
    }

    #[test]
    fn an_entry_round_trips_with_its_cause_flattened() {
        let entry = DeadLetterEntry {
            event: KeptEvent {
                item_id: "item-1".into(),
                event_id: "evt-1".into(),
                thread_id: "api".into(),
                channel: "api".into(),
            },
            run_id: "run-1".into(),
            cause: DeadLetterCause {
                reason: DeadLetterReason::RunTimeLimit,
                error_code: Some("RUN_DEADLINE_EXCEEDED".into()),
                error_message: None,
            },
            dead_lettered_at_ms: 1_000,
            order: dead_letter_order(7, 0),
        };
        let json = serde_json::to_value(&entry).unwrap();
        assert_eq!(json["reason"], "run_time_limit");
        assert_eq!(json["event_id"], "evt-1");
        assert_eq!(
            serde_json::from_value::<DeadLetterEntry>(json).unwrap(),
            entry
        );
        assert_eq!(entry.expires_at_ms(), 1_000 + DEAD_LETTER_RETENTION_MS);
    }

    #[test]
    fn an_op_id_names_one_call_on_one_instance() {
        let id = dead_letter_op_id("inbox-1", DEAD_LETTER_RETRY_EVENT, "key-1");
        assert_eq!(
            id,
            dead_letter_op_id("inbox-1", DEAD_LETTER_RETRY_EVENT, "key-1")
        );
        assert!(id.starts_with("deadletterop-"));
        for other in [
            dead_letter_op_id("inbox-2", DEAD_LETTER_RETRY_EVENT, "key-1"),
            dead_letter_op_id("inbox-1", DEAD_LETTER_DISCARD_EVENT, "key-1"),
            dead_letter_op_id("inbox-1", DEAD_LETTER_RETRY_EVENT, "key-2"),
        ] {
            assert_ne!(id, other);
        }
    }
}
