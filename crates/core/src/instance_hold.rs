//! Holding an ingress event for an instance whose inbox is full.
//!
//! A provider that doesn't redeliver, such as GitHub, would lose an event the
//! instance refuses for now. So ingress keeps the refused item as a timer on
//! the instance's inbox, due at once: the timer poller holds it while the
//! inbox is full and appends the item, unchanged, once there is room. The item
//! keeps its item id and source id, so it is accepted once however often it is
//! held or retried. A hold still waiting after 30 days is expired with a
//! record instead.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use crate::instance::{InboxItem, InstanceError, INBOX_ITEM_EVENT};
use crate::types::{Offset, Record};

/// The key of a held item in a timer's schedule payload.
pub const HELD_ITEM_PAYLOAD_KEY: &str = "held_item";

/// How long a hold waits for room before it is discarded: 30 days, the
/// retention EVT-39 plans for the quarantine list, which keeps none yet.
pub const HOLD_RETENTION_NS: i64 = 30 * 24 * 60 * 60 * 1_000_000_000;

/// What a hold timer delivers when it fires: the item as ingress would have
/// appended it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldItem {
    /// The `inbox.item` payload, content included.
    pub item: serde_json::Value,
    /// The item record's metadata: its source id, route and run template.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    /// When ingress first held it.
    pub held_at_ns: i64,
}

impl HeldItem {
    /// The held item a stored timer's schedule payload carries, if any.
    pub fn from_schedule_payload(schedule_payload: &[u8]) -> Option<Self> {
        let mut payload = serde_json::from_slice::<serde_json::Value>(schedule_payload).ok()?;
        serde_json::from_value(payload.get_mut(HELD_ITEM_PAYLOAD_KEY)?.take()).ok()
    }

    /// Whether it has waited out the retention.
    pub fn expired(&self, now_ns: i64) -> bool {
        now_ns.saturating_sub(self.held_at_ns) >= HOLD_RETENTION_NS
    }
}

/// A hold's timer id. The item id is derived from the instance's inbox and
/// the event's source id, so a redelivery lands on the same hold while two
/// agents' holds for one delivery stay apart.
pub fn hold_timer_id(item_id: &str) -> String {
    format!("hold-{item_id}")
}

/// Turn a refused `inbox.item` into its hold: a `timer.scheduled` on the same
/// inbox, due at `now_ns`.
pub fn hold_timer_record(item: &Record, now_ns: i64) -> Result<Record, InstanceError> {
    if item.event_type != INBOX_ITEM_EVENT
        || crate::instance_placement::parse_inbox_run_id(&item.run_id).is_none()
    {
        return Err(InstanceError::Invalid(
            "only an inbox item can be held".into(),
        ));
    }
    let payload: serde_json::Value = serde_json::from_slice(&item.data)
        .map_err(|error| InstanceError::Invalid(format!("held item: {error}")))?;
    let parsed: InboxItem = serde_json::from_value(payload.clone())
        .map_err(|error| InstanceError::Invalid(format!("held item: {error}")))?;
    let timer_id = hold_timer_id(&parsed.item_id);
    let held = HeldItem {
        item: payload,
        metadata: item
            .metadata
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        held_at_ns: now_ns,
    };
    let data = serde_json::to_vec(&serde_json::json!({
        "fire_at_ns": now_ns,
        "schedule_payload": { HELD_ITEM_PAYLOAD_KEY: held },
    }))
    .map_err(|error| InstanceError::Encoding(error.to_string()))?;
    Ok(Record {
        offset: Offset::ZERO,
        project_id: item.project_id.clone(),
        run_id: item.run_id.clone(),
        event_type: "timer.scheduled".to_string(),
        data: data.into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: item.correlation_id.clone(),
        parent_event_id: None,
        metadata: HashMap::from([
            ("timer_id".to_string(), timer_id),
            ("timer_key".to_string(), format!("hold:{}", parsed.item_id)),
            ("schedule_type".to_string(), "absolute".to_string()),
            (
                crate::journal_contract::META_HELD_ITEM_ID.to_string(),
                parsed.item_id,
            ),
        ]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// The `inbox.item` a hold appends when it fires, in the same append as its
/// `timer.fired`: the held item, unchanged.
pub fn held_item_record(
    project_id: &str,
    inbox_run_id: &str,
    held: &HeldItem,
    timestamp_ns: i64,
) -> Result<Record, InstanceError> {
    let item: InboxItem = serde_json::from_value(held.item.clone())
        .map_err(|error| InstanceError::Invalid(format!("held item: {error}")))?;
    item.validate()?;
    Ok(Record {
        offset: Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: INBOX_ITEM_EVENT.to_string(),
        data: serde_json::to_vec(&held.item)
            .map_err(|error| InstanceError::Encoding(error.to_string()))?
            .into(),
        timestamp_ns,
        step_key: None,
        correlation_id: Some(item.item_id.chars().take(8).collect()),
        parent_event_id: None,
        metadata: held
            .metadata
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instance_placement::{inbox_item_id, inbox_run_id, InstanceIdentity};

    fn item_record(agent: &str) -> Record {
        let identity = InstanceIdentity::new("p1", "env-1", agent, "u_123", 1).unwrap();
        let run_id = inbox_run_id(&identity, 0, 1).unwrap();
        let source_id = "/ingress/github/gh-1:d-1";
        let item = InboxItem {
            item_id: inbox_item_id(&run_id, source_id),
            source_id: source_id.to_string(),
            inbox_key: "u_123".to_string(),
            generation: 1,
            conversation_id: "42".to_string(),
            channel: "event".to_string(),
            create_if_absent: false,
        };
        let mut data = serde_json::to_value(&item).unwrap();
        data["content"] = serde_json::json!({"event": {"id": "d-1"}});
        Record {
            offset: Offset::ZERO,
            project_id: "p1".to_string(),
            run_id,
            event_type: INBOX_ITEM_EVENT.to_string(),
            data: serde_json::to_vec(&data).unwrap().into(),
            timestamp_ns: 0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: HashMap::from([
                (
                    crate::journal_contract::META_INBOX_SOURCE_ID.to_string(),
                    source_id.to_string(),
                ),
                ("inbox_sender".to_string(), "provider:github".to_string()),
            ]),
            data_type: "json".to_string(),
            data_checksum: None,
            data_compressed: false,
        }
    }

    #[test]
    fn a_hold_delivers_the_item_unchanged_and_passes_the_journal_contract() {
        let item = item_record("review");
        let timer = hold_timer_record(&item, 5).unwrap();
        assert_eq!(timer.run_id, item.run_id);
        crate::journal_contract::validate_append_records(std::slice::from_ref(&timer)).unwrap();

        let schedule: serde_json::Value = serde_json::from_slice(&timer.data).unwrap();
        let held = HeldItem::from_schedule_payload(
            &serde_json::to_vec(&schedule["schedule_payload"]).unwrap(),
        )
        .unwrap();
        assert_eq!(held.held_at_ns, 5);
        let delivered = held_item_record("p1", &item.run_id, &held, 9).unwrap();
        assert_eq!(delivered.data, item.data);
        assert_eq!(delivered.metadata, item.metadata);
        crate::journal_contract::validate_append_records(std::slice::from_ref(&delivered)).unwrap();
    }

    // EVT-34 and EVT-76: two agents' holds for one delivery are kept apart,
    // and a redelivery lands on the same hold, which keeps its first time.
    #[test]
    fn two_agents_holds_for_one_delivery_are_kept_apart() {
        let review = hold_timer_record(&item_record("review"), 5).unwrap();
        let notes = hold_timer_record(&item_record("notes"), 5).unwrap();
        assert_ne!(review.metadata["timer_id"], notes.metadata["timer_id"]);

        let redelivered = hold_timer_record(&item_record("review"), 7).unwrap();
        assert_eq!(
            review.metadata["timer_id"],
            redelivered.metadata["timer_id"]
        );
        assert_eq!(
            crate::journal_contract::record_idempotency_validation_fingerprint(&review),
            crate::journal_contract::record_idempotency_validation_fingerprint(&redelivered),
        );
    }

    #[test]
    fn a_hold_expires_after_the_retention() {
        let held = HeldItem {
            item: serde_json::Value::Null,
            metadata: BTreeMap::new(),
            held_at_ns: 1,
        };
        assert!(!held.expired(HOLD_RETENTION_NS));
        assert!(held.expired(HOLD_RETENTION_NS + 1));
    }
}
