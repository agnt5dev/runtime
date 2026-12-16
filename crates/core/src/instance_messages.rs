//! What became of an agent instance's messages: each delivery's status, the
//! message's status rolled up from them, and the entry the message fold keeps
//! for the messages API.
//!
//! The fold and the API both read these, so the statuses are decided once,
//! here, from what the delivery work journals: its disposition and reason.

use serde::{Deserialize, Serialize};

/// The reason a message with no delivery is Undeliverable.
pub const NO_DESTINATION: &str = "no_destination";

/// The reason a delivery an operator discarded is Undeliverable: someone
/// chose not to deliver it, so a retry can't help.
pub const DISCARDED: &str = "discarded";

/// How many attempts each delivery keeps, as the delivery work does.
pub const MAX_ATTEMPTS_KEPT: usize = 10;

/// An instance's newest messages, kept whatever their age (OUT-39).
pub const RETAINED_NEWEST: usize = 20;

/// How long an older message stays readable once it has ended: the run
/// history period (OUT-39).
pub const RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// How long a dropped message's id goes on answering that it expired,
/// counted from when it was dropped, which is never before it expired. After
/// that its marker goes, and the id answers as for one never sent (OUT-39).
pub const EXPIRED_ANSWERED_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// The leader's record that runs an idle instance's retention (OUT-39): the
/// fold drops what has expired and forgets what has answered expired long
/// enough, by this record's time, as a new message would. Without it an
/// instance that stops sending would keep its messages' text forever. Only
/// the runtime writes it.
pub const MESSAGES_SWEPT_EVENT: &str = "instance.messages_swept";

/// What a sweep record carries: the due times it read from the partition's
/// sweep index for this instance, so the fold removes exactly those entries
/// and every replica removes the same.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessagesSwept {
    pub due_at_ms: Vec<i64>,
}

/// The sweep record for the instance whose inbox is `inbox_run_id`, written
/// at `now_ms`.
pub fn messages_swept_record(
    project_id: &str,
    inbox_run_id: &str,
    due_at_ms: Vec<i64>,
    now_ms: i64,
) -> crate::types::Record {
    crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.to_string(),
        event_type: MESSAGES_SWEPT_EVENT.to_string(),
        data: serde_json::to_vec(&MessagesSwept { due_at_ms })
            .unwrap_or_default()
            .into(),
        timestamp_ns: now_ms.saturating_mul(1_000_000),
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: std::collections::HashMap::new(),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    }
}

/// A message's or a delivery's status. A delivery is never Partly failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageStatus {
    Queued,
    Sending,
    Delivered,
    Failed,
    Undeliverable,
    PartlyFailed,
}

impl MessageStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Sending => "sending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Undeliverable => "undeliverable",
            Self::PartlyFailed => "partly_failed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [
            Self::Queued,
            Self::Sending,
            Self::Delivered,
            Self::Failed,
            Self::Undeliverable,
            Self::PartlyFailed,
        ]
        .into_iter()
        .find(|status| status.as_str() == value)
    }

    /// Whether nothing more will be attempted until someone retries it.
    pub fn has_ended(self) -> bool {
        !matches!(self, Self::Queued | Self::Sending)
    }
}

/// A rejection that the project fixes by providing its signing key: the
/// delivery is Failed, so retrying it once the key is back delivers it.
/// Any other rejection is the destination's answer, and retrying can't help.
fn is_signing_key_reason(reason: &str) -> bool {
    matches!(
        reason,
        "signing_key_unavailable"
            | "invalid_signing_key"
            | "invalid_signing_key_reference"
            | "invalid webhook signing material"
    )
}

/// A delivery's status, from what its work journals. `None` for a receipt
/// whose history has expired: it says nothing new about the delivery.
pub fn delivery_status(
    disposition: &str,
    reason: Option<&str>,
    attempts: u32,
) -> Option<(MessageStatus, Option<String>)> {
    let reason = reason.map(str::to_string);
    Some(match disposition {
        "delivered" | "accepted" => (MessageStatus::Delivered, None),
        "exhausted" => (
            MessageStatus::Failed,
            reason.or_else(|| Some("retry_budget_exhausted".into())),
        ),
        "rejected" if reason.as_deref().is_some_and(is_signing_key_reason) => {
            (MessageStatus::Failed, reason)
        }
        "rejected" => (
            MessageStatus::Undeliverable,
            reason.or_else(|| Some("destination_rejected".into())),
        ),
        "discarded" => (MessageStatus::Undeliverable, Some(DISCARDED.into())),
        "expired" => return None,
        // Pending: still being attempted, or waiting for its first attempt.
        _ if attempts > 0 => (MessageStatus::Sending, None),
        _ => (MessageStatus::Queued, None),
    })
}

/// A message's status, from its deliveries' (OUT-137). While any delivery
/// hasn't ended, the message is Sending once any delivery has made an
/// attempt, and Queued before that. Once all have ended, it is Delivered if
/// all were delivered, Undeliverable if all were undeliverable, Failed if
/// none was delivered, and Partly failed otherwise. A message with no
/// delivery has no status from them: the caller decides (OUT-136).
pub fn rolled_up_status(deliveries: &[MessageStatus]) -> Option<MessageStatus> {
    if deliveries.is_empty() {
        return None;
    }
    if deliveries.iter().any(|status| !status.has_ended()) {
        let attempted = deliveries
            .iter()
            .any(|status| *status != MessageStatus::Queued);
        return Some(if attempted {
            MessageStatus::Sending
        } else {
            MessageStatus::Queued
        });
    }
    let all = |wanted: MessageStatus| deliveries.iter().all(|status| *status == wanted);
    let delivered = deliveries.contains(&MessageStatus::Delivered);
    Some(if all(MessageStatus::Delivered) {
        MessageStatus::Delivered
    } else if all(MessageStatus::Undeliverable) {
        MessageStatus::Undeliverable
    } else if !delivered {
        MessageStatus::Failed
    } else {
        MessageStatus::PartlyFailed
    })
}

/// One message as the fold keeps it and the API shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageEntry {
    pub message_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub thread_id: String,
    pub recipient: String,
    pub text: String,
    pub sender_run_id: String,
    /// The journal position of the message's record: newest first is
    /// highest first.
    pub order: u64,
    pub created_at_ms: i64,
    pub status: MessageStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<i64>,
    /// The match whose deliveries this message follows: a retry that matches
    /// it again starts a new one, and only that one's deliveries count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deliveries: Vec<MessageDelivery>,
    /// What matching the message again needs from its record, for a retry
    /// of a message no subscription took. Not shown by the API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
}

/// The message's record, as far as a new match needs it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageSource {
    pub inbox_run_id: String,
    /// The record's metadata an event reads: workspace, deployment,
    /// component type and tenant.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub metadata: std::collections::BTreeMap<String, String>,
}

/// The metadata keys of a message's record that [`MessageSource`] keeps.
pub const SOURCE_METADATA_KEYS: [&str; 4] = [
    "workspace_id",
    "deployment_id",
    "component_type",
    "tenant_id",
];

/// One delivery of a message, to one subscription.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageDelivery {
    pub delivery_id: String,
    pub subscription_id: String,
    pub status: MessageStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The newest last, at most [`MAX_ATTEMPTS_KEPT`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attempts: Vec<MessageAttempt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageAttempt {
    pub at_ms: i64,
    pub result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl MessageEntry {
    /// Take the message's status from its deliveries, once its match has
    /// said which deliveries it has. An ended message keeps when it ended,
    /// and the first time any delivery arrived is when it was delivered.
    pub fn roll_up(&mut self, at_ms: i64) {
        let statuses: Vec<MessageStatus> = self
            .deliveries
            .iter()
            .map(|delivery| delivery.status)
            .collect();
        let Some(status) = rolled_up_status(&statuses) else {
            return;
        };
        self.status = status;
        self.reason = if matches!(status, MessageStatus::Queued | MessageStatus::Sending)
            || status == MessageStatus::Delivered
        {
            None
        } else {
            self.deliveries
                .iter()
                .find(|delivery| delivery.status != MessageStatus::Delivered)
                .and_then(|delivery| delivery.reason.clone())
        };
        if self.delivered_at_ms.is_none() && statuses.contains(&MessageStatus::Delivered) {
            self.delivered_at_ms = Some(at_ms);
        }
        self.ended_at_ms = if status.has_ended() {
            Some(self.ended_at_ms.unwrap_or(at_ms))
        } else {
            None
        };
    }

    /// Until when the message stays readable: `None` while it is one of its
    /// instance's newest [`RETAINED_NEWEST`], or hasn't ended (OUT-39).
    pub fn retained_until_ms(&self, among_newest: bool) -> Option<i64> {
        if among_newest {
            return None;
        }
        self.ended_at_ms
            .map(|ended| ended.saturating_add(RETENTION_MS))
    }

    /// Whether the message has expired at `now_ms`: its history is gone.
    pub fn expired(&self, among_newest: bool, now_ms: i64) -> bool {
        self.retained_until_ms(among_newest)
            .is_some_and(|until| until <= now_ms)
    }

    /// Whether a retry can help, and so is allowed (OUT-40, OUT-41): a
    /// Failed or Partly failed message, and an Undeliverable one no
    /// subscription took.
    pub fn retryable(&self) -> bool {
        match self.status {
            MessageStatus::Failed | MessageStatus::PartlyFailed => true,
            MessageStatus::Undeliverable => self.reason.as_deref() == Some(NO_DESTINATION),
            _ => false,
        }
    }

    /// Matched again after a retry: Queued, until the new match says which
    /// deliveries it has.
    pub fn requeue(&mut self) {
        self.status = MessageStatus::Queued;
        self.reason = None;
        self.ended_at_ms = None;
        self.match_id = None;
        self.deliveries.clear();
    }

    /// No subscription took the message: it is Undeliverable at once
    /// (OUT-136).
    pub fn no_destination(&mut self, at_ms: i64) {
        self.deliveries.clear();
        self.status = MessageStatus::Undeliverable;
        self.reason = Some(NO_DESTINATION.into());
        self.ended_at_ms = Some(self.ended_at_ms.unwrap_or(at_ms));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use MessageStatus::*;

    // OUT-159: a delivery an operator discarded is Undeliverable, and a
    // message it leaves Undeliverable `discarded` can't be retried.
    #[test]
    fn a_discarded_delivery_is_undeliverable_and_its_message_isnt_retried() {
        assert_eq!(
            delivery_status("discarded", None, 2),
            Some((Undeliverable, Some(DISCARDED.to_string())))
        );
        let mut entry: MessageEntry = serde_json::from_value(serde_json::json!({
            "message_id": "msg-1", "key": null, "thread_id": "t", "recipient": "u",
            "text": "hi", "sender_run_id": "run", "order": 1, "created_at_ms": 0,
            "status": "queued", "reason": null, "delivered_at_ms": null,
            "ended_at_ms": null, "match_id": "match-1",
            "deliveries": [{"delivery_id": "d-1", "subscription_id": "s",
                            "status": "undeliverable", "reason": DISCARDED, "attempts": []}],
        }))
        .unwrap();
        entry.roll_up(5);
        assert_eq!(entry.status, Undeliverable);
        assert_eq!(entry.reason.as_deref(), Some(DISCARDED));
        assert!(!entry.retryable());
    }

    #[test]
    fn each_disposition_maps_to_its_status() {
        // A disposition, its reason and attempts, and the status they make.
        type Case = (
            &'static str,
            Option<&'static str>,
            u32,
            Option<(MessageStatus, Option<&'static str>)>,
        );
        let cases: &[Case] = &[
            ("pending", None, 0, Some((Queued, None))),
            (
                "pending",
                Some("waiting_for_earlier_message"),
                0,
                Some((Queued, None)),
            ),
            (
                "pending",
                Some("delivery_unacknowledged"),
                2,
                Some((Sending, None)),
            ),
            ("delivered", None, 1, Some((Delivered, None))),
            ("accepted", None, 1, Some((Delivered, None))),
            (
                "exhausted",
                Some("retry_budget_exhausted"),
                5,
                Some((Failed, Some("retry_budget_exhausted"))),
            ),
            (
                "rejected",
                Some("signing_key_unavailable"),
                1,
                Some((Failed, Some("signing_key_unavailable"))),
            ),
            (
                "rejected",
                Some("invalid_signing_key"),
                1,
                Some((Failed, Some("invalid_signing_key"))),
            ),
            (
                "rejected",
                Some("invalid_signing_key_reference"),
                1,
                Some((Failed, Some("invalid_signing_key_reference"))),
            ),
            (
                "rejected",
                Some("invalid webhook signing material"),
                1,
                Some((Failed, Some("invalid webhook signing material"))),
            ),
            (
                "rejected",
                Some("destination rejected delivery"),
                1,
                Some((Undeliverable, Some("destination rejected delivery"))),
            ),
            (
                "rejected",
                Some("destination address is not allowed"),
                1,
                Some((Undeliverable, Some("destination address is not allowed"))),
            ),
            (
                "rejected",
                Some("delivery body exceeds limit"),
                1,
                Some((Undeliverable, Some("delivery body exceeds limit"))),
            ),
            (
                "rejected",
                None,
                1,
                Some((Undeliverable, Some("destination_rejected"))),
            ),
            ("discarded", None, 3, Some((Undeliverable, Some(DISCARDED)))),
            ("expired", None, 1, None),
        ];
        for (disposition, reason, attempts, want) in cases {
            let want = want.map(|(status, reason)| (status, reason.map(str::to_string)));
            assert_eq!(
                delivery_status(disposition, *reason, *attempts),
                want,
                "{disposition} {reason:?}"
            );
        }
    }

    #[test]
    fn the_rolled_up_status_follows_its_deliveries() {
        let cases: &[(&[MessageStatus], Option<MessageStatus>)] = &[
            (&[], None),
            (&[Queued], Some(Queued)),
            (&[Sending], Some(Sending)),
            (&[Delivered], Some(Delivered)),
            (&[Failed], Some(Failed)),
            (&[Undeliverable], Some(Undeliverable)),
            (&[Queued, Queued], Some(Queued)),
            (&[Queued, Sending], Some(Sending)),
            (&[Queued, Delivered], Some(Sending)),
            (&[Failed, Queued], Some(Sending)),
            (&[Delivered, Delivered], Some(Delivered)),
            (&[Undeliverable, Undeliverable], Some(Undeliverable)),
            (&[Failed, Undeliverable], Some(Failed)),
            (&[Failed, Failed], Some(Failed)),
            (&[Delivered, Failed], Some(PartlyFailed)),
            (&[Delivered, Undeliverable], Some(PartlyFailed)),
            (&[Delivered, Failed, Undeliverable], Some(PartlyFailed)),
        ];
        for (deliveries, want) in cases {
            assert_eq!(rolled_up_status(deliveries), *want, "{deliveries:?}");
        }
    }

    fn entry() -> MessageEntry {
        MessageEntry {
            message_id: "msg-1".into(),
            key: None,
            thread_id: "thread".into(),
            recipient: "u1".into(),
            text: "hi".into(),
            sender_run_id: "run".into(),
            order: 1,
            created_at_ms: 10,
            status: Queued,
            reason: None,
            delivered_at_ms: None,
            ended_at_ms: None,
            match_id: None,
            deliveries: vec![],
            source: None,
        }
    }

    // OUT-39: a message among its instance's newest 20 is kept whatever its
    // age; an older one until 7 days after it ended; one that hasn't ended,
    // always.
    #[test]
    fn a_message_is_retained_among_the_newest_or_for_a_week_after_it_ended() {
        let mut message = entry();
        assert_eq!(message.retained_until_ms(false), None);
        assert!(!message.expired(false, i64::MAX));
        message.ended_at_ms = Some(1_000);
        assert_eq!(message.retained_until_ms(true), None);
        assert!(!message.expired(true, i64::MAX));
        assert_eq!(message.retained_until_ms(false), Some(1_000 + RETENTION_MS));
        assert!(!message.expired(false, 999 + RETENTION_MS));
        assert!(message.expired(false, 1_000 + RETENTION_MS));
    }

    // OUT-40, OUT-41: which statuses a retry can help.
    #[test]
    fn only_a_failed_or_undelivered_without_destination_message_is_retryable() {
        let mut message = entry();
        for (status, reason, want) in [
            (Queued, None, false),
            (Sending, None, false),
            (Delivered, None, false),
            (Failed, Some("retry_budget_exhausted"), true),
            (PartlyFailed, Some("destination rejected delivery"), true),
            (Undeliverable, Some(NO_DESTINATION), true),
            (Undeliverable, Some("destination rejected delivery"), false),
        ] {
            message.status = status;
            message.reason = reason.map(str::to_string);
            assert_eq!(message.retryable(), want, "{status:?} {reason:?}");
        }
    }

    fn delivery(id: &str, status: MessageStatus, reason: Option<&str>) -> MessageDelivery {
        MessageDelivery {
            delivery_id: id.into(),
            subscription_id: format!("sub-{id}"),
            status,
            reason: reason.map(str::to_string),
            attempts: vec![],
        }
    }

    #[test]
    fn a_partly_failed_message_names_the_reason_of_what_failed() {
        let mut message = entry();
        message.deliveries = vec![
            delivery("a", Delivered, None),
            delivery("b", Undeliverable, Some("destination rejected delivery")),
        ];
        message.roll_up(20);
        assert_eq!(message.status, PartlyFailed);
        assert_eq!(
            message.reason.as_deref(),
            Some("destination rejected delivery")
        );
        assert_eq!(message.delivered_at_ms, Some(20));
        assert_eq!(message.ended_at_ms, Some(20));
    }

    #[test]
    fn a_message_with_no_delivery_is_undeliverable_no_destination() {
        let mut message = entry();
        message.no_destination(30);
        assert_eq!(message.status, Undeliverable);
        assert_eq!(message.reason.as_deref(), Some(NO_DESTINATION));
        assert_eq!(message.ended_at_ms, Some(30));
    }

    #[test]
    fn every_status_reads_back_from_its_name() {
        for status in [
            Queued,
            Sending,
            Delivered,
            Failed,
            Undeliverable,
            PartlyFailed,
        ] {
            assert_eq!(MessageStatus::parse(status.as_str()), Some(status));
            assert_eq!(
                serde_json::to_value(status).unwrap(),
                serde_json::json!(status.as_str())
            );
        }
        assert_eq!(MessageStatus::parse("lost"), None);
    }
}
