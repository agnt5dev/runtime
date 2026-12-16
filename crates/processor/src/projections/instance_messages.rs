//! The message fold: one entry per message an agent instance sent, with its
//! status, its deliveries and their last attempts, for the messages API.
//!
//! It follows the journal alone. A message's record creates its entry; the
//! match and delivery work journalled on the instance's inbox moves it on.
//! Every replica folds the same records, so every replica shows the same
//! status, and no second writer decides it.

use engine_core::error::{EngineError, EngineResult};
use engine_core::instance::{InstanceKey, StoredMessage, INSTANCE_MESSAGE_EVENT};
use engine_core::instance_messages::{
    delivery_status, MessageAttempt, MessageDelivery, MessageEntry, MessageSource, MessageStatus,
    MessagesSwept, EXPIRED_ANSWERED_MS, MAX_ATTEMPTS_KEPT, MESSAGES_SWEPT_EVENT, NO_DESTINATION,
    RETAINED_NEWEST, RETENTION_MS, SOURCE_METADATA_KEYS,
};
use engine_core::instance_placement::parse_inbox_run_id;
use engine_core::runtime_work::{RuntimeWork, WorkKind};
use engine_core::storage_contract::ProjectionStateReader;
use engine_core::types::Record;
use serde_json::Value;
use tracing::warn;

use crate::projections::StoreOp;

/// The ops that keep the record's message entry current: none for a record
/// that isn't a message, a match or a delivery on an inbox.
pub async fn project_record<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
) -> EngineResult<Vec<StoreOp>> {
    if record.event_type == MESSAGES_SWEPT_EVENT {
        return swept(store, record).await;
    }
    let Some(change) = change_for(record)? else {
        return Ok(vec![]);
    };
    let key = change.key();
    let existing = match store
        .load_projection_instance_message(&key, change.message_id())
        .await
    {
        Ok(existing) => existing,
        // A store without agent instances keeps no messages.
        Err(EngineError::InvalidArgument(_)) => return Ok(vec![]),
        Err(error) => return Err(error),
    };
    let existing = match existing.map(|bytes| serde_json::from_slice::<MessageEntry>(&bytes)) {
        None => None,
        Some(Ok(entry)) => Some(entry),
        Some(Err(error)) => {
            warn!(%error, message_id = change.message_id(), "unreadable message entry; skipped");
            return Ok(vec![]);
        }
    };
    let at_ms = (record.timestamp_ns / 1_000_000).max(0);
    let recorded = matches!(change, Change::Recorded { .. });
    let previous_ended_at_ms = existing.as_ref().and_then(|entry| entry.ended_at_ms);
    let Some(entry) = change.apply(existing, at_ms) else {
        return Ok(vec![]);
    };
    let data =
        serde_json::to_vec(&entry).map_err(|error| EngineError::Storage(error.to_string()))?;
    let partition_id = partition_of(record);
    let mut ops = vec![StoreOp::PutInstanceMessage {
        key: key.clone(),
        message_id: entry.message_id.clone(),
        order: entry.order,
        data,
        ended_at_ms: entry.ended_at_ms,
        previous_ended_at_ms,
    }];
    // A message that has just ended notes when its 7 days run out, so the
    // leader's sweep comes for it even if the instance never sends again.
    if let (None, Some(ended)) = (previous_ended_at_ms, entry.ended_at_ms) {
        ops.push(StoreOp::PutInstanceMessageSweep {
            partition_id,
            due_at_ms: ended.saturating_add(RETENTION_MS),
            inbox_run_id: record.run_id.clone(),
        });
    }
    if recorded {
        ops.extend(retention(store, record, &key, Some(&entry.message_id), at_ms).await?);
    }
    Ok(ops)
}

/// The partition a record was applied on, from its journal offset.
fn partition_of(record: &Record) -> u32 {
    engine_core::partition_offset::decode_offset(record.offset).0 as u32
}

/// What a new message or a sweep does to the instance's history at `at_ms`:
/// drop what has expired and forget what has answered expired long enough.
/// Each drop notes when its marker's 30 days run out. When a pass stops at
/// its bound with more to do, it notes a sweep due now, so the rest goes on
/// the leader's next pass rather than waiting for a new message.
async fn retention<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
    key: &InstanceKey,
    recorded_id: Option<&str>,
    at_ms: i64,
) -> EngineResult<Vec<StoreOp>> {
    let partition_id = partition_of(record);
    // A new message isn't stored yet, so it keeps one fewer of the stored
    // newest beside itself; a sweep keeps all of them.
    let stored_newest = match recorded_id {
        Some(_) => RETAINED_NEWEST - 1,
        None => RETAINED_NEWEST,
    };
    let dropped = expired(store, key, at_ms, stored_newest).await?;
    let forgot = forgotten(store, key, recorded_id.unwrap_or_default(), at_ms).await?;
    let mut ops = Vec::with_capacity(dropped.len() + forgot.len() + 2);
    if !dropped.is_empty() {
        ops.push(StoreOp::PutInstanceMessageSweep {
            partition_id,
            due_at_ms: at_ms.saturating_add(EXPIRED_ANSWERED_MS),
            inbox_run_id: record.run_id.clone(),
        });
    }
    if dropped.len() >= MAX_DROPPED_PER_MESSAGE || forgot.len() >= MAX_DROPPED_PER_MESSAGE {
        ops.push(StoreOp::PutInstanceMessageSweep {
            partition_id,
            due_at_ms: at_ms,
            inbox_run_id: record.run_id.clone(),
        });
    }
    ops.extend(dropped);
    ops.extend(forgot);
    Ok(ops)
}

/// The leader's sweep of an idle instance (OUT-39): retention by the
/// record's time, as a new message runs it, and the sweep entries it read
/// removed. A sweep repeated after a leader change finds nothing left to do.
async fn swept<R: ProjectionStateReader + ?Sized>(
    store: &R,
    record: &Record,
) -> EngineResult<Vec<StoreOp>> {
    let Some(identity) = parse_inbox_run_id(&record.run_id) else {
        return Ok(vec![]);
    };
    let Ok(sweep) = serde_json::from_slice::<MessagesSwept>(&record.data) else {
        warn!(run_id = %record.run_id, "unreadable message sweep; skipped");
        return Ok(vec![]);
    };
    let key = identity.instance_key();
    let at_ms = (record.timestamp_ns / 1_000_000).max(0);
    let partition_id = partition_of(record);
    // Removed first: an entry the pass notes again, due now, is kept.
    let mut ops: Vec<StoreOp> = sweep
        .due_at_ms
        .into_iter()
        .map(|due_at_ms| StoreOp::DeleteInstanceMessageSweep {
            partition_id,
            due_at_ms,
            inbox_run_id: record.run_id.clone(),
        })
        .collect();
    match retention(store, record, &key, None, at_ms).await {
        Ok(more) => ops.extend(more),
        // A store without agent instances keeps no messages.
        Err(EngineError::InvalidArgument(_)) => return Ok(vec![]),
        Err(error) => return Err(error),
    }
    Ok(ops)
}

/// How many expired messages one new message drops at most, and how many
/// markers it removes. Each new message does some, so an instance that
/// keeps sending catches up.
const MAX_DROPPED_PER_MESSAGE: usize = 64;

/// The messages a new one pushes out of the instance's history (OUT-39):
/// those no longer among its newest [`RETAINED_NEWEST`], counting the new
/// one, that ended at least [`RETENTION_MS`] before it was recorded. The
/// record's own time is the clock, so every replica drops the same ones.
async fn expired<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    at_ms: i64,
    stored_newest: usize,
) -> EngineResult<Vec<StoreOp>> {
    let newest = store
        .load_projection_instance_message_orders(key, stored_newest)
        .await?;
    if newest.len() < stored_newest {
        return Ok(vec![]);
    }
    let oldest_kept = newest[newest.len() - 1];
    let candidates = store
        .load_projection_instance_messages_ended(
            key,
            at_ms.saturating_sub(RETENTION_MS),
            MAX_DROPPED_PER_MESSAGE + RETAINED_NEWEST,
        )
        .await?;
    Ok(candidates
        .into_iter()
        .filter(|(_, order, _)| *order < oldest_kept)
        .take(MAX_DROPPED_PER_MESSAGE)
        .map(
            |(ended_at_ms, order, message_id)| StoreOp::DeleteInstanceMessage {
                key: key.clone(),
                message_id,
                order,
                ended_at_ms: Some(ended_at_ms),
                dropped_at_ms: at_ms,
            },
        )
        .collect())
}

/// The markers a new message removes (OUT-39): those of messages dropped at
/// least [`EXPIRED_ANSWERED_MS`] before it was recorded, whose ids then
/// answer as for a message never sent. Like dropping, it runs by the
/// record's time, so every replica, and a replay after a restart, removes
/// the same ones.
///
/// A marker shares its message's id. When a kept message holds that id
/// again, the new one included, only the marker goes, never the id.
async fn forgotten<R: ProjectionStateReader + ?Sized>(
    store: &R,
    key: &InstanceKey,
    recorded_id: &str,
    at_ms: i64,
) -> EngineResult<Vec<StoreOp>> {
    let markers = store
        .load_projection_instance_message_markers(
            key,
            at_ms.saturating_sub(EXPIRED_ANSWERED_MS),
            MAX_DROPPED_PER_MESSAGE,
        )
        .await?;
    let mut ops = Vec::with_capacity(markers.len());
    for (dropped_at_ms, order, message_id) in markers {
        let id_in_use = message_id == recorded_id
            || store
                .load_projection_instance_message(key, &message_id)
                .await?
                .is_some();
        ops.push(StoreOp::DeleteInstanceMessageMarker {
            key: key.clone(),
            message_id,
            order,
            dropped_at_ms,
            id_in_use,
        });
    }
    Ok(ops)
}

/// What one record says about one message.
#[derive(Debug)]
enum Change {
    /// The message was recorded.
    Recorded {
        key: InstanceKey,
        entry: MessageEntry,
    },
    /// A retry matched it again: a match it doesn't follow yet began.
    Rematched {
        key: InstanceKey,
        message_id: String,
        match_id: String,
    },
    /// Its match ended: with these deliveries, or none.
    Matched {
        key: InstanceKey,
        message_id: String,
        match_id: String,
        delivery_ids: Vec<String>,
    },
    /// One of its deliveries moved on.
    Delivery {
        key: InstanceKey,
        message_id: String,
        delivery: MessageDelivery,
    },
}

impl Change {
    fn key(&self) -> InstanceKey {
        match self {
            Self::Recorded { key, .. }
            | Self::Rematched { key, .. }
            | Self::Matched { key, .. }
            | Self::Delivery { key, .. } => key.clone(),
        }
    }

    fn message_id(&self) -> &str {
        match self {
            Self::Recorded { entry, .. } => &entry.message_id,
            Self::Rematched { message_id, .. }
            | Self::Matched { message_id, .. }
            | Self::Delivery { message_id, .. } => message_id,
        }
    }

    /// The entry after this change, or `None` when it changes nothing: a
    /// message already recorded, or work for a message the fold never saw,
    /// such as one recorded before the fold existed.
    fn apply(self, existing: Option<MessageEntry>, at_ms: i64) -> Option<MessageEntry> {
        match (self, existing) {
            (Self::Recorded { entry, .. }, None) => Some(entry),
            (Self::Recorded { .. }, Some(_)) => None,
            (_, None) => None,
            // Only a message no subscription took is matched again (OUT-40).
            (Self::Rematched { match_id, .. }, Some(mut entry)) => {
                if entry.status != MessageStatus::Undeliverable
                    || entry.reason.as_deref() != Some(NO_DESTINATION)
                    || entry.match_id.as_deref() == Some(match_id.as_str())
                {
                    return None;
                }
                entry.requeue();
                Some(entry)
            }
            (
                Self::Matched {
                    match_id,
                    delivery_ids,
                    ..
                },
                Some(mut entry),
            ) => {
                entry.match_id = Some(match_id);
                if delivery_ids.is_empty() {
                    entry.no_destination(at_ms);
                    return Some(entry);
                }
                // A delivery's own record may come first; keep what it said.
                entry
                    .deliveries
                    .retain(|delivery| delivery_ids.contains(&delivery.delivery_id));
                for delivery_id in delivery_ids {
                    if !entry
                        .deliveries
                        .iter()
                        .any(|delivery| delivery.delivery_id == delivery_id)
                    {
                        entry.deliveries.push(MessageDelivery {
                            delivery_id,
                            subscription_id: String::new(),
                            status: MessageStatus::Queued,
                            reason: None,
                            attempts: vec![],
                        });
                    }
                }
                entry
                    .deliveries
                    .sort_by(|a, b| a.delivery_id.cmp(&b.delivery_id));
                entry.roll_up(at_ms);
                Some(entry)
            }
            (Self::Delivery { delivery, .. }, Some(mut entry)) => {
                match entry
                    .deliveries
                    .iter_mut()
                    .find(|kept| kept.delivery_id == delivery.delivery_id)
                {
                    Some(kept) => *kept = delivery,
                    None => {
                        entry.deliveries.push(delivery);
                        entry
                            .deliveries
                            .sort_by(|a, b| a.delivery_id.cmp(&b.delivery_id));
                    }
                }
                // Until its match has ended, the message's deliveries aren't
                // all known, so its status waits for the match.
                if entry.match_id.is_some() {
                    entry.roll_up(at_ms);
                }
                Some(entry)
            }
        }
    }
}

fn change_for(record: &Record) -> EngineResult<Option<Change>> {
    if record.event_type == INSTANCE_MESSAGE_EVENT {
        return Ok(recorded(record));
    }
    let Some(work) = RuntimeWork::from_record(record)? else {
        return Ok(None);
    };
    let Some(identity) = parse_inbox_run_id(&work.run_id) else {
        return Ok(None);
    };
    let key = identity.instance_key();
    Ok(match work.kind {
        WorkKind::EventMatch if work.terminal => matched(key, &work),
        WorkKind::EventMatch => rematched(key, &work),
        WorkKind::EventDelivery => delivered(key, &work.payload),
        _ => None,
    })
}

fn recorded(record: &Record) -> Option<Change> {
    let identity = parse_inbox_run_id(&record.run_id)?;
    let body: StoredMessage = serde_json::from_slice(&record.data).ok()?;
    let text = match &body.content {
        Value::Object(content) => match content.get("text") {
            Some(Value::String(text)) => text.clone(),
            _ => body.content.to_string(),
        },
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    Some(Change::Recorded {
        key: identity.instance_key(),
        entry: MessageEntry {
            recipient: body.recipient_or(identity.inbox_key()),
            thread_id: body.thread(),
            message_id: body.message_id,
            key: body.key,
            text,
            sender_run_id: body.sender_run_id,
            order: record.offset.0,
            created_at_ms: (record.timestamp_ns / 1_000_000).max(0),
            status: MessageStatus::Queued,
            reason: None,
            delivered_at_ms: None,
            ended_at_ms: None,
            match_id: None,
            deliveries: vec![],
            source: Some(MessageSource {
                inbox_run_id: record.run_id.clone(),
                metadata: SOURCE_METADATA_KEYS
                    .iter()
                    .filter_map(|key| {
                        record
                            .metadata
                            .get(*key)
                            .map(|value| (key.to_string(), value.clone()))
                    })
                    .collect(),
            }),
        },
    })
}

/// A match that hasn't ended names its message in the event it carries.
fn rematched(key: InstanceKey, work: &RuntimeWork) -> Option<Change> {
    let message_id = work
        .payload
        .pointer("/event/message/message_id")?
        .as_str()?
        .to_string();
    Some(Change::Rematched {
        key,
        message_id,
        match_id: work.work_id.clone(),
    })
}

/// An ended match names its message from this release on; one that names
/// none is a run's event, or a message matched by an older build.
fn matched(key: InstanceKey, work: &RuntimeWork) -> Option<Change> {
    let message_id = work.payload.get("message_id")?.as_str()?.to_string();
    let delivery_ids = work
        .payload
        .get("delivery_ids")
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .filter_map(|id| id.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    Some(Change::Matched {
        key,
        message_id,
        match_id: work.work_id.clone(),
        delivery_ids,
    })
}

/// A delivery of a message, read loosely: the fold needs only its identity,
/// disposition, reason and attempts, and an expired receipt says nothing new.
fn delivered(key: InstanceKey, payload: &Value) -> Option<Change> {
    let message_id = payload
        .pointer("/event/message/message_id")?
        .as_str()?
        .to_string();
    let text = |pointer: &str| {
        payload
            .pointer(pointer)
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let disposition = text("/disposition")?;
    // A webhook delivery counts its attempts since it was last retried, so a
    // retried delivery is Queued again until its next attempt.
    let count = |field: &str| payload.get(field).and_then(Value::as_u64).unwrap_or(0) as u32;
    let attempts = if payload
        .pointer("/subscription/destination/webhook")
        .is_some_and(|webhook| !webhook.is_null())
    {
        count("retry_attempts")
    } else {
        count("attempts")
    };
    let (status, reason) = delivery_status(&disposition, text("/last_error").as_deref(), attempts)?;
    let mut log: Vec<MessageAttempt> = payload
        .get("attempt_log")
        .and_then(Value::as_array)
        .map(|log| {
            log.iter()
                .map(|attempt| MessageAttempt {
                    at_ms: attempt.get("at_ms").and_then(Value::as_i64).unwrap_or(0),
                    result: attempt
                        .get("result")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    status_code: attempt
                        .get("status")
                        .and_then(Value::as_u64)
                        .and_then(|code| u16::try_from(code).ok()),
                    reason: attempt
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                })
                .collect()
        })
        .unwrap_or_default();
    if log.len() > MAX_ATTEMPTS_KEPT {
        log.drain(..log.len() - MAX_ATTEMPTS_KEPT);
    }
    Some(Change::Delivery {
        key,
        message_id,
        delivery: MessageDelivery {
            delivery_id: text("/delivery_id")?,
            subscription_id: text("/subscription/subscription_id").unwrap_or_default(),
            status,
            reason,
            attempts: log,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_core::instance_messages::{EXPIRED_ANSWERED_MS, NO_DESTINATION};
    use engine_core::instance_placement::{inbox_run_id, InstanceIdentity};
    use engine_core::types::Offset;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// The fold's store: message entries, the ids dropped, and the markers
    /// of dropped messages by id, with when each was dropped.
    #[derive(Default)]
    struct Entries(
        Mutex<HashMap<String, Vec<u8>>>,
        Mutex<Vec<String>>,
        Mutex<HashMap<String, (i64, u64)>>,
    );

    impl Entries {
        fn apply(&self, ops: Vec<StoreOp>) {
            for op in ops {
                match op {
                    StoreOp::PutInstanceMessage {
                        message_id, data, ..
                    } => {
                        self.0.lock().unwrap().insert(message_id, data);
                    }
                    StoreOp::DeleteInstanceMessage {
                        message_id,
                        order,
                        dropped_at_ms,
                        ..
                    } => {
                        self.0.lock().unwrap().remove(&message_id);
                        self.1.lock().unwrap().push(message_id.clone());
                        self.2
                            .lock()
                            .unwrap()
                            .insert(message_id, (dropped_at_ms, order));
                    }
                    StoreOp::DeleteInstanceMessageMarker {
                        message_id,
                        id_in_use,
                        ..
                    } => {
                        self.2.lock().unwrap().remove(&message_id);
                        // The id goes with its marker: a kept message that
                        // held it would no longer be found.
                        if !id_in_use {
                            self.0.lock().unwrap().remove(&message_id);
                        }
                    }
                    _ => {}
                }
            }
        }

        fn entries(&self) -> Vec<MessageEntry> {
            let mut entries: Vec<MessageEntry> = self
                .0
                .lock()
                .unwrap()
                .values()
                .map(|bytes| serde_json::from_slice(bytes).unwrap())
                .collect();
            entries.sort_by_key(|entry| std::cmp::Reverse(entry.order));
            entries
        }

        fn dropped(&self) -> Vec<String> {
            self.1.lock().unwrap().clone()
        }

        fn markers(&self) -> Vec<String> {
            let mut ids: Vec<String> = self.2.lock().unwrap().keys().cloned().collect();
            ids.sort();
            ids
        }

        fn entry(&self, message_id: &str) -> Option<MessageEntry> {
            self.0
                .lock()
                .unwrap()
                .get(message_id)
                .map(|bytes| serde_json::from_slice(bytes).unwrap())
        }
    }

    #[async_trait::async_trait]
    impl ProjectionStateReader for Entries {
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
        async fn load_projection_instance_message(
            &self,
            _: &InstanceKey,
            message_id: &str,
        ) -> EngineResult<Option<Vec<u8>>> {
            Ok(self.0.lock().unwrap().get(message_id).cloned())
        }
        async fn load_projection_instance_message_orders(
            &self,
            _: &InstanceKey,
            limit: usize,
        ) -> EngineResult<Vec<u64>> {
            Ok(self
                .entries()
                .iter()
                .take(limit)
                .map(|entry| entry.order)
                .collect())
        }
        async fn load_projection_instance_messages_ended(
            &self,
            _: &InstanceKey,
            until_ms: i64,
            limit: usize,
        ) -> EngineResult<Vec<(i64, u64, String)>> {
            let mut ended: Vec<_> = self
                .entries()
                .into_iter()
                .filter_map(|entry| {
                    let at = entry.ended_at_ms?;
                    (at <= until_ms).then_some((at, entry.order, entry.message_id))
                })
                .collect();
            ended.sort();
            ended.truncate(limit);
            Ok(ended)
        }
        async fn load_projection_instance_message_markers(
            &self,
            _: &InstanceKey,
            until_ms: i64,
            limit: usize,
        ) -> EngineResult<Vec<(i64, u64, String)>> {
            let mut markers: Vec<_> = self
                .2
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, (at, _))| *at <= until_ms)
                .map(|(id, (at, order))| (*at, *order, id.clone()))
                .collect();
            markers.sort();
            markers.truncate(limit);
            Ok(markers)
        }
    }

    fn inbox() -> String {
        let identity = InstanceIdentity::new("project-1", "env-1", "support", "u_123", 1).unwrap();
        inbox_run_id(&identity, 0, 1).unwrap()
    }

    fn at(mut record: Record, offset: u64) -> Record {
        record.offset = Offset(offset);
        record.timestamp_ns = offset as i64 * 1_000_000;
        record
    }

    fn message(offset: u64) -> Record {
        message_as("msg-1", offset)
    }

    fn message_as(message_id: &str, offset: u64) -> Record {
        let body = StoredMessage {
            message_id: message_id.into(),
            conversation_id: "thread-1".into(),
            content: json!({"text": "hi"}),
            sender_run_id: "run-1".into(),
            recipient: None,
            thread_id: Some("thread-1".into()),
            key: None,
            step_key: None,
        };
        at(
            Record {
                offset: Offset(0),
                project_id: "project-1".into(),
                run_id: inbox(),
                event_type: INSTANCE_MESSAGE_EVENT.into(),
                data: serde_json::to_vec(&body).unwrap().into(),
                timestamp_ns: 0,
                step_key: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: HashMap::new(),
                data_type: "json".into(),
                data_checksum: None,
                data_compressed: false,
            },
            offset,
        )
    }

    fn work(
        kind: WorkKind,
        work_id: &str,
        version: i64,
        terminal: bool,
        payload: Value,
    ) -> RuntimeWork {
        RuntimeWork {
            partition_id: 0,
            project_id: "project-1".into(),
            run_id: inbox(),
            work_id: work_id.into(),
            kind,
            version,
            due_at_ms: 0,
            lease: None,
            terminal,
            payload,
        }
    }

    fn match_ended(delivery_ids: &[&str], offset: u64) -> Record {
        match_ended_for("msg-1", "match-1", delivery_ids, offset)
    }

    fn match_ended_for(
        message_id: &str,
        match_id: &str,
        delivery_ids: &[&str],
        offset: u64,
    ) -> Record {
        let disposition = if delivery_ids.is_empty() {
            "no_match"
        } else {
            "matched"
        };
        let work = work(
            WorkKind::EventMatch,
            match_id,
            2,
            true,
            json!({"event_id": match_id, "configuration_revision": 1, "disposition": disposition,
                   "delivery_ids": delivery_ids, "message_id": message_id}),
        );
        at(work.to_record().unwrap(), offset)
    }

    /// A match that began and hasn't ended, as its claim journals it.
    fn match_began(match_id: &str, offset: u64) -> Record {
        let work = work(
            WorkKind::EventMatch,
            match_id,
            1,
            false,
            json!({"event": {"message": {"message_id": "msg-1"}}, "configuration": {}}),
        );
        at(work.to_record().unwrap(), offset)
    }

    /// A webhook delivery, which counts its attempts since its last retry.
    fn webhook_delivery(
        version: i64,
        disposition: &str,
        retry_attempts: u32,
        last_error: Option<&str>,
        offset: u64,
    ) -> Record {
        let work = work(
            WorkKind::EventDelivery,
            "d-1",
            version,
            disposition != "pending",
            json!({
                "event": {"message": {"message_id": "msg-1"}},
                "subscription": {"subscription_id": "sub-d-1",
                                 "destination": {"webhook": {"url": "https://app.example"}}},
                "delivery_id": "d-1",
                "disposition": disposition,
                "attempts": 5,
                "retry_attempts": retry_attempts,
                "last_error": last_error,
            }),
        );
        at(work.to_record().unwrap(), offset)
    }

    fn delivery(
        delivery_id: &str,
        version: i64,
        disposition: &str,
        attempts: u32,
        last_error: Option<&str>,
        offset: u64,
    ) -> Record {
        let terminal = disposition != "pending";
        let work = work(
            WorkKind::EventDelivery,
            delivery_id,
            version,
            terminal,
            json!({
                "event": {"message": {"message_id": "msg-1"}},
                "subscription": {"subscription_id": format!("sub-{delivery_id}")},
                "delivery_id": delivery_id,
                "disposition": disposition,
                "attempts": attempts,
                "last_error": last_error,
                "attempt_log": (0..attempts).map(|n| json!({"at_ms": n, "result": "retry", "status": 503})).collect::<Vec<_>>(),
            }),
        );
        at(work.to_record().unwrap(), offset)
    }

    async fn fold(store: &Entries, records: &[Record]) {
        for record in records {
            store.apply(project_record(store, record).await.unwrap());
        }
    }

    fn status(store: &Entries) -> (MessageStatus, Option<String>) {
        let entry = store.entry("msg-1").expect("the message's entry");
        (entry.status, entry.reason)
    }

    // OUT-31, OUT-32: one status at a time, and an ended message stays ended
    // whatever comes after, such as its delivery's expired receipt.
    #[tokio::test]
    async fn a_message_has_one_status_and_an_ended_one_stays_ended() {
        let store = Entries::default();
        fold(&store, &[message(10)]).await;
        assert_eq!(status(&store), (MessageStatus::Queued, None));
        fold(&store, &[match_ended(&["d-1"], 11)]).await;
        assert_eq!(status(&store), (MessageStatus::Queued, None));
        fold(
            &store,
            &[delivery(
                "d-1",
                2,
                "pending",
                1,
                Some("delivery_unacknowledged"),
                12,
            )],
        )
        .await;
        assert_eq!(status(&store), (MessageStatus::Sending, None));
        fold(&store, &[delivery("d-1", 3, "delivered", 2, None, 13)]).await;
        assert_eq!(status(&store), (MessageStatus::Delivered, None));
        let ended = store.entry("msg-1").unwrap();
        assert_eq!(ended.delivered_at_ms, Some(13));
        assert_eq!(ended.ended_at_ms, Some(13));
        assert_eq!(ended.deliveries[0].subscription_id, "sub-d-1");
        assert_eq!(ended.deliveries[0].attempts.len(), 2);

        // The receipt that expires the delivery's own history, and the
        // message's record read again, change nothing.
        fold(
            &store,
            &[delivery("d-1", 4, "expired", 2, None, 50), message(10)],
        )
        .await;
        assert_eq!(store.entry("msg-1").unwrap(), ended);
    }

    // OUT-33, OUT-34: the fold never reads the sending run, so whatever the
    // run does after recording, the message goes on to Delivered.
    #[tokio::test]
    async fn a_message_is_delivered_whatever_its_run_does_next() {
        for ending in ["run.completed", "run.failed", "run.cancelled", "run.paused"] {
            let store = Entries::default();
            let mut end = message(11);
            end.event_type = ending.into();
            end.run_id = "run-1".into();
            fold(&store, &[message(10), end]).await;
            assert_eq!(status(&store), (MessageStatus::Queued, None), "{ending}");
            fold(
                &store,
                &[
                    match_ended(&["d-1"], 12),
                    delivery("d-1", 2, "delivered", 1, None, 13),
                ],
            )
            .await;
            assert_eq!(status(&store), (MessageStatus::Delivered, None), "{ending}");
        }
    }

    // OUT-35: with delivery off its match never runs, and the message stays
    // Queued, kept.
    #[tokio::test]
    async fn with_delivery_off_a_message_stays_queued_and_is_kept() {
        let store = Entries::default();
        fold(&store, &[message(10)]).await;
        let entry = store.entry("msg-1").unwrap();
        assert_eq!(entry.status, MessageStatus::Queued);
        assert_eq!(entry.text, "hi");
        assert_eq!(entry.thread_id, "thread-1");
        assert_eq!(entry.recipient, "u_123");
        assert_eq!(entry.sender_run_id, "run-1");
        assert_eq!(entry.created_at_ms, 10);
        assert_eq!(entry.ended_at_ms, None);
    }

    // OUT-136: a match that ends with no delivery makes its message
    // Undeliverable at once.
    #[tokio::test]
    async fn a_message_with_no_matching_subscription_is_undeliverable_no_destination() {
        let store = Entries::default();
        fold(&store, &[message(10), match_ended(&[], 11)]).await;
        assert_eq!(
            status(&store),
            (MessageStatus::Undeliverable, Some(NO_DESTINATION.into()))
        );
        assert_eq!(store.entry("msg-1").unwrap().ended_at_ms, Some(11));
    }

    // OUT-137 through the fold: two subscriptions, one answering 410.
    #[tokio::test]
    async fn a_message_delivered_to_one_subscription_and_refused_by_another_is_partly_failed() {
        let store = Entries::default();
        fold(
            &store,
            &[
                message(10),
                // A delivery's record may come before its match's end.
                delivery(
                    "d-2",
                    2,
                    "rejected",
                    1,
                    Some("destination rejected delivery"),
                    11,
                ),
                match_ended(&["d-1", "d-2"], 12),
            ],
        )
        .await;
        assert_eq!(status(&store), (MessageStatus::Sending, None));
        fold(&store, &[delivery("d-1", 2, "delivered", 1, None, 13)]).await;
        let entry = store.entry("msg-1").unwrap();
        assert_eq!(entry.status, MessageStatus::PartlyFailed);
        assert_eq!(
            entry.reason.as_deref(),
            Some("destination rejected delivery")
        );
        let statuses: Vec<_> = entry.deliveries.iter().map(|d| d.status).collect();
        assert_eq!(
            statuses,
            [MessageStatus::Delivered, MessageStatus::Undeliverable]
        );
    }

    // Work for a message the fold never saw, recorded before it existed,
    // writes nothing.
    #[tokio::test]
    async fn work_for_a_message_without_an_entry_changes_nothing() {
        let store = Entries::default();
        let ops = project_record(&store, &delivery("d-1", 2, "delivered", 1, None, 13))
            .await
            .unwrap();
        assert!(ops.is_empty());
    }

    // OUT-39: a new message keeps the instance's newest 20 whatever their
    // age, and drops an older one 7 days after it ended, by the new record's
    // time; one that hasn't ended is never dropped.
    #[tokio::test]
    async fn an_instances_last_twenty_messages_are_kept_and_older_ones_expire() {
        let store = Entries::default();
        // msg-00 never ends; msg-01 to msg-21 each end as recorded.
        fold(&store, &[message_as("msg-00", 10)]).await;
        for n in 1..=21_u64 {
            let id = format!("msg-{n:02}");
            fold(
                &store,
                &[
                    message_as(&id, 10 + n),
                    match_ended_for(&id, &format!("match-{n}"), &[], 10 + n),
                ],
            )
            .await;
        }
        assert!(store.dropped().is_empty(), "nothing is a week old yet");

        // A week after msg-01 to msg-21 ended, a new message arrives. It and
        // msg-03 to msg-21 are the newest 20, kept however old; msg-01 and
        // msg-02 ended over a week ago and go; msg-00 hasn't ended and stays.
        let week = RETENTION_MS as u64;
        let mut late = message_as("msg-22", 0);
        late.offset = Offset(100);
        late.timestamp_ns = ((31 + week) * 1_000_000) as i64;
        fold(&store, &[late]).await;
        assert_eq!(store.dropped(), ["msg-01", "msg-02"]);
        let kept: Vec<_> = store
            .entries()
            .into_iter()
            .map(|entry| entry.message_id)
            .collect();
        assert_eq!(kept.len(), 21);
        assert_eq!(kept.first().map(String::as_str), Some("msg-22"));
        assert_eq!(kept.last().map(String::as_str), Some("msg-00"));
    }

    /// msg-00, which never ends, then msg-01 to msg-21, each ended as
    /// recorded, then msg-22 a week later, which drops msg-01 and msg-02.
    /// Returns when they were dropped.
    async fn two_dropped(store: &Entries) -> i64 {
        fold(store, &[message_as("msg-00", 10)]).await;
        for n in 1..=21_u64 {
            let id = format!("msg-{n:02}");
            fold(
                store,
                &[
                    message_as(&id, 10 + n),
                    match_ended_for(&id, &format!("match-{n}"), &[], 10 + n),
                ],
            )
            .await;
        }
        let dropped_at = 31 + RETENTION_MS;
        fold(store, &[message_at("msg-22", 100, dropped_at)]).await;
        assert_eq!(store.dropped(), ["msg-01", "msg-02"]);
        dropped_at
    }

    fn message_at(message_id: &str, offset: u64, at_ms: i64) -> Record {
        let mut record = message_as(message_id, offset);
        record.timestamp_ns = at_ms * 1_000_000;
        record
    }

    // OUT-39: a dropped message's id answers that it expired for 30 days
    // after it was dropped. A message recorded just inside that keeps its
    // marker; one recorded at 30 days removes it, and touches no message
    // still kept.
    #[tokio::test]
    async fn an_expired_messages_marker_answers_for_thirty_days_then_goes() {
        let store = Entries::default();
        let dropped_at = two_dropped(&store).await;
        assert_eq!(store.markers(), ["msg-01", "msg-02"]);

        // Just inside 30 days: msg-23 drops msg-03, and both markers stay.
        fold(
            &store,
            &[message_at(
                "msg-23",
                101,
                dropped_at + EXPIRED_ANSWERED_MS - 1,
            )],
        )
        .await;
        assert_eq!(store.markers(), ["msg-01", "msg-02", "msg-03"]);

        // At 30 days, msg-01's and msg-02's markers go; msg-03's, dropped a
        // moment later, stays.
        let kept_before: Vec<_> = store.entries().into_iter().map(|e| e.message_id).collect();
        fold(
            &store,
            &[message_at("msg-24", 102, dropped_at + EXPIRED_ANSWERED_MS)],
        )
        .await;
        assert_eq!(store.markers(), ["msg-03", "msg-04"]);
        let kept: Vec<_> = store.entries().into_iter().map(|e| e.message_id).collect();
        assert_eq!(kept.first().map(String::as_str), Some("msg-24"));
        assert_eq!(kept.last().map(String::as_str), Some("msg-00"));
        assert_eq!(kept.len(), 21);
        // Every message kept before is kept still, but msg-04, dropped now.
        for id in kept_before.iter().filter(|id| id.as_str() != "msg-04") {
            assert!(store.entry(id).is_some(), "{id} is still kept");
        }
    }

    /// The leader's sweep of an idle instance's retention at `at_ms`, naming
    /// the due times it read.
    fn swept(due_at_ms: &[i64], offset: u64, at_ms: i64) -> Record {
        let mut record = message_as("unused", offset);
        record.event_type = MESSAGES_SWEPT_EVENT.into();
        record.data = serde_json::to_vec(&json!({ "due_at_ms": due_at_ms }))
            .unwrap()
            .into();
        record.timestamp_ns = at_ms * 1_000_000;
        record
    }

    // OUT-39 on an idle instance: with no new message, the leader's sweep,
    // by its own record's time, drops a message 7 days after it ended, and
    // forgets its marker 30 days after that.
    #[tokio::test]
    async fn an_idle_instances_messages_expire_and_are_forgotten_by_the_sweep() {
        let store = Entries::default();
        // msg-00 never ends; msg-01 to msg-21 each end as recorded. The
        // newest 20 are msg-02 to msg-21, so only msg-01 can expire.
        fold(&store, &[message_as("msg-00", 10)]).await;
        for n in 1..=21_u64 {
            let id = format!("msg-{n:02}");
            fold(
                &store,
                &[
                    message_as(&id, 10 + n),
                    match_ended_for(&id, &format!("match-{n}"), &[], 10 + n),
                ],
            )
            .await;
        }
        // A week after msg-02 ended too: it is still one of the newest 20,
        // so only msg-01 goes.
        let dropped_at = 12 + RETENTION_MS;
        fold(&store, &[swept(&[11 + RETENTION_MS], 100, dropped_at)]).await;
        assert_eq!(store.dropped(), ["msg-01"]);
        assert_eq!(store.markers(), ["msg-01"]);
        assert_eq!(store.entries().len(), 21);

        fold(
            &store,
            &[swept(
                &[dropped_at + EXPIRED_ANSWERED_MS],
                101,
                dropped_at + EXPIRED_ANSWERED_MS,
            )],
        )
        .await;
        assert!(store.markers().is_empty(), "the marker is forgotten");
        assert_eq!(store.entries().len(), 21, "no kept message goes");
    }

    // OUT-39: removing a marker never removes a message still kept, even one
    // whose id the marker shares.
    #[tokio::test]
    async fn removing_a_marker_never_removes_a_kept_message() {
        // The id is kept again before the marker's 30 days are up.
        let store = Entries::default();
        let dropped_at = two_dropped(&store).await;
        fold(&store, &[message_at("msg-01", 101, dropped_at + 1)]).await;
        fold(
            &store,
            &[message_at("msg-23", 102, dropped_at + EXPIRED_ANSWERED_MS)],
        )
        .await;
        assert!(!store.markers().contains(&"msg-01".to_string()));
        assert!(store.entry("msg-01").is_some(), "msg-01 is kept again");

        // The id is kept again by the very message that removes the marker.
        let store = Entries::default();
        let dropped_at = two_dropped(&store).await;
        fold(
            &store,
            &[message_at("msg-01", 101, dropped_at + EXPIRED_ANSWERED_MS)],
        )
        .await;
        assert!(!store.markers().contains(&"msg-01".to_string()));
        assert!(store.entry("msg-01").is_some(), "msg-01 is kept again");
    }

    // OUT-40 in the fold: a retried delivery makes its message Queued again
    // until its next attempt, and a message no subscription took is Queued
    // again once a new match begins for it.
    #[tokio::test]
    async fn retrying_a_message_retries_only_what_failed() {
        let store = Entries::default();
        fold(
            &store,
            &[
                message(10),
                match_ended(&["d-1"], 11),
                webhook_delivery(2, "exhausted", 5, Some("retry_budget_exhausted"), 12),
            ],
        )
        .await;
        assert_eq!(
            status(&store),
            (MessageStatus::Failed, Some("retry_budget_exhausted".into()))
        );
        // Today's per-delivery retry: pending, a fresh budget.
        fold(&store, &[webhook_delivery(3, "pending", 0, None, 20)]).await;
        assert_eq!(status(&store), (MessageStatus::Queued, None));
        assert_eq!(store.entry("msg-1").unwrap().ended_at_ms, None);
        fold(&store, &[webhook_delivery(4, "delivered", 1, None, 21)]).await;
        assert_eq!(status(&store), (MessageStatus::Delivered, None));

        // No destination, then a subscription is added and it is retried.
        let store = Entries::default();
        fold(
            &store,
            &[
                message(10),
                match_began("match-1", 11),
                match_ended(&[], 12),
            ],
        )
        .await;
        assert_eq!(
            status(&store),
            (MessageStatus::Undeliverable, Some(NO_DESTINATION.into()))
        );
        fold(&store, &[match_began("match-2", 20)]).await;
        assert_eq!(status(&store), (MessageStatus::Queued, None));
        assert_eq!(store.entry("msg-1").unwrap().ended_at_ms, None);
        fold(
            &store,
            &[
                match_began("match-2", 21),
                match_ended_for("msg-1", "match-2", &["d-1"], 22),
                delivery("d-1", 2, "delivered", 1, None, 23),
            ],
        )
        .await;
        assert_eq!(status(&store), (MessageStatus::Delivered, None));
    }
}
