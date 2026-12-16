//! Messages an agent instance's run sends with `ctx.send`.
//!
//! A run of an instance sends through `SendInstanceMessage`, gated by
//! `AGNT5_INSTANCE_SEND_ENABLED`. While the gate is shut the RPC answers
//! UNIMPLEMENTED, so an SDK can fall back to the `instance.message_requested`
//! append. The call answers once the message is recorded, and never waits for
//! a delivery. A refusal is an answer with a code and a sentence, not an
//! error, and records nothing.

use std::sync::Arc;

use engine_core::instance::{InstanceRecord, StoredMessage};
use engine_core::instance_send::{SendError, SendRefusalCode, SendRequest};
use engine_core::traits::Segment;
use engine_core::types::{Offset, Record};
use engine_proto::{
    send_instance_message_response::Outcome, SendInstanceMessageRequest,
    SendInstanceMessageResponse, SendRefusal, SentInstanceMessage,
};
use tonic::{Request, Response, Status};

use crate::{engine_err_to_status, external_worker_identity, now_unix_ns, EngineServiceImpl};

const ENABLED_VAR: &str = "AGNT5_INSTANCE_SEND_ENABLED";

/// How long a send waits for this node's fold to catch up before it answers
/// UNAVAILABLE, and how often it looks. The fold is usually milliseconds
/// behind; the wait matches the instance state reads'.
const SEND_APPLY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
const SEND_APPLY_POLL: std::time::Duration = std::time::Duration::from_millis(10);

/// Whether runs may send messages with `ctx.send`. Off by default: every
/// replica must read the new message fields before any run records one.
#[derive(Clone, Debug, Default)]
pub struct InstanceSendConfig {
    enabled: bool,
}

impl InstanceSendConfig {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads only the flag. Fails closed: an unknown value is a startup
    /// error, never a silent "off".
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let enabled = match lookup(ENABLED_VAR).as_deref().unwrap_or("false").trim() {
            "true" | "1" => true,
            "false" | "0" | "" => false,
            other => return Err(format!("invalid {ENABLED_VAR}: {other}")),
        };
        Ok(Self { enabled })
    }

    /// On, for tests.
    pub fn on() -> Self {
        Self { enabled: true }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }
}

fn refused(code: SendRefusalCode) -> Response<SendInstanceMessageResponse> {
    Response::new(SendInstanceMessageResponse {
        outcome: Some(Outcome::Refused(SendRefusal {
            code: code.as_str().to_string(),
            reason: code.reason().to_string(),
        })),
    })
}

fn sent(message: &StoredMessage, inbox_key: &str) -> Response<SendInstanceMessageResponse> {
    Response::new(SendInstanceMessageResponse {
        outcome: Some(Outcome::Sent(SentInstanceMessage {
            message_id: message.message_id.clone(),
            status: engine_core::instance_messages::MessageStatus::Queued
                .as_str()
                .to_string(),
            recipient: message.recipient_or(inbox_key),
            thread_id: message.thread(),
        })),
    })
}

fn non_empty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_string())
}

impl<S: Segment> EngineServiceImpl<S> {
    pub(crate) async fn send_instance_message_rpc(
        &self,
        request: Request<SendInstanceMessageRequest>,
    ) -> Result<Response<SendInstanceMessageResponse>, Status> {
        let external_identity = external_worker_identity(&request);
        let request = request.into_inner();
        if !self.instance_send.enabled() {
            return Err(Status::unimplemented(format!(
                "instance sends are not enabled on this runtime ({ENABLED_VAR})"
            )));
        }
        if !engine_core::instance_placement::is_instance_run_id(&request.run_id) {
            return Ok(refused(SendRefusalCode::NotAnInstance));
        }
        let run = self
            .authorize_instance_call(
                external_identity.as_ref(),
                &request.project_id,
                &request.run_id,
                &request.metadata,
            )
            .await?;
        let send = SendRequest {
            text: request.text,
            to: non_empty(&request.to),
            key: non_empty(&request.key),
            step_key: non_empty(&request.step_key),
        };
        let now_ns = now_unix_ns();
        let record = match engine_core::instance_send::send_record(
            &request.project_id,
            &request.run_id,
            &run.metadata,
            &send,
            now_ns,
        ) {
            Ok(record) => record,
            Err(SendError::Refused(code)) => return Ok(refused(code)),
            Err(SendError::Invalid(error)) => {
                return Err(Status::invalid_argument(error.to_string()))
            }
        };
        let identity = engine_core::instance_placement::parse_inbox_run_id(&record.run_id)
            .ok_or_else(|| Status::internal("a message's record is not on an inbox"))?;
        // The limits are read from this node's projection of the instance's
        // partition, so only a node applying it can answer.
        if !self.applies_partition_of(&record.run_id) {
            return Err(Status::unavailable(
                "this node is not applying the instance's partition; retry the same step",
            ));
        }
        self.wait_for_send_limits(&record.run_id).await?;
        if let Some(code) = self.send_limit(&record, &identity, now_ns).await? {
            return Ok(refused(code));
        }
        // The message's journal slot is its id: a retry of the same step
        // finds the first record, and is answered from it.
        let outcome = self
            .segment
            .append_batch_with_outcome(std::slice::from_ref(&record))
            .await
            .map_err(engine_err_to_status)?;
        outcome
            .validate_cardinality(1, "SendInstanceMessage")
            .map_err(engine_err_to_status)?;
        let message = if outcome.appended[0] {
            let mut appended = record.clone();
            appended.offset = outcome.offsets[0];
            self.cache.put(Arc::new(appended));
            stored_message(&record)?
        } else {
            self.committed_message(&record, outcome.offsets[0]).await?
        };
        Ok(sent(&message, identity.inbox_key()))
    }

    /// Wait until this node has applied the inbox's partition through its
    /// tail as it was when the send arrived. The limits and "already
    /// recorded" are read from the fold, so without this a retried send that
    /// is already recorded could be refused at a limit while the fold lags,
    /// and a loop of sends could pass a limit by as many as the fold is
    /// behind. Past the wait the send answers UNAVAILABLE, and the SDK
    /// retries the same step. A composition without processors applies
    /// synchronously and never waits.
    async fn wait_for_send_limits(&self, inbox_run_id: &str) -> Result<(), Status> {
        if self.processor_health.is_none() {
            return Ok(());
        }
        let partition =
            engine_core::routing::partition_for_run(inbox_run_id, self.segment.partition_count());
        let tail = self
            .segment
            .partition_tail_offset(partition)
            .await
            .map_err(engine_err_to_status)?;
        let (_, through) = engine_core::partition_offset::decode_offset(tail);
        let deadline = tokio::time::Instant::now() + SEND_APPLY_WAIT;
        while self.lag_clock.applied_through(partition as u32) < through {
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "this node has not applied the instance's latest messages yet; retry the \
                     same step",
                ));
            }
            tokio::time::sleep(SEND_APPLY_POLL).await;
        }
        Ok(())
    }

    /// The limit a send would break, if any: the instance's pending
    /// deliveries, then its hourly count. Both are read before the append,
    /// once this node's fold has caught up, so only sends that race each
    /// other can pass a limit, by a few.
    async fn send_limit(
        &self,
        record: &Record,
        identity: &engine_core::instance_placement::InstanceIdentity,
        now_ns: i64,
    ) -> Result<Option<SendRefusalCode>, Status> {
        let Some(store) = self.store.as_ref() else {
            return Ok(None);
        };
        // A retried step whose message is already recorded is answered with
        // it, whatever the instance has sent since.
        let message_id = record
            .metadata
            .get(engine_core::instance::META_INSTANCE_MESSAGE_ID)
            .map(String::as_str)
            .unwrap_or_default();
        match store
            .load_instance_message(&identity.instance_key(), message_id)
            .await
        {
            Ok(Some(_)) => return Ok(None),
            Ok(None) | Err(engine_core::error::EngineError::InvalidArgument(_)) => {}
            Err(error) => return Err(engine_err_to_status(error)),
        }
        let pending = store
            .pending_runtime_deliveries(
                &record.project_id,
                &record.run_id,
                engine_core::instance::MAX_HELD_MESSAGES,
            )
            .await
            .map_err(|error| {
                Status::unavailable(format!(
                    "the instance's pending deliveries can't be counted; retry the same step: \
                     {error}"
                ))
            })?;
        if pending.is_some_and(|pending| pending >= engine_core::instance::MAX_HELD_MESSAGES) {
            return Ok(Some(SendRefusalCode::WaitingLimit));
        }
        let instance = match store.load_instance_record(&identity.instance_key()).await {
            Ok(data) => data,
            // A store that keeps no instance records has no count to check.
            Err(engine_core::error::EngineError::InvalidArgument(_)) => None,
            Err(error) => return Err(engine_err_to_status(error)),
        }
        .map(|data| InstanceRecord::decode(&data))
        .transpose()
        .map_err(|error| Status::internal(format!("decode instance: {error}")))?;
        if instance.is_some_and(|instance| instance.message_rate_exceeded(now_ns)) {
            return Ok(Some(SendRefusalCode::InstanceHourlyLimit));
        }
        Ok(None)
    }

    /// The `instance.message` a retried send lost to, read back from the
    /// journal at the offset the duplicate was answered with.
    async fn committed_message(
        &self,
        record: &Record,
        offset: Offset,
    ) -> Result<StoredMessage, Status> {
        let committed = self
            .segment
            .read_range(offset, Offset(offset.0 + 1))
            .await
            .map_err(engine_err_to_status)?
            .into_iter()
            .next()
            .ok_or_else(|| Status::unavailable("the message's first send is not readable yet"))?;
        let message = stored_message(&committed)?;
        if Some(&message.message_id)
            != record
                .metadata
                .get(engine_core::instance::META_INSTANCE_MESSAGE_ID)
        {
            return Err(Status::internal(
                "the journal answered a retried send with another record",
            ));
        }
        Ok(message)
    }
}

fn stored_message(record: &Record) -> Result<StoredMessage, Status> {
    serde_json::from_slice(&record.data)
        .map_err(|error| Status::internal(format!("decode message: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(flag: Option<&str>) -> Result<InstanceSendConfig, String> {
        InstanceSendConfig::from_lookup(|name| match name {
            ENABLED_VAR => flag.map(str::to_string),
            _ => None,
        })
    }

    #[test]
    fn the_flag_is_off_by_default() {
        for off in [None, Some("false"), Some("0"), Some("")] {
            assert!(!read(off).unwrap().enabled(), "{off:?}");
        }
        for on in ["true", "1", " true "] {
            assert!(read(Some(on)).unwrap().enabled(), "{on}");
        }
    }

    #[test]
    fn an_invalid_flag_stops_startup() {
        assert!(read(Some("yes")).is_err());
    }
}
