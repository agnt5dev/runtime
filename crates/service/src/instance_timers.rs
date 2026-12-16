//! Timers an agent instance's run sets and cancels by key.
//!
//! A run of an instance sets a timer on its own instance through
//! `SetInstanceTimer` and cancels one through `CancelInstanceTimer`. Both are
//! gated by `AGNT5_INSTANCE_TIMER_KEYS_ENABLED`. While the gate is shut, both
//! answer UNIMPLEMENTED, so an SDK can fall back to its legacy follow-up
//! request. Only an instance's own run can make either call, so no project
//! scope is needed, and a run's timers keep working while its project has
//! agent instances off: its active run finishes normally.

use std::collections::HashMap;
use std::sync::Arc;

use engine_core::instance::{
    InstanceError, InstanceKey, InstanceTimerCancel, InstanceTimerCancelOutcome,
    InstanceTimerEntry, InstanceTimerRequest, ScheduledInstanceTimer, StoredInstanceTimerCancel,
    MAX_PENDING_INSTANCE_TIMERS, MAX_TIMER_CONTENT_BYTES, TIMER_STATUS_REFUSED,
};
use engine_core::storage_contract::WorkflowQueryStore;
use engine_core::traits::Segment;
use engine_core::types::{Offset, Record};
use engine_proto::{
    CancelInstanceTimerRequest, CancelInstanceTimerResponse, InstanceTimer, InstanceTimerRefusal,
    InstanceTimerRefusalReason, SetInstanceTimerRequest,
};
use tonic::{Request, Response, Status};

use crate::{engine_err_to_status, external_worker_identity, now_unix_ns, EngineServiceImpl};

const ENABLED_VAR: &str = "AGNT5_INSTANCE_TIMER_KEYS_ENABLED";
/// How long a cancel waits for its record to be applied. The instance's
/// partition applies it moments after the append; past this the call answers
/// UNAVAILABLE, and a retry of the same step reads the result.
const CANCEL_APPLY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
const CANCEL_APPLY_POLL: std::time::Duration = std::time::Duration::from_millis(10);

/// Whether runs may set and cancel instance timers by key. Off by default:
/// the release that carries the readers of the new records ships with it off,
/// and a later release turns it on.
#[derive(Clone, Debug, Default)]
pub struct InstanceTimerKeysConfig {
    enabled: bool,
}

impl InstanceTimerKeysConfig {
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

/// Where a keyed timer is now, and the run that took it, if one did.
struct TimerState {
    state: &'static str,
    event_id: String,
    taken_by_run_id: String,
}

fn instance_timer_answer(scheduled: ScheduledInstanceTimer, state: TimerState) -> InstanceTimer {
    InstanceTimer {
        timer_id: scheduled.timer_id,
        key: scheduled.key,
        state: state.state.to_string(),
        due_at_ns: scheduled.due_at_ns,
        thread_id: scheduled.thread_id,
        content: serde_json::to_vec(&scheduled.content).unwrap_or_default(),
        set_at_ns: scheduled.set_at_ns,
        set_by_run_id: scheduled.set_by_run_id,
        event_id: state.event_id,
        taken_by_run_id: state.taken_by_run_id,
    }
}

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
const INSTANCE_TIMER_REFUSAL_TYPE_URL: &str = "type.googleapis.com/api.v1.InstanceTimerRefusal";

/// A set the timer limits refuse: `INVALID_ARGUMENT`, so an SDK that predates
/// the limits refuses it as an invalid timer, with the refusal in the status
/// details for one that raises the limit's own error.
fn timer_refusal(refusal: InstanceTimerRefusal) -> Status {
    use prost::Message;
    let code = tonic::Code::InvalidArgument;
    let details = crate::GoogleRpcStatus {
        code: code as i32,
        message: refusal.message.clone(),
        details: vec![crate::GoogleProtobufAny {
            type_url: INSTANCE_TIMER_REFUSAL_TYPE_URL.to_string(),
            value: refusal.encode_to_vec(),
        }],
    };
    Status::with_details(
        code,
        refusal.message.clone(),
        bytes::Bytes::from(details.encode_to_vec()),
    )
}

fn not_enabled() -> Status {
    Status::unimplemented(format!(
        "instance timers by key are not enabled on this runtime ({ENABLED_VAR})"
    ))
}

impl<S: Segment> EngineServiceImpl<S> {
    pub(crate) async fn set_instance_timer_rpc(
        &self,
        request: Request<SetInstanceTimerRequest>,
    ) -> Result<Response<InstanceTimer>, Status> {
        let external_identity = external_worker_identity(&request);
        let request = request.into_inner();
        if !self.instance_timer_keys.enabled() {
            return Err(not_enabled());
        }
        let run = self
            .authorize_instance_call(
                external_identity.as_ref(),
                &request.project_id,
                &request.run_id,
                &request.metadata,
            )
            .await?;
        // Refused before anything is appended: the content is copied into
        // the event the timer delivers.
        if request.content.len() > MAX_TIMER_CONTENT_BYTES {
            return Err(timer_refusal(InstanceTimerRefusal {
                reason: InstanceTimerRefusalReason::TooLarge as i32,
                message: format!(
                    "timer content is {} bytes; the limit is {MAX_TIMER_CONTENT_BYTES}. \
                     Keep larger data in the instance's state and pass a reference",
                    request.content.len()
                ),
                size_bytes: i64::try_from(request.content.len()).unwrap_or(i64::MAX),
                limit_bytes: MAX_TIMER_CONTENT_BYTES as i64,
                ..Default::default()
            }));
        }
        let content = if request.content.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&request.content).map_err(|error| {
                Status::invalid_argument(format!("content is not JSON: {error}"))
            })?
        };
        // The runtime's clock, not the worker's, fixes the due time.
        let now_ns = now_unix_ns();
        let record = engine_core::instance::instance_timer_record(
            &request.project_id,
            &request.run_id,
            &run.metadata,
            &InstanceTimerRequest {
                key: (!request.key.is_empty()).then(|| request.key.clone()),
                delay_ms: request.delay_ms,
                content,
                step_key: request.step_key.clone(),
                thread_id: request.thread_id.clone(),
            },
            now_ns,
        )
        .map_err(|error| match error {
            InstanceError::TimerTooFar {
                delay_ms,
                longest_delay_ms,
            } => timer_refusal(InstanceTimerRefusal {
                reason: InstanceTimerRefusalReason::TooFar as i32,
                message: format!(
                    "a timer can be due at most {} days ahead",
                    longest_delay_ms / DAY_MS
                ),
                due_at_ns: now_ns.saturating_add(delay_ms.saturating_mul(1_000_000)),
                longest_delay_ms,
                ..Default::default()
            }),
            other => Status::invalid_argument(other.to_string()),
        })?;
        let timer_id = record
            .metadata
            .get("timer_id")
            .cloned()
            .ok_or_else(|| Status::internal("a keyed timer's record has no id"))?;
        // Whether the timer was set is decided when the instance's projection
        // applies the record: the pending limit counts in journal order. A
        // retried step whose set is already decided reads it on any node;
        // otherwise the answer can only come from a node applying the
        // instance's partition.
        let decided = self
            .load_timer_projection(&record.project_id, &timer_id)
            .await?;
        if decided.is_none() && !self.applies_partition_of(&record.run_id) {
            return Err(Status::unavailable(
                "this node is not applying the instance's partition; retry the same step",
            ));
        }
        let outcome = self
            .segment
            .append_batch_with_outcome(std::slice::from_ref(&record))
            .await
            .map_err(engine_err_to_status)?;
        outcome
            .validate_cardinality(1, "SetInstanceTimer")
            .map_err(engine_err_to_status)?;
        let scheduled = if outcome.appended[0] {
            let mut appended = record.clone();
            appended.offset = outcome.offsets[0];
            self.cache.put(Arc::new(appended));
            ScheduledInstanceTimer::from_record(&record)
                .ok_or_else(|| Status::internal("a keyed timer's record is unreadable"))?
        } else {
            // A retry of the step: the journal kept the first record. Answer
            // from that record, never from the timer projection, which can
            // lag behind a first set whose answer was lost.
            self.committed_instance_timer(&record, outcome.offsets[0])
                .await?
        };
        let decided = match decided {
            Some(timer) => timer,
            None => {
                self.wait_for_timer_projection(&record.project_id, &timer_id)
                    .await?
            }
        };
        if decided.status == TIMER_STATUS_REFUSED {
            return Err(timer_refusal(InstanceTimerRefusal {
                reason: InstanceTimerRefusalReason::LimitReached as i32,
                message: format!(
                    "the instance has {MAX_PENDING_INSTANCE_TIMERS} timers pending; \
                     cancel one, or replace one by setting its key again"
                ),
                limit: MAX_PENDING_INSTANCE_TIMERS as i64,
                ..Default::default()
            }));
        }
        let state = self
            .instance_timer_state(&record.project_id, &record.run_id, &scheduled)
            .await?;
        Ok(Response::new(instance_timer_answer(scheduled, state)))
    }

    /// The timer's row once this node's projection has applied its set.
    async fn wait_for_timer_projection(
        &self,
        project_id: &str,
        timer_id: &str,
    ) -> Result<engine_proto::Timer, Status> {
        let deadline = tokio::time::Instant::now() + CANCEL_APPLY_WAIT;
        loop {
            if let Some(timer) = self.load_timer_projection(project_id, timer_id).await? {
                return Ok(timer);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "the set is recorded but not applied yet; retry the same step for its result",
                ));
            }
            tokio::time::sleep(CANCEL_APPLY_POLL).await;
        }
    }

    /// Check an instance call, a timer, a cron or a send, against the calling
    /// run's lease, as `Append` checks a worker's record, and return the run
    /// as projected.
    pub(crate) async fn authorize_instance_call(
        &self,
        external_identity: Option<&crate::ExternalWorkerIdentity>,
        project_id: &str,
        run_id: &str,
        authority: &HashMap<String, String>,
    ) -> Result<engine_proto::Run, Status> {
        if project_id.is_empty() || run_id.is_empty() {
            return Err(Status::invalid_argument(
                "project_id and run_id are required",
            ));
        }
        self.authorize_external_run(external_identity, project_id, run_id)
            .await?;
        // A probe of a worker-owned record carries the authority through the
        // same check a worker's append goes through; it is never written. It
        // takes only the lease fields that check reads, so nothing else in
        // the request (an activation marker, say) can steer it.
        const LEASE_AUTHORITY_KEYS: &[&str] = &[
            "worker_id",
            "worker_session_id",
            "lease_id",
            "dispatch_mode",
            engine_core::lease_fence::RUN_META_LEASE_ATTEMPT,
            engine_core::journal_contract::META_ASSIGNMENT_COMMIT_OFFSET,
        ];
        let authority = LEASE_AUTHORITY_KEYS
            .iter()
            .filter_map(|key| {
                authority
                    .get(*key)
                    .map(|value| (key.to_string(), value.clone()))
            })
            .collect();
        let mut probe = Record {
            offset: Offset::ZERO,
            project_id: project_id.to_string(),
            run_id: run_id.to_string(),
            event_type: "timer.scheduled".to_string(),
            data: Default::default(),
            timestamp_ns: 0,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: authority,
            data_type: "json".to_string(),
            data_checksum: None,
            data_compressed: false,
        };
        self.validate_record_scope(&probe)?;
        self.validate_worker_mutation_authority(&mut probe).await?;
        self.authoritative_completion_run(project_id, run_id, None)
            .await
    }

    /// The `timer.scheduled` a retried set lost to, read back from the
    /// journal at the offset the duplicate was answered with.
    async fn committed_instance_timer(
        &self,
        record: &Record,
        offset: Offset,
    ) -> Result<ScheduledInstanceTimer, Status> {
        let committed = self
            .segment
            .read_range(offset, Offset(offset.0 + 1))
            .await
            .ok()
            .and_then(|records| records.into_iter().next())
            .filter(|committed| {
                committed.metadata.get("timer_id") == record.metadata.get("timer_id")
            });
        if let Some(scheduled) = committed
            .as_ref()
            .and_then(ScheduledInstanceTimer::from_record)
        {
            return Ok(scheduled);
        }
        // The journal no longer holds the record in its hot tier: the timer
        // projection has long caught up with it by then.
        let timer_id = record.metadata.get("timer_id").cloned().unwrap_or_default();
        let timer = self
            .load_timer_projection(&record.project_id, &timer_id)
            .await?
            .ok_or_else(|| Status::unavailable("the timer's first set is not readable yet"))?;
        let payload =
            engine_core::instance::FollowupPayload::from_schedule_payload(&timer.schedule_payload)
                .ok_or_else(|| Status::internal("a keyed timer carries no payload"))?;
        Ok(ScheduledInstanceTimer {
            timer_id,
            key: timer
                .timer_key
                .strip_prefix(engine_core::instance::INSTANCE_TIMER_KEY_PREFIX)
                .unwrap_or_default()
                .to_string(),
            due_at_ns: timer
                .fire_at
                .map(|at| at.seconds * 1_000_000_000 + i64::from(at.nanos))
                .unwrap_or_default(),
            set_at_ns: record.timestamp_ns,
            set_by_run_id: record
                .metadata
                .get(engine_core::journal_contract::META_FOLLOWUP_REQUESTED_BY)
                .cloned()
                .unwrap_or_default(),
            thread_id: payload.conversation_id,
            content: payload.content,
        })
    }

    async fn load_timer_projection(
        &self,
        project_id: &str,
        timer_id: &str,
    ) -> Result<Option<engine_proto::Timer>, Status> {
        let Some(store) = self.store.as_ref() else {
            return Ok(None);
        };
        WorkflowQueryStore::load_timer(store.as_ref(), project_id, timer_id)
            .await
            .map_err(engine_err_to_status)?
            .map(|data| {
                prost::Message::decode(data.as_slice())
                    .map_err(|error| Status::internal(format!("decode timer: {error}")))
            })
            .transpose()
    }

    /// A keyed timer's state now, as far as this node's projection has seen:
    /// from its key's entry while the key still names it, else from the timer
    /// projection. One it hasn't seen yet is pending.
    async fn instance_timer_state(
        &self,
        project_id: &str,
        inbox_run_id: &str,
        scheduled: &ScheduledInstanceTimer,
    ) -> Result<TimerState, Status> {
        if let (Some(store), Some(identity)) = (
            self.store.as_ref(),
            engine_core::instance_placement::parse_inbox_run_id(inbox_run_id),
        ) {
            let entry = store
                .load_instance_timer_key(&identity.instance_key(), &scheduled.key)
                .await
                .map_err(engine_err_to_status)?
                .map(|data| serde_json::from_slice::<InstanceTimerEntry>(&data))
                .transpose()
                .map_err(|error| Status::internal(format!("decode instance timer key: {error}")))?
                .filter(|entry| entry.timer_id == scheduled.timer_id);
            if let Some(entry) = entry {
                return Ok(TimerState {
                    state: entry.state.as_str(),
                    event_id: entry.item_id.unwrap_or_default(),
                    taken_by_run_id: entry.taken_by_run_id.unwrap_or_default(),
                });
            }
        }
        let timer = self
            .load_timer_projection(project_id, &scheduled.timer_id)
            .await?;
        let state = match timer.as_ref().map(|timer| timer.status.as_str()) {
            Some("fired") => "fired",
            Some("canceled") => "cancelled",
            Some("replaced") => "replaced",
            _ => "pending",
        };
        Ok(TimerState {
            state,
            event_id: String::new(),
            taken_by_run_id: String::new(),
        })
    }

    /// Whether this node's processor for `run_id`'s partition is applying
    /// records. A composition without processor health (tests, a single
    /// in-process node) always is.
    pub(crate) fn applies_partition_of(&self, run_id: &str) -> bool {
        let Some(health) = &self.processor_health else {
            return true;
        };
        if health.has_changed().is_err() {
            return false;
        }
        let partition =
            engine_core::routing::partition_for_run(run_id, self.segment.partition_count()) as u32;
        health
            .borrow()
            .partitions
            .iter()
            .any(|status| status.partition_id == partition && status.is_ready())
    }

    pub(crate) async fn cancel_instance_timer_rpc(
        &self,
        request: Request<CancelInstanceTimerRequest>,
    ) -> Result<Response<CancelInstanceTimerResponse>, Status> {
        let external_identity = external_worker_identity(&request);
        let request = request.into_inner();
        if !self.instance_timer_keys.enabled() {
            return Err(not_enabled());
        }
        let run = self
            .authorize_instance_call(
                external_identity.as_ref(),
                &request.project_id,
                &request.run_id,
                &request.metadata,
            )
            .await?;
        let record = engine_core::instance::instance_timer_cancel_record(
            &request.project_id,
            &request.run_id,
            &run.metadata,
            &request.key,
            &request.step_key,
            now_unix_ns(),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let cancel: InstanceTimerCancel = serde_json::from_slice(&record.data)
            .map_err(|error| Status::internal(format!("cancel record: {error}")))?;
        let key = engine_core::instance_placement::parse_inbox_run_id(&record.run_id)
            .ok_or_else(|| Status::internal("a cancel's record is not on an inbox"))?
            .instance_key();
        // A repeated cancel step answers with its first result and writes
        // nothing, even if the key was set again since.
        if let Some(stored) = self.instance_timer_cancel_result(&key, &cancel).await? {
            return self.cancel_answer(&request.project_id, stored).await;
        }
        // The answer is read from this node's projection, so a node that
        // isn't applying the instance's partition could never give it.
        if !self.applies_partition_of(&record.run_id) {
            return Err(Status::unavailable(
                "this node is not applying the instance's partition; retry the same step",
            ));
        }
        // The cancel's journal slot is its cancel id: a retry while the
        // partition is behind finds the first record and only waits.
        let outcome = self
            .segment
            .append_batch_with_outcome(std::slice::from_ref(&record))
            .await
            .map_err(engine_err_to_status)?;
        outcome
            .validate_cardinality(1, "CancelInstanceTimer")
            .map_err(engine_err_to_status)?;
        if outcome.appended[0] {
            let mut appended = record.clone();
            appended.offset = outcome.offsets[0];
            self.cache.put(Arc::new(appended));
        }
        // The result is decided when the instance's projection applies the
        // record, so a cancel and a fire are ordered by the journal alone.
        // Every node applies every partition, so it is read here once this
        // node's replica catches up.
        let deadline = tokio::time::Instant::now() + CANCEL_APPLY_WAIT;
        loop {
            if let Some(stored) = self.instance_timer_cancel_result(&key, &cancel).await? {
                return self.cancel_answer(&request.project_id, stored).await;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "the cancel is recorded but not applied yet; retry the same step for its result",
                ));
            }
            tokio::time::sleep(CANCEL_APPLY_POLL).await;
        }
    }

    async fn instance_timer_cancel_result(
        &self,
        key: &InstanceKey,
        cancel: &InstanceTimerCancel,
    ) -> Result<Option<StoredInstanceTimerCancel>, Status> {
        let Some(store) = self.store.as_ref() else {
            return Err(Status::unavailable("materialized store not configured"));
        };
        store
            .load_instance_timer_cancel(key, &cancel.cancel_id)
            .await
            .map_err(engine_err_to_status)?
            .map(|data| {
                serde_json::from_slice(&data)
                    .map_err(|error| Status::internal(format!("decode cancel result: {error}")))
            })
            .transpose()
    }

    async fn cancel_answer(
        &self,
        project_id: &str,
        stored: StoredInstanceTimerCancel,
    ) -> Result<Response<CancelInstanceTimerResponse>, Status> {
        let outcome = match stored.outcome {
            InstanceTimerCancelOutcome::CancelledPending => {
                engine_proto::InstanceTimerCancelOutcome::CancelledPending
            }
            InstanceTimerCancelOutcome::CancelledFired => {
                engine_proto::InstanceTimerCancelOutcome::CancelledFired
            }
            InstanceTimerCancelOutcome::AlreadyTaken => {
                engine_proto::InstanceTimerCancelOutcome::AlreadyTaken
            }
            InstanceTimerCancelOutcome::AlreadyCancelled => {
                engine_proto::InstanceTimerCancelOutcome::AlreadyCancelled
            }
            InstanceTimerCancelOutcome::NotFound => {
                engine_proto::InstanceTimerCancelOutcome::NotFound
            }
        };
        let timer = match stored.timer {
            Some(entry) => Some(self.entry_answer(project_id, &stored.key, entry).await?),
            None => None,
        };
        Ok(Response::new(CancelInstanceTimerResponse {
            outcome: outcome as i32,
            timer,
        }))
    }

    /// A key index entry as the caller sees it, with the content its timer
    /// carries.
    async fn entry_answer(
        &self,
        project_id: &str,
        key: &str,
        entry: InstanceTimerEntry,
    ) -> Result<InstanceTimer, Status> {
        let content = self
            .load_timer_projection(project_id, &entry.timer_id)
            .await?
            .and_then(|timer| {
                engine_core::instance::FollowupPayload::from_schedule_payload(
                    &timer.schedule_payload,
                )
            })
            .map(|payload| serde_json::to_vec(&payload.content).unwrap_or_default())
            .unwrap_or_default();
        Ok(InstanceTimer {
            timer_id: entry.timer_id,
            key: key.to_string(),
            state: entry.state.as_str().to_string(),
            due_at_ns: entry.due_at_ns,
            thread_id: entry.thread_id,
            content,
            set_at_ns: entry.set_at_ns,
            set_by_run_id: entry.set_by_run_id,
            event_id: entry.item_id.unwrap_or_default(),
            taken_by_run_id: entry.taken_by_run_id.unwrap_or_default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PROJECT: &str = "0190d4a8-0000-7000-8000-00000000000a";

    fn read(
        flag: Option<&str>,
        allowlist: Option<&str>,
    ) -> Result<InstanceTimerKeysConfig, String> {
        InstanceTimerKeysConfig::from_lookup(|name| match name {
            ENABLED_VAR => flag.map(str::to_string),
            "AGNT5_INSTANCE_INBOX_PROJECT_ALLOWLIST" => allowlist.map(str::to_string),
            _ => None,
        })
    }

    #[test]
    fn the_flag_is_off_by_default() {
        for off in [None, Some("false"), Some("0"), Some("")] {
            assert!(!read(off, None).unwrap().enabled(), "{off:?}");
        }
        for on in ["true", "1", " true "] {
            assert!(read(Some(on), None).unwrap().enabled(), "{on}");
        }
    }

    #[test]
    fn timer_keys_ignore_the_removed_allowlist() {
        // Listed, unlisted or malformed, the allowlist changes nothing.
        for allowlist in [Some(PROJECT), Some("not-a-uuid"), Some(""), None] {
            assert!(
                read(Some("true"), allowlist).unwrap().enabled(),
                "{allowlist:?}"
            );
            assert!(!read(None, allowlist).unwrap().enabled(), "{allowlist:?}");
        }
    }

    #[test]
    fn an_invalid_flag_stops_startup() {
        assert!(read(Some("yes"), None).is_err());
    }
}
