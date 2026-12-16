//! Crons an agent instance's run sets, cancels and lists by key.
//!
//! A cron is a recurring timer on one instance: a five-field expression in a
//! named time zone. A run sets one on its own instance through
//! `SetInstanceCron`, cancels one through `CancelInstanceCron`, and lists
//! them through `ListInstanceCrons`. All three are gated by
//! `AGNT5_INSTANCE_CRONS_ENABLED`; while it is off they answer
//! UNIMPLEMENTED, which the SDK raises as "not enabled". Only an instance's
//! own run can make these calls.

use std::sync::Arc;

use engine_core::instance::InstanceKey;
use engine_core::instance_cron::{
    CronCancel, CronCancelOutcome, CronDefinition, CronRequest, CronSet, CronSetOutcome, CronState,
    InstanceCronEntry, MissedFire, StoredCronCancel, StoredCronSet, MAX_ACTIVE_CRONS,
    MAX_CRON_CONTENT_BYTES,
};
use engine_core::traits::Segment;
use engine_proto::{
    CancelInstanceCronRequest, CancelInstanceCronResponse, InstanceCron, InstanceCronCancelOutcome,
    InstanceCronSetOutcome, ListInstanceCronsRequest, ListInstanceCronsResponse,
    SetInstanceCronRequest, SetInstanceCronResponse,
};
use tonic::{Request, Response, Status};

use crate::{engine_err_to_status, external_worker_identity, now_unix_ns, EngineServiceImpl};

const ENABLED_VAR: &str = "AGNT5_INSTANCE_CRONS_ENABLED";
/// How long a set or cancel waits for its record to be applied. The
/// instance's partition applies it moments after the append; past this the
/// call answers UNAVAILABLE, and a retry of the same step reads the result.
const APPLY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
const APPLY_POLL: std::time::Duration = std::time::Duration::from_millis(10);

/// Whether runs may set, cancel and list crons on their instance. Off by
/// default: the release that carries the readers of the cron records ships
/// with it off, and a later release turns it on.
#[derive(Clone, Debug, Default)]
pub struct InstanceCronsConfig {
    enabled: bool,
}

impl InstanceCronsConfig {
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

fn not_enabled() -> Status {
    Status::unimplemented(format!(
        "instance crons are not enabled on this runtime ({ENABLED_VAR})"
    ))
}

impl<S: Segment> EngineServiceImpl<S> {
    pub(crate) async fn set_instance_cron_rpc(
        &self,
        request: Request<SetInstanceCronRequest>,
    ) -> Result<Response<SetInstanceCronResponse>, Status> {
        let external_identity = external_worker_identity(&request);
        let request = request.into_inner();
        if !self.instance_crons.enabled() {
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
        // Refused before anything is appended: content past the limit would
        // be copied into every event the cron delivers.
        if request.content.len() > MAX_CRON_CONTENT_BYTES {
            return Ok(Response::new(SetInstanceCronResponse {
                outcome: InstanceCronSetOutcome::TooLarge as i32,
                reason: format!(
                    "cron content is {} bytes; the limit is {MAX_CRON_CONTENT_BYTES}",
                    request.content.len()
                ),
                size_bytes: i64::try_from(request.content.len()).unwrap_or(i64::MAX),
                limit_bytes: MAX_CRON_CONTENT_BYTES as i64,
                ..Default::default()
            }));
        }
        let definition = match cron_definition(&request) {
            Ok(definition) => definition,
            Err(reason) => return Ok(Response::new(invalid(reason))),
        };
        if let Err(error) = engine_core::instance_cron::validate_cron(&request.key, &definition) {
            return Ok(Response::new(invalid(error.to_string())));
        }
        // The runtime's clock, not the worker's, fixes the first occurrence.
        let record = engine_core::instance_cron::cron_set_record(
            &request.project_id,
            &request.run_id,
            &run.metadata,
            &CronRequest {
                key: request.key.clone(),
                definition,
                step_key: request.step_key.clone(),
            },
            now_unix_ns(),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let cron_set: CronSet = serde_json::from_slice(&record.data)
            .map_err(|error| Status::internal(format!("set record: {error}")))?;
        let key = engine_core::instance_placement::parse_inbox_run_id(&record.run_id)
            .ok_or_else(|| Status::internal("a set's record is not on an inbox"))?
            .instance_key();
        // A repeated set step answers with its first result and writes
        // nothing, even if the cron changed since.
        if let Some(stored) = self.cron_set_result(&key, &cron_set.set_id).await? {
            return Ok(Response::new(set_answer(stored)));
        }
        // The answer is read from this node's projection, so a node that
        // isn't applying the instance's partition could never give it.
        if !self.applies_partition_of(&record.run_id) {
            return Err(Status::unavailable(
                "this node is not applying the instance's partition; retry the same step",
            ));
        }
        self.append_once(&record, "SetInstanceCron").await?;
        // Whether the cron was set, and at which version, is decided when the
        // instance's projection applies the record.
        let deadline = tokio::time::Instant::now() + APPLY_WAIT;
        loop {
            if let Some(stored) = self.cron_set_result(&key, &cron_set.set_id).await? {
                return Ok(Response::new(set_answer(stored)));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "the set is recorded but not applied yet; retry the same step for its result",
                ));
            }
            tokio::time::sleep(APPLY_POLL).await;
        }
    }

    /// Append one record whose journal slot keeps a retry to one record.
    async fn append_once(
        &self,
        record: &engine_core::types::Record,
        rpc: &str,
    ) -> Result<(), Status> {
        let outcome = self
            .segment
            .append_batch_with_outcome(std::slice::from_ref(record))
            .await
            .map_err(engine_err_to_status)?;
        outcome
            .validate_cardinality(1, rpc)
            .map_err(engine_err_to_status)?;
        if outcome.appended[0] {
            let mut appended = record.clone();
            appended.offset = outcome.offsets[0];
            self.cache.put(Arc::new(appended));
        }
        Ok(())
    }

    async fn cron_set_result(
        &self,
        key: &InstanceKey,
        set_id: &str,
    ) -> Result<Option<StoredCronSet>, Status> {
        let Some(store) = self.store.as_ref() else {
            return Err(Status::unavailable("materialized store not configured"));
        };
        store
            .load_instance_cron_set(key, set_id)
            .await
            .map_err(engine_err_to_status)?
            .map(|data| {
                serde_json::from_slice(&data)
                    .map_err(|error| Status::internal(format!("decode set result: {error}")))
            })
            .transpose()
    }

    pub(crate) async fn cancel_instance_cron_rpc(
        &self,
        request: Request<CancelInstanceCronRequest>,
    ) -> Result<Response<CancelInstanceCronResponse>, Status> {
        let external_identity = external_worker_identity(&request);
        let request = request.into_inner();
        if !self.instance_crons.enabled() {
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
        let record = engine_core::instance_cron::cron_cancel_record(
            &request.project_id,
            &request.run_id,
            &run.metadata,
            &request.key,
            &request.step_key,
            now_unix_ns(),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let cancel: CronCancel = serde_json::from_slice(&record.data)
            .map_err(|error| Status::internal(format!("cancel record: {error}")))?;
        let key = engine_core::instance_placement::parse_inbox_run_id(&record.run_id)
            .ok_or_else(|| Status::internal("a cancel's record is not on an inbox"))?
            .instance_key();
        // A repeated cancel step answers with its first result and writes
        // nothing, even if the key was set again since.
        if let Some(stored) = self.cron_cancel_result(&key, &cancel.cancel_id).await? {
            return Ok(Response::new(cancel_answer(stored)));
        }
        if !self.applies_partition_of(&record.run_id) {
            return Err(Status::unavailable(
                "this node is not applying the instance's partition; retry the same step",
            ));
        }
        self.append_once(&record, "CancelInstanceCron").await?;
        // The result is decided when the instance's projection applies the
        // record, so a cancel and a fire are ordered by the journal alone.
        let deadline = tokio::time::Instant::now() + APPLY_WAIT;
        loop {
            if let Some(stored) = self.cron_cancel_result(&key, &cancel.cancel_id).await? {
                return Ok(Response::new(cancel_answer(stored)));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "the cancel is recorded but not applied yet; retry the same step for its result",
                ));
            }
            tokio::time::sleep(APPLY_POLL).await;
        }
    }

    async fn cron_cancel_result(
        &self,
        key: &InstanceKey,
        cancel_id: &str,
    ) -> Result<Option<StoredCronCancel>, Status> {
        let Some(store) = self.store.as_ref() else {
            return Err(Status::unavailable("materialized store not configured"));
        };
        store
            .load_instance_cron_cancel(key, cancel_id)
            .await
            .map_err(engine_err_to_status)?
            .map(|data| {
                serde_json::from_slice(&data)
                    .map_err(|error| Status::internal(format!("decode cancel result: {error}")))
            })
            .transpose()
    }

    /// The instance's active crons, by key, as this node's projection has
    /// them: a set or cancel moments ago may not show yet, though the run's
    /// own set already answered with its cron.
    pub(crate) async fn list_instance_crons_rpc(
        &self,
        request: Request<ListInstanceCronsRequest>,
    ) -> Result<Response<ListInstanceCronsResponse>, Status> {
        let external_identity = external_worker_identity(&request);
        let request = request.into_inner();
        if !self.instance_crons.enabled() {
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
        let key = engine_core::instance_cron::run_instance_key(&request.run_id, &run.metadata)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        Ok(Response::new(ListInstanceCronsResponse {
            crons: self.active_crons(&key).await?,
        }))
    }

    /// An instance's active crons, sorted by key.
    pub(crate) async fn active_crons(
        &self,
        key: &InstanceKey,
    ) -> Result<Vec<InstanceCron>, Status> {
        let Some(store) = self.store.as_ref() else {
            return Err(Status::unavailable("materialized store not configured"));
        };
        let mut crons = Vec::new();
        for data in store
            .load_instance_crons(key)
            .await
            .map_err(engine_err_to_status)?
        {
            let entry: InstanceCronEntry = serde_json::from_slice(&data)
                .map_err(|error| Status::internal(format!("decode instance cron: {error}")))?;
            if entry.state == CronState::Active {
                crons.push(cron_answer(entry));
            }
        }
        crons.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(crons)
    }
}

/// The definition a set asks for, or why it can't be one.
fn cron_definition(request: &SetInstanceCronRequest) -> Result<CronDefinition, String> {
    let content = serde_json::from_slice(&request.content)
        .map_err(|error| format!("content is not JSON: {error}"))?;
    let content = engine_core::instance_cron::cron_content(content)?;
    Ok(CronDefinition {
        cron: request.cron.clone(),
        timezone: request.timezone.clone(),
        content,
        thread_id: (!request.thread_id.is_empty()).then(|| request.thread_id.clone()),
        missed: MissedFire::parse(&request.missed).map_err(|error| error.to_string())?,
    })
}

fn invalid(reason: String) -> SetInstanceCronResponse {
    SetInstanceCronResponse {
        outcome: InstanceCronSetOutcome::Invalid as i32,
        reason,
        ..Default::default()
    }
}

fn set_answer(stored: StoredCronSet) -> SetInstanceCronResponse {
    match stored.outcome {
        CronSetOutcome::LimitReached => SetInstanceCronResponse {
            outcome: InstanceCronSetOutcome::LimitReached as i32,
            reason: format!(
                "the instance has {MAX_ACTIVE_CRONS} active crons; cancel one or replace one by its key"
            ),
            limit: MAX_ACTIVE_CRONS as i64,
            ..Default::default()
        },
        outcome => SetInstanceCronResponse {
            outcome: match outcome {
                CronSetOutcome::Unchanged => InstanceCronSetOutcome::Unchanged,
                _ => InstanceCronSetOutcome::Set,
            } as i32,
            cron: stored.cron.map(cron_answer),
            ..Default::default()
        },
    }
}

fn cancel_answer(stored: StoredCronCancel) -> CancelInstanceCronResponse {
    let outcome = match stored.outcome {
        CronCancelOutcome::Cancelled => InstanceCronCancelOutcome::Cancelled,
        CronCancelOutcome::AlreadyCancelled => InstanceCronCancelOutcome::AlreadyCancelled,
        CronCancelOutcome::NotFound => InstanceCronCancelOutcome::NotFound,
    };
    CancelInstanceCronResponse {
        outcome: outcome as i32,
        cron: stored.cron.map(cron_answer),
    }
}

/// A cron index entry as the caller sees it.
pub(crate) fn cron_answer(entry: InstanceCronEntry) -> InstanceCron {
    InstanceCron {
        key: entry.key,
        cron: entry.definition.cron,
        timezone: entry.definition.timezone,
        content: serde_json::to_vec(&entry.definition.content).unwrap_or_default(),
        thread_id: entry.definition.thread_id.unwrap_or_default(),
        missed: entry.definition.missed.as_str().to_string(),
        version: i64::try_from(entry.version).unwrap_or(i64::MAX),
        next_occurrence_ns: entry
            .pending
            .map(|pending| pending.instant_ns)
            .unwrap_or_default(),
        last_fired_ns: entry
            .last_fire
            .map(|last| last.instant_ns)
            .unwrap_or_default(),
        set_by_run_id: entry.set_by_run_id.unwrap_or_default(),
        set_at_ns: entry.set_at_ns,
        state: entry.state.as_str().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(flag: Option<&str>) -> Result<InstanceCronsConfig, String> {
        InstanceCronsConfig::from_lookup(|name| match name {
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
