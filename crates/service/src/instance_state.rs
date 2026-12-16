//! An agent instance's durable state, read and changed by key.
//!
//! A run stamped `instance_state=durable` changes its own instance's state
//! through `ChangeInstanceState` and reads it through `ReadInstanceState`;
//! the gateway does both for the state API, as an API actor. A change is an
//! `instance.state_change` on the instance's inbox, decided by the instance
//! fold as it is applied; the call waits for that decision and answers it.
//! A conflict or a refusal is an answer with a reason, not a gRPC error.
//!
//! The engine serves any stamped run whatever `AGNT5_INSTANCE_STATE_MODE`
//! says now, so turning the mode down affects only runs that start
//! afterwards. With the mode at `run`, the API and unstamped runs get
//! UNIMPLEMENTED.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use engine_core::instance::InstanceKey;
use engine_core::instance_placement::{parse_inbox_run_id, InstanceIdentity};
use engine_core::instance_state::{
    api_change_id, api_content_hash, is_durable_run, run_change_id, run_inbox, state_change_record,
    state_reads_record, Actor, ChangeOutcome, ChangeResult, Expect, InstanceStateScan,
    InstanceStateSlot, KeptRead, LogEntry, Reason, RunSlot, RunStateMeta, StateChange, StateMeta,
    StateOp, StateReads, StoredEdit, StoredValue, MAX_KEPT_READS_JOURNALLED_BYTES,
    MAX_RUN_STATE_CHANGES, MAX_STATE_KEYS,
};
use engine_core::storage_contract::TimerWorkStore;
use engine_core::traits::Segment;
use engine_core::types::Record;
use engine_proto::{
    ChangeInstanceStateRequest, ChangeInstanceStateResponse, InstanceStateEntry,
    InstanceStateHistoryRequest, InstanceStateHistoryResponse, InstanceStateTarget,
    InstanceStateVersion, KeepInstanceStateReadsRequest, KeepInstanceStateReadsResponse,
    ReadInstanceStateRequest, ReadInstanceStateResponse,
};
use prost::Message;
use tonic::{Request, Response, Status};

use crate::{engine_err_to_status, external_worker_identity, now_unix_ns, EngineServiceImpl};

/// How long a change waits for the fold, and a read for its partition to be
/// applied through the offset it must see. Past this the call answers
/// UNAVAILABLE and the caller retries the same step.
const APPLY_WAIT: Duration = Duration::from_secs(10);
const APPLY_POLL: Duration = Duration::from_millis(10);
/// The most durable entries a listing returns: the key limit keeps an
/// instance at or under it, so a listing that would pass it is refused
/// rather than cut short without saying so.
const MAX_LISTED_ENTRIES: usize = MAX_STATE_KEYS as usize;
const DEFAULT_HISTORY_LIMIT: usize = 50;
const MAX_HISTORY_LIMIT: usize = 200;
/// How far back history by run looks, in log entries, before it stops.
const MAX_HISTORY_SCAN: usize = 10_000;

/// Whose state a call reads or changes, and for whom.
struct Caller {
    inbox_run_id: String,
    key: InstanceKey,
    generation: u64,
    /// The calling run; `None` for the gateway.
    run_id: Option<String>,
}

fn not_enabled() -> Status {
    Status::unimplemented(format!(
        "agent instance state is not enabled on this runtime ({})",
        engine_core::instance_state::INSTANCE_STATE_MODE_ENV
    ))
}

impl<S: Segment> EngineServiceImpl<S> {
    /// The instance a call is for. A run reaches only its own instance, and
    /// only once stamped durable; the gateway names one, and only the
    /// gateway may.
    async fn instance_state_caller<T>(
        &self,
        request: &Request<T>,
        project_id: &str,
        run_id: &str,
        metadata: &HashMap<String, String>,
        target: Option<&InstanceStateTarget>,
    ) -> Result<Caller, Status> {
        if !run_id.is_empty() {
            let external_identity = external_worker_identity(request);
            let run = self
                .authorize_instance_call(external_identity.as_ref(), project_id, run_id, metadata)
                .await?;
            if !is_durable_run(&run.metadata) {
                return Err(Status::unimplemented(
                    "this run keeps run state; only a run stamped instance_state=durable has durable state",
                ));
            }
            let inbox_run_id = run_inbox(run_id, &run.metadata)
                .map_err(|error| Status::failed_precondition(error.to_string()))?;
            let identity = parse_inbox_run_id(&inbox_run_id)
                .ok_or_else(|| Status::internal("the run's instance inbox is unreadable"))?;
            return Ok(Caller {
                key: identity.instance_key(),
                generation: identity.generation(),
                inbox_run_id,
                run_id: Some(run_id.to_string()),
            });
        }
        if !self.instance_state_mode.durable() {
            return Err(not_enabled());
        }
        if !crate::runtime_authored_request(request, self.accept_peer_runtime_mark) {
            return Err(Status::permission_denied(
                "only an instance's run or the runtime's gateway may use its state",
            ));
        }
        let target =
            target.ok_or_else(|| Status::invalid_argument("run_id or target is required"))?;
        let identity = parse_inbox_run_id(&target.inbox_run_id)
            .ok_or_else(|| Status::invalid_argument("target.inbox_run_id is not an inbox"))?;
        let named = InstanceIdentity::new(
            project_id,
            &target.environment_id,
            &target.agent_name,
            &target.instance_key,
            identity.generation(),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        if named.instance_key() != identity.instance_key() {
            return Err(Status::invalid_argument(
                "target.inbox_run_id is not the named instance's inbox",
            ));
        }
        Ok(Caller {
            key: identity.instance_key(),
            generation: identity.generation(),
            inbox_run_id: target.inbox_run_id.clone(),
            run_id: None,
        })
    }

    fn instance_state_store(&self) -> Result<&Arc<dyn crate::EngineServiceStore>, Status> {
        self.store
            .as_ref()
            .ok_or_else(|| Status::unavailable("materialized store not configured"))
    }

    async fn load_state<T: serde::de::DeserializeOwned>(
        &self,
        key: &InstanceKey,
        slot: &InstanceStateSlot,
    ) -> Result<Option<T>, Status> {
        TimerWorkStore::load_instance_state(self.instance_state_store()?.as_ref(), key, slot)
            .await
            .map_err(engine_err_to_status)?
            .map(|data| {
                serde_json::from_slice(&data)
                    .map_err(|error| Status::internal(format!("instance state entry: {error}")))
            })
            .transpose()
    }

    async fn scan_state(
        &self,
        key: &InstanceKey,
        scan: &InstanceStateScan,
        limit: usize,
    ) -> Result<engine_core::instance_state::InstanceStateRows, Status> {
        TimerWorkStore::scan_instance_state(self.instance_state_store()?.as_ref(), key, scan, limit)
            .await
            .map_err(engine_err_to_status)
    }

    /// Append one record on the instance's inbox. A repeat of a record the
    /// journal already holds is absorbed by its idempotency slot.
    async fn append_state_record(&self, record: Record, rpc: &str) -> Result<u64, Status> {
        let outcome = self
            .segment
            .append_batch_with_outcome(std::slice::from_ref(&record))
            .await
            .map_err(engine_err_to_status)?;
        outcome
            .validate_cardinality(1, rpc)
            .map_err(engine_err_to_status)?;
        if outcome.appended[0] {
            let mut appended = record;
            appended.offset = outcome.offsets[0];
            self.cache.put(Arc::new(appended));
        }
        Ok(outcome.offsets[0].0)
    }

    /// Wait until this node has applied the instance's partition through
    /// `min_offset`, and through the partition's tail as it was when the read
    /// began, so a read sees the caller's own writes and every change that
    /// returned before it. A composition without processors (tests, a single
    /// in-process engine) applies synchronously and never waits.
    async fn wait_for_state_reads(
        &self,
        inbox_run_id: &str,
        min_offset: u64,
    ) -> Result<(), Status> {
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
        let (_, tail_local) = engine_core::partition_offset::decode_offset(tail);
        let mut through = tail_local;
        if min_offset != 0 {
            let (min_partition, min_local) = engine_core::partition_offset::decode_offset(
                engine_core::types::Offset(min_offset),
            );
            if min_partition != partition {
                return Err(Status::invalid_argument(
                    "min_offset is not on the instance's partition",
                ));
            }
            through = through.max(min_local + 1);
        }
        let deadline = tokio::time::Instant::now() + APPLY_WAIT;
        while self.lag_clock.applied_through(partition as u32) < through {
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "this node has not applied the instance's latest state yet; retry the read",
                ));
            }
            tokio::time::sleep(APPLY_POLL).await;
        }
        Ok(())
    }

    /// The stored result of a change, if the fold has decided it. A reused
    /// edit id whose content differs is refused, and nothing is written.
    async fn state_change_result(
        &self,
        key: &InstanceKey,
        change: &StateChange,
    ) -> Result<Option<ChangeResult>, Status> {
        match &change.actor {
            Actor::Run { run_id, .. } => {
                self.load_state(
                    key,
                    &InstanceStateSlot::Run(
                        run_id.clone(),
                        RunSlot::Change(change.change_id.clone()),
                    ),
                )
                .await
            }
            Actor::Api { edit_id, .. } => {
                let Some(stored) = self
                    .load_state::<StoredEdit>(key, &InstanceStateSlot::Edit(edit_id.clone()))
                    .await?
                else {
                    return Ok(None);
                };
                if Some(&stored.content_hash) != change.content_hash.as_ref() {
                    let refusal = engine_core::instance_state::Refusal::new(
                        Reason::EditIdReused,
                        format!("edit id {edit_id:?} was used for a different change"),
                    );
                    return Ok(Some(ChangeResult::refused(
                        change.op.key().unwrap_or_default(),
                        refusal,
                        stored.result.state_version,
                        stored.result.offset,
                    )));
                }
                Ok(Some(stored.result))
            }
        }
    }

    pub(crate) async fn change_instance_state_rpc(
        &self,
        request: Request<ChangeInstanceStateRequest>,
    ) -> Result<Response<ChangeInstanceStateResponse>, Status> {
        let caller = {
            let inner = request.get_ref();
            if inner.project_id.is_empty() {
                return Err(Status::invalid_argument("project_id is required"));
            }
            self.instance_state_caller(
                &request,
                &inner.project_id,
                &inner.run_id,
                &inner.metadata,
                inner.target.as_ref(),
            )
            .await?
        };
        let request = request.into_inner();
        let change = state_change(&request, &caller)?;
        if let Some(mut result) = self.state_change_result(&caller.key, &change).await? {
            // A repeat appends no change, so reads that rode on it would be
            // lost while the run counts them kept: keep them on their own.
            if let (Some(run_id), false) = (&caller.run_id, change.reads.is_empty()) {
                result.offset = self
                    .keep_reads(
                        &request.project_id,
                        &caller.inbox_run_id,
                        run_id,
                        change.reads.clone(),
                    )
                    .await?;
            }
            return Ok(Response::new(change_answer(result)));
        }
        // What the fold would refuse from the change alone is refused here,
        // before anything is written: a value too large for the journal
        // would otherwise fail as an append error instead of naming its
        // limit. Offset 0 tells the run its reads weren't kept.
        if let Err(refusal) = engine_core::instance_state::precheck(&change) {
            let meta: StateMeta = self
                .load_state(&caller.key, &InstanceStateSlot::Meta)
                .await?
                .unwrap_or_default();
            return Ok(Response::new(change_answer(ChangeResult::refused(
                change.op.key().unwrap_or_default(),
                refusal,
                meta.state_version,
                0,
            ))));
        }
        // The answer is read from this node's projection, so a node that
        // isn't applying the instance's partition could never give it.
        if !self.applies_partition_of(&caller.inbox_run_id) {
            return Err(Status::unavailable(
                "this node is not applying the instance's partition; retry the same step",
            ));
        }
        let mut record = state_change_record(
            &request.project_id,
            &caller.inbox_run_id,
            &change,
            now_unix_ns(),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        // Reads that fit a record of their own but not beside the change are
        // kept first, in their own record, so the change goes through rather
        // than failing at the append on every retry. The fold keeps a read's
        // first answer, so a retry keeping them again changes nothing.
        if record.decoded_size_bytes() > engine_core::types::MAX_JOURNAL_RECORD_BYTES {
            if let (Some(run_id), false) = (&caller.run_id, change.reads.is_empty()) {
                self.keep_reads(
                    &request.project_id,
                    &caller.inbox_run_id,
                    run_id,
                    change.reads.clone(),
                )
                .await?;
                let without_reads = StateChange {
                    reads: Vec::new(),
                    ..change.clone()
                };
                record = state_change_record(
                    &request.project_id,
                    &caller.inbox_run_id,
                    &without_reads,
                    now_unix_ns(),
                )
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            }
        }
        self.append_state_record(record, "ChangeInstanceState")
            .await?;
        let deadline = tokio::time::Instant::now() + APPLY_WAIT;
        loop {
            if let Some(result) = self.state_change_result(&caller.key, &change).await? {
                return Ok(Response::new(change_answer(result)));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "the change is recorded but not applied yet; retry the same step for its result",
                ));
            }
            tokio::time::sleep(APPLY_POLL).await;
        }
    }

    pub(crate) async fn read_instance_state_rpc(
        &self,
        request: Request<ReadInstanceStateRequest>,
    ) -> Result<Response<ReadInstanceStateResponse>, Status> {
        let caller = {
            let inner = request.get_ref();
            if inner.project_id.is_empty() {
                return Err(Status::invalid_argument("project_id is required"));
            }
            self.instance_state_caller(
                &request,
                &inner.project_id,
                &inner.run_id,
                &inner.metadata,
                inner.target.as_ref(),
            )
            .await?
        };
        let request = request.into_inner();
        // Wait first: a node that just took the partition may not have
        // applied the record holding a kept read yet, and would answer
        // afresh.
        self.wait_for_state_reads(&caller.inbox_run_id, request.min_offset)
            .await?;
        // A read the run kept answers as it did the first time, so a later
        // attempt decides the same (a kept read is the run's own).
        if let (Some(run_id), false) = (&caller.run_id, request.read_id.is_empty()) {
            let slot =
                InstanceStateSlot::Run(run_id.clone(), RunSlot::Read(request.read_id.clone()));
            let kept = TimerWorkStore::load_instance_state(
                self.instance_state_store()?.as_ref(),
                &caller.key,
                &slot,
            )
            .await
            .map_err(engine_err_to_status)?;
            if let Some(kept) = kept {
                let mut answer = ReadInstanceStateResponse::decode(kept.as_slice())
                    .map_err(|error| Status::internal(format!("kept read: {error}")))?;
                answer.kept = true;
                return Ok(Response::new(answer));
            }
        }
        let meta: StateMeta = self
            .load_state(&caller.key, &InstanceStateSlot::Meta)
            .await?
            .unwrap_or_default();
        // The calling run's starting version, or for the gateway the run
        // whose details it shows: this node applies the instance's partition,
        // which the gateway's own node may not.
        let starting_version_of = caller.run_id.clone().or_else(|| {
            (!request.starting_version_of.is_empty()).then(|| request.starting_version_of.clone())
        });
        let starting_version = match starting_version_of {
            Some(run_id) => self
                .load_state::<RunStateMeta>(
                    &caller.key,
                    &InstanceStateSlot::Run(run_id, RunSlot::Meta),
                )
                .await?
                .and_then(|run| run.starting_version),
            None => None,
        };
        // The run's ephemeral values stand in for durable ones of the same
        // key: within a run a key has one kind.
        let mut entries: BTreeMap<String, StoredValue> = BTreeMap::new();
        match request.selector {
            Some(engine_proto::read_instance_state_request::Selector::Key(key)) => {
                let ephemeral = match &caller.run_id {
                    Some(run_id) => {
                        self.load_state(
                            &caller.key,
                            &InstanceStateSlot::Run(
                                run_id.clone(),
                                RunSlot::Ephemeral(key.clone()),
                            ),
                        )
                        .await?
                    }
                    None => None,
                };
                let value = match ephemeral {
                    Some(value) => Some(value),
                    None => {
                        self.load_state(&caller.key, &InstanceStateSlot::Value(key.clone()))
                            .await?
                    }
                };
                if let Some(value) = value {
                    entries.insert(key, value);
                }
            }
            Some(engine_proto::read_instance_state_request::Selector::Prefix(prefix)) => {
                let durable = self
                    .scan_state(
                        &caller.key,
                        &InstanceStateScan::Values {
                            prefix: prefix.clone(),
                            after: None,
                        },
                        MAX_LISTED_ENTRIES + 1,
                    )
                    .await?;
                // Only state written before the key limit can hold more.
                if durable.len() > MAX_LISTED_ENTRIES {
                    return Err(Status::failed_precondition(format!(
                        "more than {MAX_LISTED_ENTRIES} keys match {prefix:?}, the most a listing returns; list a narrower prefix"
                    )));
                }
                let ephemeral = match &caller.run_id {
                    Some(run_id) => {
                        self.scan_state(
                            &caller.key,
                            &InstanceStateScan::RunEphemeral {
                                run_id: run_id.clone(),
                                prefix,
                            },
                            // Each ephemeral value takes one of the run's
                            // changes.
                            MAX_RUN_STATE_CHANGES as usize,
                        )
                        .await?
                    }
                    None => Vec::new(),
                };
                for (slot, data) in durable.into_iter().chain(ephemeral) {
                    let key = match slot {
                        InstanceStateSlot::Value(key) => key,
                        InstanceStateSlot::Run(_, RunSlot::Ephemeral(key)) => key,
                        _ => continue,
                    };
                    let value: StoredValue = serde_json::from_slice(&data).map_err(|error| {
                        Status::internal(format!("instance state value: {error}"))
                    })?;
                    entries.insert(key, value);
                }
            }
            // A read for a run's starting version alone names no values.
            None if caller.run_id.is_none() && !request.starting_version_of.is_empty() => {}
            None => return Err(Status::invalid_argument("a key or a prefix is required")),
        }
        let entries = entries
            .into_iter()
            .map(|(key, value)| state_entry(key, value, request.with_values))
            .collect();
        Ok(Response::new(ReadInstanceStateResponse {
            entries,
            state_version: meta.state_version,
            starting_version,
            kept: false,
        }))
    }

    pub(crate) async fn keep_instance_state_reads_rpc(
        &self,
        request: Request<KeepInstanceStateReadsRequest>,
    ) -> Result<Response<KeepInstanceStateReadsResponse>, Status> {
        let caller = {
            let inner = request.get_ref();
            if inner.project_id.is_empty() || inner.run_id.is_empty() {
                return Err(Status::invalid_argument(
                    "project_id and run_id are required",
                ));
            }
            self.instance_state_caller(
                &request,
                &inner.project_id,
                &inner.run_id,
                &inner.metadata,
                None,
            )
            .await?
        };
        let request = request.into_inner();
        if request.reads.is_empty() {
            return Ok(Response::new(KeepInstanceStateReadsResponse { offset: 0 }));
        }
        let reads = kept_reads(request.reads)?;
        let offset = self
            .keep_reads(
                &request.project_id,
                &caller.inbox_run_id,
                &request.run_id,
                reads,
            )
            .await?;
        Ok(Response::new(KeepInstanceStateReadsResponse { offset }))
    }

    /// Append a run's reads to keep. The fold keeps a read id's first
    /// result, so sending one again changes nothing.
    async fn keep_reads(
        &self,
        project_id: &str,
        inbox_run_id: &str,
        run_id: &str,
        reads: Vec<KeptRead>,
    ) -> Result<u64, Status> {
        let record = state_reads_record(
            project_id,
            inbox_run_id,
            &StateReads {
                run_id: run_id.to_string(),
                reads,
            },
            now_unix_ns(),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        self.append_state_record(record, "KeepInstanceStateReads")
            .await
    }

    pub(crate) async fn instance_state_history_rpc(
        &self,
        request: Request<InstanceStateHistoryRequest>,
    ) -> Result<Response<InstanceStateHistoryResponse>, Status> {
        let caller = {
            let inner = request.get_ref();
            if inner.project_id.is_empty() {
                return Err(Status::invalid_argument("project_id is required"));
            }
            self.instance_state_caller(
                &request,
                &inner.project_id,
                &inner.run_id,
                &inner.metadata,
                inner.target.as_ref(),
            )
            .await?
        };
        let request = request.into_inner();
        self.wait_for_state_reads(&caller.inbox_run_id, 0).await?;
        let limit = match request.limit as usize {
            0 => DEFAULT_HISTORY_LIMIT,
            limit => limit.min(MAX_HISTORY_LIMIT),
        };
        let meta: StateMeta = self
            .load_state(&caller.key, &InstanceStateSlot::Meta)
            .await?
            .unwrap_or_default();
        // Filtering by run reads further back, as the run's own entries
        // may be anywhere in the log.
        let scan_limit = if request.by_run_id.is_empty() {
            limit
        } else {
            MAX_HISTORY_SCAN
        };
        let by_run = |entry: &LogEntry| {
            request.by_run_id.is_empty() || entry.actor.run_id() == Some(request.by_run_id.as_str())
        };
        let versions: Vec<u64> = if !request.key.is_empty() {
            self.scan_state(
                &caller.key,
                &InstanceStateScan::KeyLog {
                    key: request.key.clone(),
                    before: request.before,
                },
                scan_limit,
            )
            .await?
            .into_iter()
            .filter_map(|(slot, _)| match slot {
                InstanceStateSlot::KeyLog(_, version) => Some(version),
                _ => None,
            })
            .collect()
        } else {
            Vec::new()
        };
        let mut entries: Vec<LogEntry> = Vec::new();
        if !request.key.is_empty() {
            for version in versions {
                if let Some(entry) = self
                    .load_state::<LogEntry>(&caller.key, &InstanceStateSlot::Log(version))
                    .await?
                {
                    if by_run(&entry) {
                        entries.push(entry);
                        if entries.len() >= limit {
                            break;
                        }
                    }
                }
            }
        } else {
            // History by run reads the log newest first and keeps the run's
            // own entries: there is no index by run.
            for (_, data) in self
                .scan_state(
                    &caller.key,
                    &InstanceStateScan::Log {
                        before: request.before,
                    },
                    scan_limit,
                )
                .await?
            {
                let entry: LogEntry = serde_json::from_slice(&data)
                    .map_err(|error| Status::internal(format!("instance state log: {error}")))?;
                if by_run(&entry) {
                    entries.push(entry);
                    if entries.len() >= limit {
                        break;
                    }
                }
            }
        }
        Ok(Response::new(InstanceStateHistoryResponse {
            versions: entries.into_iter().map(state_version).collect(),
            state_version: meta.state_version,
        }))
    }
}

/// The reads a request carries, refused when they couldn't fit one journal
/// record. They are measured as the journal keeps them, each answer as
/// base64, so a batch that passes is never refused by the append instead.
fn kept_reads(reads: Vec<engine_proto::InstanceStateKeptRead>) -> Result<Vec<KeptRead>, Status> {
    let reads: Vec<KeptRead> = reads
        .into_iter()
        .map(|read| KeptRead {
            read_id: read.read_id,
            result: read.result,
        })
        .collect();
    let size = engine_core::instance_state::kept_reads_journalled_bytes(&reads);
    if size > MAX_KEPT_READS_JOURNALLED_BYTES {
        let advice = if reads.len() > 1 {
            "send them in smaller batches"
        } else {
            "a single read this large can't be kept"
        };
        return Err(Status::invalid_argument(format!(
            "kept_reads_limit: the kept reads are {size} bytes as journalled, past the {MAX_KEPT_READS_JOURNALLED_BYTES}-byte limit; {advice}"
        )));
    }
    Ok(reads)
}

/// The change a request asks for, named so a retry of the same step (or the
/// same edit id) takes the same journal slot.
fn state_change(
    request: &ChangeInstanceStateRequest,
    caller: &Caller,
) -> Result<StateChange, Status> {
    use engine_proto::InstanceStateOp as Op;
    let key = request.key.clone();
    let op = match Op::try_from(request.op).unwrap_or(Op::Unspecified) {
        Op::Set => {
            let value = serde_json::from_slice(&request.value).map_err(|error| {
                Status::invalid_argument(format!("the value of {key:?} is not JSON: {error}"))
            })?;
            StateOp::Set {
                key,
                value,
                ephemeral: request.ephemeral,
            }
        }
        Op::Delete => StateOp::Delete { key },
        Op::Edit => StateOp::Edit {
            key,
            old_text: request.old_text.clone(),
            new_text: request.new_text.clone(),
        },
        Op::Append => StateOp::Append {
            key,
            text: request.text.clone(),
        },
        Op::ClearEphemeral => StateOp::ClearEphemeral,
        Op::Unspecified => return Err(Status::invalid_argument("op is required")),
    };
    let expect = match (request.expect_new, request.expect_version) {
        (true, Some(_)) => {
            return Err(Status::invalid_argument(
                "expect_new and expect_version are exclusive",
            ))
        }
        (true, None) => Expect::New,
        (false, Some(version)) => Expect::Version(version),
        (false, None) => Expect::Any,
    };
    let cause = (!request.cause.is_empty()).then(|| request.cause.clone());
    let reads = kept_reads(request.reads.clone())?;
    match &caller.run_id {
        Some(run_id) => {
            if request.step_key.is_empty() {
                return Err(Status::invalid_argument("step_key is required"));
            }
            if request.api_actor.is_some() {
                return Err(Status::invalid_argument("a run's change has no API actor"));
            }
            Ok(StateChange {
                change_id: run_change_id(run_id, &request.step_key),
                op,
                expect,
                actor: Actor::Run {
                    run_id: run_id.clone(),
                    step_key: request.step_key.clone(),
                    tool_step: (!request.tool_step.is_empty()).then(|| request.tool_step.clone()),
                    // An origin the SDK didn't set counts as the model's.
                    model_proposed: request.model_proposed.unwrap_or(true),
                },
                // A run's cause is the items it took, kept at its start.
                cause: None,
                generation: caller.generation,
                content_hash: None,
                reads,
            })
        }
        None => {
            let actor = request
                .api_actor
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("api_actor is required"))?;
            if actor.edit_id.is_empty() || actor.caller.is_empty() {
                return Err(Status::invalid_argument(
                    "api_actor needs a caller and an edit_id",
                ));
            }
            if !reads.is_empty() {
                return Err(Status::invalid_argument("an API edit keeps no reads"));
            }
            Ok(StateChange {
                change_id: api_change_id(&caller.key, &actor.edit_id),
                content_hash: Some(api_content_hash(&op, &expect, cause.as_deref())),
                op,
                expect,
                actor: Actor::Api {
                    caller: actor.caller.clone(),
                    edit_id: actor.edit_id.clone(),
                },
                cause,
                generation: caller.generation,
                reads,
            })
        }
    }
}

fn change_answer(result: ChangeResult) -> ChangeInstanceStateResponse {
    use engine_proto::InstanceStateChangeOutcome as Outcome;
    let outcome = match result.outcome {
        ChangeOutcome::Applied => Outcome::Applied,
        ChangeOutcome::Unchanged => Outcome::Unchanged,
        ChangeOutcome::Conflict => Outcome::Conflict,
        ChangeOutcome::Refused => Outcome::Refused,
    };
    ChangeInstanceStateResponse {
        outcome: outcome as i32,
        reason: result
            .reason
            .map(|reason| reason.as_str().to_string())
            .unwrap_or_default(),
        message: result.message,
        key: result.key,
        value_version: result.value_version,
        state_version: result.state_version,
        current_version: result.current_version,
        limit: result
            .reason
            .and_then(Reason::limit)
            .unwrap_or_default()
            .to_string(),
        ephemeral: result.ephemeral,
        offset: result.offset,
    }
}

fn state_entry(key: String, value: StoredValue, with_values: bool) -> InstanceStateEntry {
    InstanceStateEntry {
        key,
        value: if with_values {
            serde_json::to_vec(&value.value).unwrap_or_default()
        } else {
            Vec::new()
        },
        ephemeral: value.value_version.is_none(),
        version: value.value_version,
        label: value.label.as_str().to_string(),
        size: value.size,
        named_key: value.named_key.unwrap_or_default(),
        model_proposed: value.model_proposed,
    }
}

fn state_version(entry: LogEntry) -> InstanceStateVersion {
    let edit_id = entry.edit_id().unwrap_or_default().to_string();
    let (run_id, step) = match &entry.actor {
        Actor::Run {
            run_id,
            step_key,
            tool_step,
            ..
        } => (
            run_id.clone(),
            tool_step.clone().unwrap_or_else(|| step_key.clone()),
        ),
        Actor::Api { .. } => (String::new(), String::new()),
    };
    InstanceStateVersion {
        number: entry.version,
        keys: entry.keys,
        actor: entry.actor.display(),
        cause: entry.cause.unwrap_or_default(),
        created_at_ns: entry.at_ns,
        edit_id,
        model_proposed: entry.model_proposed,
        run_id,
        step,
    }
}
