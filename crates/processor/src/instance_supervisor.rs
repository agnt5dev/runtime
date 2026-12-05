//! The instance supervisor: the only thing that starts an always-on agent
//! instance's runs.
//!
//! It runs on the partition leader once replay has caught up, like the
//! terminal supervisor and the dispatch drainer. It reads the partition's
//! instance obligations, each one an instance that is idle, not stopped, and
//! has items waiting, and appends the instance's next `run.queued`.
//!
//! The start's run id is derived from the instance and its next sequence
//! number, so two attempts at the same decision (a retry after failover, a
//! wake and a sweep racing) append the same record and the journal keeps the
//! first. Whether the start takes effect is decided again when the record is
//! applied, against the instance as it is then: a start the instance can no
//! longer take is a no-op that uses up its sequence, and the next decision
//! gets a fresh id.
//!
//! A run waiting for a signal isn't the active run, so another thread's run
//! can start while it waits. With no run active, a waiting run whose signal
//! has arrived is resumed before anything starts, and a start never
//! takes the thread of a run that waits.
//!
//! It also resumes an instance's paused run once its answer has arrived, and
//! holds the active run of a stopped instance: a `run.paused` fenced by the
//! running attempt's lease, so that attempt can write nothing more. The hold
//! doubles as the run's resume request, so the lift continues the run as a new
//! attempt on the same deployment.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use engine_core::error::{EngineError, EngineResult};
use engine_core::instance::{
    thread_hash, InstanceKey, InstanceRecord, StoredInboxItem, StoredResumeRequest, WaitingRun,
    INSTANCE_DECISION_HOLD, INSTANCE_DECISION_RESUME, INSTANCE_DECISION_START,
    META_INSTANCE_DECISION, META_INSTANCE_DEPLOYMENT_PINNED, META_INSTANCE_INBOX_RUN_ID,
    META_INSTANCE_ITEM_IDS, META_INSTANCE_REJECTED_DECISIONS, META_INSTANCE_RESUME_REQUEST_OFFSET,
    META_INSTANCE_SEQUENCE, META_INSTANCE_THREAD_ID,
};
use engine_core::instance_placement::{inbox_run_id, instance_run_id, InstanceIdentity};
use engine_core::journal_contract::META_INBOX_SOURCE_ID;
use engine_core::lease_fence::{
    strip_reserved_fence_metadata, LeaseExpiryReason, LeaseFence, LeaseFenceKind,
    RUN_META_LEASE_SESSION_HASH,
};
use engine_core::storage_contract::InstanceSupervisorStore;
use engine_core::tool_policy::{PolicyMode, META_TOOL_POLICY};
use engine_core::traits::Segment;
use engine_core::types::{Offset, Record};
use engine_proto::Run;
use tokio::sync::{watch, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::instance_deployments::{
    CurrentTarget, InstanceDeploymentSource, PrepareResumeError, ServingDeployment,
};
use crate::projections::instances::needs_decision;

const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_BATCH_SIZE: usize = 100;
const ENGINE_PARTITIONS_ENV: &str = "AGNT5_ENGINE_PARTITIONS";

/// Item metadata that describes the item, not the run that takes it.
const ITEM_ONLY_METADATA: &[&str] = &[
    META_INBOX_SOURCE_ID,
    "inbox_channel",
    "gateway_received_at_ns",
];

#[derive(Debug, Clone, Copy)]
pub struct InstanceSupervisorConfig {
    /// The backstop sweep. The wake signal from the processor is what starts
    /// runs promptly; the sweep repairs a missed wake and a new leader.
    pub sweep_interval: Duration,
    pub batch_size: usize,
    /// `AGNT5_TOOL_POLICY_MODE`, read once here. A run started while it is
    /// on carries the stamp for its whole life; turning it off changes only
    /// runs started after.
    pub tool_policy: PolicyMode,
}

impl Default for InstanceSupervisorConfig {
    fn default() -> Self {
        // The gateway refuses to start with an unknown value, so the
        // fallback here only covers a processor running without it.
        let tool_policy = PolicyMode::from_env().unwrap_or_else(|error| {
            error!(error = %error, "tool policy mode unreadable; new runs start with it off");
            PolicyMode::Off
        });
        Self {
            sweep_interval: DEFAULT_SWEEP_INTERVAL,
            batch_size: DEFAULT_BATCH_SIZE,
            tool_policy,
        }
    }
}

/// The supervisor's choice for one instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartDecision {
    pub sequence: u64,
    pub conversation_id: String,
    /// The items the run takes, oldest first.
    pub item_ids: Vec<String>,
}

/// Decide which run an instance starts next, from its record and its waiting
/// items (in the record's order): the oldest ready item and every later one
/// in the same conversation. An item whose thread has a waiting run isn't
/// ready: it waits behind that run's signal.
pub fn decide(record: &InstanceRecord, waiting: &[StoredInboxItem]) -> Option<StartDecision> {
    if !needs_decision(record) || record.active_run_id.is_some() {
        return None;
    }
    let first = waiting.iter().find(|stored| {
        record.waiting_runs.is_empty()
            || record
                .waiting_in_thread(&thread_hash(&stored.item.conversation_id))
                .is_none()
    })?;
    let conversation_id = first.item.conversation_id.clone();
    let item_ids = waiting
        .iter()
        .filter(|stored| stored.item.conversation_id == conversation_id)
        .map(|stored| stored.item.item_id.clone())
        .collect();
    Some(StartDecision {
        sequence: record.next_run_sequence,
        conversation_id,
        item_ids,
    })
}

/// The `run.queued` that carries a start decision. Everything in its payload
/// comes from the store, so a repeated decision builds the same bytes and the
/// journal absorbs it.
pub fn start_record(
    key: &InstanceKey,
    record: &InstanceRecord,
    decision: &StartDecision,
    waiting: &[StoredInboxItem],
    partition_id: u32,
    partition_count: usize,
) -> EngineResult<Record> {
    let identity = InstanceIdentity::new(
        key.project_id.as_str(),
        key.environment_id.as_str(),
        key.agent_name.as_str(),
        key.inbox_key.as_str(),
        record.generation,
    )?;
    let run_id = instance_run_id(&identity, decision.sequence, partition_id, partition_count)?;
    let inbox = inbox_run_id(&identity, partition_id, partition_count)?;
    let taken: Vec<&StoredInboxItem> = decision
        .item_ids
        .iter()
        .map(|id| {
            waiting
                .iter()
                .find(|stored| &stored.item.item_id == id)
                .ok_or_else(|| EngineError::Internal(format!("decision names unknown item {id}")))
        })
        .collect::<EngineResult<_>>()?;
    let first = taken
        .first()
        .ok_or_else(|| EngineError::Internal("a start needs at least one item".into()))?;

    let input = serde_json::json!({
        "conversation_id": decision.conversation_id,
        "inbox_items": taken
            .iter()
            .map(|stored| serde_json::json!({
                "item_id": stored.item.item_id,
                "conversation_id": stored.item.conversation_id,
                "channel": stored.item.channel,
                "content": stored.content,
            }))
            .collect::<Vec<_>>(),
    });
    let data = serde_json::to_vec(&input)
        .map_err(|error| EngineError::Internal(format!("encode instance run input: {error}")))?;

    // The first item's metadata is the template: the dispatch route, the
    // deployment pin and the caller context a run queued by the gateway would
    // have carried.
    let mut metadata: HashMap<String, String> = first
        .run_metadata
        .iter()
        .filter(|(key, _)| !ITEM_ONLY_METADATA.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    // A queued run without its deployment pin can't be routed, and the
    // processor refuses to project one; refuse it here, where it is only
    // skipped, instead of in the projection, where it would stall the
    // partition.
    if metadata
        .get("deployment_id")
        .is_none_or(|deployment| deployment.is_empty())
    {
        return Err(EngineError::InvalidArgument(format!(
            "item {} carries no deployment to start the run on",
            first.item.item_id
        )));
    }
    metadata.insert("project_id".to_string(), key.project_id.clone());
    // The instance's key names its agent, whatever the item carried.
    metadata.insert("component_name".to_string(), key.agent_name.clone());
    metadata
        .entry("component_type".to_string())
        .or_insert_with(|| "agent".to_string());
    metadata.insert("root_run_id".to_string(), run_id.clone());
    metadata.insert("user_id".to_string(), key.inbox_key.clone());
    metadata.insert(META_INSTANCE_INBOX_RUN_ID.to_string(), inbox);
    metadata.insert(
        META_INSTANCE_DECISION.to_string(),
        INSTANCE_DECISION_START.to_string(),
    );
    metadata.insert(
        META_INSTANCE_SEQUENCE.to_string(),
        decision.sequence.to_string(),
    );
    metadata.insert(
        META_INSTANCE_ITEM_IDS.to_string(),
        decision.item_ids.join(","),
    );
    // The thread the run serves, so its pause can release the instance and a
    // later start in the same thread can be refused while it waits.
    metadata.insert(
        META_INSTANCE_THREAD_ID.to_string(),
        decision.conversation_id.clone(),
    );

    Ok(Record {
        offset: Offset::ZERO,
        project_id: key.project_id.clone(),
        run_id: run_id.clone(),
        event_type: "run.queued".to_string(),
        data: data.into(),
        timestamp_ns: 0,
        step_key: None,
        correlation_id: Some(run_id.chars().take(8).collect()),
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// Stamp a run start with the tool policy's mode, so every retry, resume and
/// failover of the run is decided the same way, whatever the mode is later.
/// With the mode off the start is exactly today's.
pub fn stamp_tool_policy(start: &mut Record, mode: PolicyMode) {
    if mode != PolicyMode::Off {
        start
            .metadata
            .insert(META_TOOL_POLICY.to_string(), mode.as_str().to_string());
    }
}

/// The leader's `run.resumed` for a pending resume request: the record the
/// path that got the answer would have written, marked as the leader's
/// decision. Its idempotency slot is the request plus the rejected count, so a
/// repeated decision collides and one retried after a rejection doesn't.
pub fn resume_record(
    key: &InstanceKey,
    record: &InstanceRecord,
    request: &StoredResumeRequest,
    partition_id: u32,
    partition_count: usize,
) -> EngineResult<Record> {
    let identity = InstanceIdentity::new(
        key.project_id.as_str(),
        key.environment_id.as_str(),
        key.agent_name.as_str(),
        key.inbox_key.as_str(),
        record.generation,
    )?;
    let mut metadata: HashMap<String, String> = request
        .metadata
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    metadata.insert(
        META_INSTANCE_INBOX_RUN_ID.to_string(),
        inbox_run_id(&identity, partition_id, partition_count)?,
    );
    metadata.insert(
        META_INSTANCE_DECISION.to_string(),
        INSTANCE_DECISION_RESUME.to_string(),
    );
    metadata.insert(
        META_INSTANCE_RESUME_REQUEST_OFFSET.to_string(),
        request.request_offset.to_string(),
    );
    metadata.insert(
        META_INSTANCE_REJECTED_DECISIONS.to_string(),
        record.rejected_decisions.to_string(),
    );
    Ok(Record {
        offset: Offset::ZERO,
        project_id: key.project_id.clone(),
        run_id: request.run_id.clone(),
        event_type: "run.resumed".to_string(),
        data: request
            .data()
            .map_err(|error| EngineError::Internal(error.to_string()))?
            .into(),
        timestamp_ns: 0,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// What one pass over the partition's obligations did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SupervisorPass {
    pub obligations: usize,
    pub appended: usize,
    pub deduplicated: usize,
    pub skipped: usize,
    /// Starts held back: the environment's current deployment couldn't be
    /// looked up.
    pub deployment_unresolved: usize,
    /// Starts held back: the environment's current deployment doesn't serve
    /// the agent's instances.
    pub agent_not_served: usize,
    /// Resumes held back: the control plane refused to restore the
    /// deployment the run waited on.
    pub resume_refused: usize,
    /// Starts on a deployment their call chose, held back because the
    /// control plane couldn't pin it in time.
    pub start_pin_unavailable: usize,
    /// Starts on a deployment their call chose that the control plane
    /// refused to pin; each started unpinned.
    pub start_pin_refused: usize,
}

/// A decision appended (or already held): its kind, whether the journal
/// appended it, and whether its chosen deployment refused a pin.
struct Decided {
    kind: &'static str,
    appended: bool,
    pin_refused: bool,
}

impl Decided {
    fn resume(appended: bool) -> Self {
        Self {
            kind: "resume",
            appended,
            pin_refused: false,
        }
    }
}

/// The waiting runs with an answer, to resume in the order their answers
/// arrived. A run waiting on approvals has its answer only once every request
/// is answered. None is resumed while another run is active or the instance
/// is stopped.
pub fn waiting_runs_to_resume(record: &InstanceRecord) -> Vec<&WaitingRun> {
    if record.stopped || record.active_run_id.is_some() {
        return Vec::new();
    }
    let mut ready: Vec<&WaitingRun> = record
        .waiting_runs
        .iter()
        .filter(|waiting| waiting.resume_ready())
        .collect();
    ready.sort_by_key(|waiting| waiting.resume_request_offset);
    ready
}

/// How often a partition's leader counts its waiting runs for the gauge.
const WAITING_COUNT_INTERVAL: Duration = Duration::from_secs(15);

/// Read every instance obligation on the partition and append each due
/// instance's next start, asking the installed deployment source, if any,
/// which deployment each start uses.
pub async fn poll_once<M: InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    partition_count: usize,
    store: &M,
    segment: &dyn Segment,
    config: InstanceSupervisorConfig,
) -> EngineResult<SupervisorPass> {
    poll_once_with_deployments(
        partition_id,
        partition_count,
        store,
        segment,
        config,
        crate::instance_deployments::installed_source().map(|source| source.as_ref()),
    )
    .await
}

/// [`poll_once`] with the deployment source given: `None` keeps every run on
/// the deployment its events carry.
pub async fn poll_once_with_deployments<M: InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    partition_count: usize,
    store: &M,
    segment: &dyn Segment,
    config: InstanceSupervisorConfig,
    deployments: Option<&dyn InstanceDeploymentSource>,
) -> EngineResult<SupervisorPass> {
    // Decisions run one after another, so each agent's current deployment is
    // asked about once per pass, however many of its instances are due.
    let pass_deployments = deployments.map(crate::instance_deployments::PassDeploymentSource::new);
    let deployments = pass_deployments
        .as_ref()
        .map(|source| source as &dyn InstanceDeploymentSource);
    let mut pass = SupervisorPass::default();
    let limit = config.batch_size.max(1);
    let mut cursor: Option<InstanceKey> = None;
    loop {
        let page = store
            .scan_instance_obligations(partition_id, limit, cursor.as_ref())
            .await?;
        let full = page.len() == limit;
        for (key, obligation) in &page {
            pass.obligations += 1;
            match decide_and_append(
                partition_id,
                partition_count,
                store,
                segment,
                deployments,
                key,
                config.tool_policy,
            )
            .await
            {
                Ok(Some(Decided {
                    kind,
                    appended,
                    pin_refused,
                })) => {
                    if pin_refused {
                        pass.start_pin_refused += 1;
                    }
                    if appended {
                        pass.appended += 1;
                    } else {
                        pass.deduplicated += 1;
                    }
                    let delay_ms = appended
                        .then(|| obligation_delay_ms(obligation, now_unix_ms()))
                        .flatten();
                    crate::metrics::record_instance_decision(
                        partition_id,
                        kind,
                        if appended { "appended" } else { "deduplicated" },
                        delay_ms,
                    );
                }
                Ok(None) => pass.skipped += 1,
                Err(Held::AgentNotServed(reason)) => {
                    pass.skipped += 1;
                    pass.agent_not_served += 1;
                    crate::metrics::record_instance_start_agent_not_served(partition_id);
                    warn!(
                        partition_id,
                        project_id = %key.project_id,
                        agent = %key.agent_name,
                        reason = %reason,
                        "instance start waits for a deployment that serves the agent"
                    );
                }
                Err(Held::DeploymentUnresolved(error)) => {
                    pass.skipped += 1;
                    pass.deployment_unresolved += 1;
                    crate::metrics::record_instance_start_deployment_unresolved(partition_id);
                    warn!(
                        partition_id,
                        project_id = %key.project_id,
                        agent = %key.agent_name,
                        error = %error,
                        "instance start waits for its current deployment"
                    );
                }
                Err(Held::PinUnavailable(reason)) => {
                    pass.skipped += 1;
                    pass.start_pin_unavailable += 1;
                    crate::metrics::record_instance_start_pin_unavailable(partition_id);
                    warn!(
                        partition_id,
                        project_id = %key.project_id,
                        agent = %key.agent_name,
                        reason = %reason,
                        "instance start waits: its chosen deployment can't be pinned yet"
                    );
                }
                Err(Held::ResumeRefused(reason)) => {
                    pass.skipped += 1;
                    pass.resume_refused += 1;
                    crate::metrics::record_instance_resume_deployment_refused(partition_id);
                    warn!(
                        partition_id,
                        project_id = %key.project_id,
                        agent = %key.agent_name,
                        reason = %reason,
                        "instance resume waits: its deployment can't be restored"
                    );
                }
                Err(Held::Failed(error)) => {
                    pass.skipped += 1;
                    crate::metrics::record_instance_decision(
                        partition_id,
                        "unknown",
                        "error",
                        None,
                    );
                    warn!(
                        partition_id,
                        project_id = %key.project_id,
                        agent = %key.agent_name,
                        error = %error,
                        "instance decision not appended"
                    );
                }
            }
        }
        cursor = page.last().map(|(key, _)| key.clone());
        if !full {
            crate::metrics::record_instance_obligations(partition_id, pass.obligations);
            crate::metrics::record_instance_guard_refusals(
                engine_core::journal_contract::take_instance_guard_refusals(),
            );
            return Ok(pass);
        }
    }
}

/// How long an obligation has stood: from the record that made the instance
/// need a decision, which the hook keeps in the obligation's data.
fn obligation_delay_ms(obligation: &[u8], now_ms: i64) -> Option<i64> {
    let since_ns = serde_json::from_slice::<serde_json::Value>(obligation)
        .ok()?
        .get("timestamp_ns")?
        .as_i64()
        .filter(|since| *since > 0)?;
    Some(now_ms.saturating_sub(since_ns / 1_000_000))
}

fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

/// Why the leader took no decision for an instance this pass.
enum Held {
    /// The environment's current deployment doesn't serve the agent.
    AgentNotServed(String),
    /// The current deployment couldn't be looked up.
    DeploymentUnresolved(EngineError),
    /// The deployment a paused run waited on was stopped or deleted by a
    /// person, so it isn't restored and the run stays paused.
    ResumeRefused(String),
    /// The deployment a start's call chose couldn't be pinned in time, so
    /// the start waits rather than risk the drain retiring it.
    PinUnavailable(String),
    Failed(EngineError),
}

impl From<EngineError> for Held {
    fn from(error: EngineError) -> Self {
        Self::Failed(error)
    }
}

/// The decision taken (start, resume or hold) and whether the journal
/// appended it (`false` when it already held it), or `None` when there was
/// nothing to do yet.
async fn decide_and_append<M: InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    partition_count: usize,
    store: &M,
    segment: &dyn Segment,
    deployments: Option<&dyn InstanceDeploymentSource>,
    key: &InstanceKey,
    tool_policy: PolicyMode,
) -> Result<Option<Decided>, Held> {
    let Some(data) = store.load_instance(key).await? else {
        return Ok(None);
    };
    let record = InstanceRecord::decode(&data)
        .map_err(|error| EngineError::Internal(format!("decode instance record: {error}")))?;
    if !needs_decision(&record) {
        return Ok(None);
    }
    if record.stopped {
        return Ok(hold_active_run(partition_id, store, segment, key, &record)
            .await?
            .map(|appended| Decided {
                kind: "hold",
                appended,
                pin_refused: false,
            }));
    }
    // A paused active run with an answer waiting is resumed; nothing else can
    // happen while it holds the turn.
    if let Some(pending) = record.resume_requested.as_ref() {
        let stored = store.load_resume_request(key).await?;
        let appended = append_resume(
            partition_id,
            partition_count,
            segment,
            key,
            &record,
            &pending.run_id,
            stored,
            deployments,
        )
        .await?;
        return Ok(Some(Decided::resume(appended)));
    }
    // With no run active, a waiting run whose answer has arrived goes before
    // any start. A resume that can't be made this pass is passed over, for the
    // next waiting run and then for a start, so one stuck run can't hold up
    // the instance's other threads; the sweep tries it again.
    for waiting in waiting_runs_to_resume(&record) {
        let attempt = async {
            let stored = store
                .load_waiting_resume_request(key, &waiting.run_id)
                .await?;
            append_resume(
                partition_id,
                partition_count,
                segment,
                key,
                &record,
                &waiting.run_id,
                stored,
                deployments,
            )
            .await
        };
        match attempt.await {
            Ok(appended) => return Ok(Some(Decided::resume(appended))),
            Err(held) => {
                let error = match held {
                    Held::ResumeRefused(reason) => {
                        crate::metrics::record_instance_resume_deployment_refused(partition_id);
                        format!("its deployment can't be restored: {reason}")
                    }
                    Held::AgentNotServed(reason) | Held::PinUnavailable(reason) => reason,
                    Held::DeploymentUnresolved(error) | Held::Failed(error) => error.to_string(),
                };
                crate::metrics::record_instance_decision(partition_id, "resume", "skipped", None);
                warn!(
                    partition_id,
                    project_id = %key.project_id,
                    agent = %key.agent_name,
                    run_id = %waiting.run_id,
                    error = %error,
                    "waiting run not resumed this pass"
                );
            }
        }
    }
    let mut waiting = Vec::with_capacity(record.waiting_item_ids.len());
    for item_id in &record.waiting_item_ids {
        let Some(stored) = store.load_inbox_item(key, item_id).await? else {
            return Err(EngineError::Internal(format!(
                "waiting item {item_id} has no stored content"
            ))
            .into());
        };
        waiting.push(
            serde_json::from_slice::<StoredInboxItem>(&stored).map_err(|error| {
                EngineError::Internal(format!("decode waiting item {item_id}: {error}"))
            })?,
        );
    }
    let Some(mut decision) = decide(&record, &waiting) else {
        return Ok(None);
    };
    let current = match deployments {
        Some(source) => {
            decision = one_deployment_batch(decision, &waiting);
            start_deployment(source, key, &decision, &waiting).await?
        }
        None => None,
    };
    let (decision, mut start) = fitting_start(
        key,
        &record,
        decision,
        &waiting,
        partition_id,
        partition_count,
    )?;
    let pin_refused = match (deployments, current.as_ref()) {
        (_, Some(serving)) => {
            start_on(&mut start, serving);
            false
        }
        (Some(source), None) => pin_chosen_deployment(partition_id, source, key, &start).await?,
        (None, None) => false,
    };
    start.timestamp_ns = now_unix_ms().saturating_mul(1_000_000);
    stamp_tool_policy(&mut start, tool_policy);
    debug!(
        partition_id,
        run_id = %start.run_id,
        sequence = decision.sequence,
        items = decision.item_ids.len(),
        "instance start"
    );
    let outcome = segment.append_batch_with_outcome(&[start]).await?;
    Ok(Some(Decided {
        kind: "start",
        appended: outcome.appended.first() == Some(&true),
        pin_refused,
    }))
}

/// Append the leader's resume of `run_id` from its stored request; whether the
/// journal appended it (`false` when it already held it). A refused restore
/// of the run's deployment is [`Held::ResumeRefused`].
#[allow(clippy::too_many_arguments)]
async fn append_resume(
    partition_id: u32,
    partition_count: usize,
    segment: &dyn Segment,
    key: &InstanceKey,
    record: &InstanceRecord,
    run_id: &str,
    stored: Option<Vec<u8>>,
    deployments: Option<&dyn InstanceDeploymentSource>,
) -> Result<bool, Held> {
    let Some(stored) = stored else {
        return Err(EngineError::Internal(format!(
            "resume request for {run_id} has no stored record"
        ))
        .into());
    };
    let request: StoredResumeRequest = serde_json::from_slice(&stored)
        .map_err(|error| EngineError::Internal(format!("decode resume request: {error}")))?;
    // Restore the deployment the run waited on first, so the resume finds
    // its workers even after a newer deployment replaced it.
    if let Some(source) = deployments {
        prepare_resume_deployment(source, key, &request).await?;
    }
    let mut resume = resume_record(key, record, &request, partition_id, partition_count)?;
    resume.timestamp_ns = now_unix_ms().saturating_mul(1_000_000);
    debug!(partition_id, run_id = %resume.run_id, "instance resume");
    let outcome = segment.append_batch_with_outcome(&[resume]).await?;
    Ok(outcome.appended.first() == Some(&true))
}

/// The deployment a start uses in place of the one its events were accepted
/// on: the environment's current deployment, unless the start's first event
/// named its deployment, as a dev session's do (`None` then). Never falls
/// back to the accepted deployment, which may be retired: a run on it would
/// be cancelled, and its events with it.
async fn start_deployment(
    source: &dyn InstanceDeploymentSource,
    key: &InstanceKey,
    decision: &StartDecision,
    waiting: &[StoredInboxItem],
) -> Result<Option<ServingDeployment>, Held> {
    let named = decision
        .item_ids
        .first()
        .and_then(|first| waiting.iter().find(|stored| &stored.item.item_id == first))
        .is_some_and(|first| named_deployment(first).is_some());
    if named {
        return Ok(None);
    }
    match source
        .current_target(&key.project_id, &key.environment_id, &key.agent_name)
        .await
    {
        Ok(CurrentTarget::Serves(serving)) => Ok(Some(serving)),
        Ok(CurrentTarget::NotServed { reason }) => Err(Held::AgentNotServed(reason)),
        Err(error) => Err(Held::DeploymentUnresolved(error)),
    }
}

/// The deployment an item's call named, if it named one.
fn named_deployment(item: &StoredInboxItem) -> Option<&str> {
    engine_core::instance::is_instance_deployment_pinned(
        item.run_metadata
            .get(META_INSTANCE_DEPLOYMENT_PINNED)
            .map(String::as_str),
    )
    .then(|| {
        item.run_metadata
            .get("deployment_id")
            .map_or("", String::as_str)
    })
}

/// A start runs on one deployment, so its batch ends before the first item
/// that would run elsewhere: an item that named a different deployment from
/// the first, or that named one when the first didn't, or the reverse. The
/// rest wait for the next run.
fn one_deployment_batch(mut decision: StartDecision, waiting: &[StoredInboxItem]) -> StartDecision {
    let deployment_of = |id: &String| {
        waiting
            .iter()
            .find(|stored| &stored.item.item_id == id)
            .map(named_deployment)
    };
    if let Some(first) = decision.item_ids.first().map(deployment_of) {
        let same = decision
            .item_ids
            .iter()
            .take_while(|id| deployment_of(id) == first)
            .count();
        decision.item_ids.truncate(same.max(1));
    }
    decision
}

/// Restore the deployment a paused run waited on before the leader resumes
/// it, as the gateway does before it accepts an answer, so a resume by any
/// path (a timer's included) finds that deployment's workers even after a
/// newer deployment replaced it. The resume keeps the request's deployment.
async fn prepare_resume_deployment(
    source: &dyn InstanceDeploymentSource,
    key: &InstanceKey,
    request: &StoredResumeRequest,
) -> Result<(), Held> {
    let Some(deployment) = request
        .metadata
        .get("deployment_id")
        .map(|deployment| deployment.trim())
        .filter(|deployment| !deployment.is_empty())
    else {
        return Ok(());
    };
    let (_, after_offset) =
        engine_core::partition_offset::decode_offset(Offset(request.request_offset));
    match source
        .prepare_resume(&key.project_id, deployment, &request.run_id, after_offset)
        .await
    {
        Ok(()) => Ok(()),
        Err(PrepareResumeError::Refused(reason)) => Err(Held::ResumeRefused(reason)),
        Err(PrepareResumeError::Unavailable(reason)) => Err(Held::Failed(EngineError::Storage(
            format!("restore deployment {deployment} before resuming: {reason}"),
        ))),
    }
}

/// Pin the deployment a start's call chose before the run starts on it, and
/// say whether the control plane refused. A promotion's drain retires a
/// replaced deployment once nothing is pinned to it, and only the control
/// plane's pins tell it a run still needs one, so an unpinned run could lose
/// its workers as it starts. The pin is the one a resume writes: if the drain
/// already retired the deployment because a newer one replaced it, writing it
/// brings the workers back, and the fleet manager releases it once the run
/// ends, or waits with no workers for long enough that its resume will pin it
/// again.
///
/// While the control plane can't answer in time, the start waits. A refusal
/// (409 or 404) means the deployment is gone, or retired in a way a run can't
/// undo: stopped by a person, its environment deleted, or not a managed
/// Kubernetes worker pool. The start then goes on unpinned, as it did before
/// pins, and the retired-deployment reconciler ends the run as it would have.
async fn pin_chosen_deployment(
    partition_id: u32,
    source: &dyn InstanceDeploymentSource,
    key: &InstanceKey,
    start: &Record,
) -> Result<bool, Held> {
    let Some(deployment) = start
        .metadata
        .get("deployment_id")
        .map(|deployment| deployment.trim())
        .filter(|deployment| !deployment.is_empty())
    else {
        return Ok(false);
    };
    // A new run: any terminal outcome it records ends the pin.
    match source
        .prepare_resume(&key.project_id, deployment, &start.run_id, 0)
        .await
    {
        Ok(()) => Ok(false),
        Err(PrepareResumeError::Refused(reason)) => {
            crate::metrics::record_instance_start_pin_refused(partition_id);
            info!(
                partition_id,
                project_id = %key.project_id,
                agent = %key.agent_name,
                deployment_id = deployment,
                run_id = %start.run_id,
                reason = %reason,
                "chosen deployment refused a pin; the run starts on it unpinned"
            );
            Ok(true)
        }
        Err(PrepareResumeError::Unavailable(reason)) => Err(Held::PinUnavailable(format!(
            "pin deployment {deployment}: {reason}"
        ))),
    }
}

/// Point a start at the deployment it runs on. The accepted deployment's
/// artifact identity goes with it; the worker derives the new one from the
/// deployment id.
pub fn start_on(start: &mut Record, serving: &ServingDeployment) {
    if start.metadata.get("deployment_id") != Some(&serving.deployment_id) {
        start.metadata.remove("activation_artifact_sha256");
    }
    start
        .metadata
        .insert("deployment_id".to_string(), serving.deployment_id.clone());
    start
        .metadata
        .insert("dispatch_mode".to_string(), serving.dispatch_mode.clone());
}

/// Hold a stopped instance's active run, ending the attempt it holds. Waits,
/// returning `None`, while the run holds no lease to fence against, such as
/// between a retry's queueing and its dispatch; the sweep comes back to it.
async fn hold_active_run<M: InstanceSupervisorStore + ?Sized>(
    partition_id: u32,
    store: &M,
    segment: &dyn Segment,
    key: &InstanceKey,
    record: &InstanceRecord,
) -> EngineResult<Option<bool>> {
    let Some(run_id) = record.active_run_id.as_deref() else {
        return Ok(None);
    };
    let Some(data) = store.load_instance_run(&key.project_id, run_id).await? else {
        return Ok(None);
    };
    let run = <Run as prost::Message>::decode(data.as_slice())
        .map_err(|error| EngineError::Internal(format!("decode run {run_id}: {error}")))?;
    let now_ms = now_unix_ms();
    let Some(hold) = hold_record(&run, now_ms) else {
        debug!(partition_id, run_id, status = %run.status, "instance hold waits for a lease");
        return Ok(None);
    };
    // The attempts the hold fences off are settled in the same batch, so the
    // attempt that continues the run after the lift doesn't wait on them.
    let states = segment
        .list_nonterminal_activation_authority(&run.project_id, &run.run_id)
        .await?;
    let mut batch = engine_core::activation::stop_failures(&states, now_ms * 1_000_000)
        .map_err(|error| EngineError::Internal(format!("settle stopped attempts: {error}")))?;
    batch.push(hold);
    info!(partition_id, run_id, "instance run held for a stop");
    let outcome = segment.append_batch_with_outcome(&batch).await?;
    Ok(Some(outcome.appended.last() == Some(&true)))
}

/// The leader's hold of a running instance run: a `run.paused` fenced by the
/// lease the projection shows, as an operator stop. `None` when the run holds
/// no lease. The journal decides the fence: if the worker's own completion or
/// pause landed first, the hold loses and nothing is written.
pub fn hold_record(run: &Run, now_ms: i64) -> Option<Record> {
    if run.lease_id.is_empty() || run.lease_worker_id.is_empty() {
        return None;
    }
    let mut metadata = run.metadata.clone();
    strip_reserved_fence_metadata(&mut metadata);
    // A hold waits for the lift, not for an answer with a deadline.
    metadata.remove(crate::run_state_machine::WAIT_TIMEOUT_MS_META);
    metadata.insert("component_name".to_string(), run.component_name.clone());
    metadata.insert(
        META_INSTANCE_DECISION.to_string(),
        INSTANCE_DECISION_HOLD.to_string(),
    );
    let mut hold = Record {
        offset: Offset::ZERO,
        project_id: run.project_id.clone(),
        run_id: run.run_id.clone(),
        event_type: "run.paused".to_string(),
        data: serde_json::to_vec(&serde_json::json!({ "reason": "instance_stopped" }))
            .unwrap_or_default()
            .into(),
        timestamp_ns: now_ms.saturating_mul(1_000_000),
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    };
    LeaseFence {
        kind: LeaseFenceKind::LeaseExpiry,
        lease_id: run.lease_id.clone(),
        worker_id: run.lease_worker_id.clone(),
        session_hash: run
            .metadata
            .get(RUN_META_LEASE_SESSION_HASH)
            .cloned()
            .unwrap_or_default(),
        attempt: run.attempt,
        received_at_ms: now_ms,
        expiry_reason: Some(LeaseExpiryReason::OperatorStop),
    }
    .stamp(&mut hold);
    Some(hold)
}

/// The decision's start, with only as many of its items as fit in one journal
/// record. Each item was admitted on its own, so several large ones in one
/// conversation could together exceed the limit, and a start that can never
/// be appended would block the instance for good. The newest items are left
/// waiting for the next run. Deterministic in the waiting items, so every
/// leader builds the same start for the same sequence.
pub fn fitting_start(
    key: &InstanceKey,
    record: &InstanceRecord,
    mut decision: StartDecision,
    waiting: &[StoredInboxItem],
    partition_id: u32,
    partition_count: usize,
) -> EngineResult<(StartDecision, Record)> {
    loop {
        let start = start_record(
            key,
            record,
            &decision,
            waiting,
            partition_id,
            partition_count,
        )?;
        if decision.item_ids.len() == 1
            || start.decoded_size_bytes() <= engine_core::types::MAX_JOURNAL_RECORD_BYTES
        {
            return Ok((decision, start));
        }
        decision.item_ids.pop();
    }
}

/// The partition count instance run ids are placed for: the segment's own
/// topology when it routes, otherwise the configured count every node shares.
pub fn partition_count(segment: &dyn Segment) -> usize {
    let routed = segment.partition_count();
    if routed > 1 {
        return routed;
    }
    std::env::var(ENGINE_PARTITIONS_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|count| *count > 0)
        .unwrap_or(1)
}

#[allow(clippy::too_many_arguments)]
pub async fn run_partition_instance_supervisor<M: InstanceSupervisorStore + ?Sized + 'static>(
    partition_id: u32,
    node_id: String,
    store: Arc<M>,
    segment: Arc<dyn Segment>,
    replay_ready: watch::Receiver<bool>,
    is_leader: watch::Receiver<bool>,
    wake: Arc<Notify>,
    cancel: CancellationToken,
    config: InstanceSupervisorConfig,
) {
    if !store.supports_instances() {
        return;
    }
    let partition_count = partition_count(segment.as_ref());
    info!(
        partition_id,
        node_id, partition_count, "instance supervisor starting"
    );
    let mut sweep = tokio::time::interval(config.sweep_interval);
    sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Counting waiting runs reads one entry per instance with any, so the
    // leader does it now and then rather than on every pass.
    let mut last_waiting_count: Option<tokio::time::Instant> = None;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = wake.notified() => {}
            _ = sweep.tick() => {}
        }
        if !*replay_ready.borrow() || !*is_leader.borrow() {
            continue;
        }
        match poll_once(
            partition_id,
            partition_count,
            store.as_ref(),
            segment.as_ref(),
            config,
        )
        .await
        {
            Ok(pass) if pass.obligations > 0 => {
                debug!(partition_id, ?pass, "instance supervisor pass")
            }
            Ok(_) => {}
            Err(error) => {
                error!(partition_id, error = %error, "instance supervisor pass failed")
            }
        }
        if last_waiting_count.is_none_or(|at| at.elapsed() >= WAITING_COUNT_INTERVAL) {
            last_waiting_count = Some(tokio::time::Instant::now());
            match store.count_waiting_runs(partition_id).await {
                Ok(count) => crate::metrics::record_instance_waiting_runs(partition_id, count),
                Err(error) => {
                    warn!(partition_id, error = %error, "instance waiting runs not counted")
                }
            }
        }
    }
    info!(partition_id, node_id, "instance supervisor stopped");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_obligations_delay_runs_from_the_record_that_raised_it() {
        let obligation = serde_json::to_vec(&serde_json::json!({
            "trigger": "inbox.item",
            "offset": 7,
            "timestamp_ns": 1_000_000_000i64,
        }))
        .unwrap();
        assert_eq!(obligation_delay_ms(&obligation, 1_250), Some(250));
        let untimed = serde_json::to_vec(&serde_json::json!({"timestamp_ns": 0})).unwrap();
        assert_eq!(obligation_delay_ms(&untimed, 1_250), None);
        assert_eq!(obligation_delay_ms(b"not json", 1_250), None);
    }
    use engine_core::instance::InboxItem;
    use engine_core::instance_placement::{inbox_item_id, is_instance_run_id, parse_inbox_run_id};
    use engine_core::routing::partition_for_run;
    use std::collections::BTreeMap;

    fn key() -> InstanceKey {
        InstanceKey {
            project_id: "project-1".into(),
            environment_id: "env-1".into(),
            agent_name: "support".into(),
            inbox_key: "u_123".into(),
        }
    }

    fn stored(n: u64, conversation: &str) -> StoredInboxItem {
        StoredInboxItem {
            item: InboxItem {
                item_id: inbox_item_id("inbox", &n.to_string()),
                source_id: n.to_string(),
                inbox_key: "u_123".into(),
                generation: 1,
                conversation_id: conversation.into(),
                channel: "api".into(),
                create_if_absent: true,
            },
            content: serde_json::json!({"message": n}),
            run_metadata: BTreeMap::from([
                ("deployment_id".to_string(), "dep-1".to_string()),
                ("dispatch_mode".to_string(), "pull".to_string()),
                (META_INBOX_SOURCE_ID.to_string(), n.to_string()),
                ("inbox_channel".to_string(), "api".to_string()),
            ]),
        }
    }

    fn idle(waiting: &[StoredInboxItem]) -> InstanceRecord {
        let mut record = InstanceRecord::new(key(), 1);
        record.waiting_item_ids = waiting.iter().map(|s| s.item.item_id.clone()).collect();
        record.next_run_sequence = 4;
        record
    }

    #[test]
    fn a_start_takes_the_oldest_items_conversation() {
        let waiting = vec![stored(1, "c1"), stored(2, "c2"), stored(3, "c1")];
        let decision = decide(&idle(&waiting), &waiting).unwrap();
        assert_eq!(decision.sequence, 4);
        assert_eq!(decision.conversation_id, "c1");
        assert_eq!(
            decision.item_ids,
            vec![
                waiting[0].item.item_id.clone(),
                waiting[2].item.item_id.clone()
            ]
        );
    }

    #[test]
    fn a_start_takes_only_as_many_items_as_fit_in_one_record() {
        let big = |n: u64| {
            let mut item = stored(n, "c1");
            item.content = serde_json::json!({"message": "x".repeat(600 * 1024)});
            item
        };
        let waiting = vec![big(1), big(2), stored(3, "c1")];
        let record = idle(&waiting);
        let decision = decide(&record, &waiting).unwrap();
        assert_eq!(decision.item_ids.len(), 3);
        let (fitted, start) = fitting_start(&key(), &record, decision, &waiting, 0, 1).unwrap();
        assert_eq!(fitted.item_ids, vec![waiting[0].item.item_id.clone()]);
        assert!(start.decoded_size_bytes() <= engine_core::types::MAX_JOURNAL_RECORD_BYTES);
        assert_eq!(
            start.metadata[META_INSTANCE_ITEM_IDS],
            fitted.item_ids.join(",")
        );

        // Small items all fit.
        let small = vec![stored(1, "c1"), stored(2, "c1")];
        let decision = decide(&idle(&small), &small).unwrap();
        let (fitted, _) = fitting_start(&key(), &idle(&small), decision, &small, 0, 1).unwrap();
        assert_eq!(fitted.item_ids.len(), 2);
    }

    #[test]
    fn nothing_is_decided_for_a_busy_stopped_or_empty_instance() {
        let waiting = vec![stored(1, "c1")];
        let mut busy = idle(&waiting);
        busy.active_run_id = Some("run".into());
        assert_eq!(decide(&busy, &waiting), None);
        let mut stopped = idle(&waiting);
        stopped.stopped = true;
        assert_eq!(decide(&stopped, &waiting), None);
        assert_eq!(decide(&idle(&[]), &[]), None);
    }

    // PERM-1: whether a run is decided is fixed when it starts.
    #[test]
    fn stamp_follows_the_mode_at_run_start() {
        let waiting = [stored(1, "default")];
        let record = idle(&waiting);
        let decision = decide(&record, &waiting).unwrap();
        let start = start_record(&key(), &record, &decision, &waiting, 0, 1).unwrap();

        let mut off = start.clone();
        stamp_tool_policy(&mut off, PolicyMode::Off);
        assert_eq!(off, start, "with the mode off the start is today's");
        assert!(!off.metadata.contains_key(META_TOOL_POLICY));

        let mut on = start.clone();
        stamp_tool_policy(&mut on, PolicyMode::ConfirmationOnly);
        assert_eq!(
            on.metadata.get(META_TOOL_POLICY).map(String::as_str),
            Some("confirmation_only")
        );
        // The payload is the same, so a leader with the other mode racing
        // the same decision lands in the same slot.
        assert_eq!(on.data, start.data);
        engine_core::journal_contract::validate_append_records(std::slice::from_ref(&on)).unwrap();
    }

    fn waiting_in(run_id: &str, thread: &str, request: Option<u64>) -> WaitingRun {
        WaitingRun {
            run_id: run_id.into(),
            thread_hash: thread_hash(thread),
            held_items: 0,
            resume_request_offset: request,
            unanswered_requests: 0,
            wait_id: None,
        }
    }

    #[test]
    fn a_start_takes_the_oldest_ready_event_past_a_waiting_thread() {
        let waiting = vec![
            stored(1, "c1"),
            stored(2, "c2"),
            stored(3, "c1"),
            stored(4, "c2"),
        ];
        let mut record = idle(&waiting);
        record.waiting_runs = vec![waiting_in("run-a", "c1", None)];
        let decision = decide(&record, &waiting).unwrap();
        assert_eq!(decision.conversation_id, "c2");
        assert_eq!(
            decision.item_ids,
            vec![
                waiting[1].item.item_id.clone(),
                waiting[3].item.item_id.clone()
            ]
        );
    }

    #[test]
    fn an_event_for_a_waiting_thread_starts_no_run() {
        let waiting = vec![stored(1, "c1"), stored(2, "c1")];
        let mut record = idle(&waiting);
        record.waiting_runs = vec![waiting_in("run-a", "c1", None)];
        assert_eq!(decide(&record, &waiting), None);
        // Nor does its run's request start one: it resumes the run instead.
        record.waiting_runs[0].resume_request_offset = Some(9);
        assert_eq!(decide(&record, &waiting), None);
        assert_eq!(
            waiting_runs_to_resume(&record)
                .first()
                .map(|w| w.run_id.as_str()),
            Some("run-a")
        );
    }

    #[test]
    fn resumes_go_first_oldest_request_first_and_only_with_no_run_active() {
        let mut record = idle(&[]);
        record.waiting_runs = vec![
            waiting_in("run-a", "c1", None),
            waiting_in("run-b", "c2", Some(30)),
            waiting_in("run-c", "c3", Some(20)),
        ];
        assert_eq!(
            waiting_runs_to_resume(&record)
                .first()
                .map(|w| w.run_id.as_str()),
            Some("run-c")
        );
        let mut busy = record.clone();
        busy.active_run_id = Some("run-d".into());
        assert!(waiting_runs_to_resume(&busy).is_empty());
        let mut stopped = record;
        stopped.stopped = true;
        assert!(waiting_runs_to_resume(&stopped).is_empty());
    }

    // PERM-65: a waiting run whose approval wait still has an unanswered
    // request isn't resumed, even with a request standing; the next one is.
    #[test]
    fn a_waiting_run_with_an_unanswered_request_is_passed_over() {
        let mut record = idle(&[]);
        record.waiting_runs = vec![
            waiting_in("run-a", "c1", Some(10)),
            waiting_in("run-b", "c2", Some(20)),
        ];
        record.waiting_runs[0].unanswered_requests = 1;
        let ready: Vec<&str> = waiting_runs_to_resume(&record)
            .iter()
            .map(|w| w.run_id.as_str())
            .collect();
        assert_eq!(ready, ["run-b"]);
    }

    #[test]
    fn the_start_is_deterministic_marked_and_placed() {
        let waiting = vec![stored(1, "c1"), stored(2, "c1")];
        let record = idle(&waiting);
        let decision = decide(&record, &waiting).unwrap();
        let start = start_record(&key(), &record, &decision, &waiting, 3, 8).unwrap();
        let again = start_record(&key(), &record, &decision, &waiting, 3, 8).unwrap();
        assert_eq!(start.run_id, again.run_id);
        assert_eq!(start.data, again.data);
        assert!(is_instance_run_id(&start.run_id));
        assert_eq!(partition_for_run(&start.run_id, 8), 3);

        let meta = &start.metadata;
        assert_eq!(meta[META_INSTANCE_DECISION], INSTANCE_DECISION_START);
        assert_eq!(meta[META_INSTANCE_SEQUENCE], "4");
        assert_eq!(meta[META_INSTANCE_ITEM_IDS], decision.item_ids.join(","));
        assert_eq!(meta[META_INSTANCE_THREAD_ID], "c1");
        assert_eq!(meta["root_run_id"], start.run_id);
        assert_eq!(meta["component_name"], "support");
        assert_eq!(
            meta["dispatch_mode"], "pull",
            "the item's route carries over"
        );
        assert!(
            !meta.contains_key(META_INBOX_SOURCE_ID),
            "item-only metadata stays behind"
        );
        let inbox = parse_inbox_run_id(&meta[META_INSTANCE_INBOX_RUN_ID]).unwrap();
        assert_eq!(inbox.instance_key(), key());
        assert_eq!(partition_for_run(&meta[META_INSTANCE_INBOX_RUN_ID], 8), 3);

        // The next sequence is a different run.
        let mut later = record.clone();
        later.next_run_sequence = 5;
        let next = start_record(
            &key(),
            &later,
            &decide(&later, &waiting).unwrap(),
            &waiting,
            3,
            8,
        )
        .unwrap();
        assert_ne!(next.run_id, start.run_id);
    }
}
