//! Keeps a run that must run alone off a worker it would have to share.
//!
//! All runs on a worker share one process, so when the worker runs out of
//! memory it is killed with every run it holds, and nothing says which run
//! used the memory. Worker termination recovery marks the runs such a kill
//! took down to run alone (`run_state_machine::RUN_ALONE_QUEUED_AT_MS_META`).
//! Both pull paths ask this check before leasing a run to a worker, so the
//! run that needs the memory fails by itself and the others complete.
//!
//! Push dispatch doesn't ask it. Workers pull unless a deployment sets its
//! worker mode to push, and on such a deployment a marked run is placed like
//! any other.

use engine_core::error::{EngineError, EngineResult};
use engine_core::storage_contract::{LeaseWorkStore, RunQueryStore};
use engine_core::traits::Segment;
use engine_processor::run_state_machine::{self, RunAloneRule, RunStatus};
use engine_proto::Run;
use prost::Message;

use super::{EngineServiceImpl, EngineServiceStore};

impl<S: Segment> EngineServiceImpl<S> {
    /// Whether `worker_id` must not take `run` at `now_ms` because it holds
    /// a run that `run` can't share a worker with. A run that may share any
    /// worker reads the worker's leases only while some run's wait for an
    /// idle worker may be open, so that it doesn't join the worker such a
    /// run has just taken; otherwise it costs nothing.
    ///
    /// The lease index is this node's projection of every partition, so a
    /// lease granted a moment ago on another partition may not show yet. The
    /// coordinator names those runs: `recent_run_ids` it granted the worker
    /// moments ago, and `sibling_run_ids` it is granting the worker in the
    /// same round. The legacy poll path names none.
    pub(crate) async fn worker_busy_for_run_alone(
        &self,
        run: &Run,
        worker_id: &str,
        sibling_run_ids: &[String],
        recent_run_ids: &[String],
        now_ms: i64,
    ) -> EngineResult<bool> {
        let rule = run_state_machine::run_alone_rule(&run.metadata, now_ms);
        if rule == RunAloneRule::Any && !run_state_machine::run_alone_wait_may_be_open(now_ms) {
            return Ok(false);
        }
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| EngineError::Storage("materialized store is unavailable".to_string()))?;
        let store = store.as_ref();
        Ok(
            leases_keep_worker_busy(store, rule, run, worker_id, now_ms).await?
                || recent_runs_keep_worker_busy(
                    store,
                    rule,
                    run,
                    worker_id,
                    recent_run_ids,
                    now_ms,
                )
                .await?
                || siblings_keep_worker_busy(store, rule, run, sibling_run_ids).await?,
        )
    }
}

async fn leases_keep_worker_busy(
    store: &dyn EngineServiceStore,
    rule: RunAloneRule,
    run: &Run,
    worker_id: &str,
    now_ms: i64,
) -> EngineResult<bool> {
    for (project_id, run_id) in LeaseWorkStore::scan_worker_leases(store, worker_id).await? {
        if project_id == run.project_id && run_id == run.run_id {
            continue;
        }
        let Some(held) = load_run(store, &project_id, &run_id).await? else {
            continue;
        };
        if !holds_live_lease(&held, worker_id, now_ms) {
            continue;
        }
        if run_state_machine::cannot_share_worker(rule, &held.metadata, now_ms) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Runs granted to the worker moments ago hold it, whether or not this node
/// has projected their leases, unless they have finished since or moved on.
async fn recent_runs_keep_worker_busy(
    store: &dyn EngineServiceStore,
    rule: RunAloneRule,
    run: &Run,
    worker_id: &str,
    recent_run_ids: &[String],
    now_ms: i64,
) -> EngineResult<bool> {
    for run_id in recent_run_ids {
        if *run_id == run.run_id {
            continue;
        }
        let recent = load_run(store, &run.project_id, run_id).await?;
        // A run still queued here is one whose lease this node hasn't seen.
        if recent.as_ref().is_some_and(|recent| {
            let status = RunStatus::from_str(&recent.status);
            status.is_some_and(|status| status.is_terminal())
                || (matches!(status, Some(RunStatus::Assigned | RunStatus::Started))
                    && recent.lease_worker_id != worker_id)
        }) {
            continue;
        }
        // A run this node can't read yet says nothing about itself, so
        // only a run that needs an idle worker gives way to it.
        let busy = match recent {
            Some(recent) => run_state_machine::cannot_share_worker(rule, &recent.metadata, now_ms),
            None => rule == RunAloneRule::IdleWorker,
        };
        if busy {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Runs being granted to the worker in the same round may each get it, and
/// their owners decide at the same moment. A run that may share any worker
/// is assumed to get it, and never gives way: a sibling still waiting for an
/// idle worker gives way to it instead. Of the runs that must run alone,
/// only the first by run ID goes ahead, so exactly one of them takes the
/// worker.
async fn siblings_keep_worker_busy(
    store: &dyn EngineServiceStore,
    rule: RunAloneRule,
    run: &Run,
    sibling_run_ids: &[String],
) -> EngineResult<bool> {
    if rule == RunAloneRule::Any {
        return Ok(false);
    }
    for run_id in sibling_run_ids {
        if *run_id == run.run_id {
            continue;
        }
        let sibling_alone = load_run(store, &run.project_id, run_id)
            .await?
            .is_some_and(|sibling| run_state_machine::must_run_alone(&sibling.metadata));
        let busy = if sibling_alone {
            run_id.as_str() < run.run_id.as_str()
        } else {
            rule == RunAloneRule::IdleWorker
        };
        if busy {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn load_run(
    store: &dyn EngineServiceStore,
    project_id: &str,
    run_id: &str,
) -> EngineResult<Option<Run>> {
    let Some(bytes) = RunQueryStore::load_run(store, project_id, run_id).await? else {
        return Ok(None);
    };
    Run::decode(bytes.as_slice())
        .map(Some)
        .map_err(|error| EngineError::Storage(format!("decode leased run: {error}")))
}

/// Whether `run` is leased to `worker_id` right now. The worker's lease index
/// can still name a run whose lease expired before the sweeper took it back,
/// or that has since settled, so the run itself decides.
fn holds_live_lease(run: &Run, worker_id: &str, now_ms: i64) -> bool {
    matches!(
        RunStatus::from_str(&run.status),
        Some(RunStatus::Assigned | RunStatus::Started)
    ) && !run.lease_id.is_empty()
        && run.lease_worker_id == worker_id
        && run.lease_expires_at_ms > now_ms
}
