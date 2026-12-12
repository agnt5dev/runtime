//! Whether a run of an agent instance releases the instance while it waits
//! for a signal.
//!
//! A worker's `run.paused` for an instance's run is marked here, where the
//! engine service accepts it, so the instance projection reads the decision
//! from the journal and every replica folds it the same way. In `hold` mode,
//! the default, nothing is marked and a waiting run keeps the instance. In
//! `release` mode a waiting run moves aside, and the
//! instance's next ready run starts while it waits.

use std::collections::HashMap;

use engine_core::instance::{
    INSTANCE_DECISION_HOLD, INSTANCE_WAIT_RELEASE, META_INSTANCE_DECISION,
    META_INSTANCE_INBOX_RUN_ID, META_INSTANCE_THREAD_ID, META_INSTANCE_WAIT,
};
use engine_core::types::Record;

/// The environment variable that sets the mode.
pub const INSTANCE_WAIT_MODE_VAR: &str = "AGNT5_INSTANCE_WAIT_MODE";

/// Whether a waiting instance run keeps or releases its instance.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InstanceWaitMode {
    /// A waiting run stays the instance's active run.
    #[default]
    Hold,
    /// A waiting run releases the instance while it waits.
    Release,
}

impl InstanceWaitMode {
    pub fn from_env() -> Result<Self, String> {
        Self::from_value(std::env::var(INSTANCE_WAIT_MODE_VAR).ok().as_deref())
    }

    /// Unset or empty is `hold`. Any value other than `hold` or `release`
    /// is refused, so a typo stops startup instead of silently holding.
    pub fn from_value(value: Option<&str>) -> Result<Self, String> {
        match value.unwrap_or("").trim() {
            "" | "hold" => Ok(Self::Hold),
            "release" => Ok(Self::Release),
            other => Err(format!(
                "invalid {INSTANCE_WAIT_MODE_VAR}: {other} (expected hold or release)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hold => "hold",
            Self::Release => "release",
        }
    }
}

/// Mark a worker's `run.paused` as releasing its instance, or leave it as it
/// is. `run_metadata` is the run's, as projected. Only a run that belongs to
/// an instance and whose start named its thread is marked; the leader's hold
/// for a stop never is. A worker can't mark its own pause: any mark it sent
/// is removed first. Returns whether the pause was marked.
pub fn mark_pause(
    mode: InstanceWaitMode,
    record: &mut Record,
    run_metadata: &HashMap<String, String>,
) -> bool {
    if record.event_type != "run.paused" {
        return false;
    }
    record.metadata.remove(META_INSTANCE_WAIT);
    let held = record
        .metadata
        .get(META_INSTANCE_DECISION)
        .is_some_and(|decision| decision == INSTANCE_DECISION_HOLD);
    let threaded = run_metadata.contains_key(META_INSTANCE_INBOX_RUN_ID)
        && run_metadata
            .get(META_INSTANCE_THREAD_ID)
            .is_some_and(|thread| !thread.is_empty());
    if mode != InstanceWaitMode::Release
        || held
        || !threaded
        || !engine_core::instance_placement::is_instance_run_id(&record.run_id)
    {
        return false;
    }
    record.metadata.insert(
        META_INSTANCE_WAIT.to_string(),
        INSTANCE_WAIT_RELEASE.to_string(),
    );
    true
}

/// The mark for an approval wait's pause, which the engine service writes
/// itself rather than a worker: a `run.paused` that [`mark_pause`] marks,
/// to append after the wait's lease-fenced `workflow.paused` in the same
/// batch. That is how a pull worker reports a pause too, so the instance
/// projection releases the instance from it the same way. `None` whenever
/// [`mark_pause`] wouldn't mark, so `hold` mode adds nothing to the batch.
///
/// It carries only the mark and the wait's id: the wait's own pause names the
/// resume source, and the lease was released by it.
pub fn approval_wait_mark(
    mode: InstanceWaitMode,
    pause: &Record,
    run_metadata: &HashMap<String, String>,
) -> Option<Record> {
    let wait_id = engine_core::tool_policy::META_WAIT_ID;
    let mut mark = Record {
        event_type: "run.paused".to_string(),
        metadata: pause
            .metadata
            .get(wait_id)
            .map(|id| HashMap::from([(wait_id.to_string(), id.clone())]))
            .unwrap_or_default(),
        ..pause.clone()
    };
    mark_pause(mode, &mut mark, run_metadata).then_some(mark)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_mode_defaults_to_hold_and_refuses_anything_unknown() {
        assert_eq!(
            InstanceWaitMode::from_value(None),
            Ok(InstanceWaitMode::Hold)
        );
        assert_eq!(
            InstanceWaitMode::from_value(Some("")),
            Ok(InstanceWaitMode::Hold)
        );
        assert_eq!(
            InstanceWaitMode::from_value(Some("hold")),
            Ok(InstanceWaitMode::Hold)
        );
        assert_eq!(
            InstanceWaitMode::from_value(Some(" release ")),
            Ok(InstanceWaitMode::Release)
        );
        for bad in ["Release", "true", "on", "relase"] {
            let error = InstanceWaitMode::from_value(Some(bad)).unwrap_err();
            assert!(error.contains(INSTANCE_WAIT_MODE_VAR), "{error}");
        }
    }
}
