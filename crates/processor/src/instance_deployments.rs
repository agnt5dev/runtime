//! Which deployment an agent instance's runs use.
//!
//! A new run of an instance starts on its environment's current deployment,
//! not on the one its events were accepted on, so a follow-up two days after a
//! deploy runs the new code. A waiting run resumes on the deployment it waited
//! on, and that deployment's workers are restored first, whatever resumed it.
//! Both answers come from the control plane, through a source the hosted
//! runtime installs once. A runtime without one keeps each run on the
//! deployment its events carry, as before.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use engine_core::error::EngineResult;
use engine_core::key_kind::KeyKind;

/// Which deployment a new instance run starts on. `accepted` keeps each run
/// on the deployment its oldest event was accepted on; `current` starts it on
/// the environment's current deployment and restores a paused run's
/// deployment before every resume.
pub const START_DEPLOYMENT_MODE_ENV: &str = "AGNT5_INSTANCE_START_DEPLOYMENT_MODE";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StartDeploymentMode {
    #[default]
    Accepted,
    Current,
}

impl StartDeploymentMode {
    /// Parse the mode's value; unset or empty is `accepted`.
    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        match raw.map(str::trim).unwrap_or_default() {
            "" | "accepted" => Ok(Self::Accepted),
            "current" => Ok(Self::Current),
            other => Err(format!(
                "{START_DEPLOYMENT_MODE_ENV} must be accepted or current; got {other:?}"
            )),
        }
    }

    pub fn from_env() -> Result<Self, String> {
        Self::parse(std::env::var(START_DEPLOYMENT_MODE_ENV).ok().as_deref())
    }
}

/// How long the leader trusts an answer about an environment's current
/// deployment. A run that starts within this long of a promotion may still
/// start on the deployment it replaced.
pub const CURRENT_TARGET_TTL: Duration = Duration::from_secs(5);

/// The deployment that serves an agent's instances, and how its workers take
/// work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServingDeployment {
    pub deployment_id: String,
    /// `pull` or `push`.
    pub dispatch_mode: String,
}

/// An environment's current deployment, as it concerns one agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CurrentTarget {
    Serves(ServingDeployment),
    /// The current deployment doesn't serve the agent's instances: the agent
    /// was removed from it, or no longer keeps instances. Its events wait.
    NotServed {
        reason: String,
    },
}

/// What the control plane answered for an environment and an agent, before
/// it is read as a [`CurrentTarget`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolvedTarget {
    pub deployment_id: String,
    pub execution_target: String,
    pub component_validated: bool,
    pub dispatch_mode: Option<String>,
    pub component_per: Option<String>,
}

impl ResolvedTarget {
    /// Whether the deployment serves the agent's instances, by the gateway's
    /// own rule for routing a call to an inbox: a worker pool that registers
    /// the agent with a key kind this runtime serves and has a dispatch mode.
    /// An `Err` is an answer that can't be read yet, such as a deployment that
    /// hasn't registered its components; the start waits for the next pass.
    pub fn current_target(&self) -> Result<CurrentTarget, String> {
        if self.deployment_id.trim().is_empty() {
            return Err("the control plane named no deployment".into());
        }
        let execution_target = self.execution_target.trim();
        if !execution_target.is_empty() && !execution_target.eq_ignore_ascii_case("worker_pool") {
            return Ok(CurrentTarget::NotServed {
                reason: format!(
                    "deployment {} runs on {execution_target}, which keeps no instances",
                    self.deployment_id
                ),
            });
        }
        if !self.component_validated {
            return Err(format!(
                "deployment {} hasn't registered its components yet",
                self.deployment_id
            ));
        }
        let served = KeyKind::from_per(self.component_per.as_deref())
            .ok()
            .flatten()
            .is_some_and(KeyKind::is_served);
        if !served {
            return Ok(CurrentTarget::NotServed {
                reason: format!(
                    "deployment {} doesn't declare the agent with a key kind this runtime serves",
                    self.deployment_id
                ),
            });
        }
        let dispatch_mode = match self
            .dispatch_mode
            .as_deref()
            .map(|mode| mode.trim().to_ascii_lowercase())
        {
            Some(mode) if mode == "pull" || mode == "push" => mode,
            other => {
                return Err(format!(
                    "deployment {} has no dispatch mode ({other:?})",
                    self.deployment_id
                ))
            }
        };
        Ok(CurrentTarget::Serves(ServingDeployment {
            deployment_id: self.deployment_id.trim().to_string(),
            dispatch_mode,
        }))
    }
}

/// Why a paused run's deployment wasn't restored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrepareResumeError {
    /// A person stopped or deleted the deployment. The run stays paused; only
    /// versioning may move it.
    Refused(String),
    /// The control plane couldn't answer. The next pass asks again.
    Unavailable(String),
}

impl std::fmt::Display for PrepareResumeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(reason) => write!(formatter, "deployment refused: {reason}"),
            Self::Unavailable(reason) => write!(formatter, "deployment unavailable: {reason}"),
        }
    }
}

/// The control plane's answers about an instance's deployments.
#[async_trait]
pub trait InstanceDeploymentSource: Send + Sync {
    /// The environment's current deployment for the agent.
    async fn current_target(
        &self,
        project_id: &str,
        environment_id: &str,
        agent: &str,
    ) -> EngineResult<CurrentTarget>;

    /// Restore a paused run's deployment before it resumes. `after_offset` is
    /// the partition-local offset the run's pin on the deployment starts
    /// after.
    async fn prepare_resume(
        &self,
        project_id: &str,
        deployment_id: &str,
        run_id: &str,
        after_offset: u64,
    ) -> Result<(), PrepareResumeError>;
}

type TargetKey = (String, String, String);

/// How long a refused restore of a paused run's deployment is remembered
/// before the control plane is asked again. Restoring takes a row lock on the
/// deployment, and a person's stop or delete rarely changes within minutes.
pub const RESUME_REFUSAL_BACKOFF: Duration = Duration::from_secs(300);

/// A lookup's answer as kept: a failure is kept as its message.
type KeptTarget = Result<CurrentTarget, String>;

fn target_key(project_id: &str, environment_id: &str, agent: &str) -> TargetKey {
    (
        project_id.to_string(),
        environment_id.to_string(),
        agent.to_string(),
    )
}

fn answer(kept: KeptTarget) -> EngineResult<CurrentTarget> {
    kept.map_err(engine_core::error::EngineError::Storage)
}

/// A source whose current-target answers, failures included, are kept for a
/// while per project, environment and agent, so a partition asks the control
/// plane about each agent at most once per period, even while the control
/// plane is down. A refused restore of a paused run's deployment is kept per
/// run for [`RESUME_REFUSAL_BACKOFF`]; any other restore is asked every time,
/// since it must happen before each resume.
pub struct CachedDeploymentSource {
    inner: Arc<dyn InstanceDeploymentSource>,
    ttl: Duration,
    refusal_backoff: Duration,
    answers: Mutex<HashMap<TargetKey, (KeptTarget, Instant)>>,
    refusals: Mutex<HashMap<TargetKey, (String, Instant)>>,
}

impl CachedDeploymentSource {
    pub fn new(inner: Arc<dyn InstanceDeploymentSource>, ttl: Duration) -> Self {
        Self {
            inner,
            ttl,
            refusal_backoff: RESUME_REFUSAL_BACKOFF,
            answers: Mutex::new(HashMap::new()),
            refusals: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_refusal_backoff(mut self, backoff: Duration) -> Self {
        self.refusal_backoff = backoff;
        self
    }
}

/// The unexpired entry for `key`, dropping expired ones on the way.
fn fresh<V: Clone>(
    entries: &Mutex<HashMap<TargetKey, (V, Instant)>>,
    key: &TargetKey,
) -> Option<V> {
    let entries = entries.lock().ok()?;
    let (value, expires) = entries.get(key)?;
    (*expires > Instant::now()).then(|| value.clone())
}

fn keep<V>(
    entries: &Mutex<HashMap<TargetKey, (V, Instant)>>,
    key: TargetKey,
    value: V,
    ttl: Duration,
) {
    let Ok(mut entries) = entries.lock() else {
        return;
    };
    let now = Instant::now();
    entries.retain(|_, (_, expires)| *expires > now);
    entries.insert(key, (value, now + ttl));
}

#[async_trait]
impl InstanceDeploymentSource for CachedDeploymentSource {
    async fn current_target(
        &self,
        project_id: &str,
        environment_id: &str,
        agent: &str,
    ) -> EngineResult<CurrentTarget> {
        let key = target_key(project_id, environment_id, agent);
        if let Some(kept) = fresh(&self.answers, &key) {
            return answer(kept);
        }
        let kept = self
            .inner
            .current_target(project_id, environment_id, agent)
            .await
            .map_err(|error| error.to_string());
        keep(&self.answers, key, kept.clone(), self.ttl);
        answer(kept)
    }

    async fn prepare_resume(
        &self,
        project_id: &str,
        deployment_id: &str,
        run_id: &str,
        after_offset: u64,
    ) -> Result<(), PrepareResumeError> {
        let key = target_key(project_id, deployment_id, run_id);
        if let Some(reason) = fresh(&self.refusals, &key) {
            return Err(PrepareResumeError::Refused(reason));
        }
        let restored = self
            .inner
            .prepare_resume(project_id, deployment_id, run_id, after_offset)
            .await;
        if let Err(PrepareResumeError::Refused(reason)) = &restored {
            keep(&self.refusals, key, reason.clone(), self.refusal_backoff);
        }
        restored
    }
}

/// How long a pass waits for the control plane to pin a deployment before a
/// start or resume, in line with the current-deployment lookup's timeout.
pub const PREPARE_RESUME_TIMEOUT: Duration = Duration::from_secs(1);

/// A source for one supervisor pass: it asks about each project, environment
/// and agent at most once, whatever the answer, so a slow control plane
/// delays a pass by one lookup per agent, not one per instance. Pins get the
/// same bound: each waits at most [`PREPARE_RESUME_TIMEOUT`], and once one
/// for a deployment times out or the control plane can't answer it, the rest
/// of the pass's pins on that deployment are answered unavailable without
/// asking, so held starts and resumes delay a pass by one call per
/// deployment, not one per instance. Pins on other deployments, whose rows a
/// drain may not hold, are still asked.
pub struct PassDeploymentSource<'a> {
    inner: &'a dyn InstanceDeploymentSource,
    answers: Mutex<HashMap<TargetKey, KeptTarget>>,
    pin_unavailable: Mutex<HashMap<(String, String), String>>,
    pin_timeout: Duration,
}

impl<'a> PassDeploymentSource<'a> {
    pub fn new(inner: &'a dyn InstanceDeploymentSource) -> Self {
        Self {
            inner,
            answers: Mutex::new(HashMap::new()),
            pin_unavailable: Mutex::new(HashMap::new()),
            pin_timeout: PREPARE_RESUME_TIMEOUT,
        }
    }
}

#[async_trait]
impl InstanceDeploymentSource for PassDeploymentSource<'_> {
    async fn current_target(
        &self,
        project_id: &str,
        environment_id: &str,
        agent: &str,
    ) -> EngineResult<CurrentTarget> {
        let key = target_key(project_id, environment_id, agent);
        if let Some(kept) = self
            .answers
            .lock()
            .ok()
            .and_then(|answers| answers.get(&key).cloned())
        {
            return answer(kept);
        }
        let kept = self
            .inner
            .current_target(project_id, environment_id, agent)
            .await
            .map_err(|error| error.to_string());
        if let Ok(mut answers) = self.answers.lock() {
            answers.insert(key, kept.clone());
        }
        answer(kept)
    }

    async fn prepare_resume(
        &self,
        project_id: &str,
        deployment_id: &str,
        run_id: &str,
        after_offset: u64,
    ) -> Result<(), PrepareResumeError> {
        let deployment = (project_id.to_string(), deployment_id.to_string());
        if let Some(reason) = self
            .pin_unavailable
            .lock()
            .ok()
            .and_then(|unavailable| unavailable.get(&deployment).cloned())
        {
            return Err(PrepareResumeError::Unavailable(reason));
        }
        let answer = tokio::time::timeout(
            self.pin_timeout,
            self.inner
                .prepare_resume(project_id, deployment_id, run_id, after_offset),
        )
        .await
        .unwrap_or_else(|_| {
            Err(PrepareResumeError::Unavailable(format!(
                "no answer within {:?}",
                self.pin_timeout
            )))
        });
        if let Err(PrepareResumeError::Unavailable(reason)) = &answer {
            if let Ok(mut unavailable) = self.pin_unavailable.lock() {
                unavailable.insert(deployment, format!("skipped this pass after: {reason}"));
            }
        }
        answer
    }
}

static SOURCE: OnceLock<Arc<dyn InstanceDeploymentSource>> = OnceLock::new();

/// Install the source the instance supervisor asks. Until one is installed,
/// runs start on the deployment their events carry; a second install is
/// ignored.
pub fn install_source(source: Arc<dyn InstanceDeploymentSource>) {
    let _ = SOURCE.set(source);
}

/// The installed source, if any.
pub fn installed_source() -> Option<&'static Arc<dyn InstanceDeploymentSource>> {
    SOURCE.get()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn the_start_deployment_mode_defaults_to_accepted_and_refuses_other_values() {
        assert_eq!(
            StartDeploymentMode::parse(None),
            Ok(StartDeploymentMode::Accepted)
        );
        assert_eq!(
            StartDeploymentMode::parse(Some("")),
            Ok(StartDeploymentMode::Accepted)
        );
        assert_eq!(
            StartDeploymentMode::parse(Some("accepted")),
            Ok(StartDeploymentMode::Accepted)
        );
        assert_eq!(
            StartDeploymentMode::parse(Some(" current ")),
            Ok(StartDeploymentMode::Current)
        );
        let refused = StartDeploymentMode::parse(Some("latest")).unwrap_err();
        assert!(refused.contains(START_DEPLOYMENT_MODE_ENV), "{refused}");
    }

    fn served() -> ResolvedTarget {
        ResolvedTarget {
            deployment_id: "dep-2".into(),
            execution_target: "worker_pool".into(),
            component_validated: true,
            dispatch_mode: Some("Pull".into()),
            component_per: Some("user".into()),
        }
    }

    #[test]
    fn a_worker_pool_that_registers_the_agent_per_user_serves_it() {
        assert_eq!(
            served().current_target(),
            Ok(CurrentTarget::Serves(ServingDeployment {
                deployment_id: "dep-2".into(),
                dispatch_mode: "pull".into(),
            }))
        );
    }

    // R3: a deployment serves an agent of a served key kind, and none of a
    // kind this runtime doesn't serve (INST-79).
    #[test]
    fn a_deployment_serves_an_agent_of_a_served_key_kind() {
        let per = |per: &str| ResolvedTarget {
            component_per: Some(per.into()),
            ..served()
        };
        assert!(matches!(
            per("resource").current_target(),
            Ok(CurrentTarget::Serves(_))
        ));
        assert!(matches!(
            per("group").current_target(),
            Ok(CurrentTarget::NotServed { .. })
        ));
    }

    #[test]
    fn a_deployment_that_dropped_per_user_or_runs_on_an_endpoint_doesnt_serve_it() {
        for target in [
            ResolvedTarget {
                component_per: None,
                ..served()
            },
            ResolvedTarget {
                component_per: Some("session".into()),
                ..served()
            },
            ResolvedTarget {
                execution_target: "http_endpoint".into(),
                ..served()
            },
        ] {
            assert!(
                matches!(target.current_target(), Ok(CurrentTarget::NotServed { .. })),
                "{target:?}"
            );
        }
    }

    #[test]
    fn an_answer_that_cant_be_read_yet_is_an_error_so_the_start_waits() {
        for target in [
            ResolvedTarget {
                component_validated: false,
                ..served()
            },
            ResolvedTarget {
                dispatch_mode: None,
                ..served()
            },
            ResolvedTarget {
                deployment_id: " ".into(),
                ..served()
            },
        ] {
            assert!(target.current_target().is_err(), "{target:?}");
        }
    }

    /// Answers `dep-<n>` for the n-th lookup, failing the lookups listed.
    struct Counting {
        lookups: AtomicUsize,
        failing: Vec<usize>,
    }

    #[async_trait]
    impl InstanceDeploymentSource for Counting {
        async fn current_target(&self, _: &str, _: &str, _: &str) -> EngineResult<CurrentTarget> {
            let n = self.lookups.fetch_add(1, Ordering::SeqCst) + 1;
            if self.failing.contains(&n) {
                return Err(engine_core::error::EngineError::Storage("down".into()));
            }
            Ok(CurrentTarget::Serves(ServingDeployment {
                deployment_id: format!("dep-{n}"),
                dispatch_mode: "pull".into(),
            }))
        }

        async fn prepare_resume(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: u64,
        ) -> Result<(), PrepareResumeError> {
            self.lookups.fetch_add(100, Ordering::SeqCst);
            Ok(())
        }
    }

    fn deployment(target: CurrentTarget) -> String {
        match target {
            CurrentTarget::Serves(serving) => serving.deployment_id,
            other => panic!("expected a serving deployment, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_answer_is_kept_per_agent_until_it_expires() {
        let inner = Arc::new(Counting {
            lookups: AtomicUsize::new(0),
            failing: vec![],
        });
        let cached = CachedDeploymentSource::new(inner.clone(), Duration::from_secs(60));
        let first = cached.current_target("p", "e", "support").await.unwrap();
        let again = cached.current_target("p", "e", "support").await.unwrap();
        assert_eq!(deployment(first), "dep-1");
        assert_eq!(deployment(again), "dep-1");
        // Another agent is its own lookup.
        let other = cached.current_target("p", "e", "billing").await.unwrap();
        assert_eq!(deployment(other), "dep-2");
        assert_eq!(inner.lookups.load(Ordering::SeqCst), 2);

        let expiring = CachedDeploymentSource::new(inner.clone(), Duration::ZERO);
        expiring.current_target("p", "e", "support").await.unwrap();
        let fresh = expiring.current_target("p", "e", "support").await.unwrap();
        assert_eq!(deployment(fresh), "dep-4");
    }

    #[tokio::test]
    async fn a_failed_lookup_is_kept_for_the_ttl_so_an_outage_costs_one_call_per_agent() {
        let inner = Arc::new(Counting {
            lookups: AtomicUsize::new(0),
            failing: vec![1],
        });
        let cached = CachedDeploymentSource::new(inner.clone(), Duration::from_secs(60));
        for _ in 0..50 {
            assert!(cached.current_target("p", "e", "support").await.is_err());
        }
        assert_eq!(inner.lookups.load(Ordering::SeqCst), 1);

        // Once the failure expires, the next lookup asks again.
        let expiring = CachedDeploymentSource::new(inner.clone(), Duration::ZERO);
        let next = expiring.current_target("p", "e", "support").await.unwrap();
        assert_eq!(deployment(next), "dep-2");
    }

    #[tokio::test]
    async fn a_pass_asks_about_each_agent_once_whatever_the_answer() {
        let inner = Counting {
            lookups: AtomicUsize::new(0),
            failing: vec![1],
        };
        let pass = PassDeploymentSource::new(&inner);
        for _ in 0..20 {
            assert!(pass.current_target("p", "e", "support").await.is_err());
            assert_eq!(
                deployment(pass.current_target("p", "e", "billing").await.unwrap()),
                "dep-2"
            );
        }
        assert_eq!(inner.lookups.load(Ordering::SeqCst), 2);
        // Restoring passes straight through.
        pass.prepare_resume("p", "dep-1", "run", 7).await.unwrap();
        assert_eq!(inner.lookups.load(Ordering::SeqCst), 102);
    }

    /// Answers `prepare_resume` from a script, one answer per call.
    struct Restorer {
        answers: Mutex<Vec<Result<(), PrepareResumeError>>>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl InstanceDeploymentSource for Restorer {
        async fn current_target(&self, _: &str, _: &str, _: &str) -> EngineResult<CurrentTarget> {
            unreachable!("only restores are asked")
        }

        async fn prepare_resume(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: u64,
        ) -> Result<(), PrepareResumeError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.answers.lock().unwrap().remove(0)
        }
    }

    #[tokio::test]
    async fn a_refused_restore_is_remembered_for_the_backoff_and_others_are_asked_each_time() {
        let inner = Arc::new(Restorer {
            answers: Mutex::new(vec![
                Err(PrepareResumeError::Unavailable("503".into())),
                Ok(()),
                Ok(()),
                Err(PrepareResumeError::Refused("stopped".into())),
            ]),
            calls: AtomicUsize::new(0),
        });
        let cached = CachedDeploymentSource::new(inner.clone(), Duration::from_secs(60));
        // Unavailable and ready answers are never kept: each resume asks.
        assert!(matches!(
            cached.prepare_resume("p", "dep-1", "run-1", 7).await,
            Err(PrepareResumeError::Unavailable(_))
        ));
        cached
            .prepare_resume("p", "dep-1", "run-1", 7)
            .await
            .unwrap();
        cached
            .prepare_resume("p", "dep-1", "run-1", 8)
            .await
            .unwrap();
        // A refusal is: the row-locking call isn't repeated for that run
        // until the backoff passes, but the refusal is still reported.
        for _ in 0..10 {
            assert!(matches!(
                cached.prepare_resume("p", "dep-1", "run-2", 9).await,
                Err(PrepareResumeError::Refused(_))
            ));
        }
        assert_eq!(inner.calls.load(Ordering::SeqCst), 4);

        let retrying = CachedDeploymentSource::new(inner.clone(), Duration::from_secs(60))
            .with_refusal_backoff(Duration::ZERO);
        inner
            .answers
            .lock()
            .unwrap()
            .extend([Err(PrepareResumeError::Refused("stopped".into())), Ok(())]);
        assert!(retrying
            .prepare_resume("p", "dep-1", "run-3", 9)
            .await
            .is_err());
        retrying
            .prepare_resume("p", "dep-1", "run-3", 9)
            .await
            .unwrap();
        assert_eq!(inner.calls.load(Ordering::SeqCst), 6);
    }
}
