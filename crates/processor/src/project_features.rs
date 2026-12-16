//! Which of a project's features are on, as the control plane holds them.
//!
//! A project's users turn agent instances on and off in the project's
//! settings, and the control plane is the only switch. The gateway asks before
//! it sends a keyed agent's call to an instance, and the instance leader asks
//! before it starts or resumes an instance's run, so both follow a change
//! without a deploy. They share one source, which the hosted runtime installs
//! once over the control plane and which keeps each answer for a short while.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use tokio::time::Instant;

/// How long an answer is kept. A change reaches a caller within this plus one
/// lookup, and the leader within this plus one sweep: both well inside the 30
/// seconds a change may take to be followed.
pub const PROJECT_FEATURES_TTL: Duration = Duration::from_secs(10);

/// How old the last answer may be and still stand in for a lookup that
/// failed. A change to the setting must be followed within 30 seconds
/// (INST-53), so a caller may act on an answer that old anyway: this bound,
/// plus one lookup and one leader's sweep, stays inside it. A control-plane
/// outage shorter than this refuses nothing; past it, the setting is
/// unreadable and keyed calls are refused (INST-81).
pub const PROJECT_FEATURES_LAST_GOOD: Duration = Duration::from_secs(22);

/// A project's features as the runtime reads them. A field the control plane
/// doesn't send reads as off, so an older control plane turns nothing on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct ProjectFeatures {
    #[serde(default)]
    pub agent_instances: bool,
}

/// The control plane's answer about a project's features.
#[async_trait]
pub trait ProjectFeatureSource: Send + Sync {
    /// The project's features. An `Err` means the setting couldn't be read;
    /// no caller reads that as off, since work would then go where the
    /// project didn't choose.
    async fn features(&self, project_id: &str) -> Result<ProjectFeatures, String>;
}

/// One project's last answer, and how many lookups have finished for it.
#[derive(Default)]
struct Slot {
    finished: AtomicU64,
    kept: tokio::sync::Mutex<Kept>,
}

#[derive(Default)]
struct Kept {
    /// The latest lookup's answer, as given to the calls that waited on it.
    latest: Option<(Result<ProjectFeatures, String>, Instant)>,
    /// The latest answer the control plane gave, and when it was asked.
    last_good: Option<(ProjectFeatures, Instant)>,
}

/// A source that keeps each project's answer for a while and asks the control
/// plane once for any number of calls that miss together. A failure is shared
/// with the calls that waited on it, so a burst during an outage costs one
/// lookup, but it isn't kept for later calls: the next call asks again, as the
/// runtime-limits lookup does. While the last good answer is younger than
/// [`PROJECT_FEATURES_LAST_GOOD`], a failed lookup is answered with it.
pub struct CachedProjectFeatures {
    inner: Arc<dyn ProjectFeatureSource>,
    ttl: Duration,
    // Keyed by project id, which comes from an authenticated caller or an
    // instance that exists, so the map grows with real projects only.
    slots: Mutex<HashMap<String, Arc<Slot>>>,
}

impl CachedProjectFeatures {
    pub fn new(inner: Arc<dyn ProjectFeatureSource>, ttl: Duration) -> Self {
        Self {
            inner,
            ttl,
            slots: Mutex::new(HashMap::new()),
        }
    }

    fn slot(&self, project_id: &str) -> Arc<Slot> {
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        slots.entry(project_id.to_string()).or_default().clone()
    }
}

#[async_trait]
impl ProjectFeatureSource for CachedProjectFeatures {
    async fn features(&self, project_id: &str) -> Result<ProjectFeatures, String> {
        let slot = self.slot(project_id);
        let seen = slot.finished.load(Ordering::Acquire);
        let mut kept = slot.kept.lock().await;
        if let Some((answer, asked_at)) = kept.latest.as_ref() {
            // A lookup that finished while this call waited answers it too.
            let shared = slot.finished.load(Ordering::Acquire) != seen;
            let fresh = answer.is_ok() && asked_at.elapsed() < self.ttl;
            if shared || fresh {
                return answer.clone();
            }
        }
        let asked_at = Instant::now();
        let mut answer = self.inner.features(project_id).await;
        match &answer {
            Ok(features) => kept.last_good = Some((*features, asked_at)),
            Err(error) => {
                if let Some((features, good_at)) = kept
                    .last_good
                    .filter(|(_, good_at)| good_at.elapsed() < PROJECT_FEATURES_LAST_GOOD)
                {
                    tracing::warn!(
                        project_id,
                        %error,
                        age_ms = good_at.elapsed().as_millis() as u64,
                        "project features unreadable; answering with the last good answer"
                    );
                    // Not kept as fresh: the next call after the shared
                    // ones asks the control plane again.
                    answer = Ok(features);
                    kept.latest = Some((answer.clone(), good_at));
                    slot.finished.fetch_add(1, Ordering::Release);
                    return answer;
                }
            }
        }
        kept.latest = Some((answer.clone(), asked_at));
        slot.finished.fetch_add(1, Ordering::Release);
        answer
    }
}

static SOURCE: OnceLock<Arc<dyn ProjectFeatureSource>> = OnceLock::new();

/// Install the source the gateway and the instance leader ask. Without one,
/// as in a runtime with no control plane, no project has agent instances on;
/// a second install is ignored.
pub fn install_source(source: Arc<dyn ProjectFeatureSource>) {
    let _ = SOURCE.set(source);
}

/// The installed source, if any.
pub fn installed_source() -> Option<&'static Arc<dyn ProjectFeatureSource>> {
    SOURCE.get()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// Answers from a setting a test changes, after `delay`, counting lookups.
    struct Setting {
        on: Mutex<Result<bool, String>>,
        lookups: AtomicUsize,
        delay: Duration,
    }

    impl Setting {
        fn new(on: bool, delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                on: Mutex::new(Ok(on)),
                lookups: AtomicUsize::new(0),
                delay,
            })
        }

        fn set(&self, on: Result<bool, String>) {
            *self.on.lock().unwrap() = on;
        }

        fn lookups(&self) -> usize {
            self.lookups.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl ProjectFeatureSource for Setting {
        async fn features(&self, _: &str) -> Result<ProjectFeatures, String> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            let on = self.on.lock().unwrap().clone()?;
            Ok(ProjectFeatures {
                agent_instances: on,
            })
        }
    }

    async fn on(cached: &CachedProjectFeatures, project: &str) -> bool {
        cached.features(project).await.unwrap().agent_instances
    }

    #[test]
    fn a_missing_field_reads_off_and_unknown_fields_are_ignored() {
        let off: ProjectFeatures = serde_json::from_str("{}").unwrap();
        assert!(!off.agent_instances);
        let on: ProjectFeatures =
            serde_json::from_str(r#"{"agent_instances": true, "later_feature": true}"#).unwrap();
        assert!(on.agent_instances);
    }

    #[tokio::test(start_paused = true)]
    async fn a_changed_setting_is_followed_after_the_cache_expires() {
        let setting = Setting::new(true, Duration::ZERO);
        let cached = CachedProjectFeatures::new(setting.clone(), PROJECT_FEATURES_TTL);
        assert!(on(&cached, "p").await);

        // Turned off: calls inside the TTL may still read on, as a change
        // within the propagation bound may follow either value.
        setting.set(Ok(false));
        tokio::time::advance(PROJECT_FEATURES_TTL - Duration::from_millis(1)).await;
        assert!(on(&cached, "p").await);
        assert_eq!(setting.lookups(), 1);

        // Past the TTL, every call follows the new value.
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!on(&cached, "p").await);
        assert_eq!(setting.lookups(), 2);

        // And back on, the same way.
        setting.set(Ok(true));
        tokio::time::advance(PROJECT_FEATURES_TTL).await;
        assert!(on(&cached, "p").await);

        // The TTL plus a lookup and a leader's sweep stays inside the 30
        // second bound.
        assert!(PROJECT_FEATURES_TTL + Duration::from_secs(5 + 1) < Duration::from_secs(30));
    }

    // INST-53, INST-81: a lookup that fails is answered with the last answer
    // the control plane gave, for as long as a change may take to be
    // followed anyway, so a short control-plane outage refuses no call. Past
    // that, the setting is unreadable.
    #[tokio::test(start_paused = true)]
    async fn a_short_outage_is_answered_with_the_last_good_answer() {
        let setting = Setting::new(true, Duration::ZERO);
        let cached = CachedProjectFeatures::new(setting.clone(), PROJECT_FEATURES_TTL);
        assert!(on(&cached, "p").await);

        setting.set(Err("control plane down".into()));
        tokio::time::advance(PROJECT_FEATURES_TTL).await;
        assert!(on(&cached, "p").await, "inside the bound, the last answer");
        tokio::time::advance(
            PROJECT_FEATURES_LAST_GOOD - PROJECT_FEATURES_TTL - Duration::from_millis(1),
        )
        .await;
        assert!(on(&cached, "p").await);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(
            cached.features("p").await.is_err(),
            "past the bound, the setting is unreadable"
        );

        // An answer of off is kept the same way, and a project never read
        // has nothing to fall back on.
        setting.set(Ok(false));
        assert!(!on(&cached, "p").await);
        setting.set(Err("control plane down".into()));
        tokio::time::advance(PROJECT_FEATURES_TTL).await;
        assert!(!on(&cached, "p").await);
        assert!(cached.features("q").await.is_err());

        // A stale answer, a lookup and a leader's sweep stay inside the 30
        // second bound a change may take to be followed.
        assert!(PROJECT_FEATURES_LAST_GOOD + Duration::from_secs(5 + 3) <= Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_misses_ask_once() {
        let setting = Setting::new(true, Duration::from_millis(200));
        let cached = Arc::new(CachedProjectFeatures::new(
            setting.clone(),
            PROJECT_FEATURES_TTL,
        ));
        let calls: Vec<_> = (0..20)
            .map(|_| {
                let cached = cached.clone();
                tokio::spawn(async move { on(&cached, "p").await })
            })
            .collect();
        for call in calls {
            assert!(call.await.unwrap());
        }
        assert_eq!(setting.lookups(), 1);
        // Another project is its own lookup.
        assert!(on(&cached, "q").await);
        assert_eq!(setting.lookups(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_is_shared_with_waiting_calls_but_not_kept() {
        let setting = Setting::new(true, Duration::from_millis(200));
        setting.set(Err("control plane down".into()));
        let cached = Arc::new(CachedProjectFeatures::new(
            setting.clone(),
            PROJECT_FEATURES_TTL,
        ));
        let calls: Vec<_> = (0..10)
            .map(|_| {
                let cached = cached.clone();
                tokio::spawn(async move { cached.features("p").await })
            })
            .collect();
        for call in calls {
            assert!(call.await.unwrap().is_err());
        }
        assert_eq!(setting.lookups(), 1);

        // The next call asks again, and once the control plane answers, the
        // answer is kept.
        setting.set(Ok(true));
        assert!(on(&cached, "p").await);
        assert!(on(&cached, "p").await);
        assert_eq!(setting.lookups(), 2);
    }
}
