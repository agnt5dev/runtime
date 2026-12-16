//! The runtime's dedicated thread pools.
//!
//! A commit waits for whichever thread is free to run it next. When the
//! commit path shares threads with supply streams, archiving and telemetry,
//! a busy moment in that work delays commits even though the disk is idle.
//! So the commit path (group commit, replication send and ack, and the
//! journal writes under them) runs on its own tokio runtime, and background
//! work runs on a second, smaller one that can use at most its own threads.
//! Everything else, including the gRPC and HTTP servers, stays on the
//! process's main runtime.
//!
//! Work crosses between runtimes only through a [`tokio::task::JoinHandle`]
//! or a channel, which tokio wakes correctly across runtimes. Inside a task,
//! `tokio::spawn` and `spawn_blocking` use the runtime the task runs on, so
//! work started from the commit path stays on the hot runtime, including the
//! blocking pool its RocksDB writes use.
//!
//! The binary installs the pools once at startup. Until it does, and in tests
//! and binaries that never do, every helper here runs work on the caller's
//! own runtime, which is how the code behaved before the pools existed.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::runtime::{Builder, EnterGuard, Handle, Runtime};
use tokio::task::JoinHandle;
use tonic::server::NamedService;
use tower::Service;

/// Name prefix of the hot runtime's threads, so profiles show them apart.
pub const HOT_THREAD_PREFIX: &str = "agnt5-hot-";
/// Name prefix of the background runtime's threads.
pub const BACKGROUND_THREAD_PREFIX: &str = "agnt5-bg-";
/// Worker threads of the hot runtime.
pub const HOT_THREADS_ENV: &str = "AGNT5_RUNTIME_HOT_THREADS";
/// Worker threads of the background runtime.
pub const BACKGROUND_THREADS_ENV: &str = "AGNT5_RUNTIME_BACKGROUND_THREADS";
/// The commit path mostly waits on the network and the disk, and its journal
/// writes run on the blocking pool, so it needs few workers. Two lets a
/// leader's commit and a follower's ack make progress at the same moment.
pub const DEFAULT_HOT_THREADS: usize = 2;
/// Background work is throughput work. Two workers cap it at half of a
/// 4-core node, leaving the rest for the main runtime and the hot path.
pub const DEFAULT_BACKGROUND_THREADS: usize = 2;

static INSTALLED: OnceLock<InstalledPools> = OnceLock::new();

struct InstalledPools {
    hot: Handle,
    background: Handle,
}

thread_local! {
    static ON_HOT_RUNTIME: Cell<bool> = const { Cell::new(false) };
}

/// The two runtimes. Build them outside any async context, and shut them
/// down there too: tokio refuses to drop a runtime from inside another one.
pub struct ThreadPools {
    hot: Runtime,
    background: Runtime,
}

impl ThreadPools {
    /// Build the pools with the thread counts from the environment.
    pub fn from_env() -> std::io::Result<Self> {
        Self::build(
            threads_from_env(HOT_THREADS_ENV, DEFAULT_HOT_THREADS),
            threads_from_env(BACKGROUND_THREADS_ENV, DEFAULT_BACKGROUND_THREADS),
        )
    }

    pub fn build(hot_threads: usize, background_threads: usize) -> std::io::Result<Self> {
        Ok(Self {
            hot: build_runtime(HOT_THREAD_PREFIX, hot_threads, true)?,
            background: build_runtime(BACKGROUND_THREAD_PREFIX, background_threads, false)?,
        })
    }

    pub fn hot(&self) -> &Handle {
        self.hot.handle()
    }

    pub fn background(&self) -> &Handle {
        self.background.handle()
    }

    /// Make these the pools the helpers in this module use. Only the first
    /// call in a process takes effect; it returns whether this one did.
    pub fn install(&self) -> bool {
        INSTALLED
            .set(InstalledPools {
                hot: self.hot.handle().clone(),
                background: self.background.handle().clone(),
            })
            .is_ok()
    }

    /// Stop both runtimes within one shared bound. The hot runtime goes
    /// last so a journal write still in flight gets whatever time is left.
    pub fn shutdown_timeout(self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        self.background.shutdown_timeout(timeout);
        self.hot
            .shutdown_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

fn build_runtime(prefix: &'static str, threads: usize, hot: bool) -> std::io::Result<Runtime> {
    let next = Arc::new(AtomicUsize::new(0));
    Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .thread_name_fn(move || format!("{prefix}{}", next.fetch_add(1, Ordering::Relaxed)))
        // Blocking-pool threads run this too, so a journal write started from
        // the commit path also counts as being on the hot runtime.
        .on_thread_start(move || ON_HOT_RUNTIME.with(|on_hot| on_hot.set(hot)))
        .enable_all()
        .build()
}

/// Read a thread count, falling back to `default` when the variable is
/// unset, unparseable or zero.
pub fn threads_from_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|threads| *threads > 0)
        .unwrap_or(default)
}

/// Whether the calling thread belongs to the installed hot runtime.
pub fn on_hot_runtime() -> bool {
    ON_HOT_RUNTIME.with(Cell::get)
}

/// Spawn a commit-path task on the hot runtime.
pub fn spawn_hot<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match INSTALLED.get() {
        Some(pools) => pools.hot.spawn(future),
        None => tokio::spawn(future),
    }
}

/// Spawn a background task on the background runtime.
pub fn spawn_background<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match INSTALLED.get() {
        Some(pools) => pools.background.spawn(future),
        None => tokio::spawn(future),
    }
}

/// Make the background runtime current until the guard drops, so code that
/// calls `tokio::spawn` internally starts its tasks there. Only for
/// synchronous code: the guard is not `Send`, so it cannot be held across an
/// `.await` in a spawned task.
pub fn enter_background() -> Option<EnterGuard<'static>> {
    INSTALLED.get().map(|pools| pools.background.enter())
}

/// The hot runtime stopped before the work could finish, which only happens
/// while the process shuts down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HotRuntimeStopped;

impl std::fmt::Display for HotRuntimeStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the hot-path runtime has stopped")
    }
}

impl std::error::Error for HotRuntimeStopped {}

/// Run `future` on the hot runtime and wait for it.
///
/// Dropping the returned future aborts the work at its next await point,
/// exactly as dropping `future` itself would, so callers keep their
/// cancellation behaviour. A panic in the work resumes in the caller.
pub async fn run_on_hot<F>(future: F) -> Result<F::Output, HotRuntimeStopped>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let Some(pools) = INSTALLED.get() else {
        return Ok(future.await);
    };
    if on_hot_runtime() {
        return Ok(future.await);
    }
    let mut task = AbortOnDrop(pools.hot.spawn(future));
    match (&mut task.0).await {
        Ok(output) => Ok(output),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => Err(HotRuntimeStopped),
    }
}

struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runs the listed gRPC methods of a service on the hot runtime.
///
/// The server that accepted the call keeps the connection; only the handler
/// of a listed method moves. Every other method runs where it always did.
#[derive(Clone)]
pub struct OnHotRuntime<S> {
    inner: S,
    methods: &'static [&'static str],
}

impl<S> OnHotRuntime<S> {
    /// `methods` are bare method names, such as `"Store"`.
    pub fn new(inner: S, methods: &'static [&'static str]) -> Self {
        Self { inner, methods }
    }
}

impl<S: NamedService> NamedService for OnHotRuntime<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for OnHotRuntime<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>>
        + NamedService
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default + Send + 'static,
{
    type Response = http::Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future {
        // Keep the service that was polled ready, and leave a clone behind.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let hot = grpc_method(request.uri().path(), S::NAME)
            .is_some_and(|method| self.methods.contains(&method));
        if !hot {
            return Box::pin(inner.call(request));
        }
        Box::pin(async move {
            match run_on_hot(async move { inner.call(request).await }).await {
                Ok(result) => result,
                Err(stopped) => Ok(tonic::Status::unavailable(stopped.to_string()).into_http()),
            }
        })
    }
}

/// The method of a `/<service>/<method>` path, if it belongs to `service`.
fn grpc_method<'a>(path: &'a str, service: &str) -> Option<&'a str> {
    path.strip_prefix('/')?
        .strip_prefix(service)?
        .strip_prefix('/')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thread_counts_fall_back_on_missing_or_bad_values() {
        let name = "AGNT5_TEST_THREAD_POOLS_COUNT";
        std::env::remove_var(name);
        assert_eq!(threads_from_env(name, 3), 3);
        std::env::set_var(name, "0");
        assert_eq!(threads_from_env(name, 3), 3);
        std::env::set_var(name, "many");
        assert_eq!(threads_from_env(name, 3), 3);
        std::env::set_var(name, " 5 ");
        assert_eq!(threads_from_env(name, 3), 5);
        std::env::remove_var(name);
    }

    #[test]
    fn pools_name_their_threads_and_mark_only_the_hot_one() {
        let pools = ThreadPools::build(1, 1).expect("build pools");
        let (hot_name, hot_flag) = pools
            .hot()
            .block_on(pools.hot().spawn(async {
                (
                    std::thread::current().name().map(str::to_owned),
                    on_hot_runtime(),
                )
            }))
            .expect("hot task");
        assert!(hot_name.unwrap().starts_with(HOT_THREAD_PREFIX));
        assert!(hot_flag);

        let blocking_flag = pools
            .hot()
            .block_on(pools.hot().spawn_blocking(on_hot_runtime))
            .expect("hot blocking task");
        assert!(blocking_flag, "journal writes run on the hot blocking pool");

        let (bg_name, bg_flag) = pools
            .background()
            .block_on(pools.background().spawn(async {
                (
                    std::thread::current().name().map(str::to_owned),
                    on_hot_runtime(),
                )
            }))
            .expect("background task");
        assert!(bg_name.unwrap().starts_with(BACKGROUND_THREAD_PREFIX));
        assert!(!bg_flag);
        pools.shutdown_timeout(Duration::from_secs(1));
    }

    #[test]
    fn methods_match_only_their_own_service() {
        let service = "agnt5.engine.v1.ReplicationService";
        assert_eq!(
            grpc_method("/agnt5.engine.v1.ReplicationService/Store", service),
            Some("Store")
        );
        assert_eq!(
            grpc_method("/agnt5.engine.v1.ReplicationServiceX/Store", service),
            None
        );
        assert_eq!(
            grpc_method("/agnt5.engine.v1.EngineService/Store", service),
            None
        );
        assert_eq!(grpc_method("/", service), None);
    }

    #[tokio::test]
    async fn helpers_use_the_callers_runtime_until_pools_are_installed() {
        // This unit-test binary never installs pools, so other tests here keep
        // their own runtimes (and paused clocks).
        let caller = std::thread::current().id();
        let ran_on = run_on_hot(async { std::thread::current().id() })
            .await
            .expect("no pools installed");
        assert_eq!(ran_on, caller);
        assert!(!on_hot_runtime());
        assert!(enter_background().is_none());
    }
}
