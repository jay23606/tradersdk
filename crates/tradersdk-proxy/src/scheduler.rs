//! Requests on a schedule, each through the next proxy.
//!
//! A background task starts a request after every pause. A request runs in its
//! own task, so a slow proxy does not delay the next one.

use std::future::Future;
use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use rand::Rng;
use serde::Serialize;
use tokio::sync::{mpsc, Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::proxy_manager::ProxyManager;

/// The shortest pause between requests.
const SHORTEST_PAUSE: Duration = Duration::from_millis(1);

/// Outcome of a single scheduled request.
#[derive(Debug)]
pub enum RequestResult<T> {
    /// The fetch function returned successfully.
    Success(T),
    /// The fetch function failed or panicked, or there is no proxy.
    Error(String),
}

/// Statistics snapshot for a running (or stopped) scheduler.
#[derive(Debug, Clone, Serialize)]
pub struct SchedulerStats {
    pub running: bool,
    pub interval_us: u64,
    pub jitter_us: u64,
    /// Requests in flight, and results the receiver has no room for yet.
    pub active_tasks: usize,
}

/// Configuration for [`RequestScheduler`].
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Pause between the starts of two requests.
    pub interval: Duration,
    /// A random time up to this one is added to every pause.
    pub jitter: Duration,
    /// How many requests may run at the same time, at least one.
    pub max_workers: usize,
}

/// Starts a request after every pause and sends the results to a channel.
///
/// Generic over `T` -- the value type returned by the user-supplied fetch
/// function.
pub struct RequestScheduler<T: Send + 'static> {
    config: SchedulerConfig,
    proxy_manager: Arc<Mutex<ProxyManager>>,
    workers: Arc<Semaphore>,
    timer: std::sync::Mutex<Option<Timer<T>>>,
}

/// The background task that starts requests.
struct Timer<T> {
    task: JoinHandle<()>,
    results: mpsc::WeakSender<RequestResult<T>>,
}

impl<T> Timer<T> {
    fn is_running(&self) -> bool {
        // The task holds a sender while it runs. It ends soon after the
        // receiver is gone.
        let results = self.results.upgrade();
        !self.task.is_finished() && results.is_some_and(|results| !results.is_closed())
    }
}

impl<T: Send + 'static> RequestScheduler<T> {
    /// Create a new scheduler.
    ///
    /// The scheduler does **not** start automatically -- call [`start`](Self::start).
    pub fn new(mut config: SchedulerConfig, proxy_manager: Arc<Mutex<ProxyManager>>) -> Self {
        config.max_workers = config.max_workers.clamp(1, Semaphore::MAX_PERMITS);
        Self {
            workers: Arc::new(Semaphore::new(config.max_workers)),
            config,
            proxy_manager,
            timer: std::sync::Mutex::new(None),
        }
    }

    /// Start the scheduler. After every pause it takes a proxy and calls
    /// `fetch(proxy)`. The results come from the returned receiver.
    ///
    /// Requests stop after [`stop`](Self::stop) or when the receiver is
    /// dropped, not when the scheduler is dropped. A receiver that is not read
    /// slows them down: a request keeps its place among `max_workers` until its
    /// result is taken over by the channel.
    ///
    /// Returns `None` if the scheduler is running already.
    pub fn start<F, Fut>(&self, fetch: F) -> Option<mpsc::Receiver<RequestResult<T>>>
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, String>> + Send + 'static,
    {
        let mut timer = self.timer();
        if timer.as_ref().is_some_and(Timer::is_running) {
            return None;
        }
        if let Some(old) = timer.take() {
            old.task.abort();
        }
        let (tx, rx) = mpsc::channel(self.config.max_workers);
        let results = tx.downgrade();
        let config = self.config.clone();
        let proxies = Arc::clone(&self.proxy_manager);
        let workers = Arc::clone(&self.workers);
        let task = tokio::spawn(run(config, proxies, workers, Arc::new(fetch), tx));
        *timer = Some(Timer { task, results });
        info!("request scheduler started");
        Some(rx)
    }

    /// Stop the scheduler. No request starts after this call. Requests in
    /// flight go on, and their results still come from the receiver.
    pub fn stop(&self) {
        if let Some(timer) = self.timer().take() {
            timer.task.abort();
            info!("request scheduler stopped");
        }
    }

    /// Whether requests are being started.
    pub fn is_running(&self) -> bool {
        self.timer().as_ref().is_some_and(Timer::is_running)
    }

    /// Return a snapshot of scheduler statistics.
    pub fn stats(&self) -> SchedulerStats {
        let micros = |time: Duration| u64::try_from(time.as_micros()).unwrap_or(u64::MAX);
        SchedulerStats {
            running: self.is_running(),
            interval_us: micros(self.config.interval),
            jitter_us: micros(self.config.jitter),
            active_tasks: self.config.max_workers - self.workers.available_permits(),
        }
    }

    fn timer(&self) -> MutexGuard<'_, Option<Timer<T>>> {
        self.timer.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Start requests until the receiver is dropped.
async fn run<T, F, Fut>(
    config: SchedulerConfig,
    proxies: Arc<Mutex<ProxyManager>>,
    workers: Arc<Semaphore>,
    fetch: Arc<F>,
    results: mpsc::Sender<RequestResult<T>>,
) where
    T: Send + 'static,
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, String>> + Send + 'static,
{
    loop {
        let jitter = rand::thread_rng().gen_range(Duration::ZERO..=config.jitter);
        let pause = config.interval.saturating_add(jitter).max(SHORTEST_PAUSE);
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = results.closed() => return,
        }
        let Ok(worker) = Arc::clone(&workers).try_acquire_owned() else {
            debug!("all workers are busy, no request this time");
            continue;
        };
        let proxy = proxies.lock().await.get_next_proxy();
        match proxy {
            Some(proxy) => {
                tokio::spawn(request(worker, Arc::clone(&fetch), proxy, results.clone()));
            }
            None => {
                let error = RequestResult::Error("No proxies available".into());
                if results.send(error).await.is_err() {
                    return;
                }
            }
        }
    }
}

/// One request. The worker is free again when this ends, whatever happens.
async fn request<T, F, Fut>(
    _worker: OwnedSemaphorePermit,
    fetch: Arc<F>,
    proxy: String,
    results: mpsc::Sender<RequestResult<T>>,
) where
    T: Send + 'static,
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, String>> + Send + 'static,
{
    // In a task of its own, so that a panic becomes a result.
    let result = match tokio::spawn(async move { fetch(proxy).await }).await {
        Ok(Ok(value)) => RequestResult::Success(value),
        Ok(Err(error)) => RequestResult::Error(error),
        Err(_) => {
            warn!("a request panicked");
            RequestResult::Error("The request panicked".into())
        }
    };
    // Without a receiver nobody needs the result.
    let _ = results.send(result).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const SECOND: Duration = Duration::from_secs(1);

    fn scheduler(proxies: &[&str], max_workers: usize) -> RequestScheduler<String> {
        let proxies = proxies.iter().map(|proxy| proxy.to_string()).collect();
        let proxies = ProxyManager::new(proxies, Duration::ZERO, false);
        let config = SchedulerConfig {
            interval: SECOND,
            jitter: Duration::ZERO,
            max_workers,
        };
        RequestScheduler::new(config, Arc::new(Mutex::new(proxies)))
    }

    const PROXY: &[&str] = &["http:a:1:u:p:enabled"];

    /// A counter and a fetch function that counts its calls.
    fn counted() -> (
        Arc<AtomicUsize>,
        impl Fn(String) -> std::future::Ready<Result<String, String>> + Send + Sync + 'static,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let fetch = move |proxy| {
            counter.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(proxy))
        };
        (calls, fetch)
    }

    /// Reads results in the background, so that the channel is never full.
    fn drain(mut results: mpsc::Receiver<RequestResult<String>>) -> JoinHandle<()> {
        tokio::spawn(async move { while results.recv().await.is_some() {} })
    }

    #[tokio::test(start_paused = true)]
    async fn results_and_errors_come_from_the_receiver() {
        let scheduler = scheduler(PROXY, 2);
        assert!(!scheduler.is_running());
        let mut results = scheduler.start(|proxy| async move { Ok(proxy) }).unwrap();
        assert!(scheduler.is_running());
        let first = results.recv().await.unwrap();
        assert!(matches!(first, RequestResult::Success(proxy) if proxy == PROXY[0]));
        scheduler.stop();
        assert!(!scheduler.is_running());

        let mut results = scheduler
            .start(|_| async { Err("refused".to_string()) })
            .unwrap();
        let first = results.recv().await.unwrap();
        assert!(matches!(first, RequestResult::Error(error) if error == "refused"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pool_without_proxies_is_an_error() {
        let mut results = scheduler(&[], 1)
            .start(|proxy| async move { Ok(proxy) })
            .unwrap();
        for _ in 0..3 {
            let result = results.recv().await.unwrap();
            assert!(matches!(result, RequestResult::Error(error) if error.contains("proxies")));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stop_and_start_leave_one_timer() {
        let scheduler = scheduler(PROXY, 4);
        let (calls, fetch) = counted();
        let fetch = Arc::new(fetch);
        for _ in 0..5 {
            let fetch = fetch.clone();
            drain(scheduler.start(move |proxy| fetch(proxy)).unwrap());
            scheduler.stop();
        }
        drain(scheduler.start(move |proxy| fetch(proxy)).unwrap());
        tokio::time::sleep(SECOND * 10 + SECOND / 2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 10, "one request a second");
        scheduler.stop();
        tokio::time::sleep(SECOND * 10).await;
        assert_eq!(calls.load(Ordering::SeqCst), 10);
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_start_changes_nothing() {
        let scheduler = scheduler(PROXY, 4);
        let (calls, fetch) = counted();
        drain(scheduler.start(fetch).unwrap());
        let (other_calls, other) = counted();
        assert!(scheduler.start(other).is_none());
        tokio::time::sleep(SECOND * 3 + SECOND / 2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(other_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn requests_end_when_the_receiver_is_dropped() {
        let scheduler = scheduler(PROXY, 4);
        let (calls, fetch) = counted();
        let results = scheduler.start(fetch).unwrap();
        tokio::time::sleep(SECOND * 3 + SECOND / 2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        drop(results);
        assert!(!scheduler.is_running());
        tokio::time::sleep(SECOND * 10).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let (calls, fetch) = counted();
        drain(scheduler.start(fetch).expect("it can start again"));
        tokio::time::sleep(SECOND * 2 + SECOND / 2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_panic_is_a_result_and_frees_its_worker() {
        let scheduler = scheduler(PROXY, 2);
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let fetch = move |proxy: String| {
            let call = counter.fetch_add(1, Ordering::SeqCst);
            // Before the first await and after it.
            assert!(call != 0, "a planted panic");
            async move {
                tokio::task::yield_now().await;
                assert!(call > 3, "a planted panic");
                Ok(proxy)
            }
        };
        let mut results = scheduler.start(fetch).unwrap();
        for _ in 0..4 {
            let result = results.recv().await.unwrap();
            assert!(matches!(result, RequestResult::Error(error) if error.contains("panicked")));
        }
        let fifth = results.recv().await.unwrap();
        assert!(matches!(fifth, RequestResult::Success(_)));
        tokio::task::yield_now().await;
        assert_eq!(scheduler.stats().active_tasks, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn no_more_requests_than_workers() {
        let scheduler = scheduler(PROXY, 2);
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let fetch = move |proxy| {
            counter.fetch_add(1, Ordering::SeqCst);
            async move {
                tokio::time::sleep(SECOND * 100).await;
                Ok(proxy)
            }
        };
        let _results = scheduler.start(fetch).unwrap();
        tokio::time::sleep(SECOND * 50).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let stats = scheduler.stats();
        assert!(stats.running);
        assert_eq!((stats.active_tasks, stats.interval_us), (2, 1_000_000));
    }
}
