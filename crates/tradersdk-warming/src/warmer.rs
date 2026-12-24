//! Pings exchanges through their adapters.

use crate::breaker::{Breaker, CircuitBreakerConfig};
use crate::types::{ConnectionMetrics, HealthSummary, Ping};
use futures_util::future::{join_all, BoxFuture, FutureExt};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{debug, info, warn};
use tradersdk_core::exchange::{Capability, Exchange};
use tradersdk_core::http::POOL_IDLE_TIMEOUT;
use tradersdk_core::utils::timestamp_us;

/// A pause between pings that keeps a connection of an adapter open: one ping
/// may fail and the next one is still in time.
pub const KEEP_ALIVE: Duration = Duration::from_secs(25);
const _: () = assert!(KEEP_ALIVE.as_secs() * 2 < POOL_IDLE_TIMEOUT.as_secs());

/// The shortest pause between pings.
const SHORTEST_PAUSE: Duration = Duration::from_secs(1);
/// A success within this time counts as recent.
const RECENT: Duration = Duration::from_secs(30);

type PingFn = Box<dyn Fn() -> BoxFuture<'static, Result<Option<i64>, String>> + Send + Sync>;

struct Target {
    name: String,
    ping: PingFn,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    breaker: Breaker,
    successes: u64,
    failures: u64,
    latency_sum_us: u64,
    last_success: Option<(Instant, i64)>,
    last_error: Option<String>,
}

/// Keeps connections of adapters open and measures them.
///
/// Orders go over a WebSocket where the adapter has one
/// ([`Exchange::connect_orders`]). The first ping has it opened, and the adapter
/// keeps it open by itself.
///
/// A ping is a request over HTTP through the adapter. It keeps open the
/// connection for the orders that go over HTTP and for everything else. This
/// holds for the host that answers with the time. An adapter that sends orders
/// to another host, and a second request at the same moment, still open a
/// connection of their own.
///
/// Clones share the connections and the metrics.
#[derive(Clone)]
pub struct Warmer {
    timeout: Duration,
    breaker: CircuitBreakerConfig,
    targets: Vec<Arc<Target>>,
}

impl fmt::Debug for Warmer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = self.targets.iter().map(|target| &target.name);
        f.debug_list().entries(names).finish()
    }
}

impl Warmer {
    /// A warmer without connections. A ping longer than `timeout` is a failure.
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            breaker: CircuitBreakerConfig::default(),
            targets: Vec::new(),
        }
    }

    /// Change the rules of the circuit breaker.
    pub fn with_circuit_breaker(mut self, config: CircuitBreakerConfig) -> Self {
        self.breaker = config;
        self
    }

    /// Add an adapter. The ping reads the time of the exchange. A name given
    /// before is replaced.
    pub fn exchange(self, name: impl Into<String>, exchange: Arc<dyn Exchange>) -> Self {
        let connect = AtomicBool::new(exchange.capabilities().has(Capability::ConnectOrders));
        self.target(name, move || {
            let exchange = exchange.clone();
            if connect.swap(false, Ordering::Relaxed) {
                tokio::spawn(connect_orders(exchange.clone()));
            }
            async move {
                let time_us = exchange.server_time_us().await;
                time_us.map(Some).map_err(|error| error.to_string())
            }
        })
    }

    /// Add a connection with its own request, for example of an adapter that
    /// has only the old trait. The request must go through the client whose
    /// connections are to stay open. It returns the time of the exchange in
    /// microseconds, if it reads one.
    pub fn target<F, Fut>(mut self, name: impl Into<String>, ping: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<i64>, String>> + Send + 'static,
    {
        let name = name.into();
        self.targets.retain(|target| target.name != name);
        self.targets.push(Arc::new(Target {
            name,
            ping: Box::new(move || ping().boxed()),
            state: Mutex::default(),
        }));
        self
    }

    /// Ping one connection. `None` for a name that was not added.
    pub async fn warm(&self, name: &str) -> Option<Ping> {
        let target = self.targets.iter().find(|target| target.name == name)?;
        Some(self.ping(target).await)
    }

    /// Ping all connections at the same time.
    pub async fn warm_all(&self) -> Vec<Ping> {
        join_all(self.targets.iter().map(|target| self.ping(target))).await
    }

    /// Ping all connections now and then again after every pause, until the
    /// returned value is dropped. [`KEEP_ALIVE`] suits the clients of the
    /// adapters. A pause under a second counts as a second.
    pub fn keep_alive(&self, pause: Duration) -> KeepAlive {
        let warmer = self.clone();
        KeepAlive(tokio::spawn(async move {
            let mut timer = tokio::time::interval(pause.max(SHORTEST_PAUSE));
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                timer.tick().await;
                warmer.warm_all().await;
            }
        }))
    }

    /// Metrics of every connection, in the order they were added.
    pub fn metrics(&self) -> Vec<ConnectionMetrics> {
        let now = Instant::now();
        let targets = self.targets.iter();
        targets.map(|target| target.metrics(now)).collect()
    }

    /// A summary over all connections.
    pub fn health(&self) -> HealthSummary {
        let metrics = self.metrics();
        let healthy = metrics.iter().filter(|row| row.health_score >= 50.0);
        let healthy_exchanges = healthy.count();
        let open = metrics.iter().filter(|row| row.circuit_breaker_open);
        let total: f64 = metrics.iter().map(|row| row.health_score).sum();
        HealthSummary {
            total_exchanges: metrics.len(),
            healthy_exchanges,
            unhealthy_exchanges: metrics.len() - healthy_exchanges,
            circuit_breakers_open: open.count(),
            average_health_score: total / metrics.len().max(1) as f64,
        }
    }

    async fn ping(&self, target: &Target) -> Ping {
        let start = Instant::now();
        if !target.lock().breaker.allow(&self.breaker, start) {
            debug!(exchange = %target.name, "circuit breaker is open, no ping");
            return target.result(Err("circuit breaker is open".into()), Duration::ZERO);
        }
        let answer = match tokio::time::timeout(self.timeout, (target.ping)()).await {
            Ok(answer) => answer,
            Err(_) => Err(format!("no answer in {:?}", self.timeout)),
        };
        let latency = start.elapsed();
        target.record(&self.breaker, &answer, latency);
        target.result(answer, latency)
    }
}

/// Not a part of the ping: a refused key says nothing about the connection that
/// the ping measures.
async fn connect_orders(exchange: Arc<dyn Exchange>) {
    if let Err(error) = exchange.connect_orders().await {
        debug!(exchange = exchange.name(), %error, "no order connection yet");
    }
}

/// Pings connections until it is dropped.
#[must_use = "the pings stop when this value is dropped"]
#[derive(Debug)]
pub struct KeepAlive(JoinHandle<()>);

impl Drop for KeepAlive {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn micros(time: Duration) -> u64 {
    u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
}

impl Target {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn result(&self, answer: Result<Option<i64>, String>, latency: Duration) -> Ping {
        let success = answer.is_ok();
        let (server_time_us, error_message) = match answer {
            Ok(time_us) => (time_us, None),
            Err(error) => (None, Some(error)),
        };
        Ping {
            exchange: self.name.clone(),
            success,
            server_time_us,
            latency_us: micros(latency),
            error_message,
        }
    }

    fn record(
        &self,
        config: &CircuitBreakerConfig,
        answer: &Result<Option<i64>, String>,
        latency: Duration,
    ) {
        let now = Instant::now();
        let mut state = self.lock();
        match answer {
            Ok(_) => {
                state.successes += 1;
                state.latency_sum_us = state.latency_sum_us.saturating_add(micros(latency));
                state.last_success = Some((now, timestamp_us()));
                state.last_error = None;
                if state.breaker.succeeded() {
                    info!(exchange = %self.name, "circuit breaker closed");
                }
            }
            Err(error) => {
                state.failures += 1;
                state.last_error = Some(error.clone());
                if state.breaker.failed(config, now) {
                    warn!(exchange = %self.name, %error, "circuit breaker opened");
                }
            }
        }
    }

    fn metrics(&self, now: Instant) -> ConnectionMetrics {
        let state = self.lock();
        let average_latency_us = state.latency_sum_us / state.successes.max(1);
        ConnectionMetrics {
            exchange: self.name.clone(),
            total_queries: state.successes + state.failures,
            successful_queries: state.successes,
            failed_queries: state.failures,
            average_latency_us,
            last_success_us: state.last_success.map(|(_, epoch_us)| epoch_us),
            last_error: state.last_error.clone(),
            health_score: state.health_score(average_latency_us, now),
            consecutive_failures: state.breaker.failures(),
            circuit_breaker_open: state.breaker.is_open(),
        }
    }
}

impl State {
    fn health_score(&self, average_latency_us: u64, now: Instant) -> f64 {
        if self.successes == 0 {
            return 0.0;
        }
        let total = self.successes + self.failures;
        let answered = 70.0 * self.successes as f64 / total as f64;
        // One point less for every 50 ms.
        let latency = (20.0 - average_latency_us as f64 / 50_000.0).max(0.0);
        let recent = self.last_success.map(|(at, _)| now.duration_since(at));
        let recent = if recent.is_some_and(|age| age <= RECENT) {
            10.0
        } else {
            0.0
        };
        let score = answered + latency + recent;
        if self.breaker.is_open() {
            score / 2.0
        } else {
            score
        }
    }
}
