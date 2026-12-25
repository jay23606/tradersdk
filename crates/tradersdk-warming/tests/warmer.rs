//! The warmer against a local server and against pings that only count.

use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tradersdk_bithumb::BithumbTrader;
use tradersdk_bybit::BybitTrader;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_testkit::{Answer, MockHttp, MockWs};
use tradersdk_warming::{CircuitBreakerConfig, Warmer, KEEP_ALIVE};

const TIMEOUT: Duration = Duration::from_secs(5);

/// A ping that counts its calls and succeeds while `up` is true.
struct Line {
    calls: Arc<AtomicUsize>,
    up: Arc<AtomicBool>,
}

impl Line {
    fn new(up: bool) -> Self {
        Self {
            calls: Arc::default(),
            up: Arc::new(AtomicBool::new(up)),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn add(&self, warmer: Warmer, name: &str) -> Warmer {
        let (calls, up) = (self.calls.clone(), self.up.clone());
        warmer.target(name, move || {
            calls.fetch_add(1, Ordering::SeqCst);
            let up = up.load(Ordering::SeqCst);
            async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                up.then_some(Some(1)).ok_or_else(|| "down".to_string())
            }
        })
    }
}

/// A server that tells the time as Bybit does.
async fn bybit_clock() -> MockHttp {
    let server = MockHttp::start().await.keep_alive();
    let time = json!({"retCode": 0, "retMsg": "OK", "time": 1_700_000_000_123_i64,
        "result": {"timeSecond": "1700000000", "timeNano": "1700000000123456789"}});
    server.on("GET", "/v5/market/time", Answer::json(time));
    server
}

#[tokio::test]
async fn the_first_ping_opens_the_order_connection() {
    let server = bybit_clock().await;
    let orders = MockWs::start(|frame| match frame["op"].as_str() {
        Some("auth") => vec![json!({"retCode": 0, "retMsg": "OK", "op": "auth"})],
        _ => Vec::new(),
    })
    .await;
    let config = || {
        let config = ExchangeConfig::new(MarketType::Swap);
        config.http_host(server.url()).ws_host(orders.url())
    };
    let public = BybitTrader::with_config(config()).unwrap();
    let account = config().credentials(Credentials::new("key", "secret"));
    let account = BybitTrader::with_config(account).unwrap();
    let warmer = Warmer::new(TIMEOUT)
        .exchange("without a key", Arc::new(public))
        .exchange("bybit", Arc::new(account));
    for _ in 0..3 {
        assert!(warmer.warm_all().await.iter().all(|ping| ping.success));
    }
    orders
        .until("the sign-in", |orders| orders.frames().len() == 1)
        .await;
    assert_eq!(orders.connections().len(), 1);
}

#[tokio::test]
async fn a_ping_keeps_the_connection_of_the_adapter() {
    let server = bybit_clock().await;
    let config = ExchangeConfig::new(MarketType::Swap).http_host(server.url());
    let bybit: Arc<dyn Exchange> = Arc::new(BybitTrader::with_config(config).unwrap());
    let warmer = Warmer::new(TIMEOUT).exchange("bybit", bybit.clone());

    let ping = warmer.warm("bybit").await.unwrap();
    assert!(ping.success, "{ping:?}");
    assert_eq!(ping.server_time_us, Some(1_700_000_000_123_456));
    // Any request of the adapter: the server has no answer to this one.
    assert!(bybit.load_instruments().await.is_err());

    let requests = server.requests();
    assert!(requests.len() >= 2);
    assert!(requests.last().unwrap().path != "/v5/market/time");
    for request in &requests {
        assert_eq!(
            request.connection, requests[0].connection,
            "{}",
            request.path
        );
    }
    assert!(warmer.warm("okx").await.is_none(), "it was not added");
}

#[tokio::test]
async fn an_exchange_without_a_clock_is_kept_open_too() {
    let server = MockHttp::start().await.keep_alive();
    let markets = json!([{"market": "KRW-BTC", "korean_name": "", "english_name": "Bitcoin"}]);
    server.on("GET", "/v1/market/all", Answer::json(markets));
    let config = ExchangeConfig::new(MarketType::Spot).http_host(server.url());
    let bithumb: Arc<dyn Exchange> = Arc::new(BithumbTrader::with_config(config).unwrap());
    let warmer = Warmer::new(TIMEOUT).exchange("bithumb", bithumb);

    for _ in 0..2 {
        let ping = warmer.warm("bithumb").await.unwrap();
        assert!(ping.success, "{ping:?}");
        assert_eq!(ping.server_time_us, None);
    }
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].connection, requests[1].connection);
}

#[tokio::test(start_paused = true)]
async fn pings_go_on_until_the_value_is_dropped() {
    let line = Line::new(true);
    let warmer = line.add(Warmer::new(TIMEOUT), "a");
    let warm = warmer.keep_alive(KEEP_ALIVE);
    tokio::time::sleep(KEEP_ALIVE * 3 + Duration::from_secs(1)).await;
    assert_eq!(line.calls(), 4, "one at once and one after every pause");
    drop(warm);
    tokio::time::sleep(KEEP_ALIVE * 3).await;
    assert_eq!(line.calls(), 4);
}

#[tokio::test(start_paused = true)]
async fn all_connections_are_pinged_at_the_same_time() {
    let lines = [Line::new(true), Line::new(false), Line::new(true)];
    let mut warmer = Warmer::new(TIMEOUT);
    for (line, name) in lines.iter().zip(["a", "b", "c"]) {
        warmer = line.add(warmer, name);
    }
    let start = tokio::time::Instant::now();
    let pings = warmer.warm_all().await;
    assert_eq!(start.elapsed().as_millis(), 100, "not one after another");
    let found: Vec<_> = pings
        .iter()
        .map(|ping| (ping.exchange.as_str(), ping.success))
        .collect();
    assert_eq!(found, [("a", true), ("b", false), ("c", true)]);
    assert_eq!(pings[1].error_message.as_deref(), Some("down"));

    let health = warmer.health();
    assert_eq!(health.total_exchanges, 3);
    assert_eq!(health.healthy_exchanges, 2);
    assert_eq!(health.unhealthy_exchanges, 1);
}

#[tokio::test(start_paused = true)]
async fn an_open_breaker_sends_nothing_and_closes_after_a_good_probe() {
    let line = Line::new(false);
    let config = CircuitBreakerConfig {
        failure_threshold: 2,
        open_for: Duration::from_secs(3),
        probe_every: Duration::from_secs(2),
    };
    let warmer = line.add(Warmer::new(TIMEOUT).with_circuit_breaker(config), "a");
    let ping = || async { warmer.warm("a").await.unwrap() };
    let after = |seconds| tokio::time::sleep(Duration::from_secs(seconds));
    for _ in 0..4 {
        assert!(!ping().await.success);
    }
    assert_eq!(line.calls(), 2, "two failures open the breaker");
    let blocked = ping().await;
    assert_eq!(blocked.latency_us, 0);
    assert!(blocked.error_message.unwrap().contains("circuit breaker"));

    after(3).await;
    ping().await;
    ping().await;
    assert_eq!(line.calls(), 3, "a failed probe blocks again");
    let metrics = warmer.metrics().remove(0);
    assert!(metrics.circuit_breaker_open);
    assert_eq!(metrics.total_queries, 3, "a blocked ping is not counted");
    assert_eq!(metrics.consecutive_failures, 3);
    assert_eq!(warmer.health().circuit_breakers_open, 1);

    after(2).await;
    line.up.store(true, Ordering::SeqCst);
    assert!(ping().await.success);
    assert!(ping().await.success, "the breaker is closed");
    assert_eq!(warmer.health().circuit_breakers_open, 0);
}

#[tokio::test(start_paused = true)]
async fn metrics_count_answers_and_their_latency() {
    let line = Line::new(true);
    let warmer = line.add(Warmer::new(TIMEOUT), "a");
    let empty = warmer.metrics().remove(0);
    assert_eq!((empty.total_queries, empty.health_score), (0, 0.0));

    warmer.warm("a").await.unwrap();
    let good = warmer.metrics().remove(0);
    assert_eq!(good.average_latency_us, 100_000);
    assert_eq!(good.health_score, 98.0, "two points for 100 ms of latency");
    assert!(good.last_success_us.is_some());

    line.up.store(false, Ordering::SeqCst);
    warmer.warm("a").await.unwrap();
    let mixed = warmer.metrics().remove(0);
    assert_eq!((mixed.successful_queries, mixed.failed_queries), (1, 1));
    assert_eq!(mixed.average_latency_us, 100_000, "successes only");
    assert_eq!(mixed.last_error.as_deref(), Some("down"));
    assert_eq!(mixed.health_score, 63.0);

    tokio::time::sleep(Duration::from_secs(31)).await;
    assert_eq!(warmer.metrics()[0].health_score, 53.0, "no longer recent");
}

#[tokio::test(start_paused = true)]
async fn a_ping_without_an_answer_ends_in_time() {
    let warmer = Warmer::new(TIMEOUT).target("a", std::future::pending);
    let ping = warmer.warm("a").await.unwrap();
    assert!(!ping.success);
    assert_eq!(ping.latency_us, 5_000_000);
    assert_eq!(ping.error_message.as_deref(), Some("no answer in 5s"));
}

#[tokio::test(start_paused = true)]
async fn a_name_given_again_replaces_the_connection() {
    let (old, new) = (Line::new(true), Line::new(true));
    let warmer = new.add(old.add(Warmer::new(TIMEOUT), "a"), "a");
    warmer.warm_all().await;
    assert_eq!((old.calls(), new.calls()), (0, 1));
}
