use std::sync::Mutex;

use axum::body::Body;
use axum::http::HeaderMap;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use tradersdk_core::exchange::ExchangeError;
use tradersdk_core::models::{
    AccountBalance, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription,
    MarketType, OrderResult, OrderSide, OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::{ExchangeTrader, MarketDataStream};

use super::*;

const TOKEN: &str = "0123456789abcdef-test";

type Calls = Arc<Mutex<Vec<&'static str>>>;

/// Records every call that would change the state of an account.
struct MockTrader {
    changes: Calls,
}

impl MockTrader {
    fn change<T>(&self, call: &'static str) -> anyhow::Result<T> {
        self.changes.lock().unwrap().push(call);
        anyhow::bail!("{call} must not be called by a test")
    }
}

#[async_trait::async_trait]
impl ExchangeTrader for MockTrader {
    fn exchange_name(&self) -> &str {
        "mock"
    }

    fn market_type(&self) -> MarketType {
        MarketType::Swap
    }

    async fn test_connection(&self) -> anyhow::Result<bool> {
        Ok(true)
    }

    async fn get_server_time(&self) -> anyhow::Result<i64> {
        Ok(1)
    }

    async fn get_balance(&self) -> anyhow::Result<AccountBalance> {
        anyhow::bail!("no balance")
    }

    async fn get_current_price(&self, _symbol: &str) -> anyhow::Result<f64> {
        Ok(100.0)
    }

    async fn set_leverage(&self, _symbol: Option<&str>, _leverage: u32) -> anyhow::Result<bool> {
        self.change("set_leverage")
    }

    async fn execute_fast_entry(
        &self,
        _symbol: &str,
        _direction: &str,
        _usdt_amount: f64,
        _leverage: u32,
        _tp_percent: Option<f64>,
        _sl_percent: Option<f64>,
        _current_price: Option<f64>,
    ) -> anyhow::Result<OrderResult> {
        self.change("execute_fast_entry")
    }

    async fn place_market_order(
        &self,
        _symbol: &str,
        _side: OrderSide,
        _quantity: f64,
    ) -> anyhow::Result<OrderResult> {
        self.change("place_market_order")
    }

    async fn place_limit_order(
        &self,
        _symbol: &str,
        _side: OrderSide,
        _quantity: f64,
        _price: f64,
        _reduce_only: bool,
    ) -> anyhow::Result<OrderResult> {
        self.change("place_limit_order")
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> anyhow::Result<bool> {
        self.change("cancel_order")
    }

    async fn close_position(&self, _symbol: &str) -> anyhow::Result<OrderResult> {
        self.change("close_position")
    }
}

/// Sends these events to a subscription of `BTC-USDT` and stays open.
struct MockStream(Vec<MarketDataEvent>);

#[async_trait::async_trait]
impl MarketDataStream for MockStream {
    fn exchange_name(&self) -> &str {
        "mock"
    }

    fn market_type(&self) -> MarketType {
        MarketType::Swap
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> anyhow::Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        assert_eq!(subscription.symbols, ["BTC-USDT"]);
        let events: Vec<_> = self
            .0
            .iter()
            .filter(|event| match event {
                MarketDataEvent::Trade(_) => subscription.trades,
                MarketDataEvent::Book(_) => subscription.book,
                _ => true,
            })
            .cloned()
            .collect();
        let (sender, receiver) = mpsc::channel(buffer);
        let task = tokio::spawn(async move {
            for event in events {
                sender.send(event).await.unwrap();
            }
            sender.closed().await;
        });
        Ok((receiver, task))
    }
}

fn trade() -> MarketDataEvent {
    MarketDataEvent::Trade(PublicTrade {
        exchange: "mock".into(),
        symbol: "BTC-USDT".into(),
        trade_id: "7".into(),
        price: 100.5,
        quantity: 0.25,
        taker_side: TakerSide::Buy,
        ts_exchange_ms: 1,
        ts_local_ns: 2,
    })
}

fn book(kind: BookUpdateKind) -> MarketDataEvent {
    let level = |price, quantity| OrderbookLevel { price, quantity };
    MarketDataEvent::Book(BookUpdate {
        exchange: "mock".into(),
        symbol: "BTC-USDT".into(),
        kind,
        bids: vec![level(99.0, 1.0), level(100.0, 2.0)],
        asks: vec![level(101.0, 1.0)],
        first_seq: None,
        last_seq: None,
        prev_seq: None,
        ts_exchange_ms: 1,
        ts_local_ns: 2,
    })
}

fn app() -> (Router, Calls) {
    app_with(vec![trade(), book(BookUpdateKind::Snapshot)])
}

/// The server with a market stream that sends these events.
fn app_with(events: Vec<MarketDataEvent>) -> (Router, Calls) {
    let config: Config = serde_json::from_value(json!({ "bots": [
        { "name": "on", "exchange": "mock", "api_key": "k", "api_secret": "s", "enabled": true },
        { "name": "off", "exchange": "mock", "api_key": "k", "api_secret": "s" },
        { "name": "odd", "exchange": "mock", "market_type": "margin", "enabled": true },
    ]}))
    .unwrap();
    let calls = Calls::default();
    let changes = calls.clone();
    let state = AppState::with_factory(
        config,
        "config.json".into(),
        Box::new(move |_, _, _| {
            Ok(Arc::new(MockTrader {
                changes: changes.clone(),
            }))
        }),
    )
    .with_streams(Box::new(move |exchange, config, symbol| {
        assert_eq!(exchange, "mock");
        assert_eq!(config.market_type, MarketType::Swap);
        let events = events.clone();
        Box::pin(async move {
            if symbol == "NOPE" {
                return Err(ExchangeError::symbol_not_found("mock", &symbol));
            }
            let stream: Arc<dyn MarketDataStream> = Arc::new(MockStream(events));
            Ok((stream, "BTC-USDT".to_owned()))
        })
    }));
    (build_router(Arc::new(state), TOKEN.into()), calls)
}

async fn send(app: &Router, request: Request) -> (StatusCode, HeaderMap, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
    (parts.status, parts.headers, body)
}

fn get_request(path: &str, authorization: Option<&str>) -> Request {
    let mut request = axum::http::Request::get(path).header("origin", "https://example.com");
    if let Some(value) = authorization {
        request = request.header("authorization", value);
    }
    request.body(Body::empty()).unwrap()
}

fn test_request(body: Value) -> Request {
    axum::http::Request::post("/api/v1/exchanges/test")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn every_route_but_health_needs_the_token() {
    let (app, _) = app();
    let (status, ..) = send(&app, get_request("/api/v1/health", None)).await;
    assert_eq!(status, StatusCode::OK);

    for path in [
        "/api/v1/exchanges",
        "/api/v1/exchanges/methods",
        "/api/v1/exchanges/bots",
    ] {
        for wrong in [None, Some("Bearer wrong"), Some("Bearer "), Some(TOKEN)] {
            let (status, ..) = send(&app, get_request(path, wrong)).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path} {wrong:?}");
        }
        let right = format!("Bearer {TOKEN}");
        let (status, ..) = send(&app, get_request(path, Some(&right))).await;
        assert_eq!(status, StatusCode::OK, "{path}");
    }

    let mut request = test_request(json!({ "bot_name": "on" }));
    request.headers_mut().remove("authorization");
    let (status, ..) = send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_foreign_origin_gets_no_cors_headers() {
    let (app, _) = app();
    let right = format!("Bearer {TOKEN}");
    let (_, headers, _) = send(&app, get_request("/api/v1/exchanges/bots", Some(&right))).await;
    assert!(!headers
        .keys()
        .any(|name| name.as_str().starts_with("access-control-")));
}

#[tokio::test]
async fn the_full_test_set_changes_nothing_on_the_account() {
    let (app, calls) = app();
    let (status, _, body) = send(&app, test_request(json!({ "bot_name": "on" }))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["data"]["tests"].as_array().unwrap().len(),
        handlers::ADAPTER_METHODS.len()
    );
    assert_eq!(*calls.lock().unwrap(), Vec::<&str>::new());
}

async fn stream_tests(app: &Router, symbol: &str) -> Value {
    let methods = ["test_ws_orderbook", "test_ws_trades"];
    let body = json!({ "bot_name": "on", "symbol": symbol, "methods": methods });
    let (status, _, body) = send(app, test_request(body)).await;
    assert_eq!(status, StatusCode::OK);
    body["data"]["tests"].clone()
}

#[tokio::test]
async fn stream_tests_show_the_first_book_and_the_first_trade() {
    let delta = book(BookUpdateKind::Delta);
    let (app, _) = app_with(vec![delta, trade(), book(BookUpdateKind::Snapshot)]);
    let tests = stream_tests(&app, "BTCUSDT").await;
    assert_eq!(tests[0]["success"], true, "{tests}");
    assert_eq!(tests[0]["result"]["best_bid"], 100.0);
    assert_eq!(tests[0]["result"]["best_ask"], 101.0);
    assert_eq!(tests[0]["result"]["bid_levels"], 2);
    assert_eq!(tests[1]["success"], true, "{tests}");
    assert_eq!(tests[1]["result"]["trade_id"], "7");
    assert!(tests[1]["duration_us"].is_u64());
}

#[tokio::test(start_paused = true)]
async fn a_silent_stream_fails_its_tests() {
    let (app, _) = app_with(vec![book(BookUpdateKind::Delta)]);
    let tests = stream_tests(&app, "BTCUSDT").await;
    for (test, what) in [(&tests[0], "book"), (&tests[1], "trade")] {
        assert_eq!(test["success"], false);
        let error = test["error"].as_str().unwrap();
        assert_eq!(error, format!("no {what} of BTC-USDT in 10 seconds"));
    }
}

#[tokio::test]
async fn a_stream_test_of_an_unknown_symbol_fails() {
    let (app, _) = app();
    let tests = stream_tests(&app, "NOPE").await;
    assert_eq!(tests[0]["success"], false);
    assert!(tests[0]["error"].as_str().unwrap().contains("NOPE"));
}

#[tokio::test]
async fn an_unknown_method_is_refused() {
    let (app, calls) = app();
    let request = test_request(json!({ "bot_name": "on", "methods": ["set_leverage"] }));
    let (status, _, body) = send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("set_leverage"));
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn disabled_bots_are_hidden_and_not_tested() {
    let (app, _) = app();
    let right = format!("Bearer {TOKEN}");
    let (_, _, body) = send(&app, get_request("/api/v1/exchanges/bots", Some(&right))).await;
    let names: Vec<_> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|bot| bot["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["on", "odd"]);

    let (status, ..) = send(&app, test_request(json!({ "bot_name": "off" }))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn an_unknown_market_type_is_refused() {
    let (app, _) = app();
    let (status, _, body) = send(&app, test_request(json!({ "bot_name": "odd" }))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("margin"));
}

#[test]
fn a_short_token_is_refused() {
    assert!(ApiServer::new("127.0.0.1", 8085, "config.json", "short").is_err());
    assert!(ApiServer::new("127.0.0.1", 8085, "config.json", " ".repeat(32)).is_err());
    assert!(ApiServer::new("127.0.0.1", 8085, "config.json", TOKEN).is_ok());
}

#[test]
fn debug_of_the_config_hides_the_keys() {
    let config: Config = serde_json::from_value(json!({ "bots": [{
        "name": "on", "exchange": "mock",
        "api_key": "AAAA-key", "api_secret": "BBBB-secret", "api_passphrase": "CCCC-pass",
    }]}))
    .unwrap();
    let text = format!("{config:?}");
    for secret in ["AAAA", "BBBB", "CCCC"] {
        assert!(!text.contains(secret), "{text}");
    }
}
