//! The private stream, errors and what must not be logged.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tradersdk_bingx::BingxTrader;
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, Logs, MockHttp, MockWs};

const LISTEN_KEY: &str = "/openApi/user/auth/userDataStream";
const KEY: &str = "a-listen-key-nobody-may-see";

fn subscription(frame: &Value) -> Vec<Value> {
    match frame["reqType"].as_str() {
        Some("sub") => vec![json!({"id": frame["id"], "code": 0, "msg": "SUCCESS"})],
        _ => Vec::new(),
    }
}

async fn streaming(market: MarketType, testnet: bool) -> (MockHttp, MockWs, BingxTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    server.on("POST", LISTEN_KEY, Answer::json(json!({"listenKey": KEY})));
    let socket = MockWs::start(subscription).await;
    let mut config = config(&server, market).ws_host(socket.url());
    config.testnet = testnet;
    let bingx = BingxTrader::with_config(config).unwrap();
    (server, socket, bingx)
}

async fn next(stream: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(5), stream.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

/// The documented spot report: numbers and texts mixed.
fn spot_report() -> Value {
    json!({"code": 0, "dataType": "spot.executionReport", "data": {
        "e": "executionReport", "E": 1_798_085_001_000_i64, "s": "BTC-USDT",
        "S": "SELL", "o": "MARKET", "q": 0.05, "p": "47000.1", "x": "TRADE",
        "X": "FILLED", "i": 9, "l": "0.05", "z": 0.05, "L": "47000.1",
        "n": -0.0005, "N": "USDT", "T": 1_798_085_001_000_i64, "t": 77,
        "Z": "2350.005", "C": "mine-9", "m": false}})
}

/// Issue 58: spot reports were never asked for, and never read.
#[tokio::test]
async fn a_spot_report_is_an_order_and_its_fill() {
    let (_server, socket, bingx) = streaming(MarketType::Spot, false).await;
    let mut stream = bingx.account_events(16).await.unwrap();
    assert_eq!(socket.frames()[0]["dataType"], "spot.executionReport");
    assert_eq!(socket.connections(), [format!("/market?listenKey={KEY}")]);
    socket.push(spot_report());
    let AccountEvent::Order(order) = next(&mut stream).await else {
        panic!("an order first");
    };
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.filled, d("0.05"));
    assert_eq!(order.client_order_id.as_deref(), Some("mine-9"));
    let AccountEvent::Fill(fill) = next(&mut stream).await else {
        panic!("then its fill");
    };
    assert_eq!((fill.quantity, fill.price), (d("0.05"), d("47000.1")));
}

/// Issue 58: contract reports came on the spot host, which never sends them.
#[tokio::test]
async fn contract_reports_come_from_both_margins() {
    let (_server, socket, bingx) = streaming(MarketType::Swap, false).await;
    let mut stream = bingx.account_events(16).await.unwrap();
    let paths = socket.connections();
    assert_eq!(
        paths,
        [
            format!("/swap-market?listenKey={KEY}"),
            format!("/market?listenKey={KEY}")
        ]
    );
    socket.push_to(
        "/swap-market",
        json!({"e": "ORDER_TRADE_UPDATE", "E": 1_798_085_001_000_i64, "o": {
            "s": "BTC-USDT", "c": "mine-9", "i": 9, "S": "BUY", "o": "LIMIT",
            "q": "0.05", "p": "47000.1", "ap": "0", "x": "NEW", "X": "NEW", "z": "0"}}),
    );
    let AccountEvent::Order(order) = next(&mut stream).await else {
        panic!("an order");
    };
    assert_eq!(order.status, OrderStatus::New);
    assert_eq!(order.symbol, SWAP);
}

/// The demo environment has no coin margined stream.
#[tokio::test]
async fn the_demo_account_has_one_stream() {
    let (_server, socket, bingx) = streaming(MarketType::Swap, true).await;
    let _stream = bingx.account_events(16).await.unwrap();
    assert_eq!(socket.connections().len(), 1);
}

#[tokio::test]
async fn a_report_that_cannot_be_read_is_told() {
    let (_server, socket, bingx) = streaming(MarketType::Spot, false).await;
    let mut stream = bingx.account_events(16).await.unwrap();
    socket.push(json!({"data": {"e": "executionReport", "s": "BTC-USDT", "i": {}}}));
    assert!(matches!(
        next(&mut stream).await,
        AccountEvent::Unreadable(_)
    ));
}

/// Issue 58: BingX's heartbeat got no answer and it closed the connection.
#[tokio::test]
async fn a_ping_gets_its_pong() {
    let (_server, socket, bingx) = streaming(MarketType::Spot, false).await;
    let _stream = bingx.account_events(16).await.unwrap();
    socket.push(json!({"ping": "abc", "time": "2026-12-24T10:00:00"}));
    socket
        .until("a pong", |socket| {
            socket.frames().iter().any(|frame| frame["pong"] == "abc")
        })
        .await;
}

/// Issue 58: a lost or silent stream stayed lost.
#[tokio::test]
async fn a_lost_or_silent_stream_comes_back() {
    let (server, socket, bingx) = streaming(MarketType::Spot, false).await;
    let mut stream = bingx.account_events(16).await.unwrap();
    socket.disconnect();
    assert_eq!(next(&mut stream).await, AccountEvent::Reconnected);

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    assert_eq!(next(&mut stream).await, AccountEvent::Reconnected);
    assert_eq!(socket.connections().len(), 3);
    assert_eq!(server.requests_to("POST", LISTEN_KEY).len(), 3);
}

#[tokio::test]
async fn a_refused_subscription_is_an_error() {
    let server = MockHttp::start().await;
    mount(&server);
    server.on("POST", LISTEN_KEY, Answer::json(json!({"listenKey": KEY})));
    let socket = MockWs::start(|frame| vec![json!({"id": frame["id"], "code": 100001})]).await;
    let config = config(&server, MarketType::Spot).ws_host(socket.url());
    let bingx = BingxTrader::with_config(config).unwrap();
    let error = bingx.account_events(16).await.map(|_| ()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
}

/// Issue 58: errors were one text, whatever the exchange said.
#[tokio::test]
async fn refusals_are_typed() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.05")));
    for (code, kind) in [
        (100001, ErrorKind::Authentication),
        (100004, ErrorKind::PermissionDenied),
        (101204, ErrorKind::InsufficientFunds),
        (80014, ErrorKind::InvalidOrder),
        (123456, ErrorKind::Exchange),
    ] {
        server.on("POST", SWAP_ORDER, refused(code, "as BingX words it"));
        let error = bingx.place_order(&request).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{code}");
        assert_eq!(error.code(), Some(code.to_string().as_str()));
        assert!(error.message().contains("as BingX words it"), "{error}");
    }

    let limited = Answer::Reply {
        status: 429,
        headers: vec![("Retry-After".into(), "7".into())],
        body: json!({"code": 100410, "msg": "slow down"}).to_string(),
    };
    server.on("POST", SWAP_ORDER, limited);
    let error = bingx.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
    assert_eq!(error.retry_after(), Some(Duration::from_secs(7)));
}

/// Issue 58: a request without an answer waited for ever. This one runs in
/// real time: the core asks three times, ten seconds each.
#[tokio::test]
async fn a_server_that_never_answers_is_an_error() {
    // Accepts connections into its backlog and says nothing.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", silent.local_addr().unwrap());
    let config = ExchangeConfig::new(MarketType::Spot).http_host(url);
    let bingx = BingxTrader::with_config(config).unwrap();
    let started = std::time::Instant::now();
    let error = bingx.server_time_us().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout);
    assert!(started.elapsed() < Duration::from_secs(40));
}

/// Issue 58: the listen key and the signature were written to the log.
#[tokio::test]
async fn no_secret_in_logs_or_errors() {
    let logs = Logs::capture();
    let (server, socket, bingx) = streaming(MarketType::Spot, false).await;
    let mut stream = bingx.account_events(16).await.unwrap();
    socket.disconnect();
    assert_eq!(next(&mut stream).await, AccountEvent::Reconnected);

    server.on("POST", SPOT_ORDER, Answer::Drop);
    let request = OrderRequest::limit(SPOT, OrderSide::Buy, Amount::Base(d("0.05")), d("47000"));
    let lost = bingx.place_order(&request).await.unwrap_err();
    server.on(
        "GET",
        "/openApi/spot/v1/account/balance",
        refused(100001, "no"),
    );
    let refused = bingx.balances().await.unwrap_err();

    let signature = server.requests_to("POST", SPOT_ORDER)[0]
        .field("signature")
        .unwrap();
    let said = format!("{} {lost} {lost:?} {refused} {refused:?}", logs.text());
    for secret in [KEY, "testkit-secret-a93e", signature.as_str()] {
        assert!(!said.contains(secret), "{secret}");
    }
}
