//! Orders and fills from the private streams, on a local server. The pushed
//! messages are the examples of XT's documentation.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::models::OrderSide;
use tradersdk_testkit::{MockHttp, MockWs};
use tradersdk_xt::XtTrader;

const SPOT_TOKEN: &str = "/v4/ws-token";
const LISTEN_KEY: &str = "/future/user/v1/user/listen-key";

fn accept(frame: &Value) -> Vec<Value> {
    match frame["method"].as_str() {
        Some("subscribe" | "SUBSCRIBE") => {
            vec![json!({"id": frame["id"], "code": 0, "msg": "success"})]
        }
        _ => Vec::new(),
    }
}

async fn exchange(market: MarketType, socket: &MockWs) -> (MockHttp, XtTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    server.on(
        "POST",
        SPOT_TOKEN,
        spot_ok(json!({"accessToken": "token-one"})),
    );
    server.on("GET", LISTEN_KEY, ok(json!("key-one")));
    let config = ExchangeConfig::new(market)
        .credentials(tradersdk_testkit::credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, XtTrader::with_config(config).unwrap())
}

async fn next(events: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(90), events.recv())
        .await
        .expect("an event in time")
        .expect("the stream goes on")
}

async fn order(events: &mut AccountStream) -> Order {
    match next(events).await {
        AccountEvent::Order(order) => order,
        other => panic!("not an order: {other:?}"),
    }
}

async fn fill(events: &mut AccountStream) -> Fill {
    match next(events).await {
        AccountEvent::Fill(fill) => fill,
        other => panic!("not a fill: {other:?}"),
    }
}

#[tokio::test]
async fn spot_orders_and_fills_arrive_as_events() {
    let socket = MockWs::start(accept).await;
    let (server, xt) = exchange(MarketType::Spot, &socket).await;
    let mut events = xt.account_events(16).await.unwrap();

    assert_eq!(socket.connections(), ["/private"]);
    let subscription = &socket.frames()[0];
    assert_eq!(subscription["params"], json!(["order", "trade"]));
    assert_eq!(subscription["listenKey"], "token-one");
    let asked = server.requests_to("POST", SPOT_TOKEN);
    assert!(asked[0].header("validate-signature").is_some());

    socket.push(json!({"topic": "order", "event": "order", "data": {
        "s": "btc_usdt", "bc": "btc", "qc": "usdt",
        "t": 1656043204763_i64, "ct": 1656043204663_i64,
        "i": "6216559590087220004", "ci": "test123", "st": "PARTIALLY_FILLED",
        "sd": "BUY", "tp": "LIMIT", "oq": "4", "oqq": 48000, "eq": "2",
        "lq": "2", "p": "4000", "ap": "30000", "f": "0.002"
    }}));
    let update = order(&mut events).await;
    assert_eq!(update.order_id, "6216559590087220004");
    assert_eq!(update.client_order_id.as_deref(), Some("test123"));
    assert_eq!(update.symbol, SPOT);
    assert_eq!(update.status, OrderStatus::PartiallyFilled);
    assert_eq!(update.side, OrderSide::Buy);
    assert_eq!(update.filled, d("2"));
    assert_eq!(update.quantity, Some(d("4")));

    socket.push(json!({"topic": "trade", "event": "trade", "data": {
        "s": "btc_usdt", "i": 6316559590087222000_u64, "t": 1655992403617_i64,
        "oi": 6616559590087222666_u64, "p": "43000", "q": "0.21", "v": "9030",
        "b": true, "tm": 1
    }}));
    let done = fill(&mut events).await;
    assert_eq!(done.fill_id, "6316559590087222000");
    assert_eq!(done.order_id, "6616559590087222666");
    // The buyer made this trade and this account took it.
    assert_eq!(done.side, OrderSide::Sell);
    assert_eq!(done.is_maker, Some(false));
    assert_eq!(done.quantity, d("0.21"));
}

#[tokio::test]
async fn contract_orders_and_fills_arrive_in_coins() {
    let socket = MockWs::start(accept).await;
    let (_server, xt) = exchange(MarketType::Swap, &socket).await;
    let mut events = xt.account_events(16).await.unwrap();

    assert_eq!(socket.connections(), ["/ws/user"]);
    assert_eq!(
        socket.frames()[0]["params"],
        json!(["order@key-one", "trade@key-one"])
    );

    socket.push(json!({"topic": "order", "event": "order@123456", "data": {
        "symbol": "btc_usdt", "orderId": "1234", "origQty": "34244",
        "avgPrice": "123", "price": "1111", "executedQty": "34244",
        "orderSide": "BUY", "timeInForce": "IOC", "positionSide": "LONG",
        "marginFrozen": "123", "sourceType": "default", "type": "ORDER",
        "state": "FILLED", "createdTime": 1731231231, "leverage": 20,
        "positionType": "ISOLATED", "orderType": "MARKET"
    }}));
    let update = order(&mut events).await;
    assert_eq!(update.order_id, "1234");
    assert_eq!(update.symbol, SWAP);
    assert_eq!(update.status, OrderStatus::Filled);
    assert_eq!(update.side, OrderSide::Buy);
    assert_eq!(update.filled, d("3.4244"));
    assert!(!update.reduce_only);

    socket.push(json!({"topic": "trade", "event": "trade@123456", "data": {
        "orderId": "12312312", "clientOrderId": "123456", "price": "34244",
        "quantity": "123", "marginUnfrozen": "123", "timestamp": 1731231231,
        "symbol": "btc_usdt", "orderSide": "BUY", "positionSide": "LONG",
        "isMaker": true, "fee": 0.0002
    }}));
    let done = fill(&mut events).await;
    assert_eq!(done.order_id, "12312312");
    assert_eq!(done.client_order_id.as_deref(), Some("123456"));
    assert_eq!(done.side, OrderSide::Buy);
    assert_eq!(done.quantity, d("0.0123"));
    assert!(!done.fill_id.is_empty());
    let fee = done.fee.unwrap();
    assert_eq!(
        (fee.amount, fee.asset.to_lowercase()),
        (d("0.0002"), "usdt".into())
    );
}

#[tokio::test]
async fn a_message_that_cannot_be_read_is_reported_and_the_stream_goes_on() {
    let socket = MockWs::start(accept).await;
    let (_server, xt) = exchange(MarketType::Swap, &socket).await;
    let mut events = xt.account_events(16).await.unwrap();
    socket.push(json!({"topic": "order", "data": {"symbol": "btc_usdt"}}));
    assert!(matches!(
        next(&mut events).await,
        AccountEvent::Unreadable(_)
    ));
    socket.push(json!({"topic": "order", "data": {
        "symbol": "btc_usdt", "orderId": "9", "orderSide": "SELL", "state": "CANCELED"
    }}));
    assert_eq!(order(&mut events).await.status, OrderStatus::Cancelled);
}

#[tokio::test]
async fn a_refused_subscription_is_an_error() {
    let socket = MockWs::start(|frame: &Value| {
        vec![json!({"id": frame["id"], "code": 1, "msg": "invalid listen key"})]
    })
    .await;
    for market in [MarketType::Spot, MarketType::Swap] {
        let (_server, xt) = exchange(market, &socket).await;
        let error = xt.account_events(16).await.expect_err("refused");
        assert_eq!(error.kind(), ErrorKind::Authentication);
        assert!(error.to_string().contains("invalid listen key"), "{error}");
    }
}

#[tokio::test]
async fn a_lost_connection_is_opened_again() {
    let socket = MockWs::start(accept).await;
    let (server, xt) = exchange(MarketType::Swap, &socket).await;
    let mut events = xt.account_events(16).await.unwrap();
    socket.disconnect();
    assert!(matches!(next(&mut events).await, AccountEvent::Reconnected));
    assert_eq!(socket.connections().len(), 2);
    assert!(server.requests_to("GET", LISTEN_KEY).len() >= 2);
}

/// A server that stops answering, pings included, is given up after 45 s.
#[tokio::test]
async fn a_silent_server_is_reconnected() {
    let socket = MockWs::start(accept).await;
    let (_server, xt) = exchange(MarketType::Swap, &socket).await;
    let mut events = xt.account_events(16).await.unwrap();
    assert!(matches!(next(&mut events).await, AccountEvent::Reconnected));
    assert!(socket.connections().len() >= 2);
}
