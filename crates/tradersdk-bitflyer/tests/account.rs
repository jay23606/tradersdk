//! The private stream. It follows the documentation: nothing of it was
//! recorded, for there is no account.

mod common;

use std::time::Duration;

use common::{d, mount, row, ORDERS, SPOT};
use serde_json::{json, Value};
use tradersdk_bitflyer::BitflyerTrader;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::hmac_sign;
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs};

fn accept(frame: &Value) -> Vec<Value> {
    vec![json!({"jsonrpc": "2.0", "id": frame["id"], "result": true})]
}

fn refuse(method: &'static str) -> impl Fn(&Value) -> Vec<Value> {
    move |frame| {
        if frame["method"] != method {
            return accept(frame);
        }
        let error = json!({"code": -32602, "message": "Invalid API Key"});
        vec![json!({"jsonrpc": "2.0", "id": frame["id"], "error": error})]
    }
}

async fn trader(socket: &MockWs) -> (MockHttp, BitflyerTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    server.on("GET", ORDERS, Answer::json(json!([])));
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, BitflyerTrader::with_config(config).unwrap())
}

fn events(rows: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "channelMessage",
        "params": {"channel": "child_order_events", "message": rows}})
}

fn event(kind: &str, id: &str, more: Value) -> Value {
    let mut event = json!({"product_code": "BTC_JPY", "child_order_id": "JOR-9",
        "child_order_acceptance_id": id, "event_date": "2026-12-24T19:26:29.5076544Z",
        "event_type": kind});
    for (key, value) in more.as_object().unwrap() {
        event[key] = value.clone();
    }
    event
}

async fn next(stream: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(5), stream.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

fn order(event: AccountEvent) -> Order {
    match event {
        AccountEvent::Order(order) => order,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn the_sign_in_is_signed_and_then_the_channel_is_asked_for() {
    let socket = MockWs::start(accept).await;
    let (_server, trader) = trader(&socket).await;
    let _stream = trader.account_events(16).await.unwrap();
    let frames = socket.frames();
    assert_eq!(frames[0]["method"], "auth");
    let auth = &frames[0]["params"];
    let text = format!(
        "{}{}",
        auth["timestamp"].as_i64().unwrap(),
        auth["nonce"].as_str().unwrap()
    );
    let secret = credentials();
    assert_eq!(auth["api_key"], secret.api_key.expose());
    assert_eq!(
        auth["signature"],
        hmac_sign(secret.api_secret.expose(), &text)
    );
    assert_eq!(frames[1]["method"], "subscribe");
    assert_eq!(frames[1]["params"]["channel"], "child_order_events");
}

#[tokio::test]
async fn a_refusal_is_an_error_of_the_call() {
    for (method, kind) in [
        ("auth", ErrorKind::Authentication),
        ("subscribe", ErrorKind::PermissionDenied),
    ] {
        let socket = MockWs::start(refuse(method)).await;
        let (_server, trader) = trader(&socket).await;
        let error = trader.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), kind, "{error}");
    }
}

#[tokio::test]
async fn an_order_is_followed_to_its_end() {
    let socket = MockWs::start(accept).await;
    let (_server, trader) = trader(&socket).await;
    let mut stream = trader.account_events(16).await.unwrap();

    let new = json!({"child_order_type": "LIMIT", "side": "BUY", "price": 7000000, "size": 0.01});
    socket.push(events(json!([event("ORDER", "JRF-1", new)])));
    let placed = order(next(&mut stream).await);
    assert_eq!(
        (placed.order_id.as_str(), placed.status),
        ("JRF-1", OrderStatus::New)
    );
    assert_eq!(
        (placed.symbol.as_str(), placed.quantity),
        (SPOT, Some(d("0.01")))
    );

    let part = json!({"exec_id": 5, "side": "BUY", "price": 7000000, "size": 0.004,
        "commission": 0.000006, "outstanding_size": 0.006});
    let part = event("EXECUTION", "JRF-1", part);
    // The same execution again says nothing new.
    socket.push(events(json!([part, part])));
    socket.push(events(json!([part])));
    let AccountEvent::Fill(fill) = next(&mut stream).await else {
        panic!("not a fill");
    };
    assert_eq!((fill.fill_id.as_str(), fill.quantity), ("5", d("0.004")));
    assert_eq!(fill.ts_us, 1_798_140_389_507_654);
    let partial = order(next(&mut stream).await);
    assert_eq!(partial.status, OrderStatus::PartiallyFilled);
    assert_eq!(partial.filled, d("0.004"));

    socket.push(events(json!([event("CANCEL", "JRF-1", json!({}))])));
    let cancelled = order(next(&mut stream).await);
    assert_eq!(cancelled.status, OrderStatus::Cancelled);
    assert_eq!(
        (cancelled.filled, cancelled.side),
        (d("0.004"), OrderSide::Buy)
    );
}

#[tokio::test]
async fn an_order_placed_here_can_fail_later() {
    let socket = MockWs::start(accept).await;
    let (server, trader) = trader(&socket).await;
    let accepted = json!({"child_order_acceptance_id": "JRF-2"});
    server.on("POST", "/v1/me/sendchildorder", Answer::json(accepted));
    let mut stream = trader.account_events(16).await.unwrap();
    let amount = Amount::Base(d("0.01"));
    let request = OrderRequest::limit(SPOT, OrderSide::Sell, amount, d("7000000"));
    trader.place_order(&request).await.unwrap();

    // A cancellation that failed changes nothing and is not reported.
    socket.push(events(json!([event("CANCEL_FAILED", "JRF-2", json!({}))])));
    let why = json!({"reason": "insufficient funds"});
    socket.push(events(json!([event("ORDER_FAILED", "JRF-2", why)])));
    let failed = order(next(&mut stream).await);
    assert_eq!(failed.status, OrderStatus::Rejected);
    assert_eq!(failed.side, OrderSide::Sell);
}

/// The events can be here before the answer to the order.
#[tokio::test]
async fn an_answer_after_the_events_forgets_no_fill() {
    let socket = MockWs::start(accept).await;
    let (server, trader) = trader(&socket).await;
    let mut stream = trader.account_events(16).await.unwrap();
    let new = json!({"child_order_type": "LIMIT", "side": "BUY", "price": 7000000, "size": 0.01});
    let part = json!({"exec_id": 5, "side": "BUY", "price": 7000000, "size": 0.004,
        "commission": 0, "outstanding_size": 0.006});
    socket.push(events(json!([
        event("ORDER", "JRF-3", new),
        event("EXECUTION", "JRF-3", part)
    ])));
    for _ in 0..3 {
        next(&mut stream).await;
    }

    let accepted = json!({"child_order_acceptance_id": "JRF-3"});
    server.on("POST", "/v1/me/sendchildorder", Answer::json(accepted));
    let amount = Amount::Base(d("0.01"));
    let request = OrderRequest::limit(SPOT, OrderSide::Buy, amount, d("7000000"));
    trader.place_order(&request).await.unwrap();

    socket.push(events(json!([event("CANCEL", "JRF-3", json!({}))])));
    let cancelled = order(next(&mut stream).await);
    assert_eq!(cancelled.filled, d("0.004"));
}

#[tokio::test]
async fn orders_open_before_the_stream_are_known() {
    let socket = MockWs::start(accept).await;
    let (server, trader) = trader(&socket).await;
    server.on_fn("GET", ORDERS, |request| {
        let rows = match request.field("product_code").as_deref() {
            Some("BTC_JPY") => json!([row(3, "ACTIVE", "0", "2026-12-24T19:00:00")]),
            _ => json!([]),
        };
        Answer::json(rows)
    });
    let mut stream = trader.account_events(16).await.unwrap();
    socket.push(events(json!([event("EXPIRE", "JRF-3", json!({}))])));
    let expired = order(next(&mut stream).await);
    assert_eq!(expired.status, OrderStatus::Expired);
}

#[tokio::test]
async fn what_cannot_be_read_is_said_and_a_lost_connection_too() {
    let socket = MockWs::start(accept).await;
    let (_server, trader) = trader(&socket).await;
    let mut stream = trader.account_events(16).await.unwrap();

    // An order that was never seen: its side is not known.
    socket.push(events(json!([event("CANCEL", "JRF-4", json!({}))])));
    assert!(matches!(
        next(&mut stream).await,
        AccountEvent::Unreadable(_)
    ));
    socket.push(events(json!([{"event_type": "ORDER"}])));
    assert!(matches!(
        next(&mut stream).await,
        AccountEvent::Unreadable(_)
    ));

    socket.disconnect();
    assert!(matches!(next(&mut stream).await, AccountEvent::Reconnected));
    assert_eq!(socket.frames().len(), 4, "signed in and subscribed again");
}
