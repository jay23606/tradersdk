//! The private stream, the order connection and the public market stream.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{BookUpdateKind, MarketDataEvent, MarketDataSubscription};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_deribit::{DeribitTrader, MarketStreamService};
use tradersdk_testkit::{MockHttp, MockWs};

fn result(frame: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": frame["id"], "result": result})
}

fn failed(frame: &Value, code: i64) -> Value {
    json!({"jsonrpc": "2.0", "id": frame["id"], "error": {"code": code, "message": "no"}})
}

fn published(channel: &str, data: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "subscription",
        "params": {"channel": channel, "data": data}})
}

/// Signs in, keeps the heartbeat and takes every subscription.
fn private(frame: &Value) -> Vec<Value> {
    let answer = match frame["method"].as_str() {
        Some("public/auth") => json!({"access_token": "token-1", "expires_in": 900}),
        Some("public/set_heartbeat") => json!("ok"),
        Some("private/subscribe" | "public/subscribe") => frame["params"]["channels"].clone(),
        _ => return Vec::new(),
    };
    vec![result(frame, answer)]
}

fn asked(server: &MockWs, method: &str) -> usize {
    let frames = server.frames();
    frames
        .iter()
        .filter(|frame| frame["method"] == method)
        .count()
}

async fn account(server: &MockHttp, ws: &MockWs) -> ExchangeResult<AccountStream> {
    let config = config(server, MarketType::Swap).ws_host(ws.url());
    let trader = DeribitTrader::with_config(config).unwrap();
    trader.account_events(64).await
}

async fn event(stream: &mut AccountStream) -> AccountEvent {
    let next = tokio::time::timeout(MockWs::PATIENCE, stream.recv());
    next.await
        .expect("an event in time")
        .expect("a stream that is open")
}

async fn http() -> MockHttp {
    let server = MockHttp::start().await;
    mount(&server, "ticker_inverse");
    server
}

#[tokio::test]
async fn orders_and_fills_arrive_and_a_lost_connection_is_reopened() {
    let server = http().await;
    let ws = MockWs::start(private).await;
    let mut stream = account(&server, &ws).await.unwrap();
    let orders = "user.orders.future.any.raw";
    let trades = "user.trades.future.any.raw";
    ws.push(published(orders, order("1", "BTC-PERPETUAL", "open")));
    let AccountEvent::Order(found) = event(&mut stream).await else {
        panic!("not an order");
    };
    assert_eq!(
        (found.order_id.as_str(), found.symbol.as_str()),
        ("1", INVERSE)
    );
    // A row that cannot be read does not take the next one with it.
    ws.push(published(
        trades,
        json!([{"trade_id": "x"}, fill("t-1", 1_798_085_000_000)]),
    ));
    assert!(matches!(
        event(&mut stream).await,
        AccountEvent::Unreadable(_)
    ));
    let AccountEvent::Fill(found) = event(&mut stream).await else {
        panic!("not a fill");
    };
    assert_eq!(
        (found.quantity, found.ts_us),
        (d("40"), 1_798_085_000_000_000)
    );

    ws.push(json!({"jsonrpc": "2.0", "method": "heartbeat",
        "params": {"type": "test_request"}}));
    ws.until("the answer to a test request", |ws| {
        asked(ws, "public/test") > 0
    })
    .await;

    ws.disconnect();
    assert!(matches!(
        event(&mut stream).await,
        AccountEvent::Reconnected
    ));
    assert_eq!(asked(&ws, "private/subscribe"), 2);
}

#[tokio::test]
async fn a_refused_key_and_a_refused_channel_are_errors() {
    let server = http().await;
    let key = MockWs::start(|frame| vec![failed(frame, 13004)]).await;
    let error = account(&server, &key).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication);

    let channel = MockWs::start(|frame| match frame["method"].as_str() {
        Some("private/subscribe") => vec![result(frame, json!(["user.orders.future.any.raw"]))],
        _ => private(frame),
    })
    .await;
    let error = account(&server, &channel).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
}

#[tokio::test]
async fn a_rate_limit_on_the_order_connection_is_typed_and_nothing_is_sent_again() {
    let server = http().await;
    let ws = MockWs::start(|frame| match frame["method"].as_str() {
        Some("private/buy") => vec![failed(frame, 10028)],
        _ => private(frame),
    })
    .await;
    let config = config(&server, MarketType::Swap).ws_host(ws.url());
    let trader = DeribitTrader::with_config(config).unwrap();
    trader.connect_orders().await.unwrap();
    let request = OrderRequest::market(INVERSE, OrderSide::Buy, Amount::Base(d("100")));
    let error = trader.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
    assert_eq!(asked(&ws, "private/buy"), 1);
    assert!(server.requests_to("POST", "/api/v2/private/*").is_empty());
}

fn book(kind: &str, change: u64, previous: Option<u64>, size: f64) -> Value {
    let mut data = json!({
        "type": kind, "timestamp": 1_798_085_000_000_i64, "change_id": change,
        "instrument_name": "BTC-PERPETUAL",
        "bids": [["new", 46999.5, size]], "asks": [["delete", 47000.0, 0.0]],
    });
    if let Some(previous) = previous {
        data["prev_change_id"] = previous.into();
    }
    published("book.BTC-PERPETUAL.100ms", data)
}

/// The snapshot follows the answer to a subscription.
fn market(frame: &Value) -> Vec<Value> {
    let mut answers = private(frame);
    if frame["method"] == "public/subscribe" {
        answers.push(book("snapshot", 10, None, 100.0));
    }
    answers
}

async fn subscribe(ws: &MockWs) -> tokio::sync::mpsc::Receiver<MarketDataEvent> {
    let service = MarketStreamService::new(false, tradersdk_core::models::MarketType::Swap)
        .with_ws_url(ws.url());
    let wanted = MarketDataSubscription::trades_and_book(&["BTC/USD:BTC"]);
    service.subscribe(wanted, 64).await.unwrap().0
}

async fn next(
    events: &mut tokio::sync::mpsc::Receiver<MarketDataEvent>,
) -> Option<MarketDataEvent> {
    tokio::time::timeout(Duration::from_secs(20), events.recv())
        .await
        .expect("an event or the end in time")
}

fn kind_of(event: Option<MarketDataEvent>) -> (&'static str, Option<u64>) {
    match event {
        Some(MarketDataEvent::Trade(_)) => ("trade", None),
        Some(MarketDataEvent::Book(book)) => match book.kind {
            BookUpdateKind::Snapshot => ("snapshot", book.last_seq),
            BookUpdateKind::Delta => ("delta", book.last_seq),
        },
        Some(MarketDataEvent::Gap { expected, .. }) => ("gap", expected),
        Some(MarketDataEvent::Reconnected { .. }) => ("reconnected", None),
        None => ("end", None),
    }
}

#[tokio::test]
async fn a_book_starts_again_after_a_gap_and_after_a_lost_connection() {
    let ws = MockWs::start(market).await;
    let mut events = subscribe(&ws).await;
    assert_eq!(kind_of(next(&mut events).await), ("snapshot", Some(10)));
    let frames = ws.frames();
    let asked_for = frames
        .iter()
        .find(|frame| frame["method"] == "public/subscribe");
    assert_eq!(
        asked_for.unwrap()["params"]["channels"],
        json!(["trades.BTC-PERPETUAL.100ms", "book.BTC-PERPETUAL.100ms"])
    );
    ws.push(book("change", 11, Some(10), 50.0));
    let Some(MarketDataEvent::Book(update)) = next(&mut events).await else {
        panic!("not a book");
    };
    assert_eq!((update.prev_seq, update.last_seq), (Some(10), Some(11)));
    assert_eq!(update.asks[0].quantity, 0.0);
    ws.push(published(
        "trades.BTC-PERPETUAL.100ms",
        json!([{"trade_id": "1", "instrument_name": "BTC-PERPETUAL", "direction": "sell",
            "price": 47000.0, "amount": 10.0, "timestamp": 1_798_085_000_000_i64}]),
    ));
    assert_eq!(kind_of(next(&mut events).await), ("trade", None));

    ws.push(book("change", 15, Some(14), 50.0));
    assert_eq!(kind_of(next(&mut events).await), ("gap", Some(11)));
    assert_eq!(kind_of(next(&mut events).await), ("snapshot", Some(10)));
    assert_eq!(asked(&ws, "public/unsubscribe"), 1);

    ws.disconnect();
    assert_eq!(kind_of(next(&mut events).await), ("reconnected", None));
    assert_eq!(kind_of(next(&mut events).await), ("snapshot", Some(10)));
}

#[tokio::test]
async fn a_refused_repair_reopens_the_connection() {
    let subscriptions = Arc::new(AtomicUsize::new(0));
    let count = subscriptions.clone();
    let ws = MockWs::start(move |frame| {
        let subscribes = frame["method"] == "public/subscribe";
        match subscribes && count.fetch_add(1, Ordering::SeqCst) == 1 {
            true => vec![result(frame, json!([]))],
            false => market(frame),
        }
    })
    .await;
    let mut events = subscribe(&ws).await;
    assert_eq!(kind_of(next(&mut events).await), ("snapshot", Some(10)));
    ws.push(book("change", 15, Some(14), 50.0));
    assert_eq!(kind_of(next(&mut events).await), ("gap", Some(10)));
    assert_eq!(kind_of(next(&mut events).await), ("reconnected", None));
    assert_eq!(kind_of(next(&mut events).await), ("snapshot", Some(10)));
    assert_eq!(ws.connections().len(), 2);
}

#[tokio::test]
async fn a_subscription_that_is_refused_ends_the_stream() {
    let ws = MockWs::start(|frame| match frame["method"].as_str() {
        Some("public/subscribe") => vec![result(frame, json!([]))],
        _ => private(frame),
    })
    .await;
    let mut events = subscribe(&ws).await;
    assert_eq!(kind_of(next(&mut events).await), ("end", None));
}

#[tokio::test]
async fn a_subscription_over_the_limit_is_tried_again() {
    let subscriptions = Arc::new(AtomicUsize::new(0));
    let count = subscriptions.clone();
    let ws = MockWs::start(move |frame| {
        let subscribes = frame["method"] == "public/subscribe";
        match subscribes && count.fetch_add(1, Ordering::SeqCst) == 0 {
            true => vec![failed(frame, 10028)],
            false => market(frame),
        }
    })
    .await;
    let mut events = subscribe(&ws).await;
    assert_eq!(kind_of(next(&mut events).await), ("reconnected", None));
    assert_eq!(kind_of(next(&mut events).await), ("snapshot", Some(10)));
}

/// Takes ten seconds: the time a subscription is waited for.
#[tokio::test]
async fn a_server_that_stops_answering_is_left() {
    let subscriptions = Arc::new(AtomicUsize::new(0));
    let count = subscriptions.clone();
    let ws = MockWs::start(move |frame| {
        let subscribes = frame["method"] == "public/subscribe";
        match subscribes && count.fetch_add(1, Ordering::SeqCst) == 0 {
            true => Vec::new(),
            false => market(frame),
        }
    })
    .await;
    let mut events = subscribe(&ws).await;
    assert_eq!(kind_of(next(&mut events).await), ("reconnected", None));
    assert_eq!(kind_of(next(&mut events).await), ("snapshot", Some(10)));
    assert_eq!(ws.connections().len(), 2);
}
