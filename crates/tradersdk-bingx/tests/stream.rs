//! The market stream against a local WebSocket.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tradersdk_bingx::MarketStreamService;
use tradersdk_core::models::{BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::MockWs;

fn accept(frame: &Value) -> Vec<Value> {
    match frame["reqType"].as_str() {
        Some("sub") => vec![json!({"id": frame["id"], "code": 0, "msg": ""})],
        _ => Vec::new(),
    }
}

async fn next<T>(events: &mut Receiver<T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
}

fn subscription(symbol: &str, trades: bool, book: bool) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.into()],
        trades,
        book,
        book_depth: None,
    }
}

async fn started(
    socket: &MockWs,
    subscription: MarketDataSubscription,
) -> Receiver<MarketDataEvent> {
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(socket.url());
    let (events, _task) = service.subscribe(subscription, 32).await.unwrap();
    events
}

fn depth(action: &str, id: u64, bids: Value, asks: Value) -> Value {
    json!({"code": 0, "dataType": "BTC-USDT@incrDepth", "data": {
        "action": action, "lastUpdateId": id, "time": 1_798_085_000_000_i64,
        "bids": bids, "asks": asks}})
}

/// Issue 58: the test network used the mainnet stream.
#[test]
fn each_environment_has_its_own_host() {
    for (testnet, market, url) in [
        (
            false,
            MarketType::Swap,
            "wss://open-api-swap.bingx.com/swap-market",
        ),
        (
            true,
            MarketType::Swap,
            "wss://vst-open-api-ws.bingx.com/swap-market",
        ),
        (
            false,
            MarketType::Spot,
            "wss://open-api-ws.bingx.com/market",
        ),
    ] {
        assert_eq!(MarketStreamService::new(testnet, market).get_ws_url(), url);
    }
}

#[tokio::test]
async fn a_book_starts_with_a_snapshot_and_goes_on_with_changes() {
    let socket = MockWs::start(accept).await;
    let mut events = started(&socket, subscription("BTC/USDT:USDT", false, true)).await;
    socket
        .until("a subscription", |socket| !socket.frames().is_empty())
        .await;
    assert_eq!(socket.frames()[0]["dataType"], "BTC-USDT@incrDepth");
    socket.push(depth(
        "all",
        10,
        json!([["100", "1"], ["99", "2"]]),
        json!([["101", "3"]]),
    ));
    socket.push(depth("update", 11, json!([["100", "0"]]), json!([])));

    let Some(MarketDataEvent::Book(first)) = next(&mut events).await else {
        panic!("a snapshot");
    };
    assert_eq!(first.kind, BookUpdateKind::Snapshot);
    assert_eq!((first.bids[0].price, first.asks[0].price), (100.0, 101.0));
    let Some(MarketDataEvent::Book(change)) = next(&mut events).await else {
        panic!("a change");
    };
    assert_eq!(change.kind, BookUpdateKind::Delta);
    assert_eq!(change.last_seq, Some(11));
}

/// A missed update makes the book wrong, so the stream starts again.
#[tokio::test]
async fn a_gap_is_told_and_the_stream_opens_again() {
    let socket = MockWs::start(accept).await;
    let mut events = started(&socket, subscription("BTC/USDT", false, true)).await;
    socket
        .until("a subscription", |socket| !socket.frames().is_empty())
        .await;
    socket.push(depth(
        "all",
        10,
        json!([["100", "1"]]),
        json!([["101", "1"]]),
    ));
    socket.push(depth("update", 13, json!([["100", "2"]]), json!([])));
    assert!(matches!(
        next(&mut events).await,
        Some(MarketDataEvent::Book(_))
    ));
    let Some(MarketDataEvent::Gap { expected, got, .. }) = next(&mut events).await else {
        panic!("a gap");
    };
    assert_eq!((expected, got), (Some(11), Some(13)));
    assert!(matches!(
        next(&mut events).await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn trades_are_read_and_a_ping_is_answered() {
    let socket = MockWs::start(accept).await;
    let mut events = started(&socket, subscription("BTC/USDT", true, false)).await;
    socket
        .until("a subscription", |socket| !socket.frames().is_empty())
        .await;
    socket.push(json!({"ping": "p1", "time": "now"}));
    socket.push(json!({"code": 0, "dataType": "BTC-USDT@trade", "data": [
        {"t": "7", "p": "100.5", "q": "0.2", "m": true, "T": 1_798_085_000_000_i64,
         "s": "BTC-USDT"}]}));
    let Some(MarketDataEvent::Trade(trade)) = next(&mut events).await else {
        panic!("a trade");
    };
    assert_eq!((trade.price, trade.quantity), (100.5, 0.2));
    socket
        .until("a pong", |socket| {
            socket.frames().iter().any(|frame| frame["pong"] == "p1")
        })
        .await;
}

/// Issue 56: a stream that only got an error said nothing and stayed open.
#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let socket =
        MockWs::start(|frame| vec![json!({"id": frame["id"], "code": 80015, "msg": "no"})]).await;
    let mut events = started(&socket, subscription("BTC/USDT", true, false)).await;
    assert!(next(&mut events).await.is_none());
    assert_eq!(socket.connections().len(), 1);
}

/// Too many requests pass, so the stream asks again.
#[tokio::test]
async fn a_subscription_over_the_limit_is_tried_again() {
    let refused = AtomicBool::new(false);
    let socket = MockWs::start(move |frame| match refused.swap(true, Ordering::SeqCst) {
        false => vec![json!({"id": frame["id"], "code": 100410, "msg": "slow down"})],
        true => accept(frame),
    })
    .await;
    let mut events = started(&socket, subscription("BTC/USDT", true, false)).await;
    let event = next(&mut events).await.expect("an open stream");
    assert!(matches!(event, MarketDataEvent::Reconnected { .. }));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn the_observed_channel_records_the_connection() {
    let socket = MockWs::start(accept).await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(socket.url());
    let wanted = subscription("BTC/USDT", true, false);
    let (mut events, task) = service.subscribe_observed(wanted, 32).await.unwrap();
    let mut records = String::new();
    while !records.contains("SubscriptionResponse") {
        let record = next(&mut events).await.expect("an open stream");
        records.push_str(&format!("{record:?}"));
    }
    for step in ["ConnectAttempt", "Connected", "SubscriptionSent"] {
        assert!(records.contains(step), "{step}: {records}");
    }
    task.abort();
}
