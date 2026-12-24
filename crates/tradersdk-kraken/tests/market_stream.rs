//! The public stream: books checked against the exchange, and repaired.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tradersdk_core::models::{
    BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription, MarketType,
    StreamObservation,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_kraken::MarketStreamService;
use tradersdk_testkit::MockWs;

/// Messages of `wss://ws.kraken.com/v2` and of the contracts server as they came,
/// a snapshot first. The checksums are those of Kraken.
const SPOT_BOOK: &str = include_str!("data/spot_book.jsonl");
const SWAP_BOOK: &str = include_str!("data/swap_book.jsonl");

/// Each message as its own text: the checksum is made of the digits as written.
fn recorded(text: &str) -> Vec<Value> {
    text.lines().map(Value::from).collect()
}

fn accept(frame: &Value) -> Value {
    json!({"method": frame["method"], "success": true, "req_id": frame["req_id"]})
}

fn refuse(frame: &Value) -> Value {
    json!({"method": frame["method"], "success": false, "req_id": frame["req_id"],
           "error": "Currency pair not supported"})
}

fn book_of(symbol: &str) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.to_string()],
        trades: false,
        book: true,
        book_depth: Some(10),
    }
}

/// A server that answers a subscription and then sends the snapshot.
async fn server(snapshot: Value) -> MockWs {
    MockWs::start(move |frame| match frame["method"].as_str() {
        Some("subscribe") => vec![accept(frame), snapshot.clone()],
        _ => Vec::new(),
    })
    .await
}

async fn next(events: &mut Receiver<MarketDataEvent>) -> MarketDataEvent {
    // Longer than the adapter waits for the answer to a subscription.
    tokio::time::timeout(Duration::from_secs(15), events.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

async fn follows(market: MarketType, asked: &str, native: &str, data: &str) {
    let messages = recorded(data);
    let server = server(messages[0].clone()).await;
    let stream = MarketStreamService::new(false, market).with_ws_url(server.url());
    let (mut events, _task) = stream.subscribe(book_of(asked), 256).await.unwrap();
    for message in &messages[1..] {
        server
            .until("the subscription", |s| !s.frames().is_empty())
            .await;
        server.push(message.clone());
    }
    let mut book = LocalBook::new();
    for number in 0..messages.len() {
        let MarketDataEvent::Book(update) = next(&mut events).await else {
            panic!("message {number} is no book: it did not match the checksum");
        };
        assert_eq!(update.symbol, native);
        let expected = match number {
            0 => BookUpdateKind::Snapshot,
            _ => BookUpdateKind::Delta,
        };
        assert_eq!(update.kind, expected);
        book.apply(&update).unwrap();
        // Levels beyond the depth are taken out, as Kraken tells of them no more.
        let (bids, asks) = book.len();
        assert!(bids <= 10 && asks <= 10, "{bids} bids and {asks} asks");
        assert!(book.best_bid() < book.best_ask());
    }
    let sent = &server.frames()[0];
    assert_eq!(sent["params"]["symbol"], json!([native]));
    assert_eq!(sent["params"]["depth"], 10);
    let class = (market == MarketType::Swap).then_some("derivatives");
    assert_eq!(sent["params"]["asset_class"].as_str(), class);
}

#[tokio::test]
async fn a_recorded_spot_book_keeps_its_checksums() {
    follows(MarketType::Spot, "XBT/USD", "BTC/USD", SPOT_BOOK).await;
}

#[tokio::test]
async fn a_recorded_contract_book_keeps_its_checksums() {
    follows(MarketType::Swap, "BTC/USD:USD", "PF_XBTUSD", SWAP_BOOK).await;
}

/// The recorded snapshot with a checksum that is not of this book.
fn wrong_book() -> Value {
    let line = SPOT_BOOK.lines().nth(1).unwrap();
    let mut message: Value = serde_json::from_str(line).unwrap();
    message["data"][0]["checksum"] = json!(1);
    message
}

#[tokio::test]
async fn a_book_that_differs_is_asked_for_again() {
    let server = server(recorded(SPOT_BOOK)[0].clone()).await;
    let stream = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let (mut events, _task) = stream.subscribe(book_of("BTC/USD"), 64).await.unwrap();
    assert!(matches!(next(&mut events).await, MarketDataEvent::Book(_)));
    server.push(wrong_book());
    let MarketDataEvent::Gap { symbol, .. } = next(&mut events).await else {
        panic!("no gap for a wrong checksum");
    };
    assert_eq!(symbol, "BTC/USD");
    let MarketDataEvent::Book(fresh) = next(&mut events).await else {
        panic!("no new book");
    };
    assert_eq!(fresh.kind, BookUpdateKind::Snapshot);
    let methods: Vec<String> = server
        .frames()
        .iter()
        .map(|frame| frame["method"].as_str().unwrap_or_default().to_string())
        .collect();
    assert_eq!(methods, ["subscribe", "unsubscribe", "subscribe"]);
    assert_eq!(server.connections().len(), 1);
}

/// The server refuses, or ignores, the request that repairs a book.
async fn repair_fails(refused: bool) {
    let subscriptions = Arc::new(AtomicUsize::new(0));
    let snapshot = recorded(SPOT_BOOK)[0].clone();
    let server = MockWs::start(move |frame| match frame["method"].as_str() {
        Some("subscribe") => match subscriptions.fetch_add(1, Ordering::SeqCst) {
            1 if refused => vec![refuse(frame)],
            1 => Vec::new(),
            _ => vec![accept(frame), snapshot.clone()],
        },
        _ => Vec::new(),
    })
    .await;
    let stream = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let (mut events, _task) = stream.subscribe(book_of("BTC/USD"), 64).await.unwrap();
    assert!(matches!(next(&mut events).await, MarketDataEvent::Book(_)));
    server.push(wrong_book());
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap { .. }
    ));
    let mut event = next(&mut events).await;
    if !matches!(event, MarketDataEvent::Reconnected { .. }) {
        // A repair without an answer is waited for before the connection goes.
        event = next(&mut events).await;
    }
    assert!(
        matches!(event, MarketDataEvent::Reconnected { .. }),
        "{event:?}"
    );
    let MarketDataEvent::Book(fresh) = next(&mut events).await else {
        panic!("no book after the new connection");
    };
    assert_eq!(fresh.kind, BookUpdateKind::Snapshot);
    assert_eq!(server.connections().len(), 2);
}

#[tokio::test]
async fn a_refused_repair_opens_the_connection_again() {
    repair_fails(true).await;
}

#[tokio::test]
async fn an_unanswered_repair_opens_the_connection_again() {
    repair_fails(false).await;
}

#[tokio::test]
async fn every_new_connection_starts_with_a_snapshot() {
    let server = server(recorded(SPOT_BOOK)[0].clone()).await;
    let stream = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let (mut events, _task) = stream.subscribe(book_of("BTC/USD"), 64).await.unwrap();
    assert!(matches!(next(&mut events).await, MarketDataEvent::Book(_)));
    for _ in 0..2 {
        server.disconnect();
        let event = next(&mut events).await;
        assert!(
            matches!(event, MarketDataEvent::Reconnected { .. }),
            "{event:?}"
        );
        let MarketDataEvent::Book(book) = next(&mut events).await else {
            panic!("no book after a new connection");
        };
        assert_eq!(book.kind, BookUpdateKind::Snapshot);
    }
}

#[tokio::test]
async fn trades_are_read() {
    let server = MockWs::start(|frame| vec![accept(frame)]).await;
    let stream = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let subscription = MarketDataSubscription {
        symbols: vec!["BTC/USD".into()],
        trades: true,
        book: false,
        book_depth: None,
    };
    let (mut events, _task) = stream.subscribe(subscription, 8).await.unwrap();
    server
        .until("the subscription", |s| !s.frames().is_empty())
        .await;
    // Old trades would be counted again after a new connection.
    assert_eq!(server.frames()[0]["params"]["snapshot"], false);
    server.push(json!({"channel": "trade", "type": "update", "data": [{
        "symbol": "BTC/USD", "side": "sell", "price": 48435.3, "qty": 0.00012,
        "ord_type": "market", "trade_id": 4_665_846, "timestamp": "2026-12-24T19:08:32.768993Z"
    }]}));
    let MarketDataEvent::Trade(trade) = next(&mut events).await else {
        panic!("no trade");
    };
    assert_eq!(trade.symbol, "BTC/USD");
    assert_eq!(trade.trade_id, "4665846");
    assert_eq!((trade.price, trade.quantity), (48435.3, 0.00012));
    assert_eq!(trade.ts_exchange_ms, 1_798_139_312_768);
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let server = MockWs::start(|frame| vec![refuse(frame)]).await;
    let stream = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let (mut events, task) = stream.subscribe(book_of("NOPE/USD"), 8).await.unwrap();
    let end = tokio::time::timeout(Duration::from_secs(8), events.recv()).await;
    assert!(end.expect("an end in time").is_none());
    task.await.unwrap();
    assert_eq!(server.connections().len(), 1);
}

#[tokio::test]
async fn an_observer_learns_of_a_refused_subscription() {
    let server = MockWs::start(|frame| vec![refuse(frame)]).await;
    let stream = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let (mut events, _task) = stream
        .subscribe_observed(book_of("NOPE/USD"), 8)
        .await
        .unwrap();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(8), events.recv())
            .await
            .expect("an event in time")
            .expect("an open stream");
        if let StreamObservation::SubscriptionResponse { success, .. } = event.payload {
            assert!(!success);
            break;
        }
    }
}
