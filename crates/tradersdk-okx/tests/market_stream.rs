//! The public stream of trades and order books.

mod common;

use common::*;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, StreamObservation,
    TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_okx::MarketStreamService;
use tradersdk_testkit::{MockHttp, MockWs};

/// A server that accepts every subscription, one answer a topic.
async fn socket() -> MockWs {
    MockWs::start(|frame| {
        let op = frame["op"].as_str().unwrap_or_default();
        let args = frame["args"].as_array().cloned().unwrap_or_default();
        args.iter()
            .map(|arg| json!({"id": frame["id"], "event": op, "arg": arg}))
            .collect()
    })
    .await
}

async fn service(socket: &MockWs) -> (MockHttp, MarketStreamService) {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let config = ExchangeConfig::new(MarketType::Swap)
        .http_host(server.url())
        .ws_host(socket.url());
    (server, MarketStreamService::with_config(config).unwrap())
}

fn subscription() -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec!["BTC/USDT".to_owned()],
        trades: true,
        book: true,
        book_depth: None,
    }
}

fn book(action: &str, previous: i64, sequence: i64, bids: Value) -> Value {
    json!({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": action,
        "data": [{
            "asks": [["47010", "3", "0", "1"]], "bids": bids,
            "ts": "1798085000000", "prevSeqId": previous, "seqId": sequence,
        }],
    })
}

async fn next(events: &mut mpsc::Receiver<MarketDataEvent>) -> MarketDataEvent {
    let event = tokio::time::timeout(Duration::from_secs(45), events.recv()).await;
    event.expect("an event").expect("the stream goes on")
}

async fn next_book(events: &mut mpsc::Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(book) => book,
        other => panic!("{other:?}"),
    }
}

fn operations(socket: &MockWs) -> Vec<String> {
    let frames = socket.frames();
    let ops = frames.iter().filter_map(|frame| frame["op"].as_str());
    ops.map(str::to_owned).collect()
}

#[tokio::test]
async fn snapshot_updates_and_trades_are_in_coins() {
    let socket = socket().await;
    let (_server, stream) = service(&socket).await;
    let (mut events, _task) = stream.subscribe(subscription(), 16).await.unwrap();
    socket
        .until("a subscription", |ws| !ws.frames().is_empty())
        .await;
    assert_eq!(socket.connections(), ["/ws/v5/public"]);
    let request = &socket.frames()[0];
    let id = request["id"].as_str().unwrap();
    assert!(id.len() <= 32 && id.chars().all(|c| c.is_ascii_alphanumeric()));
    assert_eq!(
        request["args"],
        json!([
            {"channel": "trades", "instId": "BTC-USDT-SWAP"},
            {"channel": "books", "instId": "BTC-USDT-SWAP"},
        ])
    );

    // An update ahead of the snapshot has nothing to change.
    socket.push(book("update", 1, 2, json!([])));
    socket.push(book(
        "snapshot",
        -1,
        10,
        json!([["47000", "250", "0", "4"]]),
    ));
    let snapshot = next_book(&mut events).await;
    assert_eq!(snapshot.kind, BookUpdateKind::Snapshot);
    assert_eq!(snapshot.symbol, "BTC-USDT-SWAP");
    assert_eq!(
        (snapshot.bids[0].price, snapshot.bids[0].quantity),
        (47000.0, 2.5)
    );
    assert!(snapshot.ts_local_ns > 0);

    socket.push(book("update", 10, 15, json!([["47000", "0", "0", "0"]])));
    let update = next_book(&mut events).await;
    assert_eq!(update.kind, BookUpdateKind::Delta);
    assert_eq!(update.bids[0].quantity, 0.0);
    // Nothing changed for a while: the same number twice.
    socket.push(book("update", 15, 15, json!([])));
    assert_eq!(next_book(&mut events).await.last_seq, Some(15));

    socket.push(json!({
        "arg": {"channel": "trades", "instId": "BTC-USDT-SWAP"},
        "data": [{
            "instId": "BTC-USDT-SWAP", "tradeId": "5", "px": "47000.5", "sz": "3",
            "side": "sell", "ts": "1798085000123",
        }],
    }));
    let MarketDataEvent::Trade(trade) = next(&mut events).await else {
        panic!("no trade")
    };
    assert_eq!((trade.price, trade.quantity), (47000.5, 0.03));
    assert_eq!(trade.taker_side, TakerSide::Sell);
    assert_eq!(trade.ts_exchange_ms, 1_798_085_000_123);
}

#[tokio::test]
async fn a_lost_update_is_a_gap_and_a_new_snapshot() {
    let socket = socket().await;
    let (_server, stream) = service(&socket).await;
    let (mut events, _task) = stream.subscribe(subscription(), 16).await.unwrap();
    socket
        .until("a subscription", |ws| !ws.frames().is_empty())
        .await;
    socket.push(book("snapshot", -1, 10, json!([])));
    next_book(&mut events).await;
    socket.push(book("update", 12, 20, json!([])));
    let MarketDataEvent::Gap { expected, got, .. } = next(&mut events).await else {
        panic!("no gap")
    };
    assert_eq!((expected, got), (Some(10), Some(12)));
    socket
        .until("a new subscription", |ws| ws.frames().len() == 3)
        .await;
    assert_eq!(
        operations(&socket),
        ["subscribe", "unsubscribe", "subscribe"]
    );
    // Updates on their way when the book was dropped are not passed on.
    socket.push(book("update", 20, 21, json!([])));
    socket.push(book("snapshot", -1, 30, json!([])));
    let fresh = next_book(&mut events).await;
    assert_eq!(
        (fresh.kind, fresh.last_seq),
        (BookUpdateKind::Snapshot, Some(30))
    );
}

#[tokio::test]
async fn a_lost_connection_or_a_notice_starts_over() {
    let socket = socket().await;
    let (_server, stream) = service(&socket).await;
    let (mut events, _task) = stream.subscribe(subscription(), 16).await.unwrap();
    socket
        .until("a subscription", |ws| !ws.frames().is_empty())
        .await;
    socket.push(book("snapshot", -1, 10, json!([])));
    next_book(&mut events).await;
    for (times, notice) in [(2, false), (3, true)] {
        if notice {
            socket.push(json!({"event": "notice", "code": "64008", "msg": "restarting"}));
        } else {
            socket.disconnect();
        }
        assert!(matches!(
            next(&mut events).await,
            MarketDataEvent::Reconnected { .. }
        ));
        assert_eq!(socket.connections().len(), times);
        // The old book is forgotten.
        socket.push(book("update", 10, 11, json!([])));
        socket.push(book("snapshot", -1, 10, json!([])));
        assert_eq!(next_book(&mut events).await.kind, BookUpdateKind::Snapshot);
    }
}

/// OKX closes after 30 silent seconds, and so does the client.
#[tokio::test]
async fn a_silent_stream_connects_again() {
    let socket = socket().await;
    let (_server, stream) = service(&socket).await;
    let (mut events, _task) = stream.subscribe(subscription(), 16).await.unwrap();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let socket = MockWs::start(|frame| {
        vec![json!({
            "id": frame["id"], "event": "error", "code": "60018",
            "msg": "Wrong URL or channel",
        })]
    })
    .await;
    let (_server, stream) = service(&socket).await;
    let (mut events, _task) = stream.subscribe(subscription(), 16).await.unwrap();
    let end = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    let end = end.expect("the stream ends");
    assert!(end.is_none(), "{end:?}");

    let (mut observed, _task) = stream.subscribe_observed(subscription(), 16).await.unwrap();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), observed.recv()).await;
        let event = event.expect("an event").expect("the stream goes on");
        if let StreamObservation::SubscriptionResponse { success, .. } = event.payload {
            assert!(!success);
            break;
        }
    }
}

#[tokio::test]
async fn a_stream_and_a_trader_of_one_config_load_the_list_once() {
    let server = tradersdk_testkit::MockHttp::start().await;
    common::mount(&server, MarketType::Swap);
    let socket = tradersdk_testkit::MockWs::start(|_| Vec::new()).await;
    let config =
        tradersdk_core::exchange::ExchangeConfig::new(tradersdk_core::exchange::MarketType::Swap)
            .http_host(server.url())
            .ws_host(socket.url());
    let trader = tradersdk_okx::OkxTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_okx::MarketStreamService::with_config(config).unwrap();
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SWAP).await;
}
