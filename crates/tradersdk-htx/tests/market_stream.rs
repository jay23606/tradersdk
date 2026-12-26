//! Order books and trades as they happen.

mod common;

use common::*;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tradersdk_core::exchange::MarketType;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_htx::MarketStreamService;
use tradersdk_testkit::{MockHttp, MockWs};

/// Accept every subscription. Snapshots are pushed by the tests.
fn accept(frame: &Value) -> Vec<Value> {
    if frame["sub"].is_string() {
        vec![json!({"id": frame["id"], "status": "ok", "subbed": frame["sub"]})]
    } else {
        Vec::new()
    }
}

async fn stream(
    market: MarketType,
    symbol: &str,
    trades: bool,
) -> (MockHttp, MockWs, mpsc::Receiver<MarketDataEvent>) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let ws = MockWs::start(accept).await;
    let service = MarketStreamService::new(false, market)
        .with_ws_url(ws.url())
        .with_rest_url(server.url());
    let subscription = MarketDataSubscription {
        symbols: vec![symbol.into()],
        trades,
        book: true,
        book_depth: Some(20),
    };
    let (events, _handle) = service.subscribe(subscription, 64).await.unwrap();
    (server, ws, events)
}

async fn next(events: &mut mpsc::Receiver<MarketDataEvent>) -> MarketDataEvent {
    tokio::time::timeout(MockWs::PATIENCE, events.recv())
        .await
        .expect("an event")
        .expect("an open stream")
}

async fn book(events: &mut mpsc::Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(book) => book,
        other => panic!("not a book: {other:?}"),
    }
}

fn requests(ws: &MockWs, kind: &str) -> usize {
    let frames = ws.frames();
    frames
        .iter()
        .filter(|frame| frame[kind].is_string())
        .count()
}

const SPOT_BOOK: &str = "market.btcusdt.mbp.150";

fn update(prev: u64, seq: u64, amount: f64) -> Value {
    json!({"ch": SPOT_BOOK, "ts": 1_798_126_002_000_i64, "tick": {
        "seqNum": seq, "prevSeqNum": prev, "bids": [[47000.0, amount]],
    }})
}

fn snapshot(seq: u64) -> Value {
    json!({
        "id": "snapshot", "rep": SPOT_BOOK, "status": "ok", "ts": 1_798_126_001_000_i64,
        "data": {"seqNum": seq, "bids": [[47000.0, 0.5]], "asks": [[47001.0, 0.25]]},
    })
}

/// A snapshot older than the updates is asked for again, a missing update is
/// reported and followed by a new snapshot, and so is a lost connection.
#[tokio::test]
async fn a_spot_book_follows_its_numbers() {
    let (_server, ws, mut events) = stream(MarketType::Spot, SPOT, false).await;
    ws.until("a snapshot asked", |ws| requests(ws, "req") == 1)
        .await;
    ws.push(update(101, 102, 0.1));
    ws.push(snapshot(100));
    ws.until("asked again", |ws| requests(ws, "req") == 2).await;
    ws.push(snapshot(101));
    let first = book(&mut events).await;
    assert_eq!(
        (first.kind, first.last_seq),
        (BookUpdateKind::Snapshot, Some(101))
    );
    assert_eq!(first.asks[0].quantity, 0.25);
    let kept = book(&mut events).await;
    assert_eq!((kept.prev_seq, kept.last_seq), (Some(101), Some(102)));

    ws.push(update(102, 103, 0.2));
    let delta = book(&mut events).await;
    assert_eq!(
        (delta.kind, delta.prev_seq, delta.last_seq),
        (BookUpdateKind::Delta, Some(102), Some(103))
    );

    ws.push(update(105, 106, 0.3));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap {
            expected: Some(103),
            got: Some(105),
            ..
        }
    ));
    ws.until("a new snapshot asked", |ws| requests(ws, "req") == 3)
        .await;
    ws.push(snapshot(106));
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Snapshot);

    ws.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    ws.until("subscribed again", |ws| requests(ws, "req") == 4)
        .await;
}

fn depth(event: &str, version: u64) -> Value {
    json!({"ch": "market.BTC-USDT.depth.size_20.high_freq", "ts": 1_798_126_002_000_i64,
    "tick": {"event": event, "version": version, "bids": [[47000, 50]], "asks": [[47001, 3]]}})
}

#[tokio::test]
async fn a_contract_book_is_in_coins_and_starts_again_after_a_gap() {
    let (_server, ws, mut events) = stream(MarketType::Swap, SWAP, false).await;
    ws.until("subscribed", |ws| requests(ws, "sub") == 1).await;
    assert_eq!(ws.frames()[0]["data_type"], "incremental");
    ws.push(depth("snapshot", 7));
    let first = book(&mut events).await;
    assert_eq!(first.kind, BookUpdateKind::Snapshot);
    // Fifty contracts of 0.001 BTC.
    assert_eq!(first.bids[0].quantity, 0.05);
    assert_eq!(first.asks[0].quantity, 0.003);
    ws.push(depth("update", 8));
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Delta);
    ws.push(depth("update", 10));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap {
            expected: Some(9),
            got: Some(10),
            ..
        }
    ));
    ws.until("subscribed anew", |ws| {
        requests(ws, "unsub") == 1 && requests(ws, "sub") == 2
    })
    .await;
    ws.push(depth("update", 11));
    ws.push(depth("snapshot", 20));
    let again = book(&mut events).await;
    assert_eq!(
        (again.kind, again.last_seq),
        (BookUpdateKind::Snapshot, Some(20))
    );
}

/// A book that HTX does not start again after a gap must not stay silent.
#[tokio::test]
async fn a_refused_new_start_of_a_book_connects_again() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let ws = MockWs::start(|frame| {
        let id = frame["id"].as_str().unwrap_or_default();
        match id.starts_with("again-") && frame["sub"].is_string() {
            true => vec![json!({"id": id, "status": "error", "err-msg": "too many requests"})],
            false => accept(frame),
        }
    })
    .await;
    let subscription = MarketDataSubscription {
        symbols: vec![SWAP.into()],
        trades: false,
        book: true,
        book_depth: Some(20),
    };
    let (mut events, _handle) = MarketStreamService::new(false, MarketType::Swap)
        .with_ws_url(ws.url())
        .with_rest_url(server.url())
        .subscribe(subscription, 64)
        .await
        .unwrap();
    ws.until("subscribed", |ws| requests(ws, "sub") == 1).await;
    ws.push(depth("snapshot", 7));
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Snapshot);
    ws.push(depth("update", 10));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap { .. }
    ));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
}

#[tokio::test]
async fn trades_are_in_coins_and_in_dollars_on_coin_contracts() {
    for (market, symbol, native, amount, wanted) in [
        (MarketType::Spot, SPOT, "btcusdt", 0.5, 0.5),
        // Contracts of 0.001 coins and of 100 dollars, counted on both sides.
        (MarketType::Swap, SWAP, "BTC-USDT", 50.0, 0.025),
        (MarketType::Swap, INVERSE, "BTC-USD", 4.0, 200.0),
    ] {
        let (_server, ws, mut events) = stream(market, symbol, true).await;
        ws.until("subscribed", |ws| requests(ws, "sub") >= 2).await;
        ws.push(json!({
            "ch": format!("market.{native}.trade.detail"), "ts": 1_798_126_002_000_i64,
            // A cancelled one comes in between and is no trade.
            "tick": {"data": [{
                "id": 30, "tradeId": 30, "amount": 8, "price": 46999,
                "direction": "cancel", "ts": 1_798_126_002_000_i64,
            }, {
                "id": 31, "tradeId": 31, "amount": amount, "price": 47000,
                "direction": "sell", "ts": 1_798_126_002_000_i64,
            }]},
        }));
        let MarketDataEvent::Trade(trade) = next(&mut events).await else {
            panic!("not a trade");
        };
        assert_eq!(trade.quantity, wanted, "{native}");
        assert_eq!(
            (trade.symbol.as_str(), trade.taker_side),
            (native, TakerSide::Sell)
        );
    }
}

/// HTX packs what it sends with gzip and drops a client that does not answer
/// its pings.
#[tokio::test]
async fn a_packed_ping_is_answered() {
    let (_server, ws, _events) = stream(MarketType::Swap, SWAP, false).await;
    ws.until("subscribed", |ws| requests(ws, "sub") == 1).await;
    let packed: [u8; 42] = [
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xab, 0x56, 0x2a, 0xc8, 0xcc,
        0x4b, 0x57, 0xb2, 0x32, 0x34, 0xb1, 0x34, 0x32, 0x31, 0x32, 0x30, 0x31, 0x37, 0x36, 0x30,
        0x32, 0xaf, 0x05, 0x00, 0x6c, 0x9f, 0xbb, 0x7a, 0x16, 0x00, 0x00, 0x00,
    ];
    ws.push_bytes("", packed.to_vec());
    let pong = json!({"pong": 1_492_420_473_027_i64});
    ws.until("a pong", |ws| ws.frames().contains(&pong)).await;
}

/// Spot trades and the spot book come over two sockets. When one of them
/// breaks, the reader drops its book at `Reconnected`, so the book starts anew.
#[tokio::test]
async fn a_break_of_the_trades_socket_starts_the_book_anew() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    // The first subscription to trades stays without an answer, so that
    // socket alone is given up.
    let asked = AtomicUsize::new(0);
    let ws = MockWs::start(move |frame| {
        let trades = frame["sub"]
            .as_str()
            .is_some_and(|topic| topic.ends_with(".trade.detail"));
        match trades && asked.fetch_add(1, Ordering::SeqCst) == 0 {
            true => Vec::new(),
            false => accept(frame),
        }
    })
    .await;
    let subscription = MarketDataSubscription {
        symbols: vec![SPOT.into()],
        trades: true,
        book: true,
        book_depth: Some(20),
    };
    let (mut events, _handle) = MarketStreamService::new(false, MarketType::Spot)
        .with_ws_url(ws.url())
        .with_rest_url(server.url())
        .subscribe(subscription, 64)
        .await
        .unwrap();
    ws.until("a snapshot asked", |ws| requests(ws, "req") == 1)
        .await;
    ws.push(snapshot(100));
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Snapshot);

    let event = tokio::time::timeout(Duration::from_secs(20), events.recv()).await;
    assert!(matches!(
        event,
        Ok(Some(MarketDataEvent::Reconnected { .. }))
    ));
    ws.until("a new snapshot asked", |ws| requests(ws, "req") == 2)
        .await;
    // Nothing of the old book is passed on before the new snapshot.
    ws.push(update(100, 101, 0.1));
    ws.push(snapshot(101));
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Snapshot);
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
    let trader = tradersdk_htx::HtxTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_htx::MarketStreamService::with_config(config);
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SWAP).await;
}
