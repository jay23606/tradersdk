//! Public trades and order books, from a local exchange.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_mexc::MarketStreamService;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

const FUTURES_BOOK: &str = "/api/v1/contract/depth/BTC_USDT";

/// Answers to subscriptions, as MEXC gives them.
fn acknowledge(frame: &Value) -> Vec<Value> {
    match frame["method"].as_str() {
        Some("SUBSCRIPTION") => {
            let channels: Vec<&str> = frame["params"]
                .as_array()
                .unwrap()
                .iter()
                .map(|channel| channel.as_str().unwrap())
                .collect();
            vec![json!({"id": 0, "code": 0, "msg": channels.join(",")})]
        }
        Some(method @ ("sub.depth" | "sub.deal")) => {
            vec![json!({"channel": format!("rs.{method}"), "data": "success"})]
        }
        _ => Vec::new(),
    }
}

async fn stream(
    market: MarketType,
    symbol: &str,
    trades: bool,
    book: bool,
) -> (MockHttp, MockWs, Receiver<MarketDataEvent>) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let socket = MockWs::start(acknowledge).await;
    let events = listen(market, &server, &socket, symbol, trades, book).await;
    (server, socket, events)
}

async fn listen(
    market: MarketType,
    server: &MockHttp,
    socket: &MockWs,
    symbol: &str,
    trades: bool,
    book: bool,
) -> Receiver<MarketDataEvent> {
    let config = ExchangeConfig::new(market)
        .http_host(server.url())
        .ws_host(socket.url());
    let service = MarketStreamService::with_config(config).unwrap();
    let subscription = MarketDataSubscription {
        symbols: vec![symbol.to_owned()],
        trades,
        book,
        book_depth: None,
    };
    let (events, _task) = service.subscribe(subscription, 64).await.unwrap();
    events
}

async fn next(events: &mut Receiver<MarketDataEvent>) -> MarketDataEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
        .expect("the stream goes on")
}

async fn book(events: &mut Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(update) => update,
        other => panic!("not a book: {other:?}"),
    }
}

fn contract_book(version: u64) -> Answer {
    ok(json!({
        "asks": [[47000.5, 300, 1]], "bids": [[47000.0, 500, 2]],
        "version": version, "timestamp": 1_798_085_400_000_i64,
    }))
}

fn contract_change(begin: u64, end: u64) -> Value {
    json!({
        "channel": "push.depth", "symbol": "BTC_USDT", "ts": 1_798_085_400_100_i64,
        "data": {"begin": begin, "end": end, "version": end,
                 "asks": [], "bids": [[47000.0, 700, 3], [46999.0, 0, 0]]},
    })
}

async fn until_book_is_asked(server: &MockHttp, times: usize) {
    for _ in 0..1_000 {
        if server.requests_to("GET", FUTURES_BOOK).len() >= times {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("the book was not asked for {times} times");
}

#[tokio::test]
async fn a_contract_book_is_followed_and_repaired() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    server.on_each(
        "GET",
        FUTURES_BOOK,
        vec![contract_book(100), contract_book(111), contract_book(200)],
    );
    let socket = MockWs::start(acknowledge).await;
    let mut events = listen(MarketType::Swap, &server, &socket, SWAP, false, true).await;

    let snapshot = book(&mut events).await;
    assert_eq!(snapshot.kind, BookUpdateKind::Snapshot);
    assert_eq!(snapshot.symbol, "BTC_USDT");
    assert_eq!(snapshot.last_seq, Some(100));
    // 500 contracts of 0.0001 BTC.
    assert_eq!(snapshot.bids[0].quantity, 0.05);

    // Old news is left out, then the changes follow one another.
    socket.push(contract_change(90, 100));
    socket.push(contract_change(99, 101));
    let first = book(&mut events).await;
    assert_eq!(first.kind, BookUpdateKind::Delta);
    assert_eq!((first.prev_seq, first.last_seq), (None, Some(101)));
    assert_eq!(
        (first.bids[0].quantity, first.bids[1].quantity),
        (0.07, 0.0)
    );
    socket.push(contract_change(102, 103));
    let second = book(&mut events).await;
    assert_eq!((second.prev_seq, second.last_seq), (Some(101), Some(103)));

    // A lost change: a gap, then a new snapshot.
    socket.push(contract_change(110, 111));
    match next(&mut events).await {
        MarketDataEvent::Gap { expected, got, .. } => {
            assert_eq!((expected, got), (Some(104), Some(110)));
        }
        other => panic!("not a gap: {other:?}"),
    }
    assert_eq!(book(&mut events).await.last_seq, Some(111));

    // A lost connection: say so, subscribe again, start the book again.
    socket.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    let again = book(&mut events).await;
    assert_eq!(again.kind, BookUpdateKind::Snapshot);
    assert_eq!(again.last_seq, Some(200));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_older_than_the_changes_is_asked_for_again() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    // The changes come right behind the acknowledgement, so they are there
    // before the book is asked for.
    let socket = MockWs::start(|frame: &Value| {
        let mut answers = acknowledge(frame);
        if frame["method"] == "sub.depth" {
            answers.extend([contract_change(150, 151), contract_change(152, 153)]);
        }
        answers
    })
    .await;
    let asked = Arc::new(AtomicUsize::new(0));
    server.on_fn("GET", FUTURES_BOOK, move |_| {
        if asked.fetch_add(1, Ordering::SeqCst) > 0 {
            return contract_book(151);
        }
        // Let the changes be read before the answer arrives.
        std::thread::sleep(Duration::from_millis(200));
        contract_book(100)
    });
    let mut events = listen(MarketType::Swap, &server, &socket, SWAP, false, true).await;

    let snapshot = book(&mut events).await;
    assert_eq!(snapshot.kind, BookUpdateKind::Snapshot);
    assert_eq!(snapshot.last_seq, Some(151));
    assert_eq!(book(&mut events).await.last_seq, Some(153));
    until_book_is_asked(&server, 2).await;
}

#[tokio::test]
async fn contract_trades_are_in_coins_and_oldest_first() {
    let (_server, socket, mut events) = stream(MarketType::Swap, SWAP, true, false).await;
    socket
        .until("the subscription", |socket| !socket.frames().is_empty())
        .await;
    assert_eq!(
        socket.frames()[0],
        json!({"method": "sub.deal", "param": {"symbol": "BTC_USDT", "reduce": false}})
    );
    socket.push(json!({
        "channel": "push.deal", "symbol": "BTC_USDT", "ts": 1_798_085_400_100_i64,
        "data": [
            {"p": 47001.0, "v": 20, "T": 2, "O": 1, "M": 2, "t": 1_798_085_400_090_i64, "i": "2"},
            {"p": 47000.0, "v": 10, "T": 1, "O": 1, "M": 2, "t": 1_798_085_400_080_i64, "i": "1"},
        ],
    }));
    for (id, price, size, side, time) in [
        ("1", 47000.0, 0.001, TakerSide::Buy, 1_798_085_400_080),
        ("2", 47001.0, 0.002, TakerSide::Sell, 1_798_085_400_090),
    ] {
        let MarketDataEvent::Trade(trade) = next(&mut events).await else {
            panic!("not a trade");
        };
        assert_eq!(trade.trade_id, id);
        assert_eq!((trade.price, trade.quantity), (price, size));
        assert_eq!(trade.taker_side, side);
        assert_eq!(trade.ts_exchange_ms, time);
        assert!(trade.ts_local_ns > 0);
    }
}

/// The protobuf frames of spot in `tests/data` were recorded from
/// `wss://wbs-api.mexc.com/ws` on 2026-12-24.
fn frame(name: &str) -> Vec<u8> {
    let path = format!("{}/tests/data/{name}.bin", env!("CARGO_MANIFEST_DIR"));
    std::fs::read(&path).unwrap_or_else(|error| panic!("{path}: {error}"))
}

#[tokio::test]
async fn recorded_spot_frames_are_read() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    server.on(
        "GET",
        "/api/v3/depth",
        Answer::json(json!({
            "lastUpdateId": 90_270_085_650_u64,
            "bids": [["49466.86", "2.5"]], "asks": [["49466.87", "1.5"]],
        })),
    );
    let socket = MockWs::start(acknowledge).await;
    let mut events = listen(MarketType::Spot, &server, &socket, SPOT, true, true).await;

    let snapshot = book(&mut events).await;
    assert_eq!(snapshot.kind, BookUpdateKind::Snapshot);
    assert_eq!(snapshot.symbol, "BTCUSDT");

    socket.push_bytes("", frame("spot_depth_1"));
    socket.push_bytes("", frame("spot_depth_2"));
    socket.push_bytes("", frame("spot_deals_1"));
    let first = book(&mut events).await;
    assert_eq!(first.first_seq, Some(90_270_085_643));
    assert_eq!(first.last_seq, Some(90_270_085_713));
    assert_eq!(
        (first.asks[0].price, first.asks[0].quantity),
        (49468.61, 0.0)
    );
    assert_eq!(
        (first.bids[0].price, first.bids[0].quantity),
        (49466.86, 2.72779615)
    );
    let second = book(&mut events).await;
    assert_eq!(second.prev_seq, Some(90_270_085_713));
    assert_eq!(second.first_seq, Some(90_270_085_714));
    let MarketDataEvent::Trade(trade) = next(&mut events).await else {
        panic!("not a trade");
    };
    assert_eq!((trade.price, trade.quantity), (49466.86, 0.20215554));
    assert_eq!(trade.taker_side, TakerSide::Sell);
}

#[tokio::test]
async fn a_refused_or_unknown_subscription_ends_the_stream() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    let socket = MockWs::start(|frame| match frame["method"].as_str() {
        Some("SUBSCRIPTION") => vec![json!({
            "id": 0, "code": 0,
            "msg": "Not Subscribed successfully! [spot@x].  Reason： Blocked! ",
        })],
        _ => Vec::new(),
    })
    .await;
    for symbol in [SPOT, "NOPE/USDT"] {
        let mut events = listen(MarketType::Spot, &server, &socket, symbol, true, false).await;
        let end = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
        assert!(end.expect("an end in time").is_none(), "{symbol}");
    }
    assert_eq!(socket.connections().len(), 1);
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
    let trader = tradersdk_mexc::MexcTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_mexc::MarketStreamService::with_config(config).unwrap();
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SWAP).await;
}
