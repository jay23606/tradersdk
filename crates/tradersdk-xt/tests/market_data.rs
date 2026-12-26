//! Public trades and order books, from a local exchange.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, MarketType};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::{Answer, MockHttp, MockWs};
use tradersdk_xt::MarketStreamService;

const SPOT_BOOK: &str = "/v4/public/depth";
const FUTURES_BOOK: &str = "/future/market/v1/public/q/depth";

/// Answers to subscriptions, as XT gives them.
fn acknowledge(frame: &Value) -> Vec<Value> {
    match frame["method"].as_str() {
        Some("subscribe" | "SUBSCRIBE") => {
            vec![json!({"id": frame["id"], "code": 0, "msg": "success"})]
        }
        _ => Vec::new(),
    }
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
    tokio::time::timeout(Duration::from_secs(20), events.recv())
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

fn spot_book(version: u64) -> Answer {
    spot_ok(json!({
        "symbol": "btc_usdt", "timestamp": 1_798_085_400_000_i64, "lastUpdateId": version,
        "bids": [["47000.0", "0.5"]], "asks": [["47000.5", "0.3"]],
    }))
}

fn contract_book(version: u64) -> Answer {
    ok(json!({
        "t": 1_798_085_400_000_i64, "s": "btc_usdt", "u": version,
        "b": [["47000.0", "500"]], "a": [["47000.5", "300"]],
    }))
}

fn contract_change(first: u64, last: u64) -> Value {
    json!({
        "topic": "depth_update", "event": "depth_update@btc_usdt,100ms",
        "data": {"s": "btc_usdt", "pu": first - 1, "fu": first, "u": last,
                 "a": [], "b": [["47000.0", "700"], ["46999.0", "0"]],
                 "t": 1_798_085_400_100_i64},
    })
}

async fn asked(server: &MockHttp, path: &str, times: usize) {
    for _ in 0..2_000 {
        if server.requests_to("GET", path).len() >= times {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{path} was not asked for {times} times");
}

async fn exchange(market: MarketType, path: &str, books: Vec<Answer>) -> (MockHttp, MockWs) {
    let server = MockHttp::start().await;
    mount(&server, market);
    server.on_each("GET", path, books);
    (server, MockWs::start(acknowledge).await)
}

#[tokio::test]
async fn a_contract_book_is_followed_and_repaired() {
    let books = vec![contract_book(100), contract_book(111), contract_book(200)];
    let (server, socket) = exchange(MarketType::Swap, FUTURES_BOOK, books).await;
    let mut events = listen(MarketType::Swap, &server, &socket, SWAP, false, true).await;

    let snapshot = book(&mut events).await;
    assert_eq!(snapshot.kind, BookUpdateKind::Snapshot);
    assert_eq!(snapshot.symbol, "btc_usdt");
    assert_eq!(snapshot.last_seq, Some(100));
    // A level outside the snapshot stays unknown until it changes, so the most
    // that XT gives is asked for.
    assert_eq!(
        server.requests_to("GET", FUTURES_BOOK)[0]
            .field("level")
            .unwrap(),
        "500"
    );
    // 500 contracts of 0.0001 BTC.
    assert_eq!(snapshot.bids[0].quantity, 0.05);

    // Old news is left out, then the changes follow one another.
    socket.push(contract_change(90, 100));
    socket.push(contract_change(99, 103));
    let first = book(&mut events).await;
    assert_eq!(first.kind, BookUpdateKind::Delta);
    assert_eq!((first.prev_seq, first.last_seq), (None, Some(103)));
    assert_eq!(first.bids[0].quantity, 0.07);
    socket.push(contract_change(104, 105));
    let second = book(&mut events).await;
    assert_eq!((second.prev_seq, second.last_seq), (Some(103), Some(105)));

    // 106..109 are lost.
    socket.push(contract_change(110, 112));
    match next(&mut events).await {
        MarketDataEvent::Gap { expected, got, .. } => {
            assert_eq!((expected, got), (Some(106), Some(110)));
        }
        other => panic!("not a gap: {other:?}"),
    }
    let again = book(&mut events).await;
    assert_eq!(again.kind, BookUpdateKind::Snapshot);
    assert_eq!(again.last_seq, Some(111));
}

#[tokio::test]
async fn a_spot_book_and_its_trades() {
    let (server, socket) = exchange(MarketType::Spot, SPOT_BOOK, vec![spot_book(100)]).await;
    let mut events = listen(MarketType::Spot, &server, &socket, SPOT, true, true).await;
    let snapshot = book(&mut events).await;
    assert_eq!(snapshot.last_seq, Some(100));
    assert_eq!(snapshot.asks[0].quantity, 0.3);

    socket.push(json!({
        "topic": "depth_update", "event": "depth_update@btc_usdt",
        "data": {"s": "btc_usdt", "fi": 101, "i": 102, "a": [["47000.5", "0"]]},
    }));
    let change = book(&mut events).await;
    assert_eq!(change.last_seq, Some(102));
    assert_eq!(change.asks[0].quantity, 0.0);
    assert!(change.bids.is_empty());

    // As above, XT leaves out a side that has not changed.
    socket.push(json!({
        "topic": "depth_update", "event": "depth_update@btc_usdt",
        "data": {"s": "btc_usdt", "fi": 103, "i": 103, "b": [["47000.0", "0.7"]]},
    }));
    let change = book(&mut events).await;
    assert_eq!((change.prev_seq, change.last_seq), (Some(102), Some(103)));
    assert_eq!((change.asks.len(), change.bids[0].quantity), (0, 0.7));

    // `b`: the buyer was the maker, so the taker sold.
    socket.push(json!({
        "topic": "trade", "event": "trade@btc_usdt",
        "data": {"s": "btc_usdt", "i": "77", "t": 1_798_085_400_200_i64,
                 "p": "47000.5", "q": "0.02", "b": true},
    }));
    match next(&mut events).await {
        MarketDataEvent::Trade(trade) => {
            assert_eq!(trade.trade_id, "77");
            assert_eq!(trade.taker_side, TakerSide::Sell);
            assert_eq!(trade.quantity, 0.02);
            assert_eq!(trade.ts_exchange_ms, 1_798_085_400_200);
        }
        other => panic!("not a trade: {other:?}"),
    }
}

#[tokio::test]
async fn contract_trades_are_in_coins() {
    let (server, socket) = exchange(MarketType::Swap, FUTURES_BOOK, vec![contract_book(1)]).await;
    let mut events = listen(MarketType::Swap, &server, &socket, SWAP, true, false).await;
    socket
        .until("subscribed", |seen| !seen.frames().is_empty())
        .await;
    socket.push(json!({
        "topic": "trade", "event": "trade@btc_usdt",
        "data": {"s": "btc_usdt", "p": "47000.5", "a": "25", "m": "BID",
                 "t": 1_798_085_400_200_i64},
    }));
    match next(&mut events).await {
        MarketDataEvent::Trade(trade) => {
            assert_eq!(trade.quantity, 0.0025);
            assert_eq!(trade.taker_side, TakerSide::Buy);
        }
        other => panic!("not a trade: {other:?}"),
    }
    assert!(server.requests_to("GET", FUTURES_BOOK).is_empty());
}

/// XT refuses every snapshot after a gap: the connection is opened again and
/// the book starts anew.
#[tokio::test]
async fn a_book_that_cannot_be_repaired_drops_the_connection() {
    let mut books = vec![contract_book(100)];
    books.extend((0..5).map(|_| refused("invalid_symbol", "no book")));
    books.push(contract_book(300));
    let (server, socket) = exchange(MarketType::Swap, FUTURES_BOOK, books).await;
    let mut events = listen(MarketType::Swap, &server, &socket, SWAP, false, true).await;
    assert_eq!(book(&mut events).await.last_seq, Some(100));
    socket.push(contract_change(99, 101));
    book(&mut events).await;
    socket.push(contract_change(110, 112));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap { .. }
    ));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    let again = book(&mut events).await;
    assert_eq!(again.kind, BookUpdateKind::Snapshot);
    assert_eq!(again.last_seq, Some(300));
    assert!(socket.connections().len() >= 2);
}

#[tokio::test]
async fn a_lost_connection_is_followed_by_a_new_book() {
    let books = vec![spot_book(100), spot_book(200)];
    let (server, socket) = exchange(MarketType::Spot, SPOT_BOOK, books).await;
    let mut events = listen(MarketType::Spot, &server, &socket, SPOT, false, true).await;
    assert_eq!(book(&mut events).await.last_seq, Some(100));
    socket.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    let again = book(&mut events).await;
    assert_eq!(again.kind, BookUpdateKind::Snapshot);
    assert_eq!(again.last_seq, Some(200));
    asked(&server, SPOT_BOOK, 2).await;
}

/// A server that answers nothing is not waited for.
#[tokio::test]
async fn an_unanswered_subscription_reconnects() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let socket = MockWs::start(|_| Vec::new()).await;
    let _events = listen(MarketType::Swap, &server, &socket, SWAP, true, false).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        while socket.connections().len() < 2 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a second connection");
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let socket = MockWs::start(|frame: &Value| {
        vec![json!({"id": frame["id"], "code": 1, "msg": "checkSymbol error"})]
    })
    .await;
    let mut events = listen(MarketType::Swap, &server, &socket, SWAP, true, false).await;
    let end = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    assert!(end.expect("the stream ends").is_none());
}

#[tokio::test]
async fn an_unknown_symbol_is_an_error_at_once() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    let config = ExchangeConfig::new(MarketType::Spot)
        .http_host(server.url())
        .ws_host("ws://127.0.0.1:9");
    let service = MarketStreamService::with_config(config).unwrap();
    let subscription = MarketDataSubscription {
        symbols: vec!["NOPE/USDT".to_owned()],
        trades: true,
        book: false,
        book_depth: None,
    };
    let error = service.subscribe(subscription, 8).await.err().unwrap();
    let error = error.downcast_ref::<ExchangeError>().unwrap();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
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
    let trader = tradersdk_xt::XtTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_xt::MarketStreamService::with_config(config).unwrap();
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SWAP).await;
}
