//! Public trades and books from a local server.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType, PublicTrade,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_phemex::MarketStreamService;
use tradersdk_testkit::{MockHttp, MockWs};

async fn server(refused: &'static str) -> (MockHttp, MockWs) {
    let socket = MockWs::start(move |frame| {
        let id = frame["id"].clone();
        match frame["method"].as_str() {
            Some("server.ping") => vec![json!({"error": null, "id": id, "result": "pong"})],
            Some(method) if method == refused => {
                let error = json!({"code": 6001, "message": "invalid argument"});
                vec![json!({"error": error, "id": id, "result": null})]
            }
            _ => vec![json!({"error": null, "id": id, "result": {"status": "success"}})],
        }
    })
    .await;
    let http = MockHttp::start().await;
    mount(&http);
    (http, socket)
}

async fn subscribed(
    server: &(MockHttp, MockWs),
    market: MarketType,
    symbol: &str,
    depth: Option<u32>,
) -> Receiver<MarketDataEvent> {
    let stream = MarketStreamService::new(false, market)
        .with_http_url(server.0.url())
        .with_ws_url(server.1.url());
    let mut wanted = MarketDataSubscription::trades_and_book(&[symbol]);
    wanted.book_depth = depth;
    let (events, _task) = stream.subscribe(wanted, 64).await.unwrap();
    server
        .1
        .until("both subscriptions", |socket| requests(socket).len() >= 2)
        .await;
    events
}

/// Method and parameters of everything asked, without the pings.
fn requests(socket: &MockWs) -> Vec<(String, Value)> {
    socket
        .frames()
        .iter()
        .filter(|frame| frame["method"] != "server.ping")
        .map(|frame| {
            let method = frame["method"].as_str().unwrap_or_default();
            (method.to_owned(), frame["params"].clone())
        })
        .collect()
}

async fn next(events: &mut Receiver<MarketDataEvent>) -> MarketDataEvent {
    let event = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    event.expect("no event").expect("the stream ended")
}

async fn book(events: &mut Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(update) => update,
        other => panic!("not a book: {other:?}"),
    }
}

async fn trade(events: &mut Receiver<MarketDataEvent>) -> PublicTrade {
    match next(events).await {
        MarketDataEvent::Trade(trade) => trade,
        other => panic!("not a trade: {other:?}"),
    }
}

/// A book message of a USDT contract.
fn linear(kind: &str, sequence: u64, bid: &str, ask: &str) -> Value {
    let side = |price: &str| match price {
        "" => json!([]),
        price => json!([[price, "1.5"]]),
    };
    json!({
        "symbol": "BTCUSDT", "type": kind, "sequence": sequence,
        "timestamp": 1_700_000_000_000_000_000_i64,
        "orderbook_p": {"bids": side(bid), "asks": side(ask)},
    })
}

#[tokio::test]
async fn each_market_asks_for_its_own_channels() {
    for (market, symbol, depth, expected) in [
        (
            MarketType::Swap,
            SWAP,
            None,
            [
                ("trade_p", json!(["BTCUSDT"])),
                ("orderbook_p", json!(["BTCUSDT", true])),
            ],
        ),
        (
            MarketType::Swap,
            SWAP,
            Some(7),
            [
                ("trade_p", json!(["BTCUSDT"])),
                ("orderbook_p", json!(["BTCUSDT", false, 10])),
            ],
        ),
        (
            MarketType::Swap,
            INVERSE,
            None,
            [
                ("trade", json!(["BTCUSD"])),
                ("orderbook", json!(["BTCUSD", false, 30])),
            ],
        ),
        (
            MarketType::Spot,
            SPOT,
            Some(500),
            [
                ("trade", json!(["sBTCUSDT"])),
                ("orderbook", json!(["sBTCUSDT", false, 30])),
            ],
        ),
    ] {
        let server = server("").await;
        let _events = subscribed(&server, market, symbol, depth).await;
        let expected = expected.map(|(topic, params)| (format!("{topic}.subscribe"), params));
        assert_eq!(requests(&server.1), expected, "{symbol}");
    }
}

#[tokio::test]
async fn a_book_is_a_snapshot_and_its_updates() {
    let server = server("").await;
    let mut events = subscribed(&server, MarketType::Swap, SWAP, None).await;
    // An update before the snapshot has nothing to change.
    server.1.push(linear("incremental", 90, "99", "101"));
    server.1.push(linear("snapshot", 100, "99", "101"));
    server.1.push(linear("incremental", 105, "100", ""));
    // A snapshot older than the book is not applied.
    server.1.push(linear("snapshot", 101, "90", "101"));
    server.1.push(linear("incremental", 110, "", "102"));
    // USDT contracts split one moment into messages with one number.
    server.1.push(linear("incremental", 110, "100.5", ""));

    let first = book(&mut events).await;
    assert_eq!(
        (first.kind, first.last_seq),
        (BookUpdateKind::Snapshot, Some(100))
    );
    assert_eq!((first.bids[0].price, first.bids[0].quantity), (99.0, 1.5));
    assert_eq!(first.ts_exchange_ms, 1_700_000_000_000);
    assert!(first.ts_local_ns > 0);
    let second = book(&mut events).await;
    assert_eq!(
        (second.kind, second.prev_seq, second.last_seq),
        (BookUpdateKind::Delta, Some(100), Some(105))
    );
    let third = book(&mut events).await;
    assert_eq!((third.prev_seq, third.last_seq), (Some(105), Some(110)));
    let fourth = book(&mut events).await;
    assert_eq!((fourth.prev_seq, fourth.last_seq), (Some(110), Some(110)));
}

/// Out of order or crossed: the book is told lost and asked for again.
#[tokio::test]
async fn a_broken_book_is_asked_for_again() {
    for broken in [
        linear("incremental", 99, "99", ""),
        linear("incremental", 120, "103", ""),
    ] {
        let server = server("").await;
        let mut events = subscribed(&server, MarketType::Swap, SWAP, None).await;
        server.1.push(linear("snapshot", 100, "99", "101"));
        book(&mut events).await;
        server.1.push(broken);
        let event = next(&mut events).await;
        assert!(
            matches!(&event, MarketDataEvent::Gap { symbol, .. } if symbol == "BTCUSDT"),
            "{event:?}"
        );
        server
            .1
            .until("a new subscription", |socket| requests(socket).len() == 4)
            .await;
        let asked = requests(&server.1);
        assert_eq!(
            asked[2],
            ("orderbook_p.unsubscribe".to_owned(), json!(["BTCUSDT"]))
        );
        assert_eq!(asked[3], asked[1]);
        // Updates of the old subscription are dropped until the snapshot.
        server.1.push(linear("incremental", 130, "99", ""));
        server.1.push(linear("snapshot", 140, "99", "101"));
        let fresh = book(&mut events).await;
        assert_eq!(
            (fresh.kind, fresh.last_seq),
            (BookUpdateKind::Snapshot, Some(140))
        );
    }
}

/// A book that cannot be asked for again does not end the stream.
#[tokio::test]
async fn a_refused_repair_connects_again() {
    let server = server("orderbook_p.unsubscribe").await;
    let mut events = subscribed(&server, MarketType::Swap, SWAP, None).await;
    server.1.push(linear("snapshot", 100, "99", "101"));
    book(&mut events).await;
    server.1.push(linear("incremental", 99, "99", ""));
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
async fn a_lost_connection_is_told_and_made_again() {
    let server = server("").await;
    let mut events = subscribed(&server, MarketType::Swap, SWAP, None).await;
    server.1.push(linear("snapshot", 100, "99", "101"));
    book(&mut events).await;
    server.1.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    server
        .1
        .until("both again", |socket| requests(socket).len() == 4)
        .await;
    assert_eq!(server.1.connections().len(), 2);
    // The book of before the loss does not take updates.
    server.1.push(linear("incremental", 105, "99", ""));
    server.1.push(linear("snapshot", 110, "99", "101"));
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Snapshot);
}

/// The first message of trades is history. Newest first on the wire, oldest
/// first in the events, in base coins.
#[tokio::test]
async fn trades_come_oldest_first_and_without_history() {
    let server = server("").await;
    let mut events = subscribed(&server, MarketType::Spot, SPOT, None).await;
    let message = |kind: &str, rows: Value| json!({"symbol": "sBTCUSDT", "type": kind, "sequence": 7, "trades": rows});
    let old = json!([[1_000_000, "Buy", 4_900_000_000_000_i64, 1]]);
    server.1.push(message("snapshot", old));
    let new = json!([
        [
            1_700_000_000_002_000_000_i64,
            "Sell",
            4_950_000_000_000_i64,
            200_000
        ],
        [
            1_700_000_000_001_000_000_i64,
            "Buy",
            4_940_000_000_000_i64,
            100_000
        ],
    ]);
    server.1.push(message("incremental", new));
    let first = trade(&mut events).await;
    assert_eq!((first.price, first.quantity), (49_400.0, 0.001));
    assert_eq!(first.ts_exchange_ms, 1_700_000_000_001);
    let second = trade(&mut events).await;
    assert_eq!(second.quantity, 0.002);
    assert_ne!(first.trade_id, second.trade_id);
}

/// An inverse contract counts in contracts, so its size is in the quote
/// currency.
#[tokio::test]
async fn inverse_sizes_are_in_the_quote_currency() {
    let server = server("").await;
    let mut events = subscribed(&server, MarketType::Swap, INVERSE, None).await;
    let rows = json!([[1_700_000_000_000_000_000_i64, "Sell", 494_000_000, 50]]);
    server
        .1
        .push(json!({"symbol": "BTCUSD", "type": "incremental", "sequence": 1, "trades": rows}));
    let found = trade(&mut events).await;
    assert_eq!((found.price, found.quantity), (49_400.0, 50.0));
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let server = server("orderbook_p.subscribe").await;
    let mut events = subscribed(&server, MarketType::Swap, SWAP, None).await;
    let end = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    assert!(matches!(end, Ok(None)), "{end:?}");
}

#[tokio::test]
async fn a_stream_and_a_trader_of_one_config_load_the_list_once() {
    let server = tradersdk_testkit::MockHttp::start().await;
    common::mount(&server);
    let socket = tradersdk_testkit::MockWs::start(|_| Vec::new()).await;
    let config =
        tradersdk_core::exchange::ExchangeConfig::new(tradersdk_core::exchange::MarketType::Swap)
            .http_host(server.url())
            .ws_host(socket.url());
    let trader = tradersdk_phemex::PhemexTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_phemex::MarketStreamService::with_config(config).unwrap();
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SWAP).await;
}
