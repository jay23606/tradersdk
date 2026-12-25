//! Public data over HTTP and over the WebSocket.

mod common;

use common::{bitfinex, error, recorded, SPOT, SWAP, SWAP_NATIVE};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc::Receiver;
use tradersdk_bitfinex::MarketStreamService;
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, ObservedMarketDataEvent,
    StreamObservation,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::{Answer, MockWs, Request};

/// The checksum of a book of one bid `100:2` and one ask `101:-3`.
const CHECKSUM: i64 = 1420966277;

const MINUTE_MS: i64 = 60_000;
const FIRST_MS: i64 = 1_798_000_020_000;

#[tokio::test]
async fn the_time_of_the_server_is_not_the_local_clock() {
    let (_server, trader) = bitfinex(MarketType::Swap).await;
    assert_eq!(
        trader.server_time_us().await.unwrap(),
        1_798_140_154_000_000
    );
}

#[tokio::test]
async fn the_mark_price_of_a_contract_is_in_its_ticker() {
    let (_server, trader) = bitfinex(MarketType::Swap).await;
    let ticker = trader.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.mark, Some("48430.2575".parse().unwrap()));
    let (server, trader) = bitfinex(MarketType::Spot).await;
    let ticker = trader.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.mark, None);
    assert!(server.requests_to("GET", "/v2/status/deriv").is_empty());
}

#[tokio::test]
async fn an_error_body_is_an_error_and_not_data() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    let ticker = format!("/v2/ticker/{SWAP_NATIVE}");
    server.on("GET", &ticker, error(10020, "symbol: invalid"));
    let book = format!("/v2/book/{SWAP_NATIVE}/P0");
    server.on("GET", &book, error(10020, "symbol: invalid"));
    let failures = [
        trader.ticker(SWAP).await.unwrap_err(),
        trader.order_book(SWAP, 25).await.unwrap_err(),
    ];
    for failure in failures {
        assert_eq!(failure.code(), Some("10020"), "{failure}");
    }
}

#[tokio::test]
async fn a_depth_between_the_offered_ones_is_cut_from_a_deeper_book() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    let path = format!("/v2/book/{SWAP_NATIVE}/P0");
    server.on("GET", &path, Answer::json(recorded("order_book")));
    let book = trader.order_book(SWAP, 10).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (10, 10));
    assert!(book
        .bids
        .windows(2)
        .all(|pair| pair[0].price > pair[1].price));
    assert!(book
        .asks
        .windows(2)
        .all(|pair| pair[0].price < pair[1].price));
    assert!(book.bids[0].price < book.asks[0].price);
    let asked = server.requests_to("GET", &path);
    assert_eq!(asked[0].field("len").as_deref(), Some("25"));
}

#[tokio::test]
async fn common_names_find_their_pairs() {
    let (_server, trader) = bitfinex(MarketType::Spot).await;
    for (asked, native) in [
        ("DOGE/USDT", "tDOGE:UST"),
        ("AVAXUSD", "tAVAX:USD"),
        // No pair is quoted in USDC, which Bitfinex calls UDC.
        ("USDC/USD", "tUDCUSD"),
        (SPOT, "tBTCUST"),
    ] {
        let instrument = trader.instrument(asked).await.unwrap();
        assert_eq!(instrument.native, native, "{asked}");
    }
}

/// 12000 candles of a minute, at most 10000 in an answer.
fn minutes(request: &Request) -> Answer {
    let number = |name: &str| request.field(name).map(|text| text.parse::<i64>().unwrap());
    let limit = number("limit").unwrap() as usize;
    assert!((1..=10_000).contains(&limit), "a page of {limit}");
    let times = (0..12_000).map(|n| FIRST_MS + n * MINUTE_MS);
    let times: Vec<i64> = if request.field("sort").as_deref() == Some("1") {
        let start = number("start").unwrap();
        times.filter(|time| *time >= start).take(limit).collect()
    } else {
        let end = number("end").unwrap_or(i64::MAX);
        let times = times.rev().filter(|time| *time <= end);
        times.take(limit).collect()
    };
    let row = |time: i64| json!([time, 1, 1.5, 2, 0.5, 10]);
    Answer::json(times.into_iter().map(row).collect::<Vec<Value>>().into())
}

#[tokio::test]
async fn candles_are_read_in_pages_from_either_end() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    let path = format!("/v2/candles/trade:1m:{SWAP_NATIVE}/hist");
    server.on_fn("GET", &path, minutes);
    let numbers = |candles: Vec<Candle>| -> Vec<i64> {
        let minute = |candle: Candle| (candle.open_us / 1_000 - FIRST_MS) / MINUTE_MS;
        candles.into_iter().map(minute).collect()
    };
    let since = (FIRST_MS + 9 * MINUTE_MS) * 1_000 + 1;
    let found = trader
        .candles(SWAP, Interval::M1, Some(since), 11_000)
        .await
        .unwrap();
    assert_eq!(numbers(found), (10..11_010).collect::<Vec<_>>());
    let found = trader
        .candles(SWAP, Interval::M1, None, 11_000)
        .await
        .unwrap();
    assert_eq!(numbers(found), (1_000..12_000).collect::<Vec<_>>());
}

fn subscription(symbol: &str) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.to_owned()],
        trades: true,
        book: true,
        book_depth: None,
    }
}

fn subscribed(request: &Value, id: i64) -> Value {
    json!({
        "event": "subscribed", "channel": request["channel"],
        "chanId": id, "symbol": request["symbol"],
    })
}

/// A book channel is number 1 and a trade channel number 2. The server has no
/// say in what follows: tests push it.
async fn exchange() -> MockWs {
    MockWs::start(|request| match request["event"].as_str() {
        Some("subscribe") => {
            let id = if request["channel"] == "book" { 1 } else { 2 };
            vec![subscribed(request, id)]
        }
        Some("unsubscribe") => vec![json!({
            "event": "unsubscribed", "status": "OK", "chanId": request["chanId"],
        })],
        _ => Vec::new(),
    })
    .await
}

async fn next<T>(events: &mut Receiver<T>) -> T {
    tokio::time::timeout(MockWs::PATIENCE, events.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

async fn book(events: &mut Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(update) => update,
        other => panic!("{other:?}"),
    }
}

async fn subscriptions(ws: &MockWs, count: usize) {
    ws.until("the subscriptions", |ws| {
        let frames = ws.frames();
        let asked = frames.iter().filter(|f| f["event"] == "subscribe");
        asked.count() == count
    })
    .await;
}

fn snapshot(sequence: u64) -> Value {
    json!([
        1,
        [[100, 1, 2], [101, 1, -3]],
        sequence,
        1_798_140_000_000_i64
    ])
}

#[tokio::test]
async fn a_book_and_trades_are_streamed() {
    let ws = exchange().await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(ws.url());
    let (mut events, task) = service.subscribe(subscription(SWAP), 16).await.unwrap();
    subscriptions(&ws, 2).await;

    ws.push(snapshot(1));
    let first = book(&mut events).await;
    assert_eq!(first.symbol, SWAP_NATIVE);
    assert_eq!(first.kind, BookUpdateKind::Snapshot);
    assert_eq!((first.bids[0].price, first.asks[0].quantity), (100.0, 3.0));
    assert_eq!(first.ts_exchange_ms, 1_798_140_000_000);

    // The past trades and the repeat of a trade are not told.
    ws.push(json!([2, [[1, 1, 1, 100]], 2, 1]));
    ws.push(json!([
        2,
        "te",
        [7, 1_798_140_000_500_i64, -0.5, 100],
        3,
        2
    ]));
    ws.push(json!([
        2,
        "tu",
        [7, 1_798_140_000_500_i64, -0.5, 100],
        4,
        3
    ]));
    match next(&mut events).await {
        MarketDataEvent::Trade(trade) => {
            assert_eq!(trade.trade_id, "7");
            assert_eq!((trade.price, trade.quantity), (100.0, 0.5));
        }
        other => panic!("{other:?}"),
    }

    // A count of zero takes the level away; the number before it counts
    // every message of the connection.
    ws.push(json!([1, [100, 0, 1], 5, 4]));
    let delta = book(&mut events).await;
    assert_eq!(delta.kind, BookUpdateKind::Delta);
    assert_eq!(delta.prev_seq, first.last_seq);
    assert_eq!((delta.bids[0].price, delta.bids[0].quantity), (100.0, 0.0));
    task.abort();
}

#[tokio::test]
async fn a_wrong_checksum_brings_a_new_snapshot() {
    let ws = exchange().await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(ws.url());
    let (mut events, task) = service.subscribe(subscription(SWAP), 16).await.unwrap();
    subscriptions(&ws, 2).await;
    ws.push(snapshot(1));
    book(&mut events).await;

    ws.push(json!([1, "cs", CHECKSUM, 2, 1]));
    ws.push(json!([1, "cs", CHECKSUM + 1, 3, 2]));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap { .. }
    ));
    subscriptions(&ws, 3).await;
    let frames = ws.frames();
    assert!(frames
        .iter()
        .any(|frame| frame["event"] == "unsubscribe" && frame["chanId"] == 1));
    ws.push(snapshot(4));
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Snapshot);
    assert_eq!(ws.connections().len(), 1);
    task.abort();
}

#[tokio::test]
async fn a_missing_message_connects_again() {
    let ws = exchange().await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(ws.url());
    let (mut events, task) = service.subscribe(subscription(SWAP), 16).await.unwrap();
    subscriptions(&ws, 2).await;
    ws.push(snapshot(1));
    book(&mut events).await;

    ws.push(json!([1, [100, 1, 5], 3, 1]));
    match next(&mut events).await {
        MarketDataEvent::Gap { expected, got, .. } => {
            assert_eq!((expected, got), (Some(2), Some(3)));
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    assert_eq!(ws.connections().len(), 2);
    task.abort();
}

#[tokio::test]
async fn a_restart_of_the_server_connects_again() {
    let ws = exchange().await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(ws.url());
    let (mut events, task) = service.subscribe(subscription(SWAP), 16).await.unwrap();
    subscriptions(&ws, 2).await;
    ws.push(json!({"event": "info", "code": 20051}));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    task.abort();
}

/// An exchange that refuses every subscription.
async fn refusing() -> MockWs {
    MockWs::start(|request| match request["event"].as_str() {
        Some("subscribe") => vec![json!({
            "event": "error", "msg": "symbol: invalid", "code": 10300,
            "channel": request["channel"], "symbol": request["symbol"],
        })],
        _ => Vec::new(),
    })
    .await
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let ws = refusing().await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(ws.url());
    let (mut events, task) = service.subscribe(subscription(SWAP), 16).await.unwrap();
    let ended = tokio::time::timeout(MockWs::PATIENCE, events.recv()).await;
    assert!(ended.expect("the stream ends").is_none());
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the task ends")
        .unwrap();
    assert_eq!(ws.connections().len(), 1);
}

#[tokio::test]
async fn an_observer_is_told_of_a_refused_subscription() {
    let ws = refusing().await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(ws.url());
    let (mut events, task) = service
        .subscribe_observed(subscription(SWAP), 32)
        .await
        .unwrap();
    loop {
        let event: ObservedMarketDataEvent = next(&mut events).await;
        if let StreamObservation::SubscriptionResponse { success, .. } = event.payload {
            assert!(!success);
            break;
        }
    }
    task.abort();
}
