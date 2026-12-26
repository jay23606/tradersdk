//! Public data: markets, prices, pages of history, and the two streams.

mod common;

use common::{d, recorded, whitebit, SPOT, SWAP};
use serde_json::{json, Value};
use std::time::Duration;
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription,
    MarketType as StreamMarket,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::{Answer, MockWs, Say};
use tradersdk_whitebit::MarketStreamService;

const HOUR: i64 = 3_600;

#[tokio::test]
async fn markets_keep_their_sizes_and_a_delisted_one_stays() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let mut rows = recorded("markets");
    rows[0]["delistedAt"] = json!("1600000000");
    server.on("GET", "/api/v4/public/markets", Answer::json(rows));
    let book = whitebit.instruments().await.unwrap();
    assert_eq!(book.all().len(), 2);
    assert!(!book.find("whitebit", "ETH_BTC").unwrap().active);
    let btc = whitebit.instrument(SPOT).await.unwrap();
    assert!(btc.active);
    assert_eq!(btc.native, "BTC_USDT");
    assert_eq!(btc.qty_step, d("0.000001"));
    assert_eq!(btc.price_rule.tick_at(d("49000")), d("0.01"));
    assert_eq!(btc.min_qty, Some(d("0.00001")));
    assert_eq!(btc.min_notional, Some(d("1")));
}

#[tokio::test]
async fn a_perpetual_has_its_own_name() {
    let (_server, whitebit) = whitebit(MarketType::Swap).await;
    let btc = whitebit.instrument(SWAP).await.unwrap();
    assert_eq!(
        (btc.native.as_str(), btc.min_notional),
        ("BTC_PERP", Some(d("5")))
    );
}

#[tokio::test]
async fn prices_and_contract_figures() {
    let (_server, whitebit) = whitebit(MarketType::Swap).await;
    let ticker = whitebit.ticker(SWAP).await.unwrap();
    assert_eq!(
        (ticker.bid, ticker.ask, ticker.last),
        (Some(d("49419.5")), Some(d("49419.6")), Some(d("49427")))
    );
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("49427")), Some(d("49430.6")))
    );
    let funding = whitebit.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.00003276"));
    assert_eq!(funding.funding_us, 1_798_185_600_000_000);
    assert_eq!(funding.interval_us, Some(480 * 60_000_000));
    let interest = whitebit.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("22341.694"));
}

#[tokio::test]
async fn trades_are_oldest_first_and_sized_in_coins() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let trades = Answer::json(recorded("trades"));
    server.on("GET", "/api/v4/public/trades/BTC_USDT", trades);
    let found = whitebit.public_trades(SPOT, 10).await.unwrap();
    assert!(found[0].ts_us < found[1].ts_us);
    assert_eq!(found[1].quantity, d("3.689427"));
    assert_eq!(found[1].ts_us, 1_798_165_452_000_000);
    assert_eq!(found[1].id.as_deref(), Some("25393474594"));
}

#[tokio::test]
async fn an_order_book_is_read() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let book = Answer::json(recorded("orderbook"));
    server.on("GET", "/api/v4/public/orderbook/BTC_USDT", book);
    let book = whitebit.order_book(SPOT, 5).await.unwrap();
    assert_eq!(book.bids[0].price, d("49430.86"));
    assert_eq!(book.asks[0].quantity, d("0.023101"));
}

/// A candle every hour, given out as the exchange does: a period of more than
/// 1440 candles is refused, and `limit` would make it ignore the start.
#[tokio::test]
async fn candles_are_read_in_pages() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let now = tradersdk_core::utils::timestamp_us() / 1_000_000;
    server.on_fn("GET", "/api/v1/public/kline", move |request| {
        let number = |name: &str| request.field(name).map(|text| text.parse::<i64>().unwrap());
        let (start, end) = (number("start").unwrap(), number("end").unwrap());
        assert!(number("limit").is_none(), "{}", request.query);
        assert!(
            end <= now + 60 && end - start < 1_440 * HOUR,
            "{}",
            request.query
        );
        let first = (start.div_euclid(HOUR)) * HOUR;
        let rows: Vec<Value> = (0..)
            .map(|n| first + n * HOUR)
            .take_while(|open| *open <= end.min(now))
            .map(|open| json!([open, "1", "2", "3", "0.5", "10", "20"]))
            .collect();
        Answer::json(json!({"success": true, "message": "", "result": rows}))
    });
    let since = now - 2_500 * HOUR;
    let found = whitebit
        .candles(SPOT, Interval::H1, Some(since * 1_000_000), 2_000)
        .await
        .unwrap();
    assert_eq!(found.len(), 2_000);
    let first = found[0].open_us / 1_000_000;
    assert!(first >= since && first < since + HOUR);
    let gaps = found
        .windows(2)
        .filter(|pair| pair[1].open_us - pair[0].open_us != HOUR * 1_000_000);
    assert_eq!(gaps.count(), 0);
    assert_eq!((found[0].open, found[0].close), (d("1"), d("2")));
    assert_eq!((found[0].high, found[0].low), (d("3"), d("0.5")));
    // The newest ones, the forming candle among them.
    let newest = whitebit.candles(SPOT, Interval::H1, None, 5).await.unwrap();
    assert_eq!(newest.len(), 5);
    assert!(newest[4].open_us / 1_000_000 > now - HOUR);
}

#[tokio::test]
async fn funding_history_is_read_in_pages() {
    let (server, whitebit) = whitebit(MarketType::Swap).await;
    let now = tradersdk_core::utils::timestamp_us() / 1_000_000;
    server.on_fn("GET", "/api/v4/public/funding-history/BTC_PERP", move |request| {
        let number = |name: &str| request.field(name).map(|text| text.parse::<i64>().unwrap());
        let limit = number("limit").unwrap() as usize;
        let start = number("startDate").unwrap_or(0);
        let rows: Vec<Value> = (0..250)
            .map(|n| now - 1 - n * 8 * HOUR)
            .filter(|time| *time >= start)
            .skip(number("offset").unwrap() as usize)
            .take(limit)
            .map(|time| json!({"fundingTime": time.to_string(), "fundingRate": "0.0001", "market": "BTC_PERP"}))
            .collect();
        Answer::json(json!(rows))
    });
    let newest = whitebit.funding_history(SWAP, None, 150).await.unwrap();
    assert_eq!(newest.len(), 150);
    assert_eq!(newest[149].funding_us, (now - 1) * 1_000_000);
    // From a start, the first ones after it, which the exchange lists last.
    let since = (now - 220 * 8 * HOUR) * 1_000_000;
    let first = whitebit
        .funding_history(SWAP, Some(since), 10)
        .await
        .unwrap();
    assert_eq!(first.len(), 10);
    assert_eq!(first[0].funding_us, (now - 1 - 219 * 8 * HOUR) * 1_000_000);
    assert_eq!(first[0].rate, d("0.0001"));
}

fn push(full: bool, past: Option<u64>, update: u64, bids: Value, asks: Value) -> Value {
    let mut data = json!({
        "timestamp": 1_798_165_481.5, "event_time": 1_798_165_481.6,
        "update_id": update, "bids": bids, "asks": asks,
    });
    if let Some(past) = past {
        data["past_update_id"] = json!(past);
    }
    json!({"id": null, "method": "depth_update", "params": [full, data, "BTC_USDT"]})
}

fn done(asked: &Value) -> Value {
    json!({"id": asked["id"], "error": null, "result": {"status": "success"}})
}

fn refused(asked: &Value) -> Value {
    let error = json!({"code": 9, "message": "market X_Y does not exist"});
    json!({"id": asked["id"], "error": error, "result": null})
}

fn snapshot() -> Value {
    let bids = json!([["100", "1"], ["99", "2"]]);
    push(true, None, 10, bids, json!([["101", "1"]]))
}

/// Answers every request, and sends a snapshot after a subscription to a book.
async fn exchange() -> MockWs {
    MockWs::start(|asked| match asked["method"].as_str() {
        Some("depth_subscribe") => vec![done(asked), snapshot()],
        _ => vec![done(asked)],
    })
    .await
}

fn books(symbol: &str, depth: u32) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.to_string()],
        trades: false,
        book: true,
        book_depth: Some(depth),
    }
}

async fn next(events: &mut tokio::sync::mpsc::Receiver<MarketDataEvent>) -> MarketDataEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

async fn next_book(events: &mut tokio::sync::mpsc::Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(book) => book,
        other => panic!("not a book: {other:?}"),
    }
}

async fn follow(
    server: &MockWs,
    subscription: MarketDataSubscription,
) -> tokio::sync::mpsc::Receiver<MarketDataEvent> {
    let service = MarketStreamService::new(StreamMarket::Spot).with_ws_url(server.url());
    let (events, _task) = service.subscribe(subscription, 64).await.unwrap();
    events
}

fn best(book: &LocalBook) -> (usize, usize) {
    book.len()
}

#[tokio::test]
async fn a_book_is_cut_to_its_depth() {
    let server = exchange().await;
    let mut events = follow(&server, books("BTC/USDT", 1)).await;
    let mut held = LocalBook::new();
    held.apply(&next_book(&mut events).await).unwrap();
    assert_eq!(best(&held), (1, 1));
    // A better bid pushes the old one below the depth.
    server.push(push(
        false,
        Some(10),
        11,
        json!([["100.5", "3"]]),
        Value::Null,
    ));
    held.apply(&next_book(&mut events).await).unwrap();
    assert_eq!(best(&held), (1, 1));
    assert_eq!(held.best_bid(), Some(100.5));
    let subscribe = &server.frames()[0];
    assert_eq!(subscribe["params"], json!(["BTC_USDT", 1, "0", true]));
    assert!(subscribe["id"].is_u64());
}

#[tokio::test]
async fn a_lost_update_brings_a_new_snapshot() {
    let server = exchange().await;
    let mut events = follow(&server, books("BTC/USDT", 50)).await;
    next_book(&mut events).await;
    server.push(push(
        false,
        Some(12),
        13,
        json!([["100", "4"]]),
        Value::Null,
    ));
    match next(&mut events).await {
        MarketDataEvent::Gap { expected, got, .. } => {
            assert_eq!((expected, got), (Some(10), Some(12)));
        }
        other => panic!("not a gap: {other:?}"),
    }
    assert_eq!(next_book(&mut events).await.kind, BookUpdateKind::Snapshot);
    let methods: Vec<String> = server
        .frames()
        .iter()
        .map(|frame| frame["method"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        methods,
        ["depth_subscribe", "depth_unsubscribe", "depth_subscribe"]
    );
}

#[tokio::test]
async fn a_refused_repair_opens_the_connection_again() {
    let asked_before = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = asked_before.clone();
    let server = MockWs::saying(None, move |asked| {
        if asked["method"] != "depth_subscribe" {
            return vec![Say::Frame(done(asked))];
        }
        // Only the second subscription, the repair, is refused.
        match count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            1 => vec![Say::Frame(refused(asked))],
            _ => vec![Say::Frame(done(asked)), Say::Frame(snapshot())],
        }
    })
    .await;
    let mut events = follow(&server, books("BTC/USDT", 50)).await;
    next_book(&mut events).await;
    server.push(push(
        false,
        Some(12),
        13,
        json!([["100", "4"]]),
        Value::Null,
    ));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap { .. }
    ));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    assert_eq!(next_book(&mut events).await.kind, BookUpdateKind::Snapshot);
    assert_eq!(server.connections().len(), 2);
}

#[tokio::test]
async fn a_new_connection_starts_from_a_snapshot() {
    let server = exchange().await;
    let mut events = follow(&server, books("BTC/USDT", 50)).await;
    next_book(&mut events).await;
    server.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    assert_eq!(next_book(&mut events).await.kind, BookUpdateKind::Snapshot);
}

#[tokio::test]
async fn a_wrong_subscription_ends_the_stream() {
    let server = MockWs::start(|asked| vec![refused(asked)]).await;
    let mut events = follow(&server, books("X/Y", 50)).await;
    let ended = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    assert!(matches!(ended, Ok(None)), "{ended:?}");
}

#[tokio::test]
async fn the_past_trades_of_a_subscription_are_left_out() {
    fn trade(id: u64) -> Value {
        json!({"id": id, "time": 1_798_165_452.5, "price": "100.5", "amount": "0.2", "type": "sell"})
    }
    fn trades(rows: Value) -> Value {
        json!({"id": null, "method": "trades_update", "params": ["BTC_USDT", rows]})
    }
    let server = exchange().await;
    let subscription = MarketDataSubscription {
        symbols: vec!["BTC/USDT".to_string()],
        trades: true,
        book: false,
        book_depth: None,
    };
    let mut events = follow(&server, subscription).await;
    server
        .until("the subscription", |server| !server.frames().is_empty())
        .await;
    server.push(trades(json!([trade(2), trade(1)])));
    server.push(trades(json!([trade(4), trade(3), trade(2)])));
    for id in ["3", "4"] {
        match next(&mut events).await {
            MarketDataEvent::Trade(trade) => {
                assert_eq!(trade.trade_id, id);
                assert_eq!(
                    (trade.quantity, trade.ts_exchange_ms),
                    (0.2, 1_798_165_452_500)
                );
            }
            other => panic!("not a trade: {other:?}"),
        }
    }
}

#[test]
fn testnet_is_refused() {
    let config = ExchangeConfig::new(MarketType::Spot).testnet(true);
    let error = tradersdk_whitebit::WhitebitTrader::with_config(config).err();
    assert_eq!(error.unwrap().kind(), ErrorKind::Unsupported);
}
