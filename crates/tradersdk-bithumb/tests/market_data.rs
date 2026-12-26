//! Public data over HTTP and over the stream.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tradersdk_bithumb::MarketStreamService;
use tradersdk_core::exchange::{Exchange, Interval, OrderSide, PriceRule};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

#[tokio::test]
async fn markets_are_named_quote_first() {
    let (_server, bithumb) = bithumb().await;
    let won = bithumb.instrument("BTC/KRW").await.unwrap();
    assert_eq!(won.native, "KRW-BTC");
    assert_eq!(won.min_notional, Some(d("5000")));
    let PriceRule::Bands(bands) = &won.price_rule else {
        panic!("no bands")
    };
    // The step of each band, as seen in the books of the exchange.
    let tick = |price: &str| {
        let price = d(price);
        bands
            .iter()
            .rev()
            .find(|band| price >= band.from)
            .unwrap()
            .tick
    };
    for (price, step) in [
        ("0.5", "0.0001"),
        ("1", "0.001"),
        ("10", "0.01"),
        ("100", "1"),
        ("4999", "1"),
        ("5000", "5"),
        ("10000", "10"),
        ("50000", "50"),
        ("100000", "100"),
        ("500000", "500"),
        ("66000000", "1000"),
    ] {
        assert_eq!(tick(price), d(step), "at {price}");
    }
    let bitcoin = bithumb.instrument("ETH/BTC").await.unwrap();
    assert_eq!(bitcoin.native, "BTC-ETH");
    assert_eq!(bitcoin.min_notional, Some(d("0.0002")));
}

#[tokio::test]
async fn the_book_and_the_ticker_are_read() {
    let (_server, bithumb) = bithumb().await;
    let recorded = recorded("orderbook");
    let book = bithumb.order_book(SYMBOL, 3).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (3, 3));
    let first = &recorded[0]["orderbook_units"][0];
    assert_eq!(
        book.bids[0].price.to_string(),
        first["bid_price"].to_string()
    );
    assert_eq!(
        book.asks[0].quantity.to_string(),
        first["ask_size"].to_string()
    );
    let ms = recorded[0]["timestamp"].as_i64().unwrap();
    assert_eq!(book.ts_us, Some(ms * 1_000));
    let ticker = bithumb.ticker(SYMBOL).await.unwrap();
    assert_eq!(ticker.bid, Some(book.bids[0].price));
    // The volume of the last 24 hours, not that of the day.
    assert_eq!(ticker.volume_24h, Some(d("1396.62212464")));
    assert_eq!(ticker.high_24h, None);
}

/// Trades with the ids `1..=count`, newest first, from below the cursor.
fn mount_trades(server: &MockHttp, count: i64) {
    server.on_fn("GET", "/v1/trades/ticks", move |request| {
        let number = |name: &str| request.field(name).and_then(|v| v.parse::<i64>().ok());
        let below = number("cursor").unwrap_or(count + 1);
        let most = number("count").unwrap().min(500);
        let rows: Vec<Value> = (1..below)
            .rev()
            .take(most as usize)
            .map(|id| {
                json!({"timestamp": 1_798_165_000_000_i64 + id, "trade_price": 66000000,
                       "trade_volume": 0.001, "ask_bid": "BID", "sequential_id": id})
            })
            .collect();
        Answer::json(json!(rows))
    });
}

#[tokio::test]
async fn more_than_500_trades_are_read_in_pages() {
    let (server, bithumb) = bithumb().await;
    mount_trades(&server, 2_000);
    let trades = bithumb.public_trades(SYMBOL, 1_200).await.unwrap();
    assert_eq!(trades.len(), 1_200);
    for (n, trade) in trades.iter().enumerate() {
        assert_eq!(trade.id.as_deref(), Some((801 + n).to_string().as_str()));
    }
    assert_eq!(trades[0].side, OrderSide::Buy);
    assert_eq!(server.requests_to("GET", "/v1/trades/ticks").len(), 3);
}

/// Days since 1970 of a date of the years used here.
fn days_from(year: i64, month: i64, day: i64) -> i64 {
    let mut days = 0;
    for past in 1970..year {
        days += if past % 4 == 0 { 366 } else { 365 };
    }
    days + months(year).iter().take(month as usize - 1).sum::<i64>() + day - 1
}

fn months(year: i64) -> [i64; 12] {
    let february = if year % 4 == 0 { 29 } else { 28 };
    [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
}

fn date_of(mut days: i64) -> (i64, i64, i64) {
    let mut year = 1970;
    while days >= days_from(year + 1, 1, 1) - days_from(year, 1, 1) {
        days -= days_from(year + 1, 1, 1) - days_from(year, 1, 1);
        year += 1;
    }
    let mut month = 0;
    while days >= months(year)[month] {
        days -= months(year)[month];
        month += 1;
    }
    (year, month as i64 + 1, days + 1)
}

/// Mount hourly candles up to the one that is open now, and say when it opened.
fn mount_candles(server: &MockHttp, count: i64) -> i64 {
    let last = tradersdk_core::utils::timestamp_ms() / 3_600_000 * 3_600;
    mount_opens(
        server,
        (0..count).rev().map(|back| last - back * 3_600).collect(),
    );
    last
}

/// Hourly candles that open at these seconds, the newest before `to` first.
fn mount_opens(server: &MockHttp, opens: Vec<i64>) {
    server.on_fn("GET", "/v1/candles/minutes/60", move |request| {
        let number = |name: &str| request.field(name).and_then(|v| v.parse::<i64>().ok());
        let most = number("count").unwrap().min(200);
        // `to` is Korean time and is not included.
        let to = request.field("to").map(|to| {
            let hours: i64 = to[11..13].parse().unwrap();
            let days: i64 = to[8..10].parse().unwrap();
            let month: i64 = to[5..7].parse().unwrap();
            let year: i64 = to[0..4].parse().unwrap();
            let rest: i64 =
                to[14..16].parse::<i64>().unwrap() * 60 + to[17..19].parse::<i64>().unwrap();
            // Korea is nine hours ahead.
            days_from(year, month, days) * 86_400 + (hours - 9) * 3_600 + rest
        });
        let rows: Vec<Value> = opens
            .iter()
            .rev()
            .copied()
            .filter(|open| to.is_none_or(|to| *open < to))
            .take(most as usize)
            .map(|open| {
                let hour = (open / 3_600).rem_euclid(24);
                let (year, month, day) = date_of(open / 86_400);
                let text = format!("{year}-{month:02}-{day:02}T{hour:02}:00:00");
                json!({"candle_date_time_utc": text,
                       "opening_price": 1, "high_price": 3, "low_price": 1,
                       "trade_price": 2, "candle_acc_trade_price": 20,
                       "candle_acc_trade_volume": 10})
            })
            .collect();
        Answer::json(json!(rows))
    });
}

#[tokio::test]
async fn candles_are_read_over_more_than_one_page() {
    let (server, bithumb) = bithumb().await;
    let last_us = mount_candles(&server, 500) * 1_000_000;
    let hour_us = 3_600_000_000_i64;
    let since = last_us - 449 * hour_us;
    let candles = bithumb
        .candles(SYMBOL, Interval::H1, Some(since), 450)
        .await
        .unwrap();
    assert_eq!(candles.len(), 450);
    for (n, candle) in candles.iter().enumerate() {
        assert_eq!(candle.open_us, since + n as i64 * hour_us, "candle {n}");
    }
    assert_eq!(candles[449].volume, d("10"));
    assert_eq!(candles[449].turnover, Some(d("20")));
    let newest = bithumb
        .candles(SYMBOL, Interval::H1, None, 250)
        .await
        .unwrap();
    assert_eq!(newest.len(), 250);
    assert_eq!(newest[249].open_us, last_us);
}

#[tokio::test]
async fn a_hole_in_the_history_hides_nothing_before_it() {
    let (server, bithumb) = bithumb().await;
    // Two candles, 2000 hours without any, then candles up to now.
    let last = 1_798_164_000_i64;
    let first = last - 3_000 * 3_600;
    let opens: Vec<i64> = [first, first + 3_600]
        .into_iter()
        .chain((0..1_000).rev().map(|back| last - back * 3_600))
        .collect();
    mount_opens(&server, opens);
    for before in [0, 300 * 3_600, 100_000 * 3_600] {
        let since = (first - before) * 1_000_000;
        let candles = bithumb
            .candles(SYMBOL, Interval::H1, Some(since), 4)
            .await
            .unwrap();
        let seen: Vec<i64> = candles.iter().map(|c| c.open_us / 1_000_000).collect();
        let resumed = last - 999 * 3_600;
        assert_eq!(seen, [first, first + 3_600, resumed, resumed + 3_600]);
    }
}

async fn listen(
    server: &MockHttp,
    socket: &MockWs,
    symbol: &str,
) -> anyhow::Result<Receiver<MarketDataEvent>> {
    let service = MarketStreamService::with_config(config(server).ws_host(socket.url()))?;
    let subscription = MarketDataSubscription {
        symbols: vec![symbol.to_owned()],
        trades: true,
        book: true,
        book_depth: Some(2),
    };
    let (events, _task) = service.subscribe(subscription, 64).await?;
    Ok(events)
}

fn book_message() -> Value {
    json!({"type": "orderbook", "code": NATIVE, "timestamp": 1_798_165_000_123_456_i64,
    "total_ask_size": 1, "total_bid_size": 1,
    "orderbook_units": [
        {"ask_price": 66001000, "bid_price": 66000000, "ask_size": 0.5, "bid_size": 0.25},
        {"ask_price": 66002000, "bid_price": 65999000, "ask_size": 0, "bid_size": 1},
        {"ask_price": 66003000, "bid_price": 65998000, "ask_size": 2, "bid_size": 1},
    ]})
}

fn trade_message() -> Value {
    json!({"type": "trade", "code": NATIVE, "trade_timestamp": 1_798_165_000_500_i64,
           "timestamp": 1_798_165_000_600_i64, "trade_price": 66000000,
           "trade_volume": 0.0001, "ask_bid": "ASK", "sequential_id": 17981650005000001_i64})
}

/// The book and the last trade, to every subscription.
fn answer(frame: &Value) -> Vec<Value> {
    match frame.is_array() {
        true => vec![book_message(), trade_message(), trade_message()],
        false => Vec::new(),
    }
}

async fn next(events: &mut Receiver<MarketDataEvent>) -> Option<MarketDataEvent> {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
}

async fn book(events: &mut Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        Some(MarketDataEvent::Book(update)) => update,
        other => panic!("not a book: {other:?}"),
    }
}

#[tokio::test]
async fn books_and_trades_arrive_and_start_again_after_a_break() {
    let server = MockHttp::start().await;
    mount(&server);
    let socket = MockWs::start(answer).await;
    let mut events = listen(&server, &socket, SYMBOL).await.unwrap();

    let update = book(&mut events).await;
    assert_eq!(update.kind, BookUpdateKind::Snapshot);
    assert_eq!(update.symbol, NATIVE);
    assert_eq!(update.ts_exchange_ms, 1_798_165_000_123);
    let asks: Vec<(f64, f64)> = update.asks.iter().map(|l| (l.price, l.quantity)).collect();
    // The level without a size is left out, two levels were asked.
    assert_eq!(asks, [(66_001_000.0, 0.5), (66_003_000.0, 2.0)]);
    assert_eq!(update.bids.len(), 2);
    let Some(MarketDataEvent::Trade(trade)) = next(&mut events).await else {
        panic!("no trade")
    };
    assert_eq!(trade.taker_side, TakerSide::Sell);
    assert_eq!(trade.trade_id, "17981650005000001");
    assert_eq!(trade.ts_exchange_ms, 1_798_165_000_500);
    assert_eq!(
        socket.frames()[0].as_array().unwrap()[1],
        json!({"type": "orderbook", "codes": [NATIVE]})
    );

    socket.disconnect();
    assert!(matches!(
        next(&mut events).await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    assert!(matches!(
        next(&mut events).await,
        Some(MarketDataEvent::Gap { .. })
    ));
    // A whole book again, and the trade that was seen is not repeated.
    assert_eq!(book(&mut events).await.kind, BookUpdateKind::Snapshot);
    // A book older than the last one is dropped.
    let mut late = book_message();
    late["timestamp"] = 1_798_164_000_000_000_i64.into();
    socket.push(late);
    socket.push(book_message());
    assert_eq!(book(&mut events).await.ts_exchange_ms, 1_798_165_000_123);
}

#[tokio::test]
async fn a_wrong_subscription_is_not_silent() {
    let server = MockHttp::start().await;
    mount(&server);
    // Bithumb says nothing about an unknown market.
    let socket = MockWs::start(|_| Vec::new()).await;
    assert!(listen(&server, &socket, "NOPE/KRW").await.is_err());
    assert!(socket.connections().is_empty());

    let socket = MockWs::start(|frame: &Value| match frame.is_array() {
        true => vec![json!({"error": {"name": "WRONG_FORMAT", "message": "no"}})],
        false => Vec::new(),
    })
    .await;
    let mut events = listen(&server, &socket, SYMBOL).await.unwrap();
    assert!(next(&mut events).await.is_none(), "the stream has to end");
}

#[tokio::test]
async fn a_stream_and_a_trader_of_one_config_load_the_list_once() {
    let server = tradersdk_testkit::MockHttp::start().await;
    common::mount(&server);
    let socket = tradersdk_testkit::MockWs::start(|_| Vec::new()).await;
    let config =
        tradersdk_core::exchange::ExchangeConfig::new(tradersdk_core::exchange::MarketType::Spot)
            .http_host(server.url())
            .ws_host(socket.url());
    let trader = tradersdk_bithumb::BithumbTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_bithumb::MarketStreamService::with_config(config).unwrap();
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SYMBOL).await;
}
