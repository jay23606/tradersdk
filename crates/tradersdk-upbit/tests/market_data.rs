//! Public data over HTTP and the socket.

mod common;

use common::{d, recorded, trader, SPOT};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{BookUpdateKind, MarketDataEvent, MarketDataSubscription, TakerSide};
use tradersdk_core::MarketDataStream;
use tradersdk_testkit::{Answer, MockHttp, MockWs};
use tradersdk_upbit::MarketStreamService;

#[tokio::test]
async fn markets_are_spot_pairs_with_the_price_steps_of_their_quote() {
    let (_server, upbit) = trader().await;
    let btc = upbit.instrument(SPOT).await.unwrap();
    assert_eq!(btc.native, "KRW-BTC");
    assert_eq!(btc.min_notional, Some(d("5000")));
    assert_eq!(btc.price_rule.tick_at(d("66000000")), d("1000"));
    assert_eq!(btc.price_rule.tick_at(d("700000")), d("500"));
    let doge = upbit.instrument("DOGE/KRW").await.unwrap();
    assert_eq!(doge.price_rule.tick_at(d("250")), d("1"));
    let eth = upbit.instrument("ETH/BTC").await.unwrap();
    assert_eq!(eth.native, "BTC-ETH");
    assert_eq!(eth.price_rule.tick_at(d("0.03")), d("0.00000001"));
    let dollar = upbit.instrument("BTC/USDT").await.unwrap();
    assert_eq!(dollar.price_rule.tick_at(d("66000")), d("0.01"));
}

#[tokio::test]
async fn ticker_and_book_are_read() {
    let (_server, upbit) = trader().await;
    let row = &recorded("ticker")[0];
    let ticker = upbit.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.last, Some(d(&plain(&row["trade_price"]))));
    assert_eq!(ticker.ts_us, row["timestamp"].as_i64().map(|ms| ms * 1_000));
    // The high of the answer is of one day, not of 24 hours.
    assert_eq!(
        (ticker.high_24h, ticker.bid, ticker.ask),
        (None, None, None)
    );

    let book = upbit.order_book(SPOT, 5).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (5, 5));
    assert!(book.bids[0].price < book.asks[0].price);
    assert!(book.bids[0].price > book.bids[1].price);
}

/// A number of a recorded answer, without the zero of its fraction.
fn plain(value: &Value) -> String {
    value.to_string().trim_end_matches(".0").to_owned()
}

/// A candle of the hour `n` hours after 2026-01-01 00:00 UTC.
fn candle(n: i64) -> Value {
    let time = format!("2026-01-{:02}T{:02}:00:00", 1 + n / 24, n % 24);
    json!({"market": "KRW-BTC", "candle_date_time_utc": time,
        "opening_price": 1, "high_price": 2, "low_price": 0.5, "trade_price": 1.5,
        "candle_acc_trade_volume": 3, "candle_acc_trade_price": 4})
}

const NEW_YEAR: i64 = 1_767_225_600;

/// `hours` hourly candles, newest first, at most 200 before `to`.
fn candles(server: &MockHttp, hours: i64) {
    server.on_fn("GET", "/v1/candles/minutes/60", move |request| {
        let count: usize = request.field("count").unwrap().parse().unwrap();
        let end = match request.field("to") {
            // Only the days and hours of January 2026 are asked here.
            Some(to) => {
                let day: i64 = to[8..10].parse().unwrap();
                let hour: i64 = to[11..13].parse().unwrap();
                let month: i64 = to[5..7].parse().unwrap();
                match month {
                    1 => ((day - 1) * 24 + hour).min(hours),
                    _ => hours,
                }
            }
            None => hours,
        };
        let rows: Vec<Value> = (0..end).rev().take(count.min(200)).map(candle).collect();
        Answer::json(json!(rows))
    });
}

#[tokio::test]
async fn candles_are_read_over_several_pages() {
    let (server, upbit) = trader().await;
    candles(&server, 500);
    let since = NEW_YEAR * 1_000_000;
    let list = upbit
        .candles(SPOT, Interval::H1, Some(since), 450)
        .await
        .unwrap();
    assert_eq!(list.len(), 450);
    for pair in list.windows(2) {
        assert_eq!(pair[1].open_us - pair[0].open_us, 3_600 * 1_000_000);
    }
    assert!(server.requests_to("GET", "/v1/candles/minutes/60").len() >= 3);
    assert_eq!((list[0].volume, list[0].turnover), (d("3"), Some(d("4"))));
}

#[tokio::test]
async fn candle_times_are_utc_openings() {
    let (server, upbit) = trader().await;
    server.on(
        "GET",
        "/v1/candles/minutes/60",
        Answer::json(recorded("candles")),
    );
    let list = upbit.candles(SPOT, Interval::H1, None, 5).await.unwrap();
    assert_eq!(list.len(), 5);
    // 2026-12-25T02:00:00 UTC, the newest of the recorded answer.
    assert_eq!(list[4].open_us, 1_798_164_000_000_000);
}

fn print(id: u64) -> Value {
    json!({"market": "KRW-BTC", "timestamp": 1_798_156_800_000_u64 + id,
        "trade_price": 66000000, "trade_volume": 0.001, "ask_bid": "BID",
        "sequential_id": 17_981_568_000_000_000_u64 + id})
}

#[tokio::test]
async fn public_trades_go_on_by_cursor_and_to_the_day_before() {
    let (server, upbit) = trader().await;
    // 600 trades today, 100 yesterday.
    server.on_fn("GET", "/v1/trades/ticks", |request| {
        let count: u64 = request.field("count").unwrap().parse().unwrap();
        let day = request.field("days_ago");
        let below = match request.field("cursor") {
            Some(cursor) => cursor.parse::<u64>().unwrap() - 17_981_568_000_000_000,
            None if day.is_none() => 700,
            None => 100,
        };
        let floor = if day.is_none() { 100 } else { 0 };
        if day.as_deref().is_some_and(|day| day != "1") {
            return Answer::json(json!([]));
        }
        let rows: Vec<Value> = (floor..below)
            .rev()
            .take(count.min(500) as usize)
            .map(print)
            .collect();
        Answer::json(json!(rows))
    });
    let trades = upbit.public_trades(SPOT, 650).await.unwrap();
    assert_eq!(trades.len(), 650);
    assert_eq!(trades[0].id.as_deref(), Some("17981568000000050"));
    assert_eq!(trades[649].id.as_deref(), Some("17981568000000699"));
    assert_eq!(trades[0].side, OrderSide::Buy);
}

async fn stream(socket: &MockWs) -> (MockHttp, MarketStreamService) {
    let server = MockHttp::start().await;
    common::mount(&server);
    let config = ExchangeConfig::new(MarketType::Spot)
        .http_host(server.url())
        .ws_host(socket.url());
    (server, MarketStreamService::with_config(config).unwrap())
}

fn book(bid: i64) -> Value {
    json!({"type": "orderbook", "code": "KRW-BTC", "timestamp": 1_798_140_705_862_i64,
        "orderbook_units": [{"ask_price": bid + 1000, "bid_price": bid,
            "ask_size": 0.5, "bid_size": 0.25}], "stream_type": "REALTIME"})
}

fn trade(id: u64) -> Value {
    json!({"type": "trade", "code": "KRW-BTC", "trade_price": 66000000,
        "trade_volume": 0.001, "ask_bid": "ASK", "trade_timestamp": 1_798_140_690_133_i64,
        "sequential_id": id, "stream_type": "SNAPSHOT"})
}

#[tokio::test]
async fn books_are_snapshots_and_a_repeated_trade_is_one() {
    let socket = MockWs::start(|_| Vec::new()).await;
    let (_server, service) = stream(&socket).await;
    let subscription = MarketDataSubscription {
        symbols: vec![SPOT.to_owned()],
        trades: true,
        book: true,
        book_depth: Some(10),
    };
    let (mut events, _task) = service.subscribe(subscription, 16).await.unwrap();
    socket
        .until("the subscription", |s| !s.frames().is_empty())
        .await;
    let request = socket.frames()[0].clone();
    assert_eq!(
        request[1],
        json!({"type": "orderbook", "codes": ["KRW-BTC.15"]})
    );
    assert_eq!(request[2], json!({"type": "trade", "codes": ["KRW-BTC"]}));

    let send = |message: Value| socket.push_bytes("/", message.to_string().into_bytes());
    send(book(66_000_000));
    let Some(MarketDataEvent::Book(update)) = events.recv().await else {
        panic!("no book")
    };
    assert_eq!(update.kind, BookUpdateKind::Snapshot);
    assert_eq!(update.symbol, "KRW-BTC");
    assert_eq!(update.bids[0].price, 66_000_000.0);
    assert_eq!(update.ts_exchange_ms, 1_798_140_705_862);

    send(json!({"status": "UP"}));
    send(trade(7));
    send(trade(7));
    send(trade(8));
    let mut ids = Vec::new();
    for _ in 0..2 {
        let Some(MarketDataEvent::Trade(trade)) = events.recv().await else {
            panic!("no trade")
        };
        assert_eq!(trade.taker_side, TakerSide::Sell);
        ids.push(trade.trade_id);
    }
    assert_eq!(ids, ["7", "8"]);

    socket.disconnect();
    assert!(matches!(
        events.recv().await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    socket
        .until("a second subscription", |s| s.frames().len() > 1)
        .await;
    socket.push_bytes("/", book(66_001_000).to_string().into_bytes());
    let Some(MarketDataEvent::Book(update)) = events.recv().await else {
        panic!("no book after the reconnect")
    };
    assert_eq!(update.kind, BookUpdateKind::Snapshot);
}

/// Upbit says nothing about a market it does not have.
#[tokio::test]
async fn a_wrong_subscription_ends_the_stream() {
    let socket = MockWs::start(|_| Vec::new()).await;
    let (_server, service) = stream(&socket).await;
    let wrong = MarketDataSubscription::trades_and_book(&["NOPE/KRW"]);
    let (mut events, _task) = service.subscribe(wrong, 16).await.unwrap();
    assert!(events.recv().await.is_none());
    assert!(socket.connections().is_empty());

    let socket = MockWs::start(|_| {
        vec![json!({"error": {"name": "WRONG_FORMAT", "message": "bad format"}})]
    })
    .await;
    let (_server, service) = stream(&socket).await;
    let subscription = MarketDataSubscription::trades_and_book(&["KRW-BTC"]);
    let (mut events, _task) = service.subscribe(subscription, 16).await.unwrap();
    assert!(events.recv().await.is_none());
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
    let trader = tradersdk_upbit::UpbitTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_upbit::MarketStreamService::with_config(config).unwrap();
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SPOT).await;
}
