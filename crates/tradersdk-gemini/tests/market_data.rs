//! Public data: what is read from the answers recorded from Gemini, and how the
//! market stream follows an order book.

mod common;

use common::{d, gemini, mount, recorded, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_gemini::{GeminiTrader, MarketStreamService};
use tradersdk_testkit::{Answer, MockHttp, MockWs};

#[tokio::test]
async fn sizes_and_prices_are_in_base_and_quote() {
    let (_server, gemini) = gemini(MarketType::Spot).await;
    let spot = gemini.instrument(SPOT).await.unwrap();
    assert_eq!(spot.native, "BTCUSD");
    // `tick_size` of Gemini is the step of a size, `quote_increment` of a price.
    assert_eq!(spot.qty_step, d("0.00000001"));
    assert_eq!(spot.price_rule.tick_at(d("47000")), d("0.01"));
    assert_eq!(spot.min_qty, Some(d("0.00001")));
    assert!(spot.active);
    let small = gemini.instrument("PEPE/USD").await.unwrap();
    assert_eq!(small.min_qty, Some(d("1000")));
    assert_eq!(small.price_rule.tick_at(d("0.00001")), d("0.000000001"));
    // A closed pair stays in the list.
    assert!(!gemini.instrument("EFIL/FIL").await.unwrap().active);
    assert!(gemini.instrument(SWAP).await.is_err());
}

#[tokio::test]
async fn contracts_have_their_settlement_coin() {
    let (_server, gemini) = gemini(MarketType::Swap).await;
    let swap = gemini.instrument(SWAP).await.unwrap();
    assert_eq!(swap.native, "BTCGUSDPERP");
    assert_eq!(swap.settle.as_deref(), Some("GUSD"));
    // One contract is one unit of the base coin.
    assert_eq!(swap.qty_step, d("0.0001"));
    assert_eq!(swap.price_rule.tick_at(d("47000")), d("0.5"));
    assert_eq!(swap.to_contracts(d("0.05")), d("0.05"));
    let dollars = gemini.instrument("BTC/USDC:GUSD").await.unwrap();
    assert_eq!(dollars.native, "BTCUSDCPERP");
    assert!(gemini.instrument(SPOT).await.is_err());
}

#[tokio::test]
async fn the_ticker_reads_volumes_by_their_coin() {
    let (server, gemini) = gemini(MarketType::Swap).await;
    server.on(
        "GET",
        "/v1/riskstats/btcgusdperp",
        Answer::json(recorded("risk_stats")),
    );
    let ticker = gemini.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.symbol, SWAP);
    assert_eq!(
        (ticker.bid, ticker.ask, ticker.last),
        (Some(d("49360")), Some(d("49434.5")), Some(d("49560")))
    );
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("49429")), Some(d("49416.14")))
    );
    assert_eq!(
        (ticker.open_24h, ticker.high_24h, ticker.low_24h),
        (Some(d("47274")), Some(d("49873.5")), Some(d("47264")))
    );
    assert_eq!(ticker.volume_24h, Some(d("0.4932")));
    assert_eq!(ticker.turnover_24h, Some(d("24442.992")));
    assert_eq!(ticker.ts_us, Some(1_798_165_200_000_000));
}

#[tokio::test]
async fn open_interest_is_in_base_with_its_value() {
    let (server, gemini) = gemini(MarketType::Swap).await;
    server.on(
        "GET",
        "/v1/riskstats/btcgusdperp",
        Answer::json(recorded("risk_stats")),
    );
    let interest = gemini.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("12.4785"));
    assert_eq!(interest.value, Some(d("616799.7765")));
}

#[tokio::test]
async fn the_book_and_the_trades_are_read_exactly() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    server.on(
        "GET",
        "/v1/book/btcusd",
        Answer::json(recorded("order_book")),
    );
    server.on("GET", "/v1/trades/btcusd", Answer::json(recorded("trades")));
    let book = gemini.order_book(SPOT, 3).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (3, 3));
    assert_eq!(
        (book.bids[0].price, book.bids[0].quantity),
        (d("49384.11"), d("0.02264971"))
    );
    assert_eq!(
        (book.asks[0].price, book.asks[0].quantity),
        (d("49387.24"), d("0.04049891"))
    );
    assert_eq!(
        server.requests_to("GET", "/v1/book/btcusd")[0].query,
        "limit_bids=3&limit_asks=3"
    );

    let trades = gemini.public_trades(SPOT, 5).await.unwrap();
    assert_eq!(trades.len(), 5);
    assert!(trades.windows(2).all(|two| two[0].ts_us <= two[1].ts_us));
    let newest = trades.last().unwrap();
    assert_eq!(newest.id.as_deref(), Some("2840141041397638"));
    assert_eq!(
        (newest.price, newest.quantity, newest.side),
        (d("49387.24"), d("0.00010117"), OrderSide::Buy)
    );
    assert_eq!(newest.ts_us, 1_798_165_260_484_000);
}

#[tokio::test]
async fn candles_are_the_first_from_a_start_or_the_last() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    server.on(
        "GET",
        "/v2/candles/btcusd/1hr",
        Answer::json(recorded("candles")),
    );
    let last = gemini.candles(SPOT, Interval::H1, None, 2).await.unwrap();
    assert_eq!(last.len(), 2);
    let newest = &last[1];
    assert_eq!(newest.open_us, 1_798_160_400_000_000);
    assert_eq!(
        (newest.open, newest.high, newest.low, newest.close),
        (d("49344"), d("49578"), d("49284"), d("49560"))
    );
    assert_eq!(newest.volume, d("6.05250589"));
    let since = Some(1_798_142_400_000_000);
    let first = gemini.candles(SPOT, Interval::H1, since, 1).await.unwrap();
    assert_eq!(first[0].volume, d("31.54026684"));
}

/// An unknown name is answered with a plain text, not with JSON.
#[tokio::test]
async fn an_answer_that_is_not_json_is_an_error() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    server.on(
        "GET",
        "/v1/pubticker/btcusd",
        Answer::text(404, "'btcusd' does not have available data yet"),
    );
    assert!(gemini.ticker(SPOT).await.is_err());
}

#[tokio::test]
async fn the_time_is_asked_over_the_socket() {
    let socket = MockWs::start(|asked| {
        vec![json!({"id": asked["id"], "status": 200,
            "result": {"serverTime": 1_798_165_200_123_i64}})]
    })
    .await;
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    let config = ExchangeConfig::new(MarketType::Spot)
        .http_host(server.url())
        .ws_host(socket.url());
    let gemini = GeminiTrader::with_config(config).unwrap();
    assert_eq!(
        gemini.server_time_us().await.unwrap(),
        1_798_165_200_123_000
    );
    assert_eq!(socket.frames()[0]["method"], "time");
}

/// A change of the book of `btcusd` from update `first` to `last`.
fn depth(first: u64, last: u64, bids: Value, asks: Value) -> Value {
    json!({"e": "depthUpdate", "E": 1_798_165_200_000_000_000_i64, "s": "btcusd",
        "U": first, "u": last, "b": bids, "a": asks})
}

async fn market() -> (MockWs, MarketStreamService) {
    let socket = MockWs::start(|asked| vec![json!({"id": asked["id"], "status": 200})]).await;
    let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(socket.url());
    (socket, service)
}

fn book(event: Option<MarketDataEvent>) -> BookUpdate {
    match event {
        Some(MarketDataEvent::Book(book)) => book,
        other => panic!("not a book: {other:?}"),
    }
}

#[tokio::test]
async fn a_book_is_a_snapshot_and_changes_and_a_gap_brings_a_new_one() {
    let (socket, service) = market().await;
    let subscription = MarketDataSubscription::trades_and_book(&["BTC/USD"]);
    let (mut events, _task) = service.subscribe(subscription, 16).await.unwrap();
    socket
        .until("the subscription", |s| !s.frames().is_empty())
        .await;
    assert_eq!(
        socket.frames()[0],
        json!({"id": 1, "method": "subscribe", "params": ["btcusd@trade", "btcusd@depth@100ms"]})
    );
    assert_eq!(socket.connections(), ["/?snapshot=-1"]);
    let mut local = LocalBook::new();

    socket.push(depth(10, 10, json!([["100", "1"]]), json!([["101", "2"]])));
    let snapshot = book(events.recv().await);
    assert_eq!(snapshot.kind, BookUpdateKind::Snapshot);
    assert_eq!(snapshot.symbol, "BTCUSD");
    local.apply(&snapshot).unwrap();
    // One from before the snapshot.
    socket.push(depth(8, 9, json!([["99", "9"]]), json!([])));
    socket.push(depth(
        10,
        12,
        json!([["100", "0"], ["99.5", "3"]]),
        json!([]),
    ));
    let delta = book(events.recv().await);
    assert_eq!(
        (delta.kind, delta.prev_seq, delta.last_seq),
        (BookUpdateKind::Delta, Some(10), Some(12))
    );
    local.apply(&delta).unwrap();
    assert_eq!(
        (local.best_bid(), local.best_ask()),
        (Some(99.5), Some(101.0))
    );

    socket.push(depth(14, 15, json!([]), json!([])));
    match events.recv().await {
        Some(MarketDataEvent::Gap { expected, got, .. }) => {
            assert_eq!((expected, got), (Some(12), Some(14)));
        }
        other => panic!("not a gap: {other:?}"),
    }
    assert!(matches!(
        events.recv().await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    socket
        .until("the second subscription", |s| s.frames().len() == 2)
        .await;
    socket.push(depth(20, 20, json!([["100", "1"]]), json!([["101", "2"]])));
    assert_eq!(book(events.recv().await).kind, BookUpdateKind::Snapshot);
}

#[tokio::test]
async fn a_book_without_its_snapshot_is_asked_again() {
    let (socket, service) = market().await;
    let subscription = MarketDataSubscription::trades_and_book(&["BTC/USD"]);
    let (mut events, _task) = service.subscribe(subscription, 16).await.unwrap();
    socket
        .until("the subscription", |s| !s.frames().is_empty())
        .await;
    socket.push(depth(8, 9, json!([["99", "9"]]), json!([])));
    assert!(matches!(
        events.recv().await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn a_trade_names_the_side_of_the_taker() {
    let (socket, service) = market().await;
    let subscription = MarketDataSubscription::trades_and_book(&["BTC/USD"]);
    let (mut events, _task) = service.subscribe(subscription, 16).await.unwrap();
    socket
        .until("the subscription", |s| !s.frames().is_empty())
        .await;
    for (buyer_is_maker, side) in [(true, TakerSide::Sell), (false, TakerSide::Buy)] {
        socket.push(json!({"E": 1_798_165_200_123_000_000_i64, "s": "btcusd",
            "t": 2840141041397638_u64, "p": "49387.24", "q": "0.00010117",
            "m": buyer_is_maker}));
        match events.recv().await {
            Some(MarketDataEvent::Trade(trade)) => {
                assert_eq!(trade.taker_side, side);
                assert_eq!(trade.symbol, "BTCUSD");
                assert_eq!(trade.trade_id, "2840141041397638");
                assert_eq!(trade.ts_exchange_ms, 1_798_165_200_123);
            }
            other => panic!("not a trade: {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let socket = MockWs::start(|asked| {
        let error = json!({"code": -1013, "msg": "Invalid stream name: nothing@trade"});
        vec![json!({"id": asked["id"], "status": 400, "error": error})]
    })
    .await;
    let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(socket.url());
    let subscription = MarketDataSubscription::trades_and_book(&["NOTHING"]);
    let (mut events, task) = service.subscribe(subscription, 16).await.unwrap();
    assert!(events.recv().await.is_none());
    task.await.unwrap();
}
