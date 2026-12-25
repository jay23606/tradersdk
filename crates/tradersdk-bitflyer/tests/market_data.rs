//! Public data over HTTP and as a stream.

mod common;

use std::time::Duration;

use common::{bitflyer, d, recorded, refused, SPOT, SWAP};
use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tradersdk_bitflyer::MarketStreamService;
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::{Answer, MockHttp, MockWs, Say};

#[tokio::test]
async fn markets_are_split_into_spot_and_contracts() {
    let (_server, spot) = bitflyer(MarketType::Spot).await;
    let book = spot.instruments().await.unwrap();
    assert_eq!(book.all().len(), 8);
    let btc = spot.instrument(SPOT).await.unwrap();
    assert_eq!(
        (btc.native.as_str(), btc.qty_step, btc.price_rule.clone()),
        ("BTC_JPY", d("0.00000001"), PriceRule::Tick(d("1")))
    );
    let error = spot.instrument("FX_BTC_JPY").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);

    let (_server, swap) = bitflyer(MarketType::Swap).await;
    assert_eq!(swap.instruments().await.unwrap().all().len(), 1);
    let perpetual = swap.instrument(SWAP).await.unwrap();
    assert_eq!(perpetual.native, "FX_BTC_JPY");
    assert_eq!(perpetual.contract_size, d("1"));
}

#[tokio::test]
async fn the_volume_of_a_spot_pair_does_not_count_the_contracts() {
    let (server, spot) = bitflyer(MarketType::Spot).await;
    server.on(
        "GET",
        "/v1/getticker",
        Answer::json(recorded("ticker_spot")),
    );
    let ticker = spot.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.volume_24h, Some(d("469.23855416")));
    assert_eq!(
        (ticker.bid, ticker.ask, ticker.last),
        (Some(d("7842021")), Some(d("7855783")), Some(d("7842018")))
    );
    assert_eq!(ticker.ts_us, Some(1_798_140_448_993_000));
}

#[tokio::test]
async fn books_and_trades_are_read() {
    let (server, spot) = bitflyer(MarketType::Spot).await;
    server.on("GET", "/v1/getboard", Answer::json(recorded("order_book")));
    server.on("GET", "/v1/getexecutions", Answer::json(recorded("trades")));
    let book = spot.order_book(SPOT, 2).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (2, 2));
    assert_eq!(book.bids[0].price, d("7842025"));
    assert_eq!(book.asks[0].price, d("7855789"));

    let trades = spot.public_trades(SPOT, 1_000).await.unwrap();
    assert_eq!(
        server.requests_to("GET", "/v1/getexecutions")[0]
            .field("count")
            .as_deref(),
        Some("500")
    );
    let ids: Vec<_> = trades
        .iter()
        .map(|trade| trade.id.clone().unwrap())
        .collect();
    assert_eq!(ids, ["2661043596", "2661043599"]);
    assert_eq!(trades[1].price, d("7842018"));
}

#[tokio::test]
async fn funding_is_read() {
    let (server, swap) = bitflyer(MarketType::Swap).await;
    server.on(
        "GET",
        "/v1/getfundingrate",
        Answer::json(recorded("funding")),
    );
    let rate = swap.funding_rate(SWAP).await.unwrap();
    assert_eq!(rate.rate, d("0.0001"));
    assert_eq!(rate.funding_us, 1_798_146_000_000_000);

    let history = Answer::json(recorded("funding_history"));
    server.on("GET", "/v1/getfundingratehistory", history);
    let rates = swap.funding_history(SWAP, None, 2).await.unwrap();
    let times: Vec<_> = rates.iter().map(|rate| rate.funding_us).collect();
    assert!(times.windows(2).all(|pair| pair[0] < pair[1]), "{times:?}");
    assert_eq!(times.len(), 2);
}

/// Funding every 8 hours, given out as the address does: `from` picks the oldest
/// rows from a moment, and rows come newest first.
fn serve_funding(server: &MockHttp, rows: i64, start: i64) {
    const PERIOD: i64 = 8 * 3_600;
    let date = |seconds: i64| {
        let days = seconds.div_euclid(86_400) - 20_000;
        let hour = seconds.rem_euclid(86_400) / 3_600;
        let month = 10 + days / 28;
        let (year, month) = (2024 + (month - 1) / 12, (month - 1) % 12 + 1);
        format!("{year:04}-{month:02}-{:02}T{hour:02}:00:00", days % 28 + 1)
    };
    let all: Vec<(String, String)> = (0..rows)
        .map(|n| start + n * PERIOD)
        .map(|at| (date(at), date(at + PERIOD)))
        .collect();
    server.on_fn("GET", "/v1/getfundingratehistory", move |request| {
        let count: usize = request.field("count").unwrap().parse().unwrap();
        let from = request.field("from");
        let to = request.field("to");
        let mut found: Vec<_> = all
            .iter()
            .filter(|(at, _)| from.as_ref().is_none_or(|from| at >= from))
            .filter(|(at, _)| to.as_ref().is_none_or(|to| at <= to))
            .collect();
        match from {
            Some(_) => found.truncate(count),
            None => {
                found.drain(..found.len().saturating_sub(count));
            }
        }
        let rows: Vec<Value> = found
            .iter()
            .rev()
            .map(|(at, paid)| {
                json!({"calculation_date": at, "settlement_date": paid, "rate": 0.0001})
            })
            .collect();
        Answer::json(json!(rows))
    });
}

#[tokio::test]
async fn funding_history_is_read_in_pages() {
    let (server, swap) = bitflyer(MarketType::Swap).await;
    let start = 20_000 * 86_400;
    serve_funding(&server, 700, start);
    let all = swap.funding_history(SWAP, None, 1_000).await.unwrap();
    assert_eq!(all.len(), 700);
    assert!(all
        .windows(2)
        .all(|pair| pair[0].funding_us < pair[1].funding_us));

    let since = all[10].funding_us;
    let from = swap.funding_history(SWAP, Some(since), 600).await.unwrap();
    assert_eq!(from.len(), 600);
    assert_eq!(from[0].funding_us, since);
    assert_eq!(from[599].funding_us, all[609].funding_us);
}

#[tokio::test]
async fn refusals_of_public_calls_are_typed() {
    let (server, spot) = bitflyer(MarketType::Spot).await;
    server.on("GET", "/v1/getticker", refused(-100, "Invalid product"));
    let error = spot.ticker(SPOT).await.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::SymbolNotFound, Some("-100"))
    );

    for call in [
        spot.funding_rate(SPOT).await.err(),
        spot.positions(None).await.err(),
    ] {
        assert_eq!(call.unwrap().kind(), ErrorKind::Unsupported);
    }
}

fn answer(frame: &Value) -> Vec<Value> {
    vec![json!({"jsonrpc": "2.0", "id": frame["id"], "result": true})]
}

fn channel(name: &str, message: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "channelMessage",
        "params": {"channel": name, "message": message}})
}

fn board(price: i64, size: f64) -> Value {
    json!({"mid_price": 7_000_000, "bids": [{"price": price, "size": size}],
        "asks": [{"price": 0, "size": 1}, {"price": price + 10, "size": size}]})
}

async fn next(events: &mut Receiver<MarketDataEvent>) -> MarketDataEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

fn book(event: MarketDataEvent) -> BookUpdate {
    match event {
        MarketDataEvent::Book(update) => update,
        other => panic!("{other:?}"),
    }
}

fn subscription(symbol: &str) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.to_owned()],
        trades: true,
        book: true,
        book_depth: Some(50),
    }
}

async fn stream(ws: &MockWs) -> (MockHttp, MarketStreamService) {
    let server = MockHttp::start().await;
    common::mount(&server);
    let stream = MarketStreamService::new(false, MarketType::Spot)
        .with_http_url(server.url())
        .with_ws_url(ws.url());
    (server, stream)
}

#[tokio::test]
async fn a_book_starts_with_a_snapshot_again_after_a_reconnection() {
    const SNAPSHOT: &str = "lightning_board_snapshot_BTC_JPY";
    const CHANGES: &str = "lightning_board_BTC_JPY";
    let ws = MockWs::start(answer).await;
    let (_server, service) = stream(&ws).await;
    let (mut events, _task) = service.subscribe(subscription(SPOT), 16).await.unwrap();
    ws.until("three subscriptions", |ws| ws.frames().len() == 3)
        .await;

    // A change before the first snapshot has nothing to change.
    ws.push(channel(CHANGES, board(1, 1.0)));
    ws.push(channel(SNAPSHOT, board(7_000_000, 0.5)));
    ws.push(channel(CHANGES, board(6_999_999, 0.0)));
    let first = book(next(&mut events).await);
    assert_eq!(first.kind, BookUpdateKind::Snapshot);
    assert_eq!(
        (first.symbol.as_str(), first.bids[0].price),
        ("BTC_JPY", 7_000_000.0)
    );
    assert_eq!(first.asks.len(), 1, "the row with no price is not a level");
    let change = book(next(&mut events).await);
    assert_eq!(change.kind, BookUpdateKind::Delta);
    assert_eq!(change.bids[0].quantity, 0.0);

    ws.push(channel(
        "lightning_executions_BTC_JPY",
        json!([{"id": 5, "side": "SELL", "price": 7_000_000, "size": 0.25,
            "exec_date": "2026-12-24T19:26:29.5076544Z"}]),
    ));
    let MarketDataEvent::Trade(trade) = next(&mut events).await else {
        panic!("not a trade");
    };
    assert_eq!((trade.trade_id.as_str(), trade.quantity), ("5", 0.25));
    assert_eq!(trade.taker_side, TakerSide::Sell);
    assert_eq!(trade.ts_exchange_ms, 1_798_140_389_507);

    ws.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Gap { .. }
    ));
    ws.until("subscriptions again", |ws| ws.frames().len() == 6)
        .await;
    ws.push(channel(CHANGES, board(1, 1.0)));
    ws.push(channel(SNAPSHOT, board(7_000_100, 0.5)));
    assert_eq!(book(next(&mut events).await).kind, BookUpdateKind::Snapshot);
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let ws = MockWs::saying(None, |frame| {
        let error = json!({"code": -32602, "message": "invalid channel"});
        vec![Say::Frame(
            json!({"jsonrpc": "2.0", "id": frame["id"], "error": error}),
        )]
    })
    .await;
    let (_server, service) = stream(&ws).await;
    let (mut events, task) = service.subscribe(subscription(SPOT), 16).await.unwrap();
    let end = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    assert!(end.expect("the stream ends").is_none());
    task.await.unwrap();
}

#[tokio::test]
async fn an_unknown_symbol_is_refused_before_the_connection() {
    let ws = MockWs::start(answer).await;
    let (_server, service) = stream(&ws).await;
    assert!(service
        .subscribe(subscription("DOGE/JPY"), 16)
        .await
        .is_err());
    assert!(ws.connections().is_empty());
    let testnet = MarketStreamService::new(true, MarketType::Spot);
    assert!(testnet.subscribe(subscription(SPOT), 16).await.is_err());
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
    let trader = tradersdk_bitflyer::BitflyerTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_bitflyer::MarketStreamService::with_config(config).unwrap();
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SPOT).await;
}
