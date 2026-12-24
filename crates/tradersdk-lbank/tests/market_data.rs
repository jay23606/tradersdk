//! Public data: answers and pushes recorded from LBank, history that takes more
//! than one page, and the public stream.

mod common;

use common::{d, lbank, ok, recorded, SPOT, SWAP};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc::Receiver;
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    BookUpdate, LocalBook, MarketDataEvent, MarketDataSubscription, MarketType as Market,
};
use tradersdk_core::traits::{ExchangeTrader, MarketDataStream};
use tradersdk_lbank::MarketStreamService;
use tradersdk_testkit::{Answer, MockHttp, MockWs, Say};

#[tokio::test]
async fn a_recorded_ticker_is_read() {
    let (_server, trader) = lbank(MarketType::Swap).await;
    let ticker = trader.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.symbol, SWAP);
    assert_eq!(ticker.last, Some(d("48333.8")));
    assert_eq!(ticker.mark, Some(d("48334.1")));
    assert_eq!(ticker.index, Some(d("48359.0")));
    assert_eq!(ticker.ts_us, Some(1_798_141_430_684_000));
    let funding = trader.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.0001"));
    assert_eq!(funding.interval_us, Some(8 * 3_600_000_000));
    assert_eq!(funding.funding_us, 1_798_156_800_000_000);
    let interest = trader.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("4252.9254"));

    let (_server, trader) = lbank(MarketType::Spot).await;
    let ticker = trader.ticker(SPOT).await.unwrap();
    // Spot has no mark price: empty text is no price.
    assert_eq!(
        (ticker.bid, ticker.ask),
        (Some(d("48362.49")), Some(d("48362.5")))
    );
    assert_eq!((ticker.mark, ticker.index), (None, None));
    let price = trader.get_current_price("btc_usdt").await.unwrap();
    assert_eq!(price, 48_362.5);
}

#[tokio::test]
async fn an_error_answer_is_an_error_and_not_a_price_of_zero() {
    let (server, trader) = lbank(MarketType::Spot).await;
    server.on(
        "POST",
        "/api/v3/market/tickers",
        Answer::json(recorded("bad_symbol")),
    );
    server.on(
        "POST",
        "/api/v3/market/depth",
        Answer::json(recorded("bad_symbol")),
    );
    let error = trader.ticker(SPOT).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
    assert_eq!(error.code(), Some("2012001"));
    assert!(trader.get_current_price(SPOT).await.is_err());
    assert!(ExchangeTrader::get_orderbook(&trader, SPOT, 5)
        .await
        .is_err());

    server.on("POST", "/api/v3/market/tickers", ok(json!({"list": []})));
    assert!(trader.get_current_price(SPOT).await.is_err());
}

#[tokio::test]
async fn a_recorded_book_trades_and_candles_are_read() {
    let (server, trader) = lbank(MarketType::Swap).await;
    for (path, file) in [
        ("/api/v3/market/depth", "depth"),
        ("/api/v3/market/trades", "trades_linear"),
        ("/api/v3/market/kline", "kline_linear"),
    ] {
        server.on("POST", path, Answer::json(recorded(file)));
    }
    let book = trader.order_book(SWAP, 5).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (5, 5));
    assert_eq!(book.bids[0].price, d("48336.2"));
    assert_eq!(book.bids[0].quantity, d("15.7512"));
    assert_eq!(book.asks[0].price, d("48336.3"));

    let trades = trader.public_trades(SWAP, 3).await.unwrap();
    assert_eq!(trades.len(), 3);
    // Oldest first.
    assert!(trades[0].ts_us < trades[2].ts_us);
    assert_eq!(trades[2].side, OrderSide::Buy);
    assert_eq!(trades[2].price, d("48339.7"));

    let candles = trader.candles(SWAP, Interval::H1, None, 3).await.unwrap();
    assert_eq!(candles.len(), 3);
    assert_eq!(candles[0].open_us, 1_798_131_600_000_000);
    assert_eq!(candles[2].close, d("48347.6"));
    assert_eq!(candles[2].volume, d("436.1720"));

    // Sizes of spot trades come in the exponent form, and without ids.
    let (server, trader) = lbank(MarketType::Spot).await;
    server.on(
        "POST",
        "/api/v3/market/trades",
        Answer::json(recorded("trades_spot")),
    );
    let trades = trader.public_trades(SPOT, 3).await.unwrap();
    assert!(trades.iter().any(|trade| trade.quantity == d("0.00003")));
}

#[tokio::test]
async fn pairs_are_read_with_their_steps() {
    let (_server, trader) = lbank(MarketType::Spot).await;
    let vigo = trader.instrument("vigo1m_usdt").await.unwrap();
    assert_eq!(vigo.symbol, "VIGO1M/USDT");
    assert_eq!(vigo.price_rule, PriceRule::Tick(d("0.000000000000001")));

    let (_server, trader) = lbank(MarketType::Swap).await;
    let listed = trader.load_instruments().await.unwrap();
    let fig = listed.iter().find(|one| one.native == "FIGUSDT").unwrap();
    assert!(!fig.active);
    let btc = listed.iter().find(|one| one.native == "BTCUSDT").unwrap();
    assert!(btc.active);
    assert_eq!(btc.price_rule, PriceRule::Tick(d("0.1")));
    assert_eq!(btc.qty_step, d("0.0001"));
}

#[tokio::test]
async fn a_symbol_is_found_however_it_is_written() {
    let (_server, trader) = lbank(MarketType::Spot).await;
    for (written, native) in [
        ("BTC/USDT", "btc_usdt"),
        ("BTC-USDT", "btc_usdt"),
        ("BTCUSDT", "btc_usdt"),
        ("btc_usdc", "btc_usdc"),
        ("BTCUSDC", "btc_usdc"),
        ("BTC", "none"),
        ("BTC/DOGE", "none"),
    ] {
        let found = trader.instrument(written).await;
        match native {
            "none" => assert_eq!(
                found.unwrap_err().kind(),
                ErrorKind::SymbolNotFound,
                "{written}"
            ),
            native => assert_eq!(found.unwrap().native, native, "{written}"),
        }
    }
    let (_server, trader) = lbank(MarketType::Swap).await;
    for written in [
        "BTC/USDT:USDT",
        "BTC/USDT",
        "BTCUSDT",
        "btc-usdt",
        "btc_usdt",
    ] {
        assert_eq!(
            trader.instrument(written).await.unwrap().native,
            "BTCUSDT",
            "{written}"
        );
    }
}

fn candle_row(open_ms: i64) -> Value {
    json!({"timestamp": open_ms.to_string(), "open": "1", "high": "2", "low": "1",
           "close": "1.5", "qty": "3", "amount": "4"})
}

/// The candles of a market with one a minute from `first` on. A period with
/// more than an answer holds is answered from the middle, as contracts are.
fn candle_answers(server: &MockHttp, first: i64, count: i64) {
    server.on_fn("POST", "/api/v3/market/kline", move |request| {
        let body = request.json();
        let limit = body["limit"].as_i64().unwrap();
        let start = body["startTime"].as_i64().unwrap_or(first);
        let end = body["endTime"].as_i64().unwrap_or(i64::MAX);
        let all: Vec<i64> = (0..count)
            .map(|i| first + i * 60_000)
            .filter(|open| (start..=end).contains(open))
            .collect();
        let skipped = match body.get("startTime") {
            None => all.len() - (limit as usize).min(all.len()),
            Some(_) if (end - start) / 60_000 > 1_000 => all.len() / 2,
            Some(_) => 0,
        };
        let rows: Vec<Value> = all[skipped..]
            .iter()
            .take(limit as usize)
            .map(|open| candle_row(*open))
            .collect();
        ok(json!({ "list": rows }))
    });
}

#[tokio::test]
async fn candles_are_read_from_the_start_that_was_asked_for() {
    const FIRST: i64 = 1_766_000_040_000;
    let (server, trader) = lbank(MarketType::Swap).await;
    candle_answers(&server, FIRST, 300_000);
    let asked = || server.requests_to("POST", "/api/v3/market/kline").len();
    let opened = |candles: Vec<Candle>| -> Vec<i64> {
        candles
            .iter()
            .map(|candle| candle.open_us / 1_000)
            .collect()
    };
    let row = |count: i64| -> Vec<i64> { (0..count).map(|i| FIRST + i * 60_000).collect() };
    let candles = trader
        .candles(SWAP, Interval::M1, Some(FIRST * 1_000), 2_200)
        .await
        .unwrap();
    assert_eq!(opened(candles), row(2_200));
    assert_eq!(asked(), 3);
    // Three years before the contract was listed.
    let start = (FIRST - 3 * 365 * 86_400_000) * 1_000;
    let candles = trader
        .candles(SWAP, Interval::M1, Some(start), 5)
        .await
        .unwrap();
    assert_eq!(opened(candles), row(5));
    assert!(asked() < 35, "{} requests", asked());
}

/// Payments every eight hours, the newest first as LBank lists them.
fn funding_pages(server: &MockHttp, newest_ms: i64, count: i64) {
    server.on_fn("POST", "/api/v3/market/funding-history", move |request| {
        let body = request.json();
        let page = body["pageIndex"].as_i64().unwrap();
        let size = body["size"].as_i64().unwrap();
        let start = body["startTimeMs"].as_i64().unwrap_or(0);
        let end = body["endTimeMs"].as_i64().unwrap_or(i64::MAX);
        let all: Vec<i64> = (0..count)
            .map(|i| newest_ms - i * 28_800_000)
            .filter(|time| (start..=end).contains(time))
            .collect();
        let rows: Vec<Value> = all
            .iter()
            .skip(((page - 1) * size) as usize)
            .take(size as usize)
            .map(|time| json!({"capitalRate": "0.0001", "fdRtTime": time.to_string()}))
            .collect();
        ok(json!({ "list": rows, "total": all.len() }))
    });
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn funding_history_turns_the_pages() {
    let newest = now_ms() - 60_000;
    let (server, trader) = lbank(MarketType::Swap).await;
    funding_pages(&server, newest, 400);
    let last = trader.funding_history(SWAP, None, 250).await.unwrap();
    assert_eq!(last.len(), 250);
    assert_eq!(last[249].funding_us, newest * 1_000);
    assert!(last
        .windows(2)
        .all(|pair| pair[0].funding_us < pair[1].funding_us));

    // From a moment 133 days back on, over two stretches of 90 days.
    let since = (newest - 399 * 28_800_000) * 1_000;
    let first = trader
        .funding_history(SWAP, Some(since), 350)
        .await
        .unwrap();
    assert_eq!(first.len(), 350);
    assert_eq!(first[0].funding_us, since);
    assert!(first
        .windows(2)
        .all(|pair| pair[1].funding_us - pair[0].funding_us == 28_800_000_000));
}

// The public stream.

const DEPTH: &str = "depth";

fn answer(topic: &str, channel: &str, pair: &str, code: u32, message: &str) -> Value {
    json!({
        "data": {"op": "sub", "code": code, "message": message},
        "tps": {"t": topic, "ch": channel, "p": {"pairs": [pair]}},
        "tid": format!("{topic}{channel}"), "ts": 1_798_141_486_807_i64,
    })
}

/// Accept every subscription.
fn accept(frame: &Value) -> Vec<Value> {
    if frame["op"] != "sub" {
        return Vec::new();
    }
    let mut replies = Vec::new();
    for topic in frame["tps"].as_array().unwrap() {
        for pair in topic["p"]["pairs"].as_array().unwrap() {
            replies.push(answer(
                topic["t"].as_str().unwrap(),
                topic["ch"].as_str().unwrap(),
                pair.as_str().unwrap(),
                200,
                "success",
            ));
        }
    }
    replies
}

fn frame(name: &str) -> Value {
    recorded("ws")[name].clone()
}

async fn open(
    ws: &MockWs,
    market: Market,
    pairs: &[&str],
    trades: bool,
    book: bool,
) -> Receiver<MarketDataEvent> {
    let service = MarketStreamService::new(false, market).with_ws_url(ws.url());
    let subscription = MarketDataSubscription {
        symbols: pairs.iter().map(|pair| pair.to_string()).collect(),
        trades,
        book,
        book_depth: None,
    };
    let (events, _task) = service.subscribe(subscription, 64).await.unwrap();
    events
}

async fn next(events: &mut Receiver<MarketDataEvent>) -> MarketDataEvent {
    tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("nothing came")
        .expect("the stream ended")
}

async fn next_book(events: &mut Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(update) => update,
        other => panic!("{other:?}"),
    }
}

fn sent(ws: &MockWs, op: &str) -> Vec<Value> {
    ws.frames()
        .into_iter()
        .filter(|frame| frame["op"] == op)
        .collect()
}

#[tokio::test]
async fn recorded_pushes_give_books_and_trades() {
    let ws = MockWs::start(accept).await;
    let mut events = open(&ws, Market::Spot, &["BTC/USDT"], true, true).await;
    ws.until("two subscriptions", |ws| sent(ws, "sub").len() == 2)
        .await;
    for asked in sent(&ws, "sub") {
        assert_eq!(asked["tps"][0]["p"]["pairs"], json!(["btc_usdt"]));
    }

    ws.push(frame("depth_spot"));
    let update = next_book(&mut events).await;
    assert_eq!(update.symbol, "btc_usdt");
    assert_eq!(update.first_seq, Some(11_165_960_331));
    assert_eq!(update.bids[0].price, 48_367.33);
    assert_eq!(update.asks[0].quantity, 0.35719);
    let mut book = LocalBook::new();
    book.apply(&update).unwrap();

    // An older book than the last one is dropped.
    let mut old = frame("depth_spot");
    old["data"]["q"] = json!(11_165_960_000_u64);
    ws.push(old);
    let mut new = frame("depth_spot");
    new["data"]["q"] = json!(11_165_960_400_u64);
    ws.push(new);
    let update = next_book(&mut events).await;
    assert_eq!(update.first_seq, Some(11_165_960_400));
    book.apply(&update).unwrap();

    // The same trade twice is one.
    ws.push(frame("trade_spot"));
    ws.push(frame("trade_spot"));
    for price in [48_359.64, 48_359.64, 48_359.64] {
        match next(&mut events).await {
            MarketDataEvent::Trade(trade) => {
                assert_eq!(trade.price, price);
                assert_eq!(trade.symbol, "btc_usdt");
            }
            other => panic!("{other:?}"),
        }
    }
    let mut after = frame("depth_spot");
    after["data"]["q"] = json!(11_165_960_500_u64);
    ws.push(after);
    assert_eq!(next_book(&mut events).await.first_seq, Some(11_165_960_500));

    ws.push(json!({"op": "ping", "ts": 1_798_141_497_701_i64}));
    ws.until("a pong", |ws| !sent(ws, "pong").is_empty()).await;
    assert_eq!(sent(&ws, "pong")[0]["ts"], 1_798_141_497_701_i64);
}

#[tokio::test]
async fn contracts_are_subscribed_by_their_own_names() {
    let ws = MockWs::start(accept).await;
    let mut events = open(&ws, Market::Swap, &["BTC/USDT:USDT"], true, true).await;
    ws.until("subscriptions", |ws| sent(ws, "sub").len() == 2)
        .await;
    let asked = sent(&ws, "sub")[1]["tps"][0].clone();
    assert_eq!(asked["ch"], "linear");
    assert_eq!(asked["p"]["pairs"], json!(["BTCUSDT"]));
    assert_eq!(asked["p"]["l"], 25);
    ws.push(frame("depth_linear"));
    assert_eq!(next_book(&mut events).await.symbol, "BTCUSDT");
    ws.push(frame("trade_linear"));
    assert!(matches!(next(&mut events).await, MarketDataEvent::Trade(_)));
}

#[tokio::test]
async fn a_refused_subscription_reaches_the_caller() {
    let ws = MockWs::start(|frame| match frame["op"] == "sub" {
        true => vec![answer(
            DEPTH,
            "spot",
            "nope_usdt",
            40002,
            "symbol not found",
        )],
        false => Vec::new(),
    })
    .await;
    let mut events = open(&ws, Market::Spot, &["nope_usdt"], false, true).await;
    let ended = tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("the refusal never came");
    assert!(ended.is_none(), "{ended:?}");
}

#[tokio::test]
async fn a_lost_connection_brings_a_fresh_book() {
    let books = |frame: &Value| {
        let mut said: Vec<Say> = accept(frame).into_iter().map(Say::Frame).collect();
        if frame["op"] == "sub" {
            for pair in ["btc_usdt", "eth_usdt"] {
                let mut book = recorded("ws")["depth_spot"].clone();
                book["data"]["s"] = json!(pair);
                said.push(Say::Frame(book));
            }
        }
        said
    };
    let ws = MockWs::saying(None, books).await;
    let mut events = open(&ws, Market::Spot, &["btc_usdt", "eth_usdt"], false, true).await;
    let first = next_book(&mut events).await;
    assert_eq!(next_book(&mut events).await.symbol, "eth_usdt");
    ws.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    // The numbers may start again: the book of the new connection is taken.
    for pair in ["btc_usdt", "eth_usdt"] {
        let again = next_book(&mut events).await;
        assert_eq!(
            (again.symbol.as_str(), again.first_seq),
            (pair, first.first_seq)
        );
    }
    assert_eq!(sent(&ws, "sub").len(), 2, "one for each connection");
}

#[tokio::test]
async fn a_test_network_has_no_stream() {
    let service = MarketStreamService::new(true, Market::Spot);
    let subscription = MarketDataSubscription::trades_and_book(&["btc_usdt"]);
    assert!(service.subscribe(subscription, 8).await.is_err());
}
