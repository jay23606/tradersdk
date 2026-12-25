//! Public market data, from answers recorded on 2026-12-25.

mod common;

use common::{cryptocom, d, path, recorded, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_testkit::{Answer, MockHttp, Request};

const HOUR_MS: i64 = 3_600_000;

fn serve(server: &MockHttp, method: &str, name: &str) {
    server.on("GET", &path(method), Answer::json(recorded(name)));
}

#[tokio::test]
async fn each_market_lists_its_own_instruments() {
    for (market, symbols) in [
        (MarketType::Spot, ["BTC/USDT", "ETH/USDT"]),
        (MarketType::Swap, ["BTC/USD:USD", "ETH/USD:USD"]),
    ] {
        let (_server, cryptocom) = cryptocom(market).await;
        // The dated future and the pair of another venue belong to neither.
        let instruments = cryptocom.load_instruments().await.unwrap();
        let found: Vec<&str> = instruments.iter().map(|one| one.symbol.as_str()).collect();
        assert_eq!(found, symbols);
        assert!(instruments.iter().all(|one| one.active));
    }
    let (_server, cryptocom) = cryptocom(MarketType::Swap).await;
    let btc = cryptocom.instrument(SWAP).await.unwrap();
    assert_eq!(btc.native, "BTCUSD-PERP");
    assert_eq!(btc.settle.as_deref(), Some("USD"));
    assert_eq!(btc.max_leverage, Some(100));
    assert_eq!(btc.round_qty(d("0.00019")), d("0.0001"));
    assert_eq!(btc.nearest_price(d("47000.04")), d("47000.0"));
}

#[tokio::test]
async fn a_delisted_instrument_stays_as_inactive_and_an_unreadable_one_is_left_out() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let mut listed = recorded("instruments");
    let rows = listed["result"]["data"].as_array_mut().unwrap();
    for row in rows.iter_mut() {
        if row["symbol"] == "BTCUSD-PERP" {
            row["tradable"] = json!(false);
        }
        // A contract of another size would make every size wrong.
        if row["symbol"] == "ETHUSD-PERP" {
            row["contract_size"] = json!("10");
        }
    }
    server.on("GET", &path("public/get-instruments"), Answer::json(listed));
    let instruments = cryptocom.load_instruments().await.unwrap();
    assert_eq!(instruments.len(), 1);
    assert!(!instruments[0].active);
}

#[tokio::test]
async fn the_ticker_is_read_in_coins_and_quote() {
    let (_server, cryptocom) = cryptocom(MarketType::Swap).await;
    let ticker = cryptocom.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.symbol, SWAP);
    assert_eq!(
        (ticker.last, ticker.bid, ticker.ask),
        (Some(d("49578.3")), Some(d("49568.5")), Some(d("49571.6")))
    );
    assert_eq!(
        (ticker.volume_24h, ticker.turnover_24h),
        (Some(d("6499.7201")), Some(d("316565320.77")))
    );
    assert_eq!(ticker.ts_us, Some(1_798_164_511_702_000));
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("49572.4")), Some(d("49601.7")))
    );
    // The exchange gives the change of the day: 5.19 %.
    assert_eq!(ticker.open_24h, Some(d("47132.1")));

    // The value of the trades is in dollars, not in the quote coin of a pair.
    let (server, spot) = common::cryptocom(MarketType::Spot).await;
    let pair = spot.ticker(SPOT).await.unwrap();
    assert_eq!((pair.mark, pair.index), (None, None));
    let asked = server.requests_to("GET", &path("public/get-valuations"));
    assert!(asked.is_empty(), "a pair has no mark price: {asked:?}");
    assert_eq!(pair.volume_24h, Some(d("1069.2516")));
    assert_eq!(pair.turnover_24h, None);

    let interest = cryptocom.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("6109.7180"));
    assert_eq!(
        cryptocom.server_time_us().await.unwrap(),
        1_798_164_511_702_000
    );
}

#[tokio::test]
async fn the_book_keeps_both_sides_in_order() {
    let (server, cryptocom) = cryptocom(MarketType::Spot).await;
    serve(&server, "public/get-book", "order_book");
    let book = cryptocom.order_book(SPOT, 500).await.unwrap();
    assert_eq!(book.bids[0].price, d("49597.67"));
    assert_eq!(book.bids[0].quantity, d("0.03654"));
    assert_eq!(book.asks[0].price, d("49597.68"));
    assert!(book.bids[0].price > book.bids[1].price);
    assert!(book.asks[0].price < book.asks[1].price);
    assert_eq!((book.sequence, book.symbol.as_str()), (None, SPOT));
    let request = server
        .requests_to("GET", &path("public/get-book"))
        .remove(0);
    assert_eq!(request.field("depth").as_deref(), Some("50"));
}

#[tokio::test]
async fn trades_come_oldest_first() {
    let (server, cryptocom) = cryptocom(MarketType::Spot).await;
    serve(&server, "public/get-trades", "trades");
    let trades = cryptocom.public_trades(SPOT, 1_000).await.unwrap();
    assert_eq!(trades.len(), 3);
    assert!(trades.windows(2).all(|pair| pair[0].ts_us <= pair[1].ts_us));
    let newest = trades.last().unwrap();
    assert_eq!(newest.id.as_deref(), Some("1798164527011283650"));
    assert_eq!(
        (newest.price, newest.quantity, newest.side),
        (d("49600.68"), d("0.00995"), OrderSide::Buy)
    );
}

#[tokio::test]
async fn the_funding_rate_is_paid_at_the_next_hour() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    serve(&server, "public/get-valuations", "funding_rate");
    let rate = cryptocom.funding_rate(SWAP).await.unwrap();
    assert_eq!(rate.rate, d("0.000005921"));
    assert_eq!(rate.funding_us, 1_798_167_600_000_000);
    assert_eq!(rate.interval_us, Some(3_600_000_000));
}

#[tokio::test]
async fn an_unknown_instrument_is_named_as_such() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    serve(&server, "public/get-tickers", "wrong_symbol");
    let error = cryptocom.ticker(SWAP).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
    let error = cryptocom.ticker("NOPE/USD:USD").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
}

fn number(request: &Request, name: &str) -> Option<i64> {
    request.field(name).map(|text| text.parse().unwrap())
}

/// Minute candles of 1000 minutes, given out as observed: the start counts, the
/// end does not, and the newest of the window are kept.
fn serve_candles(server: &MockHttp, now: i64) {
    let last = now - now % 60_000;
    server.on_fn("GET", &path("public/get-candlestick"), move |request| {
        let start = number(request, "start_ts").unwrap_or(0);
        let end = number(request, "end_ts").unwrap_or(i64::MAX);
        let count = number(request, "count").unwrap_or(25).min(300) as usize;
        let mut rows: Vec<Value> = (0..1_000)
            .map(|n| last - n * 60_000)
            .filter(|time| (start..end).contains(time))
            .take(count)
            .map(|time| json!({"o": "1", "h": "3", "l": "1", "c": "2", "v": "0.5", "t": time}))
            .collect();
        rows.reverse();
        Answer::json(json!({"code": 0, "result": {"data": rows}}))
    });
}

#[tokio::test]
async fn candles_are_read_in_pages() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let now = timestamp_ms();
    serve_candles(&server, now);
    let last = now - now % 60_000;
    let since = (last - 699 * 60_000) * 1_000;
    let found = cryptocom
        .candles(SWAP, Interval::M1, Some(since), 650)
        .await
        .unwrap();
    assert_eq!(found.len(), 650);
    assert_eq!(found[0].open_us, since);
    assert!(found
        .windows(2)
        .all(|pair| pair[1].open_us - pair[0].open_us == 60_000_000));

    let found = cryptocom
        .candles(SWAP, Interval::M1, None, 400)
        .await
        .unwrap();
    assert_eq!(found.len(), 400);
    assert_eq!(found.last().unwrap().open_us, last * 1_000);
}

/// Hourly rates of 40 days: 14 days before the end at most, newest first.
fn serve_funding(server: &MockHttp, now: i64) {
    let last = now - now % HOUR_MS;
    server.on_fn("GET", &path("public/get-valuations"), move |request| {
        let end = number(request, "end_ts").unwrap_or(i64::MAX);
        let start = number(request, "start_ts").unwrap_or(0);
        let top = end.min(last + 1);
        let rows: Vec<Value> = (0..960)
            .map(|n| last - n * HOUR_MS)
            .filter(|time| *time < top && *time >= start.max(top - 14 * 24 * HOUR_MS))
            .take(number(request, "count").unwrap_or(25) as usize)
            .map(|time| json!({"v": "0.000001", "t": time}))
            .collect();
        Answer::json(json!({"code": 0, "result": {"data": rows}}))
    });
}

#[tokio::test]
async fn funding_history_is_read_in_spans_of_two_weeks() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let now = timestamp_ms();
    serve_funding(&server, now);
    let hours = |found: &[FundingRate]| {
        assert!(found
            .windows(2)
            .all(|pair| pair[1].funding_us - pair[0].funding_us == HOUR_MS * 1_000));
        found.len()
    };
    let found = cryptocom.funding_history(SWAP, None, 700).await.unwrap();
    assert_eq!(hours(&found), 700);

    let since = (now - 30 * 24 * HOUR_MS) * 1_000;
    let found = cryptocom
        .funding_history(SWAP, Some(since), 500)
        .await
        .unwrap();
    assert_eq!(hours(&found), 500);
    assert!(found[0].funding_us - since < HOUR_MS * 1_000);

    // More than the contract has.
    let found = cryptocom
        .funding_history(SWAP, Some(0), 2_000)
        .await
        .unwrap();
    assert_eq!(hours(&found), 960);
}

#[tokio::test]
async fn the_first_candle_is_found_past_a_hole_in_the_history() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let now = timestamp_ms();
    let last = now - now % HOUR_MS;
    let oldest = last - 30_000 * HOUR_MS;
    server.on_fn("GET", &path("public/get-candlestick"), move |request| {
        let start = number(request, "start_ts").unwrap_or(0);
        let end = number(request, "end_ts").unwrap_or(i64::MAX);
        let count = number(request, "count").unwrap_or(25).min(300) as usize;
        // Ten candles, then nothing for years, then the last 1000 hours.
        let mut rows: Vec<Value> = (0..30_001)
            .filter(|n| *n < 1_000 || *n > 29_990)
            .map(|n| last - n * HOUR_MS)
            .filter(|time| (start..end).contains(time))
            .take(count)
            .map(|time| json!({"o": "1", "h": "3", "l": "1", "c": "2", "v": "0.5", "t": time}))
            .collect();
        rows.reverse();
        Answer::json(json!({"code": 0, "result": {"data": rows}}))
    });
    let since = (oldest - 50_000 * HOUR_MS) * 1_000;
    let found = cryptocom
        .candles(SWAP, Interval::H1, Some(since), 20)
        .await
        .unwrap();
    assert_eq!(found.len(), 20);
    assert_eq!(found[0].open_us, oldest * 1_000);
    assert_eq!(found[10].open_us, (last - 999 * HOUR_MS) * 1_000);
    // Short candles are looked for in hours first.
    let before = server.requests().len();
    let found = cryptocom
        .candles(SWAP, Interval::M1, Some(0), 5)
        .await
        .unwrap();
    assert_eq!(found.len(), 5);
    assert!(server.requests().len() - before < 400);
}
