//! Public data: what is asked for and how the recorded answers are read.

mod common;

use common::{bybit, d, list, number, ok, recorded, refused, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, Request};

const MINUTE_MS: i64 = 60_000;
/// Start of the first candle of `minutes`.
const FIRST_MS: i64 = 1_798_000_020_000;

/// Serve a recorded answer.
async fn serving(market: MarketType, path: &str, name: &str) -> tradersdk_bybit::BybitTrader {
    let (server, bybit) = bybit(market).await;
    server.on("GET", path, Answer::json(recorded(name)));
    bybit
}

#[tokio::test]
async fn a_ticker_is_read() {
    let (_server, swap) = bybit(MarketType::Swap).await;
    let ticker = swap.ticker("BTCUSDT").await.unwrap();
    assert_eq!(ticker.symbol, SWAP);
    assert_eq!(ticker.last, Some(d("47112.9")));
    assert_eq!(
        (ticker.bid, ticker.ask),
        (Some(d("47112.9")), Some(d("47113")))
    );
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("47112.9")), Some(d("47132.27")))
    );
    assert_eq!(
        (ticker.high_24h, ticker.low_24h),
        (Some(d("47486")), Some(d("46081")))
    );
    assert_eq!(ticker.open_24h, Some(d("47067.7")));
    assert_eq!(ticker.volume_24h, Some(d("73064.312")));
    assert_eq!(ticker.turnover_24h, Some(d("3430356545.6037")));

    let (_server, spot) = bybit(MarketType::Spot).await;
    let ticker = spot.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.symbol, SPOT);
    assert_eq!(
        (ticker.last, ticker.bid),
        (Some(d("47132.9")), Some(d("47132.8")))
    );
    assert_eq!(ticker.mark, None);
}

#[tokio::test]
async fn funding_and_open_interest_come_from_the_ticker() {
    let (_server, bybit) = bybit(MarketType::Swap).await;
    let funding = bybit.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.00008145"));
    assert_eq!(funding.funding_us, 1_798_099_200_000_000);
    assert_eq!(funding.interval_us, Some(8 * 3_600_000_000));
    let interest = bybit.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("33591.333"));
    assert_eq!(interest.value, Some(d("1582585112.5")));
}

#[tokio::test]
async fn the_time_of_the_server_is_in_microseconds() {
    let (_server, bybit) = bybit(MarketType::Swap).await;
    assert_eq!(bybit.server_time_us().await.unwrap(), 1_798_085_400_987_483);
}

#[tokio::test]
async fn an_order_book_is_read() {
    let bybit = serving(MarketType::Swap, "/v5/market/orderbook", "order_book").await;
    let book = bybit.order_book(SWAP, 2).await.unwrap();
    let prices = |side: &[BookLevel]| side.iter().map(|level| level.price).collect::<Vec<_>>();
    assert_eq!(prices(&book.bids), [d("47110.7"), d("47110.6")]);
    assert_eq!(prices(&book.asks), [d("47110.8"), d("47110.9")]);
    assert_eq!(book.bids[0].quantity, d("3.274"));
    assert_eq!(book.sequence, Some(6_000_325));
    assert_eq!(book.ts_us, Some(1_798_085_402_321_000));
}

#[tokio::test]
async fn trades_are_oldest_first() {
    let bybit = serving(MarketType::Swap, "/v5/market/recent-trade", "trades").await;
    let trades = bybit.public_trades(SWAP, 2).await.unwrap();
    let times: Vec<i64> = trades.iter().map(|trade| trade.ts_us).collect();
    assert_eq!(times, [1_798_085_400_444_000, 1_798_085_400_495_000]);
    let last = &trades[1];
    assert_eq!((last.price, last.quantity), (d("47112.9"), d("0.045")));
    assert_eq!(last.side, OrderSide::Sell);
    assert_eq!(
        last.id.as_deref(),
        Some("bbd125d3-2fe9-591d-b62c-5d2b0e927d99")
    );
}

#[tokio::test]
async fn recorded_candles_are_oldest_first() {
    let bybit = serving(MarketType::Swap, "/v5/market/kline", "candles").await;
    let candles = bybit.candles(SWAP, Interval::H1, None, 2).await.unwrap();
    let times: Vec<i64> = candles.iter().map(|candle| candle.open_us).collect();
    assert_eq!(times, [1_798_081_200_000_000, 1_798_084_800_000_000]);
    let last = &candles[1];
    let prices = [last.open, last.high, last.low, last.close];
    assert_eq!(
        prices,
        [d("47141.9"), d("47160"), d("47105.5"), d("47112.9")]
    );
    assert_eq!(last.volume, d("153.792"));
    assert_eq!(last.turnover, Some(d("7249290.1343")));
}

/// 2500 candles of a minute, given out as Bybit does it: at most 1000, newest
/// first, from `start` on or up to `end`.
fn minutes(request: &Request) -> Answer {
    assert_eq!(request.field("interval").as_deref(), Some("1"));
    let limit = number(request, "limit") as usize;
    assert!((1..=1_000).contains(&limit), "a page of {limit}");
    let times = (0..2_500).map(|n| FIRST_MS + n * MINUTE_MS);
    let mut times: Vec<i64> = match (request.field("start"), request.field("end")) {
        (Some(start), None) => {
            let start: i64 = start.parse().unwrap();
            times.filter(|time| *time >= start).take(limit).collect()
        }
        (None, end) => {
            let end = end.map_or(i64::MAX, |end| end.parse().unwrap());
            let times: Vec<i64> = times.filter(|time| *time <= end).collect();
            times[times.len().saturating_sub(limit)..].to_vec()
        }
        both => panic!("{both:?}"),
    };
    times.reverse();
    let row = |time: i64| json!([time.to_string(), "1", "2", "0.5", "1.5", "10", "15"]);
    ok(json!({"category": "linear", "list": times.into_iter().map(row).collect::<Vec<_>>()}))
}

#[tokio::test]
async fn candles_are_read_in_pages() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    server.on_fn("GET", "/v5/market/kline", minutes);
    let starts = |candles: Vec<Candle>| -> Vec<i64> {
        let minute = |candle: Candle| (candle.open_us / 1_000 - FIRST_MS) / MINUTE_MS;
        candles.into_iter().map(minute).collect()
    };

    // The candle that is open at that moment has started before it.
    let since = (FIRST_MS + 9 * MINUTE_MS) * 1_000 + 1;
    let found = bybit
        .candles(SWAP, Interval::M1, Some(since), 1_200)
        .await
        .unwrap();
    assert_eq!(starts(found), (10..1_210).collect::<Vec<_>>());
    let found = bybit
        .candles(SWAP, Interval::M1, None, 1_200)
        .await
        .unwrap();
    assert_eq!(starts(found), (1_300..2_500).collect::<Vec<_>>());
    let found = bybit
        .candles(SWAP, Interval::M1, Some(since), 9_999)
        .await
        .unwrap();
    assert_eq!(starts(found), (10..2_500).collect::<Vec<_>>());
}

/// 500 funding rates, given out as Bybit does it: the newest 200 of the window.
fn rates(request: &Request) -> Answer {
    let limit = number(request, "limit") as usize;
    assert!((1..=200).contains(&limit), "a page of {limit}");
    let start = request
        .field("startTime")
        .map_or(0, |time| time.parse().unwrap());
    let end = request
        .field("endTime")
        .map_or(i64::MAX, |time| time.parse().unwrap());
    if request.field("startTime").is_some() && request.field("endTime").is_none() {
        return refused(10001, "params error: startTime without endTime");
    }
    let rows = (0..500)
        .rev()
        .map(|n| (n, FIRST_MS + n * 480 * MINUTE_MS - 500 * 480 * MINUTE_MS))
        .filter(|(_, time)| (start..=end).contains(time))
        .take(limit)
        .map(|(n, time)| {
            json!({
                "symbol": "BTCUSDT", "fundingRate": n.to_string(),
                "fundingRateTimestamp": time.to_string(),
            })
        });
    list(rows.collect::<Vec<Value>>().into())
}

#[tokio::test]
async fn funding_history_is_read_in_pages() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    server.on_fn("GET", "/v5/market/funding/history", rates);
    let numbers = |rates: Vec<FundingRate>| -> Vec<String> {
        rates.iter().map(|rate| rate.rate.to_string()).collect()
    };
    let expected =
        |range: std::ops::Range<i64>| -> Vec<String> { range.map(|n| n.to_string()).collect() };
    let found = bybit.funding_history(SWAP, None, 250).await.unwrap();
    assert_eq!(numbers(found), expected(250..500));
    let since = (FIRST_MS - 490 * 480 * MINUTE_MS) * 1_000;
    let found = bybit.funding_history(SWAP, Some(since), 250).await.unwrap();
    assert_eq!(numbers(found), expected(10..260));
}

#[tokio::test]
async fn the_cursor_is_sent_as_it_came() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    let last =
        json!([{"openInterest": "2", "singleOpenInterest": "1", "timestamp": "1798077600000"}]);
    let answers = vec![Answer::json(recorded("open_interest")), list(last)];
    server.on_each("GET", "/v5/market/open-interest", answers);
    let found = bybit
        .open_interest_history(SWAP, Interval::H1, None, 300)
        .await
        .unwrap();
    let sizes: Vec<_> = found.iter().map(|interest| interest.quantity).collect();
    assert_eq!(sizes, [d("1"), d("33717.779"), d("33587.484")]);
    assert_eq!(found[2].ts_us, Some(1_798_084_800_000_000));
    // The list has no values, and a made up one would be taken for a real one.
    assert_eq!(found[2].value, None);
    let requests = server.requests_to("GET", "/v5/market/open-interest");
    let cursor = "cursor=lastid%3D37709248%26lasttime%3D1798081200";
    assert!(
        !requests[0].query.contains("cursor"),
        "{}",
        requests[0].query
    );
    assert!(requests[1].query.contains(cursor), "{}", requests[1].query);
    // Bybit answers these with holes.
    for interval in [Interval::H6, Interval::H12] {
        let refused = bybit.open_interest_history(SWAP, interval, None, 2).await;
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::Unsupported);
    }
}

#[tokio::test]
async fn instruments_are_read_in_pages() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    let recorded = recorded("instruments_linear");
    let (first, second) = (
        &recorded["result"]["list"][0],
        &recorded["result"]["list"][1],
    );
    let mut dated = first.clone();
    dated["symbol"] = json!("BTCUSDT-26MAR27");
    dated["contractType"] = json!("LinearFutures");
    let broken = json!({"symbol": "NEWUSDT", "contractType": "LinearPerpetual"});
    let pages = vec![
        ok(json!({"list": [first, dated, broken], "nextPageCursor": "page%3D2"})),
        list(json!([second])),
    ];
    server.on_each("GET", "/v5/market/instruments-info", pages);
    let book = bybit.instruments().await.unwrap();
    let symbols: Vec<_> = book.all().iter().map(|one| one.symbol.as_str()).collect();
    assert_eq!(symbols, [SWAP, "BTC/USDC:USDC"]);
    let instrument = bybit.instrument("BTCPERP").await.unwrap();
    assert_eq!(instrument.symbol, "BTC/USDC:USDC");
    assert_eq!(instrument.max_leverage, Some(125));
    let instrument = bybit.instrument(SWAP).await.unwrap();
    assert_eq!(
        (instrument.qty_step, instrument.min_notional),
        (d("0.001"), Some(d("5")))
    );
    assert_eq!(instrument.round_qty(d("0.01030928")), d("0.010"));
    assert_eq!(instrument.max_order_qty(true), Some(d("150")));
}

#[tokio::test]
async fn refusals_are_typed_errors() {
    let forbidden = "403 Forbidden, access too frequent";
    let cases = [
        (
            Answer::json(recorded("wrong_symbol")),
            ErrorKind::SymbolNotFound,
            Some("10001"),
        ),
        (
            refused(10006, "Too many visits!"),
            ErrorKind::RateLimited,
            Some("10006"),
        ),
        (
            refused(10003, "API key is invalid."),
            ErrorKind::Authentication,
            Some("10003"),
        ),
        (Answer::text(403, forbidden), ErrorKind::RateLimited, None),
    ];
    for (answer, kind, code) in cases {
        let (server, bybit) = bybit(MarketType::Swap).await;
        bybit.instruments().await.unwrap();
        server.on("GET", "/v5/market/tickers", answer.clone());
        server.on("GET", "/v5/account/wallet-balance", answer.clone());
        let error = bybit.balances().await.unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
        if code.is_some() {
            assert_eq!(error.code(), code, "{error}");
        }
        let error = bybit.ticker(SWAP).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
    }
}

#[tokio::test]
async fn spot_has_no_calls_of_contracts() {
    let (server, bybit) = bybit(MarketType::Spot).await;
    let errors = [
        bybit.funding_rate(SPOT).await.err(),
        bybit.open_interest(SPOT).await.err(),
        bybit.positions(None).await.err(),
        bybit.set_leverage(SPOT, 5).await.err(),
    ];
    for error in errors {
        assert_eq!(error.unwrap().kind(), ErrorKind::Unsupported);
    }
    assert!(server.requests().is_empty());
}
