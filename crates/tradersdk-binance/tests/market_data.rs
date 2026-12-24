//! Public data: what is asked for and how the recorded answers are read.

mod common;

use common::{binance, d, number, recorded, refused, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_binance::BinanceTrader;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_testkit::{Answer, MockHttp, Request};

const MINUTE_MS: i64 = 60_000;
const HOUR_MS: i64 = 60 * MINUTE_MS;
/// Start of the first candle of `minutes`.
const FIRST_MS: i64 = 1_798_000_020_000;

/// Serve a recorded answer.
async fn serving(market: MarketType, path: &str, name: &str) -> (MockHttp, BinanceTrader) {
    let (server, binance) = binance(market).await;
    server.on("GET", path, Answer::json(recorded(name)));
    (server, binance)
}

#[tokio::test]
async fn a_ticker_is_read() {
    let (_server, swap) = binance(MarketType::Swap).await;
    let ticker = swap.ticker("BTCUSDT").await.unwrap();
    assert_eq!(ticker.symbol, SWAP);
    assert_eq!(ticker.last, Some(d("48030")));
    assert_eq!(
        (ticker.bid, ticker.ask),
        (Some(d("48030.5")), Some(d("48030.6")))
    );
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("48028.4")), Some(d("48041.08413043")))
    );
    assert_eq!(
        (ticker.high_24h, ticker.low_24h),
        (Some(d("48048.3")), Some(d("46103.8")))
    );
    assert_eq!(ticker.open_24h, Some(d("47287.2")));
    assert_eq!(ticker.volume_24h, Some(d("203794.009")));
    assert_eq!(ticker.turnover_24h, Some(d("9586717465.42")));

    let (_server, spot) = binance(MarketType::Spot).await;
    let ticker = spot.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.symbol, SPOT);
    assert_eq!(
        (ticker.last, ticker.bid, ticker.ask),
        (
            Some(d("48022.67")),
            Some(d("48022.67")),
            Some(d("48022.68"))
        )
    );
    assert_eq!(ticker.volume_24h, Some(d("19546.16885")));
    assert_eq!(ticker.turnover_24h, Some(d("920141008.9857173")));
    assert_eq!((ticker.mark, ticker.index), (None, None));
}

#[tokio::test]
async fn the_funding_rate_knows_its_interval() {
    let (server, binance) = binance(MarketType::Swap).await;
    let funding = binance.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.symbol, SWAP);
    assert_eq!(funding.rate, d("0.0001"));
    assert_eq!(funding.funding_us, 1_798_128_000_000_000);
    // The list has only the contracts that were ever changed.
    assert_eq!(funding.interval_us, Some(8 * HOUR_MS * 1_000));
    binance.funding_rate(SWAP).await.unwrap();
    let lists = server.requests_to("GET", "/fapi/v1/fundingInfo");
    assert_eq!(lists.len(), 1, "the list is kept");

    let (server, binance) = common::binance(MarketType::Swap).await;
    let hours = json!([{"symbol": "BTCUSDT", "fundingIntervalHours": 4}]);
    server.on("GET", "/fapi/v1/fundingInfo", Answer::json(hours));
    let funding = binance.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.interval_us, Some(4 * HOUR_MS * 1_000));
}

#[tokio::test]
async fn open_interest_is_read() {
    let path = "/fapi/v1/openInterest";
    let (_server, binance) = serving(MarketType::Swap, path, "open_interest_perp").await;
    let interest = binance.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("115670.531"));
    // The answer has no value, and a made up one would be taken for a real one.
    assert_eq!(interest.value, None);
    assert_eq!(interest.ts_us, Some(1_798_100_510_028_000));
}

#[tokio::test]
async fn the_time_of_the_server_is_in_microseconds() {
    let (_server, binance) = binance(MarketType::Swap).await;
    let time = binance.server_time_us().await.unwrap();
    assert_eq!(time, 1_798_100_458_299_000);
}

#[tokio::test]
async fn an_order_book_is_read() {
    let prices = |side: &[BookLevel]| side.iter().map(|level| level.price).collect::<Vec<_>>();
    let (server, swap) = serving(MarketType::Swap, "/fapi/v1/depth", "depth_perp").await;
    let book = swap.order_book(SWAP, 2).await.unwrap();
    assert_eq!(prices(&book.bids), [d("48025.9"), d("48025.8")]);
    assert_eq!(prices(&book.asks), [d("48026"), d("48026.1")]);
    assert_eq!(book.bids[0].quantity, d("0.894"));
    assert_eq!(book.sequence, Some(12_534_120_216_651));
    assert_eq!(book.ts_us, Some(1_798_100_500_445_000));
    // Contracts have books of a few sizes only, and any other one is refused.
    for (depth, limit) in [(2, 5), (30, 50), (200, 500), (5_000, 1_000)] {
        swap.order_book(SWAP, depth).await.unwrap();
        let requests = server.requests_to("GET", "/fapi/v1/depth");
        assert_eq!(number(requests.last().unwrap(), "limit"), limit);
    }

    let (server, spot) = serving(MarketType::Spot, "/api/v3/depth", "depth_spot").await;
    let book = spot.order_book(SPOT, 2).await.unwrap();
    assert_eq!(prices(&book.bids), [d("48014.08"), d("48014.07")]);
    assert_eq!(prices(&book.asks), [d("48014.09"), d("48014.1")]);
    assert_eq!(book.sequence, Some(105_968_296_926));
    assert_eq!(book.ts_us, None, "spot does not say when");
    let requests = server.requests_to("GET", "/api/v3/depth");
    assert_eq!(number(&requests[0], "limit"), 2);
}

#[tokio::test]
async fn trades_are_oldest_first() {
    let (_server, swap) = serving(MarketType::Swap, "/fapi/v1/trades", "trades_perp").await;
    let trades = swap.public_trades(SWAP, 3).await.unwrap();
    let ids: Vec<_> = trades.iter().map(|trade| trade.id.as_deref()).collect();
    let expected = ["8577907292", "8577907293", "8577907294"].map(Some);
    assert_eq!(ids, expected);
    let first = &trades[0];
    assert_eq!((first.price, first.quantity), (d("48028.3"), d("0.002")));
    // The buyer was waiting in the book, so the trade is a sell.
    assert_eq!(first.side, OrderSide::Sell);
    assert_eq!(first.ts_us, 1_798_100_503_569_000);

    let (_server, spot) = serving(MarketType::Spot, "/api/v3/trades", "trades_spot").await;
    let trades = spot.public_trades(SPOT, 3).await.unwrap();
    let first = &trades[0];
    assert_eq!((first.price, first.quantity), (d("48012.28"), d("0.00011")));
    assert_eq!(
        (first.side, first.ts_us),
        (OrderSide::Sell, 1_798_100_435_873_000)
    );
}

#[tokio::test]
async fn recorded_candles_are_oldest_first() {
    let (_server, binance) = serving(MarketType::Swap, "/fapi/v1/klines", "candles_perp").await;
    let candles = binance.candles(SWAP, Interval::H1, None, 3).await.unwrap();
    let times: Vec<i64> = candles.iter().map(|candle| candle.open_us).collect();
    let expected = [
        1_798_092_000_000_000,
        1_798_095_600_000_000,
        1_798_099_200_000_000,
    ];
    assert_eq!(times, expected);
    let last = &candles[2];
    let prices = [last.open, last.high, last.low, last.close];
    let expected = [d("47802.6"), d("48048.3"), d("47785.6"), d("48025.9")];
    assert_eq!(prices, expected);
    assert_eq!(last.volume, d("4553.888"));
    assert_eq!(last.turnover, Some(d("218307538.6578")));
}

/// Entries at these moments, given out as Binance does it: at most `most`, from
/// `startTime` on or the newest up to `endTime`, oldest first.
fn page(request: &Request, times: impl Iterator<Item = i64>, most: usize) -> Vec<i64> {
    let limit = number(request, "limit") as usize;
    assert!((1..=most).contains(&limit), "a page of {limit}");
    let time = |name: &str| request.field(name).map(|time| time.parse::<i64>().unwrap());
    let (start, end) = (time("startTime"), time("endTime").unwrap_or(i64::MAX));
    let from = start.unwrap_or(0);
    let times: Vec<i64> = times.filter(|time| (from..=end).contains(time)).collect();
    match start {
        Some(_) => times.into_iter().take(limit).collect(),
        None => times[times.len().saturating_sub(limit)..].to_vec(),
    }
}

/// 2500 candles of a minute.
fn minutes(request: &Request) -> Answer {
    assert_eq!(request.field("interval").as_deref(), Some("1m"));
    let times = (0..2_500).map(|n| FIRST_MS + n * MINUTE_MS);
    let row = |time: i64| {
        let close = time + MINUTE_MS - 1;
        json!([time, "1", "2", "0.5", "1.5", "10", close, "15", 7, "5", "7", "0"])
    };
    let rows = page(request, times, 1_000).into_iter().map(row);
    Answer::json(rows.collect::<Vec<Value>>().into())
}

#[tokio::test]
async fn candles_are_read_in_pages() {
    let (server, binance) = binance(MarketType::Swap).await;
    server.on_fn("GET", "/fapi/v1/klines", minutes);
    let starts = |candles: Vec<Candle>| -> Vec<i64> {
        let minute = |candle: Candle| (candle.open_us / 1_000 - FIRST_MS) / MINUTE_MS;
        candles.into_iter().map(minute).collect()
    };
    // The candle that is open at that moment has started before it.
    let since = Some((FIRST_MS + 9 * MINUTE_MS) * 1_000 + 1);
    for (since, limit, expected) in [
        (since, 1_200, 10..1_210),
        (None, 1_200, 1_300..2_500),
        (since, 9_999, 10..2_500),
    ] {
        let found = binance.candles(SWAP, Interval::M1, since, limit).await;
        assert_eq!(starts(found.unwrap()), expected.collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn funding_history_is_read_in_pages() {
    let path = "/fapi/v1/fundingRate";
    let (server, binance) = serving(MarketType::Swap, path, "funding_perp").await;
    let found = binance.funding_history(SWAP, None, 3).await.unwrap();
    let last = &found[2];
    assert_eq!(
        (last.rate, last.funding_us),
        (d("0.0000956"), 1_798_099_200_001_000)
    );

    // 1500 rates, one every eight hours.
    let first = FIRST_MS - 1_500 * 8 * HOUR_MS;
    server.on_fn("GET", path, move |request| {
        let times = (0..1_500).map(|n| first + n * 8 * HOUR_MS);
        let row = |time: i64| {
            let number = (time - first) / (8 * HOUR_MS);
            json!({
                "symbol": "BTCUSDT", "fundingTime": time, "markPrice": "",
                "fundingRate": number.to_string(),
            })
        };
        let rows = page(request, times, 1_000).into_iter().map(row);
        Answer::json(rows.collect::<Vec<Value>>().into())
    });
    let numbers = |rates: Vec<FundingRate>| -> Vec<String> {
        rates.iter().map(|rate| rate.rate.to_string()).collect()
    };
    let since = Some((first + 10 * 8 * HOUR_MS) * 1_000);
    for (since, expected) in [(None, 400..1_500), (since, 10..1_110)] {
        let found = binance.funding_history(SWAP, since, 1_100).await.unwrap();
        let expected: Vec<String> = expected.map(|n| n.to_string()).collect();
        assert_eq!(numbers(found), expected);
    }
}

const INTERESTS: &str = "/futures/data/openInterestHist";

#[tokio::test]
async fn open_interest_of_the_past_has_values() {
    let name = "open_interest_history_perp";
    let (server, binance) = serving(MarketType::Swap, INTERESTS, name).await;
    let read = |interval| binance.open_interest_history(SWAP, interval, None, 3);
    let found = read(Interval::H1).await.unwrap();
    assert_eq!(found.len(), 3);
    assert_eq!(
        (found[0].quantity, found[0].value, found[0].ts_us),
        (
            d("115919.174"),
            Some(d("5531709350.9496")),
            Some(1_798_092_000_000_000)
        )
    );
    // Binance has it every five minutes to every day.
    let sent = server.requests().len();
    let error = read(Interval::M1).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(server.requests().len(), sent);
}

/// Open interest every hour for forty days, given out as Binance does it: the
/// newest 500 of a window, a start alone is not looked at, and a start from
/// before the last thirty days is refused.
#[tokio::test]
async fn open_interest_of_the_past_is_read_in_pages() {
    let (server, binance) = binance(MarketType::Swap).await;
    let now = timestamp_ms();
    server.on_fn("GET", INTERESTS, move |request| {
        assert_eq!(request.field("period").as_deref(), Some("1h"));
        let limit = number(request, "limit") as usize;
        assert!((1..=500).contains(&limit), "a page of {limit}");
        let time = |name: &str| request.field(name).map(|time| time.parse::<i64>().unwrap());
        let (start, end) = (time("startTime"), time("endTime"));
        if start.is_some_and(|start| start < now - 30 * 24 * HOUR_MS) {
            return refused(-1130, "parameter 'startTime' is invalid.");
        }
        let start = start.filter(|_| end.is_some()).unwrap_or(0);
        let mut rows: Vec<Value> = (0..960)
            .map(|n| (n, now - n * HOUR_MS))
            .filter(|(_, time)| (start..=end.unwrap_or(i64::MAX)).contains(time))
            .take(limit)
            .map(|(n, time)| {
                json!({
                    "symbol": "BTCUSDT", "sumOpenInterest": n.to_string(),
                    "sumOpenInterestValue": "1", "timestamp": time,
                })
            })
            .collect();
        rows.reverse();
        Answer::json(rows.into())
    });
    let hours = |found: Vec<OpenInterest>| -> Vec<String> {
        found.iter().map(|one| one.quantity.to_string()).collect()
    };
    let since = |hours: i64| Some((now - hours * HOUR_MS) * 1_000);
    for (since, limit, expected) in [
        (None, 600, 0..=599),
        (since(650), 9_999, 0..=650),
        (since(650), 100, 551..=650),
        // Older than what Binance keeps.
        (since(900), 10, 709..=718),
    ] {
        let found = binance.open_interest_history(SWAP, Interval::H1, since, limit);
        let expected: Vec<String> = expected.rev().map(|n: i32| n.to_string()).collect();
        assert_eq!(hours(found.await.unwrap()), expected);
    }
}

#[tokio::test]
async fn instruments_are_read() {
    let (server, swap) = binance(MarketType::Swap).await;
    let mut listing = recorded("instruments_perp");
    let broken = json!({
        "symbol": "NEWUSDT", "contractType": "PERPETUAL", "status": "TRADING", "filters": 7,
    });
    listing["symbols"].as_array_mut().unwrap().push(broken);
    server.on("GET", "/fapi/v1/exchangeInfo", Answer::json(listing));
    let book = swap.instruments().await.unwrap();
    let symbols: Vec<_> = book.all().iter().map(|one| one.symbol.as_str()).collect();
    // Without the one that has a date and the one in a new shape.
    let expected = [
        SWAP,
        "BTC/USDC:USDC",
        "XAU/USDT:USDT",
        "OMG/USDT:USDT",
        "币安人生/USDT:USDT",
    ];
    assert_eq!(symbols, expected);
    let settling = swap.instrument("OMGUSDT").await.unwrap();
    assert!(!settling.active, "it does not trade any more");
    let instrument = swap.instrument("BTCUSDT").await.unwrap();
    assert_eq!(instrument.symbol, SWAP);
    assert_eq!(
        (instrument.qty_step, instrument.min_notional),
        (d("0.001"), Some(d("50")))
    );
    assert_eq!(instrument.round_qty(d("0.01030928")), d("0.010"));
    assert_eq!(instrument.max_order_qty(true), Some(d("120")));
    assert_eq!(instrument.max_order_qty(false), Some(d("1000")));

    let (server, spot) = common::binance(MarketType::Spot).await;
    let instrument = spot.instrument("ZILUSDT").await.unwrap();
    assert_eq!(instrument.symbol, "ZIL/USDT");
    assert_eq!(instrument.qty_step, d("0.1"));
    let instrument = spot.instrument(SPOT).await.unwrap();
    // The step of market orders is zero, which means the usual one.
    assert_eq!(instrument.qty_step, d("0.00001"));
    assert_eq!(instrument.max_order_qty(true), Some(d("275.9338127")));
    let requests = server.requests_to("GET", "/api/v3/exchangeInfo");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].query,
        "showPermissionSets=false&symbolStatus=TRADING"
    );
}

#[tokio::test]
async fn a_name_outside_of_ascii_is_sent_encoded() {
    let (server, binance) = binance(MarketType::Swap).await;
    server.on(
        "GET",
        "/fapi/v1/openInterest",
        Answer::json(recorded("open_interest_perp")),
    );
    binance.open_interest("币安人生/USDT:USDT").await.unwrap();
    let requests = server.requests_to("GET", "/fapi/v1/openInterest");
    assert_eq!(
        requests[0].query,
        "symbol=%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT"
    );
}

#[tokio::test]
async fn refusals_are_typed_errors() {
    let cases = [
        (
            Answer::json(recorded("wrong_symbol")).with_status(400),
            ErrorKind::SymbolNotFound,
            Some("-1121"),
        ),
        (
            refused(-1003, "Too many requests.").with_status(429),
            ErrorKind::RateLimited,
            None,
        ),
        (
            refused(-2015, "Invalid API-key, IP, or permissions for action."),
            ErrorKind::Authentication,
            Some("-2015"),
        ),
        (
            Answer::text(451, "Service unavailable from a restricted location"),
            ErrorKind::PermissionDenied,
            None,
        ),
    ];
    for (answer, kind, code) in cases {
        let (server, binance) = binance(MarketType::Swap).await;
        binance.instruments().await.unwrap();
        server.on("GET", "/fapi/v1/ticker/24hr", answer.clone());
        server.on("GET", "/fapi/v3/account", answer);
        let errors = [
            binance.balances().await.unwrap_err(),
            binance.ticker(SWAP).await.unwrap_err(),
        ];
        for error in errors {
            assert_eq!(error.kind(), kind, "{error}");
            if code.is_some() {
                assert_eq!(error.code(), code, "{error}");
            }
        }
    }
}

#[tokio::test]
async fn spot_has_no_calls_of_contracts() {
    let (server, binance) = binance(MarketType::Spot).await;
    let id = OrderId::Exchange("1".into());
    let errors = [
        binance.funding_rate(SPOT).await.err(),
        binance.funding_history(SPOT, None, 1).await.err(),
        binance.open_interest(SPOT).await.err(),
        binance.positions(None).await.err(),
        binance.set_leverage(SPOT, 5).await.err(),
        binance.set_margin_mode(SPOT, MarginMode::Cross).await.err(),
        binance.position_mode(SPOT).await.err(),
        binance
            .edit_order(SPOT, &id, None, Some(d("1")))
            .await
            .err(),
    ];
    for error in errors {
        assert_eq!(error.unwrap().kind(), ErrorKind::Unsupported);
    }
    assert!(server.requests().is_empty());
}
