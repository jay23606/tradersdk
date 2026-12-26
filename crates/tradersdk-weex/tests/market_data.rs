//! Public data: what is asked for and how the recorded answers are read.

mod common;

use common::{answer, d, recorded, refused, weex, SPOT, SWAP};
use serde_json::{json, Value};
use std::time::{SystemTime, UNIX_EPOCH};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, Request};

const MINUTE_MS: i64 = 60_000;
const DAY_MS: i64 = 86_400_000;

fn now_ms() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since.as_millis() as i64
}

#[tokio::test]
async fn instruments_have_their_steps_and_state() {
    let (_server, swap) = weex(MarketType::Swap).await;
    let btc = swap.instrument(SWAP).await.unwrap();
    assert_eq!(btc.native, "BTCUSDT");
    assert_eq!(btc.qty_step, d("0.0001"));
    assert_eq!(btc.price_rule.tick_at(d("48000")), d("0.1"));
    assert_eq!(btc.contract_size, d("1"));
    assert_eq!(swap.instrument("BTCUSDT").await.unwrap().symbol, SWAP);
    // The quantity precision of a cheap coin is negative.
    let pepe = swap.instrument("1000PEPE/USDT:USDT").await.unwrap();
    assert_eq!(pepe.qty_step, d("100"));

    let (_server, spot) = weex(MarketType::Spot).await;
    let book = spot.instruments().await.unwrap();
    let active: Vec<(&str, bool)> = book
        .all()
        .iter()
        .map(|item| (item.native.as_str(), item.active))
        .collect();
    assert_eq!(active.len(), 2);
    assert!(active.contains(&("BTCUSDT", true)), "{active:?}");
    assert!(active.contains(&("MEMEFIUSDT", false)), "{active:?}");
    assert_eq!(spot.instrument(SPOT).await.unwrap().qty_step, d("0.000001"));
}

#[tokio::test]
async fn a_ticker_is_read() {
    let (_server, swap) = weex(MarketType::Swap).await;
    let ticker = swap.ticker("BTCUSDT").await.unwrap();
    assert_eq!(ticker.symbol, SWAP);
    assert_eq!(ticker.last, Some(d("48317.2")));
    assert_eq!(
        (ticker.bid, ticker.ask),
        (Some(d("48317.2")), Some(d("48317.3")))
    );
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("48317.2")), Some(d("48341.933055556")))
    );
    assert_eq!(
        (ticker.high_24h, ticker.low_24h, ticker.open_24h),
        (Some(d("49948.9")), Some(d("47598.3")), Some(d("47081.3")))
    );
    assert_eq!(ticker.volume_24h, Some(d("60002.3097")));
    assert_eq!(ticker.turnover_24h, Some(d("2911457458.69673")));
    // The end of the day is up to 15 minutes old, the prices are not.
    assert_eq!(ticker.ts_us, None);

    let (server, spot) = weex(MarketType::Spot).await;
    let mut day = recorded("ticker_spot");
    day["openTime"] = json!(1_798_143_300_000_i64 - DAY_MS);
    server.on("GET", "/api/v3/market/ticker/24hr", Answer::json(day));
    let ticker = spot.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.symbol, SPOT);
    assert_eq!(
        (ticker.last, ticker.bid, ticker.ask),
        (
            Some(d("48344.14")),
            Some(d("48344.12")),
            Some(d("48344.16"))
        )
    );
    assert_eq!(ticker.mark, None);
    assert_eq!(ticker.volume_24h, Some(d("14261.830151")));
    let candles = server.requests_to("GET", "/api/v3/market/klines");
    assert!(candles.is_empty(), "the day is right as it is");
}

/// The recorded day of BTC/USDT is 31 hours and 45 minutes long.
#[tokio::test]
async fn a_day_of_another_length_is_read_from_candles() {
    const END_MS: i64 = 1_798_143_300_000;
    const FIVE_MS: i64 = 5 * MINUTE_MS;
    let (server, spot) = weex(MarketType::Spot).await;
    let row = |n: i64| {
        let open = END_MS - n * FIVE_MS;
        let (start, high, low) = match n {
            // This one ended when the day began.
            289 => ("1", "99999", "1"),
            288 => ("47000", "48000", "46900"),
            100 => ("48100", "49961.09", "48000"),
            50 => ("48100", "48200", "46800.5"),
            _ => ("48100", "48200", "48000"),
        };
        json!([
            open,
            start,
            high,
            low,
            "48150",
            "2",
            open + FIVE_MS,
            "96000",
            7,
            "1",
            "48000"
        ])
    };
    let rows: Vec<Value> = (1..=289).map(row).collect();
    server.on("GET", "/api/v3/market/klines", Answer::json(json!(rows)));
    let ticker = spot.ticker(SPOT).await.unwrap();
    assert_eq!(
        (ticker.open_24h, ticker.high_24h, ticker.low_24h),
        (Some(d("47000")), Some(d("49961.09")), Some(d("46800.5")))
    );
    assert_eq!(
        (ticker.volume_24h, ticker.turnover_24h),
        (Some(d("576")), Some(d("27648000")))
    );
    assert_eq!(ticker.last, Some(d("48344.14")));
    let asked = &server.requests_to("GET", "/api/v3/market/klines")[0];
    assert_eq!(asked.field("interval").as_deref(), Some("5m"));
}

#[tokio::test]
async fn funding_open_interest_and_time_are_read() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on("GET", "/capi/v3/market/premiumIndex", answer("premium"));
    server.on("GET", "/capi/v3/market/openInterest", answer("interest"));
    let funding = swap.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.0001"));
    assert_eq!(funding.funding_us, 1_798_156_800_000_000);
    assert_eq!(funding.interval_us, Some(8 * 3_600_000_000));
    let interest = swap.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("156824.6772"));
    assert_eq!(swap.server_time_us().await.unwrap(), 1_798_144_146_172_000);
}

#[tokio::test]
async fn an_order_book_is_read() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on("GET", "/capi/v3/market/depth", answer("depth_swap"));
    let book = swap.order_book(SWAP, 2).await.unwrap();
    assert_eq!(
        (book.bids[0].price, book.bids[0].quantity),
        (d("48331.9"), d("2.4874"))
    );
    assert_eq!(book.asks[0].price, d("48332"));
    assert_eq!(book.sequence, Some(17_981_136_436));

    let (server, spot) = weex(MarketType::Spot).await;
    server.on("GET", "/api/v3/market/depth", answer("depth_spot"));
    let book = spot.order_book(SPOT, 2).await.unwrap();
    assert_eq!(book.asks[0].price, d("48361.37"));
    assert_eq!(book.sequence, Some(2_340_746_606));
}

#[tokio::test]
async fn trades_are_oldest_first_and_name_the_taker() {
    let (server, spot) = weex(MarketType::Spot).await;
    server.on("GET", "/api/v3/market/trades", answer("trades_spot"));
    let trades = spot.public_trades(SPOT, 2).await.unwrap();
    assert!(trades[0].ts_us < trades[1].ts_us);
    // A buyer who was the maker means that the taker sold.
    let sides: Vec<OrderSide> = trades.iter().map(|trade| trade.side).collect();
    assert_eq!(sides, [OrderSide::Buy, OrderSide::Sell]);
    assert_eq!(trades[1].quantity, d("0.000002"));
    assert_eq!(
        trades[1].id.as_deref(),
        Some("7607c348-7c7c-45fe-acdd-3e5d81ebed00")
    );
}

#[tokio::test]
async fn recorded_candles_are_oldest_first() {
    for (market, symbol, path, name) in [
        (
            MarketType::Swap,
            SWAP,
            "/capi/v3/market/klines",
            "klines_swap",
        ),
        (
            MarketType::Spot,
            SPOT,
            "/api/v3/market/klines",
            "klines_spot",
        ),
    ] {
        let (server, trader) = weex(market).await;
        server.on("GET", path, answer(name));
        let candles = trader.candles(symbol, Interval::M1, None, 2).await.unwrap();
        let times: Vec<i64> = candles.iter().map(|candle| candle.open_us).collect();
        assert_eq!(times, [1_798_144_080_000_000, 1_798_144_140_000_000]);
        assert!(candles[0].turnover.is_some());
    }
}

fn param(request: &Request, name: &str) -> Option<i64> {
    request.field(name).map(|value| value.parse().unwrap())
}

/// Minute candles of the last two days, given out as WEEX does it: the newest
/// of the window, newest first, at most 100, without the one still open.
fn minutes(request: &Request) -> Answer {
    let limit = param(request, "limit").unwrap() as usize;
    assert!(limit <= 100, "a page of {limit}");
    let (start, end) = (param(request, "startTime"), param(request, "endTime"));
    let (Some(start), Some(end)) = (start, end) else {
        return refused(-1128, "startTime and endTime come together");
    };
    assert!(end - start <= 90 * DAY_MS, "too long a window");
    let now = now_ms() / MINUTE_MS * MINUTE_MS;
    minute_rows(
        (1..2 * 1_440)
            .map(|back| now - back * MINUTE_MS)
            .filter(|time| (start..=end).contains(time))
            .take(limit),
    )
}

/// The latest minutes, the open one too.
fn latest_minutes(request: &Request) -> Answer {
    let now = now_ms() / MINUTE_MS * MINUTE_MS;
    minute_rows((0..param(request, "limit").unwrap()).map(|back| now - back * MINUTE_MS))
}

fn minute_rows(times: impl Iterator<Item = i64>) -> Answer {
    let rows: Vec<Value> = times
        .map(|time| {
            json!([
                time,
                "1",
                "2",
                "0.5",
                "1.5",
                "10",
                time + MINUTE_MS - 1,
                "15"
            ])
        })
        .collect();
    Answer::json(Value::Array(rows))
}

#[tokio::test]
async fn candles_are_read_in_pages() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on_fn("GET", "/capi/v3/market/historyKlines", minutes);
    let first = (now_ms() / MINUTE_MS - 500) * MINUTE_MS * 1_000;
    let candles = swap
        .candles(SWAP, Interval::M1, Some(first), 350)
        .await
        .unwrap();
    let times: Vec<i64> = candles.iter().map(|candle| candle.open_us).collect();
    let expected: Vec<i64> = (0..350).map(|n| first + n * MINUTE_MS * 1_000).collect();
    assert_eq!(times, expected);

    // Years before the listing: the first candle there is. Up to now: the
    // candle that is still open too.
    server.on_fn("GET", "/capi/v3/market/klines", latest_minutes);
    let years_ago = Some(first - 15 * 365 * DAY_MS * 1_000);
    let candles = swap.candles(SWAP, Interval::M1, years_ago, 5).await;
    let oldest = candles.unwrap()[0].open_us / 1_000;
    let listed = now_ms() - 2 * DAY_MS;
    assert!(
        (listed..listed + 5 * MINUTE_MS).contains(&oldest),
        "{oldest}"
    );
    let candles = swap.candles(SWAP, Interval::M1, Some(first), 1_000).await;
    let last = candles.unwrap().last().unwrap().open_us / 1_000;
    assert!(now_ms() - last < 2 * MINUTE_MS, "{last}");
}

/// WEEX holds the half day from 2025-03-04 12:00 twice, once as it stood halfway.
#[tokio::test]
async fn a_candle_the_history_holds_twice_comes_once() {
    let (server, swap) = weex(MarketType::Swap).await;
    let open = 1_741_089_600_000i64;
    let row = |open: i64, close: &str, volume: &str| {
        json!([
            open,
            "83937.9",
            "100000.3",
            "81427.1",
            close,
            volume,
            open + DAY_MS / 2,
            "1",
            7,
            "",
            ""
        ])
    };
    let rows = json!([
        row(open + DAY_MS / 2, "89778.0", "98802.8892"),
        row(open, "87246.5", "568548.2458"),
        row(open, "82772.4", "10449.3808"),
    ]);
    server.on("GET", "/capi/v3/market/historyKlines", Answer::json(rows));
    let candles = swap
        .candles(SWAP, Interval::H12, Some(open * 1_000), 2)
        .await;
    let found: Vec<_> = candles
        .unwrap()
        .iter()
        .map(|c| (c.open_us, c.volume))
        .collect();
    let expected = [
        (open * 1_000, d("568548.2458")),
        ((open + DAY_MS / 2) * 1_000, d("98802.8892")),
    ];
    assert_eq!(found, expected);
}

/// A funding rate every eight hours of the last 100 days, newest first.
fn rates(request: &Request) -> Answer {
    let (start, end) = (param(request, "startTime"), param(request, "endTime"));
    if let (Some(start), Some(end)) = (start, end) {
        if end - start > 7 * DAY_MS {
            return refused(-1170, "too long a range");
        }
    }
    let step = 8 * 60 * MINUTE_MS;
    let now = now_ms() / step * step;
    let rows: Vec<Value> = (0..300)
        .map(|back| (back, now - back * step))
        .filter(|(_, time)| {
            start.is_none_or(|start| *time >= start) && end.is_none_or(|end| *time <= end)
        })
        .take(param(request, "limit").unwrap() as usize)
        .map(|(back, time)| {
            json!({"symbol": "BTCUSDT", "fundingRate": back.to_string(), "fundingTime": time})
        })
        .collect();
    Answer::json(Value::Array(rows))
}

#[tokio::test]
async fn funding_history_is_read_over_several_weeks() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on_fn("GET", "/capi/v3/market/fundingRate", rates);
    let numbers = |rates: Vec<FundingRate>| -> Vec<String> {
        rates.iter().map(|rate| rate.rate.to_string()).collect()
    };
    let newest = swap.funding_history(SWAP, None, 3).await.unwrap();
    assert!(newest
        .iter()
        .all(|rate| rate.funding_us <= now_ms() * 1_000));
    assert_eq!(numbers(newest.clone()), ["2", "1", "0"]);
    // Sixty rates take three windows of a week.
    let step_us = 8 * 3_600_000_000_i64;
    let since = (now_ms() * 1_000 / step_us - 89) * step_us;
    let found = swap.funding_history(SWAP, Some(since), 60).await.unwrap();
    let expected: Vec<String> = (30..90).rev().map(|n: i64| n.to_string()).collect();
    assert_eq!(numbers(found), expected);
}

#[tokio::test]
async fn refusals_are_typed_errors() {
    let cases = [
        (
            refused(-1142, "Parameter 'symbol' is invalid."),
            ErrorKind::SymbolNotFound,
            Some("-1142"),
        ),
        (
            refused(-1059, "Too many requests"),
            ErrorKind::RateLimited,
            Some("-1059"),
        ),
        (
            refused(-1049, "Invalid API key"),
            ErrorKind::Authentication,
            Some("-1049"),
        ),
        (Answer::text(429, "slow down"), ErrorKind::RateLimited, None),
    ];
    for (answer, kind, code) in cases {
        let (server, swap) = weex(MarketType::Swap).await;
        swap.instruments().await.unwrap();
        server.on("GET", "/capi/v3/market/depth", answer);
        let error = swap.order_book(SWAP, 2).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
        if code.is_some() {
            assert_eq!(error.code(), code, "{error}");
        }
    }
}

#[tokio::test]
async fn spot_has_no_calls_of_contracts() {
    let (server, spot) = weex(MarketType::Spot).await;
    let errors = [
        spot.funding_rate(SPOT).await.err(),
        spot.open_interest(SPOT).await.err(),
        spot.positions(None).await.err(),
        spot.set_leverage(SPOT, 5).await.err(),
    ];
    for error in errors {
        assert_eq!(error.unwrap().kind(), ErrorKind::Unsupported);
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn an_unreadable_answer_is_an_error() {
    let (server, spot) = weex(MarketType::Spot).await;
    let broken = json!([{"id": "1", "price": "abc", "qty": "1", "time": 1, "isBuyerMaker": true}]);
    server.on("GET", "/api/v3/market/trades", Answer::json(broken));
    assert!(spot.public_trades(SPOT, 1).await.is_err());
}
