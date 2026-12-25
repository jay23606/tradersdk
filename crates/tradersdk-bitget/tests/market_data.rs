//! Public reads over REST, on answers recorded from Bitget.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, Request};

fn serve(server: &tradersdk_testkit::MockHttp, path: &str, file: &str) {
    server.on("GET", path, Answer::json(recorded(file)));
}

#[tokio::test]
async fn tickers_say_the_price_a_day_ago() {
    let (_server, swap) = bitget(MarketType::Swap).await;
    let ticker = swap.ticker(SWAP).await.unwrap();
    assert_eq!(
        (ticker.last, ticker.bid, ticker.ask),
        (Some(d("48207.6")), Some(d("48207.4")), Some(d("48207.5")))
    );
    // Not the fraction of the change, `change24h`.
    assert_eq!(ticker.open_24h, Some(d("47020.5")));
    assert_eq!(ticker.mark, Some(d("48209.3")));
    assert_eq!(ticker.volume_24h, Some(d("48336.6717")));
    assert_eq!(ticker.ts_us, Some(1_798_106_420_677_000));

    let (_server, spot) = bitget(MarketType::Spot).await;
    let ticker = spot.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.open_24h, Some(d("47032.72")));
    assert_eq!(ticker.turnover_24h, Some(d("281980342.191841")));
}

#[tokio::test]
async fn books_are_read_from_numbers_and_from_texts() {
    let (server, swap) = bitget(MarketType::Swap).await;
    serve(&server, "/api/v2/mix/market/merge-depth", "depth_swap");
    let book = swap.order_book(SWAP, 3).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (3, 3));
    assert_eq!(
        (book.bids[0].price, book.bids[0].quantity),
        (d("48197.7"), d("2.6082"))
    );
    assert_eq!(book.asks[0].price, d("48197.8"));
    let request = &server.requests_to("GET", "/api/v2/mix/market/merge-depth")[0];
    assert_eq!(request.field("limit").as_deref(), Some("5"));

    let (server, spot) = bitget(MarketType::Spot).await;
    serve(&server, "/api/v2/spot/market/orderbook", "depth_spot");
    let book = spot.order_book(SPOT, 5).await.unwrap();
    assert_eq!(
        (book.bids[0].price, book.bids[0].quantity),
        (d("48226.69"), d("0.893090"))
    );
    assert_eq!(book.asks[0].price, d("48226.70"));
}

#[tokio::test]
async fn trades_come_oldest_first_in_base_coin() {
    let (server, swap) = bitget(MarketType::Swap).await;
    serve(&server, "/api/v2/mix/market/fills", "trades_swap");
    let trades = swap.public_trades(SWAP, 500).await.unwrap();
    assert!(trades.windows(2).all(|two| two[0].ts_us <= two[1].ts_us));
    let last = trades.last().unwrap();
    assert_eq!(
        (last.price, last.quantity, last.side),
        (d("48199.3"), d("0.0002"), OrderSide::Buy)
    );
    let request = &server.requests_to("GET", "/api/v2/mix/market/fills")[0];
    assert_eq!(request.field("limit").as_deref(), Some("100"));
}

#[tokio::test]
async fn funding_and_open_interest_are_in_base_units() {
    let (server, swap) = bitget(MarketType::Swap).await;
    serve(
        &server,
        "/api/v2/mix/market/current-fund-rate",
        "funding_rate",
    );
    serve(&server, "/api/v2/mix/market/open-interest", "open_interest");
    let rate = swap.funding_rate(SWAP).await.unwrap();
    assert_eq!(rate.rate, d("0.000046"));
    assert_eq!(rate.funding_us, 1_798_128_000_000_000);
    assert_eq!(rate.interval_us, Some(8 * 3_600 * 1_000_000));
    let interest = swap.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("37628.135800000487"));
}

/// 250 funding times, eight hours apart, the newest first, a hundred a page.
fn funding(request: &Request) -> Value {
    let number = |name: &str| request.field(name).unwrap().parse::<usize>().unwrap();
    let (size, page) = (number("pageSize"), number("pageNo"));
    assert!(size <= 100);
    (0..250)
        .skip((page - 1) * size)
        .take(size)
        .map(|index: u64| {
            let time = 1_798_099_200_000 - index * 28_800_000;
            json!({"symbol": "BTCUSDT", "fundingRate": "0.0001", "fundingTime": time.to_string()})
        })
        .collect()
}

#[tokio::test]
async fn funding_history_is_read_over_several_pages() {
    let (server, swap) = bitget(MarketType::Swap).await;
    let path = "/api/v2/mix/market/history-fund-rate";
    server.on_fn("GET", path, |request| ok(funding(request)));
    let rates = swap.funding_history(SWAP, None, 150).await.unwrap();
    assert_eq!(rates.len(), 150);
    assert_eq!(rates.last().unwrap().funding_us, 1_798_099_200_000_000);
    assert!(rates
        .windows(2)
        .all(|two| two[0].funding_us < two[1].funding_us));

    let all = swap.funding_history(SWAP, Some(0), 1_000).await.unwrap();
    assert_eq!(all.len(), 250);
    let since = 1_798_099_200_000_000 - 9 * 28_800_000_000;
    let rates = swap.funding_history(SWAP, Some(since), 4).await.unwrap();
    assert_eq!(rates.len(), 4);
    assert_eq!(rates[0].funding_us, since);
}

const HOUR_MS: i64 = 3_600_000;

/// Hours of candles as Bitget serves them: the newest list has the last 300,
/// the history list at most 200 which closed by `endTime`.
fn candles(request: &Request, now: i64, history: bool) -> Value {
    let number = |name: &str| request.field(name).and_then(|v| v.parse::<i64>().ok());
    let limit = number("limit").expect("a limit");
    assert!(limit <= if history { 200 } else { 1_000 });
    let open = now - now % HOUR_MS;
    let end = number("endTime").unwrap_or(i64::MAX);
    let start = number("startTime").unwrap_or(0);
    if history {
        assert!(number("endTime").is_some(), "history candles need an end");
    }
    let mut found: Vec<i64> = (0..1_000)
        .map(|index| open - index * HOUR_MS)
        .filter(|time| *time >= start)
        .filter(|time| match history {
            true => time + HOUR_MS <= end.min(open),
            false => *time <= end && *time > open - 300 * HOUR_MS,
        })
        .take(limit as usize)
        .collect();
    found.reverse();
    found
        .into_iter()
        .map(|time| {
            let time = time.to_string();
            json!([time, "100", "110", "90", "105", "2", "210"])
        })
        .collect()
}

#[tokio::test]
async fn candles_are_read_over_several_pages_without_holes() {
    let (server, swap) = bitget(MarketType::Swap).await;
    let now = tradersdk_core::utils::timestamp_ms();
    for (path, history) in [("candles", false), ("history-candles", true)] {
        let path = format!("/api/v2/mix/market/{path}");
        server.on_fn("GET", &path, move |request| {
            ok(candles(request, now, history))
        });
    }
    let found = swap.candles(SWAP, Interval::H1, None, 700).await.unwrap();
    assert_eq!(found.len(), 700);
    assert_eq!(found.last().unwrap().open_us, (now - now % HOUR_MS) * 1_000);
    assert!(found
        .windows(2)
        .all(|two| two[1].open_us - two[0].open_us == HOUR_MS * 1_000));
    assert_eq!(
        (found[0].volume, found[0].turnover),
        (d("2"), Some(d("210")))
    );

    let since = (now - now % HOUR_MS - 450 * HOUR_MS) * 1_000;
    let found = swap
        .candles(SWAP, Interval::H1, Some(since), 500)
        .await
        .unwrap();
    assert_eq!(found[0].open_us, since);
    assert_eq!(found.len(), 451);
    assert!(found
        .windows(2)
        .all(|two| two[1].open_us - two[0].open_us == HOUR_MS * 1_000));
}

#[tokio::test]
async fn the_time_of_the_server_is_read_or_is_an_error() {
    let (server, swap) = bitget(MarketType::Swap).await;
    assert_eq!(swap.server_time_us().await.unwrap(), 1_798_106_413_428_000);
    server.on("GET", "/api/v2/public/time", ok(json!({})));
    let error = swap.server_time_us().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}

#[tokio::test]
async fn contracts_are_named_with_the_coin_they_settle_in() {
    let (_server, swap) = bitget(MarketType::Swap).await;
    let instruments = swap.instruments().await.unwrap();
    for (symbol, native) in [(SWAP, "BTCUSDT"), ("BTC/USDC:USDC", "BTCPERP")] {
        assert_eq!(
            instruments.find("bitget", symbol).unwrap().native,
            native,
            "{symbol}"
        );
    }
    let (_server, spot) = bitget(MarketType::Spot).await;
    let instruments = spot.instruments().await.unwrap();
    assert_eq!(instruments.find("bitget", SPOT).unwrap().native, "BTCUSDT");
}

#[tokio::test]
async fn refusals_of_public_reads_keep_their_kind() {
    let (server, swap) = bitget(MarketType::Swap).await;
    let path = "/api/v2/mix/market/ticker";
    for (answer, kind) in [
        (refused("429", "Too Many Requests"), ErrorKind::RateLimited),
        (
            Answer::text(502, "<html>Bad Gateway</html>"),
            ErrorKind::Unavailable,
        ),
    ] {
        server.on("GET", path, answer);
        let error = swap.ticker(SWAP).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
    }
    let error = swap.ticker("NOPE/USDT:USDT").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
}

#[tokio::test]
async fn spot_has_no_contract_calls() {
    let (server, spot) = bitget(MarketType::Spot).await;
    for error in [
        spot.funding_rate(SPOT).await.map(drop),
        spot.open_interest(SPOT).await.map(drop),
        spot.positions(None).await.map(drop),
        spot.set_leverage(SPOT, 3).await,
    ] {
        assert_eq!(error.unwrap_err().kind(), ErrorKind::Unsupported);
    }
    assert!(server.requests().is_empty());

    let (_server, swap) = bitget(MarketType::Swap).await;
    let error = swap
        .open_interest_history(SWAP, Interval::H1, None, 10)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    let capabilities = swap.capabilities();
    assert!(!capabilities.has(Capability::OpenInterestHistory));
}
