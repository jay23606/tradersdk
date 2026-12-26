//! Tickers, candles, funding and the errors of the exchange.

mod common;

use common::{config, d, mount, recorded, trader, SWAP};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_hyperliquid::HyperliquidTrader;
use tradersdk_testkit::{Answer, MockHttp};

fn number(value: &Value) -> Decimal {
    d(value.as_str().unwrap())
}

#[tokio::test]
async fn a_ticker_has_the_volume_the_turnover_and_the_best_prices() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let ctx = recorded("meta_ctxs")[1][0].clone();
    let book = recorded("l2_book");
    let ticker = hyperliquid.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.last, Some(number(&ctx["midPx"])));
    assert_eq!(ticker.mark, Some(number(&ctx["markPx"])));
    assert_eq!(ticker.volume_24h, Some(number(&ctx["dayBaseVlm"])));
    assert_eq!(ticker.turnover_24h, Some(number(&ctx["dayNtlVlm"])));
    assert_eq!(ticker.bid, Some(number(&book["levels"][0][0]["px"])));
    assert_eq!(ticker.ask, Some(number(&book["levels"][1][0]["px"])));
}

#[tokio::test]
async fn a_ticker_without_a_mid_price_takes_the_mark_price() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let ctx = recorded("meta_ctxs")[1][3].clone();
    assert!(ctx["midPx"].is_null(), "MATIC has none");
    let ticker = hyperliquid.ticker("MATIC/USDC:USDC").await.unwrap();
    assert_eq!(ticker.last, Some(number(&ctx["markPx"])));
}

#[tokio::test]
async fn funding_is_paged_forward_to_the_newest() {
    const HOUR: i64 = 3_600_000;
    let now = tradersdk_core::utils::timestamp_ms();
    let server = MockHttp::start().await;
    server.on_fn("POST", "/info", move |request| {
        let body = request.json();
        if body["type"] != "fundingHistory" {
            return common::info(request);
        }
        // As the exchange does: the first 500 hours from the start.
        let start = body["startTime"].as_i64().unwrap();
        let first = start.div_euclid(HOUR) + i64::from(start % HOUR != 0);
        let page: Vec<Value> = (first..=now / HOUR)
            .take(500)
            .map(|hour| {
                json!({ "coin": "BTC", "fundingRate": "0.0000125", "premium": "0.0", "time": hour * HOUR })
            })
            .collect();
        Answer::json(json!(page))
    });
    let hyperliquid = HyperliquidTrader::with_config(config(&server, MarketType::Swap)).unwrap();
    let newest = hyperliquid.funding_history(SWAP, None, 800).await.unwrap();
    assert_eq!(newest.len(), 800);
    assert!(newest.last().unwrap().funding_us / 1_000 >= (now / HOUR - 1) * HOUR);
    assert!(newest
        .windows(2)
        .all(|pair| pair[1].funding_us - pair[0].funding_us == HOUR * 1_000));

    let since = (now / HOUR - 1_200) * HOUR * 1_000;
    let first = hyperliquid
        .funding_history(SWAP, Some(since), 600)
        .await
        .unwrap();
    assert_eq!((first.len(), first[0].funding_us), (600, since));
}

#[tokio::test]
async fn candles_are_read_oldest_first() {
    const HOUR: i64 = 3_600_000;
    let (server, hyperliquid) = trader(MarketType::Swap).await;
    // Recorded on another day, and the exchange has only the last ones.
    let mut rows = recorded("candles");
    let list = rows.as_array_mut().unwrap();
    let first = (tradersdk_core::utils::timestamp_ms() / HOUR + 1 - list.len() as i64) * HOUR;
    for (row, open) in list.iter_mut().zip((first..).step_by(HOUR as usize)) {
        row["t"] = json!(open);
        row["T"] = json!(open + HOUR - 1);
    }
    common::mount_with(&server, vec![("candleSnapshot", Answer::json(rows))]);
    let candles = hyperliquid
        .candles(SWAP, Interval::H1, None, 3)
        .await
        .unwrap();
    assert_eq!(candles.len(), 3);
    assert_eq!(candles[0].open_us, (first + 2 * HOUR) * 1_000);
    let candles = hyperliquid
        .candles(SWAP, Interval::H1, Some(first * 1_000), 3)
        .await
        .unwrap();
    assert_eq!(candles.len(), 3);
    assert!(candles
        .windows(2)
        .all(|pair| pair[0].open_us < pair[1].open_us));
}

#[tokio::test]
async fn refusals_of_the_exchange_are_typed_and_keep_their_text() {
    let cases = [
        (Answer::text(429, "null"), ErrorKind::RateLimited),
        (
            Answer::json(json!({ "status": "err", "response": "Too many requests" })),
            ErrorKind::RateLimited,
        ),
        (Answer::text(500, "null"), ErrorKind::Unavailable),
        // Fields that must be there.
        (
            Answer::json(json!([{ "universe": [{}] }, []])),
            ErrorKind::InvalidResponse,
        ),
    ];
    for (answer, kind) in cases {
        let server = MockHttp::start().await;
        mount(&server);
        server.on("POST", "/info", answer);
        let hyperliquid =
            HyperliquidTrader::with_config(config(&server, MarketType::Swap)).unwrap();
        let error = hyperliquid.ticker(SWAP).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
    }
}

#[tokio::test]
async fn open_interest_is_read_now_and_not_in_the_past() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let ctx = recorded("meta_ctxs")[1][0].clone();
    let open = hyperliquid.open_interest(SWAP).await.unwrap();
    // The exchange adds the longs and the shorts.
    assert_eq!(open.quantity, number(&ctx["openInterest"]) / d("2"));
    let error = hyperliquid
        .open_interest_history(SWAP, Interval::H1, None, 10)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}
