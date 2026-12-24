//! Lists longer than a page.

mod common;

use common::*;
use serde_json::{json, Value};
use std::time::{SystemTime, UNIX_EPOCH};
use tradersdk_core::exchange::{Exchange, MarketType};
use tradersdk_testkit::{MockHttp, Request};

const DAY_MS: i64 = 86_400_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Serve a list as OKX does: newest first, a page of `limit`, `after` for
/// older than a key, `before` for newer, `begin` and `end` for a stretch of
/// time. `rows` are oldest first: a key, a time and the row itself.
fn list(server: &MockHttp, path: &str, key: &'static str, rows: Vec<(i64, i64, Value)>) {
    server.on_fn("GET", path, move |request: &Request| {
        let number = |name: &str| {
            request
                .field(name)
                .and_then(|text| text.parse::<i64>().ok())
        };
        let limit = number("limit").unwrap_or(100) as usize;
        let page: Vec<Value> = rows
            .iter()
            .rev()
            .filter(|(id, time, _)| {
                let id = match key {
                    "time" => time,
                    _ => id,
                };
                number("after").is_none_or(|after| *id < after)
                    && number("before").is_none_or(|before| *id > before)
                    && number("begin").is_none_or(|begin| *time >= begin)
                    && number("end").is_none_or(|end| *time <= end)
            })
            .take(limit)
            .map(|(_, _, row)| row.clone())
            .collect();
        ok(Value::Array(page))
    });
}

/// Fills, many of them of one millisecond so that pages end inside it.
fn fills(start_ms: i64) -> Vec<(i64, i64, Value)> {
    (0..250)
        .map(|n| {
            let time = match n {
                0..=29 => start_ms + n,
                30..=179 => start_ms + 30,
                _ => start_ms + n,
            };
            (1_000 + n, time, fill(&(1_000 + n).to_string(), time))
        })
        .collect()
}

#[tokio::test]
async fn fills_of_one_moment_are_not_lost_between_pages() {
    for (path, age_ms) in [
        ("/api/v5/trade/fills", DAY_MS),
        ("/api/v5/trade/fills-history", 30 * DAY_MS),
    ] {
        let (server, okx) = okx(MarketType::Swap).await;
        let start = now_ms() - age_ms;
        for path in ["/api/v5/trade/fills", "/api/v5/trade/fills-history"] {
            list(&server, path, "id", fills(start));
        }
        let found = okx.fills(None, Some(start * 1_000), 1_000).await.unwrap();
        let ids: Vec<String> = found.iter().map(|fill| fill.fill_id.clone()).collect();
        let all: Vec<String> = (1_000..1_250).map(|id| format!("t{id}")).collect();
        assert_eq!(ids, all);
        assert!(!server.requests_to("GET", path).is_empty(), "{path}");
        let first = okx.fills(None, Some(start * 1_000), 10).await.unwrap();
        assert_eq!(first.len(), 10);
        assert_eq!(first[0].fill_id, "t1000");
    }
}

#[tokio::test]
async fn the_last_fills_take_more_than_a_page() {
    let (server, okx) = okx(MarketType::Swap).await;
    list(
        &server,
        "/api/v5/trade/fills",
        "id",
        fills(now_ms() - DAY_MS),
    );
    let found = okx.fills(None, None, 180).await.unwrap();
    assert_eq!(found.len(), 180);
    assert_eq!(found[0].fill_id, "t1070");
    assert_eq!(found[179].fill_id, "t1249");
    let asked = server.requests_to("GET", "/api/v5/trade/fills");
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[1].field("after").as_deref(), Some("1150"));
}

#[tokio::test]
async fn the_last_orders_take_more_than_a_page() {
    let (server, okx) = okx(MarketType::Swap).await;
    let rows = (0..150)
        .map(|n| {
            let id = 5_000 + n;
            let mut row = order(&id.to_string(), "filled");
            row["cTime"] = json!((1_798_000_000_000_i64 + n).to_string());
            (id, 0, row)
        })
        .collect();
    list(&server, "/api/v5/trade/orders-history", "id", rows);
    let algos = "/api/v5/trade/orders-algo-history";
    server.on("GET", algos, ok(json!([])));
    let found = okx.order_history(None, None, 120).await.unwrap();
    assert_eq!(found.len(), 120);
    assert_eq!(found[0].order_id, "5030");
    assert_eq!(found[119].order_id, "5149");
}

fn candles(start_ms: i64, count: i64) -> Vec<(i64, i64, Value)> {
    (0..count)
        .map(|n| {
            let time = start_ms + n * 60_000;
            let row = json!([
                time.to_string(),
                "1",
                "2",
                "0.5",
                "1.5",
                "10",
                "0.1",
                "15",
                "1"
            ]);
            (n, time, row)
        })
        .collect()
}

#[tokio::test]
async fn candles_are_joined_from_pages_and_windows() {
    let (server, okx) = okx(MarketType::Swap).await;
    let start = (now_ms() / 60_000 - 3_000) * 60_000;
    for path in ["/api/v5/market/candles", "/api/v5/market/history-candles"] {
        list(&server, path, "time", candles(start, 3_000));
    }
    let interval = "1m".parse().unwrap();
    for since in [None, Some(start * 1_000)] {
        let found = okx.candles(SWAP, interval, since, 700).await.unwrap();
        assert_eq!(found.len(), 700);
        let first = match since {
            Some(_) => start,
            None => start + 2_300 * 60_000,
        };
        for (n, candle) in found.iter().enumerate() {
            assert_eq!(candle.open_us, (first + n as i64 * 60_000) * 1_000);
        }
    }
}

#[tokio::test]
async fn funding_and_open_interest_take_more_than_a_page() {
    let (server, okx) = okx(MarketType::Swap).await;
    let hour = 3_600_000;
    let start = (now_ms() / hour - 600) * hour;
    let funding = (0..600)
        .map(|n| {
            let time = start + n * hour;
            let row = json!({
                "instId": "BTC-USDT-SWAP", "fundingRate": "0.0001",
                "realizedRate": "0.0001", "fundingTime": time.to_string(),
            });
            (n, time, row)
        })
        .collect();
    list(
        &server,
        "/api/v5/public/funding-rate-history",
        "time",
        funding,
    );
    let interest = (0..250)
        .map(|n| {
            let time = start + n * hour;
            let row = json!([time.to_string(), "100", "1", "47000"]);
            (n, time, row)
        })
        .collect();
    let path = "/api/v5/rubik/stat/contracts/open-interest-history";
    list(&server, path, "time", interest);
    for since in [None, Some(start * 1_000)] {
        let found = okx.funding_history(SWAP, since, 450).await.unwrap();
        assert_eq!(found.len(), 450);
        assert!(found
            .windows(2)
            .all(|w| w[1].funding_us - w[0].funding_us == hour * 1_000));
        let interval = "1h".parse().unwrap();
        let found = okx.open_interest_history(SWAP, interval, since, 220).await;
        let found = found.unwrap();
        assert_eq!(found.len(), 220);
        assert!(found.windows(2).all(|w| w[1].ts_us > w[0].ts_us));
    }
}
