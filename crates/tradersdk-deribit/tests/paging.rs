//! Lists that take more than one request.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_testkit::{MockHttp, Request, Signature};

const HOUR_MS: i64 = 3_600_000;

fn number(request: &Request, name: &str) -> i64 {
    text(request, name).parse().unwrap()
}

/// Every step of the asked period.
fn steps(request: &Request, step: i64) -> Vec<i64> {
    let start = number(request, "start_timestamp");
    let first = (start + step - 1) / step * step;
    let end = number(request, "end_timestamp");
    (0..)
        .map(|n| first + n * step)
        .take_while(|time| *time <= end)
        .collect()
}

#[tokio::test]
async fn candles_are_read_in_parts_from_either_end() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let path = "/api/v2/public/get_tradingview_chart_data";
    server.on_fn("GET", path, |request| {
        let ticks = steps(request, 60_000);
        assert!(ticks.len() <= 5_000);
        let flat = vec![1.0; ticks.len()];
        ok(
            json!({"status": "ok", "ticks": ticks, "open": flat, "high": flat,
            "low": flat, "close": flat, "volume": flat, "cost": flat}),
        )
    });
    let since = (timestamp_ms() - 20_000 * 60_000) / 60_000 * 60_000;
    for since_us in [None, Some(since * 1_000)] {
        let candles = deribit
            .candles(INVERSE, Interval::M1, since_us, 12_000)
            .await
            .unwrap();
        assert_eq!(candles.len(), 12_000);
        let spaced = candles
            .windows(2)
            .all(|pair| pair[1].open_us - pair[0].open_us == 60_000_000);
        assert!(spaced);
        if let Some(since_us) = since_us {
            assert_eq!(candles[0].open_us, since_us);
        }
    }
    assert_eq!(server.requests_to("GET", path).len(), 6);
}

/// Days open at 08:00 UTC, and a request that starts inside a candle gets it.
#[tokio::test]
async fn candles_begin_at_the_moment_asked_and_at_the_listing() {
    const DAY_MS: i64 = 24 * HOUR_MS;
    let (server, deribit) = deribit(MarketType::Swap).await;
    let path = "/api/v2/public/get_tradingview_chart_data";
    let today = timestamp_ms() / DAY_MS * DAY_MS;
    let listed = today - 100 * DAY_MS + 8 * HOUR_MS;
    server.on_fn("GET", path, move |request| {
        let (step, shift) = match text(request, "resolution").as_str() {
            "1D" => (DAY_MS, 8 * HOUR_MS),
            "60" => (HOUR_MS, 0),
            other => panic!("resolution {other}"),
        };
        let start = number(request, "start_timestamp");
        let end = number(request, "end_timestamp");
        let first = (start - shift).div_euclid(step) * step + shift;
        let ticks: Vec<i64> = (0..5_000)
            .map(|n| first.max(listed) + n * step)
            .filter(|time| *time <= end)
            .collect();
        let flat = vec![1.0; ticks.len()];
        ok(
            json!({"status": "ok", "ticks": ticks, "open": flat, "high": flat,
            "low": flat, "close": flat, "volume": flat, "cost": flat}),
        )
    });
    let opens = |interval, since: Option<i64>, limit| {
        let deribit = &deribit;
        async move {
            let since = since.map(|time| time * 1_000);
            let candles = deribit.candles(INVERSE, interval, since, limit).await;
            let opens = candles.unwrap().into_iter().map(|c| c.open_us / 1_000);
            opens.collect::<Vec<_>>()
        }
    };
    let midnight = today - 10 * DAY_MS;
    let from = |first: i64, step: i64| [first, first + step, first + 2 * step];
    let days = opens(Interval::D1, Some(midnight), 3).await;
    assert_eq!(days, from(midnight + 8 * HOUR_MS, DAY_MS));
    let newest = opens(Interval::D1, None, 3).await;
    assert_eq!(newest.len(), 3);
    assert!(newest[2] <= timestamp_ms() && newest[2] > timestamp_ms() - DAY_MS);

    let before = server.requests_to("GET", path).len();
    let hours = opens(Interval::H1, Some(0), 3).await;
    assert_eq!(hours, from(listed, HOUR_MS));
    assert_eq!(server.requests_to("GET", path).len() - before, 3);
}

#[tokio::test]
async fn funding_history_is_read_in_parts() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let path = "/api/v2/public/get_funding_rate_history";
    server.on_fn("GET", path, |request| {
        let times = steps(request, HOUR_MS);
        // The newest of a longer period are kept.
        let kept = times.iter().skip(times.len().saturating_sub(744));
        let rows: Vec<Value> = kept
            .map(|time| json!({"timestamp": time, "interest_1h": 0.000001}))
            .collect();
        ok(rows.into())
    });
    let since = (timestamp_ms() - 2_000 * HOUR_MS) / HOUR_MS * HOUR_MS;
    for since_us in [None, Some(since * 1_000)] {
        let rates = deribit
            .funding_history(INVERSE, since_us, 1_600)
            .await
            .unwrap();
        assert_eq!(rates.len(), 1_600);
        let spaced = rates
            .windows(2)
            .all(|pair| pair[1].funding_us - pair[0].funding_us == HOUR_MS * 1_000);
        assert!(spaced);
        if let Some(since_us) = since_us {
            assert_eq!(rates[0].funding_us, since_us);
        }
    }
}

/// 2,500 fills, three in every millisecond, in the recent list only.
fn fills(server: &MockHttp) {
    let path = "/api/v2/private/get_user_trades_by_instrument";
    server.on_fn("GET", path, |request| {
        assert_eq!(
            signature(request, &tradersdk_testkit::credentials()),
            Signature::Valid
        );
        let (start, end) = (
            number(request, "start_timestamp"),
            number(request, "end_timestamp"),
        );
        let mut rows: Vec<i64> = (0..2_500)
            .filter(|n| {
                text(request, "historical") == "false" && (start..=end).contains(&(1_000 + n / 3))
            })
            .collect();
        if text(request, "sorting") == "desc" {
            rows.reverse();
        }
        let count = number(request, "count") as usize;
        let has_more = rows.len() > count;
        let trades: Vec<Value> = rows
            .into_iter()
            .take(count)
            .map(|n| fill(&format!("t{n:05}"), 1_000 + n / 3))
            .collect();
        ok(json!({"trades": trades, "has_more": has_more}))
    });
}

#[tokio::test]
async fn fills_of_one_moment_are_not_lost_between_pages() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    fills(&server);
    for (since_us, first, last) in [(None, "t00300", "t02499"), (Some(0), "t00000", "t02199")] {
        let found = deribit.fills(Some(INVERSE), since_us, 2_200).await.unwrap();
        assert_eq!(found.len(), 2_200);
        assert_eq!(found[0].fill_id, first);
        assert_eq!(found[2_199].fill_id, last);
    }
}

#[tokio::test]
async fn order_history_is_read_past_its_first_page() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let path = "/api/v2/private/get_order_history_by_instrument";
    server.on_fn("GET", path, |request| {
        let all = match text(request, "historical").as_str() {
            "true" => 1_500,
            _ => 0,
        };
        let offset = number(request, "offset");
        let count = number(request, "count");
        // The newest first.
        let rows: Vec<Value> = (offset..all.min(offset + count))
            .map(|n| {
                let mut row = order(&format!("{n:05}"), "BTC-PERPETUAL", "filled");
                row["creation_timestamp"] = (1_000_000 - n).into();
                row
            })
            .collect();
        ok(rows.into())
    });
    let found = deribit
        .order_history(Some(INVERSE), None, 1_200)
        .await
        .unwrap();
    assert_eq!(found.len(), 1_200);
    assert_eq!(
        (found[0].order_id.as_str(), found[1_199].order_id.as_str()),
        ("01199", "00000")
    );
}
