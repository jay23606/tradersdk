//! Balances, positions, the history and the private stream.

mod common;

use common::{d, deal, order, whitebit, DEALS, HISTORY, SPOT, SWAP, TOKEN};
use serde_json::{json, Value};
use std::time::Duration;
use tradersdk_core::exchange::*;
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs};
use tradersdk_whitebit::WhitebitTrader;

const DAY: i64 = 86_400;

fn now() -> i64 {
    tradersdk_core::utils::timestamp_us() / 1_000_000
}

#[tokio::test]
async fn spot_balances_count_what_is_frozen() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let rows = json!({"USDT": {"available": "10.5", "freeze": "2"}});
    server.on("POST", "/api/v4/trade-account/balance", Answer::json(rows));
    let usdt = &whitebit.balances().await.unwrap().assets[0];
    assert_eq!((usdt.total, usdt.available), (d("12.5"), d("10.5")));
}

#[tokio::test]
async fn borrowed_money_is_not_counted_as_available() {
    let (server, whitebit) = whitebit(MarketType::Swap).await;
    let rows = json!([{
        "asset": "USDT", "balance": "100", "borrow": "0",
        "availableWithoutBorrow": "60", "availableWithBorrow": "600",
    }]);
    server.on(
        "POST",
        "/api/v4/collateral-account/balance-summary",
        Answer::json(rows),
    );
    let summary = json!({"equity": "110", "freeMargin": "55", "leverage": 5});
    server.on(
        "POST",
        "/api/v4/collateral-account/summary",
        Answer::json(summary),
    );
    let balances = whitebit.balances().await.unwrap();
    assert_eq!(balances.assets[0].available, d("60"));
    assert_eq!(balances.equity, Some(d("110")));
    assert_eq!(balances.available, Some(d("55")));
}

#[tokio::test]
async fn positions_have_a_side_and_the_leverage_of_the_account() {
    let (server, whitebit) = whitebit(MarketType::Swap).await;
    let row = |amount: &str, side: &str| {
        json!({
            "market": "BTC_PERP", "amount": amount, "basePrice": "48000",
            "liquidationPrice": "0", "unrealizedPnl": "-1.5", "margin": "10",
            "positionSide": side,
        })
    };
    let rows = json!([row("-0.01", "BOTH"), row("0.02", "SHORT"), row("0", "BOTH")]);
    server.on(
        "POST",
        "/api/v4/collateral-account/positions/open",
        Answer::json(rows),
    );
    let found = whitebit.positions(Some(SWAP)).await.unwrap();
    assert_eq!(found.len(), 2);
    assert_eq!(
        (found[0].side, found[0].hedged),
        (PositionSide::Short, false)
    );
    assert_eq!(found[0].quantity, d("0.01"));
    assert_eq!(
        (found[1].side, found[1].hedged),
        (PositionSide::Short, true)
    );
    assert_eq!(found[0].leverage, Some(d("10")));
    assert_eq!(found[0].liquidation_price, None);
    assert_eq!(found[0].unrealized_pnl, Some(d("-1.5")));
}

/// Fills made at `times`, given out by period and offset, newest first.
fn deals(server: &MockHttp, market: fn(i64) -> &'static str, times: Vec<i64>) {
    server.on_fn("POST", DEALS, move |request| {
        let body = request.json();
        let number = |name: &str| body[name].as_i64().unwrap();
        let (start, end) = (number("startDate"), number("endDate"));
        assert!(end - start <= 31 * DAY, "too long a period: {body}");
        let mut chosen: Vec<(usize, i64)> = times
            .iter()
            .copied()
            .enumerate()
            .filter(|(_, time)| (start..=end).contains(time))
            .collect();
        chosen.sort_by_key(|(_, time)| -time);
        let mut markets = serde_json::Map::new();
        for (id, time) in chosen
            .into_iter()
            .skip(number("offset") as usize)
            .take(number("limit") as usize)
        {
            let rows = markets.entry(market(time)).or_insert(json!([]));
            rows.as_array_mut().unwrap().push(deal(id as u64 + 1, time));
        }
        Answer::json(Value::Object(markets))
    });
}

#[tokio::test]
async fn fills_are_read_over_several_pages_and_periods() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    // 700 in one period, more than a page, and 10 two periods later.
    let start = now() - 90 * DAY;
    let mut times: Vec<i64> = (0..700).map(|n| start + 100 + n).collect();
    times.extend((0..10).map(|n| start + 70 * DAY + n));
    deals(&server, |_| "BTC_USDT", times);
    let since = Some(start * 1_000_000);
    let all = whitebit.fills(Some(SPOT), since, 1_000).await.unwrap();
    assert_eq!(all.len(), 710);
    assert!(all.windows(2).all(|pair| pair[0].ts_us <= pair[1].ts_us));
    let first = whitebit.fills(Some(SPOT), since, 5).await.unwrap();
    assert_eq!(first.len(), 5);
    assert_eq!(first[0].ts_us, (start + 100) * 1_000_000);
    let fill = &first[0];
    assert_eq!((fill.price, fill.quantity), (d("49000.5"), d("0.001")));
    assert_eq!(fill.is_maker, Some(true));
    assert_eq!(fill.fee.as_ref().map(|fee| fee.amount), Some(d("0.049")));
}

#[tokio::test]
async fn a_page_of_the_other_market_type_does_not_end_the_list() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let start = now() - 10 * DAY;
    // The newer 600 are contracts, the older 3 are spot.
    let mut times: Vec<i64> = (0..3).map(|n| start + 100 + n).collect();
    times.extend((0..600).map(|n| start + 1_000 + n));
    let market = |time: i64| {
        if time - (now() - 10 * DAY) < 500 {
            "BTC_USDT"
        } else {
            "BTC_PERP"
        }
    };
    deals(&server, market, times);
    let found = whitebit
        .fills(None, Some(start * 1_000_000), 100)
        .await
        .unwrap();
    assert_eq!(found.len(), 3);
}

#[tokio::test]
async fn finished_orders_come_with_their_end() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let mut row = order(5, "BTC_USDT", "FILLED");
    row["ftime"] = json!(1_798_165_100.0);
    row["dealStock"] = json!("0.05");
    row["dealMoney"] = json!("2350");
    server.on("POST", HISTORY, Answer::json(json!({"BTC_USDT": [row]})));
    let found = whitebit.order_history(Some(SPOT), None, 10).await.unwrap();
    assert_eq!(found[0].status, OrderStatus::Filled);
    assert_eq!(found[0].updated_us, Some(1_798_165_100_000_000));
    assert_eq!(
        (found[0].filled, found[0].avg_price),
        (d("0.05"), Some(d("47000")))
    );
}

fn pushed(event: u64, status: &str, filled: &str) -> Value {
    let row = json!({
        "id": 41, "market": "BTC_USDT", "type": 1, "side": 2, "amount": "0.05",
        "price": "47000", "deal_stock": filled, "deal_money": "0", "deal_fee": "0",
        "ctime": 1_798_165_000.5, "mtime": 1_798_165_001.5, "status": status,
        "client_order_id": "c-1", "post_only": false, "ioc": false,
    });
    json!({"id": null, "method": "ordersPending_update", "params": [event, row]})
}

/// Signs in and takes every subscription.
async fn private() -> (MockHttp, MockWs, WhitebitTrader) {
    let ws = MockWs::start(|asked| {
        vec![json!({"id": asked["id"], "error": null, "result": {"status": "success"}})]
    })
    .await;
    let server = MockHttp::start().await;
    common::mount(&server);
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(ws.url());
    (server, ws, WhitebitTrader::with_config(config).unwrap())
}

async fn next(stream: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(5), stream.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

#[tokio::test]
async fn the_stream_signs_in_and_reports_orders_and_fills() {
    let (_server, ws, whitebit) = private().await;
    let mut stream = whitebit.account_events(16).await.unwrap();
    let frames = ws.frames();
    assert_eq!(frames[0]["params"], json!([TOKEN, "public"]));
    assert_eq!(frames[1]["method"], "ordersPending_subscribe");
    assert_eq!(frames[1]["params"], json!(["BTC_USDT", "ETH_BTC"]));
    assert_eq!(frames[2]["method"], "deals_subscribe");

    ws.push(pushed(1, "OPEN", "0"));
    ws.push(pushed(3, "OPEN", "0.01"));
    let deal = json!([
        77,
        1_798_165_001.5,
        "BTC_USDT",
        41,
        "47000",
        "0.01",
        "0.47",
        "c-1",
        2,
        2,
        "USDT"
    ]);
    ws.push(json!({"id": null, "method": "deals_update", "params": deal}));
    match next(&mut stream).await {
        AccountEvent::Order(order) => {
            assert_eq!(
                (order.status, order.side),
                (OrderStatus::New, OrderSide::Buy)
            );
            assert_eq!(order.client_order_id.as_deref(), Some("c-1"));
        }
        other => panic!("{other:?}"),
    }
    match next(&mut stream).await {
        // Ended with a part filled: the rest is cancelled.
        AccountEvent::Order(order) => assert_eq!(order.status, OrderStatus::Cancelled),
        other => panic!("{other:?}"),
    }
    match next(&mut stream).await {
        AccountEvent::Fill(fill) => {
            assert_eq!(
                (fill.fill_id.as_str(), fill.order_id.as_str()),
                ("77", "41")
            );
            assert_eq!((fill.side, fill.quantity), (OrderSide::Buy, d("0.01")));
            assert_eq!(fill.is_maker, Some(false));
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_broken_row_is_reported_and_the_stream_goes_on() {
    let (_server, ws, whitebit) = private().await;
    let mut stream = whitebit.account_events(16).await.unwrap();
    ws.push(json!({"id": null, "method": "deals_update", "params": [1]}));
    assert!(matches!(
        next(&mut stream).await,
        AccountEvent::Unreadable(_)
    ));
    ws.push(pushed(1, "OPEN", "0"));
    assert!(matches!(next(&mut stream).await, AccountEvent::Order(_)));
}

#[tokio::test]
async fn a_dropped_stream_signs_in_again_and_says_so() {
    let (_server, ws, whitebit) = private().await;
    let mut stream = whitebit.account_events(16).await.unwrap();
    ws.disconnect();
    assert!(matches!(next(&mut stream).await, AccountEvent::Reconnected));
    assert_eq!(ws.connections().len(), 2);
}
