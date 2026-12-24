//! Balances, positions, past orders, fills and the stream of the account.

mod common;

use common::{config, d, mount, mount_with, row, trader, SWAP};
use serde_json::{json, Value};
use std::time::Duration;
use tradersdk_core::exchange::*;
use tradersdk_hyperliquid::HyperliquidTrader;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

#[tokio::test]
async fn a_standard_account_has_its_balance_with_the_perpetuals() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let balances = hyperliquid.balances().await.unwrap();
    assert_eq!(balances.equity, Some(d("271936.773165")));
    assert_eq!(balances.available, Some(d("245757.280985")));
}

#[tokio::test]
async fn a_unified_account_keeps_its_usdc_in_the_spot_state() {
    let server = MockHttp::start().await;
    mount_with(
        &server,
        vec![("userAbstraction", Answer::json(json!("unifiedAccount")))],
    );
    let hyperliquid = HyperliquidTrader::with_config(config(&server, MarketType::Swap)).unwrap();
    let balances = hyperliquid.balances().await.unwrap();
    assert_eq!(balances.available, Some(d("99747.808328")));
    let usdc = balances.asset("USDC").unwrap();
    assert_eq!(usdc.total, d("124400.808328"));
}

#[tokio::test]
async fn positions_long_and_short_are_listed() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let mut positions = hyperliquid.positions(None).await.unwrap();
    positions.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    let read: Vec<_> = positions
        .iter()
        .map(|p| (p.symbol.as_str(), p.side, p.quantity, p.leverage))
        .collect();
    assert_eq!(
        read,
        [
            (SWAP, PositionSide::Long, d("2.72242"), Some(d("20"))),
            ("ETH/USDC:USDC", PositionSide::Short, d("5"), Some(d("40"))),
        ]
    );
}

#[tokio::test]
async fn past_orders_are_listed_once_with_their_last_status() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let orders = hyperliquid.order_history(None, None, 100).await.unwrap();
    let mut ids: Vec<&str> = orders.iter().map(|o| o.order_id.as_str()).collect();
    let all = ids.len();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!((all, ids.len()), (5, 5));
    let cancelled = orders
        .iter()
        .find(|o| o.order_id == "642398555221")
        .unwrap();
    assert_eq!(cancelled.status, OrderStatus::Cancelled);
    assert!(orders
        .windows(2)
        .all(|pair| pair[0].created_us <= pair[1].created_us));

    let newest = hyperliquid
        .order_history(Some(SWAP), None, 2)
        .await
        .unwrap();
    assert!(newest.len() == 2 && newest.iter().all(|o| o.symbol == SWAP));
}

/// Fills one millisecond apart, the first at `first`.
fn fill(number: i64) -> Value {
    json!({
        "coin": "BTC", "px": "47000", "sz": "0.001", "side": "B", "time": 1_000 + number,
        "oid": 7, "tid": number, "fee": "0.01", "feeToken": "USDC", "crossed": true,
    })
}

#[tokio::test]
async fn fills_since_a_moment_are_read_over_all_pages() {
    let server = MockHttp::start().await;
    mount(&server);
    server.on_fn("POST", "/info", |request| {
        let body = request.json();
        if body["type"] != "userFillsByTime" {
            return common::info(request);
        }
        let from = (body["startTime"].as_i64().unwrap() - 1_000).max(0);
        let page: Vec<Value> = (from..2_500).take(2_000).map(fill).collect();
        Answer::json(json!(page))
    });
    let hyperliquid = HyperliquidTrader::with_config(config(&server, MarketType::Swap)).unwrap();
    let fills = hyperliquid.fills(None, Some(0), 3_000).await.unwrap();
    assert_eq!(fills.len(), 2_500);
    let numbers: Vec<i64> = fills.iter().map(|f| f.fill_id.parse().unwrap()).collect();
    assert!(numbers.windows(2).all(|pair| pair[1] == pair[0] + 1));
}

fn reply(frame: &Value) -> Vec<Value> {
    match frame["method"].as_str() {
        Some("subscribe") => vec![json!({ "channel": "subscriptionResponse", "data": frame })],
        Some("ping") => vec![json!({ "channel": "pong" })],
        _ => Vec::new(),
    }
}

async fn next(stream: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(5), stream.recv())
        .await
        .expect("an event in time")
        .expect("the stream goes on")
}

#[tokio::test]
async fn the_stream_reports_orders_and_new_fills_and_connects_again() {
    let server = MockHttp::start().await;
    mount(&server);
    let socket = MockWs::start(reply).await;
    let config = config(&server, MarketType::Swap).ws_host(socket.url());
    let hyperliquid = HyperliquidTrader::with_config(config).unwrap();
    let mut stream = hyperliquid.account_events(16).await.unwrap();

    // The first list of fills repeats old ones.
    socket.push(json!({
        "channel": "userFills",
        "data": { "isSnapshot": true, "user": common::address(), "fills": [fill(1)] },
    }));
    // The stream leaves out what a lookup says about the kind of an order.
    let mut order = row(9, "BTC", "0.03", "0.05");
    for key in ["orderType", "tif", "isTrigger", "triggerPx", "reduceOnly"] {
        order.as_object_mut().unwrap().remove(key);
    }
    socket.push(json!({
        "channel": "orderUpdates",
        "data": [{ "order": order, "status": "open", "statusTimestamp": 1_798_085_001_000_i64 }],
    }));
    socket.push(json!({
        "channel": "userFills",
        "data": { "user": common::address(), "fills": [fill(2)] },
    }));

    let AccountEvent::Order(order) = next(&mut stream).await else {
        panic!("an order was expected");
    };
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(order.filled, d("0.02"));
    let AccountEvent::Fill(fill) = next(&mut stream).await else {
        panic!("a fill was expected");
    };
    assert_eq!((fill.fill_id.as_str(), fill.symbol.as_str()), ("2", SWAP));

    socket.disconnect();
    let event = next(&mut stream).await;
    assert!(matches!(event, AccountEvent::Reconnected), "{event:?}");
}

#[tokio::test]
async fn a_refused_subscription_of_the_account_is_an_error() {
    let server = MockHttp::start().await;
    mount(&server);
    let socket = MockWs::start(|_| {
        vec![json!({ "channel": "error", "data": "Cannot track more than 10 total users." })]
    })
    .await;
    let config = config(&server, MarketType::Swap).ws_host(socket.url());
    let hyperliquid = HyperliquidTrader::with_config(config).unwrap();
    let error = hyperliquid.account_events(16).await.map(drop).unwrap_err();
    assert!(error.message().contains("10 total users"), "{error}");
}
