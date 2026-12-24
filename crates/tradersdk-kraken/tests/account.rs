//! The account: events, snapshots of contracts, and long histories.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{denial, kraken, kraken_ws, ok, subscribed, PERP};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;

const TOKENS: &str = "/0/private/GetWebSocketsToken";

fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

async fn next(events: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

fn executions(rows: Value) -> Value {
    json!({"channel": "executions", "type": "update", "data": rows})
}

/// Fails on the old adapter: an update that tells only a status became a
/// market buy of nothing.
#[tokio::test]
async fn a_status_alone_keeps_what_is_known_of_the_order() {
    let open = json!([{
        "order_id": "O-9", "symbol": PERP, "side": "sell", "order_type": "limit",
        "order_qty": 0.5, "cum_qty": 0, "limit_price": 60000, "order_status": "new",
        "exec_type": "new", "timestamp": "2026-12-24T19:00:00.000001Z",
    }]);
    let (_server, socket, kraken) = kraken_ws(MarketType::Swap, move |frame| {
        subscribed(frame, open.clone())
    })
    .await;
    let mut events = kraken.account_events(16).await.unwrap();
    let asked = &socket.frames()[0]["params"];
    assert_eq!(
        (&asked["channel"], &asked["asset_class"]),
        (&json!("executions"), &json!("derivatives"))
    );
    let AccountEvent::Order(order) = next(&mut events).await else {
        panic!("no order")
    };
    assert_eq!(order.status, OrderStatus::New);

    socket.push(executions(json!([{
        "order_id": "O-9", "exec_type": "trade", "order_status": "filled",
        "exec_id": "E-1", "last_qty": 0.5, "last_price": 60000, "cum_qty": 0.5,
        "liquidity_ind": "m", "fees": [{"asset": "USD", "qty": 6}],
        "timestamp": "2026-12-24T19:00:01.000002Z",
    }])));
    let AccountEvent::Fill(fill) = next(&mut events).await else {
        panic!("no fill")
    };
    assert_eq!(
        (fill.side, fill.quantity, fill.price, fill.is_maker),
        (OrderSide::Sell, d("0.5"), d("60000"), Some(true))
    );
    let AccountEvent::Order(order) = next(&mut events).await else {
        panic!("no order")
    };
    assert_eq!(
        (order.status, order.side, order.quantity, order.order_type),
        (
            OrderStatus::Filled,
            OrderSide::Sell,
            Some(d("0.5")),
            Some(OrderType::Limit)
        )
    );
}

#[tokio::test]
async fn an_order_never_described_is_reported_as_unreadable() {
    let (_server, socket, kraken) =
        kraken_ws(MarketType::Swap, |frame| subscribed(frame, json!([]))).await;
    let mut events = kraken.account_events(16).await.unwrap();
    socket.push(executions(
        json!([{"order_id": "O-1", "order_status": "canceled"}]),
    ));
    assert!(matches!(
        next(&mut events).await,
        AccountEvent::Unreadable(_)
    ));
}

#[tokio::test]
async fn each_connection_gets_a_token_of_its_own() {
    let (server, socket, kraken) =
        kraken_ws(MarketType::Spot, |frame| subscribed(frame, json!([]))).await;
    let given = AtomicUsize::new(0);
    server.on_fn("POST", TOKENS, move |_| {
        let number = given.fetch_add(1, Ordering::Relaxed);
        ok(json!({"token": format!("token-{number}"), "expires": 900}))
    });
    let mut events = kraken.account_events(16).await.unwrap();
    socket.disconnect();
    socket
        .until("a second subscription", |socket| socket.frames().len() == 2)
        .await;
    let tokens: Vec<Value> = socket
        .frames()
        .iter()
        .map(|frame| frame["params"]["token"].clone())
        .collect();
    assert_eq!(tokens, [json!("token-0"), json!("token-1")]);
    assert!(matches!(next(&mut events).await, AccountEvent::Reconnected));
}

#[tokio::test]
async fn a_refused_subscription_is_an_error() {
    let (_server, _socket, kraken) = kraken_ws(MarketType::Spot, |frame| {
        vec![denial(frame, "EGeneral:Permission denied")]
    })
    .await;
    let error = kraken.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
}

#[tokio::test]
async fn contract_balances_and_positions_are_read_from_snapshots() {
    let (server, _socket, kraken) = kraken_ws(MarketType::Swap, |frame| {
        let data = match frame["params"]["channel"].as_str() {
            Some("balances") => json!([
                {"asset": "USD", "balance": 900, "wallets": [
                    {"type": "spot", "balance": 7},
                    {"type": "derivatives_holding", "balance": 250.5},
                ]},
                {"asset": "XBT", "balance": 1, "wallets": [
                    {"type": "spot", "balance": 1},
                ]},
            ]),
            Some("margin") => json!({"portfolio_value": 260, "available_margin": 200}),
            _ => json!({"time": "2026-12-24T19:00:00.000001Z", "futures": [
                {"tradeable": PERP, "size": -0.25, "entry_price": 50000,
                 "mark_price": 49000, "pnl": 250, "initial_margin": 125,
                 "liquidation_threshold": 0, "effective_leverage": 4.9,
                 "max_fixed_leverage": null},
            ]}),
        };
        subscribed(frame, data)
    })
    .await;
    let balances = kraken.balances().await.unwrap();
    let held: Vec<_> = balances
        .assets
        .iter()
        .map(|a| (a.asset.as_str(), a.total))
        .collect();
    assert_eq!(held, [("USD", d("250.5"))]);
    assert_eq!(
        (balances.equity, balances.available),
        (Some(d("260")), Some(d("200")))
    );

    let positions = kraken.positions(None).await.unwrap();
    let position = &positions[0];
    assert_eq!(
        (position.side, position.quantity, position.liquidation_price),
        (PositionSide::Short, d("0.25"), None)
    );
    assert_eq!(position.margin_mode, Some(MarginMode::Cross));
    assert_eq!(server.requests_to("POST", TOKENS).len(), 2);
}

fn closed(n: u32) -> (String, Value) {
    let row = json!({
        "status": "closed", "vol": "0.001", "vol_exec": "0.001",
        "opentm": 1798000000 + n, "closetm": 1798000000 + n, "price": "50000.0",
        "descr": {"pair": "XBTUSD", "type": "buy", "ordertype": "market",
                  "price": "0", "price2": "0"},
    });
    (format!("O{n:03}"), row)
}

fn trade(n: u32) -> (String, Value) {
    let row = json!({
        "ordertxid": format!("O{n:03}"), "pair": "XXBTZUSD", "time": 1798000000 + n,
        "type": "buy", "price": "50000.0", "vol": "0.001", "fee": "0.1", "maker": false,
    });
    (format!("T{n:03}"), row)
}

/// Two pages of fifty, newest first, linked by a cursor.
fn pages(
    name: &'static str,
    row: fn(u32) -> (String, Value),
) -> impl Fn(&tradersdk_testkit::Request) -> tradersdk_testkit::Answer {
    move |request| {
        assert_eq!(request.field("with_cursor").as_deref(), Some("true"));
        let first = request.field("cursor").is_none();
        let range = if first { 50..100 } else { 0..50 };
        let rows: serde_json::Map<String, Value> = range.map(row).collect();
        let next = first.then_some("older");
        ok(json!({name: rows, "cursor": {"next": next}}))
    }
}

#[tokio::test]
async fn histories_longer_than_a_page_are_read_whole() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    server.on_fn("POST", "/0/private/ClosedOrders", pages("closed", closed));
    server.on_fn("POST", "/0/private/TradesHistory", pages("trades", trade));
    let since = Some(1_798_000_000_000_000);
    let orders = kraken
        .order_history(Some("BTC/USD"), since, 500)
        .await
        .unwrap();
    assert_eq!(orders.len(), 100);
    assert!(orders.windows(2).all(|w| w[0].created_us < w[1].created_us));
    let fills = kraken.fills(Some("BTC/USD"), since, 500).await.unwrap();
    assert_eq!(fills.len(), 100);
    assert_eq!(
        (fills[0].fill_id.as_str(), fills[99].fill_id.as_str()),
        ("T000", "T099")
    );
    // The newest page is enough for a few of the latest.
    let latest = kraken.fills(Some("BTC/USD"), None, 3).await.unwrap();
    assert_eq!(latest[2].fill_id, "T099");
    assert_eq!(
        server.requests_to("POST", "/0/private/TradesHistory").len(),
        3
    );
}
