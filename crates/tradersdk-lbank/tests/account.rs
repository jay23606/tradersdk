//! The private stream against a server that plays the documented sign-in and
//! pushes, balances, and histories of more than one page.

mod common;

use common::{config, d, lbank, mount, ok, order, position, DETAIL, POSITIONS, SPOT, SWAP};
use serde_json::{json, Value};
use std::time::Duration;
use tradersdk_core::exchange::*;
use tradersdk_core::models::OrderStatus;
use tradersdk_core::traits::ExchangeTrader;
use tradersdk_lbank::LbankTrader;
use tradersdk_testkit::{credentials, MockHttp, MockWs};

fn answered(frame: &Value, code: u32, message: &str) -> Value {
    json!({
        "op": frame["op"], "tid": frame["tid"],
        "data": {"code": code, "message": message},
    })
}

fn accept(frame: &Value) -> Vec<Value> {
    match frame["op"].as_str() {
        Some("login" | "sub") => vec![answered(frame, 200, "success")],
        _ => Vec::new(),
    }
}

async fn signed_in(market: MarketType, ws: &MockWs) -> (MockHttp, LbankTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let trader = LbankTrader::with_config(config(&server, market).ws_host(ws.url())).unwrap();
    (server, trader)
}

async fn next(events: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("nothing came")
        .expect("the stream ended")
}

fn push(topic: &str, data: Value) -> Value {
    json!({"tps": {"t": topic, "ch": "tradingMaker", "p": {}}, "data": data})
}

fn execution(id: &str, symbol: &str, time: i64) -> Value {
    json!({
        "execId": id, "orderId": "7310042", "symbol": symbol, "side": "SELL",
        "execPrice": "47000.5", "execQty": "0.01", "execFee": "0.2",
        "settleCoin": "USDT", "liquidityRole": "TAKER", "execTime": time.to_string(),
    })
}

fn frames(ws: &MockWs, op: &str) -> Vec<Value> {
    ws.frames()
        .into_iter()
        .filter(|frame| frame["op"] == op)
        .collect()
}

#[tokio::test]
async fn signs_in_and_subscribes_to_orders_and_fills() {
    let ws = MockWs::start(accept).await;
    let (_server, trader) = signed_in(MarketType::Swap, &ws).await;
    let _events = trader.account_events(16).await.unwrap();

    let login = &frames(&ws, "login")[0];
    let sent = &login["tps"][0]["p"];
    let credentials = credentials();
    assert_eq!(sent["api_key"], credentials.api_key.expose());
    let time = sent["timestamp"].as_i64().unwrap();
    assert!(time > 1_700_000_000_000, "milliseconds: {time}");
    // A SHA-256 in hex. The rule itself is checked against a fixed value in
    // the unit tests.
    assert_eq!(sent["sign"].as_str().unwrap().len(), 64);
    assert!(!login.to_string().contains(credentials.api_secret.expose()));

    let topics: Vec<_> = frames(&ws, "sub")
        .iter()
        .map(|frame| frame["tps"][0]["t"].clone())
        .collect();
    assert_eq!(
        topics,
        [json!("futureTradingOrders"), json!("futureTradingTrade")]
    );
}

#[tokio::test]
async fn pushes_become_orders_and_fills() {
    let ws = MockWs::start(accept).await;
    let (_server, trader) = signed_in(MarketType::Spot, &ws).await;
    let mut events = trader.account_events(16).await.unwrap();

    let mut row = order("7310042", "btc_usdt", "PARTIALLYFILLED");
    row["cumExecQty"] = json!("0.02");
    ws.push(push("spotTradingOrders", row));
    let AccountEvent::Order(got) = next(&mut events).await else {
        panic!("not an order")
    };
    assert_eq!(got.order_id, "7310042");
    assert_eq!(got.client_order_id.as_deref(), Some("mine-7310042"));
    assert_eq!(got.symbol, SPOT);
    assert_eq!(got.status, OrderStatus::PartiallyFilled);
    assert_eq!(got.filled, d("0.02"));

    // Several rows in a list, and a name of the topic in a list.
    let rows = json!([
        execution("e-1", "btc_usdt", 1_798_141_000_000),
        execution("", "btc_usdt", 1_798_141_000_001),
        execution("", "btc_usdt", 1_798_141_000_001),
    ]);
    ws.push(json!({"tps": [{"t": "spotTradingTrade"}], "data": rows}));
    let mut ids = Vec::new();
    for _ in 0..3 {
        let AccountEvent::Fill(fill) = next(&mut events).await else {
            panic!("not a fill")
        };
        assert_eq!(
            (fill.order_id.as_str(), fill.quantity),
            ("7310042", d("0.01"))
        );
        ids.push(fill.fill_id);
    }
    assert_eq!(ids[0], "e-1");
    assert_ne!(ids[1], ids[2]);

    // A word the crate does not know, and a row it cannot read.
    ws.push(push(
        "spotTradingOrders",
        order("2", "btc_usdt", "SOMETHING_NEW"),
    ));
    let AccountEvent::Order(got) = next(&mut events).await else {
        panic!("not an order")
    };
    assert_eq!(got.status, OrderStatus::Unknown);
    ws.push(push("spotTradingOrders", json!({"orderId": 1})));
    assert!(matches!(
        next(&mut events).await,
        AccountEvent::Unreadable(_)
    ));

    ws.push(json!({"op": "ping", "ts": 1_798_141_497_701_i64}));
    ws.until("a pong", |ws| !frames(ws, "pong").is_empty())
        .await;
    assert_eq!(frames(&ws, "pong")[0]["ts"], 1_798_141_497_701_i64);
}

#[tokio::test]
async fn an_order_update_of_the_old_interface_is_delivered() {
    let ws = MockWs::start(accept).await;
    let (_server, trader) = signed_in(MarketType::Swap, &ws).await;
    let (sender, mut updates) = tokio::sync::broadcast::channel(8);
    let _task = trader.subscribe_order_updates(sender).await.unwrap();
    let mut row = order("7310042", "BTCUSDT", "FILLED");
    row["cumExecQty"] = json!("0.05");
    ws.push(push("futureTradingOrders", row));
    let update = tokio::time::timeout(Duration::from_secs(10), updates.recv())
        .await
        .expect("nothing came")
        .unwrap();
    assert_eq!(update.order_id, "7310042");
    assert_eq!(update.symbol, SWAP);
    assert_eq!(update.status, OrderStatus::Filled);
    assert_eq!(update.filled_quantity, 0.05);
}

#[tokio::test]
async fn a_refused_sign_in_is_an_error() {
    for (code, kind) in [
        (1_000_001, ErrorKind::Authentication),
        (1_703_403, ErrorKind::PermissionDenied),
        (999_999, ErrorKind::Exchange),
    ] {
        let ws = MockWs::start(move |frame| vec![answered(frame, code, "no")]).await;
        let (_server, trader) = signed_in(MarketType::Swap, &ws).await;
        let error = trader
            .account_events(16)
            .await
            .map(drop)
            .expect_err("accepted");
        assert_eq!(error.kind(), kind, "{error}");
        assert!(frames(&ws, "sub").is_empty());
    }
}

#[tokio::test]
async fn a_refused_subscription_is_an_error() {
    let ws = MockWs::start(|frame| match frame["op"] == "sub" {
        true => vec![answered(frame, 1_703_403, "need to login before sub")],
        false => accept(frame),
    })
    .await;
    let (_server, trader) = signed_in(MarketType::Swap, &ws).await;
    let error = trader
        .account_events(16)
        .await
        .map(drop)
        .expect_err("accepted");
    assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error}");
    assert_eq!(error.code(), Some("1703403"));
}

#[tokio::test]
async fn a_lost_connection_signs_in_again() {
    let ws = MockWs::start(accept).await;
    let (_server, trader) = signed_in(MarketType::Spot, &ws).await;
    let mut events = trader.account_events(16).await.unwrap();
    ws.disconnect();
    assert!(matches!(next(&mut events).await, AccountEvent::Reconnected));
    assert_eq!(frames(&ws, "login").len(), 2);
    assert_eq!(frames(&ws, "sub").len(), 4);
}

#[tokio::test]
async fn balances_list_every_coin() {
    let (server, trader) = lbank(MarketType::Spot).await;
    let coins = json!([
        {"currency": "usdt", "walletBalance": "120.5", "availableBalance": "100"},
        {"currency": "btc", "walletBalance": "0.5", "availableBalance": "0.4"},
    ]);
    server.on(
        "GET",
        "/api/v3/account/wallet-balance",
        ok(json!({ "currencyWalletList": coins })),
    );
    let balances = trader.balances().await.unwrap();
    let btc = balances.asset("BTC").unwrap();
    assert_eq!((btc.total, btc.available), (d("0.5"), d("0.4")));
    assert_eq!(balances.assets.len(), 2);

    let old = ExchangeTrader::get_balance(&trader).await.unwrap();
    assert_eq!((old.total_balance, old.available_balance), (120.5, 100.0));
    assert_eq!(old.balances.len(), 2);
    assert_eq!(old.balances[1].locked, 0.1);
}

/// A page of `size` rows of `count`, the newest first.
fn page(
    request: &tradersdk_testkit::Request,
    count: i64,
    row: impl Fn(i64) -> Value,
) -> Vec<Value> {
    let body = request.json();
    let number = body["pageIndex"].as_i64().unwrap();
    let size = body["pageSize"].as_i64().unwrap();
    ((number - 1) * size..(number * size).min(count))
        .map(row)
        .collect()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn histories_of_orders_and_fills_turn_the_pages() {
    let newest = now_ms() - 60_000;
    let (server, trader) = lbank(MarketType::Spot).await;
    server.on_fn("POST", "/api/v3/order/user/history", move |request| {
        let rows = page(request, 250, |i| {
            let mut row = order(&format!("{i}"), "btc_usdt", "FILLED");
            row["createdTime"] = json!((newest - i).to_string());
            row
        });
        ok(json!({ "itemList": rows, "cursor": "after" }))
    });
    server.on_fn("POST", "/api/v3/order/user/trade-history", move |request| {
        let rows = page(request, 150, |i| {
            execution(&format!("e-{i}"), "btc_usdt", newest - i)
        });
        ok(json!({ "list": rows, "cursor": "" }))
    });
    let orders = trader.order_history(Some(SPOT), None, 220).await.unwrap();
    assert_eq!(orders.len(), 220);
    assert_eq!(orders.last().unwrap().order_id, "0");
    assert_eq!(orders[0].order_id, "219");
    // The next page is asked for with the cursor of the one before.
    let asked = server.requests_to("POST", "/api/v3/order/user/history");
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[1].json()["cursor"], "after");

    let since = (newest - 149) * 1_000;
    let fills = trader.fills(Some(SPOT), Some(since), 1_000).await.unwrap();
    assert_eq!(fills.len(), 150);
    assert_eq!(
        (fills[0].fill_id.as_str(), fills[149].fill_id.as_str()),
        ("e-149", "e-0")
    );

    // Without a symbol LBank lists no fills.
    let error = trader.fills(None, None, 10).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}

#[tokio::test]
async fn open_orders_follow_the_cursor() {
    let (server, trader) = lbank(MarketType::Swap).await;
    server.on_fn("GET", "/api/v3/order/realtime", |request| {
        let second = request.query.contains("cursor=next");
        let (ids, cursor) = match second {
            false => (["1", "2"], "next"),
            true => (["2", "3"], ""),
        };
        let rows: Vec<Value> = ids.iter().map(|id| order(id, "BTCUSDT", "NEW")).collect();
        ok(json!({ "orders": rows, "cursor": cursor }))
    });
    let open = trader.open_orders(None).await.unwrap();
    let ids: Vec<_> = open.iter().map(|order| order.order_id.as_str()).collect();
    assert_eq!(ids, ["1", "2", "3"]);

    server.on("POST", DETAIL, ok(json!({ "itemList": [] })));
    let error = trader
        .order(SWAP, &OrderId::Exchange("9".into()))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
}

#[tokio::test]
async fn positions_follow_the_cursor() {
    let (server, trader) = lbank(MarketType::Swap).await;
    server.on_fn("GET", POSITIONS, |request| {
        let (size, cursor) = match request.query.contains("cursor=next") {
            false => ("0.01", "next"),
            true => ("0.02", ""),
        };
        let side = if cursor.is_empty() { "SHORT" } else { "LONG" };
        ok(json!({ "perpetualPositions": [position(1, side, size)], "cursor": cursor }))
    });
    let open = trader.positions(None).await.unwrap();
    let sizes: Vec<_> = open.iter().map(|position| position.quantity).collect();
    assert_eq!(sizes, [d("0.01"), d("0.02")]);
}
