//! Orders with a trigger, cancelling, amending and account settings.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_okx::OkxTrader;
use tradersdk_testkit::MockHttp;

fn posted(server: &MockHttp, path: &str) -> Vec<Value> {
    server
        .requests_to("POST", path)
        .iter()
        .map(|request| request.json())
        .collect()
}

#[tokio::test]
async fn an_order_with_a_trigger_is_an_algo_order() {
    let (server, okx) = okx(MarketType::Swap).await;
    server.on("POST", ALGO_ORDER, done("22"));
    let order =
        OrderRequest::stop_market(SWAP, OrderSide::Sell, Amount::Base(d("0.05")), d("45000"))
            .reduce_only(true);
    let ack = Exchange::place_order(&okx, &order).await.unwrap();
    assert_eq!(ack.order_id, "algo-22");
    let body = &posted(&server, ALGO_ORDER)[0];
    assert_eq!(body["sz"], "5");
    assert!(posted(&server, ORDER).is_empty());
}

#[tokio::test]
async fn a_lifetime_that_would_be_dropped_stops_the_order() {
    let (server, okx) = okx(MarketType::Swap).await;
    let size = Amount::Base(d("0.05"));
    for order in [
        OrderRequest::market(SWAP, OrderSide::Buy, size).time_in_force(TimeInForce::FOK),
        OrderRequest::limit(SWAP, OrderSide::Sell, size, d("46000"))
            .trigger_price(d("45000"))
            .time_in_force(TimeInForce::IOC),
    ] {
        let error = Exchange::place_order(&okx, &order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    }
    assert!(posted(&server, ORDER).is_empty());
    assert!(posted(&server, ALGO_ORDER).is_empty());
}

#[tokio::test]
async fn an_algo_order_is_cancelled_where_it_lives() {
    let (server, okx) = okx(MarketType::Swap).await;
    server.on("POST", "/api/v5/trade/cancel-algos", done("22"));
    let id = OrderId::Exchange("algo-22".into());
    Exchange::cancel_order(&okx, SWAP, &id).await.unwrap();
    let body = &posted(&server, "/api/v5/trade/cancel-algos")[0];
    assert_eq!(body[0]["algoId"], "22");
    assert!(posted(&server, "/api/v5/trade/cancel-order").is_empty());
}

#[tokio::test]
async fn an_order_is_changed_where_it_lives() {
    let (server, okx) = okx(MarketType::Swap).await;
    let (ordinary, algo) = ("/api/v5/trade/amend-order", "/api/v5/trade/amend-algos");
    server.on("POST", ordinary, done("22"));
    server.on(
        "POST",
        algo,
        ok(json!([{"algoId": "22", "algoClOrdId": "", "sCode": "0"}])),
    );
    let size = Some(d("0.05"));

    let id = OrderId::Client("mine1".into());
    let edited = okx.edit_order(SWAP, &id, size, Some(d("47000.04"))).await;
    let edited = edited.unwrap();
    assert_eq!(edited.order_id, "22");
    assert_eq!(edited.client_order_id.as_deref(), Some("mine1"));
    let body = &posted(&server, ordinary)[0];
    assert_eq!(body["clOrdId"], "mine1");
    assert_eq!(
        (&body["newSz"], &body["newPx"]),
        (&json!("5"), &json!("47000"))
    );
    assert!(posted(&server, algo).is_empty());

    let id = OrderId::Exchange("algo-22".into());
    let edited = okx.edit_order(SWAP, &id, size, None).await.unwrap();
    assert_eq!(edited.order_id, "algo-22");
    assert_eq!(edited.client_order_id, None);
    let body = &posted(&server, algo)[0];
    assert_eq!(
        (&body["algoId"], &body["newSz"]),
        (&json!("22"), &json!("5"))
    );
    assert_eq!(posted(&server, ordinary).len(), 1);
}

/// Both sides of a hedged account have a leverage of their own when isolated.
#[tokio::test]
async fn isolated_leverage_of_a_hedged_account_is_set_on_both_sides() {
    let (server, okx) = okx(MarketType::Swap).await;
    let hedged = ok(account_config("long_short_mode"));
    server.on("GET", "/api/v5/account/config", hedged);
    let path = "/api/v5/account/set-leverage";
    server.on("POST", path, done("1"));
    okx.set_margin_mode(SWAP, MarginMode::Isolated)
        .await
        .unwrap();
    Exchange::set_leverage(&okx, SWAP, 5).await.unwrap();
    let sides: Vec<_> = posted(&server, path)
        .iter()
        .map(|body| (body["mgnMode"].clone(), body["posSide"].clone()))
        .collect();
    assert_eq!(
        sides,
        [
            (json!("isolated"), json!("long")),
            (json!("isolated"), json!("short"))
        ]
    );
}

async fn open_orders_of(server: &MockHttp, count: usize) {
    let rows: Vec<Value> = (0..count).map(|n| order(&n.to_string(), "live")).collect();
    server.on("GET", "/api/v5/trade/orders-pending", ok(json!(rows)));
}

#[tokio::test]
async fn everything_is_cancelled_in_batches() {
    let (server, okx): (MockHttp, OkxTrader) = okx(MarketType::Swap).await;
    open_orders_of(&server, 45).await;
    server.on("GET", "/api/v5/trade/orders-algo-pending", ok(json!([])));
    server.on("POST", "/api/v5/trade/cancel-batch-orders", done("1"));
    okx.cancel_all_orders(None).await.unwrap();
    let batches: Vec<usize> = posted(&server, "/api/v5/trade/cancel-batch-orders")
        .iter()
        .map(|body| body.as_array().unwrap().len())
        .collect();
    assert_eq!(batches, [20, 20, 5]);
}

/// The trade socket names an instrument by number, so the number is kept.
#[tokio::test]
async fn an_instrument_keeps_the_number_of_the_trade_socket() {
    let (_server, okx) = okx(MarketType::Swap).await;
    let instrument = okx.instrument(SWAP).await.unwrap();
    assert_eq!(instrument.native_id.as_deref(), Some("10459"));
}
