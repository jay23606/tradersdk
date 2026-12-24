//! Orders: what goes to BingX and what comes back.

mod common;

use common::*;
use serde_json::json;
use tradersdk_bingx::BingxTrader;
use tradersdk_core::exchange::*;
use tradersdk_core::traits::ExchangeTrader;
use tradersdk_testkit::{Answer, MockHttp, Request};

const LEVERAGE: &str = "/openApi/swap/v2/trade/leverage";

fn accept(server: &MockHttp) {
    let data = json!({"order": {"symbol": "BTC-USDT", "orderId": 123}});
    server.on("POST", SWAP_ORDER, ok(data));
}

fn sent(server: &MockHttp, path: &str) -> Vec<Request> {
    server.requests_to("POST", path)
}

fn market(side: OrderSide) -> OrderRequest {
    OrderRequest::market(SWAP, side, Amount::Base(d("0.05")))
}

fn limit(symbol: &str, quantity: &str, price: &str) -> OrderRequest {
    OrderRequest::limit(symbol, OrderSide::Buy, Amount::Base(d(quantity)), d(price))
}

/// Issue 56: a filled order was read as unfilled.
#[tokio::test]
async fn a_filled_order_is_read_from_inside_order() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let mut row = order("9", "FILLED");
    row["side"] = json!("SELL");
    row["executedQty"] = json!("0.0500");
    row["avgPrice"] = json!("47001.5");
    server.on("GET", SWAP_ORDER, ok(json!({"order": row})));
    let id = OrderId::Exchange("9".into());
    let order = bingx.order(SWAP, &id).await.unwrap();
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.side, OrderSide::Sell);
    assert_eq!(order.filled, d("0.05"));
    assert_eq!(order.avg_price, Some(d("47001.5")));
}

/// Issue 56: spot has no average price, only the money paid.
#[tokio::test]
async fn a_spot_average_price_is_money_over_coins() {
    let (server, bingx) = bingx(MarketType::Spot).await;
    let mut row = spot_order("9", "PARTIALLY_FILLED");
    row["executedQty"] = json!("0.02");
    row["cummulativeQuoteQty"] = json!("940.01");
    server.on("GET", SPOT_QUERY, ok(row));
    let id = OrderId::Exchange("9".into());
    let order = bingx.order(SPOT, &id).await.unwrap();
    assert_eq!(order.avg_price, Some(d("47000.5")));
}

/// Issue 56: take profit and stop loss were dropped.
#[tokio::test]
async fn exits_go_with_the_order() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    accept(&server);
    let mut request = market(OrderSide::Buy);
    request.take_profit = Some(ExitTrigger::market(d("50000")));
    request.stop_loss = Some(ExitTrigger::market(d("45000")));
    bingx.place_order(&request).await.unwrap();
    let order = &sent(&server, SWAP_ORDER)[0];
    for (name, kind, price) in [
        ("takeProfit", "TAKE_PROFIT_MARKET", 50000.0),
        ("stopLoss", "STOP_MARKET", 45000.0),
    ] {
        let exit: serde_json::Value = serde_json::from_str(&order.field(name).unwrap()).unwrap();
        assert_eq!(exit["type"], kind);
        assert_eq!(exit["stopPrice"].as_f64(), Some(price));
        assert_eq!(exit["workingType"], "CONTRACT_PRICE");
    }
}

/// Issue 56: what a spot order cannot carry is an error, not left out.
#[tokio::test]
async fn a_spot_order_with_an_exit_is_not_sent() {
    let (server, bingx) = bingx(MarketType::Spot).await;
    let mut request = limit(SPOT, "0.05", "47000");
    request.stop_loss = Some(ExitTrigger::market(d("45000")));
    bingx.place_order(&request).await.unwrap_err();
    assert!(sent(&server, SPOT_ORDER).is_empty());
}

/// Issue 56: any direction but "long" was a short.
#[tokio::test]
async fn an_unknown_direction_sends_nothing() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let entry = bingx.execute_fast_entry(SWAP, "lnog", 100.0, 5, None, None, None);
    entry.await.unwrap_err();
    assert!(server.requests().is_empty());
}

/// Issue 56: the order was placed although the leverage was not set.
#[tokio::test]
async fn no_order_when_the_leverage_is_refused() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    accept(&server);
    server.on("POST", LEVERAGE, refused(80014, "leverage too high"));
    let entry = bingx.execute_fast_entry(SWAP, "long", 100.0, 500, None, None, None);
    entry.await.unwrap_err();
    assert!(!sent(&server, LEVERAGE).is_empty());
    assert!(sent(&server, SWAP_ORDER).is_empty());

    let error = Exchange::set_leverage(&bingx, SWAP, 500).await.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::InvalidOrder, Some("80014"))
    );
}

/// Issue 56: hedge mode takes a leverage for each side, and names the side.
#[tokio::test]
async fn both_position_modes_name_the_position() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    server.on("POST", LEVERAGE, ok(json!({})));
    accept(&server);
    mode(&server, true);
    Exchange::set_leverage(&bingx, SWAP, 5).await.unwrap();
    bingx.place_order(&market(OrderSide::Sell)).await.unwrap();
    let mut close = market(OrderSide::Sell);
    close.reduce_only = true;
    bingx.place_order(&close).await.unwrap();
    let sides = |path, name| -> Vec<String> {
        let requests = sent(&server, path);
        requests.iter().filter_map(|r| r.field(name)).collect()
    };
    assert_eq!(sides(LEVERAGE, "side"), ["LONG", "SHORT"]);
    assert_eq!(sides(SWAP_ORDER, "positionSide"), ["SHORT", "LONG"]);
    assert!(sides(SWAP_ORDER, "reduceOnly").is_empty());
}

/// Issue 56: `reduceOnly` was dropped from limit orders.
#[tokio::test]
async fn a_limit_order_can_be_reduce_only() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    accept(&server);
    let mut request = limit(SWAP, "0.05", "47000");
    request.reduce_only = true;
    bingx.place_order(&request).await.unwrap();
    let order = &sent(&server, SWAP_ORDER)[0];
    assert_eq!(order.field("reduceOnly").as_deref(), Some("true"));
    assert_eq!(order.field("positionSide").as_deref(), Some("BOTH"));
}

/// Issue 56: the id sits in `data.order`, and an answer without one is no success.
#[tokio::test]
async fn the_order_id_is_read_or_the_outcome_is_unknown() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    accept(&server);
    let ack = bingx.place_order(&market(OrderSide::Buy)).await.unwrap();
    assert_eq!(ack.order_id, "123");

    server.on("POST", SWAP_ORDER, ok(json!({"order": {}})));
    let error = bingx
        .place_order(&market(OrderSide::Buy))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
}

/// Issue 56: a lost answer to an order.
#[tokio::test]
async fn a_lost_answer_names_the_order() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    server.on("POST", SWAP_ORDER, Answer::Drop);
    let request = market(OrderSide::Buy).client_order_id("mine-1");
    let error = bingx.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.client_order_id(), Some("mine-1"));
    assert_eq!(sent(&server, SWAP_ORDER).len(), 1);
}

/// The answer to a replacement is lost: the new order is found by its own id.
#[tokio::test]
async fn a_lost_replacement_names_the_new_order() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    server.on("GET", SWAP_ORDER, ok(json!({"order": order("7", "NEW")})));
    let path = "/openApi/swap/v1/trade/cancelReplace";
    server.on("POST", path, Answer::Drop);
    let id = OrderId::Exchange("7".into());
    let error = bingx
        .edit_order(SWAP, &id, Some(d("61000")), None)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    let id = error.client_order_id().expect("the id of the new order");
    let request = &sent(&server, path)[0];
    let field = request
        .field("clientOrderId")
        .or_else(|| request.field("newClientOrderId"));
    assert_eq!(field.as_deref(), Some(id));
}

/// Contracts keep client ids in lowercase, spot keeps them as they are.
#[tokio::test]
async fn client_ids_are_named_as_bingx_keeps_them() {
    let (server, swap) = bingx(MarketType::Swap).await;
    server.on("POST", SWAP_ORDER, ok(json!({"order": order("7", "NEW")})));
    server.on("GET", SWAP_ORDER, ok(json!({"order": order("7", "NEW")})));
    let ack = swap
        .place_order(&market(OrderSide::Buy).client_order_id("Mine-A1"))
        .await
        .unwrap();
    assert_eq!(ack.client_order_id.as_deref(), Some("mine-a1"));
    let request = &server.requests_to("POST", SWAP_ORDER)[0];
    let field = request
        .field("clientOrderId")
        .or_else(|| request.field("clientOrderID"));
    assert_eq!(field.as_deref(), Some("mine-a1"));
    swap.order(SWAP, &OrderId::Client("Mine-A1".into()))
        .await
        .unwrap();
    let request = &server.requests_to("GET", SWAP_ORDER)[0];
    let field = request
        .field("clientOrderId")
        .or_else(|| request.field("clientOrderID"));
    assert_eq!(field.as_deref(), Some("mine-a1"));
}

/// A list with a row that cannot be read is an error, not a shorter list.
#[tokio::test]
async fn an_unreadable_row_is_an_error() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let mut bad = order("1", "NEW");
    bad["side"] = json!("SIDEWAYS");
    let path = "/openApi/swap/v2/trade/openOrders";
    server.on("GET", path, ok(json!({"orders": [order("2", "NEW"), bad]})));
    bingx.open_orders(Some(SWAP)).await.unwrap_err();
    let path = "/openApi/swap/v2/user/positions";
    let bad = json!([{"symbol": "BTC-USDT", "positionAmt": "much"}]);
    server.on("GET", path, ok(bad));
    bingx.positions(Some(SWAP)).await.unwrap_err();
}

/// Issue 56: a cancel of all orders that leaves some is a failure.
#[tokio::test]
async fn orders_left_by_cancel_all_are_reported() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/swap/v2/trade/allOpenOrders";
    server.on(
        "DELETE",
        path,
        ok(json!({"success": [], "failed": [{"orderId": 1}]})),
    );
    bingx.cancel_all_orders(Some(SWAP)).await.unwrap_err();
    server.on("DELETE", path, ok(json!({"success": [], "failed": null})));
    bingx.cancel_all_orders(Some(SWAP)).await.unwrap();
}

/// Issue 56: sizes were cut to a fixed number of places. Core rounds a buy
/// price down, away from the market.
#[tokio::test]
async fn sizes_and_prices_follow_the_rules_of_the_instrument() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    accept(&server);
    for (quantity, price, sent_quantity, sent_price) in [
        ("0.05009", "47000.14", "0.05", "47000.1"),
        ("0.0001", "47000", "0.0001", "47000"),
        ("1.23456789", "47000.09", "1.2345", "47000"),
    ] {
        let request = limit(SWAP, quantity, price);
        let order = bingx.prepare_order(&request).await.unwrap();
        assert_eq!(order.quantity(), Some(d(sent_quantity)), "{quantity}");
        assert_eq!(order.price, Some(d(sent_price)), "{price}");
    }
    for quantity in ["0.00001", "0"] {
        let request = limit(SWAP, quantity, "47000");
        let error = bingx.place_order(&request).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{quantity}");
    }
    assert!(sent(&server, SWAP_ORDER).is_empty());
}

/// A coin margined order counts contracts of 100 dollars.
#[tokio::test]
async fn coin_margined_sizes_are_sent_in_contracts() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    server.on("POST", COIN_ORDER, ok(json!({"orderId": 5})));
    let request = limit(COIN, "300", "47000");
    bingx.place_order(&request).await.unwrap();
    let order = &sent(&server, COIN_ORDER)[0];
    assert_eq!(order.field("symbol").as_deref(), Some("BTC-USD"));
    assert_eq!(order.field("quantity").as_deref(), Some("3"));
}

/// Issue 56: methods that did nothing answered as if they had.
#[test]
fn each_market_says_what_it_can() {
    let of = |market| {
        let bingx = BingxTrader::with_config(ExchangeConfig::new(market)).unwrap();
        Exchange::capabilities(&bingx)
    };
    let (spot, swap) = (of(MarketType::Spot), of(MarketType::Swap));
    for capability in [Capability::PlaceOrder, Capability::CancelOrder] {
        assert!(spot.has(capability) && swap.has(capability));
    }
    for capability in [
        Capability::Positions,
        Capability::SetLeverage,
        Capability::FundingRate,
    ] {
        assert!(!spot.has(capability) && swap.has(capability));
    }
    assert!(!swap.has(Capability::ConnectOrders));
}
