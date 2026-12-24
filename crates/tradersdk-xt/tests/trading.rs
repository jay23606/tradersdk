//! Orders and positions: what goes to XT and what is made of its answers.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::{
    Amount, Capability, EntryRequest, ErrorKind, Exchange, ExitTrigger, Interval, MarketType,
    OrderId, OrderRequest, OrderSide, OrderStatus, PositionSide, TriggerBy,
};
use tradersdk_core::models::TimeInForce;
use tradersdk_testkit::{Answer, MockHttp, Request};
use tradersdk_xt::XtTrader;

const POSITIONS: &str = "/future/user/v1/position";
const LEVERAGE: &str = "/future/user/v1/position/adjust-leverage";

fn sent(server: &MockHttp, path: &str) -> Vec<Value> {
    server
        .requests_to("POST", path)
        .iter()
        .map(Request::json)
        .collect()
}

async fn swap() -> (MockHttp, XtTrader) {
    let (server, xt) = xt(MarketType::Swap).await;
    server.on("POST", CREATE, ok(json!("559212345678901234")));
    (server, xt)
}

async fn spot() -> (MockHttp, XtTrader) {
    let (server, xt) = xt(MarketType::Spot).await;
    server.on(
        "POST",
        SPOT_ORDER,
        spot_ok(json!({"orderId": "6216559590087220004"})),
    );
    (server, xt)
}

fn limit(symbol: &str, side: OrderSide, coins: &str, price: &str) -> OrderRequest {
    OrderRequest::limit(symbol, side, Amount::Base(d(coins)), d(price))
}

/// The create answer carries the id as a string; every call takes it.
#[tokio::test]
async fn a_string_order_id_names_the_order_everywhere() {
    let (server, xt) = swap().await;
    let ack = xt
        .place_order(&limit(SWAP, OrderSide::Buy, "0.004", "47000.1"))
        .await
        .unwrap();
    assert_eq!(ack.order_id, "559212345678901234");
    let id = OrderId::Exchange(ack.order_id.clone());
    server.on("GET", DETAIL, ok(order(&ack.order_id, "NEW")));
    server.on("POST", UPDATE, ok(json!(true)));
    server.on("POST", CANCEL, ok(json!(ack.order_id)));
    assert_eq!(xt.order(SWAP, &id).await.unwrap().order_id, ack.order_id);
    let edit = xt
        .edit_order(SWAP, &id, None, Some(d("47001")))
        .await
        .unwrap();
    assert_eq!(edit.order_id, ack.order_id);
    xt.cancel_order(SWAP, &id).await.unwrap();
    for path in [UPDATE, CANCEL] {
        assert_eq!(sent(&server, path)[0]["orderId"], json!(ack.order_id));
    }
}

#[tokio::test]
async fn the_size_is_in_contracts_of_each_instrument() {
    for (symbol, coins, price, contracts) in [
        (SWAP, "0.0042", "47000.1", "42"),
        ("XT/USDT:USDT", "3", "2.5", "3"),
        ("1000BTT/USDT:USDT", "70000", "0.0001234", "70"),
    ] {
        let (server, xt) = swap().await;
        xt.place_order(&limit(symbol, OrderSide::Buy, coins, price))
            .await
            .unwrap();
        let body = &sent(&server, CREATE)[0];
        assert_eq!(body["origQty"], contracts, "{symbol}");
        assert_eq!(body["price"], price, "{symbol}");
    }
}

/// A new size is given in coins and sent in contracts.
#[tokio::test]
async fn an_edited_size_is_sent_in_contracts() {
    let (server, xt) = swap().await;
    let id = OrderId::Exchange("559212345678901234".to_string());
    server.on("GET", DETAIL, ok(order("559212345678901234", "NEW")));
    server.on("POST", UPDATE, ok(json!(true)));
    xt.edit_order(SWAP, &id, Some(d("0.007")), None)
        .await
        .unwrap();
    assert_eq!(sent(&server, UPDATE)[0]["origQty"], "70");
}

/// Every documented state of an order, so that a finished one never stays open.
#[tokio::test]
async fn every_state_of_an_order_is_known() {
    for (state, status) in [
        ("NEW", OrderStatus::New),
        ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
        ("FILLED", OrderStatus::Filled),
        ("CANCELED", OrderStatus::Cancelled),
        ("PARTIALLY_CANCELED", OrderStatus::Cancelled),
        ("USER_REVOCATION", OrderStatus::Cancelled),
        ("PLATFORM_REVOCATION", OrderStatus::Cancelled),
        ("REJECTED", OrderStatus::Rejected),
        ("DELEGATION_FAILED", OrderStatus::Rejected),
        ("EXPIRED", OrderStatus::Expired),
    ] {
        let (server, xt) = swap().await;
        server.on("GET", DETAIL, ok(order("1", state)));
        let id = OrderId::Exchange("1".to_string());
        assert_eq!(xt.order(SWAP, &id).await.unwrap().status, status, "{state}");
    }
}

/// Size and price are cut to the steps of the instrument before they are sent.
#[tokio::test]
async fn values_follow_the_precision_of_the_symbol() {
    let (server, xt) = swap().await;
    xt.place_order(&limit(SWAP, OrderSide::Buy, "0.00429", "47000.19"))
        .await
        .unwrap();
    assert_eq!(sent(&server, CREATE)[0]["origQty"], "42");
    assert_eq!(sent(&server, CREATE)[0]["price"], "47000.1");

    let (server, xt) = spot().await;
    xt.place_order(&limit(SPOT, OrderSide::Buy, "0.012345678", "47000.129"))
        .await
        .unwrap();
    let body = &sent(&server, SPOT_ORDER)[0];
    assert_eq!(body["quantity"], "0.01234");
    assert_eq!(body["price"], "47000.12");
}

#[tokio::test]
async fn a_reducing_sell_names_the_long() {
    let (server, xt) = swap().await;
    for side in [OrderSide::Sell, OrderSide::Buy] {
        let request = OrderRequest::market(SWAP, side, Amount::Base(d("0.004"))).reduce_only(true);
        xt.place_order(&request).await.unwrap();
    }
    let bodies = sent(&server, CREATE);
    assert_eq!(bodies[0]["positionSide"], "LONG");
    assert_eq!(bodies[0]["orderSide"], "SELL");
    assert_eq!(bodies[1]["positionSide"], "SHORT");
}

#[tokio::test]
async fn closing_sends_an_order_for_each_side() {
    let (server, xt) = swap().await;
    server.on(
        "GET",
        POSITIONS,
        ok(json!([position("LONG", 40), position("SHORT", 30)])),
    );
    let positions = xt.positions(Some(SWAP)).await.unwrap();
    assert_eq!(positions.len(), 2);
    assert_eq!(positions[0].quantity, d("0.004"));
    assert_eq!(positions[1].side, PositionSide::Short);

    let closed = xt.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 2);
    assert!(closed.iter().all(|close| close.result.is_ok()));
    let bodies = sent(&server, CREATE);
    assert_eq!(bodies.len(), 2);
    for (body, side, position, contracts) in [
        (&bodies[0], "SELL", "LONG", "40"),
        (&bodies[1], "BUY", "SHORT", "30"),
    ] {
        assert_eq!(body["orderSide"], side);
        assert_eq!(body["positionSide"], position);
        assert_eq!(body["origQty"], contracts);
        assert_eq!(body["orderType"], "MARKET");
    }
}

/// A failed read of the positions is an error, never "nothing to close".
#[tokio::test]
async fn a_failed_position_read_fails_the_close() {
    for answer in [
        refused("AUTH_103", "signature error"),
        ok(json!(null)),
        Answer::text(500, "oops"),
    ] {
        let (server, xt) = swap().await;
        server.on("GET", POSITIONS, answer.clone());
        let error = xt.close_position(SWAP, None).await.unwrap_err();
        assert_ne!(error.kind(), ErrorKind::PositionNotFound, "{answer:?}");
        assert!(sent(&server, CREATE).is_empty());
    }
}

#[tokio::test]
async fn an_unknown_direction_is_not_a_short() {
    let (server, xt) = swap().await;
    server.on("GET", POSITIONS, ok(json!([position("BOTH", 40)])));
    assert!(xt.positions(Some(SWAP)).await.is_err());
    assert!(xt.close_position(SWAP, None).await.is_err());
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn exits_travel_with_the_order_or_it_is_not_sent() {
    let (server, xt) = swap().await;
    let request = limit(SWAP, OrderSide::Buy, "0.004", "47000.1")
        .take_profit(ExitTrigger::market(d("50000")))
        .stop_loss(ExitTrigger::market(d("45000")));
    xt.place_order(&request).await.unwrap();
    let body = &sent(&server, CREATE)[0];
    assert_eq!(body["triggerProfitPrice"], "50000");
    assert_eq!(body["triggerStopPrice"], "45000");

    let mut marked = request.clone();
    marked.stop_loss.as_mut().unwrap().trigger_by = Some(TriggerBy::Mark);
    let mut limited = request.clone();
    limited.take_profit.as_mut().unwrap().order_price = Some(d("50001"));
    for request in [marked, limited] {
        assert!(xt.place_order(&request).await.is_err());
    }
    assert_eq!(sent(&server, CREATE).len(), 1);

    let (server, xt) = spot().await;
    let request =
        limit(SPOT, OrderSide::Buy, "0.05", "47000.1").stop_loss(ExitTrigger::market(d("45000")));
    assert!(xt.place_order(&request).await.is_err());
    assert!(sent(&server, SPOT_ORDER).is_empty());
}

#[tokio::test]
async fn a_refused_leverage_sends_no_order() {
    let (server, xt) = swap().await;
    server.on("POST", LEVERAGE, refused("exceed_max_leverage", "too high"));
    for side in [PositionSide::Long, PositionSide::Short] {
        let entry = EntryRequest::new(SWAP, side, d("1"), 200);
        assert!(xt.open_position(&entry).await.is_err());
    }
    assert!(sent(&server, CREATE).is_empty());

    // Both sides of the hedged account get the leverage.
    server.on("POST", LEVERAGE, ok(json!(true)));
    let entry = EntryRequest::new(SWAP, PositionSide::Short, d("40"), 5);
    xt.open_position(&entry).await.unwrap();
    let sides: Vec<Value> = sent(&server, LEVERAGE)
        .iter()
        .rev()
        .take(2)
        .map(|body| body["positionSide"].clone())
        .collect();
    assert!(sides.contains(&json!("LONG")) && sides.contains(&json!("SHORT")));
    let body = &sent(&server, CREATE)[0];
    assert_eq!(body["orderSide"], "SELL");
    assert_eq!(body["positionSide"], "SHORT");
}

#[tokio::test]
async fn spot_orders_carry_what_xt_requires() {
    let (server, xt) = spot().await;
    let spend = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("100")));
    let sell = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.002")));
    let rest = limit(SPOT, OrderSide::Buy, "0.002", "47000.1");
    let spend_gtc = spend.clone().time_in_force(TimeInForce::GTC);
    let spend_fok = spend.clone().time_in_force(TimeInForce::FOK);
    for request in [spend, sell, rest, spend_gtc, spend_fok] {
        xt.place_order(&request).await.unwrap();
    }
    let bodies = sent(&server, SPOT_ORDER);
    assert!(bodies.iter().all(|body| body["bizType"] == "SPOT"));
    assert_eq!(bodies[0]["type"], "MARKET");
    assert_eq!(bodies[0]["quoteQty"], "100");
    assert!(bodies[0].get("quantity").is_none());
    assert_eq!(bodies[0]["timeInForce"], "IOC");
    assert_eq!(bodies[1]["quantity"], "0.002");
    assert!(bodies[1].get("quoteQty").is_none());
    assert_eq!(bodies[2]["type"], "LIMIT");
    assert_eq!(bodies[2]["timeInForce"], "GTC");
    assert_eq!(bodies[3]["timeInForce"], "IOC");
    assert_eq!(bodies[4]["timeInForce"], "FOK");
}

/// The order of the documentation of `/future/trade/v1/order/detail`: the
/// state is in `state`, the sizes are in contracts.
#[tokio::test]
async fn a_contract_order_is_read_in_coins() {
    let (server, xt) = swap().await;
    let mut row = order("7310042", "PARTIALLY_FILLED");
    row["executedQty"] = json!("15");
    row["avgPrice"] = json!("47000");
    server.on("GET", DETAIL, ok(row));
    let order = xt
        .order(SWAP, &OrderId::Exchange("7310042".into()))
        .await
        .unwrap();
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(order.raw_status, "PARTIALLY_FILLED");
    assert_eq!(order.quantity, Some(d("0.004")));
    assert_eq!(order.filled, d("0.0015"));
}

/// A market buy is ordered in money: what was bought is `tradeBase`.
#[tokio::test]
async fn a_spot_market_buy_is_filled_in_coins() {
    let (server, xt) = spot().await;
    let mut row = spot_order("7310042", "FILLED");
    row["type"] = json!("MARKET");
    row["price"] = json!(null);
    row["origQty"] = json!(null);
    row["origQuoteQty"] = json!("100");
    row["executedQty"] = json!("0");
    row["tradeBase"] = json!("0.00207");
    row["tradeQuote"] = json!("99.86");
    row["avgPrice"] = json!("48241.5");
    server.on("GET", "/v4/order/*", spot_ok(row));
    let order = xt
        .order(SPOT, &OrderId::Exchange("7310042".into()))
        .await
        .unwrap();
    assert_eq!(order.filled, d("0.00207"));
    assert_eq!(order.avg_price, Some(d("48241.5")));
}

#[tokio::test]
async fn a_refusal_shows_the_code_and_the_client_id() {
    let (server, xt) = swap().await;
    server.on("POST", CREATE, refused("invalid_price", "bad price"));
    let request = limit(SWAP, OrderSide::Buy, "0.004", "47000.1").client_order_id("mine1234");
    let error = xt.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(error.code(), Some("invalid_price"));
    assert_eq!(error.client_order_id(), Some("mine1234"));
    assert_eq!(sent(&server, CREATE)[0]["clientOrderId"], "mine1234");

    // A code nobody knows is not a missing key.
    let unknown = refused("something_new", "?").with_status(400);
    server.on("POST", CREATE, unknown);
    let error = xt.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exchange);
    assert_eq!(error.code(), Some("something_new"));
}

/// XT cancels by its own id only.
#[tokio::test]
async fn a_cancel_by_client_id_looks_the_order_up() {
    let (server, xt) = swap().await;
    server.on("GET", LIST, ok(page(vec![order("7310042", "NEW")])));
    server.on("POST", CANCEL, ok(json!("7310042")));
    xt.cancel_order(SWAP, &OrderId::Client("7310043".into()))
        .await
        .unwrap();
    assert_eq!(sent(&server, CANCEL)[0]["orderId"], "7310042");

    server.on("GET", LIST, ok(page(vec![])));
    let error = xt
        .cancel_order(SWAP, &OrderId::Client("nothere".into()))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
    assert_eq!(sent(&server, CANCEL).len(), 1);
}

#[tokio::test]
async fn too_many_requests_and_a_dropped_connection_are_typed() {
    let id = OrderId::Exchange("7310042".into());
    let (server, xt) = swap().await;
    server.on("GET", DETAIL, Answer::text(429, "slow down"));
    let error = xt.order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);

    server.on("GET", DETAIL, Answer::Drop);
    let error = xt.order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Network);
}

#[tokio::test]
async fn there_is_no_open_interest_history_and_no_test_network() {
    let (server, xt) = swap().await;
    assert!(!xt.capabilities().has(Capability::OpenInterestHistory));
    let error = xt
        .open_interest_history(SWAP, Interval::H1, None, 10)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(server.requests().is_empty());

    let config = tradersdk_core::exchange::ExchangeConfig::new(MarketType::Swap).testnet(true);
    assert!(XtTrader::with_config(config).is_err());
}
