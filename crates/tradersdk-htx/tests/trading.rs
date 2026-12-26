//! Orders and positions: what is sent for them.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp};

const CREATE: &str = "/v5/trade/order";
const LEVER: &str = "/v5/position/lever";
const POSITIONS: &str = "/v5/trade/position/opens";
const SPOT_CREATE: &str = "/v1/order/orders/place";
const INVERSE_CREATE: &str = "/swap-api/v1/swap_order";

fn accept(server: &MockHttp) {
    server.on(
        "POST",
        CREATE,
        v5(json!({"order_id": "7310042", "client_order_id": ""})),
    );
    server.on("POST", LEVER, v5(json!({})));
}

/// The bodies of the requests to a path.
fn sent(server: &MockHttp, path: &str) -> Vec<Value> {
    let requests = server.requests_to("POST", path);
    requests.iter().map(|request| request.json()).collect()
}

fn hedged(server: &MockHttp) {
    server.on(
        "GET",
        "/v5/position/mode",
        v5(json!({"position_mode": "dual_side"})),
    );
}

fn position(position_side: &str, direction: &str, volume: &str) -> Value {
    json!({
        "contract_code": "BTC-USDT", "position_side": position_side, "direction": direction,
        "volume": volume, "open_avg_price": "47000", "mark_price": "47100", "lever_rate": "5",
        "margin_mode": "cross", "margin": "9.4", "profit_unreal": "0.7",
        "updated_time": "1798126000000",
    })
}

fn entry(side: PositionSide) -> EntryRequest {
    let mut entry = EntryRequest::new(SWAP, side, d("100"), 5);
    entry.take_profit_percent = Some(d("10"));
    entry.stop_loss_percent = Some(d("5"));
    entry.reference_price = Some(d("47000"));
    entry
}

fn market(symbol: &str, side: OrderSide, size: &str) -> OrderRequest {
    OrderRequest::market(symbol, side, Amount::Base(d(size)))
}

#[tokio::test]
async fn a_spot_market_buy_says_what_to_spend_and_a_sell_how_much() {
    let (server, htx) = htx(MarketType::Spot).await;
    server.on("POST", SPOT_CREATE, ok(json!("7310042")));
    let buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("25")));
    htx.place_order(&buy).await.unwrap();
    let sell = market(SPOT, OrderSide::Sell, "0.00212345678");
    htx.place_order(&sell).await.unwrap();
    let bodies = sent(&server, SPOT_CREATE);
    assert_eq!(
        (&bodies[0]["type"], &bodies[0]["amount"]),
        (&json!("buy-market"), &json!("25"))
    );
    // Cut to the six digits of BTC/USDT.
    assert_eq!(
        (&bodies[1]["type"], &bodies[1]["amount"]),
        (&json!("sell-market"), &json!("0.002123"))
    );
}

#[tokio::test]
async fn a_contract_order_is_sized_in_contracts() {
    let (server, htx) = htx(MarketType::Swap).await;
    accept(&server);
    htx.place_order(&market(SWAP, OrderSide::Buy, "0.01"))
        .await
        .unwrap();
    htx.place_order(&market("DOGE/USDT:USDT", OrderSide::Buy, "1000"))
        .await
        .unwrap();
    let bodies = sent(&server, CREATE);
    assert_eq!(bodies[0]["volume"], "10");
    assert_eq!(bodies[1]["volume"], "10");
    assert_eq!(bodies[1]["contract_code"], "DOGE-USDT");
    // A market order does not rest in the book.
    assert_eq!(
        (&bodies[0]["type"], &bodies[0]["time_in_force"]),
        (&json!("market"), &json!("ioc"))
    );
    assert_eq!(bodies[0]["margin_mode"], "cross");

    let small = htx
        .place_order(&market(SWAP, OrderSide::Buy, "0.0001"))
        .await;
    assert_eq!(small.unwrap_err().kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, CREATE).len(), 2);
}

#[tokio::test]
async fn an_entry_sets_the_leverage_and_carries_its_exits() {
    for (side, word, profit, loss) in [
        (PositionSide::Long, "buy", "51700", "44650"),
        (PositionSide::Short, "sell", "42300", "49350"),
    ] {
        let (server, htx) = htx(MarketType::Swap).await;
        accept(&server);
        let ack = htx.open_position(&entry(side)).await.unwrap();
        assert_eq!(
            (ack.take_profit, ack.stop_loss),
            (ExitLeg::Attached, ExitLeg::Attached)
        );
        let lever = &sent(&server, LEVER)[0];
        assert_eq!(
            (&lever["lever_rate"], &lever["margin_mode"]),
            (&json!("5"), &json!("cross"))
        );
        let body = &sent(&server, CREATE)[0];
        assert_eq!(body["side"], word);
        // 500 USDT at 47000 are 0.010638 BTC.
        assert_eq!(body["volume"], "10");
        let price = |name: &str| d(body[name].as_str().unwrap());
        assert_eq!(price("tp_trigger_price"), d(profit));
        assert_eq!(price("sl_trigger_price"), d(loss));
        assert_eq!(
            (&body["tp_type"], &body["sl_type"]),
            (&json!("market"), &json!("market"))
        );
    }
}

#[tokio::test]
async fn no_entry_without_its_leverage() {
    let (server, htx) = htx(MarketType::Swap).await;
    accept(&server);
    server.on("POST", LEVER, v5_refused(1038, "Lever rate is wrong."));
    let error = htx
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("1038"));
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn exits_on_spot_are_refused_before_sending() {
    let (server, htx) = htx(MarketType::Spot).await;
    server.on("POST", SPOT_CREATE, ok(json!("7310042")));
    let mut buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("25")));
    buy.stop_loss = Some(ExitTrigger::market(d("45000")));
    let error = htx.place_order(&buy).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(sent(&server, SPOT_CREATE).is_empty());
}

#[tokio::test]
async fn an_entry_is_closed_by_the_position_it_opened() {
    let (server, htx) = htx(MarketType::Swap).await;
    accept(&server);
    htx.open_position(&entry(PositionSide::Long)).await.unwrap();
    server.on("GET", POSITIONS, v5(json!([position("both", "buy", "10")])));
    let closed = htx.close_position("BTCUSDT", None).await.unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(
        (closed[0].side, closed[0].quantity),
        (PositionSide::Long, d("0.01"))
    );
    let body = &sent(&server, CREATE)[1];
    assert_eq!(
        (&body["contract_code"], &body["side"], &body["volume"]),
        (&json!("BTC-USDT"), &json!("sell"), &json!("10"))
    );
    assert_eq!(body["reduce_only"], 1);
    assert_eq!(body["margin_mode"], "cross");
    assert!(body["position_side"].is_null());
}

#[tokio::test]
async fn both_sides_are_closed_and_a_refused_one_is_seen() {
    let (server, htx) = htx(MarketType::Swap).await;
    hedged(&server);
    server.on(
        "GET",
        POSITIONS,
        v5(json!([
            position("long", "buy", "10"),
            position("short", "sell", "20")
        ])),
    );
    server.on_each(
        "POST",
        CREATE,
        vec![
            v5(json!({"order_id": "7310042", "client_order_id": ""})),
            v5_refused(1048, "Insufficient close amount available."),
        ],
    );
    let closed = htx.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 2);
    assert!(closed[0].result.is_ok());
    assert_eq!(closed[1].result.as_ref().unwrap_err().code(), Some("1048"));
    let bodies = sent(&server, CREATE);
    let legs: Vec<_> = bodies
        .iter()
        .map(|body| {
            (
                body["side"].clone(),
                body["position_side"].clone(),
                body["volume"].clone(),
            )
        })
        .collect();
    assert_eq!(
        legs,
        [
            (json!("sell"), json!("long"), json!("10")),
            (json!("buy"), json!("short"), json!("20")),
        ]
    );
}

#[tokio::test]
async fn reducing_orders_say_so_in_both_position_modes() {
    for dual in [false, true] {
        let (server, htx) = htx(MarketType::Swap).await;
        accept(&server);
        let mut order = market(SWAP, OrderSide::Sell, "0.01").reduce_only(true);
        if dual {
            hedged(&server);
            order.position_side = Some(PositionSide::Long);
        }
        htx.place_order(&order).await.unwrap();
        let body = &sent(&server, CREATE)[0];
        assert_eq!(body["reduce_only"], 1);
        assert_eq!(
            body["position_side"],
            if dual { json!("long") } else { Value::Null }
        );
    }
}

#[tokio::test]
async fn an_order_that_filled_in_part_says_so() {
    let (server, htx) = htx(MarketType::Swap).await;
    let mut row = linear_order("7310042", "partially_canceled");
    row["type"] = json!("market");
    row["trade_volume"] = json!("4");
    row["trade_avg_price"] = json!("47001");
    server.on("GET", CREATE, v5(row));
    let id = OrderId::Exchange("7310042".into());
    let order = htx.order(SWAP, &id).await.unwrap();
    assert_eq!(order.status, OrderStatus::Cancelled);
    assert_eq!(
        (order.filled, order.quantity),
        (d("0.004"), Some(d("0.05")))
    );
}

#[tokio::test]
async fn a_cancel_that_failed_is_an_error() {
    let (server, htx) = htx(MarketType::Spot).await;
    server.on(
        "POST",
        "/v1/order/orders/batchcancel",
        ok(json!({"success": [], "failed": [{
            "order-id": "7310042", "err-code": "order-orderstate-error",
            "err-msg": "Incorrect order state",
        }]})),
    );
    let id = OrderId::Exchange("7310042".into());
    let error = htx.cancel_order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.code(), Some("order-orderstate-error"));

    let (server, htx) = common::htx(MarketType::Swap).await;
    server.on(
        "POST",
        "/swap-api/v1/swap_cancel",
        ok(json!({"successes": "", "errors": [{
            "order_id": "7310042", "err_code": 1071, "err_msg": "Repeated withdraw.",
        }]})),
    );
    let error = htx.cancel_order(INVERSE, &id).await.unwrap_err();
    assert_eq!(error.code(), Some("1071"));
}

#[tokio::test]
async fn a_cancel_names_the_contract_as_htx_does() {
    let (server, htx) = htx(MarketType::Swap).await;
    server.on(
        "POST",
        "/v5/trade/cancel_order",
        v5(json!({"order_id": "7310042"})),
    );
    htx.cancel_order("BTCUSDT", &OrderId::Exchange("7310042".into()))
        .await
        .unwrap();
    let body = &sent(&server, "/v5/trade/cancel_order")[0];
    assert_eq!(body["contract_code"], "BTC-USDT");
    assert_eq!(body["order_id"], "7310042");
}

#[tokio::test]
async fn an_order_with_a_lost_answer_keeps_its_id() {
    let (server, htx) = htx(MarketType::Swap).await;
    server.on("POST", CREATE, Answer::Drop);
    let order = market(SWAP, OrderSide::Buy, "0.01").client_order_id("7310043");
    let error = htx.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.client_order_id(), Some("7310043"));
    let bodies = sent(&server, CREATE);
    assert_eq!(bodies.len(), 1, "it is not sent again");
    assert_eq!(bodies[0]["client_order_id"], "7310043");
}

/// The leverage of a coin margined contract is a field of the order, that of a
/// USDT margined one is a setting.
#[tokio::test]
async fn only_a_coin_margined_order_names_its_leverage() {
    let (server, htx) = htx(MarketType::Swap).await;
    let id = json!({"order_id": 7_310_042, "order_id_str": "7310042"});
    server.on("POST", INVERSE_CREATE, ok(id));
    let order = market(INVERSE, OrderSide::Buy, "500").leverage(3);
    // The account is not asked: it has no answer here.
    htx.place_order(&order).await.unwrap();
    assert_eq!(sent(&server, INVERSE_CREATE)[0]["lever_rate"], 3);

    let order = market(SWAP, OrderSide::Buy, "0.01").leverage(3);
    let error = htx.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported, "{error}");
    assert!(error.message().contains("set_leverage"), "{error}");
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn a_coin_margined_order_is_sized_in_dollars() {
    let (server, htx) = htx(MarketType::Swap).await;
    server.on(
        "POST",
        "/swap-api/v1/swap_account_info",
        ok(
            json!([{"symbol": "BTC", "contract_code": "BTC-USD", "lever_rate": 5,
            "margin_balance": 1.0, "margin_available": 1.0}]),
        ),
    );
    server.on(
        "POST",
        INVERSE_CREATE,
        ok(json!({"order_id": 7_310_042, "order_id_str": "7310042"})),
    );
    let mut order = market(INVERSE, OrderSide::Buy, "500");
    order.stop_loss = Some(ExitTrigger::market(d("45000")));
    let ack = htx.place_order(&order).await.unwrap();
    assert_eq!(ack.order_id, "7310042");
    let body = &sent(&server, INVERSE_CREATE)[0];
    assert_eq!(
        (&body["volume"], &body["direction"], &body["offset"]),
        (&json!(5), &json!("buy"), &json!("open"))
    );
    assert_eq!(
        (&body["lever_rate"], &body["order_price_type"]),
        (&json!(5), &json!("optimal_20_ioc"))
    );
    assert_eq!(body["sl_trigger_price"], "45000");
}
