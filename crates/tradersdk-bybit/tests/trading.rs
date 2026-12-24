//! Orders and positions: what is sent for them.

mod common;

use common::{bybit, d, list, ok, order, position, refused, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp};

const CREATE: &str = "/v5/order/create";
const CANCEL: &str = "/v5/order/cancel";
const CANCEL_ALL: &str = "/v5/order/cancel-all";
const LEVERAGE: &str = "/v5/position/set-leverage";
const POSITIONS: &str = "/v5/position/list";

fn accept(server: &MockHttp) {
    server.on(
        "POST",
        CREATE,
        ok(json!({"orderId": "7310042", "orderLinkId": ""})),
    );
}

/// The bodies of the requests to a path.
fn sent(server: &MockHttp, path: &str) -> Vec<Value> {
    let requests = server.requests_to("POST", path);
    requests.iter().map(|request| request.json()).collect()
}

fn entry(side: PositionSide) -> EntryRequest {
    let mut entry = EntryRequest::new(SWAP, side, d("100"), 10);
    entry.take_profit_percent = Some(d("10"));
    entry.stop_loss_percent = Some(d("5"));
    entry.reference_price = Some(d("47000"));
    entry
}

#[tokio::test]
async fn an_entry_carries_its_exits() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    accept(&server);
    server.on("POST", LEVERAGE, ok(json!({})));
    let ack = bybit
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap();
    assert_eq!(ack.order_id, "7310042");
    assert_eq!(
        (ack.take_profit, ack.stop_loss),
        (ExitLeg::Attached, ExitLeg::Attached)
    );

    let writes: Vec<String> = server
        .requests()
        .into_iter()
        .filter(|request| request.method == "POST")
        .map(|request| request.path)
        .collect();
    assert_eq!(writes, [LEVERAGE, CREATE], "the leverage comes first");
    let leverage = &sent(&server, LEVERAGE)[0];
    assert_eq!(
        (&leverage["buyLeverage"], &leverage["sellLeverage"]),
        (&json!("10"), &json!("10"))
    );
    let body = &sent(&server, CREATE)[0];
    let number = |name: &str| d(body[name].as_str().unwrap());
    // 1000 USDT at 47000 are 0.02127 BTC.
    assert_eq!(number("qty"), d("0.021"));
    assert_eq!(
        (number("takeProfit"), number("stopLoss")),
        (d("51700"), d("44650"))
    );
    assert_eq!(body["tpslMode"], "Partial");
    assert_eq!(
        (&body["tpOrderType"], &body["slOrderType"]),
        (&json!("Market"), &json!("Market"))
    );
    assert_eq!(
        (&body["side"], &body["positionIdx"]),
        (&json!("Buy"), &json!(0))
    );
    assert_eq!(body["orderLinkId"], json!(ack.client_order_id));
}

#[tokio::test]
async fn an_entry_on_a_hedged_account_names_its_side() {
    for (side, index, name) in [
        (PositionSide::Long, 1, "Buy"),
        (PositionSide::Short, 2, "Sell"),
    ] {
        let (server, bybit) = bybit(MarketType::Swap).await;
        accept(&server);
        server.on("POST", LEVERAGE, ok(json!({})));
        server.on(
            "GET",
            POSITIONS,
            list(json!([position(1, "", "0"), position(2, "", "0")])),
        );
        bybit.open_position(&entry(side)).await.unwrap();
        let body = &sent(&server, CREATE)[0];
        assert_eq!(
            (&body["side"], &body["positionIdx"]),
            (&json!(name), &json!(index))
        );
    }
}

#[tokio::test]
async fn no_entry_without_its_leverage() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    accept(&server);
    server.on(
        "POST",
        LEVERAGE,
        refused(110_013, "cannot set leverage due to risk limit"),
    );
    let error = bybit
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("110013"));
    assert!(sent(&server, CREATE).is_empty());

    // This one says that the leverage is the wanted one already.
    server.on("POST", LEVERAGE, refused(110_043, "leverage not modified"));
    bybit
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap();
    assert_eq!(sent(&server, CREATE).len(), 1);
}

#[tokio::test]
async fn a_refused_entry_is_an_error() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    server.on("POST", LEVERAGE, ok(json!({})));
    let message = "TakeProfit:517000000 set for Buy position should be higher than base_price";
    server.on("POST", CREATE, refused(10001, message));
    let error = bybit
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert!(error.message().contains("base_price"), "{error}");
}

#[tokio::test]
async fn every_side_of_a_hedged_account_is_closed() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    accept(&server);
    server.on(
        "GET",
        POSITIONS,
        list(json!([position(1, "", "0"), position(2, "Sell", "0.007")])),
    );
    let closed = bybit.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(
        (closed[0].side, closed[0].quantity),
        (PositionSide::Short, d("0.007"))
    );
    let body = &sent(&server, CREATE)[0];
    assert_eq!(
        (&body["side"], &body["positionIdx"]),
        (&json!("Buy"), &json!(2))
    );
    assert_eq!(
        (&body["reduceOnly"], &body["qty"]),
        (&json!(true), &json!("0.007"))
    );
    assert_eq!(body["orderType"], "Market");

    server.on(
        "GET",
        POSITIONS,
        list(json!([
            position(1, "Buy", "0.002"),
            position(2, "Sell", "0.007")
        ])),
    );
    let closed = bybit.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 2);
    let sides: Vec<_> = sent(&server, CREATE)[1..]
        .iter()
        .map(|body| (body["side"].clone(), body["positionIdx"].clone()))
        .collect();
    assert_eq!(sides, [(json!("Sell"), json!(1)), (json!("Buy"), json!(2))]);
}

#[tokio::test]
async fn positions_are_read() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    server.on("GET", POSITIONS, list(json!([position(0, "Sell", "0.03")])));
    let positions = bybit.positions(Some(SWAP)).await.unwrap();
    let [position] = positions.as_slice() else {
        panic!("{positions:?}")
    };
    assert_eq!(
        (position.symbol.as_str(), position.side),
        (SWAP, PositionSide::Short)
    );
    assert_eq!(
        (position.quantity, position.entry_price),
        (d("0.03"), Some(d("47000")))
    );
    assert_eq!(position.unrealized_pnl, Some(d("-3.387")));
    assert_eq!(position.liquidation_price, None);
    assert_eq!(position.updated_us, Some(1_798_085_000_000_000));
    assert!(!position.hedged);
}

#[tokio::test]
async fn a_trigger_order_says_which_way_the_price_goes() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    accept(&server);
    let size = Amount::Base(d("0.01"));
    let stop = OrderRequest::stop_market(SWAP, OrderSide::Sell, size, d("45000"));
    bybit.place_order(&stop).await.unwrap();
    let body = &sent(&server, CREATE)[0];
    assert_eq!(
        (&body["triggerPrice"], &body["triggerDirection"]),
        (&json!("45000"), &json!(2))
    );
    assert_eq!(body["triggerBy"], "LastPrice");

    let (server, bybit) = common::bybit(MarketType::Spot).await;
    accept(&server);
    let stop = OrderRequest::stop_market(SPOT, OrderSide::Sell, size, d("45000"));
    bybit.place_order(&stop).await.unwrap();
    let body = &sent(&server, CREATE)[0];
    assert_eq!(
        (&body["orderFilter"], &body["triggerPrice"]),
        (&json!("StopOrder"), &json!("45000"))
    );
    for field in ["triggerDirection", "positionIdx", "reduceOnly"] {
        assert!(body[field].is_null(), "{field} is not for spot");
    }
}

#[tokio::test]
async fn exits_on_spot_are_refused_before_sending() {
    let (server, bybit) = bybit(MarketType::Spot).await;
    accept(&server);
    let mut buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Base(d("0.01")));
    buy.stop_loss = Some(ExitTrigger::market(d("45000")));
    let error = bybit.place_order(&buy).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn a_stop_order_on_spot_is_found_and_cancelled() {
    let (server, bybit) = bybit(MarketType::Spot).await;
    server.on_fn("POST", CANCEL, |request| {
        match request.field("orderFilter").as_deref() {
            Some("StopOrder") => ok(json!({"orderId": "77", "orderLinkId": ""})),
            _ => refused(170_213, "Order does not exist."),
        }
    });
    bybit
        .cancel_order(SPOT, &OrderId::Exchange("77".into()))
        .await
        .unwrap();
    assert_eq!(sent(&server, CANCEL).len(), 2);

    // Any other refusal ends the search.
    server.on("POST", CANCEL, refused(10005, "Permission denied"));
    let error = bybit
        .cancel_order(SPOT, &OrderId::Exchange("77".into()))
        .await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::PermissionDenied);
    assert_eq!(sent(&server, CANCEL).len(), 3);
}

#[tokio::test]
async fn all_orders_are_cancelled_for_both_coins() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    server.on("POST", CANCEL_ALL, ok(json!({"list": [], "success": "1"})));
    server.on("GET", "/v5/order/realtime", list(json!([])));
    bybit.cancel_all_orders(None).await.unwrap();
    let coins = |server: &MockHttp| -> Vec<Value> {
        let bodies = sent(server, CANCEL_ALL);
        bodies
            .iter()
            .map(|body| body["settleCoin"].clone())
            .collect()
    };
    assert_eq!(coins(&server), ["USDT"]);

    server.on(
        "GET",
        "/v5/order/realtime",
        list(json!([order("1", "New")])),
    );
    bybit.cancel_all_orders(None).await.unwrap();
    assert_eq!(coins(&server), ["USDT", "USDT", "USDC"]);

    bybit.cancel_all_orders(Some(SWAP)).await.unwrap();
    assert_eq!(
        sent(&server, CANCEL_ALL)[3],
        json!({"category": "linear", "symbol": "BTCUSDT"})
    );
}

#[tokio::test]
async fn an_order_is_changed() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    let path = "/v5/order/amend";
    server.on(
        "POST",
        path,
        ok(json!({"orderId": "77", "orderLinkId": ""})),
    );
    let id = OrderId::Client("mine".into());
    let (size, price) = (Some(d("0.0219")), Some(d("47000.04")));
    let changed = bybit.edit_order(SWAP, &id, size, price).await.unwrap();
    assert_eq!(changed.order_id, "77");
    assert_eq!(changed.client_order_id.as_deref(), Some("mine"));
    let expected = json!({
        "category": "linear", "symbol": "BTCUSDT", "orderLinkId": "mine",
        "qty": "0.021", "price": "47000",
    });
    assert_eq!(sent(&server, path), [expected]);
    for (size, price) in [(None, None), (Some(d("0.0001")), None)] {
        let error = bybit.edit_order(SWAP, &id, size, price).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    }
    assert_eq!(sent(&server, path).len(), 1);
}

#[tokio::test]
async fn the_position_mode_is_read_and_set() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    assert_eq!(
        bybit.position_mode(SWAP).await.unwrap(),
        PositionMode::OneWay
    );
    server.on(
        "GET",
        POSITIONS,
        list(json!([position(1, "", "0"), position(2, "", "0")])),
    );
    assert_eq!(
        bybit.position_mode(SWAP).await.unwrap(),
        PositionMode::Hedge
    );

    let path = "/v5/position/switch-mode";
    server.on(
        "POST",
        path,
        refused(110_025, "Position mode is not modified"),
    );
    bybit
        .set_position_mode(SWAP, PositionMode::Hedge)
        .await
        .unwrap();
    assert_eq!(sent(&server, path)[0]["mode"], 3);
    server.on(
        "POST",
        path,
        refused(110_024, "You have an existing position"),
    );
    let error = bybit
        .set_position_mode(SWAP, PositionMode::OneWay)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("110024"));
}

#[tokio::test]
async fn the_margin_mode_is_changed_only_when_it_differs() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    let path = "/v5/account/set-margin-mode";
    server.on(
        "GET",
        "/v5/account/info",
        ok(json!({"marginMode": "REGULAR_MARGIN"})),
    );
    server.on("POST", path, ok(json!({"reasons": []})));
    bybit
        .set_margin_mode(SWAP, MarginMode::Cross)
        .await
        .unwrap();
    assert!(sent(&server, path).is_empty());
    bybit
        .set_margin_mode(SWAP, MarginMode::Isolated)
        .await
        .unwrap();
    assert_eq!(
        sent(&server, path),
        [json!({"setMarginMode": "ISOLATED_MARGIN"})]
    );

    let reason = json!({"reasonCode": "3400045", "reasonMsg": "Equity needs to be at least 1000"});
    server.on("POST", path, ok(json!({"reasons": [reason]})));
    let error = bybit
        .set_margin_mode(SWAP, MarginMode::Isolated)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("3400045"));
}

#[tokio::test]
async fn an_order_that_ended_is_found_in_the_history() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    let id = OrderId::Exchange("7310042".into());
    server.on("GET", "/v5/order/realtime", list(json!([])));
    server.on("GET", "/v5/order/history", list(json!([])));
    let error = bybit.order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);

    let mut row = order("7310042", "PartiallyFilledCanceled");
    row["cumExecQty"] = json!("0.02");
    row["avgPrice"] = json!("46999.5");
    server.on("GET", "/v5/order/history", list(json!([row])));
    let order = bybit.order(SWAP, &id).await.unwrap();
    assert_eq!(order.status, OrderStatus::Cancelled);
    assert_eq!(
        (order.filled, order.avg_price),
        (d("0.02"), Some(d("46999.5")))
    );
    assert_eq!(
        (order.quantity, order.price),
        (Some(d("0.05")), Some(d("47000.1")))
    );
    assert_eq!(order.trigger_price, None);
    assert_eq!(order.symbol, SWAP);
    assert_eq!(order.client_order_id.as_deref(), Some("mine-7310042"));
}

#[tokio::test]
async fn a_lost_answer_keeps_the_id_of_the_order() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    server.on("POST", CREATE, Answer::Drop);
    let mut buy = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")));
    buy.client_order_id = Some("mine-1".into());
    let error = bybit.place_order(&buy).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.client_order_id(), Some("mine-1"));
    assert_eq!(sent(&server, CREATE).len(), 1);
}
