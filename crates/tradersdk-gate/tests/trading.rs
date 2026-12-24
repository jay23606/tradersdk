//! Orders and positions: what is sent for them.

mod common;

use common::{
    contract_order, d, gate, holding, on, path, refused, spot_order, INVERSE, SPOT, SWAP,
};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::traits::ExchangeTrader as Old;
use tradersdk_testkit::{Answer, MockHttp};

const FUTURES: &str = "/futures/usdt/orders";
const SPOT_ORDERS: &str = "/spot/orders";
const LEVERAGE: &str = "/futures/usdt/positions/BTC_USDT/leverage";

/// Gate answers with the order it took.
fn accept_contract(server: &MockHttp) {
    server.on_fn("POST", &path(FUTURES), |request| {
        let size = request.json()["size"].as_i64().unwrap();
        let mut row = contract_order(7_310_042, "open", size, size);
        row["text"] = request.json()["text"].clone();
        Answer::json(row)
    });
}

fn accept_spot(server: &MockHttp) {
    on(
        server,
        "POST",
        SPOT_ORDERS,
        Answer::json(spot_order("7310042", "open", "1", "1", "0")),
    );
}

/// The bodies of the orders, or of what else was sent to a path.
fn sent(server: &MockHttp, rest: &str) -> Vec<Value> {
    let requests = server.requests_to("POST", &path(rest));
    requests.iter().map(|request| request.json()).collect()
}

fn writes(server: &MockHttp) -> Vec<String> {
    let requests = server.requests();
    let writes = requests.iter().filter(|request| request.method != "GET");
    writes.map(|request| request.path.clone()).collect()
}

fn market(symbol: &str, side: OrderSide, size: &str) -> OrderRequest {
    OrderRequest::market(symbol, side, Amount::Base(d(size)))
}

#[tokio::test]
async fn a_contract_order_is_sized_in_contracts() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    for side in [OrderSide::Buy, OrderSide::Sell] {
        let ack = gate.place_order(&market(SWAP, side, "0.01")).await.unwrap();
        assert_eq!(ack.order_id, "7310042");
    }
    let sizes: Vec<Value> = sent(&server, FUTURES)
        .iter()
        .map(|b| b["size"].clone())
        .collect();
    assert_eq!(sizes, [json!(100), json!(-100)]);

    let error = gate
        .place_order(&market(SWAP, OrderSide::Buy, "0.00001"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, FUTURES).len(), 2);
}

#[tokio::test]
async fn an_inverse_order_is_sized_in_dollars() {
    let (server, gate) = gate(MarketType::Swap).await;
    let path_btc = "/futures/btc/orders";
    on(
        &server,
        "POST",
        path_btc,
        Answer::json(
            json!({"id": 1, "contract": "BTC_USD", "size": 25, "left": 25, "status": "open"}),
        ),
    );
    gate.place_order(&market(INVERSE, OrderSide::Buy, "25"))
        .await
        .unwrap();
    assert_eq!(sent(&server, path_btc)[0]["size"], 25);
}

#[tokio::test]
async fn a_spot_market_buy_sends_the_quote_amount() {
    let (server, gate) = gate(MarketType::Spot).await;
    accept_spot(&server);
    let mut row = common::recorded("spot_ticker");
    for field in ["last", "lowest_ask", "highest_bid"] {
        row[0][field] = json!("50000");
    }
    on(&server, "GET", "/spot/tickers", Answer::json(row));
    for side in [OrderSide::Buy, OrderSide::Sell] {
        gate.place_order(&market(SPOT, side, "0.01")).await.unwrap();
    }
    let bodies = sent(&server, SPOT_ORDERS);
    assert_eq!(
        (&bodies[0]["amount"], &bodies[0]["type"]),
        (&json!("500"), &json!("market"))
    );
    assert_eq!(bodies[1]["amount"], "0.01");
}

#[tokio::test]
async fn size_and_price_follow_the_steps() {
    let (server, gate) = gate(MarketType::Spot).await;
    accept_spot(&server);
    let limit = OrderRequest::limit(
        SPOT,
        OrderSide::Buy,
        Amount::Base(d("0.0123456789")),
        d("46950.123"),
    );
    gate.place_order(&limit).await.unwrap();
    let body = &sent(&server, SPOT_ORDERS)[0];
    assert_eq!(
        (&body["amount"], &body["price"]),
        (&json!("0.012345"), &json!("46950.1"))
    );
}

#[tokio::test]
async fn the_text_of_an_order_starts_with_t() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    let mut buy = market(SWAP, OrderSide::Buy, "0.01");
    gate.place_order(&buy).await.unwrap();
    buy.client_order_id = Some("mine-1".into());
    gate.place_order(&buy).await.unwrap();
    for body in sent(&server, FUTURES) {
        let text = body["text"].as_str().unwrap();
        assert!(text.starts_with("t-") && text.len() <= 30, "{text}");
    }
    assert_eq!(sent(&server, FUTURES)[1]["text"], "t-mine-1");
}

#[tokio::test]
async fn an_entry_with_an_exit_opens_nothing() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    on(&server, "POST", LEVERAGE, Answer::json(json!({})));
    let result = gate
        .execute_fast_entry(SWAP, "long", 100.0, 10, None, Some(5.0), Some(47000.0))
        .await;
    assert!(result.is_err(), "{result:?}");
    assert!(writes(&server).is_empty(), "{:?}", writes(&server));
}

#[tokio::test]
async fn an_unknown_direction_sells_nothing() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    on(&server, "POST", LEVERAGE, Answer::json(json!({})));
    let result = gate
        .execute_fast_entry(SWAP, "lnog", 100.0, 10, None, None, Some(47000.0))
        .await;
    assert!(result.is_err(), "{result:?}");
    assert!(writes(&server).is_empty());
    // "buy" is a long.
    gate.execute_fast_entry(SWAP, "buy", 100.0, 10, None, None, Some(47000.0))
        .await
        .unwrap();
    // 1000 USDT at 47000 are 212 contracts of 0.0001 BTC.
    assert_eq!(sent(&server, FUTURES)[0]["size"], 212);
}

#[tokio::test]
async fn the_leverage_is_in_the_query_and_comes_first() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    on(&server, "POST", LEVERAGE, Answer::json(json!({})));
    gate.open_position(&EntryRequest::new(SWAP, PositionSide::Long, d("100"), 10))
        .await
        .unwrap();
    assert_eq!(writes(&server), [path(LEVERAGE), path(FUTURES)]);
    let request = &server.requests_to("POST", &path(LEVERAGE))[0];
    assert_eq!(request.query, "leverage=10");

    // On cross margin the leverage is the limit of it.
    let mut cross = holding("single", 0, "0");
    cross["cross_leverage_limit"] = json!("5");
    on(
        &server,
        "GET",
        "/futures/usdt/positions/BTC_USDT",
        Answer::json(cross),
    );
    Exchange::set_leverage(&gate, SWAP, 10).await.unwrap();
    let request = server.requests_to("POST", &path(LEVERAGE));
    assert_eq!(request[1].query, "leverage=0&cross_leverage_limit=10");
}

#[tokio::test]
async fn no_entry_without_its_leverage() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    on(
        &server,
        "POST",
        LEVERAGE,
        refused(400, "INVALID_PARAM_VALUE"),
    );
    let error = Exchange::set_leverage(&gate, SWAP, 10).await.unwrap_err();
    assert_eq!(error.code(), Some("INVALID_PARAM_VALUE"));
    let result = gate
        .execute_fast_entry(SWAP, "long", 100.0, 10, None, None, Some(47000.0))
        .await;
    assert!(result.is_err(), "{result:?}");
    assert!(sent(&server, FUTURES).is_empty());
}

/// In hedge mode an order says no side: the sign of the size and `reduce_only`
/// choose it.
#[tokio::test]
async fn a_hedged_account_is_named_by_the_sign() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    on(
        &server,
        "GET",
        "/futures/usdt/accounts",
        Answer::json(common::account(true)),
    );
    for (side, position, reduce) in [
        (OrderSide::Buy, PositionSide::Long, false),
        (OrderSide::Sell, PositionSide::Short, false),
        (OrderSide::Sell, PositionSide::Long, true),
        (OrderSide::Buy, PositionSide::Short, true),
    ] {
        let mut order = market(SWAP, side, "0.01").reduce_only(reduce);
        order.position_side = Some(position);
        gate.place_order(&order).await.unwrap();
    }
    let bodies: Vec<_> = sent(&server, FUTURES)
        .iter()
        .map(|b| {
            (
                b["size"].as_i64().unwrap(),
                b["reduce_only"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        bodies,
        [(100, false), (-100, false), (-100, true), (100, true)]
    );
}

#[tokio::test]
async fn the_open_leg_of_a_hedged_account_is_closed() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    on(
        &server,
        "GET",
        "/futures/usdt/accounts",
        Answer::json(common::account(true)),
    );
    let legs = json!([
        holding("dual_long", 0, "10"),
        holding("dual_short", -70, "10")
    ]);
    on(
        &server,
        "GET",
        "/futures/usdt/positions",
        Answer::json(legs),
    );
    let closed = Exchange::close_position(&gate, SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(
        (closed[0].side, closed[0].quantity),
        (PositionSide::Short, d("0.007"))
    );
    let body = &sent(&server, FUTURES)[0];
    assert_eq!(
        (
            &body["size"],
            &body["reduce_only"],
            &body["price"],
            &body["tif"]
        ),
        (&json!(70), &json!(true), &json!("0"), &json!("ioc"))
    );
}

#[tokio::test]
async fn a_close_that_did_not_fill_is_not_reported_as_done() {
    let (server, gate) = gate(MarketType::Swap).await;
    let legs = json!([holding("single", 70, "10")]);
    on(
        &server,
        "GET",
        "/futures/usdt/positions",
        Answer::json(legs),
    );
    let mut row = contract_order(1, "ioc", -70, -70);
    row["text"] = json!("t-x");
    on(&server, "POST", FUTURES, Answer::json(row));
    let result = Old::close_position(&gate, SWAP).await.unwrap();
    assert!(!result.success, "{result:?}");
    assert_ne!(result.position_size, Some(0.0));
}

#[tokio::test]
async fn an_order_is_placed_changed_and_cancelled() {
    let (server, gate) = gate(MarketType::Swap).await;
    accept_contract(&server);
    let order = format!("{FUTURES}/7310042");
    on(
        &server,
        "GET",
        &order,
        Answer::json(contract_order(7_310_042, "open", -100, -100)),
    );
    on(&server, "PUT", &order, Answer::json(json!({})));
    let cancel = "/futures/usdt/batch_cancel_orders";
    on(
        &server,
        "POST",
        cancel,
        Answer::json(json!([{"id": "7310042", "succeeded": true}])),
    );

    let limit = OrderRequest::limit(SWAP, OrderSide::Sell, Amount::Base(d("0.01")), d("50000"));
    let id = OrderId::Exchange(gate.place_order(&limit).await.unwrap().order_id);
    gate.edit_order(SWAP, &id, Some(d("0.02")), Some(d("50000.04")))
        .await
        .unwrap();
    Exchange::cancel_order(&gate, SWAP, &id).await.unwrap();

    let changed = &server.requests_to("PUT", &path(&order))[0];
    assert_eq!(changed.json(), json!({"size": -200, "price": "50000"}));
    assert_eq!(sent(&server, cancel), [json!(["7310042"])]);
}

#[tokio::test]
async fn a_spot_order_changes_its_size_or_its_price() {
    let (server, gate) = gate(MarketType::Spot).await;
    let amend = "/spot/amend_batch_orders";
    on(
        &server,
        "POST",
        amend,
        Answer::json(json!([{
            "succeeded": true, "order_id": "31", "id": "31", "text": "t-mine",
            "update_time_ms": 1_798_106_480_335_i64,
        }])),
    );
    let id = OrderId::Client("mine".into());
    let changed = gate.edit_order(SPOT, &id, None, Some(d("47000.04"))).await;
    let changed = changed.unwrap();
    assert_eq!(changed.order_id, "31");
    assert_eq!(changed.client_order_id.as_deref(), Some("t-mine"));
    assert_eq!(changed.ts_us, Some(1_798_106_480_335_000));
    assert_eq!(
        sent(&server, amend),
        [json!([{"order_id": "t-mine", "currency_pair": "BTC_USDT", "price": "47000"}])]
    );
    for (size, price) in [(None, None), (Some(d("1")), Some(d("1")))] {
        let error = gate.edit_order(SPOT, &id, size, price).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    }
    assert_eq!(sent(&server, amend).len(), 1);
}

#[tokio::test]
async fn a_lost_answer_leaves_the_outcome_unknown() {
    let (server, gate) = gate(MarketType::Swap).await;
    on(&server, "POST", FUTURES, Answer::Drop);
    on(
        &server,
        "POST",
        "/futures/usdt/batch_cancel_orders",
        Answer::Drop,
    );
    let mut buy = market(SWAP, OrderSide::Buy, "0.01");
    buy.client_order_id = Some("mine-1".into());
    let error = gate.place_order(&buy).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.client_order_id(), Some("t-mine-1"));
    let id = OrderId::Exchange("1".into());
    let error = Exchange::cancel_order(&gate, SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
}

#[tokio::test]
async fn spot_orders_say_what_was_filled() {
    let (server, gate) = gate(MarketType::Spot).await;
    let id = OrderId::Exchange("1".into());
    for (how, left, filled, status) in [
        ("open", "0.5", "0", OrderStatus::New),
        ("open", "0.3", "0.2", OrderStatus::PartiallyFilled),
        ("cancelled", "0.3", "0.2", OrderStatus::Cancelled),
        ("closed", "0", "0.5", OrderStatus::Filled),
    ] {
        let mut row = spot_order("1", how, "0.5", left, filled);
        row["filled_total"] = json!("9999");
        on(&server, "GET", "/spot/orders/1", Answer::json(row));
        let order = gate.order(SPOT, &id).await.unwrap();
        assert_eq!(
            (order.status, order.filled, order.remaining()),
            (status, d(filled), Some(d(left))),
            "{how}"
        );
    }
}

#[tokio::test]
async fn contract_orders_say_what_was_filled() {
    let (server, gate) = gate(MarketType::Swap).await;
    let id = OrderId::Exchange("1".into());
    for (how, left, status, filled) in [
        ("filled", 0, OrderStatus::Filled, "0.01"),
        ("ioc", -100, OrderStatus::Cancelled, "0"),
        ("open", -40, OrderStatus::PartiallyFilled, "0.006"),
    ] {
        let mut row = contract_order(1, how, -100, left);
        row["tif"] = json!("ioc");
        row["is_reduce_only"] = json!(true);
        on(&server, "GET", "/futures/usdt/orders/1", Answer::json(row));
        let order = gate.order(SWAP, &id).await.unwrap();
        assert_eq!(
            (order.status, order.filled, order.side),
            (status, d(filled), OrderSide::Sell),
            "{how}"
        );
        assert_eq!(order.quantity, Some(d("0.01")));
        assert_eq!(order.time_in_force, Some(TimeInForce::IOC));
        assert!(order.reduce_only);
    }
}

/// Open orders of one contract, given out as Gate does it.
#[tokio::test]
async fn open_orders_are_read_past_a_page() {
    let (server, gate) = gate(MarketType::Swap).await;
    server.on_fn("GET", &path(FUTURES), |request| {
        let number = |name: &str| request.field(name).unwrap().parse::<i64>().unwrap();
        let (offset, limit) = (number("offset"), number("limit"));
        let rows: Vec<Value> = (offset..(offset + limit).min(200))
            .map(|id| contract_order(id, "open", 1, 1))
            .collect();
        Answer::json(json!(rows))
    });
    let orders = gate.open_orders(Some(SWAP)).await.unwrap();
    assert_eq!(orders.len(), 200);
    assert_eq!(server.requests_to("GET", &path(FUTURES)).len(), 3);
}

#[tokio::test]
async fn contracts_of_a_contract_are_cancelled_one_by_one() {
    let (server, gate) = gate(MarketType::Swap).await;
    on(&server, "DELETE", FUTURES, Answer::json(json!([])));
    gate.cancel_all_orders(Some(SWAP)).await.unwrap();
    let request = &server.requests_to("DELETE", &path(FUTURES))[0];
    assert_eq!(request.query, "contract=BTC_USDT");
}

#[tokio::test]
async fn the_position_mode_is_read_and_set() {
    let (server, gate) = gate(MarketType::Swap).await;
    let dual = "/futures/usdt/dual_mode";
    on(&server, "POST", dual, Answer::json(common::account(true)));
    assert_eq!(
        gate.position_mode(SWAP).await.unwrap(),
        PositionMode::OneWay
    );
    gate.set_position_mode(SWAP, PositionMode::OneWay)
        .await
        .unwrap();
    assert!(writes(&server).is_empty());
    gate.set_position_mode(SWAP, PositionMode::Hedge)
        .await
        .unwrap();
    assert_eq!(
        server.requests_to("POST", &path(dual))[0].query,
        "dual_mode=true"
    );
}

#[tokio::test]
async fn the_margin_mode_is_changed_only_when_it_differs() {
    let (server, gate) = gate(MarketType::Swap).await;
    let mode = "/futures/usdt/positions/cross_mode";
    on(&server, "POST", mode, Answer::json(json!({})));
    gate.set_margin_mode(SWAP, MarginMode::Isolated)
        .await
        .unwrap();
    assert!(writes(&server).is_empty());
    gate.set_margin_mode(SWAP, MarginMode::Cross).await.unwrap();
    assert_eq!(
        sent(&server, mode),
        [json!({"contract": "BTC_USDT", "mode": "CROSS"})]
    );
}
