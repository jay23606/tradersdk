//! Orders, and what bitFlyer does that could cost money.

mod common;

use common::*;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp};

fn limit(symbol: &str) -> OrderRequest {
    let amount = Amount::Base(d("0.01"));
    OrderRequest::limit(symbol, OrderSide::Buy, amount, d("7000000"))
}

fn accepted() -> Answer {
    Answer::json(json!({"child_order_acceptance_id": "JRF20261224-000000-000001"}))
}

#[tokio::test]
async fn an_order_is_sent_as_documented() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    server.on("POST", SEND, accepted());
    let request = limit(SPOT).time_in_force(TimeInForce::FOK);
    let ack = trader.place_order(&request).await.unwrap();
    assert_eq!(ack.order_id, "JRF20261224-000000-000001");
    assert_eq!(ack.client_order_id, None);
    assert_eq!(
        server.requests_to("POST", SEND)[0].json(),
        json!({"product_code": "BTC_JPY", "child_order_type": "LIMIT", "side": "BUY",
            "price": 7000000, "size": 0.01, "time_in_force": "FOK"})
    );
}

#[tokio::test]
async fn what_bitflyer_cannot_do_is_not_sent_without_it() {
    let (server, spot) = bitflyer(MarketType::Spot).await;
    let refused = [
        limit(SPOT).client_order_id("mine"),
        limit(SPOT).time_in_force(TimeInForce::PostOnly),
        limit(SPOT).time_in_force(TimeInForce::GTX),
    ];
    for request in refused {
        let error = spot.place_order(&request).await.unwrap_err();
        assert!(
            matches!(
                error.kind(),
                ErrorKind::Unsupported | ErrorKind::InvalidOrder
            ),
            "{request:?}: {error}"
        );
    }
    assert!(server.requests_to("POST", SEND).is_empty());

    let (server, swap) = bitflyer(MarketType::Swap).await;
    let refused = [
        limit(SWAP).reduce_only(true),
        limit(SWAP).position_side(PositionSide::Long),
        limit(SWAP).stop_loss(ExitTrigger::market(d("6000000"))),
        limit(SWAP).take_profit(ExitTrigger::market(d("8000000"))),
    ];
    for request in refused {
        assert!(swap.place_order(&request).await.is_err(), "{request:?}");
    }
    assert!(swap.close_position(SWAP, None).await.is_err());
    assert!(server.requests_to("POST", SEND).is_empty());
}

#[tokio::test]
async fn an_order_with_a_lost_answer_is_unknown_and_sent_once() {
    for answer in [
        refused(-208, "Order is not accepted, try later"),
        refused(-1, "Something new").with_status(200),
        refused(-1, "Something new").with_status(500),
        Answer::text(502, "<html>"),
        Answer::json(json!({"child_order_acceptance_id": ""})),
        Answer::Drop,
    ] {
        let (server, trader) = bitflyer(MarketType::Spot).await;
        server.on("POST", SEND, answer);
        let error = trader.place_order(&limit(SPOT)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
        assert_eq!(server.requests_to("POST", SEND).len(), 1);
    }
}

#[tokio::test]
async fn a_refusal_with_an_unlisted_code_is_a_refusal() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    server.on("POST", SEND, refused(-1, "Something new"));
    let error = trader.place_order(&limit(SPOT)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exchange, "{error}");
    assert_eq!(server.requests_to("POST", SEND).len(), 1);
}

#[tokio::test]
async fn a_client_id_names_no_order() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    let id = OrderId::Client("mine".into());
    for error in [
        trader.cancel_order(SPOT, &id).await.unwrap_err(),
        trader.order(SPOT, &id).await.unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
    assert!(server.requests().is_empty(), "{:?}", server.requests());
}

#[tokio::test]
async fn an_order_that_is_not_listed_is_not_said_to_be_missing() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    server.on("GET", ORDERS, Answer::json(json!([])));
    let id = OrderId::Exchange("JRF-1".into());
    let error = trader.order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exchange);
    let sent = &server.requests_to("GET", ORDERS)[0];
    assert_eq!(
        sent.field("child_order_acceptance_id").as_deref(),
        Some("JRF-1")
    );
}

#[tokio::test]
async fn an_order_is_cancelled_by_the_id_it_has() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    server.on("POST", CANCEL, Answer::text(200, ""));
    for (id, field) in [
        ("JRF-1", "child_order_acceptance_id"),
        ("JOR-1", "child_order_id"),
    ] {
        let order = OrderId::Exchange(id.into());
        trader.cancel_order(SPOT, &order).await.unwrap();
        let sent = server.requests_to("POST", CANCEL).pop().unwrap();
        let mut body = json!({"product_code": "BTC_JPY"});
        body[field] = json!(id);
        assert_eq!(sent.json(), body);
    }
}

#[tokio::test]
async fn a_cancellation_with_a_strange_answer_is_unknown() {
    for answer in [
        Answer::text(200, "maintenance"),
        refused(-500, "Key not found"),
    ] {
        let authentication = answer.clone();
        let (server, trader) = bitflyer(MarketType::Spot).await;
        server.on("POST", CANCEL, authentication);
        let order = OrderId::Exchange("JRF-1".into());
        let error = trader.cancel_order(SPOT, &order).await.unwrap_err();
        assert!(
            matches!(
                error.kind(),
                ErrorKind::OutcomeUnknown | ErrorKind::Authentication
            ),
            "{error}"
        );
    }
}

#[tokio::test]
async fn all_orders_of_each_product_are_cancelled() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    server.on("POST", CANCEL_ALL, Answer::text(200, ""));
    trader.instruments().await.unwrap();
    server.fail_next(refused(-500, "Key not found"));
    let error = trader.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
    let sent = server.requests_to("POST", CANCEL_ALL);
    assert_eq!(sent.len(), 8, "one failure does not stop the others");
    let products: Vec<_> = sent
        .iter()
        .map(|r| r.json()["product_code"].clone())
        .collect();
    assert!(!products.contains(&json!("FX_BTC_JPY")), "{products:?}");

    let (server, trader) = bitflyer(MarketType::Swap).await;
    server.on("POST", CANCEL_ALL, Answer::text(200, ""));
    trader.cancel_all_orders(None).await.unwrap();
    let sent = server.requests_to("POST", CANCEL_ALL);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].json(), json!({"product_code": "FX_BTC_JPY"}));
}

/// Rows with the ids `rows` down to 1, given out in pages as bitFlyer does.
fn serve_orders(server: &MockHttp, rows: i64) {
    server.on_fn("GET", ORDERS, move |request| {
        let count: i64 = request.field("count").unwrap().parse().unwrap();
        let before: Option<i64> = request.field("before").map(|id| id.parse().unwrap());
        let newest = before.map_or(rows, |id| id - 1);
        let page: Vec<Value> = (1..=newest)
            .rev()
            .take(count as usize)
            .map(|id| {
                let second = format!("2026-12-01T00:{:02}:{:02}", id / 60, id % 60);
                row(id, "COMPLETED", "0.01", &second)
            })
            .collect();
        Answer::json(json!(page))
    });
}

fn ids(orders: &[Order]) -> (String, String) {
    let id = |order: Option<&Order>| order.unwrap().order_id.clone();
    (id(orders.first()), id(orders.last()))
}

#[tokio::test]
async fn order_history_is_read_in_pages() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    serve_orders(&server, 1_200);
    let newest = trader.order_history(Some(SPOT), None, 700).await.unwrap();
    assert_eq!(newest.len(), 700);
    assert_eq!(ids(&newest), ("JRF-501".into(), "JRF-1200".into()));
    assert_eq!(server.requests_to("GET", ORDERS).len(), 2);

    let since = newest[0].created_us.unwrap() - 400 * 1_000_000;
    let from = trader
        .order_history(Some(SPOT), Some(since), 10)
        .await
        .unwrap();
    assert_eq!(ids(&from), ("JRF-101".into(), "JRF-110".into()));
}

#[tokio::test]
async fn open_orders_and_partial_fills_are_read() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    let open = row(0, "ACTIVE", "0.004", "2026-12-24T19:00:00");
    server.on("GET", ORDERS, Answer::json(json!([open])));
    let orders = trader.open_orders(Some(SPOT)).await.unwrap();
    assert_eq!(orders.len(), 1);
    let order = &orders[0];
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(
        (order.quantity, order.filled),
        (Some(d("0.01")), d("0.004"))
    );
    assert_eq!(order.price, Some(d("7000000")));
    assert_eq!(order.client_order_id, None);
    let sent = &server.requests_to("GET", ORDERS)[0];
    assert_eq!(sent.field("child_order_state").as_deref(), Some("ACTIVE"));

    // As many as a page holds: there may be more, and no way to ask for them.
    let full: Vec<Value> = (0..500)
        .map(|_| row(0, "ACTIVE", "0", "2026-12-24T19:00:00"))
        .collect();
    server.on("GET", ORDERS, Answer::json(json!(full)));
    assert!(trader.open_orders(Some(SPOT)).await.is_err());
}

#[tokio::test]
async fn fills_are_read_oldest_first_without_a_fee() {
    let (server, trader) = bitflyer(MarketType::Spot).await;
    let fill = |id: i64, time: &str| {
        json!({"id": id, "child_order_id": "JOR-1", "side": "SELL", "price": 7000000,
            "size": 0.005, "commission": 0.000001, "exec_date": time,
            "child_order_acceptance_id": "JRF-1"})
    };
    let rows = json!([
        fill(8, "2026-12-24T19:00:02"),
        fill(7, "2026-12-24T19:00:01")
    ]);
    server.on("GET", "/v1/me/getexecutions", Answer::json(rows));
    let fills = trader.fills(Some(SPOT), None, 10).await.unwrap();
    let ids: Vec<_> = fills.iter().map(|fill| fill.fill_id.as_str()).collect();
    assert_eq!(ids, ["7", "8"]);
    assert_eq!(fills[0].order_id, "JRF-1");
    assert_eq!(fills[0].side, OrderSide::Sell);
    assert_eq!(fills[0].quantity, d("0.005"));
    assert!(fills[0].fee.is_none());
}

#[tokio::test]
async fn balances_of_both_accounts_are_read() {
    let (server, spot) = bitflyer(MarketType::Spot).await;
    let rows = json!([
        {"currency_code": "JPY", "amount": 1024078, "available": 508000},
        {"currency_code": "BTC", "amount": 10.24, "available": 4.12},
        {"currency_code": "ETH", "amount": 0, "available": 0},
    ]);
    server.on("GET", "/v1/me/getbalance", Answer::json(rows));
    let balances = spot.balances().await.unwrap();
    assert_eq!(balances.assets.len(), 2);
    assert_eq!(balances.assets[1].total, d("10.24"));
    assert_eq!(balances.assets[1].available, d("4.12"));

    let (server, swap) = bitflyer(MarketType::Swap).await;
    let row = json!({"collateral": 100000, "open_position_pnl": -715,
        "require_collateral": 19857, "keep_rate": 5.000});
    server.on("GET", "/v1/me/getcollateral", Answer::json(row));
    let balances = swap.balances().await.unwrap();
    assert_eq!(balances.equity, Some(d("99285")));
    assert_eq!(balances.available, Some(d("79428")));
    assert_eq!(balances.assets[0].total, d("100000"));
}

fn lot(side: &str, price: i64, size: f64) -> Value {
    json!({"product_code": "FX_BTC_JPY", "side": side, "price": price, "size": size,
        "commission": 0, "swap_point_accumulate": 0, "require_collateral": 1000,
        "open_date": "2026-12-24T10:04:45.011", "leverage": 2, "pnl": 10,
        "sfd": 0, "funding_fees": 0})
}

#[tokio::test]
async fn the_lots_of_a_position_are_one_position() {
    let (server, swap) = bitflyer(MarketType::Swap).await;
    let lots = json!([lot("SELL", 7000000, 0.1), lot("SELL", 7300000, 0.2)]);
    server.on("GET", "/v1/me/getpositions", Answer::json(lots));
    let positions = swap.positions(None).await.unwrap();
    assert_eq!(positions.len(), 1);
    let position = &positions[0];
    assert_eq!(position.side, PositionSide::Short);
    assert_eq!(position.quantity, d("0.3"));
    assert_eq!(position.entry_price, Some(d("7200000")));
    assert_eq!(position.margin, Some(d("2000")));
    assert_eq!(position.unrealized_pnl, Some(Decimal::from(20)));
    assert!(!position.hedged);

    server.on("GET", "/v1/me/getpositions", Answer::json(json!([])));
    assert!(swap.positions(Some(SWAP)).await.unwrap().is_empty());
}
