//! Orders, balances and order lists.

mod common;

use common::{d, order, refused, signature, trader, SPOT};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

/// The order requests, with their tokens checked.
fn signed(server: &MockHttp, method: &str, path: &str) -> Vec<Request> {
    let requests = server.requests_to(method, path);
    for request in &requests {
        let verdict = signature(request, &credentials());
        assert_eq!(verdict, Signature::Valid, "{request:?}");
    }
    requests
}

fn limit(lifetime: TimeInForce) -> OrderRequest {
    let amount = Amount::Base(d("0.001"));
    OrderRequest::limit(SPOT, OrderSide::Sell, amount, d("66000000")).time_in_force(lifetime)
}

#[tokio::test]
async fn the_lifetime_of_a_limit_order_is_sent_in_the_words_of_upbit() {
    for (lifetime, word) in [
        (TimeInForce::GTC, None),
        (TimeInForce::IOC, Some("ioc")),
        (TimeInForce::FOK, Some("fok")),
        (TimeInForce::PostOnly, Some("post_only")),
    ] {
        let (server, upbit) = trader().await;
        server.on("POST", "/v1/orders", Answer::json(order("a", "wait")));
        upbit.place_order(&limit(lifetime)).await.unwrap();
        let sent = signed(&server, "POST", "/v1/orders");
        assert_eq!(sent[0].json()["time_in_force"].as_str(), word);
        assert_eq!(sent[0].json()["ord_type"], "limit");
    }
}

#[tokio::test]
async fn a_fill_or_kill_market_order_is_not_sent() {
    let (server, upbit) = trader().await;
    let request = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.001")))
        .time_in_force(TimeInForce::FOK);
    let error = upbit.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported, "{error}");
    assert!(server.requests_to("POST", "/v1/orders").is_empty());
}

/// The first request with this id may be the order that was placed.
#[tokio::test]
async fn a_repeated_identifier_does_not_say_that_nothing_was_placed() {
    let (server, upbit) = trader().await;
    server.on("POST", "/v1/orders", refused(400, "duplicated_identifier"));
    let error = upbit
        .place_order(&limit(TimeInForce::GTC))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
}

#[tokio::test]
async fn balances_add_what_is_locked_in_orders() {
    let (server, upbit) = trader().await;
    server.on(
        "GET",
        "/v1/accounts",
        Answer::json(json!([
            {"currency": "KRW", "balance": "1000000.0", "locked": "66033.0",
             "avg_buy_price": "0", "unit_currency": "KRW"},
            {"currency": "BTC", "balance": "0.1", "locked": "0.00000001",
             "avg_buy_price": "66000000", "unit_currency": "KRW"},
        ])),
    );
    let balances = upbit.balances().await.unwrap();
    signed(&server, "GET", "/v1/accounts");
    let krw = &balances.assets[0];
    assert_eq!((krw.total, krw.available), (d("1066033"), d("1000000")));
    assert_eq!(balances.assets[1].total, d("0.10000001"));
}

#[tokio::test]
async fn a_market_buy_keeps_its_amount_of_money_and_its_average_price() {
    let (server, upbit) = trader().await;
    let mut row = order("a", "cancel");
    row["ord_type"] = json!("price");
    row["price"] = json!("100000");
    row["volume"] = Value::Null;
    row["executed_volume"] = json!("0.0015");
    row["paid_fee"] = json!("49.95");
    row["trades"] = json!([
        {"price": "66000000", "volume": "0.001"},
        {"price": "66600000", "volume": "0.0005"},
    ]);
    server.on("GET", "/v1/order", Answer::json(row));
    let id = OrderId::Exchange("a".into());
    let order = upbit.order(SPOT, &id).await.unwrap();
    assert_eq!(order.order_type, Some(OrderType::Market));
    assert_eq!(
        (order.quantity, order.quote_quantity),
        (None, Some(d("100000")))
    );
    assert_eq!(order.filled, d("0.0015"));
    assert_eq!(order.avg_price, Some(d("66200000")));
    let fee = order.fee.unwrap();
    assert_eq!((fee.amount, fee.asset.as_str()), (d("49.95"), "KRW"));
}

/// Upbit names an order without its market.
#[tokio::test]
async fn an_order_of_another_market_is_not_found() {
    let (server, upbit) = trader().await;
    let mut row = order("a", "wait");
    row["market"] = json!("KRW-ETH");
    server.on("GET", "/v1/order", Answer::json(row));
    let id = OrderId::Exchange("a".into());
    let error = upbit.order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound, "{error}");
}

/// A resting order of 0.003 with 0.001 filled.
fn partly_filled() -> Value {
    let mut row = order("old", "wait");
    row["volume"] = json!("0.003");
    row["executed_volume"] = json!("0.001");
    row["time_in_force"] = json!("post_only");
    row
}

async fn edit(quantity: Option<&str>, answer: Answer) -> (MockHttp, ExchangeResult<EditAck>) {
    let (server, upbit) = trader().await;
    server.on("GET", "/v1/order", Answer::json(partly_filled()));
    server.on("POST", "/v1/orders/cancel_and_new", answer);
    let id = OrderId::Exchange("old".into());
    let price = Some(d("66001000"));
    let result = upbit.edit_order(SPOT, &id, quantity.map(d), price).await;
    (server, result)
}

fn replaced(new: Option<&str>) -> Answer {
    let mut row = partly_filled();
    if let Some(new) = new {
        row["new_order_uuid"] = json!(new);
    }
    Answer::json(row).with_status(201)
}

#[tokio::test]
async fn a_change_without_a_size_places_what_is_left() {
    let (server, result) = edit(None, replaced(Some("new"))).await;
    let ack = result.unwrap();
    let body = signed(&server, "POST", "/v1/orders/cancel_and_new")[0].json();
    assert_eq!(body["prev_order_uuid"], "old");
    assert_eq!(body["new_volume"], "remain_only");
    assert_eq!(body["new_price"], "66001000");
    assert_eq!(body["new_ord_type"], "limit");
    // Left out, the order would stop being post only.
    assert_eq!(body["new_time_in_force"], "post_only");
    assert_eq!(ack.order_id, "new");
    assert_eq!(
        ack.client_order_id.as_deref(),
        body["new_identifier"].as_str()
    );
}

#[tokio::test]
async fn a_new_size_is_the_total_with_what_has_filled() {
    let (server, result) = edit(Some("0.005"), replaced(Some("new"))).await;
    result.unwrap();
    let body = signed(&server, "POST", "/v1/orders/cancel_and_new")[0].json();
    assert_eq!(body["new_volume"], "0.004");

    let (server, result) = edit(Some("0.001"), replaced(Some("new"))).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidOrder);
    assert!(server
        .requests_to("POST", "/v1/orders/cancel_and_new")
        .is_empty());
}

#[tokio::test]
async fn a_change_without_a_known_end_names_the_new_order() {
    for answer in [replaced(None), Answer::Drop] {
        let (server, result) = edit(None, answer).await;
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
        let sent = server.requests_to("POST", "/v1/orders/cancel_and_new");
        assert_eq!(sent.len(), 1);
        assert_eq!(
            error.client_order_id(),
            sent[0].json()["new_identifier"].as_str()
        );
    }
}

fn cancelled(success: usize, failed: usize) -> Answer {
    Answer::json(json!({
        "success": {"count": success, "orders": []},
        "failed": {"count": failed, "orders": []},
    }))
}

#[tokio::test]
async fn cancel_all_goes_on_while_a_request_is_full_and_reports_a_failure() {
    let (server, upbit) = trader().await;
    let mut answers = 0;
    server.on_fn("DELETE", "/v1/orders/open", move |_| {
        answers += 1;
        match answers {
            1 => cancelled(300, 0),
            _ => cancelled(2, 0),
        }
    });
    upbit.cancel_all_orders(Some(SPOT)).await.unwrap();
    let sent = signed(&server, "DELETE", "/v1/orders/open");
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].field("pairs").as_deref(), Some("KRW-BTC"));
    assert_eq!(sent[0].field("count").as_deref(), Some("300"));

    server.on("DELETE", "/v1/orders/open", cancelled(3, 1));
    let error = upbit.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exchange, "{error}");
    let sent = signed(&server, "DELETE", "/v1/orders/open");
    assert_eq!(sent[2].field("pairs"), None);
}

#[tokio::test]
async fn open_orders_are_read_to_the_last_page() {
    let (server, upbit) = trader().await;
    server.on_fn("GET", "/v1/orders/open", |request| {
        let page: usize = request.field("page").unwrap().parse().unwrap();
        let count = if page == 1 { 100 } else { 3 };
        let rows: Vec<Value> = (0..count)
            .map(|n| order(&format!("{page}-{n}"), "wait"))
            .collect();
        Answer::json(json!(rows))
    });
    let orders = upbit.open_orders(Some(SPOT)).await.unwrap();
    assert_eq!(orders.len(), 103);
    let sent = signed(&server, "GET", "/v1/orders/open");
    assert_eq!(sent.len(), 2);
    let states: Vec<String> = sent[0]
        .params()
        .into_iter()
        .filter_map(|(name, value)| (name == "states[]").then_some(value))
        .collect();
    assert_eq!(states, ["wait", "watch"]);
}

/// Closed orders, one at each of these seconds since 1970.
fn closed(server: &MockHttp, times: Vec<i64>) {
    server.on_fn("GET", "/v1/orders/closed", move |request| {
        let number = |name: &str| request.field(name).unwrap().parse::<i64>().unwrap();
        let (start, end) = (number("start_time"), number("end_time"));
        assert!(end - start <= 7 * 86_400_000, "more than seven days");
        let rows: Vec<Value> = times
            .iter()
            .filter(|time| (start..=end).contains(&(**time * 1_000)))
            .take(number("limit") as usize)
            .map(|time| {
                let mut row = order(&time.to_string(), "done");
                row["created_at"] = json!(iso(*time));
                row
            })
            .collect();
        Answer::json(json!(rows))
    });
}

/// The time of a second in the last thirty days, written by hand.
fn iso(second: i64) -> String {
    let day = second.div_euclid(86_400);
    let of_day = second.rem_euclid(86_400);
    // Count the days from 1970 year by year.
    let (mut left, mut year) = (day, 1970);
    let leap = |y: i64| y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    while left >= 365 + i64::from(leap(year)) {
        left -= 365 + i64::from(leap(year));
        year += 1;
    }
    let lengths = [
        31,
        28 + i64::from(leap(year)),
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut month = 0;
    while left >= lengths[month] {
        left -= lengths[month];
        month += 1;
    }
    format!(
        "{year:04}-{:02}-{:02}T{:02}:{:02}:{:02}+00:00",
        month + 1,
        left + 1,
        of_day / 3600,
        of_day / 60 % 60,
        of_day % 60
    )
}

fn now() -> i64 {
    let since = std::time::UNIX_EPOCH.elapsed().unwrap();
    since.as_secs() as i64
}

#[tokio::test]
async fn history_is_asked_for_seven_days_at_a_time() {
    let (server, upbit) = trader().await;
    let day = 86_400;
    let times = vec![now() - 20 * day, now() - 10 * day, now() - day];
    closed(&server, times.clone());
    let since = (now() - 25 * day) * 1_000_000;
    let orders = upbit.order_history(None, Some(since), 10).await.unwrap();
    let ids: Vec<i64> = orders.iter().map(|o| o.order_id.parse().unwrap()).collect();
    assert_eq!(ids, times);
    assert!(signed(&server, "GET", "/v1/orders/closed").len() >= 4);

    // Without a start: the last seven days, in one request.
    let (server, upbit) = trader().await;
    closed(&server, times.clone());
    let orders = upbit.order_history(Some(SPOT), None, 10).await.unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(signed(&server, "GET", "/v1/orders/closed").len(), 1);
}

#[tokio::test]
async fn a_full_answer_of_history_is_split() {
    let (server, upbit) = trader().await;
    let first = now() - 3 * 86_400;
    let times: Vec<i64> = (0..1_500).map(|n| first + n * 100).collect();
    closed(&server, times);
    let since = (first - 10) * 1_000_000;
    let orders = upbit.order_history(None, Some(since), 2_000).await.unwrap();
    assert_eq!(orders.len(), 1_500);
}

#[tokio::test]
async fn there_is_no_list_of_fills() {
    let (server, upbit) = trader().await;
    let error = upbit.fills(Some(SPOT), None, 10).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(server.requests().is_empty());
}
