//! What could cost money: orders, their states, cancellations and balances.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_bithumb::BithumbTrader;
use tradersdk_core::exchange::{
    Amount, ErrorKind, Exchange, ExchangeConfig, MarketType, OrderId, OrderRequest, OrderSide,
    OrderStatus, TimeInForce,
};
use tradersdk_core::ExchangeTrader;
use tradersdk_testkit::{Answer, MockHttp};

const ORDERS: &str = "/v2/orders";

fn accept(server: &MockHttp) {
    let body = json!({"order_id": "A1", "created_at": "2026-12-25T11:00:00+09:00"});
    server.on("POST", ORDERS, Answer::text(201, body.to_string()));
}

/// The body of the only order that was sent.
fn sent(server: &MockHttp) -> String {
    let requests = server.requests_to("POST", ORDERS);
    assert_eq!(requests.len(), 1);
    requests[0].body.clone()
}

#[tokio::test]
async fn a_market_buy_sends_the_sum_and_no_size() {
    let (server, bithumb) = bithumb().await;
    accept(&server);
    let order = OrderRequest::market(SYMBOL, OrderSide::Buy, Amount::Quote(d("10000")));
    let ack = bithumb.place_order(&order).await.unwrap();
    assert_eq!(ack.order_id, "A1");
    let body: Value = serde_json::from_str(&sent(&server)).unwrap();
    assert_eq!(body["order_type"], "price");
    assert_eq!(body["side"], "bid");
    assert_eq!(body["price"], "10000");
    assert!(body.get("volume").is_none(), "{body}");
    assert!(body.get("time_in_force").is_none(), "{body}");
}

#[tokio::test]
async fn a_market_sell_sends_the_size_and_no_price() {
    let (server, bithumb) = bithumb().await;
    accept(&server);
    bithumb
        .place_order(&OrderRequest::market(
            SYMBOL,
            OrderSide::Sell,
            Amount::Base(d("0.001")),
        ))
        .await
        .unwrap();
    let body: Value = serde_json::from_str(&sent(&server)).unwrap();
    assert_eq!(body["order_type"], "market");
    assert_eq!(body["side"], "ask");
    assert_eq!(body["volume"], "0.001");
    assert!(body.get("price").is_none(), "{body}");
}

#[tokio::test]
async fn prices_and_sizes_follow_the_steps_of_the_market() {
    let (server, bithumb) = bithumb().await;
    accept(&server);
    let order = OrderRequest::limit(
        SYMBOL,
        OrderSide::Buy,
        Amount::Base(d("0.000123456789")),
        d("66667777"),
    );
    bithumb.place_order(&order).await.unwrap();
    let body: Value = serde_json::from_str(&sent(&server)).unwrap();
    // Above a million won the step is 1000, a buy is rounded down.
    assert_eq!(body["price"], "66667000");
    assert_eq!(body["volume"], "0.00012345");
}

#[tokio::test]
async fn an_order_under_5000_won_is_not_sent() {
    let (server, bithumb) = bithumb().await;
    let order = OrderRequest::market(SYMBOL, OrderSide::Buy, Amount::Quote(d("4999")));
    let error = bithumb.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    assert!(server.requests_to("POST", ORDERS).is_empty());
}

#[tokio::test]
async fn a_time_in_force_is_sent_only_where_it_exists() {
    let (server, bithumb) = bithumb().await;
    accept(&server);
    let mut order = OrderRequest::limit(
        SYMBOL,
        OrderSide::Buy,
        Amount::Base(d("0.001")),
        d("60000000"),
    );
    order.time_in_force = Some(TimeInForce::PostOnly);
    bithumb.place_order(&order).await.unwrap();
    let body: Value = serde_json::from_str(&sent(&server)).unwrap();
    assert_eq!(body["time_in_force"], "post_only");

    // Not for a market order, and not in the bitcoin market.
    let mut market = OrderRequest::market(SYMBOL, OrderSide::Sell, Amount::Base(d("0.001")));
    market.time_in_force = Some(TimeInForce::FOK);
    let mut bitcoin =
        OrderRequest::limit("ETH/BTC", OrderSide::Buy, Amount::Base(d("1")), d("0.03"));
    bitcoin.time_in_force = Some(TimeInForce::IOC);
    for order in [market, bitcoin] {
        let error = bithumb.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    }
    assert_eq!(server.requests_to("POST", ORDERS).len(), 1);
}

#[tokio::test]
async fn a_refusal_with_status_200_is_a_refusal() {
    let (server, bithumb) = bithumb().await;
    for (name, kind) in [
        ("insufficient_funds_bid", ErrorKind::InsufficientFunds),
        ("under_min_total_bid", ErrorKind::InvalidOrder),
        ("jwt_verification", ErrorKind::Authentication),
        ("duplicate_client_order_id", ErrorKind::OutcomeUnknown),
        ("server_error", ErrorKind::OutcomeUnknown),
    ] {
        let body = json!({"error": {"name": name, "message": "no"}});
        server.on("POST", ORDERS, Answer::json(body));
        let order = OrderRequest::market(SYMBOL, OrderSide::Buy, Amount::Quote(d("10000")));
        let error = bithumb.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{name}: {error}");
    }
    assert_eq!(server.requests_to("POST", ORDERS).len(), 5);
}

#[tokio::test]
async fn an_order_that_ends_partly_filled_is_cancelled_not_filled() {
    let (server, bithumb) = bithumb().await;
    let id = OrderId::Exchange("A1".into());
    for (state, executed, status) in [
        ("done", "0.05", OrderStatus::Filled),
        ("done", "0.02", OrderStatus::Cancelled),
        ("done", "0", OrderStatus::Cancelled),
        ("wait", "0.02", OrderStatus::PartiallyFilled),
    ] {
        let order = single("A1", state, executed);
        server.on("GET", "/v1/order", Answer::json(order));
        let order = bithumb.order(SYMBOL, &id).await.unwrap();
        assert_eq!(order.status, status, "{state} {executed}");
        assert_eq!(order.filled, d(executed));
    }
}

#[tokio::test]
async fn a_market_buy_is_read_with_its_sum_and_average_price() {
    let (server, bithumb) = bithumb().await;
    let order = json!({
        "uuid": "A1", "market": NATIVE, "side": "bid", "ord_type": "price",
        "state": "done", "price": "10000", "executed_volume": "0.0002",
        "executed_funds": "9999.8", "paid_fee": "4.0",
        "created_at": "2026-12-25T11:00:00+09:00",
    });
    server.on("GET", "/v1/order", Answer::json(order));
    let id = OrderId::Client("mine".into());
    let order = bithumb.order(SYMBOL, &id).await.unwrap();
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.quote_quantity, Some(d("10000")));
    assert_eq!(order.price, None);
    assert_eq!(order.quantity, None);
    assert_eq!(order.avg_price, Some(d("49999000")));
    assert_eq!(order.fee.unwrap().asset, "KRW");
    // 11:00 in Korea is 02:00.
    assert_eq!(order.created_us, Some(1_798_164_000_000_000));
    let asked = server.requests_to("GET", "/v1/order");
    assert_eq!(asked[0].field("client_order_id").as_deref(), Some("mine"));
}

#[tokio::test]
async fn an_order_of_another_market_is_not_found() {
    let (server, bithumb) = bithumb().await;
    server.on("GET", "/v1/order", Answer::json(single("A1", "wait", "0")));
    let id = OrderId::Exchange("A1".into());
    let error = bithumb.order("ETH/KRW", &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound, "{error}");
}

#[tokio::test]
async fn balances_add_what_is_locked() {
    let (_server, bithumb) = bithumb().await;
    let balances = bithumb.balances().await.unwrap();
    let btc = &balances.assets[1];
    assert_eq!((btc.total, btc.available), (d("0.5"), d("0.4")));
}

/// Open orders in two pages of the state `wait`, none waiting for a trigger.
fn mount_open(server: &MockHttp, count: usize) {
    server.on_fn("GET", PENDING, move |request| {
        if request.field("state").as_deref() != Some("wait") {
            return page(Vec::new(), None);
        }
        let from = match request.field("next_key") {
            Some(key) => key.parse().unwrap(),
            None => 0,
        };
        let to = count.min(from + 20);
        let rows = (from..to)
            .map(|n| row(&format!("id{n}"), "wait", "0"))
            .collect();
        let next = (to < count).then(|| to.to_string());
        page(rows, next.as_deref())
    });
}

/// Answer a cancellation: `gone` are not found, `refused` are refused.
fn mount_cancel(server: &MockHttp, gone: &'static str, refused: &'static str) {
    server.on_fn("POST", "/v2/orders/cancel", move |request| {
        let ids = request.json()["order_ids"].as_array().unwrap().clone();
        let fails = |id: &Value| id == gone || id == refused;
        let done: Vec<Value> = ids
            .iter()
            .filter(|id| !fails(id))
            .map(|id| json!({"order_id": id}))
            .collect();
        let failed: Vec<Value> = ids
            .iter()
            .filter(|id| fails(id))
            .map(|id| {
                let name = match id == gone {
                    true => "order_not_found",
                    false => "order_not_ready",
                };
                json!({"order_id": id, "error": {"name": name, "message": "no"}})
            })
            .collect();
        Answer::json(json!({"success": done, "fail": failed}))
    });
}

#[tokio::test]
async fn all_open_orders_are_cancelled_30_at_a_time() {
    let (server, bithumb) = bithumb().await;
    mount_open(&server, 45);
    mount_cancel(&server, "id3", "none");
    bithumb.cancel_all_orders(Some(SYMBOL)).await.unwrap();
    let requests = server.requests_to("POST", "/v2/orders/cancel");
    let sizes: Vec<usize> = requests
        .iter()
        .map(|r| r.json()["order_ids"].as_array().unwrap().len())
        .collect();
    assert_eq!(sizes, [30, 15]);
    for asked in server.requests_to("GET", PENDING) {
        assert_eq!(asked.field("market").as_deref(), Some(NATIVE));
    }
}

#[tokio::test]
async fn the_orders_after_a_refused_one_are_cancelled_too() {
    let (server, bithumb) = bithumb().await;
    mount_open(&server, 45);
    mount_cancel(&server, "none", "id1");
    let error = bithumb.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.code(), Some("order_not_ready"), "{error}");
    assert_eq!(server.requests_to("POST", "/v2/orders/cancel").len(), 2);
}

#[tokio::test]
async fn an_order_that_stays_open_is_an_error_of_the_cancellation() {
    let (server, bithumb) = bithumb().await;
    mount_open(&server, 3);
    mount_cancel(&server, "none", "id1");
    let error = bithumb.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.code(), Some("order_not_ready"), "{error}");

    // An answer that leaves an order out says nothing about it.
    let body = json!({"success": [{"order_id": "id0"}], "fail": []});
    server.on("POST", "/v2/orders/cancel", Answer::json(body));
    let error = bithumb.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
}

/// Closed orders, one a minute up to now. The answer holds the newest of the
/// asked time, at most as many as were asked.
fn mount_closed(server: &MockHttp, count: i64) {
    let now = tradersdk_core::utils::timestamp_ms();
    server.on_fn("GET", HISTORY, move |request| {
        let number = |name: &str| request.field(name).and_then(|v| v.parse::<i64>().ok());
        let (start, end) = (number("start_time"), number("end_time"));
        let limit = number("limit").unwrap() as usize;
        let mut found: Vec<i64> = (0..count)
            .map(|n| (n, now - (count - n) * 60_000))
            .filter(|(_, ms)| start.is_none_or(|s| *ms >= s) && end.is_none_or(|e| *ms <= e))
            .map(|(n, _)| n)
            .collect();
        found.reverse();
        let from = number("next_key").unwrap_or(0) as usize;
        let to = found.len().min(from + limit);
        let rows = found[from.min(to)..to]
            .iter()
            .map(|n| {
                let mut order = row(&format!("id{n}"), "done", "0.05");
                let ms = now - (count - n) * 60_000;
                let text = chrono_like(ms);
                order["created_at"] = text.into();
                order
            })
            .collect();
        let next = (to < found.len()).then(|| to.to_string());
        page(rows, next.as_deref())
    });
}

/// `2026-12-25T02:00:00.000Z` for milliseconds of 2026.
fn chrono_like(ms: i64) -> String {
    let seconds = ms.div_euclid(1_000);
    let (mut days, mut rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    let mut year = 1970;
    let length = |year: i64| match year % 4 == 0 {
        true => 366,
        false => 365,
    };
    while days >= length(year) {
        days -= length(year);
        year += 1;
    }
    let february = length(year) - 337;
    let months = [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let mut month = 0;
    while days >= months[month] {
        days -= months[month];
        month += 1;
    }
    let hour = rest / 3_600;
    rest %= 3_600;
    format!(
        "{year}-{:02}-{:02}T{hour:02}:{:02}:{:02}.{:03}Z",
        month + 1,
        days + 1,
        rest / 60,
        rest % 60,
        ms.rem_euclid(1_000)
    )
}

#[tokio::test]
async fn a_long_order_history_is_read_from_its_start() {
    let (server, bithumb) = bithumb().await;
    // 20000 minutes are two weeks, more than a week holds in one page.
    mount_closed(&server, 20_000);
    let since = (tradersdk_core::utils::timestamp_ms() - 30 * 86_400_000) * 1_000;
    let orders = bithumb
        .order_history(Some(SYMBOL), Some(since), 1_500)
        .await
        .unwrap();
    assert_eq!(orders.len(), 1_500);
    for (n, order) in orders.iter().enumerate() {
        assert_eq!(order.order_id, format!("id{n}"));
    }
    for asked in server.requests_to("GET", HISTORY) {
        let time = |name| asked.field(name).unwrap().parse::<i64>().unwrap();
        assert!(time("end_time") - time("start_time") <= 7 * 86_400_000);
    }
}

#[tokio::test]
async fn without_a_start_the_newest_orders_are_read() {
    let (server, bithumb) = bithumb().await;
    mount_closed(&server, 1_700);
    let orders = bithumb.order_history(None, None, 1_200).await.unwrap();
    assert_eq!(orders.len(), 1_200);
    assert_eq!(orders[0].order_id, "id500");
    assert_eq!(orders[1_199].order_id, "id1699");
}

#[tokio::test]
async fn fills_are_read_from_the_orders_that_have_them() {
    let (server, bithumb) = bithumb().await;
    let empty = row("B0", "cancel", "0");
    let filled = row("B1", "done", "0.05");
    server.on("GET", HISTORY, page(vec![filled, empty], None));
    server.on_fn("GET", "/v1/order", |request| {
        let mut order = single(&request.field("uuid").unwrap(), "done", "0.05");
        order["trades"] = json!([
            {"market": NATIVE, "uuid": "t2", "price": "47000000", "volume": "0.03",
             "funds": "1410000", "created_at": "2026-12-25T11:00:02+09:00", "side": "bid"},
            {"market": NATIVE, "uuid": "t1", "price": "46999000", "volume": "0.02",
             "funds": "939980", "created_at": "2026-12-25T11:00:01+09:00", "side": "bid"},
        ]);
        Answer::json(order)
    });
    let fills = bithumb.fills(Some(SYMBOL), None, 10).await.unwrap();
    let ids: Vec<&str> = fills.iter().map(|fill| fill.fill_id.as_str()).collect();
    assert_eq!(ids, ["t1", "t2"]);
    assert_eq!(fills[0].quantity, d("0.02"));
    assert_eq!(fills[0].order_id, "B1");
    assert_eq!(fills[0].symbol, SYMBOL);
    // One order had executions.
    assert_eq!(server.requests_to("GET", "/v1/order").len(), 1);

    let newest = bithumb.fills(Some(SYMBOL), None, 1).await.unwrap();
    assert_eq!(newest[0].fill_id, "t2");
    let since = fills[1].ts_us;
    let after = bithumb.fills(Some(SYMBOL), Some(since), 10).await.unwrap();
    assert_eq!(after.len(), 1);
}

#[tokio::test]
async fn the_connection_test_works_without_a_server_time() {
    let (server, bithumb) = bithumb().await;
    assert!(bithumb.test_connection().await.unwrap());
    assert_eq!(server.requests_to("GET", "/v1/accounts").len(), 1);

    let public = ExchangeConfig::new(MarketType::Spot).http_host(server.url());
    let public = BithumbTrader::with_config(public).unwrap();
    assert!(public.test_connection().await.unwrap());
    assert_eq!(public.ping().await.unwrap(), None);
    assert_eq!(server.requests_to("GET", "/v1/accounts").len(), 1);

    server.on("GET", "/v1/accounts", refused("invalid_access_key"));
    assert!(bithumb.test_connection().await.is_err());
}

#[test]
fn contracts_and_a_test_network_are_refused() {
    let swap = ExchangeConfig::new(MarketType::Swap);
    let test = ExchangeConfig::new(MarketType::Spot).testnet(true);
    for config in [swap, test] {
        let error = BithumbTrader::with_config(config).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
}
