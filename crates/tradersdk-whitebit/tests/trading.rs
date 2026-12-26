//! Placing, changing, cancelling and finding orders.

mod common;

use common::{d, order, refused, whitebit, HISTORY, OPEN, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp, MockWs};
use tradersdk_whitebit::WhitebitTrader;

/// Takes every order and answers with its id.
fn accept(server: &MockHttp) {
    for path in ["/api/v4/order/*", "/api/v4/order/collateral/*"] {
        let placed = json!({"orderId": 41, "clientOrderId": "c-1"});
        server.on("POST", path, Answer::json(placed));
    }
}

fn last(server: &MockHttp, path: &str) -> Value {
    server.requests_to("POST", path).last().expect(path).json()
}

fn amount(text: &str) -> Amount {
    Amount::Base(d(text))
}

#[tokio::test]
async fn each_perpetual_order_has_its_method() {
    let (server, whitebit) = whitebit(MarketType::Swap).await;
    accept(&server);
    let limit = OrderRequest::limit(SWAP, OrderSide::Buy, amount("0.01"), d("47000.1"))
        .time_in_force(TimeInForce::PostOnly)
        .position_side(PositionSide::Long);
    let ack = whitebit.place_order(&limit).await.unwrap();
    assert_eq!(ack.order_id, "41");
    let body = last(&server, "/api/v4/order/collateral/limit");
    assert_eq!(body["market"], "BTC_PERP");
    assert_eq!(body["side"], "buy");
    assert_eq!(
        (&body["amount"], &body["price"]),
        (&json!("0.01"), &json!("47000.1"))
    );
    assert_eq!(
        (&body["postOnly"], &body["positionSide"]),
        (&json!(true), &json!("LONG"))
    );
    let id = body["clientOrderId"].as_str().unwrap();
    assert!(!id.is_empty() && id.len() <= 32, "{id}");

    let market = OrderRequest::market(SWAP, OrderSide::Sell, amount("0.01")).reduce_only(true);
    whitebit.place_order(&market).await.unwrap();
    let body = last(&server, "/api/v4/order/collateral/market");
    assert_eq!(
        (&body["side"], &body["reduceOnly"]),
        (&json!("sell"), &json!(true))
    );
    assert!(body.get("price").is_none());

    let stop = OrderRequest::stop_market(SWAP, OrderSide::Sell, amount("0.01"), d("46000"));
    whitebit.place_order(&stop).await.unwrap();
    let body = last(&server, "/api/v4/order/collateral/trigger-market");
    assert_eq!(body["activation_price"], "46000");

    let mut stop = limit.clone().trigger_price(d("48000"));
    stop.order_type = OrderType::StopLimit;
    stop.time_in_force = None;
    whitebit.place_order(&stop).await.unwrap();
    let body = last(&server, "/api/v4/order/collateral/stop-limit");
    assert_eq!(body["activation_price"], "48000");
}

#[tokio::test]
async fn a_spot_market_order_is_sized_by_the_method() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    accept(&server);
    let cases = [
        (
            OrderSide::Buy,
            amount("0.01"),
            "/api/v4/order/stock_market",
            "0.01",
        ),
        (
            OrderSide::Buy,
            Amount::Quote(d("100")),
            "/api/v4/order/market",
            "100",
        ),
        (
            OrderSide::Sell,
            amount("0.01"),
            "/api/v4/order/market",
            "0.01",
        ),
    ];
    for (side, size, path, sent) in cases {
        let request = OrderRequest::market(SPOT, side, size);
        whitebit.place_order(&request).await.unwrap();
        assert_eq!(last(&server, path)["amount"], sent, "{path}");
    }
}

#[tokio::test]
async fn what_cannot_be_sent_is_refused_before_sending() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    accept(&server);
    let limit = OrderRequest::limit(SPOT, OrderSide::Buy, amount("0.01"), d("47000"));
    let mut late = limit
        .clone()
        .trigger_price(d("46000"))
        .time_in_force(TimeInForce::IOC);
    late.order_type = OrderType::StopLimit;
    let stop_buy = OrderRequest::stop_market(SPOT, OrderSide::Buy, amount("0.01"), d("50000"));
    for request in [
        late,
        limit.clone().time_in_force(TimeInForce::FOK),
        limit.clone().reduce_only(true),
    ] {
        whitebit.place_order(&request).await.unwrap_err();
    }
    // Only the order connection takes this one, and it cannot be opened.
    let error = whitebit.place_order(&stop_buy).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unavailable);
    let sent = server.requests_to("POST", "/api/v4/order/*");
    assert!(sent.is_empty(), "{sent:?}");
}

#[tokio::test]
async fn refusals_keep_their_meaning() {
    let cases = [
        (422, 10, "not enough balance", ErrorKind::InsufficientFunds),
        (422, 13, "rejected", ErrorKind::OrderRejected),
        (422, 36, "unknown", ErrorKind::OutcomeUnknown),
        (422, 4242, "new code", ErrorKind::Exchange),
        (401, 0, "bad key", ErrorKind::Authentication),
        (403, 0, "no right", ErrorKind::PermissionDenied),
        (429, 0, "too many", ErrorKind::RateLimited),
    ];
    for (status, code, message, kind) in cases {
        let (server, whitebit) = whitebit(MarketType::Spot).await;
        server.on("POST", "/api/v4/order/new", refused(status, code, message));
        let request = OrderRequest::limit(SPOT, OrderSide::Buy, amount("0.01"), d("47000"));
        let error = whitebit.place_order(&request).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{status} {code}");
    }
}

#[tokio::test]
async fn a_lost_answer_leaves_the_outcome_unknown_and_is_not_sent_again() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    server.on(
        "POST",
        "/api/v4/order/new",
        Answer::json(json!({"clientOrderId": "c-1"})),
    );
    let request = OrderRequest::limit(SPOT, OrderSide::Buy, amount("0.01"), d("47000"));
    let error = whitebit.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(server.requests_to("POST", "/api/v4/order/new").len(), 1);
}

#[tokio::test]
async fn a_change_replaces_the_order() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let changed = json!({"orderId": 99, "clientOrderId": "mine-41", "mtime": 1_798_165_000.5});
    server.on("POST", "/api/v4/order/modify", Answer::json(changed));
    let id = OrderId::Exchange("41".into());
    let ack = whitebit
        .edit_order(SPOT, &id, None, Some(d("47000.129")))
        .await
        .unwrap();
    assert_eq!(ack.order_id, "99");
    assert_eq!(ack.client_order_id.as_deref(), Some("mine-41"));
    assert_eq!(ack.ts_us, Some(1_798_165_000_500_000));
    let body = last(&server, "/api/v4/order/modify");
    assert_eq!(
        (&body["orderId"], &body["price"]),
        (&json!(41), &json!("47000.13"))
    );
    assert!(body.get("amount").is_none());
    let error = whitebit
        .edit_order(SPOT, &id, None, None)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
}

/// An order connection that accepts the sign-in and answers the rest with
/// `answer`.
async fn connected(market: MarketType, answer: Value) -> (MockHttp, MockWs, WhitebitTrader) {
    let ws = MockWs::start(move |asked| {
        let mut reply = match asked["method"].as_str() {
            Some("authorize") => json!({"error": null, "result": {"status": "success"}}),
            _ => answer.clone(),
        };
        reply["id"] = asked["id"].clone();
        vec![reply]
    })
    .await;
    let server = MockHttp::start().await;
    common::mount(&server);
    let config = ExchangeConfig::new(market)
        .credentials(tradersdk_testkit::credentials())
        .http_host(server.url())
        .ws_host(ws.url());
    let whitebit = WhitebitTrader::with_config(config).unwrap();
    whitebit.connect_orders().await.unwrap();
    (server, ws, whitebit)
}

fn methods(ws: &MockWs) -> Vec<String> {
    ws.frames()
        .iter()
        .filter_map(|frame| frame["method"].as_str().map(str::to_string))
        .filter(|method| method != "authorize")
        .collect()
}

#[tokio::test]
async fn orders_go_over_the_open_connection() {
    let answer = json!({"error": null, "result": {"orderId": 41}});
    let (server, ws, whitebit) = connected(MarketType::Spot, answer).await;
    let request = OrderRequest::limit(SPOT, OrderSide::Buy, amount("0.01"), d("47000"));
    assert_eq!(whitebit.place_order(&request).await.unwrap().order_id, "41");
    whitebit
        .cancel_order(SPOT, &OrderId::Client("c-1".into()))
        .await
        .unwrap();
    whitebit.cancel_all_orders(Some(SPOT)).await.unwrap();
    assert_eq!(
        methods(&ws),
        ["order_limit_place", "order_cancel", "order_cancel_all"]
    );
    assert!(server.requests_to("POST", "/api/v4/order/*").is_empty());
    let sent = &ws.frames()[1];
    assert!(sent["id"].is_u64());
    assert_eq!(
        sent["params"][0]["client_order_id"]
            .as_str()
            .map(str::is_empty),
        Some(false)
    );
}

#[tokio::test]
async fn a_cancel_the_connection_cannot_see_is_asked_over_http() {
    let answer = json!({"error": {"code": 6, "message": "order not found"}, "result": null});
    let (server, _ws, whitebit) = connected(MarketType::Spot, answer).await;
    server.on(
        "POST",
        "/api/v4/order/cancel",
        Answer::json(json!({"orderId": 41})),
    );
    whitebit
        .cancel_order(SPOT, &OrderId::Exchange("41".into()))
        .await
        .unwrap();
    let body = last(&server, "/api/v4/order/cancel");
    assert_eq!(
        (&body["market"], &body["orderId"]),
        (&json!("BTC_USDT"), &json!(41))
    );
}

#[tokio::test]
async fn a_refusal_over_the_connection_is_final() {
    let answer = json!({"error": {"code": 10, "message": "balance"}, "result": null});
    let (server, _ws, whitebit) = connected(MarketType::Spot, answer).await;
    let request = OrderRequest::limit(SPOT, OrderSide::Buy, amount("0.01"), d("47000"));
    let error = whitebit.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InsufficientFunds);
    assert!(server.requests_to("POST", "/api/v4/order/*").is_empty());
}

#[tokio::test]
async fn cancelling_everything_stays_on_one_side() {
    let (server, whitebit) = whitebit(MarketType::Swap).await;
    server.on("POST", "/api/v4/order/cancel/all", Answer::json(json!([])));
    whitebit.cancel_all_orders(None).await.unwrap();
    let body = last(&server, "/api/v4/order/cancel/all");
    assert_eq!(body["type"], json!(["futures"]));
    assert!(body.get("market").is_none());
    whitebit.cancel_all_orders(Some(SWAP)).await.unwrap();
    assert_eq!(
        last(&server, "/api/v4/order/cancel/all")["market"],
        "BTC_PERP"
    );
}

#[tokio::test]
async fn an_order_is_found_among_the_open_ones_on_a_later_page() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    server.on_fn("POST", OPEN, |request| {
        let offset = request.json()["offset"].as_u64().unwrap();
        let rows: Vec<Value> = (offset..(offset + 100).min(150))
            .map(|id| order(id + 1, "BTC_USDT", "OPEN"))
            .collect();
        Answer::json(json!(rows))
    });
    let all = whitebit.open_orders(Some(SPOT)).await.unwrap();
    assert_eq!(all.len(), 150);
    let found = whitebit
        .order(SPOT, &OrderId::Client("mine-140".into()))
        .await
        .unwrap();
    assert_eq!(found.order_id, "140");
    assert_eq!(found.status, OrderStatus::New);
    assert!(server.requests_to("POST", HISTORY).is_empty());
}

#[tokio::test]
async fn a_finished_order_is_found_in_the_history() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    let mut older = order(40, "BTC_USDT", "CANCELED");
    older["clientOrderId"] = json!("twice");
    older["ctime"] = json!(1_798_100_000.0);
    let mut newer = order(41, "BTC_USDT", "FILLED");
    newer["clientOrderId"] = json!("twice");
    newer["ctime"] = json!(1_798_160_000.0);
    let rows = json!({"BTC_USDT": [older, newer]});
    server.on("POST", HISTORY, Answer::json(rows));
    let found = whitebit
        .order(SPOT, &OrderId::Client("twice".into()))
        .await
        .unwrap();
    assert_eq!(found.order_id, "41");
    assert_eq!(found.status, OrderStatus::Filled);
    let error = whitebit
        .order(SPOT, &OrderId::Client("never".into()))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
}

#[tokio::test]
async fn a_failed_lookup_does_not_read_as_no_such_order() {
    let (server, whitebit) = whitebit(MarketType::Spot).await;
    server.on("POST", HISTORY, refused(503, 0, "maintenance"));
    let error = whitebit
        .order(SPOT, &OrderId::Exchange("41".into()))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unavailable);
}

#[tokio::test]
async fn the_position_mode_is_changed_only_when_it_differs() {
    let (server, whitebit) = whitebit(MarketType::Swap).await;
    let mode = json!({"hedgeMode": false});
    server.on(
        "POST",
        "/api/v4/collateral-account/hedge-mode",
        Answer::json(mode.clone()),
    );
    let update = "/api/v4/collateral-account/hedge-mode/update";
    server.on("POST", update, Answer::json(mode));
    assert_eq!(
        whitebit.position_mode(SWAP).await.unwrap(),
        PositionMode::OneWay
    );
    whitebit
        .set_position_mode(SWAP, PositionMode::OneWay)
        .await
        .unwrap();
    assert!(server.requests_to("POST", update).is_empty());
    whitebit
        .set_position_mode(SWAP, PositionMode::Hedge)
        .await
        .unwrap();
    assert_eq!(last(&server, update)["hedgeMode"], true);
}
