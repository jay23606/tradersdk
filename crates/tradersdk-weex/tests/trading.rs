//! Orders and positions: what is sent for them.

mod common;

use common::{contract_order, d, refused, spot_order, weex, SPOT, SWAP};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp};

const ORDER: &str = "/capi/v3/order";
const ALGO_ORDER: &str = "/capi/v3/algoOrder";
const LEVERAGE: &str = "/capi/v3/account/leverage";
const SPOT_ORDER: &str = "/api/v3/order";

fn answered(id: &str) -> Answer {
    Answer::json(json!({
        "orderId": id, "clientOrderId": "", "success": true,
        "errorCode": "", "errorMessage": ""
    }))
}

fn not_done(code: &str, message: &str) -> Value {
    json!({
        "orderId": "77", "clientOrderId": "", "success": false,
        "errorCode": code, "errorMessage": message
    })
}

/// The requests that may change something.
fn writes(server: &MockHttp) -> Vec<String> {
    server
        .requests()
        .into_iter()
        .filter(|request| request.method != "GET")
        .map(|request| format!("{} {}", request.method, request.path))
        .collect()
}

fn only_body(server: &MockHttp, path: &str) -> Value {
    let requests = server.requests_to("POST", path);
    assert_eq!(requests.len(), 1, "{requests:?}");
    requests[0].json()
}

fn base(size: &str) -> Amount {
    Amount::Base(d(size))
}

fn settings(server: &MockHttp) {
    server.on(
        "GET",
        "/capi/v3/account/symbolConfig",
        Answer::json(json!([{
            "symbol": "BTCUSDT", "marginType": "CROSSED", "separatedType": "COMBINED",
            "crossLeverage": "20", "isolatedLongLeverage": "20", "isolatedShortLeverage": "20"
        }])),
    );
}

#[tokio::test]
async fn a_lost_answer_sends_the_order_once() {
    for (market, symbol, path) in [
        (MarketType::Swap, SWAP, ORDER),
        (MarketType::Spot, SPOT, SPOT_ORDER),
    ] {
        let (server, trader) = weex(market).await;
        server.on("POST", path, Answer::Drop);
        let order =
            OrderRequest::market(symbol, OrderSide::Buy, base("0.01")).client_order_id("mine-1");
        let error = trader.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
        assert_eq!(error.client_order_id(), Some("mine-1"));
        assert_eq!(writes(&server), [format!("POST {path}")]);
    }
}

#[tokio::test]
async fn an_order_the_exchange_did_not_take_is_an_error() {
    let (server, swap) = weex(MarketType::Swap).await;
    let answer = not_done("FAILED_PRECONDITION", "insufficient balance");
    server.on("POST", ORDER, Answer::json(answer));
    let order = OrderRequest::market(SWAP, OrderSide::Buy, base("0.01"));
    let error = swap.place_order(&order).await.unwrap_err();
    assert!(error.message().contains("insufficient balance"), "{error}");
    assert_eq!(writes(&server).len(), 1);
}

#[tokio::test]
async fn spot_orders_never_go_to_the_contracts() {
    let (server, spot) = weex(MarketType::Spot).await;
    server.on("POST", SPOT_ORDER, answered("7310042"));
    server.on("DELETE", SPOT_ORDER, answered("7310042"));
    let order = OrderRequest::limit(SPOT, OrderSide::Buy, base("0.01"), d("45000.123"));
    spot.place_order(&order).await.unwrap();
    let id = OrderId::Exchange("7310042".into());
    spot.cancel_order(SPOT, &id).await.unwrap();
    let body = only_body(&server, SPOT_ORDER);
    assert_eq!(body["price"], "45000.12");
    assert_eq!(body["timeInForce"], "GTC");
    for field in ["positionSide", "reduceOnly"] {
        assert!(body[field].is_null(), "{field} is not for spot");
    }
    let paths = server.requests().into_iter().map(|request| request.path);
    for path in paths {
        assert!(path.starts_with("/api/v3/"), "{path}");
    }
}

#[tokio::test]
async fn an_order_names_the_side_of_its_position() {
    use OrderSide::{Buy, Sell};
    for (side, reduce_only, position) in [
        (Buy, false, "LONG"),
        (Sell, false, "SHORT"),
        (Sell, true, "LONG"),
        (Buy, true, "SHORT"),
    ] {
        let (server, swap) = weex(MarketType::Swap).await;
        server.on("POST", ORDER, answered("7310042"));
        let order = OrderRequest::market(SWAP, side, base("0.01")).reduce_only(reduce_only);
        swap.place_order(&order).await.unwrap();
        let body = only_body(&server, ORDER);
        assert_eq!(body["positionSide"], position, "{side:?} {reduce_only}");
        assert_eq!(body["reduceOnly"] == true, reduce_only);
    }
}

#[tokio::test]
async fn sizes_are_rounded_down_and_too_small_ones_refused() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on("POST", ORDER, answered("7310042"));
    let order = OrderRequest::market(SWAP, OrderSide::Buy, base("0.00123456"));
    swap.place_order(&order).await.unwrap();
    assert_eq!(only_body(&server, ORDER)["quantity"], "0.0012");

    let order = OrderRequest::market(SWAP, OrderSide::Buy, base("0.00001"));
    let error = swap.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(writes(&server).len(), 1);
}

#[tokio::test]
async fn exits_go_with_the_order_or_nothing_is_sent() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on("POST", ORDER, answered("7310042"));
    let order = OrderRequest::limit(SWAP, OrderSide::Buy, base("0.01"), d("47000"))
        .take_profit(ExitTrigger::market(d("51700")))
        .stop_loss(ExitTrigger::market(d("44650")).trigger_by(TriggerBy::Mark));
    let ack = swap.place_order(&order).await.unwrap();
    assert_eq!(
        (ack.take_profit, ack.stop_loss),
        (ExitLeg::Attached, ExitLeg::Attached)
    );
    let body = only_body(&server, ORDER);
    assert_eq!(
        (&body["tpTriggerPrice"], &body["slTriggerPrice"]),
        (&json!("51700"), &json!("44650"))
    );
    assert_eq!(
        (&body["TpWorkingType"], &body["SlWorkingType"]),
        (&json!("CONTRACT_PRICE"), &json!("MARK_PRICE"))
    );

    // An exit the exchange cannot hold stops the whole order.
    let limit_exit = ExitTrigger {
        trigger_price: d("44650"),
        order_price: Some(d("44600")),
        trigger_by: None,
    };
    let order = OrderRequest::market(SWAP, OrderSide::Buy, base("0.01"))
        .take_profit(ExitTrigger::market(d("51700")))
        .stop_loss(limit_exit);
    assert!(swap.place_order(&order).await.is_err());
    assert_eq!(writes(&server).len(), 1);
}

#[tokio::test]
async fn trigger_orders_go_to_their_own_path() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on("POST", ALGO_ORDER, answered("88"));
    let order = OrderRequest::stop_market(SWAP, OrderSide::Sell, base("0.01"), d("45000"))
        .reduce_only(true)
        .client_order_id("stop-1");
    let ack = swap.place_order(&order).await.unwrap();
    assert_eq!(ack.order_id, "algo-88");
    let body = only_body(&server, ALGO_ORDER);
    assert_eq!(body["type"], "STOP_MARKET");
    assert_eq!(body["triggerPrice"], "45000");
    assert_eq!(body["clientAlgoId"], "stop-1");
    assert_eq!(body["positionSide"], "LONG");

    let mut limit = OrderRequest::new(SWAP, OrderSide::Sell, OrderType::StopLimit, base("0.01"))
        .time_in_force(TimeInForce::IOC);
    (limit.price, limit.trigger_price) = (Some(d("44900")), Some(d("45000")));
    let market = OrderRequest::stop_market(SWAP, OrderSide::Sell, base("0.01"), d("45000"))
        .time_in_force(TimeInForce::FOK);
    for order in [limit, market] {
        assert!(swap.place_order(&order).await.is_err(), "{order:?}");
    }
    assert_eq!(writes(&server).len(), 1);

    server.on("DELETE", ALGO_ORDER, answered("88"));
    let id = OrderId::Exchange(ack.order_id);
    swap.cancel_order(SWAP, &id).await.unwrap();
    let sent = server.requests_to("DELETE", ALGO_ORDER);
    assert_eq!(sent[0].field("orderId").as_deref(), Some("88"));
}

#[tokio::test]
async fn no_entry_without_its_leverage() {
    let (server, swap) = weex(MarketType::Swap).await;
    settings(&server);
    server.on("POST", ORDER, answered("7310042"));
    server.on(
        "POST",
        LEVERAGE,
        refused(-3007, "leverage is above the limit"),
    );
    let mut entry = EntryRequest::new(SWAP, PositionSide::Long, d("100"), 10);
    entry.reference_price = Some(d("47000"));
    assert!(swap.open_position(&entry).await.is_err());
    assert_eq!(writes(&server), [format!("POST {LEVERAGE}")]);

    server.on("POST", LEVERAGE, Answer::json(json!({"symbol": "BTCUSDT"})));
    swap.open_position(&entry).await.unwrap();
    assert_eq!(only_body(&server, ORDER)["side"], "BUY");
}

#[tokio::test]
async fn an_unknown_direction_sends_nothing() {
    let (server, swap) = weex(MarketType::Swap).await;
    for direction in ["", "up"] {
        let sent = tradersdk_core::traits::ExchangeTrader::execute_fast_entry(
            &swap,
            SWAP,
            direction,
            100.0,
            10,
            None,
            None,
            Some(47000.0),
        )
        .await;
        assert!(sent.is_err(), "{direction:?}");
    }
    assert!(writes(&server).is_empty());
}

#[tokio::test]
async fn a_cancel_takes_any_spelling_of_the_symbol() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on("DELETE", ORDER, answered("7310042"));
    for symbol in [SWAP, "BTCUSDT", "BTC/USDT", "btc-usdt"] {
        assert!(
            tradersdk_core::traits::ExchangeTrader::cancel_order(&swap, symbol, "7310042")
                .await
                .unwrap()
        );
    }
    assert_eq!(server.requests_to("DELETE", ORDER).len(), 4);
}

#[tokio::test]
async fn an_order_is_cancelled_by_its_client_id() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on(
        "DELETE",
        ORDER,
        Answer::json(not_done("ORDER_NOT_FOUND", "order not found")),
    );
    let mut waiting = contract_order("88", "UNTRIGGERED");
    waiting.as_object_mut().unwrap().remove("clientOrderId");
    waiting.as_object_mut().unwrap().remove("orderId");
    waiting["algoId"] = json!("88");
    waiting["clientAlgoId"] = json!("stop-1");
    server.on(
        "GET",
        "/capi/v3/openAlgoOrders",
        Answer::json(json!([waiting])),
    );
    server.on("DELETE", ALGO_ORDER, answered("88"));
    let id = OrderId::Client("stop-1".into());
    swap.cancel_order(SWAP, &id).await.unwrap();
    assert_eq!(server.requests_to("DELETE", ALGO_ORDER).len(), 1);

    let id = OrderId::Client("nobody".into());
    let error = swap.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound, "{error}");
}

#[tokio::test]
async fn an_order_that_stays_fails_the_cancel_of_all() {
    let (server, swap) = weex(MarketType::Swap).await;
    let done = json!({"orderId": "11", "success": true});
    server.on(
        "DELETE",
        "/capi/v3/allOpenOrders",
        Answer::json(json!([done, not_done("FAILED_PRECONDITION", "busy")])),
    );
    server.on("DELETE", "/capi/v3/algoOpenOrders", Answer::json(json!([])));
    let error = swap.cancel_all_orders(Some(SWAP)).await.unwrap_err();
    assert!(error.message().contains("77"), "{error}");
    // The trigger orders are cancelled all the same.
    assert_eq!(writes(&server).len(), 2);
}

#[tokio::test]
async fn spot_cancels_all_one_symbol_at_a_time() {
    let (server, spot) = weex(MarketType::Spot).await;
    server.on(
        "GET",
        "/api/v3/openOrders",
        Answer::json(json!([spot_order("1", "NEW"), spot_order("2", "NEW")])),
    );
    server.on("DELETE", "/api/v3/openOrders", Answer::json(json!([])));
    spot.cancel_all_orders(None).await.unwrap();
    let sent = server.requests_to("DELETE", "/api/v3/openOrders");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].field("symbol").as_deref(), Some("BTCUSDT"));

    let stays = Answer::json(json!([not_done("FAILED_PRECONDITION", "busy")]));
    server.on("DELETE", "/api/v3/openOrders", stays);
    let error = spot.cancel_all_orders(Some(SPOT)).await.unwrap_err();
    assert!(error.message().contains("77"), "{error}");
}

#[tokio::test]
async fn a_lost_change_names_the_new_order() {
    let (server, spot) = weex(MarketType::Spot).await;
    server.on("GET", SPOT_ORDER, Answer::json(spot_order("1", "NEW")));
    let path = "/api/v3/order/cancelReplace";
    server.on("POST", path, Answer::Drop);
    let id = OrderId::Exchange("1".into());
    let error = spot
        .edit_order(SPOT, &id, None, Some(d("50000")))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
    let sent = only_body(&server, path);
    assert_eq!(error.client_order_id(), sent["newClientOrderId"].as_str());
    assert!(error.client_order_id().is_some());
}

fn held(side: &str, size: &str) -> Value {
    json!({
        "id": 1, "asset": "USDT", "symbol": "BTCUSDT", "side": side,
        "marginType": "CROSSED", "separatedMode": "COMBINED", "leverage": "10",
        "size": size, "openValue": "470", "unrealizePnl": "-1.5",
        "createdTime": 1798100000000_i64, "updatedTime": 1798100000000_i64
    })
}

fn holding(server: &MockHttp, rows: Value) {
    server.on(
        "GET",
        "/capi/v3/account/accountConfig",
        Answer::json(json!({"dualSidePosition": true})),
    );
    server.on(
        "GET",
        "/capi/v3/account/position/singlePosition",
        Answer::json(rows),
    );
}

#[tokio::test]
async fn a_position_is_closed_on_its_side() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on("POST", ORDER, answered("7310042"));
    holding(
        &server,
        json!([held("LONG", "0.01"), held("SHORT", "0.02")]),
    );
    let closed = swap.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 2);
    let sent: Vec<Value> = server
        .requests_to("POST", ORDER)
        .iter()
        .map(|request| request.json())
        .collect();
    let named: Vec<_> = sent
        .iter()
        .map(|body| {
            (
                body["side"].as_str().unwrap(),
                body["positionSide"].as_str().unwrap(),
                body["quantity"].as_str().unwrap(),
                body["reduceOnly"] == true,
            )
        })
        .collect();
    assert_eq!(
        named,
        [
            ("SELL", "LONG", "0.01", true),
            ("BUY", "SHORT", "0.02", true)
        ]
    );
}

#[tokio::test]
async fn a_close_that_fails_in_part_is_a_failure() {
    let (server, swap) = weex(MarketType::Swap).await;
    server.on_each(
        "POST",
        ORDER,
        vec![
            answered("7310042"),
            Answer::json(not_done("FAILED_PRECONDITION", "busy")),
        ],
    );
    holding(
        &server,
        json!([held("LONG", "0.01"), held("SHORT", "0.02")]),
    );
    let result = tradersdk_core::traits::ExchangeTrader::close_position(&swap, SWAP)
        .await
        .unwrap();
    assert!(!result.success);
    let error = result.error.unwrap();
    assert!(error.contains("0.02 is still open"), "{error}");
}

#[tokio::test]
async fn a_server_that_is_down_fails_every_call_and_takes_no_order() {
    for market in [MarketType::Swap, MarketType::Spot] {
        let (server, trader) = weex(market).await;
        trader.instruments().await.unwrap();
        let symbol = match market {
            MarketType::Swap => SWAP,
            MarketType::Spot => SPOT,
        };
        let down = Answer::text(503, "<html>maintenance</html>");
        for method in ["GET", "POST", "DELETE"] {
            server.on(method, "*", down.clone());
            server.on(method, "/*/*", down.clone());
        }
        let prefix = match market {
            MarketType::Swap => "/capi/v3",
            MarketType::Spot => "/api/v3",
        };
        for method in ["GET", "POST", "DELETE"] {
            for path in ["/*", "/*/*", "/*/*/*"] {
                server.on(method, &format!("{prefix}{path}"), down.clone());
            }
        }
        let id = OrderId::Exchange("1".into());
        let order = OrderRequest::market(symbol, OrderSide::Buy, base("0.01"));
        let failed = [
            trader.ticker(symbol).await.is_err(),
            trader.order_book(symbol, 5).await.is_err(),
            trader.candles(symbol, Interval::M1, None, 5).await.is_err(),
            trader.public_trades(symbol, 5).await.is_err(),
            trader.server_time_us().await.is_err(),
            trader.balances().await.is_err(),
            trader.order(symbol, &id).await.is_err(),
            trader.open_orders(Some(symbol)).await.is_err(),
            trader.order_history(Some(symbol), None, 5).await.is_err(),
            trader.fills(Some(symbol), None, 5).await.is_err(),
            trader.cancel_order(symbol, &id).await.is_err(),
            trader.cancel_all_orders(Some(symbol)).await.is_err(),
        ];
        assert_eq!(failed, [true; 12], "{market:?}");
        let error = trader.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
        assert_eq!(
            server.requests_to("POST", &format!("{prefix}/order")).len(),
            1
        );
    }
}

#[tokio::test]
async fn a_server_that_never_answers_is_an_error() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    let config = ExchangeConfig::new(MarketType::Swap).http_host(format!("http://{address}"));
    let swap = tradersdk_weex::WeexTrader::with_config(config).unwrap();
    let started = Instant::now();
    assert!(swap.server_time_us().await.is_err());
    // Three tries of ten seconds.
    assert!(started.elapsed() < Duration::from_secs(45));
}

#[tokio::test]
async fn what_an_account_cannot_do_is_not_listed() {
    let (_server, swap) = weex(MarketType::Swap).await;
    let (_server_spot, spot) = weex(MarketType::Spot).await;
    for (trader, has, lacks) in [
        (
            &swap,
            [Capability::Positions, Capability::SetLeverage],
            [Capability::EditOrder, Capability::PositionMode],
        ),
        (
            &spot,
            [Capability::EditOrder, Capability::PlaceOrder],
            [Capability::Positions, Capability::FundingRate],
        ),
    ] {
        for capability in has {
            assert!(trader.capabilities().has(capability), "{capability:?}");
        }
        for capability in lacks {
            assert!(!trader.capabilities().has(capability), "{capability:?}");
        }
    }
    assert!(!swap.capabilities().has(Capability::OpenInterestHistory));
}

#[tokio::test]
async fn the_test_network_has_no_streams_and_no_spot() {
    let config = ExchangeConfig::new(MarketType::Swap)
        .testnet(true)
        .credentials(tradersdk_testkit::credentials());
    let swap = tradersdk_weex::WeexTrader::with_config(config).unwrap();
    assert!(!swap.capabilities().has(Capability::AccountEvents));
    assert!(swap.account_events(8).await.is_err());

    let config = ExchangeConfig::new(MarketType::Spot).testnet(true);
    assert!(tradersdk_weex::WeexTrader::with_config(config).is_err());
}
