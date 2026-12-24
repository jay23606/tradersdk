//! Orders and positions: what is sent for them.

mod common;

use common::{algo, binance, d, fields, hedged, order, position, refused, ALGO, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp, Request};

const SWAP_ORDER: &str = "/fapi/v1/order";
const SPOT_ORDER: &str = "/api/v3/order";
const LEVERAGE: &str = "/fapi/v1/leverage";
const POSITIONS: &str = "/fapi/v3/positionRisk";
const DUAL: &str = "/fapi/v1/positionSide/dual";

/// Accept every order.
fn accept(server: &MockHttp) {
    for path in [SWAP_ORDER, SPOT_ORDER] {
        server.on("POST", path, Answer::json(order(7_310_042, "NEW")));
    }
    server.on("POST", ALGO, Answer::json(algo(91, "NEW")));
    let leverage = json!({"leverage": 10, "maxNotionalValue": "1000000", "symbol": "BTCUSDT"});
    server.on("POST", LEVERAGE, Answer::json(leverage));
}

/// The requests that change something, as `POST /path`.
fn writes(server: &MockHttp) -> Vec<String> {
    let requests = server.requests().into_iter();
    requests
        .filter(|request| request.method != "GET")
        .map(|request| format!("{} {}", request.method, request.path))
        .collect()
}

/// The fields of the last request to a path, but for the id of the order.
fn last(server: &MockHttp, method: &str, path: &str) -> Vec<(String, String)> {
    let requests = server.requests_to(method, path);
    let mut found = fields(requests.last().expect("a request"));
    found.retain(|(name, _)| !["newClientOrderId", "clientAlgoId"].contains(&name.as_str()));
    found
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let pair = |(name, value): &(&str, &str)| (name.to_string(), value.to_string());
    expected.iter().map(pair).collect()
}

fn entry(side: PositionSide) -> EntryRequest {
    let mut entry = EntryRequest::new(SWAP, side, d("100"), 10);
    entry.take_profit_percent = Some(d("10"));
    entry.stop_loss_percent = Some(d("5"));
    entry.reference_price = Some(d("47000"));
    entry
}

#[tokio::test]
async fn an_entry_places_its_exits() {
    let (server, binance) = binance(MarketType::Swap).await;
    accept(&server);
    let entry = entry(PositionSide::Long);
    let ack = binance.open_position(&entry).await.unwrap();
    assert_eq!(ack.order_id, "7310042");
    let placed = ExitLeg::Placed {
        order_id: "algo-91".into(),
    };
    assert_eq!((&ack.take_profit, &ack.stop_loss), (&placed, &placed));
    let expected = [
        "POST /fapi/v1/leverage",
        "POST /fapi/v1/order",
        "POST /fapi/v1/algoOrder",
        "POST /fapi/v1/algoOrder",
    ];
    assert_eq!(writes(&server), expected, "the leverage comes first");
    assert_eq!(
        last(&server, "POST", LEVERAGE),
        pairs(&[("symbol", "BTCUSDT"), ("leverage", "10")])
    );
    // 1000 USDT at 47000 are 0.02127 BTC.
    assert_eq!(
        last(&server, "POST", SWAP_ORDER),
        pairs(&[
            ("symbol", "BTCUSDT"),
            ("side", "BUY"),
            ("type", "MARKET"),
            ("quantity", "0.021"),
            ("newOrderRespType", "RESULT"),
        ])
    );
    let exits = server.requests_to("POST", ALGO);
    for (exit, kind, price) in [
        (&exits[0], "TAKE_PROFIT_MARKET", "51700"),
        (&exits[1], "STOP_MARKET", "44650"),
    ] {
        let mut sent = fields(exit);
        let id = sent.pop().unwrap();
        assert_eq!(id.0, "clientAlgoId");
        assert!((1..=36).contains(&id.1.len()), "{id:?}");
        let expected = pairs(&[
            ("symbol", "BTCUSDT"),
            ("side", "SELL"),
            ("type", kind),
            ("quantity", "0.021"),
            ("triggerPrice", price),
            ("workingType", "CONTRACT_PRICE"),
            ("reduceOnly", "true"),
            ("algoType", "CONDITIONAL"),
        ]);
        assert_eq!(sent, expected);
    }
}

#[tokio::test]
async fn an_exit_that_is_refused_is_reported() {
    let (server, binance) = binance(MarketType::Swap).await;
    accept(&server);
    let message = "Order would immediately trigger.";
    let answers = vec![Answer::json(algo(91, "NEW")), refused(-2021, message)];
    server.on_each("POST", ALGO, answers);
    let entry = entry(PositionSide::Long);
    let ack = binance.open_position(&entry).await.unwrap();
    assert!(matches!(ack.take_profit, ExitLeg::Placed { .. }));
    let ExitLeg::Failed { error } = &ack.stop_loss else {
        panic!("{:?}", ack.stop_loss)
    };
    assert_eq!(error.code(), Some("-2021"));
    assert_eq!(error.kind(), ErrorKind::OrderRejected);
}

#[tokio::test]
async fn an_entry_on_a_hedged_account_names_its_side() {
    for (side, name, open, close) in [
        (PositionSide::Long, "LONG", "BUY", "SELL"),
        (PositionSide::Short, "SHORT", "SELL", "BUY"),
    ] {
        let (server, binance) = binance(MarketType::Swap).await;
        accept(&server);
        hedged(&server, true);
        binance.open_position(&entry(side)).await.unwrap();
        let mut orders = server.requests_to("POST", SWAP_ORDER);
        orders.extend(server.requests_to("POST", ALGO));
        let sides: Vec<_> = orders.iter().map(|order| order.field("side")).collect();
        assert_eq!(sides, [open, close, close].map(|side| Some(side.into())));
        for order in orders {
            assert_eq!(order.field("positionSide").as_deref(), Some(name));
            assert_eq!(order.field("reduceOnly"), None, "Binance refuses it");
        }
    }
}

#[tokio::test]
async fn no_entry_without_its_leverage() {
    let (server, binance) = binance(MarketType::Swap).await;
    accept(&server);
    let message = "Leverage 200 is not valid";
    server.on("POST", LEVERAGE, refused(-4028, message));
    let entry = entry(PositionSide::Long);
    let error = binance.open_position(&entry).await.unwrap_err();
    assert_eq!(error.code(), Some("-4028"));
    assert_eq!(writes(&server), ["POST /fapi/v1/leverage"]);
}

#[tokio::test]
async fn every_side_of_a_hedged_account_is_closed() {
    let (server, binance) = binance(MarketType::Swap).await;
    accept(&server);
    let settings = json!([{"symbol": "BTCUSDT", "marginType": "CROSSED", "leverage": 10}]);
    server.on("GET", "/fapi/v1/symbolConfig", Answer::json(settings));
    let error = binance.close_position(SWAP, None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PositionNotFound);

    let rows = json!([position("LONG", "0.002"), position("SHORT", "-0.007")]);
    server.on("GET", POSITIONS, Answer::json(rows));
    let closed = binance.close_position(SWAP, None).await.unwrap();
    let sizes: Vec<_> = closed.iter().map(|one| (one.side, one.quantity)).collect();
    let expected = [
        (PositionSide::Long, d("0.002")),
        (PositionSide::Short, d("0.007")),
    ];
    assert_eq!(sizes, expected);
    let sent = |request: &Request| {
        ["side", "positionSide", "quantity", "type"].map(|name| request.field(name).unwrap())
    };
    let orders: Vec<_> = server.requests_to("POST", SWAP_ORDER);
    assert_eq!(sent(&orders[0]), ["SELL", "LONG", "0.002", "MARKET"]);
    assert_eq!(sent(&orders[1]), ["BUY", "SHORT", "0.007", "MARKET"]);

    // Without the hedge mode the order can only make the position smaller.
    let rows = json!([position("BOTH", "-0.03")]);
    server.on("GET", POSITIONS, Answer::json(rows));
    binance.close_position(SWAP, None).await.unwrap();
    let body = last(&server, "POST", SWAP_ORDER);
    assert!(
        body.contains(&("reduceOnly".into(), "true".into())),
        "{body:?}"
    );
    assert!(!body.iter().any(|(name, _)| name == "positionSide"));
}

#[tokio::test]
async fn positions_are_read() {
    let (server, binance) = binance(MarketType::Swap).await;
    let settings = json!([{
        "symbol": "BTCUSDT", "marginType": "ISOLATED", "isAutoAddMargin": false,
        "leverage": 21, "maxNotionalValue": "1000000",
    }]);
    server.on("GET", "/fapi/v1/symbolConfig", Answer::json(settings));
    let rows = json!([position("BOTH", "-0.030"), position("BOTH", "0.000")]);
    server.on("GET", POSITIONS, Answer::json(rows));
    let positions = binance.positions(Some(SWAP)).await.unwrap();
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
    assert_eq!(position.mark_price, Some(d("48028.4")));
    assert_eq!(position.unrealized_pnl, Some(d("-3.387")));
    assert_eq!(position.liquidation_price, None, "zero means none");
    assert_eq!(position.leverage, Some(d("21")));
    assert_eq!(position.margin_mode, Some(MarginMode::Isolated));
    assert_eq!(position.updated_us, Some(1_798_100_000_000_000));
    assert!(!position.hedged);
}

#[tokio::test]
async fn orders_with_a_trigger_go_where_binance_takes_them() {
    let size = Amount::Base(d("0.01"));
    let (server, swap) = binance(MarketType::Swap).await;
    accept(&server);
    let mut stop = OrderRequest::stop_market(SWAP, OrderSide::Sell, size, d("45000"));
    stop.trigger_by = Some(TriggerBy::Mark);
    let ack = swap.place_order(&stop).await.unwrap();
    assert_eq!(ack.order_id, "algo-91");
    assert_eq!(writes(&server), ["POST /fapi/v1/algoOrder"]);
    assert_eq!(
        last(&server, "POST", ALGO),
        pairs(&[
            ("symbol", "BTCUSDT"),
            ("side", "SELL"),
            ("type", "STOP_MARKET"),
            ("quantity", "0.01"),
            ("triggerPrice", "45000"),
            ("workingType", "MARK_PRICE"),
            ("algoType", "CONDITIONAL"),
        ])
    );

    let (server, spot) = common::binance(MarketType::Spot).await;
    accept(&server);
    let stop = OrderRequest::stop_market(SPOT, OrderSide::Sell, size, d("45000"));
    spot.place_order(&stop).await.unwrap();
    assert_eq!(
        last(&server, "POST", SPOT_ORDER),
        pairs(&[
            ("symbol", "BTCUSDT"),
            ("side", "SELL"),
            ("type", "STOP_LOSS"),
            ("quantity", "0.01"),
            ("stopPrice", "45000"),
            ("newOrderRespType", "FULL"),
        ])
    );
}

#[tokio::test]
async fn a_post_only_order_has_its_own_name_on_each_market() {
    let (server, swap) = binance(MarketType::Swap).await;
    accept(&server);
    let size = Amount::Base(d("0.01"));
    let mut buy = OrderRequest::limit(SWAP, OrderSide::Buy, size, d("47000"));
    buy.time_in_force = Some(TimeInForce::PostOnly);
    swap.place_order(&buy).await.unwrap();
    let sent = last(&server, "POST", SWAP_ORDER);
    for field in [("type", "LIMIT"), ("timeInForce", "GTX")] {
        assert!(sent.contains(&pairs(&[field])[0]), "{sent:?}");
    }

    let (server, spot) = common::binance(MarketType::Spot).await;
    accept(&server);
    buy.symbol = SPOT.into();
    spot.place_order(&buy).await.unwrap();
    let sent = last(&server, "POST", SPOT_ORDER);
    assert!(sent.contains(&pairs(&[("type", "LIMIT_MAKER")])[0]));
    assert!(
        !sent.iter().any(|(name, _)| name == "timeInForce"),
        "Binance refuses it: {sent:?}"
    );
}

#[tokio::test]
async fn the_answer_to_a_market_order_has_its_fill() {
    let (server, spot) = binance(MarketType::Spot).await;
    let mut row = order(7, "FILLED");
    row["type"] = json!("MARKET");
    row["executedQty"] = json!("0.01000000");
    row["cummulativeQuoteQty"] = json!("480.10500000");
    // The answer to a new order has its own name for the time.
    row.as_object_mut().unwrap().remove("updateTime");
    row["transactTime"] = json!(1_798_100_003_000_i64);
    server.on("POST", SPOT_ORDER, Answer::json(row));
    let buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("480.11")));
    let ack = spot.place_order(&buy).await.unwrap();
    assert_eq!(ack.status, OrderStatus::Filled);
    assert_eq!(ack.filled, Some(d("0.01")));
    assert_eq!(ack.avg_price, Some(d("48010.5")));
    assert_eq!(ack.ts_us, Some(1_798_100_003_000_000));
    assert_eq!(
        last(&server, "POST", SPOT_ORDER),
        pairs(&[
            ("symbol", "BTCUSDT"),
            ("side", "BUY"),
            ("type", "MARKET"),
            ("quoteOrderQty", "480.11"),
            ("newOrderRespType", "FULL"),
        ])
    );
}

#[tokio::test]
async fn exits_on_spot_are_refused_before_sending() {
    let (server, binance) = binance(MarketType::Spot).await;
    accept(&server);
    let mut buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Base(d("0.01")));
    buy.stop_loss = Some(ExitTrigger::market(d("45000")));
    let error = binance.place_order(&buy).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(writes(&server).is_empty());
}

#[tokio::test]
async fn a_conditional_order_is_found_and_cancelled() {
    let (server, binance) = binance(MarketType::Swap).await;
    server.on("GET", ALGO, Answer::json(algo(91, "NEW")));
    server.on("GET", SWAP_ORDER, common::no_order());
    let done = json!({"algoId": 91, "clientAlgoId": "mine-91", "code": "200", "msg": "success"});
    server.on("DELETE", ALGO, Answer::json(done));
    server.on("DELETE", SWAP_ORDER, refused(-2011, "Unknown order sent."));

    // Its id says where it is.
    let id = OrderId::Exchange("algo-91".into());
    binance.cancel_order(SWAP, &id).await.unwrap();
    assert_eq!(writes(&server), ["DELETE /fapi/v1/algoOrder"]);
    let expected = pairs(&[("symbol", "BTCUSDT"), ("algoId", "91")]);
    let sent = last(&server, "DELETE", ALGO);
    assert!(sent.contains(&expected[1]), "{sent:?}");
    let order = binance.order(SWAP, &id).await.unwrap();
    assert_eq!(order.order_id, "algo-91");
    assert_eq!(order.order_type, Some(OrderType::StopMarket));
    assert_eq!(order.trigger_price, Some(d("45000")));
    assert_eq!(order.status, OrderStatus::New);
    assert!(order.reduce_only);

    // An id of the client does not, so both places are looked in.
    let id = OrderId::Client("mine-91".into());
    binance.cancel_order(SWAP, &id).await.unwrap();
    assert_eq!(
        writes(&server)[1..],
        ["DELETE /fapi/v1/order", "DELETE /fapi/v1/algoOrder"]
    );
    let order = binance.order(SWAP, &id).await.unwrap();
    assert_eq!(order.client_order_id.as_deref(), Some("mine-91"));

    // Any other refusal ends the search.
    let answer = refused(-2015, "Invalid API-key, IP, or permissions for action.");
    server.on("DELETE", SWAP_ORDER, answer);
    let error = binance.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
    assert_eq!(server.requests_to("DELETE", ALGO).len(), 2);
}

#[tokio::test]
async fn a_trigger_that_fired_is_read_with_its_fill() {
    let (server, binance) = binance(MarketType::Swap).await;
    let id = OrderId::Exchange("algo-91".into());
    for (filled, status) in [
        ("0.021", OrderStatus::Filled),
        ("0", OrderStatus::Cancelled),
    ] {
        let mut row = algo(91, "FINISHED");
        row["actualQty"] = json!(filled);
        row["actualPrice"] = json!("44990.5");
        row["actualOrderId"] = json!("7310099");
        server.on("GET", ALGO, Answer::json(row));
        let order = binance.order(SWAP, &id).await.unwrap();
        assert_eq!((order.status, order.filled), (status, d(filled)));
    }
}

#[tokio::test]
async fn all_orders_are_cancelled() {
    const ALL: [&str; 2] = ["/fapi/v1/allOpenOrders", "/fapi/v1/algoOpenOrders"];
    let (server, swap) = binance(MarketType::Swap).await;
    for path in ALL {
        let done = json!({"code": 200, "msg": "The operation of cancel all open order is done."});
        server.on("DELETE", path, Answer::json(done));
    }
    swap.cancel_all_orders(Some(SWAP)).await.unwrap();
    let names = |path: &str| -> Vec<Option<String>> {
        let requests = server.requests_to("DELETE", path);
        requests.iter().map(|it| it.field("symbol")).collect()
    };
    for path in ALL {
        assert_eq!(names(path), [Some("BTCUSDT".into())]);
    }

    // Without a symbol every instrument with an open order gets its request.
    let mut other = algo(92, "NEW");
    other["symbol"] = json!("BTCUSDC");
    server.on(
        "GET",
        "/fapi/v1/openOrders",
        Answer::json(json!([order(1, "NEW")])),
    );
    let algos = json!([algo(91, "NEW"), other]);
    server.on("GET", "/fapi/v1/openAlgoOrders", Answer::json(algos));
    let message = "Invalid API-key, IP, or permissions for action.";
    server.on("DELETE", ALL[0], refused(-2015, message));
    let error = swap.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
    for path in ALL {
        let expected = ["BTCUSDC", "BTCUSDT"].map(|name| Some(name.into()));
        assert_eq!(names(path)[1..], expected, "a refusal ends nothing");
    }

    // Spot has an error for a pair without orders.
    let (server, spot) = common::binance(MarketType::Spot).await;
    let path = "/api/v3/openOrders";
    server.on("DELETE", path, refused(-2011, "Unknown order sent."));
    spot.cancel_all_orders(Some(SPOT)).await.unwrap();
    assert_eq!(writes(&server), ["DELETE /api/v3/openOrders"]);
}

#[tokio::test]
async fn an_order_is_changed() {
    let (server, binance) = binance(MarketType::Swap).await;
    let mut row = order(77, "NEW");
    row["side"] = json!("SELL");
    row["reduceOnly"] = json!(true);
    server.on("GET", SWAP_ORDER, Answer::json(row));
    server.on("PUT", SWAP_ORDER, Answer::json(order(77, "NEW")));
    let id = OrderId::Client("mine-77".into());
    // Binance wants the side, the size and the price each time.
    for (size, price, expected) in [
        (Some("0.0219"), Some("47000.04"), ("0.021", "47000")),
        (Some("0.04"), None, ("0.04", "47000.1")),
        (None, Some("46000"), ("0.05", "46000")),
    ] {
        let edit = binance.edit_order(SWAP, &id, size.map(d), price.map(d));
        let edited = edit.await.unwrap();
        assert_eq!(edited.order_id, "77");
        assert_eq!(edited.client_order_id.as_deref(), Some("mine-77"));
        assert_eq!(
            last(&server, "PUT", SWAP_ORDER),
            pairs(&[
                ("symbol", "BTCUSDT"),
                ("orderId", "77"),
                ("side", "SELL"),
                ("quantity", expected.0),
                ("price", expected.1),
                ("reduceOnly", "true"),
            ])
        );
    }
    for size in [None, Some(d("0.0001"))] {
        let error = binance.edit_order(SWAP, &id, size, None).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    }
    assert_eq!(server.requests_to("PUT", SWAP_ORDER).len(), 3);

    let id = OrderId::Exchange("algo-91".into());
    server.on("GET", ALGO, Answer::json(algo(91, "NEW")));
    let error = binance.edit_order(SWAP, &id, Some(d("0.01")), None).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::Unsupported);
}

#[tokio::test]
async fn the_modes_of_the_account_are_read_and_set() {
    let (server, binance) = binance(MarketType::Swap).await;
    for (on, mode) in [(false, PositionMode::OneWay), (true, PositionMode::Hedge)] {
        hedged(&server, on);
        assert_eq!(binance.position_mode(SWAP).await.unwrap(), mode);
    }
    // The answer for a mode that is set already.
    server.on(
        "POST",
        DUAL,
        refused(-4059, "No need to change position side."),
    );
    let set = binance.set_position_mode(SWAP, PositionMode::Hedge);
    set.await.unwrap();
    assert_eq!(
        last(&server, "POST", DUAL),
        pairs(&[("dualSidePosition", "true")])
    );
    let message = "Position side cannot be changed if there exists position.";
    server.on("POST", DUAL, refused(-4068, message));
    let set = binance.set_position_mode(SWAP, PositionMode::OneWay).await;
    assert_eq!(set.unwrap_err().code(), Some("-4068"));

    let path = "/fapi/v1/marginType";
    server.on(
        "POST",
        path,
        refused(-4046, "No need to change margin type."),
    );
    let set = binance.set_margin_mode(SWAP, MarginMode::Isolated);
    set.await.unwrap();
    assert_eq!(
        last(&server, "POST", path),
        pairs(&[("symbol", "BTCUSDT"), ("marginType", "ISOLATED")])
    );
    let message = "Margin type cannot be changed if there exists open orders.";
    server.on("POST", path, refused(-4047, message));
    let set = binance.set_margin_mode(SWAP, MarginMode::Cross).await;
    assert_eq!(set.unwrap_err().code(), Some("-4047"));
}

#[tokio::test]
async fn an_order_is_read_with_its_fill() {
    let (server, binance) = binance(MarketType::Spot).await;
    let id = OrderId::Exchange("7310042".into());
    server.on("GET", SPOT_ORDER, common::no_order());
    let error = binance.order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);

    let mut row = order(7_310_042, "CANCELED");
    row["executedQty"] = json!("0.02000000");
    row["cummulativeQuoteQty"] = json!("939.99000000");
    server.on("GET", SPOT_ORDER, Answer::json(row));
    let order = binance.order(SPOT, &id).await.unwrap();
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
    assert_eq!(order.symbol, SPOT);
    assert_eq!(order.client_order_id.as_deref(), Some("mine-7310042"));
    assert_eq!(order.created_us, Some(1_798_100_000_000_000));
}

#[tokio::test]
async fn an_unreadable_order_is_an_error() {
    let (server, binance) = binance(MarketType::Swap).await;
    let row: Value = json!({"symbol": "BTCUSDT", "orderId": 7});
    server.on("GET", SWAP_ORDER, Answer::json(row));
    let id = OrderId::Exchange("7".into());
    let error = binance.order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}

#[tokio::test]
async fn an_order_with_an_unknown_outcome_keeps_its_id() {
    let timeout = "Timeout waiting for response from backend server.";
    let answers = [
        Answer::Drop,
        refused(-1007, timeout).with_status(408),
        refused(-1006, "An unexpected response was received."),
        Answer::text(503, "Service Unavailable"),
    ];
    for answer in answers {
        let (server, binance) = binance(MarketType::Swap).await;
        server.on("POST", SWAP_ORDER, answer);
        let mut buy = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")));
        buy.client_order_id = Some("mine-1".into());
        let error = binance.place_order(&buy).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
        assert_eq!(error.client_order_id(), Some("mine-1"));
        assert_eq!(server.requests_to("POST", SWAP_ORDER).len(), 1);
    }
}
