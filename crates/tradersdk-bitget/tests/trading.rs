//! Orders and positions: what is sent for them.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::MockHttp;

const LEVERAGE: &str = "/api/v2/mix/account/set-leverage";
const POSITIONS: &str = "/api/v2/mix/position/single-position";
const CANCEL: &str = "/api/v2/mix/order/cancel-order";
const CANCEL_PLAN: &str = "/api/v2/mix/order/cancel-plan-order";
const PLANS: &str = "/api/v2/mix/order/orders-plan-pending";
const SPOT_CANCEL: &str = "/api/v2/spot/trade/cancel-order";

fn accept(server: &MockHttp) {
    for path in [PLACE, PLACE_PLAN, PLACE_SPOT] {
        server.on(
            "POST",
            path,
            ok(json!({"orderId": "7310042", "clientOid": "x"})),
        );
    }
}

/// The bodies of the requests to a path.
fn sent(server: &MockHttp, path: &str) -> Vec<Value> {
    let requests = server.requests_to("POST", path);
    requests.iter().map(|request| request.json()).collect()
}

fn position(side: &str, total: &str, mode: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "marginCoin": "USDT", "holdSide": side, "total": total,
        "openPriceAvg": "47000", "markPrice": "47100", "liquidationPrice": "0",
        "leverage": "10", "marginMode": "crossed", "marginSize": "1", "unrealizedPL": "0.7",
        "posMode": mode, "uTime": "1798106000000",
    })
}

fn entry(side: PositionSide) -> EntryRequest {
    let mut entry = EntryRequest::new(SWAP, side, d("100"), 10);
    entry.take_profit_percent = Some(d("10"));
    entry.stop_loss_percent = Some(d("5"));
    entry.reference_price = Some(d("47000"));
    entry
}

#[tokio::test]
async fn an_entry_carries_its_exits_to_the_right_side_of_the_price() {
    for (side, name, profit, loss) in [
        (PositionSide::Long, "buy", "51700", "44650"),
        (PositionSide::Short, "sell", "42300", "49350"),
    ] {
        let (server, bitget) = bitget(MarketType::Swap).await;
        accept(&server);
        server.on("POST", LEVERAGE, ok(json!({})));
        let ack = bitget.open_position(&entry(side)).await.unwrap();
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
        assert_eq!(writes, [LEVERAGE, PLACE], "the leverage comes first");
        assert_eq!(sent(&server, LEVERAGE)[0]["leverage"], "10");
        let body = &sent(&server, PLACE)[0];
        // 1000 USDT at 47000 are 0.02127 BTC, and the step is 0.0001.
        assert_eq!(body["size"], "0.0212");
        assert_eq!(body["side"], name);
        assert_eq!(body["presetStopSurplusPrice"], profit);
        assert_eq!(body["presetStopLossPrice"], loss);
        assert_eq!(
            (
                &body["marginMode"],
                &body["marginCoin"],
                &body["reduceOnly"]
            ),
            (&json!("crossed"), &json!("USDT"), &json!("NO"))
        );
        // The mode of the account decides whether a trade side is sent with it.
        assert!(body["tradeSide"].is_null() || body["tradeSide"] == "open");
        assert_eq!(body["clientOid"], json!(ack.client_order_id));
    }
}

/// The sides agree with the request vectors of ccxt (MIT),
/// `ts/src/test/static/request/bitget.json`: in a hedged account a closing buy
/// is sent as `sell` and `close`.
#[tokio::test]
async fn a_hedged_account_opens_and_closes_by_trade_side() {
    for (side, name) in [(PositionSide::Long, "buy"), (PositionSide::Short, "sell")] {
        let (server, bitget) = bitget(MarketType::Swap).await;
        accept(&server);
        server.on("GET", SETTINGS, settings("isolated", "hedge_mode"));
        server.on("POST", LEVERAGE, ok(json!({})));
        server.on(
            "GET",
            POSITIONS,
            ok(json!([position(
                match side {
                    PositionSide::Long => "long",
                    PositionSide::Short => "short",
                },
                "0.007",
                "hedge_mode",
            )])),
        );
        bitget.open_position(&entry(side)).await.unwrap();
        let body = &sent(&server, PLACE)[0];
        assert_eq!(
            (&body["side"], &body["tradeSide"], &body["marginMode"]),
            (&json!(name), &json!("open"), &json!("isolated"))
        );
        assert!(body["reduceOnly"].is_null());
        // Isolated margin has a leverage for each side.
        let sides: Vec<_> = sent(&server, LEVERAGE)
            .iter()
            .map(|body| body["holdSide"].clone())
            .collect();
        assert_eq!(sides, [json!("long"), json!("short")]);

        bitget.close_position(SWAP, None).await.unwrap();
        let body = &sent(&server, PLACE)[1];
        assert_eq!(
            (&body["side"], &body["tradeSide"], &body["size"]),
            (&json!(name), &json!("close"), &json!("0.007"))
        );
    }
}

#[tokio::test]
async fn every_side_of_a_hedged_account_is_closed() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    accept(&server);
    server.on("GET", SETTINGS, settings("crossed", "hedge_mode"));
    server.on(
        "GET",
        POSITIONS,
        ok(json!([
            position("long", "0.002", "hedge_mode"),
            position("short", "0.007", "hedge_mode")
        ])),
    );
    let closed = bitget.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 2);
    let sides: Vec<_> = sent(&server, PLACE)
        .iter()
        .map(|body| (body["side"].clone(), body["tradeSide"].clone()))
        .collect();
    assert_eq!(
        sides,
        [
            (json!("buy"), json!("close")),
            (json!("sell"), json!("close"))
        ]
    );
    let request = &server.requests_to("GET", POSITIONS)[0];
    assert_eq!(request.field("marginCoin").as_deref(), Some("USDT"));
}

#[tokio::test]
async fn a_one_way_position_is_closed_with_reduce_only() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    accept(&server);
    server.on(
        "GET",
        POSITIONS,
        ok(json!([position("short", "0.007", "one_way_mode")])),
    );
    let closed = bitget.close_position(SWAP, None).await.unwrap();
    assert_eq!(
        (closed[0].side, closed[0].quantity),
        (PositionSide::Short, d("0.007"))
    );
    let body = &sent(&server, PLACE)[0];
    assert_eq!(
        (&body["side"], &body["reduceOnly"], &body["orderType"]),
        (&json!("buy"), &json!("YES"), &json!("market"))
    );
    assert!(body["tradeSide"].is_null());

    // The side of the position does not turn the order round.
    let close = OrderRequest::market(SWAP, OrderSide::Sell, Amount::Base(d("0.01")))
        .position_side(PositionSide::Long);
    bitget.place_order(&close).await.unwrap();
    let body = &sent(&server, PLACE)[1];
    assert_eq!(
        (&body["side"], &body["reduceOnly"]),
        (&json!("sell"), &json!("YES"))
    );

    server.on("GET", POSITIONS, ok(json!([])));
    let error = bitget.close_position(SWAP, None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PositionNotFound);
    server.on(
        "GET",
        POSITIONS,
        refused("40017", "Parameter verification failed"),
    );
    let error = bitget.close_position(SWAP, None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, PLACE).len(), 2);
}

#[tokio::test]
async fn positions_are_read() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    server.on(
        "GET",
        POSITIONS,
        ok(json!([position("short", "0.03", "one_way_mode")])),
    );
    let positions = bitget.positions(Some(SWAP)).await.unwrap();
    let [position] = positions.as_slice() else {
        panic!("{positions:?}")
    };
    assert_eq!(
        (position.symbol.as_str(), position.side, position.quantity),
        (SWAP, PositionSide::Short, d("0.03"))
    );
    assert_eq!(position.entry_price, Some(d("47000")));
    assert_eq!(position.liquidation_price, None);
    assert_eq!(position.updated_us, Some(1_798_106_000_000_000));
    assert!(!position.hedged);
}

#[tokio::test]
async fn an_unknown_position_side_is_an_error() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    server.on(
        "GET",
        POSITIONS,
        ok(json!([position("sideways", "0.03", "one_way_mode")])),
    );
    let error = bitget.positions(Some(SWAP)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}

#[tokio::test]
async fn only_the_codes_that_say_it_is_set_already_pass_for_leverage() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    accept(&server);
    server.on(
        "POST",
        LEVERAGE,
        refused("45054", "leverage has not changed"),
    );
    bitget.set_leverage(SWAP, 10).await.unwrap();

    server.on(
        "POST",
        LEVERAGE,
        refused("45040", "the leverage is too high"),
    );
    let error = bitget
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("45040"));
    assert!(sent(&server, PLACE).is_empty());
}

#[tokio::test]
async fn a_trigger_has_to_be_on_the_side_of_the_price_bitget_waits_for() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    accept(&server);
    let size = Amount::Base(d("0.01"));
    let stop = OrderRequest::stop_market(SWAP, OrderSide::Sell, size, d("45000"));
    bitget.place_order(&stop).await.unwrap();
    let body = &sent(&server, PLACE_PLAN)[0];
    assert_eq!(
        (
            &body["planType"],
            &body["triggerPrice"],
            &body["triggerType"]
        ),
        (&json!("normal_plan"), &json!("45000"), &json!("fill_price"))
    );
    assert_eq!(body["reduceOnly"], "no");

    // The price is 48207: this one would fire at once.
    let stop = OrderRequest::stop_market(SWAP, OrderSide::Sell, size, d("50000"));
    let error = bitget.place_order(&stop).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, PLACE_PLAN).len(), 1);
}

#[tokio::test]
async fn sizes_are_rounded_to_the_step_and_checked_against_the_minimum() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    accept(&server);
    let size = Amount::Base(d("0.1") + d("0.20009999"));
    let order = OrderRequest::limit(SWAP, OrderSide::Buy, size, d("47000.19"));
    bitget.place_order(&order).await.unwrap();
    let body = &sent(&server, PLACE)[0];
    assert_eq!(
        (&body["size"], &body["price"]),
        (&json!("0.3"), &json!("47000.1"))
    );

    // Under 5 USDT.
    let size = Amount::Base(d("0.0001"));
    let order = OrderRequest::limit(SWAP, OrderSide::Buy, size, d("40000"));
    let error = bitget.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, PLACE).len(), 1);
}

#[tokio::test]
async fn spot_orders_are_sent_in_the_unit_bitget_takes() {
    let (server, bitget) = bitget(MarketType::Spot).await;
    accept(&server);
    let buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("100")));
    bitget.place_order(&buy).await.unwrap();
    let sell = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.01")));
    bitget.place_order(&sell).await.unwrap();
    let limit = OrderRequest::limit(SPOT, OrderSide::Buy, Amount::Base(d("0.01")), d("47000"));
    bitget.place_order(&limit).await.unwrap();
    let bodies = sent(&server, PLACE_SPOT);
    let fields = |body: &Value| {
        (
            body["side"].clone(),
            body["orderType"].clone(),
            body["size"].clone(),
        )
    };
    assert_eq!(
        fields(&bodies[0]),
        (json!("buy"), json!("market"), json!("100"))
    );
    assert_eq!(
        fields(&bodies[1]),
        (json!("sell"), json!("market"), json!("0.01"))
    );
    assert_eq!(
        fields(&bodies[2]),
        (json!("buy"), json!("limit"), json!("0.01"))
    );
    assert_eq!(bodies[2]["price"], "47000");
    assert!(bodies[0]["price"].is_null());
}

#[tokio::test]
async fn an_order_is_cancelled_with_its_symbol() {
    for (market, symbol, path) in [
        (MarketType::Swap, SWAP, CANCEL),
        (MarketType::Spot, SPOT, SPOT_CANCEL),
    ] {
        let (server, bitget) = bitget(market).await;
        server.on("POST", path, ok(json!({"orderId": "77", "clientOid": ""})));
        let id = OrderId::Exchange("77".into());
        bitget.cancel_order(symbol, &id).await.unwrap();
        let body = &sent(&server, path)[0];
        assert_eq!(
            (&body["symbol"], &body["orderId"]),
            (&json!("BTCUSDT"), &json!("77"))
        );
    }
}

#[tokio::test]
async fn a_trigger_order_is_cancelled_on_its_own_endpoint() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    server.on("POST", CANCEL, refused("43001", "The order does not exist"));
    server.on_fn("GET", PLANS, |request| {
        let rows = match request.field("planType").as_deref() {
            Some("profit_loss") => {
                let mut row = order("77", "live");
                row["planType"] = json!("loss_plan");
                row["planStatus"] = json!("live");
                json!([row])
            }
            _ => Value::Null,
        };
        ok(json!({"entrustedList": rows, "endId": "77"}))
    });
    server.on(
        "POST",
        CANCEL_PLAN,
        ok(json!({"successList": [], "failureList": []})),
    );
    let id = OrderId::Exchange("77".into());
    bitget.cancel_order(SWAP, &id).await.unwrap();
    let body = &sent(&server, CANCEL_PLAN)[0];
    assert_eq!(body["planType"], "loss_plan");
    assert_eq!(body["orderIdList"], json!([{"orderId": "77"}]));
}

#[tokio::test]
async fn an_order_is_read_with_what_was_filled() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    let mut row = order("77", "filled");
    row["baseVolume"] = json!("0.05");
    row["priceAvg"] = json!("47000.1");
    row["fee"] = json!("-1.41");
    row["reduceOnly"] = json!("yes");
    server.on("GET", ORDER_DETAIL, ok(row));
    let found = bitget
        .order(SWAP, &OrderId::Client("mine-77".into()))
        .await
        .unwrap();
    assert_eq!(found.status, OrderStatus::Filled);
    assert_eq!(
        (found.filled, found.avg_price),
        (d("0.05"), Some(d("47000.1")))
    );
    assert_eq!(found.time_in_force, Some(TimeInForce::GTC));
    assert!(found.reduce_only);
    assert_eq!(found.fee.as_ref().unwrap().amount, d("1.41"));
    let query = &server.requests_to("GET", ORDER_DETAIL)[0];
    assert_eq!(query.field("clientOid").as_deref(), Some("mine-77"));
}

#[tokio::test]
async fn a_lost_answer_is_an_unknown_outcome_that_keeps_the_client_id() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    server.on(
        "POST",
        PLACE,
        tradersdk_testkit::Answer::text(502, "<html>bad gateway</html>"),
    );
    let mut order = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")));
    order.client_order_id = Some("mine-1".into());
    let error = bitget.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
    assert_eq!(error.client_order_id(), Some("mine-1"));
    assert_eq!(sent(&server, PLACE).len(), 1, "an order is not sent again");
}

#[tokio::test]
async fn a_refused_entry_is_an_error() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    server.on("POST", LEVERAGE, ok(json!({})));
    server.on(
        "POST",
        PLACE,
        refused("40762", "The order amount exceeds the balance"),
    );
    let error = bitget
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InsufficientFunds);
}

#[tokio::test]
async fn demo_trading_is_named_on_every_request() {
    let (server, _) = bitget(MarketType::Spot).await;
    accept(&server);
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(tradersdk_testkit::credentials())
        .testnet(true)
        .http_host(server.url());
    let demo = tradersdk_bitget::BitgetTrader::with_config(config).unwrap();
    let buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("100")));
    demo.place_order(&buy).await.unwrap();
    let requests = server.requests();
    assert!(!requests.is_empty());
    for request in requests {
        assert_eq!(request.header("paptrading"), Some("1"), "{}", request.path);
    }
}

#[tokio::test]
async fn all_contract_orders_are_cancelled_a_kind_at_a_time() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    let all = "/api/v2/mix/order/cancel-all-orders";
    let batch = "/api/v2/mix/order/batch-cancel-orders";
    let done = ok(json!({"successList": [], "failureList": []}));
    for path in [all, batch, CANCEL_PLAN] {
        server.on("POST", path, done.clone());
    }
    bitget.cancel_all_orders(None).await.unwrap();
    let coins: Vec<_> = sent(&server, all)
        .iter()
        .map(|body| body["marginCoin"].clone())
        .collect();
    assert_eq!(coins, [json!("USDT"), json!("USDC")]);
    assert!(sent(&server, CANCEL_PLAN).is_empty());

    server.on_fn("GET", PLANS, |request| {
        let rows = match request.field("planType").as_deref() {
            Some("normal_plan") if request.field("idLessThan").is_none() => {
                let mut row = order("5", "live");
                row["planType"] = json!("normal_plan");
                json!([row])
            }
            _ => Value::Null,
        };
        ok(json!({"entrustedList": rows, "endId": "5"}))
    });
    bitget.cancel_all_orders(Some(SWAP)).await.unwrap();
    assert_eq!(sent(&server, batch)[0]["symbol"], "BTCUSDT");
    assert_eq!(sent(&server, CANCEL_PLAN)[0]["planType"], "normal_plan");

    // One that could not be cancelled is not a success.
    let failure = json!({"orderId": "5", "errorCode": "40768", "errorMsg": "Order does not exist"});
    server.on(
        "POST",
        batch,
        ok(json!({"successList": [], "failureList": [failure]})),
    );
    let error = bitget.cancel_all_orders(Some(SWAP)).await.unwrap_err();
    assert_eq!(error.code(), Some("40768"));
}

#[tokio::test]
async fn an_order_is_changed() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    let path = "/api/v2/mix/order/modify-order";
    server.on("GET", ORDER_DETAIL, ok(order("77", "live")));
    server.on("POST", path, ok(json!({"orderId": "77", "clientOid": "n"})));
    let id = OrderId::Exchange("77".into());
    let (size, price) = (Some(d("0.02199")), Some(d("47000.04")));
    let changed = bitget.edit_order(SWAP, &id, size, price).await.unwrap();
    assert_eq!(changed.order_id, "77");
    assert_eq!(changed.client_order_id.as_deref(), Some("n"));
    let body = &sent(&server, path)[0];
    assert_eq!(
        (&body["orderId"], &body["newSize"], &body["newPrice"]),
        (&json!("77"), &json!("0.0219"), &json!("47000"))
    );
    assert!(body["newClientOid"].is_string());
    let error = bitget.edit_order(SWAP, &id, None, None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
}

#[tokio::test]
async fn the_modes_are_read_and_changed_only_when_they_differ() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    let margin = "/api/v2/mix/account/set-margin-mode";
    let position = "/api/v2/mix/account/set-position-mode";
    server.on("POST", margin, ok(json!({})));
    server.on("POST", position, ok(json!({})));
    assert_eq!(
        bitget.position_mode(SWAP).await.unwrap(),
        PositionMode::OneWay
    );
    bitget
        .set_margin_mode(SWAP, MarginMode::Cross)
        .await
        .unwrap();
    bitget
        .set_position_mode(SWAP, PositionMode::OneWay)
        .await
        .unwrap();
    assert!(sent(&server, margin).is_empty() && sent(&server, position).is_empty());
    bitget
        .set_margin_mode(SWAP, MarginMode::Isolated)
        .await
        .unwrap();
    assert_eq!(sent(&server, margin)[0]["marginMode"], "isolated");
    bitget
        .set_position_mode(SWAP, PositionMode::Hedge)
        .await
        .unwrap();
    assert_eq!(
        sent(&server, position)[0],
        json!({"productType": "USDT-FUTURES", "posMode": "hedge_mode"})
    );
}

#[tokio::test]
async fn a_leverage_refused_for_the_second_side_is_an_error() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    server.on("GET", SETTINGS, settings("isolated", "hedge_mode"));
    let path = "/api/v2/mix/account/set-leverage";
    server.on_fn("POST", path, |request| {
        match request.json()["holdSide"].as_str() {
            Some("short") => refused("40797", "Exceeded the maximum settable leverage"),
            _ => ok(json!({})),
        }
    });
    let error = bitget.set_leverage(SWAP, 200).await.unwrap_err();
    assert_eq!(error.code(), Some("40797"));
    assert_eq!(sent(&server, path).len(), 2);
}

#[tokio::test]
async fn only_what_bitget_offers_is_claimed() {
    let (_server, spot) = bitget(MarketType::Spot).await;
    let (_server, swap) = bitget(MarketType::Swap).await;
    for capability in [
        Capability::Positions,
        Capability::SetLeverage,
        Capability::FundingRate,
    ] {
        assert!(swap.capabilities().has(capability), "{capability:?}");
        assert!(!spot.capabilities().has(capability), "{capability:?}");
    }
    assert!(!swap.capabilities().has(Capability::OpenInterestHistory));
}

#[tokio::test]
async fn an_entry_without_a_price_sends_no_order() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    accept(&server);
    let mut zero = entry(PositionSide::Long);
    zero.reference_price = Some(d("0"));
    assert!(bitget.open_position(&zero).await.is_err());

    server.on(
        "GET",
        "/api/v2/mix/market/ticker",
        refused("40034", "Parameter does not exist"),
    );
    let mut unread = entry(PositionSide::Long);
    unread.reference_price = None;
    assert!(bitget.open_position(&unread).await.is_err());
    assert!(sent(&server, PLACE).is_empty());
}
