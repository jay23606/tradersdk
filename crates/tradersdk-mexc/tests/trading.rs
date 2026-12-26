//! Orders, positions and money: what is sent for them and what is read back.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp};

const LEVERAGE: &str = "/api/v1/private/position/leverage";
const CHANGE_LEVERAGE: &str = "/api/v1/private/position/change_leverage";
const POSITIONS: &str = "/api/v1/private/position/open_positions";
const MODE: &str = "/api/v1/private/position/position_mode";

fn accept(server: &MockHttp) {
    server.on("POST", CREATE, ok(json!("739113577038255616")));
}

/// The bodies of the requests to a path, as text.
fn sent(server: &MockHttp, path: &str) -> Vec<Value> {
    let requests = server.requests_to("POST", path);
    requests.iter().map(|request| request.json()).collect()
}

fn market(symbol: &str, side: OrderSide, size: &str) -> OrderRequest {
    OrderRequest::market(symbol, side, Amount::Base(d(size)))
}

#[tokio::test]
async fn the_four_sides_of_a_contract_order() {
    // Hedged: 1 opens a long, 2 closes a short, 3 opens a short, 4 closes a
    // long. A one-way account closes with 2 and 4 and says reduceOnly.
    for hedged in [false, true] {
        for (side, reduce, code) in [
            (OrderSide::Buy, false, 1),
            (OrderSide::Buy, true, 2),
            (OrderSide::Sell, false, 3),
            (OrderSide::Sell, true, 4),
        ] {
            let (server, mexc) = mexc(MarketType::Swap).await;
            accept(&server);
            let mut order = market(SWAP, side, "0.001").reduce_only(reduce);
            if hedged {
                server.on("GET", MODE, ok(json!(1)));
                order = order.position_side(match (side, reduce) {
                    (OrderSide::Buy, false) | (OrderSide::Sell, true) => PositionSide::Long,
                    _ => PositionSide::Short,
                });
                order = order.reduce_only(reduce);
            }
            mexc.place_order(&order).await.unwrap();
            let body = &sent(&server, CREATE)[0];
            assert_eq!(body["side"], json!(code), "{side:?} {reduce} {hedged}");
            assert_eq!(body["type"], json!(5));
            assert_eq!(body["vol"], json!(10), "0.001 BTC are 10 contracts");
            assert_eq!(body["positionMode"] == json!(1), hedged);
            assert_eq!(body["reduceOnly"] == json!(true), reduce && !hedged);
        }
    }
}

#[tokio::test]
async fn a_size_in_coins_is_sent_in_contracts() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    accept(&server);
    let order = market("DOGE/USDT:USDT", OrderSide::Buy, "500");
    mexc.place_order(&order).await.unwrap();
    assert_eq!(sent(&server, CREATE)[0]["vol"], json!(5));

    let order = market("DOGE/USDT:USDT", OrderSide::Buy, "99");
    let error = mexc.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, CREATE).len(), 1);
}

#[tokio::test]
async fn exits_travel_with_their_order() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    accept(&server);
    let order = market(SWAP, OrderSide::Buy, "0.001")
        .take_profit(ExitTrigger::market(d("51000")))
        .stop_loss(ExitTrigger::market(d("45000.5")).trigger_by(TriggerBy::Mark));
    mexc.place_order(&order).await.unwrap();
    let body = &sent(&server, CREATE)[0];
    assert_eq!(body["takeProfitPrice"], json!(51000));
    assert_eq!(body["stopLossPrice"], json!(45000.5));
    assert_eq!(
        (&body["profitTrend"], &body["lossTrend"]),
        (&json!(1), &json!(2))
    );

    // An exit at a limit price cannot travel with the order.
    let order = market(SWAP, OrderSide::Buy, "0.001").take_profit(ExitTrigger {
        trigger_price: d("51000"),
        order_price: Some(d("50900")),
        trigger_by: None,
    });
    assert!(mexc.place_order(&order).await.is_err());
    assert_eq!(sent(&server, CREATE).len(), 1);
}

#[tokio::test]
async fn no_entry_without_its_leverage() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    accept(&server);
    server.on(
        "POST",
        CHANGE_LEVERAGE,
        refused(2019, "leverage is too high"),
    );
    let entry = EntryRequest::new(SWAP, PositionSide::Short, d("100"), 20);
    let error = mexc.open_position(&entry).await.unwrap_err();
    assert_eq!(error.code(), Some("2019"));
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn leverage_is_set_for_each_side() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    server.on("POST", CHANGE_LEVERAGE, ok(Value::Null));
    server.on("GET", POSITIONS, ok(json!([position(77, 2, 1, 5)])));
    server.on(
        "GET",
        LEVERAGE,
        ok(json!([
            {"positionType": 1, "openType": 1, "leverage": 10},
            {"positionType": 2, "openType": 1, "leverage": 10},
        ])),
    );
    mexc.set_leverage(SWAP, 20).await.unwrap();
    assert_eq!(
        sent(&server, CHANGE_LEVERAGE),
        [
            json!({"symbol": "BTC_USDT", "leverage": 20, "openType": 1, "positionType": 1}),
            json!({"positionId": 77, "leverage": 20}),
        ]
    );
    // What it is already is not set again.
    mexc.set_leverage(SWAP, 10).await.unwrap();
    assert_eq!(sent(&server, CHANGE_LEVERAGE).len(), 2);
}

#[tokio::test]
async fn the_id_of_a_new_order_comes_in_three_shapes() {
    for data in [
        json!("739113577038255616"),
        json!(739_113_577_038_255_616_i64),
        json!({"orderId": "739113577038255616", "ts": 1_798_085_400_987_i64}),
    ] {
        let (server, mexc) = mexc(MarketType::Swap).await;
        server.on("POST", CREATE, ok(data));
        let order = market(SWAP, OrderSide::Buy, "0.001").client_order_id("mine1");
        let ack = mexc.place_order(&order).await.unwrap();
        assert_eq!(ack.order_id, "739113577038255616");
        assert_eq!(sent(&server, CREATE)[0]["externalOid"], "mine1");
    }
}

#[tokio::test]
async fn a_reply_without_an_id_is_an_unknown_outcome() {
    for data in [Value::Null, json!({}), json!("")] {
        let (server, mexc) = mexc(MarketType::Swap).await;
        server.on("POST", CREATE, ok(data));
        let order = market(SWAP, OrderSide::Buy, "0.001");
        let error = mexc.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
        assert!(error.client_order_id().is_some());
    }
}

#[tokio::test]
async fn a_refused_cancel_is_an_error() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    let row = json!([{"orderId": 101, "errorCode": 2041, "errorMsg": "order cannot be canceled"}]);
    server.on("POST", CANCEL, ok(row));
    let id = OrderId::Exchange("101".into());
    let error = mexc.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.code(), Some("2041"));
    assert_eq!(sent(&server, CANCEL)[0], json!(["101"]));

    server.on(
        "POST",
        CANCEL,
        ok(json!([{"orderId": 101, "errorCode": 0, "errorMsg": "success"}])),
    );
    mexc.cancel_order(SWAP, &id).await.unwrap();

    server.on("POST", CANCEL, refused(600, "Parameter error"));
    assert!(mexc.cancel_order(SWAP, &id).await.is_err());
}

#[tokio::test]
async fn orders_are_read_with_their_side_and_state() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    for (side, state, filled, expected) in [
        (1, 2, 0, (OrderSide::Buy, false, OrderStatus::New)),
        (
            2,
            2,
            100,
            (OrderSide::Buy, true, OrderStatus::PartiallyFilled),
        ),
        (3, 1, 0, (OrderSide::Sell, false, OrderStatus::Pending)),
        (4, 3, 500, (OrderSide::Sell, true, OrderStatus::Filled)),
        (1, 4, 100, (OrderSide::Buy, false, OrderStatus::Cancelled)),
        (3, 5, 0, (OrderSide::Sell, false, OrderStatus::Rejected)),
    ] {
        let mut row = order("101", state);
        row["side"] = json!(side);
        row["dealVol"] = json!(filled);
        server.on("GET", "/api/v1/private/order/get/101", ok(row));
        let read = mexc
            .order(SWAP, &OrderId::Exchange("101".into()))
            .await
            .unwrap();
        assert_eq!((read.side, read.reduce_only, read.status), expected);
        assert_eq!(read.quantity, Some(d("0.05")));
        assert_eq!(
            read.filled,
            d("0.0001") * rust_decimal::Decimal::from(filled)
        );
        assert_eq!(read.symbol, SWAP);
    }
}

#[tokio::test]
async fn every_position_is_closed_as_it_was_opened() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    accept(&server);
    server.on("GET", MODE, ok(json!(1)));
    let rows = json!([position(11, 1, 1, 30), position(12, 2, 2, 70)]);
    server.on("GET", POSITIONS, ok(rows));
    let closed = mexc.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 2);
    let mut bodies: Vec<_> = sent(&server, CREATE)
        .iter()
        .map(|body| {
            let number = |name: &str| body[name].as_i64().unwrap();
            (
                number("side"),
                number("positionId"),
                number("openType"),
                number("vol"),
            )
        })
        .collect();
    bodies.sort();
    assert_eq!(bodies, [(2, 12, 2, 70), (4, 11, 1, 30)]);
}

// The smallest size of BTC is 0.000001, but trades carry eight decimals: the
// step is `baseAssetPrecision` (8 for BTC, 0 for SHIB).
#[tokio::test]
async fn spot_numbers_keep_the_precision_of_the_instrument() {
    let (server, mexc) = mexc(MarketType::Spot).await;
    let reply = json!({"symbol": "BTCUSDT", "orderId": "C02__1", "transactTime": 1});
    server.on("POST", SPOT_ORDER, Answer::json(reply));
    for (symbol, size, price, wire) in [
        (
            SPOT,
            "0.0123456789",
            "47000.129",
            ("0.01234567", "47000.12"),
        ),
        (
            "SHIB/USDT",
            "2500000.5",
            "0.0000123456",
            ("2500000", "0.000012345"),
        ),
    ] {
        let price = d(price);
        let order = OrderRequest::limit(symbol, OrderSide::Buy, Amount::Base(d(size)), price);
        mexc.place_order(&order).await.unwrap();
        let request = server.requests_to("POST", SPOT_ORDER).pop().unwrap();
        let field = |name| request.field(name).unwrap();
        assert_eq!((field("quantity").as_str(), field("price").as_str()), wire);
    }
    // Below the smallest size of SHIB, and below the smallest value.
    for size in ["9999", "10000"] {
        let order = OrderRequest::limit(
            "SHIB/USDT",
            OrderSide::Buy,
            Amount::Base(d(size)),
            d("0.0000123"),
        );
        let error = mexc.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{size}");
    }
    assert_eq!(server.requests_to("POST", SPOT_ORDER).len(), 2);
}

#[tokio::test]
async fn errors_and_empty_replies_are_errors() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    mexc.instruments().await.unwrap();
    for answer in [
        Answer::text(200, ""),
        Answer::text(200, "{}"),
        Answer::text(500, "down"),
        refused(1001, "Contract does not exist"),
        ok(Value::Null),
    ] {
        server.on("GET", "/api/v1/contract/ticker", answer.clone());
        server.on("GET", POSITIONS, answer.clone());
        server.on("GET", "/api/v1/private/account/assets", answer.clone());
        assert!(mexc.ticker(SWAP).await.is_err(), "{answer:?}");
        assert!(mexc.positions(None).await.is_err(), "{answer:?}");
        assert!(mexc.balances().await.is_err(), "{answer:?}");
    }
    server.on(
        "GET",
        "/api/v1/contract/ticker",
        Answer::json(recorded("ticker_unknown")),
    );
    let error = mexc.ticker(SWAP).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
    // A rate limit is typed both as the gateway and as the service says it.
    for answer in [
        Answer::text(429, "too many"),
        refused(510, "Requests are too frequent"),
    ] {
        server.on("GET", POSITIONS, answer);
        let error = mexc.positions(None).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::RateLimited);
    }
}

#[tokio::test]
async fn sizes_of_contract_markets_are_in_coins() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    let ticker = mexc.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.volume_24h, Some(d("71338.0808")));
    assert_eq!(ticker.mark, Some(d("49321.6")));
    // The change of the last 24 hours is 0.0589, that of the day in China 0.057.
    assert_eq!(ticker.open_24h, Some(d("46577")));
    let interest = mexc.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("90977.6497"));
    assert!(mexc
        .open_interest_history(SWAP, Interval::H1, None, 10)
        .await
        .is_err());

    for (symbol, size) in [
        (SWAP, "0.0001"),
        ("ETH/USDT:USDT", "0.01"),
        ("DOGE/USDT:USDT", "100"),
        ("SHIB/USDT:USDT", "1000"),
        ("PEPE/USDT:USDT", "10000000"),
    ] {
        let instrument = mexc.instrument(symbol).await.unwrap();
        assert_eq!(instrument.from_contracts(d("1")), d(size), "{symbol}");
    }
    for (spelled, symbol) in [
        ("BTC_USDT", SWAP),
        (SWAP, SWAP),
        ("BTC_USDC", "BTC/USDC:USDC"),
        ("BTC_USD", "BTC/USD:BTC"),
    ] {
        assert_eq!(mexc.instrument(spelled).await.unwrap().symbol, symbol);
    }
    assert!(server
        .requests()
        .iter()
        .all(|request| request.method == "GET"));

    let (_server, spot) = common::mexc(MarketType::Spot).await;
    for spelled in ["BTCUSDC", "BTC/USDC", "btc/usdc"] {
        assert_eq!(spot.instrument(spelled).await.unwrap().symbol, "BTC/USDC");
    }
}

#[tokio::test]
async fn the_balance_of_contracts_is_the_equity() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    server.on(
        "GET",
        "/api/v1/private/account/assets",
        ok(json!([
            {"currency": "USDT", "equity": 1250.5, "availableBalance": 1000.25,
             "positionMargin": 200.25, "unrealized": 50.5},
            {"currency": "BTC", "equity": 0, "availableBalance": 0},
        ])),
    );
    let balances = mexc.balances().await.unwrap();
    assert_eq!(balances.equity, Some(d("1250.5")));
    assert_eq!(balances.available, Some(d("1000.25")));
    assert_eq!(balances.assets.len(), 1);
    assert_eq!(balances.assets[0].total, d("1250.5"));
}

#[tokio::test]
async fn lists_are_read_past_one_page() {
    let (server, mexc) = mexc(MarketType::Swap).await;
    // Two pages of open orders: a full one, then the rest.
    let page = |from: i64, count: i64| -> Value {
        (from..from + count)
            .map(|id| order(&id.to_string(), 2))
            .collect()
    };
    server.on_fn(
        "GET",
        "/api/v1/private/order/list/open_orders",
        move |request| match request.field("page_num").as_deref() {
            Some("1") => ok(page(0, 100)),
            Some("2") => ok(page(100, 3)),
            _ => ok(json!([])),
        },
    );
    assert_eq!(mexc.open_orders(Some(SWAP)).await.unwrap().len(), 103);

    // Funding comes newest first, 1000 a page.
    let rates = |from: i64, count: i64| -> Value {
        let rows: Vec<Value> = (from..from + count)
            .map(|n| {
                json!({"symbol": "BTC_USDT", "fundingRate": 0.0001,
                       "settleTime": 1_798_099_200_000_i64 - n * 28_800_000, "collectCycle": 8})
            })
            .collect();
        json!({"resultList": rows})
    };
    server.on_fn(
        "GET",
        "/api/v1/contract/funding_rate/history",
        move |request| match request.field("page_num").as_deref() {
            Some("1") => ok(rates(0, 1000)),
            Some("2") => ok(rates(1000, 2)),
            _ => ok(json!({"resultList": []})),
        },
    );
    let history = mexc.funding_history(SWAP, None, 2000).await.unwrap();
    assert_eq!(history.len(), 1002);
    assert!(history
        .windows(2)
        .all(|pair| pair[0].funding_us < pair[1].funding_us));
}

/// Spot gives the latest candles for an end without a start, whatever the end.
#[tokio::test]
async fn the_newest_spot_candles_are_read_page_by_page() {
    const MINUTE: i64 = 60_000;
    let (server, spot) = mexc(MarketType::Spot).await;
    let last = tradersdk_core::utils::timestamp_ms() / MINUTE * MINUTE;
    server.on_fn("GET", "/api/v3/klines", move |request| {
        let number = |name| request.field(name).map(|v| v.parse::<i64>().unwrap());
        let (start, end) = match (number("startTime"), number("endTime")) {
            (Some(start), Some(end)) => (start, end.min(last)),
            _ => (last - 499 * MINUTE, last),
        };
        let rows: Vec<Value> = ((start + MINUTE - 1) / MINUTE..=end / MINUTE)
            .map(|minute| minute * MINUTE)
            .map(|open| json!([open, "1", "2", "0.5", "1.5", "7", open + MINUTE, "10"]))
            .collect();
        assert!(rows.len() <= 500, "{} candles in a range", rows.len());
        Answer::json(Value::Array(rows))
    });
    for limit in [3, 500, 1_200] {
        let found = spot.candles(SPOT, Interval::M1, None, limit).await.unwrap();
        let found: Vec<_> = found.iter().map(|c| c.open_us / 1_000).collect();
        let limit = i64::from(limit);
        let expected: Vec<_> = (1 - limit..=0).map(|step| last + step * MINUTE).collect();
        assert_eq!(found, expected);
    }
}

#[tokio::test]
async fn lengths_mexc_has_no_candles_of_are_unsupported() {
    let (_server, spot) = mexc(MarketType::Spot).await;
    for interval in [Interval::M3, Interval::H2, Interval::H6, Interval::H12] {
        let error = spot.candles(SPOT, interval, None, 10).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported, "{interval:?}");
    }
}
