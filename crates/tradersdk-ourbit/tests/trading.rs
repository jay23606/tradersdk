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
            let (server, ourbit) = ourbit(MarketType::Swap).await;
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
            ourbit.place_order(&order).await.unwrap();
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
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    accept(&server);
    let order = market("DOGE/USDT:USDT", OrderSide::Buy, "500");
    ourbit.place_order(&order).await.unwrap();
    assert_eq!(sent(&server, CREATE)[0]["vol"], json!(5));

    // Contracts of 0.0001 BTC.
    let order = market(SWAP, OrderSide::Buy, "0.0021");
    ourbit.place_order(&order).await.unwrap();
    assert_eq!(sent(&server, CREATE)[1]["vol"], json!(21));
    let order = market(SWAP, OrderSide::Buy, "0.00009");
    let error = ourbit.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, CREATE).len(), 2);

    let order = market("DOGE/USDT:USDT", OrderSide::Buy, "99");
    let error = ourbit.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, CREATE).len(), 2);
}

#[tokio::test]
async fn exits_travel_with_their_order() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    accept(&server);
    let order = market(SWAP, OrderSide::Buy, "0.001")
        .take_profit(ExitTrigger::market(d("51000")))
        .stop_loss(ExitTrigger::market(d("45000.5")).trigger_by(TriggerBy::Mark));
    ourbit.place_order(&order).await.unwrap();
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
    assert!(ourbit.place_order(&order).await.is_err());
    assert_eq!(sent(&server, CREATE).len(), 1);
}

#[tokio::test]
async fn no_entry_without_its_leverage() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    accept(&server);
    server.on(
        "POST",
        CHANGE_LEVERAGE,
        refused(2019, "leverage is too high"),
    );
    let entry = EntryRequest::new(SWAP, PositionSide::Short, d("100"), 20);
    let error = ourbit.open_position(&entry).await.unwrap_err();
    assert_eq!(error.code(), Some("2019"));
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn leverage_is_set_for_each_side() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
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
    ourbit.set_leverage(SWAP, 20).await.unwrap();
    assert_eq!(
        sent(&server, CHANGE_LEVERAGE),
        [
            json!({"symbol": "BTC_USDT", "leverage": 20, "openType": 1, "positionType": 1}),
            json!({"positionId": 77, "leverage": 20}),
        ]
    );
    // What it is already is not set again.
    ourbit.set_leverage(SWAP, 10).await.unwrap();
    assert_eq!(sent(&server, CHANGE_LEVERAGE).len(), 2);
}

#[tokio::test]
async fn the_id_of_a_new_order_comes_in_three_shapes() {
    for data in [
        json!("739113577038255616"),
        json!(739_113_577_038_255_616_i64),
        json!({"orderId": "739113577038255616", "ts": 1_798_085_400_987_i64}),
    ] {
        let (server, ourbit) = ourbit(MarketType::Swap).await;
        server.on("POST", CREATE, ok(data));
        let order = market(SWAP, OrderSide::Buy, "0.001").client_order_id("mine1");
        let ack = ourbit.place_order(&order).await.unwrap();
        assert_eq!(ack.order_id, "739113577038255616");
        assert_eq!(sent(&server, CREATE)[0]["externalOid"], "mine1");
    }
}

#[tokio::test]
async fn a_reply_without_an_id_is_an_unknown_outcome() {
    for data in [Value::Null, json!({}), json!("")] {
        let (server, ourbit) = ourbit(MarketType::Swap).await;
        server.on("POST", CREATE, ok(data));
        let order = market(SWAP, OrderSide::Buy, "0.001");
        let error = ourbit.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
        assert!(error.client_order_id().is_some());
    }
}

#[tokio::test]
async fn a_refused_cancel_is_an_error() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    let row = json!([{"orderId": 101, "errorCode": 2041, "errorMsg": "order cannot be canceled"}]);
    server.on("POST", CANCEL, ok(row));
    let id = OrderId::Exchange("101".into());
    let error = ourbit.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.code(), Some("2041"));
    assert_eq!(sent(&server, CANCEL)[0], json!(["101"]));

    server.on(
        "POST",
        CANCEL,
        ok(json!([{"orderId": 101, "errorCode": 0, "errorMsg": "success"}])),
    );
    ourbit.cancel_order(SWAP, &id).await.unwrap();

    server.on("POST", CANCEL, refused(600, "Parameter error"));
    assert!(ourbit.cancel_order(SWAP, &id).await.is_err());
}

#[tokio::test]
async fn cancels_all_orders_of_a_symbol_or_of_every_contract() {
    const CANCEL_ALL: &str = "/api/v1/private/order/cancel_all";
    let (server, contracts) = ourbit(MarketType::Swap).await;
    server.on("POST", CANCEL_ALL, ok(Value::Null));
    contracts.cancel_all_orders(Some(SWAP)).await.unwrap();
    contracts.cancel_all_orders(None).await.unwrap();
    let bodies = sent(&server, CANCEL_ALL);
    assert_eq!(bodies, [json!({"symbol": "BTC_USDT"}), json!({})]);

    let (server, spot) = ourbit(MarketType::Spot).await;
    server.on("DELETE", "/api/v3/openOrders", Answer::json(json!([])));
    spot.cancel_all_orders(Some("BTC/USDT")).await.unwrap();
    let requests = server.requests_to("DELETE", "/api/v3/openOrders");
    assert_eq!(requests[0].field("symbol").as_deref(), Some("BTCUSDT"));
    let error = spot.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(server.requests_to("DELETE", "/api/v3/openOrders").len(), 1);
}

#[tokio::test]
async fn orders_are_read_with_their_side_and_state() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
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
        let read = ourbit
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
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    accept(&server);
    server.on("GET", MODE, ok(json!(1)));
    let rows = json!([position(11, 1, 1, 30), position(12, 2, 2, 70)]);
    server.on("GET", POSITIONS, ok(rows));
    let closed = ourbit.close_position(SWAP, None).await.unwrap();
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

// The step of a size is `baseAssetPrecision` (6 for BTC, 5 for ETH), the one of
// a price `quotePrecision`.
#[tokio::test]
async fn spot_numbers_keep_the_precision_of_the_instrument() {
    let (server, ourbit) = ourbit(MarketType::Spot).await;
    let reply = json!({"symbol": "BTCUSDT", "orderId": "C02__1", "transactTime": 1});
    server.on("POST", SPOT_ORDER, Answer::json(reply));
    for (symbol, size, price, wire) in [
        (SPOT, "0.0123456789", "47000.129", ("0.012345", "47000.12")),
        (
            "ETH/USDT",
            "1.123456789",
            "2500.129",
            ("1.12345", "2500.12"),
        ),
    ] {
        let price = d(price);
        let order = OrderRequest::limit(symbol, OrderSide::Buy, Amount::Base(d(size)), price);
        ourbit.place_order(&order).await.unwrap();
        let request = server.requests_to("POST", SPOT_ORDER).pop().unwrap();
        let field = |name| request.field(name).unwrap();
        assert_eq!((field("quantity").as_str(), field("price").as_str()), wire);
    }
    // Below the step, below the smallest value, and a pair that the API takes
    // no orders for.
    for (symbol, size) in [
        ("ETH/USDT", "0.000001"),
        ("ETH/USDT", "0.0001"),
        ("SHIB/USDT", "1000000"),
    ] {
        let order = OrderRequest::limit(symbol, OrderSide::Buy, Amount::Base(d(size)), d("2500"));
        let error = ourbit.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{symbol} {size}");
    }
    assert_eq!(server.requests_to("POST", SPOT_ORDER).len(), 2);
}

#[tokio::test]
async fn errors_and_empty_replies_are_errors() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    ourbit.instruments().await.unwrap();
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
        assert!(ourbit.ticker(SWAP).await.is_err(), "{answer:?}");
        assert!(ourbit.positions(None).await.is_err(), "{answer:?}");
        assert!(ourbit.balances().await.is_err(), "{answer:?}");
    }
    server.on(
        "GET",
        "/api/v1/contract/ticker",
        Answer::json(recorded("ticker_unknown")),
    );
    let error = ourbit.ticker(SWAP).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
    // A rate limit is typed both as the gateway and as the service says it.
    for answer in [
        Answer::text(429, "too many"),
        refused(510, "Requests are too frequent"),
    ] {
        server.on("GET", POSITIONS, answer);
        let error = ourbit.positions(None).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::RateLimited);
    }
}

#[tokio::test]
async fn sizes_of_contract_markets_are_in_coins() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    let ticker = ourbit.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.volume_24h, Some(d("87555.3971")));
    assert_eq!(ticker.mark, Some(d("48235.8")));
    // The change of the last 24 hours is 0.0248, that of the day in China -0.0226.
    assert_eq!(ticker.open_24h, Some(d("47070.7")));
    let interest = ourbit.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("94.097"));
    assert!(ourbit
        .open_interest_history(SWAP, Interval::H1, None, 10)
        .await
        .is_err());

    for (symbol, size) in [
        (SWAP, "0.0001"),
        ("ETH/USDT:USDT", "0.01"),
        ("DOGE/USDT:USDT", "100"),
        ("SHIB/USDT:USDT", "100000"),
        ("KAS/USDT:USDT", "10"),
        ("BTC/USD:BTC", "100"),
    ] {
        let instrument = ourbit.instrument(symbol).await.unwrap();
        assert_eq!(instrument.from_contracts(d("1")), d(size), "{symbol}");
    }
    for (spelled, symbol) in [
        ("BTC_USDT", SWAP),
        (SWAP, SWAP),
        ("BTC_USD", "BTC/USD:BTC"),
        ("BTCUSD", "BTC/USD:BTC"),
        ("BTC/USDT:USDT", SWAP),
    ] {
        assert_eq!(ourbit.instrument(spelled).await.unwrap().symbol, symbol);
    }
    assert!(server
        .requests()
        .iter()
        .all(|request| request.method == "GET"));

    let (_server, spot) = common::ourbit(MarketType::Spot).await;
    for spelled in ["BTCUSDT", SPOT, "btc/usdt"] {
        assert_eq!(spot.instrument(spelled).await.unwrap().symbol, SPOT);
    }
}

#[tokio::test]
async fn the_balance_of_contracts_is_the_equity() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    server.on(
        "GET",
        "/api/v1/private/account/assets",
        ok(json!([
            {"currency": "USDT", "equity": 1250.5, "availableBalance": 1000.25,
             "positionMargin": 200.25, "unrealized": 50.5},
            {"currency": "BTC", "equity": 0, "availableBalance": 0},
        ])),
    );
    let balances = ourbit.balances().await.unwrap();
    assert_eq!(balances.equity, Some(d("1250.5")));
    assert_eq!(balances.available, Some(d("1000.25")));
    assert_eq!(balances.assets.len(), 1);
    assert_eq!(balances.assets[0].total, d("1250.5"));
}

#[tokio::test]
async fn lists_are_read_past_one_page() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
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
    assert_eq!(ourbit.open_orders(Some(SWAP)).await.unwrap().len(), 103);

    // Funding comes newest first, 20 a page at most.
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
            Some("1") => ok(rates(0, 20)),
            Some("2") => ok(rates(20, 2)),
            _ => ok(json!({"resultList": []})),
        },
    );
    let history = ourbit.funding_history(SWAP, None, 2000).await.unwrap();
    assert_eq!(history.len(), 22);
    assert!(history
        .windows(2)
        .all(|pair| pair[0].funding_us < pair[1].funding_us));
}

#[tokio::test]
async fn a_price_that_is_given_needs_no_ticker() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    accept(&server);
    let order = OrderRequest::limit(SWAP, OrderSide::Buy, Amount::Base(d("0.001")), d("47000"));
    ourbit.place_order(&order).await.unwrap();
    ourbit
        .place_order(&market(SWAP, OrderSide::Buy, "0.001"))
        .await
        .unwrap();
    assert!(server
        .requests_to("GET", "/api/v1/contract/ticker")
        .is_empty());
}

#[tokio::test]
async fn an_isolated_order_carries_its_leverage() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    accept(&server);
    server.on(
        "GET",
        LEVERAGE,
        ok(json!([{"positionType": 1, "openType": 1, "leverage": 7}])),
    );
    let order = market(SWAP, OrderSide::Buy, "0.001");
    ourbit.place_order(&order).await.unwrap();
    let body = &sent(&server, CREATE)[0];
    assert_eq!(
        (&body["openType"], &body["leverage"]),
        (&json!(1), &json!(7))
    );
}

#[tokio::test]
async fn order_types_and_times_are_read() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    let id = OrderId::Exchange("101".into());
    for (code, kind, time) in [
        (1, OrderType::Limit, Some(TimeInForce::GTC)),
        (2, OrderType::Limit, Some(TimeInForce::PostOnly)),
        (3, OrderType::Limit, Some(TimeInForce::IOC)),
        (4, OrderType::Limit, Some(TimeInForce::FOK)),
        (5, OrderType::Market, None),
    ] {
        let mut row = order("101", 3);
        row["orderType"] = json!(code);
        row["dealVol"] = json!(500);
        row["dealAvgPrice"] = json!(46999.5);
        server.on("GET", "/api/v1/private/order/get/101", ok(row));
        let read = ourbit.order(SWAP, &id).await.unwrap();
        assert_eq!((read.order_type, read.time_in_force), (Some(kind), time));
        assert_eq!(read.avg_price, Some(d("46999.5")));
        assert_eq!(read.filled, d("0.05"));
        assert_eq!(read.created_us, Some(1_798_085_000_000_000));
        assert_eq!(read.updated_us, Some(1_798_085_001_000_000));
    }
    let mut row = order("101", 2);
    row["side"] = json!(9);
    server.on("GET", "/api/v1/private/order/get/101", ok(row));
    assert!(ourbit.order(SWAP, &id).await.is_err());
}

#[tokio::test]
async fn the_server_time_is_the_one_of_the_exchange() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    server.on(
        "GET",
        "/api/v1/contract/ping",
        ok(json!(1_234_567_890_123_i64)),
    );
    assert_eq!(
        ourbit.server_time_us().await.unwrap(),
        1_234_567_890_123_000
    );
}

// One server thread sleeps through the request, so there have to be others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hanging_server_leaves_the_order_unknown() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    server.on_fn("POST", CREATE, |_| {
        std::thread::sleep(std::time::Duration::from_secs(11));
        ok(json!("1"))
    });
    let order = market(SWAP, OrderSide::Buy, "0.001");
    let error = ourbit.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
    assert_eq!(server.requests_to("POST", CREATE).len(), 1);
}

#[tokio::test]
async fn failures_are_told_apart_and_keep_the_key_to_themselves() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    let mut kinds = Vec::new();
    for answer in [
        Answer::text(429, "too many"),
        Answer::text(502, "<html><body>Bad Gateway</body></html>"),
        refused(401, "Unauthorized"),
    ] {
        server.on("GET", POSITIONS, answer);
        let error = ourbit.positions(None).await.unwrap_err();
        let shown = format!("{error} {error:?}");
        let keys = tradersdk_testkit::credentials();
        assert!(!shown.contains(keys.api_key.expose()), "{shown}");
        assert!(!shown.contains(keys.api_secret.expose()), "{shown}");
        kinds.push(error.kind());
    }
    assert_eq!(
        kinds,
        [
            ErrorKind::RateLimited,
            ErrorKind::Unavailable,
            ErrorKind::Authentication
        ]
    );

    // The answer of an order with a wrong key says nothing of its fate.
    server.on("POST", CREATE, refused(500, "Internal error!"));
    let order = market(SWAP, OrderSide::Buy, "0.001");
    let error = ourbit.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
}

#[tokio::test]
async fn recorded_market_data_is_read() {
    let (server, ourbit) = ourbit(MarketType::Swap).await;
    let ticker = ourbit.ticker(SWAP).await.unwrap();
    let asked = &server.requests_to("GET", "/api/v1/contract/ticker")[0];
    assert_eq!(asked.field("symbol").as_deref(), Some("BTC_USDT"));
    assert_eq!(ticker.last, Some(d("48238.1")));
    assert_eq!(
        (ticker.bid, ticker.ask),
        (Some(d("48238")), Some(d("48238.1")))
    );
    assert_eq!(
        (ticker.high_24h, ticker.low_24h),
        (Some(d("49945.8")), Some(d("46829.9")))
    );
    assert_eq!(ticker.turnover_24h, Some(d("4238178291.76625")));
    assert_eq!(ticker.index, Some(d("48261.5")));

    const DEPTH: &str = "/api/v1/contract/depth/BTC_USDT";
    server.on("GET", DEPTH, Answer::json(recorded("depth_swap")));
    let book = ourbit.order_book(SWAP, 5).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (5, 5));
    assert!(book.bids.windows(2).all(|p| p[0].price > p[1].price));
    assert!(book.asks.windows(2).all(|p| p[0].price < p[1].price));
    // 123312 contracts of 0.0001 BTC.
    assert_eq!(book.bids[0].quantity, d("12.3312"));
    assert_eq!(book.sequence, Some(13_905_356_954));
    assert_eq!(book.ts_us, Some(1_798_142_506_569_000));
    server.on("GET", DEPTH, ok(json!({"asks": [], "version": 1})));
    assert!(ourbit.order_book(SWAP, 5).await.is_err());

    server.on(
        "GET",
        "/api/v1/contract/deals/BTC_USDT",
        Answer::json(recorded("deals_swap")),
    );
    assert_eq!(ourbit.public_trades(SWAP, 3).await.unwrap().len(), 3);
    // The candles were recorded on another day, and the newest are asked for.
    let minute = tradersdk_core::utils::timestamp_ms() / 60_000 * 60;
    let opened = [minute - 120, minute - 60, minute];
    let mut candles = recorded("kline_swap");
    candles["data"]["time"] = json!(opened);
    server.on(
        "GET",
        "/api/v1/contract/kline/BTC_USDT",
        Answer::json(candles),
    );
    let candles = ourbit.candles(SWAP, Interval::M1, None, 3).await.unwrap();
    assert_eq!(candles.len(), 3);
    server.on(
        "GET",
        "/api/v1/contract/funding_rate/BTC_USDT",
        Answer::json(recorded("funding")),
    );
    let funding = ourbit.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.0001"));

    let (server, spot) = common::ourbit(MarketType::Spot).await;
    server.on("GET", "/api/v3/depth", Answer::json(recorded("depth_spot")));
    let book = spot.order_book(SPOT, 5).await.unwrap();
    assert_eq!(book.sequence, Some(56_958_275_417));
    assert_eq!(book.bids[0].price, d("48273.35"));
    server.on(
        "GET",
        "/api/v3/trades",
        Answer::json(recorded("trades_spot")),
    );
    assert!(!spot.public_trades(SPOT, 3).await.unwrap().is_empty());
    let mut candles = recorded("kline_spot");
    for (row, open) in candles.as_array_mut().unwrap().iter_mut().zip(opened) {
        row[0] = json!(open * 1_000);
    }
    server.on("GET", "/api/v3/klines", Answer::json(candles));
    let candles = spot.candles(SPOT, Interval::M1, None, 3).await.unwrap();
    assert_eq!(candles.len(), 3);
}
