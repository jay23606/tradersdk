//! The account: balances, positions, the past, and events.

mod common;

use common::{contract_order, d, gate, holding, mount, on, path, refused, spot_order, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_gate::GateTrader;
use tradersdk_testkit::{credentials, Answer, Logs, MockHttp, MockWs, Request, Signature};

const HOUR: i64 = 3_600;

fn number(request: &Request, name: &str) -> i64 {
    request.field(name).unwrap().parse().unwrap()
}

#[tokio::test]
async fn futures_balances_have_the_total_and_what_is_free() {
    let (server, gate) = gate(MarketType::Swap).await;
    for settle in ["btc", "usd1"] {
        let rest = format!("/futures/{settle}/accounts");
        on(&server, "GET", &rest, refused(400, "USER_NOT_FOUND"));
    }
    let balances = gate.balances().await.unwrap();
    let coins: Vec<_> = balances
        .assets
        .iter()
        .map(|coin| (coin.asset.as_str(), coin.total, coin.available))
        .collect();
    assert_eq!(coins, [("USDT", d("100"), d("90"))]);
    assert_eq!(balances.equity, Some(d("101.5")));
    assert_eq!(balances.available, Some(d("90")));
}

#[tokio::test]
async fn spot_balances_add_what_is_locked() {
    let (server, gate) = gate(MarketType::Spot).await;
    let rows = json!([
        {"currency": "USDT", "available": "90", "locked": "10"},
        {"currency": "DOGE", "available": "0", "locked": "0"},
    ]);
    on(&server, "GET", "/spot/accounts", Answer::json(rows));
    let balances = gate.balances().await.unwrap();
    let coins: Vec<_> = balances
        .assets
        .iter()
        .map(|coin| (coin.asset.as_str(), coin.total, coin.available))
        .collect();
    assert_eq!(coins, [("USDT", d("100"), d("90"))]);
}

#[tokio::test]
async fn positions_are_in_coins() {
    let (server, gate) = gate(MarketType::Swap).await;
    let rows = json!([holding("single", -70, "10"), holding("single", 0, "10")]);
    on(
        &server,
        "GET",
        "/futures/usdt/positions",
        Answer::json(rows),
    );
    let positions = gate.positions(Some(SWAP)).await.unwrap();
    assert_eq!(positions.len(), 1);
    let position = &positions[0];
    assert_eq!(
        (position.side, position.quantity, position.hedged),
        (PositionSide::Short, d("0.007"), false)
    );
    assert_eq!(position.entry_price, Some(d("47000")));
    assert_eq!(position.mark_price, Some(d("47112.9")));
    assert_eq!(position.leverage, Some(d("10")));
    assert_eq!(position.margin_mode, Some(MarginMode::Isolated));
    assert_eq!(position.updated_us, Some(1_798_085_000_000_000));
}

/// A fill every hour for 100 days, newest first, turned by pages or offsets.
fn serve_fills(server: &MockHttp, rest: &str, spot: bool) {
    let now = timestamp_ms() / 1_000;
    server.on_fn("GET", &path(rest), move |request| {
        assert_eq!(common::signature(request, &credentials()), Signature::Valid);
        let optional = |name| request.field(name).map(|v| v.parse::<i64>().unwrap());
        let (from, to) = (optional("from"), optional("to"));
        if let (Some(from), Some(to)) = (from, to) {
            assert!(to - from <= 30 * 24 * HOUR, "too long: {from} to {to}");
        }
        let limit = number(request, "limit");
        let skip = match spot {
            true => (number(request, "page") - 1) * limit,
            false => number(request, "offset"),
        };
        let rows: Vec<Value> = (0..2_400)
            .map(|n| (n, now - n * HOUR))
            .filter(|(_, at)| from.is_none_or(|from| *at >= from))
            .filter(|(_, at)| to.is_none_or(|to| *at <= to))
            .skip(skip as usize)
            .take(limit as usize)
            .map(|(n, at)| {
                let mut row = json!({"id": n.to_string(), "order_id": "9",
                    "price": "47000.1", "role": "taker", "fee": "0.01",
                    "create_time_ms": format!("{at}000.000")});
                match spot {
                    true => {
                        row["currency_pair"] = json!("BTC_USDT");
                        row["side"] = json!("sell");
                        row["amount"] = json!("0.5");
                        row["fee_currency"] = json!("USDT");
                    }
                    false => {
                        row["contract"] = json!("BTC_USDT");
                        row["size"] = json!(-5_000);
                    }
                }
                row
            })
            .collect();
        Answer::json(json!(rows))
    });
}

#[tokio::test]
async fn fills_are_read_in_stretches_and_pages() {
    for (market, symbol, latest, stretch) in [
        (MarketType::Spot, SPOT, "/spot/my_trades", "/spot/my_trades"),
        (
            MarketType::Swap,
            SWAP,
            "/futures/usdt/my_trades",
            "/futures/usdt/my_trades_timerange",
        ),
    ] {
        let (server, gate) = gate(market).await;
        let spot = market == MarketType::Spot;
        serve_fills(&server, latest, spot);
        serve_fills(&server, stretch, spot);
        let ids = |fills: &[Fill]| -> Vec<i64> {
            fills.iter().map(|f| f.fill_id.parse().unwrap()).collect()
        };
        let found = gate.fills(Some(symbol), None, 250).await.unwrap();
        assert_eq!(ids(&found), (0..250).rev().collect::<Vec<_>>());
        let last = found.last().unwrap();
        assert_eq!(
            (last.side, last.quantity, last.price),
            (OrderSide::Sell, d("0.5"), d("47000.1"))
        );
        assert_eq!(last.is_maker, Some(false));

        // 60 days, the oldest 500 of them.
        let since = (timestamp_ms() / 1_000 - 1_440 * HOUR - 60) * 1_000_000;
        let found = gate.fills(Some(symbol), Some(since), 500).await.unwrap();
        assert_eq!(ids(&found), (941..=1_440).rev().collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn orders_of_the_past_are_read_once() {
    let (server, gate) = gate(MarketType::Spot).await;
    server.on_fn("GET", &path("/spot/orders"), |request| {
        assert_eq!(request.field("status").unwrap(), "finished");
        // The same orders in every stretch of time that is asked for.
        let rows = [
            spot_order("2", "cancelled", "1", "1", "0"),
            spot_order("1", "closed", "1", "0", "1"),
        ];
        Answer::json(json!(rows))
    });
    let ids = |orders: Vec<Order>| -> Vec<String> {
        orders.into_iter().map(|order| order.order_id).collect()
    };
    let found = gate.order_history(Some(SPOT), None, 10).await.unwrap();
    assert_eq!(found.len(), 2);
    let since = (timestamp_ms() - 90 * 86_400_000) * 1_000;
    let found = gate
        .order_history(Some(SPOT), Some(since), 10)
        .await
        .unwrap();
    assert_eq!(ids(found).len(), 2);
}

/// Gate accepts a subscription.
fn accepted(request: &Value) -> Vec<Value> {
    vec![json!({"id": request["id"], "channel": request["channel"],
        "event": "subscribe", "error": null, "result": {"status": "success"}})]
}

async fn listening(market: MarketType, stream: &MockWs) -> (MockHttp, GateTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    for settle in ["btc", "usd1"] {
        let rest = format!("/futures/{settle}/accounts");
        on(&server, "GET", &rest, refused(400, "USER_NOT_FOUND"));
    }
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(stream.url());
    (server, GateTrader::with_config(config).unwrap())
}

async fn next(events: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
        .expect("an open stream")
}

fn update(channel: &str, row: Value) -> Value {
    json!({"channel": channel, "event": "update", "result": [row]})
}

#[tokio::test]
async fn spot_events_say_side_status_and_time() {
    let logs = Logs::capture();
    let stream = MockWs::start(accepted).await;
    let (_server, gate) = listening(MarketType::Spot, &stream).await;
    let mut events = gate.account_events(16).await.unwrap();
    let frames = stream.frames();
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0]["channel"], "spot.orders");
    assert_eq!(frames[1]["channel"], "spot.usertrades");
    for frame in &frames {
        assert_eq!(frame["payload"], json!(["!all"]));
        assert_eq!(frame["auth"]["method"], "api_key");
        assert_eq!(frame["auth"]["SIGN"].as_str().unwrap().len(), 128);
    }

    for (event, finish_as, left, filled, status) in [
        ("put", "open", "1", "0", OrderStatus::New),
        ("update", "open", "0.6", "0.4", OrderStatus::PartiallyFilled),
        ("finish", "filled", "0", "1", OrderStatus::Filled),
    ] {
        let mut row = spot_order("5", "open", "1", left, filled);
        row.as_object_mut().unwrap().remove("status");
        row["event"] = json!(event);
        row["finish_as"] = json!(finish_as);
        row["side"] = json!("sell");
        stream.push(update("spot.orders", row));
        let AccountEvent::Order(order) = next(&mut events).await else {
            panic!("not an order");
        };
        assert_eq!(
            (order.status, order.side, order.filled, order.quantity),
            (status, OrderSide::Sell, d(filled), Some(d("1"))),
            "{event}"
        );
        assert_eq!(order.created_us, Some(1_798_085_000_500_000));
    }

    stream.push(update(
        "spot.usertrades",
        json!({"id": 77, "order_id": "5", "currency_pair": "BTC_USDT", "side": "buy",
            "amount": "0.4", "price": "47000.1", "fee": "0.0008", "fee_currency": "BTC",
            "role": "maker", "create_time_ms": "1798085000500.250", "text": "t-mine-5"}),
    ));
    let AccountEvent::Fill(fill) = next(&mut events).await else {
        panic!("not a fill");
    };
    assert_eq!((fill.fill_id.as_str(), fill.quantity), ("77", d("0.4")));
    assert_eq!(fill.ts_us, 1_798_085_000_500_250);
    assert_eq!(fill.client_order_id.as_deref(), Some("t-mine-5"));
    let logged = logs.text();
    assert!(!logged.contains(credentials().api_secret.expose()));
}

#[tokio::test]
async fn contract_events_name_the_user_and_are_in_coins() {
    let stream = MockWs::start(accepted).await;
    let (_server, gate) = listening(MarketType::Swap, &stream).await;
    let mut events = gate.account_events(16).await.unwrap();
    for frame in stream.frames() {
        assert_eq!(frame["payload"], json!(["1234", "!all"]));
    }

    for (how, left, status) in [
        ("open", -100, OrderStatus::New),
        ("filled", 0, OrderStatus::Filled),
    ] {
        stream.push(update("futures.orders", contract_order(5, how, -100, left)));
        let AccountEvent::Order(order) = next(&mut events).await else {
            panic!("not an order");
        };
        assert_eq!(
            (order.status, order.side, order.quantity),
            (status, OrderSide::Sell, Some(d("0.01")))
        );
        assert_eq!(order.created_us, Some(1_798_085_000_500_000));
    }

    stream.push(update(
        "futures.usertrades",
        json!({"id": "88", "order_id": "5", "contract": "BTC_USDT", "size": -40,
            "price": "47000.1", "role": "taker", "create_time_ms": 1_798_085_000_500_i64}),
    ));
    let AccountEvent::Fill(fill) = next(&mut events).await else {
        panic!("not a fill");
    };
    assert_eq!((fill.side, fill.quantity), (OrderSide::Sell, d("0.004")));
}

#[tokio::test]
async fn a_refused_subscription_is_an_error() {
    for (code, kind) in [
        (4, ErrorKind::Authentication),
        (2, ErrorKind::PermissionDenied),
    ] {
        let stream = MockWs::start(move |request| {
            vec![json!({"id": request["id"], "channel": request["channel"],
                "event": "subscribe", "error": {"code": code, "message": "no"}})]
        })
        .await;
        let (_server, gate) = listening(MarketType::Swap, &stream).await;
        let error = gate.account_events(16).await.map(|_| ()).unwrap_err();
        assert_eq!(error.kind(), kind);
    }
}

#[tokio::test]
async fn events_after_a_lost_connection_say_so() {
    let stream = MockWs::start(accepted).await;
    let (_server, gate) = listening(MarketType::Spot, &stream).await;
    let mut events = gate.account_events(16).await.unwrap();
    stream.disconnect();
    assert_eq!(next(&mut events).await, AccountEvent::Reconnected);
    assert_eq!(stream.frames().len(), 4);
}
