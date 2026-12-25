//! What the account holds, what happened to it, and the events of its orders.

mod common;

use common::{config, d, gemini, mount, order, payload, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_gemini::GeminiTrader;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

const MINUTE_MS: i64 = 60_000;
const START_MS: i64 = 1_798_000_000_000;

#[tokio::test]
async fn balances_leave_out_what_is_empty() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    server.on(
        "POST",
        "/v1/balances",
        Answer::json(json!([
            {"currency": "BTC", "amount": "1.5", "available": "1.25", "type": "exchange"},
            {"currency": "ETH", "amount": "0", "available": "0", "type": "exchange"},
        ])),
    );
    let balances = gemini.balances().await.unwrap();
    assert_eq!(balances.assets.len(), 1);
    let coin = &balances.assets[0];
    assert_eq!(
        (coin.asset.as_str(), coin.total, coin.available),
        ("BTC", d("1.5"), d("1.25"))
    );
}

#[tokio::test]
async fn positions_are_read_from_both_shapes() {
    let rows = json!([
        {"symbol": "btcgusdperp", "instrument_type": "perp", "quantity": "-0.2",
         "average_cost": "48000", "mark_price": "49000", "unrealised_pnl": "-200"},
        {"symbol": "solgusdperp", "instrument_type": "perp", "quantity": "0",
         "average_cost": "0", "mark_price": "200"},
        {"symbol": "btcusd", "instrument_type": "spot", "quantity": "1"},
    ]);
    for answer in [rows.clone(), json!({ "openPositions": rows })] {
        let (server, gemini) = gemini(MarketType::Swap).await;
        server.on("POST", "/v1/positions", Answer::json(answer));
        let positions = gemini.positions(None).await.unwrap();
        assert_eq!(positions.len(), 1);
        let short = &positions[0];
        assert_eq!(short.symbol, SWAP);
        assert_eq!(short.side, PositionSide::Short);
        assert_eq!(short.quantity, d("0.2"));
        assert_eq!(short.entry_price, Some(d("48000")));
        assert_eq!(short.unrealized_pnl, Some(d("-200")));
    }
}

fn fill(number: i64, time_ms: i64) -> Value {
    json!({"tid": number, "order_id": "77", "type": "Sell", "price": "47000.01",
        "amount": "0.002", "timestampms": time_ms, "fee_amount": "0.0376",
        "fee_currency": "USD", "aggressor": false, "symbol": "BTCUSD"})
}

/// The answer of Gemini: the oldest entries from the time on, newest first.
fn page(rows: &[Value], asked: &Value, limit: &str) -> Value {
    let from = asked["timestamp"].as_i64().unwrap_or_default();
    let size = asked[limit].as_u64().unwrap() as usize;
    let mut page: Vec<Value> = rows
        .iter()
        .filter(|row| row["timestampms"].as_i64().unwrap() >= from)
        .take(size)
        .cloned()
        .collect();
    page.reverse();
    Value::Array(page)
}

#[tokio::test]
async fn a_fill_has_its_fee_and_its_role_and_a_broken_one_is_left_out() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    let mut broken = fill(2, START_MS + 1);
    broken["break"] = json!("full");
    server.on(
        "POST",
        "/v1/mytrades",
        Answer::json(json!([broken, fill(1, START_MS)])),
    );
    let fills = gemini.fills(Some(SPOT), None, 10).await.unwrap();
    assert_eq!(fills.len(), 1);
    let fill = &fills[0];
    assert_eq!((fill.fill_id.as_str(), fill.order_id.as_str()), ("1", "77"));
    assert_eq!(fill.side, OrderSide::Sell);
    assert_eq!((fill.price, fill.quantity), (d("47000.01"), d("0.002")));
    let fee = fill.fee.as_ref().unwrap();
    assert_eq!((fee.amount, fee.asset.as_str()), (d("0.0376"), "USD"));
    assert_eq!(fill.is_maker, Some(true));
    assert_eq!(fill.ts_us, START_MS * 1_000);
    let asked = payload(&server.requests_to("POST", "/v1/mytrades")[0]);
    assert_eq!(asked["symbol"], "btcusd");
    assert_eq!(asked["limit_trades"], 10);
    assert_eq!(asked.get("timestamp"), None);
}

#[tokio::test]
async fn fills_are_paged_without_loss_or_repetition() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    // Entries 498 to 502 share one millisecond, over the border of a page.
    let rows: Vec<Value> = (0..1_200)
        .map(|n| {
            let at = match n {
                498..=502 => 498,
                n => n,
            };
            fill(n + 1, START_MS + at * MINUTE_MS)
        })
        .collect();
    let all = rows.clone();
    server.on_fn("POST", "/v1/mytrades", move |request| {
        Answer::json(page(&all, &payload(request), "limit_trades"))
    });
    let fills = gemini
        .fills(Some(SPOT), Some(START_MS * 1_000), 5_000)
        .await
        .unwrap();
    let ids: Vec<i64> = fills.iter().map(|f| f.fill_id.parse().unwrap()).collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=1_200).collect::<Vec<i64>>());
    assert!(fills.windows(2).all(|two| two[0].ts_us <= two[1].ts_us));

    // With a limit: the first from the start.
    let first = gemini
        .fills(Some(SPOT), Some(START_MS * 1_000), 600)
        .await
        .unwrap();
    assert_eq!(first.len(), 600);
    assert_eq!(first[0].fill_id, "1");
    assert_eq!(first[599].fill_id, "600");
}

#[tokio::test]
async fn past_orders_are_paged_and_have_their_state() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    let rows: Vec<Value> = (0..700)
        .map(|n| {
            let mut row = order(n + 1, "btcusd");
            row["timestampms"] = json!(START_MS + n as i64 * MINUTE_MS);
            row["is_live"] = json!(false);
            row["is_cancelled"] = json!(n % 2 == 0);
            row["executed_amount"] = json!(if n % 2 == 0 { "0" } else { "0.05" });
            row
        })
        .collect();
    server.on_fn("POST", "/v1/orders/history", move |request| {
        Answer::json(page(&rows, &payload(request), "limit_orders"))
    });
    let orders = gemini
        .order_history(Some(SPOT), Some(START_MS * 1_000), 1_000)
        .await
        .unwrap();
    assert_eq!(orders.len(), 700);
    assert_eq!(orders[0].order_id, "1");
    assert_eq!(orders[0].status, OrderStatus::Cancelled);
    assert_eq!(orders[1].status, OrderStatus::Filled);
    assert_eq!(orders[699].order_id, "700");
}

#[tokio::test]
async fn open_orders_are_those_of_this_market() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    let mut partly = order(1, "btcusd");
    partly["executed_amount"] = json!("0.01");
    partly["options"] = json!(["maker-or-cancel"]);
    server.on(
        "POST",
        "/v1/orders",
        Answer::json(json!([partly, order(2, "btcgusdperp")])),
    );
    let open = gemini.open_orders(None).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].symbol, SPOT);
    assert_eq!(open[0].status, OrderStatus::PartiallyFilled);
    assert_eq!(open[0].filled, d("0.01"));
    assert_eq!(open[0].time_in_force, Some(TimeInForce::PostOnly));
}

/// An account stream whose socket answers the subscription.
async fn feed() -> (MockWs, MockHttp, AccountStream) {
    let socket = MockWs::start(|asked| vec![json!({"id": asked["id"], "status": 200})]).await;
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    server.on("POST", "/v1/orders", Answer::json(json!([])));
    let config = config(&server, MarketType::Spot).ws_host(socket.url());
    let gemini = GeminiTrader::with_config(config).unwrap();
    let stream = gemini.account_events(32).await.unwrap();
    socket
        .until("the subscription", |s| !s.frames().is_empty())
        .await;
    assert_eq!(socket.frames()[0]["params"], json!(["orders@account"]));
    (socket, server, stream)
}

/// An `orderUpdate` of order 5: `status`, what is left and the last figures.
fn update(status: &str, more: Value) -> Value {
    let mut update = json!({"e": "orderUpdate", "E": 1_798_165_200_000_000_000_i64,
        "s": "BTCUSD", "i": 5, "c": "mine-5", "S": "BUY", "o": "LIMIT", "X": status,
        "p": "47000", "q": "0.05", "T": 1_798_165_200_123_456_789_i64});
    for (key, value) in more.as_object().unwrap() {
        update[key] = value.clone();
    }
    update
}

async fn next(stream: &mut AccountStream) -> AccountEvent {
    let wait = std::time::Duration::from_secs(5);
    let event = tokio::time::timeout(wait, stream.recv()).await;
    event.expect("an event").expect("an open stream")
}

async fn next_order(stream: &mut AccountStream) -> Order {
    match next(stream).await {
        AccountEvent::Order(order) => order,
        other => panic!("not an order: {other:?}"),
    }
}

async fn next_fill(stream: &mut AccountStream) -> Fill {
    match next(stream).await {
        AccountEvent::Fill(fill) => fill,
        other => panic!("not a fill: {other:?}"),
    }
}

#[tokio::test]
async fn an_order_is_followed_with_one_fill_for_each_fill() {
    let (socket, _server, mut stream) = feed().await;
    socket.push(update("NEW", json!({"z": "0.05"})));
    let order = next_order(&mut stream).await;
    assert_eq!(order.symbol, SPOT);
    assert_eq!(order.status, OrderStatus::New);
    assert_eq!(order.updated_us, Some(1_798_165_200_123_456));

    // `Z` of a fill is the size of that fill, not of all of them.
    for (left, trade) in [("0.03", 901), ("0.01", 902)] {
        socket.push(update(
            "PARTIALLY_FILLED",
            json!({"z": left, "Z": "0.02", "L": "46999.5", "t": trade, "m": true}),
        ));
        let order = next_order(&mut stream).await;
        assert_eq!(order.status, OrderStatus::PartiallyFilled);
        assert_eq!(order.filled, d("0.05") - d(left));
        let fill = next_fill(&mut stream).await;
        assert_eq!(fill.fill_id, trade.to_string());
        assert_eq!((fill.quantity, fill.price), (d("0.02"), d("46999.5")));
        assert_eq!(fill.is_maker, Some(true));
        assert_eq!(fill.client_order_id.as_deref(), Some("mine-5"));
    }
    // `Z` of a cancel is all that was filled, here with a fill nobody told of.
    socket.push(update("CANCELED", json!({"z": "0.005", "Z": "0.045"})));
    let order = next_order(&mut stream).await;
    assert_eq!(order.status, OrderStatus::Cancelled);
    assert_eq!(order.filled, d("0.045"));
    socket.push(update("REJECTED", json!({})));
    assert_eq!(next_order(&mut stream).await.status, OrderStatus::Rejected);
}

#[tokio::test]
async fn an_unreadable_update_is_told_and_the_stream_goes_on() {
    let (socket, _server, mut stream) = feed().await;
    socket.push(json!({"e": "orderUpdate", "s": "BTCUSD"}));
    assert!(matches!(
        next(&mut stream).await,
        AccountEvent::Unreadable(_)
    ));
    socket.push(update(
        "FILLED",
        json!({"Z": "0.05", "L": "47000", "t": 903}),
    ));
    let order = next_order(&mut stream).await;
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.filled, d("0.05"));
}
