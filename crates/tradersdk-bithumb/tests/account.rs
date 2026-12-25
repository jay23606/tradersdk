//! The private stream of the account, from a local exchange.

mod common;

use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tradersdk_bithumb::BithumbTrader;
use tradersdk_core::exchange::{
    AccountEvent, AccountStream, ErrorKind, Exchange, Order, OrderStatus,
};
use tradersdk_testkit::{MockHttp, MockWs};

/// The answer to the ping that follows the subscription.
fn answer(frame: &Value) -> Vec<Value> {
    match frame.as_str() {
        Some("PING") => vec![json!({"status": "UP"})],
        _ => Vec::new(),
    }
}

async fn connect() -> (MockHttp, MockWs, AccountStream) {
    let server = MockHttp::start().await;
    mount(&server);
    let socket = MockWs::start(answer).await;
    let trader = BithumbTrader::with_config(config(&server).ws_host(socket.url())).unwrap();
    let events = trader.account_events(16).await.unwrap();
    (server, socket, events)
}

async fn next(events: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
        .expect("the stream goes on")
}

async fn order(events: &mut AccountStream) -> Order {
    match next(events).await {
        AccountEvent::Order(order) => order,
        other => panic!("not an order: {other:?}"),
    }
}

fn message(id: &str, state: &str, more: Value) -> Value {
    let mut message = json!({
        "type": "myOrder", "stream_type": "REALTIME", "code": NATIVE, "order_id": id,
        "client_order_id": "mine", "side": "buy", "order_type": "limit",
        "time_in_force": "", "order_price": 47000000, "order_quantity": 0.05,
        "order_amount": 2350000, "order_timestamp": 1_000, "timestamp": 1_798_165_000_000_i64,
        "state": state,
    });
    for (name, value) in more.as_object().unwrap() {
        message[name] = value.clone();
    }
    message
}

fn trade(id: &str, trade_id: &str, quantity: f64, executed: f64) -> Value {
    let more = json!({
        "trade_id": trade_id, "trade_price": 47000000, "trade_quantity": quantity,
        "trade_amount": 47000000.0 * quantity, "trade_timestamp": 1_798_165_000_000_i64,
        "executed_quantity": executed, "executed_amount": 47000000.0 * executed,
        "remaining_quantity": 0.05 - executed, "paid_fee": 1.5,
    });
    message(id, "trade", more)
}

#[tokio::test]
async fn an_order_is_followed_to_its_end() {
    let (_server, socket, mut events) = connect().await;
    let asked = socket.frames();
    assert_eq!(asked[0].as_array().unwrap()[1], json!({"type": "myOrder"}));

    socket.push(message("A1", "wait", json!({})));
    let new = order(&mut events).await;
    assert_eq!(new.status, OrderStatus::New);
    assert_eq!(new.symbol, SYMBOL);
    assert_eq!(new.filled, d("0"));

    socket.push(trade("A1", "t1", 0.02, 0.02));
    // The same execution again must not count twice.
    socket.push(trade("A1", "t1", 0.02, 0.02));
    socket.push(trade("A1", "t2", 0.03, 0.05));
    for (fill_id, size, total) in [("t1", "0.02", "0.02"), ("t2", "0.03", "0.05")] {
        let AccountEvent::Fill(fill) = next(&mut events).await else {
            panic!("no fill")
        };
        assert_eq!((fill.fill_id.as_str(), fill.quantity), (fill_id, d(size)));
        assert_eq!(fill.fee.unwrap().amount, d("1.5"));
        let part = order(&mut events).await;
        assert_eq!(part.status, OrderStatus::PartiallyFilled);
        assert_eq!(part.filled, d(total));
        assert_eq!(part.avg_price, Some(d("47000000")));
    }
    // The message of the end has no sizes of the executions.
    socket.push(message("A1", "done", json!({})));
    let done = order(&mut events).await;
    assert_eq!(done.status, OrderStatus::Filled);
    assert_eq!(done.filled, d("0.05"));
}

#[tokio::test]
async fn what_was_filled_before_a_cancellation_is_kept() {
    let (_server, socket, mut events) = connect().await;
    socket.push(message("A1", "wait", json!({})));
    socket.push(trade("A1", "t1", 0.02, 0.02));
    socket.push(message(
        "A1",
        "cancel",
        json!({"cancel_type": "user_cancel"}),
    ));
    order(&mut events).await;
    next(&mut events).await;
    order(&mut events).await;
    let cancelled = order(&mut events).await;
    assert_eq!(cancelled.status, OrderStatus::Cancelled);
    assert_eq!(cancelled.filled, d("0.02"));

    // A rest that self-trade prevention took away is not a fill.
    socket.push(message("A2", "wait", json!({})));
    socket.push(message("A2", "done", json!({"cancel_type": "stp_cancel"})));
    order(&mut events).await;
    let cancelled = order(&mut events).await;
    assert_eq!(cancelled.status, OrderStatus::Cancelled);
    assert_eq!(cancelled.filled, d("0"));
}

#[tokio::test]
async fn late_messages_do_not_take_an_order_back() {
    let (_server, socket, mut events) = connect().await;
    socket.push(trade("A1", "t2", 0.03, 0.05));
    socket.push(trade("A1", "t1", 0.02, 0.02));
    socket.push(message("A1", "wait", json!({})));
    for _ in 0..2 {
        next(&mut events).await;
        assert_eq!(order(&mut events).await.filled, d("0.05"));
    }
    let resting = order(&mut events).await;
    assert_eq!(resting.status, OrderStatus::PartiallyFilled);
    socket.push(message("A1", "done", json!({})));
    assert_eq!(order(&mut events).await.status, OrderStatus::Filled);

    // After the end only the execution itself is told.
    socket.push(message("A1", "wait", json!({})));
    socket.push(trade("A1", "t3", 0.01, 0.01));
    socket.push(message("A2", "wait", json!({})));
    assert!(matches!(next(&mut events).await, AccountEvent::Fill(_)));
    assert_eq!(order(&mut events).await.order_id, "A2");
}

#[tokio::test]
async fn an_unknown_fill_is_not_reported_as_zero() {
    let (_server, socket, mut events) = connect().await;
    // An order from before the connection: what it filled is not known.
    socket.push(message(
        "A1",
        "cancel",
        json!({"cancel_type": "user_cancel"}),
    ));
    let AccountEvent::Unreadable(error) = next(&mut events).await else {
        panic!("an order with a made-up size")
    };
    assert!(error.message().contains("A1"), "{error}");
}

#[tokio::test]
async fn the_stream_is_signed_in_again_after_a_break() {
    let (_server, socket, mut events) = connect().await;
    socket.disconnect();
    assert!(matches!(next(&mut events).await, AccountEvent::Reconnected));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn a_refused_subscription_is_an_error() {
    let server = MockHttp::start().await;
    mount(&server);
    let socket = MockWs::start(|frame: &Value| match frame.is_array() {
        true => vec![json!({"error": {"name": "jwt_verification", "message": "no"}})],
        false => Vec::new(),
    })
    .await;
    let trader = BithumbTrader::with_config(config(&server).ws_host(socket.url())).unwrap();
    let error = trader.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
}
