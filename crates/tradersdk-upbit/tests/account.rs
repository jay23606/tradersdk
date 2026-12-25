//! Orders and fills from the private stream. The messages follow the page
//! "Websocket My Order".

mod common;

use common::{d, mount, SPOT};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{credentials, MockHttp, MockWs};
use tradersdk_upbit::UpbitTrader;

async fn trader(socket: &MockWs) -> (MockHttp, UpbitTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, UpbitTrader::with_config(config).unwrap())
}

async fn socket() -> MockWs {
    MockWs::start(|frame| match frame.as_str() {
        Some("PING") => vec![json!({"status": "UP"})],
        _ => Vec::new(),
    })
    .await
}

fn message(state: &str, changes: Value) -> Value {
    let mut message = json!({
        "type": "myOrder", "code": "KRW-BTC", "uuid": "o-1", "identifier": "mine",
        "ask_bid": "BID", "order_type": "limit", "state": state, "price": 66000000,
        "volume": 0.003, "remaining_volume": 0.003, "executed_volume": 0,
        "paid_fee": 0, "order_timestamp": 1_798_140_000_000_i64,
        "timestamp": 1_798_140_000_500_i64, "stream_type": "REALTIME",
    });
    for (name, value) in changes.as_object().unwrap() {
        message[name] = value.clone();
    }
    message
}

/// The first execution of the order: price and size are those of the trade.
fn execution() -> Value {
    message(
        "trade",
        json!({"trade_uuid": "t-9", "price": 65999000, "avg_price": 65999000,
            "volume": 0.001, "remaining_volume": 0.002, "executed_volume": 0.001,
            "trade_fee": 32.9995, "paid_fee": 32.9995, "is_maker": true,
            "trade_timestamp": 1_798_140_001_500_i64}),
    )
}

#[tokio::test]
async fn orders_and_fills_arrive_as_events() {
    let socket = socket().await;
    let (_server, upbit) = trader(&socket).await;
    let mut events = upbit.account_events(16).await.unwrap();
    assert_eq!(socket.connections(), ["/websocket/v1/private"]);
    assert_eq!(socket.frames()[0][1], json!({"type": "myOrder"}));
    let send = |message: Value| socket.push_bytes("/", message.to_string().into_bytes());

    send(message("wait", json!({})));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str(), order.side),
        ("o-1", SPOT, OrderSide::Buy)
    );
    assert_eq!(order.status, OrderStatus::New);
    assert_eq!(
        (order.quantity, order.price),
        (Some(d("0.003")), Some(d("66000000")))
    );
    assert_eq!(order.client_order_id.as_deref(), Some("mine"));
    assert_eq!(order.created_us, Some(1_798_140_000_000_000));

    send(execution());
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(
        (order.quantity, order.filled),
        (Some(d("0.003")), d("0.001"))
    );
    // The price of the message is the price of the trade, not of the order.
    assert_eq!(order.price, None);
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!((fill.price, fill.quantity), (d("65999000"), d("0.001")));
    assert_eq!((fill.fill_id.as_str(), fill.is_maker), ("t-9", Some(true)));
    assert_eq!(fill.ts_us, 1_798_140_001_500_000);
    let fee = fill.fee.unwrap();
    assert_eq!((fee.amount, fee.asset.as_str()), (d("32.9995"), "KRW"));

    // The same execution again is not another fill.
    send(execution());
    send(message(
        "done",
        json!({"executed_volume": 0.003, "remaining_volume": 0}),
    ));
    let Some(AccountEvent::Order(_)) = events.recv().await else {
        panic!("no order")
    };
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("a second fill")
    };
    assert_eq!(order.status, OrderStatus::Filled);

    socket.disconnect();
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Reconnected)
    ));
    assert_eq!(socket.connections().len(), 2);
}

/// A buy at the best price of the book names an amount of money, so nothing
/// remains in coins although the order goes on.
#[tokio::test]
async fn a_buy_for_an_amount_is_not_filled_by_its_first_execution() {
    let socket = socket().await;
    let (_server, upbit) = trader(&socket).await;
    let mut events = upbit.account_events(16).await.unwrap();
    for (order_type, side, status, quantity) in [
        ("best", "BID", OrderStatus::PartiallyFilled, None),
        ("price", "BID", OrderStatus::PartiallyFilled, None),
        ("best", "ASK", OrderStatus::Filled, Some(d("0.001"))),
    ] {
        let mut message = execution();
        message["order_type"] = json!(order_type);
        message["ask_bid"] = json!(side);
        message["trade_uuid"] = json!(format!("{order_type}-{side}"));
        message["remaining_volume"] = Value::Null;
        socket.push_bytes("/", message.to_string().into_bytes());
        let Some(AccountEvent::Order(order)) = events.recv().await else {
            panic!("no order")
        };
        assert_eq!((order.status, order.quantity), (status, quantity));
        assert!(matches!(events.recv().await, Some(AccountEvent::Fill(_))));
    }
}

#[tokio::test]
async fn a_refused_key_is_an_error() {
    let socket = MockWs::start(|frame| match frame.as_str() {
        Some(_) => Vec::new(),
        None => vec![json!({"error": {"name": "INVALID_AUTH", "message": "refused"}})],
    })
    .await;
    let (_server, upbit) = trader(&socket).await;
    let error = upbit.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
}
