//! Orders and fills from the private streams.

mod common;

use common::{d, mount, spot_refused, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::hmac_sign;
use tradersdk_ourbit::OurbitTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs};

async fn trader(market: MarketType, socket: &MockWs) -> (MockHttp, OurbitTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, OurbitTrader::with_config(config).unwrap())
}

async fn spot_socket(answer: &'static str) -> MockWs {
    MockWs::start(move |frame| match frame["method"].as_str() {
        Some("SUBSCRIPTION") => vec![json!({"id": 0, "code": 0, "msg": answer})],
        _ => Vec::new(),
    })
    .await
}

const SUBSCRIBED: &str = "spot@private.orders.v3.api,spot@private.deals.v3.api";

#[tokio::test]
async fn spot_orders_and_fills_arrive_as_events() {
    let socket = spot_socket(SUBSCRIBED).await;
    let (server, ourbit) = trader(MarketType::Spot, &socket).await;
    server.on(
        "POST",
        "/api/v3/userDataStream",
        Answer::json(json!({"listenKey": "key-one"})),
    );
    let mut events = ourbit.account_events(16).await.unwrap();
    let path = socket.connections()[0].clone();
    assert!(path.ends_with("listenKey=key-one"), "{path}");
    assert_eq!(
        socket.frames()[0]["params"],
        json!(SUBSCRIBED.split(',').collect::<Vec<_>>())
    );
    let asked = server.requests_to("POST", "/api/v3/userDataStream");
    assert!(asked[0].field("signature").is_some());

    let send = |channel: &str, data: Value| {
        socket.push(json!({
            "c": channel, "d": data, "s": "BTCUSDT", "t": 1_798_085_002_000_i64,
        }));
    };
    let order = |order_type: i64, status: i64| {
        json!({
            "i": "C02__1", "c": "mine1", "S": 2, "s": status, "o": order_type,
            "p": "47000.1", "v": "0.05", "cv": "0.02", "ap": "47000.0",
            "O": 1_798_085_000_000_i64,
        })
    };
    // A stop order that waits for its price is no order of the book.
    send("spot@private.orders.v3.api", order(100, 1));
    send("spot@private.orders.v3.api", order(1, 3));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str(), order.side),
        ("C02__1", SPOT, OrderSide::Sell)
    );
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!((order.quantity, order.filled), (Some(d("0.05")), d("0.02")));
    assert_eq!(order.client_order_id.as_deref(), Some("mine1"));
    assert_eq!(order.created_us, Some(1_798_085_000_000_000));

    send(
        "spot@private.deals.v3.api",
        json!({
            "t": "t-9", "i": "C02__1", "c": "mine1", "S": 2, "p": "47000.0",
            "v": "0.02", "n": "0.0188", "N": "USDT", "m": 1,
            "T": 1_798_085_001_500_i64,
        }),
    );
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!((fill.price, fill.quantity), (d("47000.0"), d("0.02")));
    assert_eq!((fill.side, fill.is_maker), (OrderSide::Sell, Some(true)));
    assert_eq!(fill.ts_us, 1_798_085_001_500_000);
    assert_eq!(fill.fee.map(|fee| fee.amount), Some(d("0.0188")));
}

#[tokio::test]
async fn a_refused_spot_stream_is_an_error() {
    // The key is refused.
    let socket = spot_socket(SUBSCRIBED).await;
    let (server, ourbit) = trader(MarketType::Spot, &socket).await;
    server.on(
        "POST",
        "/api/v3/userDataStream",
        spot_refused(700002, "Signature for this request is not valid."),
    );
    let error = ourbit.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
    assert!(socket.connections().is_empty());

    // The channels are refused, or only one is taken, in an answer with code 0.
    for answer in ["no subscription success", "spot@private.orders.v3.api"] {
        let socket = spot_socket(answer).await;
        let (server, ourbit) = trader(MarketType::Spot, &socket).await;
        server.on(
            "POST",
            "/api/v3/userDataStream",
            Answer::json(json!({"listenKey": "key-two"})),
        );
        let error = ourbit.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error}");
    }
}

async fn futures_socket(channel: &'static str, data: &'static str) -> MockWs {
    MockWs::start(move |frame| match frame["method"].as_str() {
        Some("login") => vec![json!({"channel": channel, "data": data, "ts": 1})],
        _ => Vec::new(),
    })
    .await
}

/// The sample of the documentation.
fn pushed_order(side: i64) -> Value {
    json!({"channel": "push.personal.order", "data": {
        "orderId": 123456789, "symbol": "BTC_USDT", "positionId": 987654321,
        "price": 45000.5, "vol": 10, "leverage": 20, "side": side, "category": 1,
        "orderType": 1, "dealAvgPrice": 45000.0, "dealVol": 5,
        "orderMargin": 2250.0, "usedMargin": 1125.0, "takerFee": 0.1125,
        "makerFee": 0.09, "profit": 0, "feeCurrency": "USDT", "openType": 1,
        "state": 2, "errorCode": 0, "externalOid": "ext_001",
        "createTime": 1760942212000_i64, "updateTime": 1760942212000_i64,
        "remainVol": 5, "positionMode": 1, "reduceOnly": false,
    }, "ts": 1760942212000_i64})
}

/// The sample of the documentation.
fn pushed_fill() -> Value {
    json!({"channel": "push.personal.order.deal", "data": {
        "id": 987654321, "symbol": "BTC_USDT", "side": 1, "vol": 10,
        "price": 45000.5, "feeCurrency": "USDT", "fee": 0.225,
        "timestamp": 1760942212000_i64, "profit": 0, "isTaker": true,
        "category": 1, "orderId": 123456789, "isSelf": false,
        "externalOid": "ext_001", "positionMode": 1, "reduceOnly": false,
    }, "ts": 1760942212000_i64})
}

#[tokio::test]
async fn futures_orders_and_fills_arrive_after_the_sign_in() {
    let socket = futures_socket("rs.login", "success").await;
    let (_server, ourbit) = trader(MarketType::Swap, &socket).await;
    let mut events = ourbit.account_events(16).await.unwrap();

    let login = socket.frames()[0].clone();
    let keys = credentials();
    let time = login["param"]["reqTime"].as_str().unwrap();
    let signed = format!("{}{time}", keys.api_key.expose());
    assert_eq!(
        login["param"]["signature"],
        json!(hmac_sign(keys.api_secret.expose(), &signed))
    );

    socket.push(pushed_order(1));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str(), order.side),
        ("123456789", SWAP, OrderSide::Buy)
    );
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    // 10 and 5 contracts of 0.0001 BTC.
    assert_eq!(
        (order.quantity, order.filled),
        (Some(d("0.001")), d("0.0005"))
    );

    socket.push(pushed_fill());
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!((fill.price, fill.quantity), (d("45000.5"), d("0.001")));
    assert_eq!(fill.is_maker, Some(false));
    assert_eq!(fill.ts_us, 1_760_942_212_000_000);

    // A row that cannot be read is reported, and the stream goes on.
    socket.push(pushed_order(9));
    socket.push(pushed_order(3));
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Unreadable(_))
    ));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(order.side, OrderSide::Sell);

    // A lost connection is signed in again and reported.
    socket.disconnect();
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Reconnected)
    ));
    assert_eq!(socket.connections().len(), 2);
    assert_eq!(socket.frames().last().unwrap()["method"], "login");
}

#[tokio::test]
async fn a_refused_sign_in_is_an_error() {
    let socket = futures_socket("rs.error", "sign verify error").await;
    let (_server, ourbit) = trader(MarketType::Swap, &socket).await;
    let error = ourbit.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
}
