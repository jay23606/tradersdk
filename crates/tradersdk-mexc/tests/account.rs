//! Orders and fills from the private streams.

mod common;

use common::{d, mount, spot_refused, SPOT, SWAP};
use prost::Message;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::hmac_sign;
use tradersdk_mexc::MexcTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs};

// The messages of the spot stream, with the names and numbers of the official
// schema, github.com/mexcdevelop/websocket-proto.
#[derive(Clone, PartialEq, Message)]
struct Wrapper {
    #[prost(string, tag = "1")]
    channel: String,
    #[prost(string, optional, tag = "3")]
    symbol: Option<String>,
    #[prost(int64, optional, tag = "6")]
    send_time: Option<i64>,
    #[prost(message, optional, tag = "304")]
    private_orders: Option<PrivateOrders>,
    #[prost(message, optional, tag = "306")]
    private_deals: Option<PrivateDeals>,
}

#[derive(Clone, PartialEq, Message)]
struct PrivateOrders {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(string, tag = "2")]
    client_id: String,
    #[prost(string, tag = "3")]
    price: String,
    #[prost(string, tag = "4")]
    quantity: String,
    #[prost(string, tag = "6")]
    avg_price: String,
    #[prost(int32, tag = "7")]
    order_type: i32,
    #[prost(int32, tag = "8")]
    trade_type: i32,
    #[prost(string, tag = "13")]
    cumulative_quantity: String,
    #[prost(int32, tag = "15")]
    status: i32,
    #[prost(int64, tag = "16")]
    create_time: i64,
}

#[derive(Clone, PartialEq, Message)]
struct PrivateDeals {
    #[prost(string, tag = "1")]
    price: String,
    #[prost(string, tag = "2")]
    quantity: String,
    #[prost(int32, tag = "4")]
    trade_type: i32,
    #[prost(bool, tag = "5")]
    is_maker: bool,
    #[prost(string, tag = "7")]
    trade_id: String,
    #[prost(string, tag = "9")]
    order_id: String,
    #[prost(string, tag = "10")]
    fee_amount: String,
    #[prost(string, tag = "11")]
    fee_currency: String,
    #[prost(int64, tag = "12")]
    time: i64,
}

async fn trader(market: MarketType, socket: &MockWs) -> (MockHttp, MexcTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, MexcTrader::with_config(config).unwrap())
}

async fn spot_socket(answer: &'static str) -> MockWs {
    MockWs::start(move |frame| match frame["method"].as_str() {
        Some("SUBSCRIPTION") => vec![json!({"id": 0, "code": 0, "msg": answer})],
        _ => Vec::new(),
    })
    .await
}

const SUBSCRIBED: &str = "spot@private.orders.v3.api.pb,spot@private.deals.v3.api.pb";

#[tokio::test]
async fn spot_orders_and_fills_arrive_as_events() {
    let socket = spot_socket(SUBSCRIBED).await;
    let (server, mexc) = trader(MarketType::Spot, &socket).await;
    server.on(
        "POST",
        "/api/v3/userDataStream",
        Answer::json(json!({"listenKey": "key-one"})),
    );
    let mut events = mexc.account_events(16).await.unwrap();
    let path = socket.connections()[0].clone();
    assert!(path.ends_with("listenKey=key-one"), "{path}");
    assert_eq!(
        socket.frames()[0]["params"],
        json!(SUBSCRIBED.split(',').collect::<Vec<_>>())
    );
    let asked = server.requests_to("POST", "/api/v3/userDataStream");
    assert!(asked[0].field("signature").is_some());

    let send = |order, deal| {
        let message = Wrapper {
            channel: "spot@private".into(),
            symbol: Some("BTCUSDT".into()),
            send_time: Some(1_798_085_002_000),
            private_orders: order,
            private_deals: deal,
        };
        socket.push_bytes(&path, message.encode_to_vec());
    };
    send(
        Some(PrivateOrders {
            id: "C02__1".into(),
            client_id: "mine1".into(),
            price: "47000.1".into(),
            quantity: "0.05".into(),
            avg_price: "47000.0".into(),
            order_type: 1,
            trade_type: 2,
            cumulative_quantity: "0.02".into(),
            status: 3,
            create_time: 1_798_085_000_000,
        }),
        None,
    );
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
        None,
        Some(PrivateDeals {
            price: "47000.0".into(),
            quantity: "0.02".into(),
            trade_type: 2,
            is_maker: true,
            trade_id: "t-9".into(),
            order_id: "C02__1".into(),
            fee_amount: "0.0188".into(),
            fee_currency: "USDT".into(),
            time: 1_798_085_001_500,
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
    let (server, mexc) = trader(MarketType::Spot, &socket).await;
    server.on(
        "POST",
        "/api/v3/userDataStream",
        spot_refused(700002, "Signature for this request is not valid."),
    );
    let error = mexc.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
    assert!(socket.connections().is_empty());

    // The channels are refused, in an answer with code 0.
    let socket = spot_socket("Not Subscribed successfully! [spot@private.orders.v3.api.pb].").await;
    let (server, mexc) = trader(MarketType::Spot, &socket).await;
    server.on(
        "POST",
        "/api/v3/userDataStream",
        Answer::json(json!({"listenKey": "key-two"})),
    );
    let error = mexc.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error}");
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
    let (_server, mexc) = trader(MarketType::Swap, &socket).await;
    let mut events = mexc.account_events(16).await.unwrap();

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
    let (_server, mexc) = trader(MarketType::Swap, &socket).await;
    let error = mexc.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
}
