//! What goes over the order WebSocket, and what stays on the HTTP API while it
//! is open.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_bitget::BitgetTrader;
use tradersdk_core::exchange::*;
use tradersdk_testkit::{credentials, MockHttp, MockWs};

const CANCEL: &str = "/api/v2/mix/order/cancel-order";
const SPOT_CANCEL: &str = "/api/v2/spot/trade/cancel-order";
const CANCEL_PLAN: &str = "/api/v2/mix/order/cancel-plan-order";

/// A socket that takes the sign-in and every order. It refuses the cancel of an
/// order whose id is `unknown`.
async fn socket() -> MockWs {
    MockWs::start(|frame| match frame["op"].as_str() {
        Some("login") => vec![json!({"event": "login", "code": "0", "msg": ""})],
        Some("trade") => {
            let mut arg = frame["args"][0].clone();
            let (event, code) = match arg["params"]["orderId"] == "unknown" {
                true => ("error", 43001),
                false => ("trade", 0),
            };
            arg["params"] = json!({"orderId": "7310042", "clientOid": "x"});
            vec![json!({"event": event, "arg": [arg], "code": code, "msg": "Success"})]
        }
        _ => Vec::new(),
    })
    .await
}

/// An adapter with an open order socket, and an HTTP API that takes every write.
async fn open(market: MarketType) -> (MockHttp, MockWs, BitgetTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    for path in [
        PLACE,
        PLACE_PLAN,
        PLACE_SPOT,
        SPOT_CANCEL,
        CANCEL_PLAN,
        "/api/v2/mix/order/batch-cancel-orders",
        "/api/v2/mix/order/modify-order",
    ] {
        server.on("POST", path, ok(json!({"orderId": "1", "clientOid": "x"})));
    }
    server.on("GET", ORDER_DETAIL, ok(order("7310042", "live")));
    let socket = socket().await;
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    let bitget = BitgetTrader::with_config(config).unwrap();
    bitget.connect_orders().await.unwrap();
    (server, socket, bitget)
}

/// The order requests the socket got.
fn over_socket(socket: &MockWs) -> Vec<Value> {
    socket
        .frames()
        .into_iter()
        .filter(|frame| frame["op"] == "trade")
        .map(|frame| frame["args"][0].clone())
        .collect()
}

/// The paths of the writes the HTTP API got.
fn over_http(server: &MockHttp) -> Vec<String> {
    server
        .requests()
        .into_iter()
        .filter(|request| request.method == "POST")
        .map(|request| request.path)
        .collect()
}

#[tokio::test]
async fn a_contract_order_and_its_cancel_go_over_the_socket() {
    let (server, socket, bitget) = open(MarketType::Swap).await;
    assert_eq!(socket.connections(), ["/v2/ws/private"]);
    let order = OrderRequest::limit(SWAP, OrderSide::Buy, Amount::Base(d("0.01")), d("40000"))
        .stop_loss(ExitTrigger::market(d("39000")))
        .client_order_id("mine-1");
    let ack = bitget.place_order(&order).await.unwrap();
    assert_eq!(ack.order_id, "7310042");
    let id = OrderId::Client("mine-1".into());
    bitget.cancel_order(SWAP, &id).await.unwrap();

    let sent = over_socket(&socket);
    let head = |arg: &Value| {
        ["instType", "instId", "channel"].map(|name| arg[name].as_str().unwrap().to_owned())
    };
    assert_eq!(head(&sent[0]), ["USDT-FUTURES", "BTCUSDT", "place-order"]);
    assert_eq!(
        sent[0]["params"],
        json!({
            "orderType": "limit", "side": "buy", "size": "0.01", "price": "40000",
            "force": "gtc", "clientOid": "mine-1", "marginCoin": "USDT",
            "marginMode": "crossed", "reduceOnly": "NO", "presetStopLossPrice": "39000",
        })
    );
    assert_eq!(head(&sent[1]), ["USDT-FUTURES", "BTCUSDT", "cancel-order"]);
    assert_eq!(sent[1]["params"], json!({"clientOid": "mine-1"}));
    assert!(over_http(&server).is_empty());
}

#[tokio::test]
async fn what_the_socket_has_no_channel_or_field_for_goes_over_http() {
    let (server, socket, bitget) = open(MarketType::Swap).await;
    let size = Amount::Base(d("0.01"));

    let stop = OrderRequest::stop_market(SWAP, OrderSide::Sell, size, d("45000"));
    bitget.place_order(&stop).await.unwrap();
    let mut exit = ExitTrigger::market(d("39000"));
    exit.order_price = Some(d("38900"));
    let priced = OrderRequest::limit(SWAP, OrderSide::Buy, size, d("40000")).stop_loss(exit);
    bitget.place_order(&priced).await.unwrap();
    let usdc = OrderRequest::limit("BTC/USDC:USDC", OrderSide::Buy, size, d("40000"));
    bitget.place_order(&usdc).await.unwrap();
    bitget
        .edit_order(
            SWAP,
            &OrderId::Exchange("7310042".into()),
            None,
            Some(d("40001")),
        )
        .await
        .unwrap();
    bitget.cancel_all_orders(Some(SWAP)).await.unwrap();

    assert_eq!(
        over_http(&server),
        [
            PLACE_PLAN,
            PLACE,
            PLACE,
            "/api/v2/mix/order/modify-order",
            "/api/v2/mix/order/batch-cancel-orders",
        ]
    );
    assert!(over_socket(&socket).is_empty());
}

#[tokio::test]
async fn a_spot_order_with_an_exit_goes_over_http() {
    let (server, socket, bitget) = open(MarketType::Spot).await;
    let buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("100")));
    bitget.place_order(&buy).await.unwrap();
    let guarded = OrderRequest::limit(SPOT, OrderSide::Buy, Amount::Base(d("0.01")), d("40000"))
        .take_profit(ExitTrigger::market(d("50000")));
    bitget.place_order(&guarded).await.unwrap();

    let sent = over_socket(&socket);
    assert_eq!(sent.len(), 1);
    assert_eq!(
        (&sent[0]["instType"], &sent[0]["params"]["size"]),
        (&json!("SPOT"), &json!("100"))
    );
    assert_eq!(over_http(&server), [PLACE_SPOT]);
}

/// An order with a trigger is not among the regular ones: the socket does not
/// know it, and it is cancelled over HTTP.
#[tokio::test]
async fn an_order_with_a_trigger_is_still_cancelled_over_http() {
    let (server, socket, bitget) = open(MarketType::Swap).await;
    let mut row = order("unknown", "live");
    row["planType"] = json!("normal_plan");
    row["planStatus"] = json!("live");
    row["triggerPrice"] = json!("45000");
    let rows = json!({"entrustedList": [row], "endId": null});
    server.on("GET", "/api/v2/mix/order/orders-plan-pending", ok(rows));
    let id = OrderId::Exchange("unknown".into());
    bitget.cancel_order(SWAP, &id).await.unwrap();
    assert_eq!(over_socket(&socket).len(), 1);
    assert_eq!(over_http(&server), [CANCEL_PLAN]);
}

#[tokio::test]
async fn demo_trading_keeps_its_orders_on_http() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    server.on("POST", PLACE, ok(json!({"orderId": "1", "clientOid": "x"})));
    server.on(
        "POST",
        CANCEL,
        ok(json!({"orderId": "1", "clientOid": "x"})),
    );
    let socket = socket().await;
    let config = ExchangeConfig::new(MarketType::Swap)
        .testnet(true)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    let bitget = BitgetTrader::with_config(config).unwrap();
    assert!(!bitget.capabilities().has(Capability::ConnectOrders));
    let error = bitget.connect_orders().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);

    let order = OrderRequest::limit(SWAP, OrderSide::Buy, Amount::Base(d("0.01")), d("40000"));
    bitget.place_order(&order).await.unwrap();
    bitget
        .cancel_order(SWAP, &OrderId::Exchange("1".into()))
        .await
        .unwrap();
    // A connection would open in the background.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(socket.connections().is_empty());
    assert_eq!(over_http(&server), [PLACE, CANCEL]);
}
