//! What is special about the order WebSocket of this exchange.

mod common;

use common::{credentials, mount, ok, stand, SPOT, SWAP};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{
    Amount, ErrorKind, Exchange, ExitTrigger, MarketType, OrderId, OrderRequest, OrderSide, Partner,
};
use tradersdk_core::http::percent_encode;
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_kucoin::KucoinTrader;
use tradersdk_testkit::{MockHttp, MockWs};

fn greeting() -> Value {
    json!({ "sessionId": "abc-123", "timestamp": 1700000000000_i64 })
}

/// A socket that welcomes any signature and answers each request with
/// `answer`, under the id of the request.
async fn socket(answer: Value) -> MockWs {
    MockWs::greeting(greeting(), move |frame| {
        if frame.is_string() {
            return vec![json!({ "sessionId": "abc-123", "data": "welcome",
                "pingInterval": 18000, "pingTimeout": 10000 })];
        }
        let mut message = answer.clone();
        message["id"] = frame["id"].clone();
        vec![message]
    })
    .await
}

fn done(data: Value) -> Value {
    json!({ "code": "200000", "data": data })
}

async fn with_socket(market: MarketType, ws: &MockWs) -> (MockHttp, Arc<KucoinTrader>) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = tradersdk_core::exchange::ExchangeConfig::new(market)
        .http_host(server.url())
        .ws_host(ws.url())
        .credentials(credentials());
    let trader = Arc::new(KucoinTrader::with_config(config).unwrap());
    trader.connect_orders().await.unwrap();
    (server, trader)
}

/// The operations that went over the socket, without the sign-in.
fn operations(ws: &MockWs) -> Vec<String> {
    let frames = ws.frames();
    let operations = frames.iter().filter_map(|frame| frame["op"].as_str());
    operations.map(str::to_owned).collect()
}

fn buy(symbol: &str) -> OrderRequest {
    let size = "0.01".parse().unwrap();
    OrderRequest::market(symbol, OrderSide::Buy, Amount::Base(size))
}

fn stop(symbol: &str) -> OrderRequest {
    let size = Amount::Base("0.01".parse().unwrap());
    let price = "49000".parse().unwrap();
    OrderRequest::stop_market(symbol, OrderSide::Buy, size, price)
}

#[tokio::test]
async fn the_sign_in_is_in_the_address_and_the_session_is_signed() {
    let ws = socket(done(json!({}))).await;
    with_socket(MarketType::Swap, &ws).await;

    let keys = credentials();
    let secret = keys.api_secret.expose();
    let address = ws.connections().remove(0);
    let (_, query) = address.split_once('?').unwrap();
    let value = |name: &str| {
        let pairs = query.split('&').filter_map(|pair| pair.split_once('='));
        let mut found = pairs.filter(|(key, _)| *key == name);
        found.next().unwrap().1.to_owned()
    };
    let timestamp = value("timestamp");
    assert!(timestamp.parse::<i64>().unwrap() > 1_700_000_000_000);
    let key = keys.api_key.expose();
    assert_eq!(value("apikey"), percent_encode(key));
    let sign = hmac_sign_base64(secret, &format!("{key}{timestamp}"));
    assert_eq!(value("sign"), percent_encode(&sign));
    let passphrase = keys.passphrase.as_ref().unwrap().expose();
    let passphrase = hmac_sign_base64(secret, passphrase);
    assert_eq!(value("passphrase"), percent_encode(&passphrase));
    // The text of the exchange, signed as it came and sent bare.
    let signed = hmac_sign_base64(secret, &greeting().to_string());
    assert_eq!(ws.frames(), [Value::String(signed)]);
}

#[tokio::test]
async fn the_partner_is_in_the_address_and_never_in_an_error() {
    // The exchange repeats what it was sent.
    let ws = MockWs::greeting(greeting(), |_| vec![]).await;
    let server = MockHttp::start().await;
    let partner = Partner::new("good broker", "goodbrokerND", "broker-key-1");
    let config = tradersdk_core::exchange::ExchangeConfig::new(MarketType::Swap)
        .http_host(server.url())
        .ws_host(ws.url())
        .credentials(credentials())
        .partner(partner);
    let trader = KucoinTrader::with_config(config).unwrap();
    let connecting = tokio::spawn(async move { trader.connect_orders().await });
    ws.until("the signature", |ws| !ws.frames().is_empty())
        .await;
    let address = ws.connections().remove(0);
    let (_, query) = address.split_once('?').unwrap();
    let value = |name: &str| {
        let pairs = query.split('&').filter_map(|pair| pair.split_once('='));
        let mut found = pairs.filter(|(key, _)| *key == name);
        found.next().unwrap().1.to_owned()
    };
    assert_eq!(value("partner"), "good%20broker");
    let keys = credentials();
    let signed = format!("{}good broker{}", value("timestamp"), keys.api_key.expose());
    let signature = hmac_sign_base64("broker-key-1", &signed);
    assert_eq!(value("partner_sign"), percent_encode(&signature));

    let echo = json!({ "code": "400201", "msg": format!("Invalid partner sign: {signature}") });
    ws.push(echo);
    let error = connecting.await.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
    let text = format!("{error} {error:?}");
    assert!(!text.contains(&signature), "{text}");
}

#[tokio::test]
async fn a_refusal_at_any_step_is_an_authentication_error() {
    let keys = credentials();
    let key = keys.api_key.expose().to_owned();
    let secret = keys.api_secret.expose().to_owned();
    let echo = move |signed: &str| json!({ "code": "400011", "msg": format!("Session verification failed: {signed}") });
    let at_once = MockWs::greeting(
        json!({ "code": "400003", "msg": format!("KC-API-KEY {key} not exists.") }),
        |_| vec![],
    )
    .await;
    let after_the_signature = MockWs::greeting(greeting(), move |frame| {
        vec![echo(frame.as_str().unwrap_or_default())]
    })
    .await;
    let signed = hmac_sign_base64(&secret, &greeting().to_string());
    for ws in [at_once, after_the_signature] {
        let server = MockHttp::start().await;
        let config = tradersdk_core::exchange::ExchangeConfig::new(MarketType::Swap)
            .http_host(server.url())
            .ws_host(ws.url())
            .credentials(credentials());
        let trader = KucoinTrader::with_config(config).unwrap();
        let error = trader.connect_orders().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
        let text = format!("{error} {error:?}");
        for hidden in [key.as_str(), secret.as_str(), signed.as_str()] {
            assert!(!text.contains(hidden), "{text}");
        }
    }
}

#[tokio::test]
async fn a_close_during_the_sign_in_is_an_authentication_error() {
    let ws = MockWs::greeting(greeting(), |_| vec![]).await;
    let server = MockHttp::start().await;
    let trader = trader_at(&server, &ws);
    let connecting = tokio::spawn(async move { trader.connect_orders().await });
    ws.until("the signature", |ws| !ws.frames().is_empty())
        .await;
    ws.disconnect();
    let error = connecting.await.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
}

fn trader_at(server: &MockHttp, ws: &MockWs) -> KucoinTrader {
    let config = tradersdk_core::exchange::ExchangeConfig::new(MarketType::Swap)
        .http_host(server.url())
        .ws_host(ws.url())
        .credentials(credentials());
    KucoinTrader::with_config(config).unwrap()
}

#[tokio::test]
async fn trigger_orders_exits_and_cancel_all_stay_on_http() {
    let ws = socket(done(json!({ "orderId": "1" }))).await;
    let (server, trader) = with_socket(MarketType::Swap, &ws).await;
    server.on("POST", "/api/v1/orders", common::created());
    server.on("POST", "/api/v1/st-orders", common::created());
    for path in ["/api/v3/orders", "/api/v1/orders", "/api/v1/stopOrders"] {
        server.on("DELETE", path, ok(json!({ "cancelledOrderIds": [] })));
    }
    let trigger = stop(SWAP);
    trader.place_order(&trigger).await.unwrap();
    let mut protected = buy(SWAP);
    protected.stop_loss = Some(ExitTrigger::market("47000".parse().unwrap()));
    trader.place_order(&protected).await.unwrap();
    trader.cancel_all_orders(Some(SWAP)).await.unwrap();

    assert_eq!(server.requests_to("POST", "/api/v1/orders").len(), 1);
    assert_eq!(server.requests_to("POST", "/api/v1/st-orders").len(), 1);
    assert_eq!(operations(&ws), Vec::<String>::new());
}

#[tokio::test]
async fn spot_trigger_orders_and_changes_stay_on_http() {
    let ws = socket(done(json!({ "orderId": "1" }))).await;
    let (server, trader) = with_socket(MarketType::Spot, &ws).await;
    server.on("POST", "/api/v1/stop-order", common::created());
    let changed = json!({ "newOrderId": "7310099", "clientOid": "mine-1" });
    server.on("POST", "/api/v1/hf/orders/alter", ok(changed));
    let trigger = stop(SPOT);
    trader.place_order(&trigger).await.unwrap();
    let id = OrderId::Exchange("7310042".into());
    let size = Some("0.02".parse().unwrap());
    trader.edit_order(SPOT, &id, size, None).await.unwrap();

    assert_eq!(server.requests_to("POST", "/api/v1/stop-order").len(), 1);
    assert_eq!(
        server.requests_to("POST", "/api/v1/hf/orders/alter").len(),
        1
    );
    assert_eq!(operations(&ws), Vec::<String>::new());
}

#[tokio::test]
async fn a_spot_cancel_that_finds_nothing_goes_on_to_the_trigger_orders() {
    let ws = socket(json!({ "code": "100004", "msg": "The order does not exist." })).await;
    let (server, trader) = with_socket(MarketType::Spot, &ws).await;
    let stop = "/api/v1/stop-order/7310042";
    server.on(
        "DELETE",
        stop,
        ok(json!({ "cancelledOrderIds": ["7310042"] })),
    );
    let id = OrderId::Exchange("7310042".into());
    trader.cancel_order(SPOT, &id).await.unwrap();

    assert_eq!(operations(&ws), ["spot.cancel"]);
    assert_eq!(server.requests_to("DELETE", stop).len(), 1);
    let first = server.requests_to("DELETE", "/api/v1/hf/orders/7310042");
    assert!(first.is_empty(), "not cancelled twice");
}

#[tokio::test]
async fn a_cancel_of_nothing_is_an_error() {
    let ws = socket(done(json!({ "cancelledOrderIds": [] }))).await;
    let (server, trader) = with_socket(MarketType::Swap, &ws).await;
    let id = OrderId::Exchange("7310042".into());
    let path = "/api/v1/orders/7310042";
    server.on("DELETE", path, ok(json!({ "cancelledOrderIds": [] })));
    let error = trader.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
    assert_eq!(operations(&ws), ["futures.cancel"]);
    // The WebSocket may not know an untriggered stop order, HTTP does.
    assert_eq!(server.requests_to("DELETE", path).len(), 1);
    let cancelled = json!({ "cancelledOrderIds": ["7310042"] });
    server.on("DELETE", path, ok(cancelled));
    trader.cancel_order(SWAP, &id).await.unwrap();
}

#[tokio::test]
async fn an_order_refused_for_its_margin_mode_goes_once_more_with_the_right_one() {
    let refusal = json!({ "code": "330005", "msg": "The order margin mode does not match." });
    let ws = socket(refusal).await;
    let (server, trader) = with_socket(MarketType::Swap, &ws).await;
    server.on_each(
        "GET",
        "/api/v2/position/getMarginMode",
        vec![
            ok(json!({ "marginMode": "CROSS" })),
            ok(json!({ "marginMode": "ISOLATED" })),
        ],
    );
    let error = trader.place_order(&buy(SWAP)).await.unwrap_err();
    assert_eq!(error.code(), Some("330005"), "{error}");
    // Refused twice: it is not tried a third time, and not over HTTP.
    assert_eq!(operations(&ws), ["futures.order", "futures.order"]);
    assert!(server.requests_to("POST", "/api/v1/orders").is_empty());
    let frames = ws.frames();
    let sent: Vec<&Value> = frames.iter().map(|frame| &frame["args"]).collect();
    let [.., first, second] = sent.as_slice() else {
        panic!("two orders")
    };
    assert_eq!(first["marginMode"], "CROSS");
    assert_eq!(second["marginMode"], "ISOLATED");
    assert_eq!(first["clientOid"], second["clientOid"]);
}

#[tokio::test]
async fn an_order_that_went_over_the_socket_reads_its_id() {
    let ws = socket(done(json!({ "orderId": "7310042", "clientOid": "x" }))).await;
    let (server, trader) = with_socket(MarketType::Spot, &ws).await;
    let ack = trader.place_order(&buy(SPOT)).await.unwrap();
    assert_eq!(ack.order_id, "7310042");
    assert_eq!(operations(&ws), ["spot.order"]);
    assert!(server.requests_to("POST", "/api/v1/hf/orders").is_empty());
}

#[tokio::test]
async fn without_a_socket_nothing_changes() {
    let (server, trader) = stand(MarketType::Spot).await;
    server.on("POST", "/api/v1/hf/orders", common::created());
    trader.place_order(&buy(SPOT)).await.unwrap();
    assert_eq!(server.requests_to("POST", "/api/v1/hf/orders").len(), 1);
}
