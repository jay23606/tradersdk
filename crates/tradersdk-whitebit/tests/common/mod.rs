//! A WhiteBIT for the tests: its public answers were recorded on 2026-12-25, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use hmac::{Hmac, Mac};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::Sha512;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};
use tradersdk_whitebit::WhitebitTrader;

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";
pub const TOKEN: &str = "testkit-ws-token";

pub const OPEN: &str = "/api/v4/orders";
pub const HISTORY: &str = "/api/v4/trade-account/order/history";
pub const DEALS: &str = "/api/v4/trade-account/executed-history";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// A refusal of a private call.
pub fn refused(status: u16, code: i64, message: &str) -> Answer {
    Answer::json(json!({"code": code, "message": message, "errors": {}})).with_status(status)
}

/// What an adapter reads before an order, and empty lists for the rest.
pub fn mount(server: &MockHttp) {
    for (path, file) in [
        ("markets", "markets"),
        ("time", "time"),
        ("futures", "futures"),
    ] {
        let path = format!("/api/v4/public/{path}");
        server.on("GET", &path, Answer::json(recorded(file)));
    }
    server.on_fn("GET", "/api/v1/public/ticker", |request| {
        let file = match request.query.contains("PERP") {
            true => "ticker_swap",
            false => "ticker_spot",
        };
        Answer::json(recorded(file))
    });
    let token = json!({"websocket_token": TOKEN});
    server.on(
        "POST",
        "/api/v4/profile/websocket_token",
        Answer::json(token),
    );
    for (path, empty) in [
        (OPEN, json!([])),
        (HISTORY, json!({})),
        (DEALS, json!({})),
        ("/api/v4/trade-account/balance", json!({})),
        ("/api/v4/collateral-account/balance-summary", json!([])),
        ("/api/v4/collateral-account/positions/open", json!([])),
        (
            "/api/v4/collateral-account/summary",
            json!({"equity": "0", "freeMargin": "0", "leverage": 10}),
        ),
    ] {
        server.on("POST", path, Answer::json(empty));
    }
}

pub async fn whitebit(market: MarketType) -> (MockHttp, WhitebitTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(server.ws_url());
    (server, WhitebitTrader::with_config(config).unwrap())
}

/// A row of the open orders and of the order history.
pub fn order(id: u64, market: &str, status: &str) -> Value {
    json!({
        "orderId": id, "clientOrderId": format!("mine-{id}"), "market": market,
        "side": "buy", "type": "limit", "timestamp": 1_798_165_000.5,
        "price": "47000.1", "amount": "0.05", "dealStock": "0", "dealMoney": "0",
        "dealFee": "0", "status": status, "postOnly": false, "ioc": false,
    })
}

/// A row of the fill list.
pub fn deal(id: u64, time: i64) -> Value {
    json!({
        "id": id, "orderId": 7, "clientOrderId": "", "time": time, "side": "sell",
        "role": 1, "amount": "0.001", "price": "49000.5", "deal": "49.0005",
        "fee": "0.049", "feeAsset": "USDT",
    })
}

/// Check the key, the Base64 payload of the body and its HMAC-SHA512.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("X-TXC-SIGNATURE") else {
        return Signature::Missing;
    };
    let header = |name| request.header(name).unwrap_or_default();
    if header("X-TXC-APIKEY") != credentials.api_key.expose() {
        return Signature::Wrong("another key".into());
    }
    let payload = header("X-TXC-PAYLOAD");
    if STANDARD.decode(payload).ok().as_deref() != Some(request.body.as_bytes()) {
        return Signature::Wrong("the payload is not the body".into());
    }
    if request.json()["request"] != request.path.as_str() || !request.json()["nonce"].is_i64() {
        return Signature::Wrong("no path or nonce in the body".into());
    }
    let secret = credentials.api_secret.expose().as_bytes();
    let mut mac = Hmac::<Sha512>::new_from_slice(secret).unwrap();
    mac.update(payload.as_bytes());
    match sent == hex::encode(mac.finalize().into_bytes()) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
