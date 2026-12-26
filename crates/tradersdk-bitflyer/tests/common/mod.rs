//! A bitFlyer for the tests: its public answers were recorded on 2026-12-24,
//! the others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_bitflyer::BitflyerTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/JPY:JPY";
pub const SPOT: &str = "BTC/JPY";
pub const SEND: &str = "/v1/me/sendchildorder";
pub const CANCEL: &str = "/v1/me/cancelchildorder";
pub const CANCEL_ALL: &str = "/v1/me/cancelallchildorders";
pub const ORDERS: &str = "/v1/me/getchildorders";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn refused(code: i64, message: &str) -> Answer {
    let body = json!({"status": code, "error_message": message, "data": null});
    Answer::json(body).with_status(400)
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp) {
    server.on("GET", "/v1/getmarkets", Answer::json(recorded("markets")));
    let ticker = Answer::json(recorded("ticker_spot"));
    server.on("GET", "/v1/getticker", ticker);
}

pub async fn bitflyer(market: MarketType) -> (MockHttp, BitflyerTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    (server, BitflyerTrader::with_config(config).unwrap())
}

/// A row of `/v1/me/getchildorders`.
pub fn row(id: i64, state: &str, executed: &str, time: &str) -> Value {
    let executed: f64 = executed.parse().unwrap();
    json!({
        "id": id, "child_order_id": format!("JOR-{id}"), "product_code": "BTC_JPY",
        "side": "BUY", "child_order_type": "LIMIT", "price": 7000000,
        "average_price": if executed > 0.0 { 7000000 } else { 0 }, "size": 0.01,
        "child_order_state": state, "expire_date": "2027-01-23T00:00:00",
        "child_order_date": time, "child_order_acceptance_id": format!("JRF-{id}"),
        "outstanding_size": 0, "cancel_size": 0, "executed_size": executed,
        "total_commission": 0, "time_in_force": "GTC",
    })
}

/// Check the headers and the signature as the documentation describes them.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("ACCESS-SIGN") else {
        return Signature::Missing;
    };
    if request.header("ACCESS-KEY") != Some(credentials.api_key.expose()) {
        return Signature::Wrong("another key".into());
    }
    let Some(time) = request.header("ACCESS-TIMESTAMP") else {
        return Signature::Wrong("no time".into());
    };
    let query = match request.query.is_empty() {
        true => String::new(),
        false => format!("?{}", request.query),
    };
    let text = format!(
        "{time}{}{}{query}{}",
        request.method, request.path, request.body
    );
    match sent == hmac_sign(credentials.api_secret.expose(), &text) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
