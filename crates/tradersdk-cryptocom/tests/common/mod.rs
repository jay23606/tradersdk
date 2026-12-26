//! A Crypto.com for the tests: its public answers were recorded on 2026-12-25,
//! the others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_cryptocom::CryptocomTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USD:USD";
pub const SPOT: &str = "BTC/USDT";

/// Start of every path of the API.
pub const API: &str = "/exchange/v1";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn path(method: &str) -> String {
    format!("{API}/{method}")
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn ok(result: Value) -> Answer {
    Answer::json(json!({"id": 1, "method": "private", "code": 0, "result": result}))
}

pub fn list(rows: Value) -> Answer {
    ok(json!({ "data": rows }))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"id": 1, "method": "private", "code": code, "message": message}))
}

/// Answer a private method.
pub fn private(server: &MockHttp, method: &str, answer: Answer) {
    server.on("POST", &path(method), answer);
}

/// The parameters of a private request.
pub fn params(request: &Request) -> Value {
    request.json()["params"].clone()
}

/// The requests of one private method.
pub fn sent(server: &MockHttp, method: &str) -> Vec<Value> {
    let requests = server.requests_to("POST", &path(method));
    requests.iter().map(params).collect()
}

/// The mark price of the contract and the index of its coin.
fn valuation(request: &Request) -> Answer {
    let field = |name| request.field(name).unwrap_or_default();
    let (name, kind) = (field("instrument_name"), field("valuation_type"));
    let value = match (name.as_str(), kind.as_str()) {
        ("BTCUSD-PERP", "mark_price") => "49572.4",
        ("BTCUSD-INDEX", "index_price") => "49601.7",
        _ => return refused(40_004, "Bad request"),
    };
    list(json!([{"v": value, "t": 1_798_164_511_000_i64}]))
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    let name = match market {
        MarketType::Spot => "spot",
        MarketType::Swap => "swap",
    };
    let instruments = Answer::json(recorded("instruments"));
    server.on("GET", &path("public/get-instruments"), instruments);
    let ticker = Answer::json(recorded(&format!("ticker_{name}")));
    server.on("GET", &path("public/get-tickers"), ticker);
    server.on_fn("GET", &path("public/get-valuations"), valuation);
    private(server, "private/get-positions", list(json!([])));
    private(server, "private/get-open-orders", list(json!([])));
    private(server, "private/advanced/get-open-orders", list(json!([])));
    let unknown = refused(40_401, "NOT_FOUND");
    private(server, "private/advanced/get-order-detail", unknown);
}

pub async fn cryptocom(market: MarketType) -> (MockHttp, CryptocomTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    (server, CryptocomTrader::with_config(config).unwrap())
}

/// A row of the order lists and of the account stream.
pub fn order(id: &str, status: &str) -> Value {
    json!({
        "account_id": "a-1", "order_id": id, "client_oid": format!("mine-{id}"),
        "order_type": "LIMIT", "time_in_force": "GOOD_TILL_CANCEL", "side": "BUY",
        "exec_inst": [], "quantity": "0.05", "limit_price": "47000.1",
        "order_value": "2350.005", "avg_price": "0", "cumulative_quantity": "0",
        "cumulative_value": "0", "cumulative_fee": "0", "status": status,
        "instrument_name": "BTCUSD-PERP", "fee_instrument_name": "USD",
        "create_time": 1_798_085_000_000_i64,
        "create_time_ns": "1798085000000123456",
        "update_time": 1_798_085_001_000_i64,
    })
}

/// A row of the trade list and of the account stream.
pub fn fill(id: &str, time_ms: i64) -> Value {
    json!({
        "account_id": "a-1", "trade_id": id, "order_id": "o-1", "client_oid": "",
        "instrument_name": "BTCUSD-PERP", "side": "SELL", "traded_price": "47110.5",
        "traded_quantity": "0.001", "fees": "-0.0259", "fee_instrument_name": "USD",
        "taker_side": "TAKER", "create_time": time_ms,
        "create_time_ns": format!("{time_ms}000000"),
    })
}

/// The parameters as they are signed, written again from the documentation.
fn signed_text(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::String(text) => text.clone(),
        Value::Array(items) => items.iter().map(signed_text).collect(),
        Value::Object(fields) => {
            let mut fields: Vec<_> = fields.iter().collect();
            fields.sort_by_key(|(key, _)| key.as_str());
            fields
                .into_iter()
                .map(|(key, value)| format!("{key}{}", signed_text(value)))
                .collect()
        }
        other => other.to_string(),
    }
}

/// Check the signature in the body of a private request.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let body = request.json();
    let Some(sent) = body["sig"].as_str() else {
        return Signature::Missing;
    };
    let key = credentials.api_key.expose();
    if body["api_key"] != key {
        return Signature::Wrong("another key".into());
    }
    let method = body["method"].as_str().unwrap_or_default();
    if !request.path.ends_with(method) {
        return Signature::Wrong("another method than the path".into());
    }
    let payload = format!(
        "{method}{}{key}{}{}",
        body["id"],
        match &body["params"] {
            Value::Null => String::new(),
            params => signed_text(params),
        },
        body["nonce"]
    );
    match sent == hmac_sign(credentials.api_secret.expose(), &payload) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
