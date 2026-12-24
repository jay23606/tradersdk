//! A Deribit for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_deribit::DeribitTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const INVERSE: &str = "BTC/USD:BTC";
pub const LINEAR: &str = "BTC/USDC:USDC";
pub const SPOT: &str = "BTC/USDC";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn ok(result: Value) -> Answer {
    Answer::json(json!({"jsonrpc": "2.0", "result": result, "usOut": 1_798_085_400_987_654_i64}))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({
        "jsonrpc": "2.0", "error": {"code": code, "message": message},
        "usOut": 1_798_085_400_987_654_i64,
    }))
    .with_status(400)
}

/// The parameters of a request: in the body of a write, which is a JSON-RPC
/// message over HTTP, and in the query of a read.
pub fn sent(request: &Request) -> Value {
    if request.method == "GET" {
        let pairs = request.params().into_iter();
        return Value::Object(pairs.map(|(name, value)| (name, value.into())).collect());
    }
    let body = request.json();
    match body.get("params") {
        Some(params) => params.clone(),
        None => body,
    }
}

pub fn text(request: &Request, name: &str) -> String {
    match &sent(request)[name] {
        Value::String(text) => text.clone(),
        Value::Null => panic!("no {name} in {request:?}"),
        other => other.to_string(),
    }
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, ticker: &str) {
    for (path, file) in [
        ("get_instruments", "instruments"),
        ("ticker", ticker),
        ("get_time", "time"),
    ] {
        let path = format!("/api/v2/public/{path}");
        server.on("GET", &path, Answer::json(recorded(file)));
    }
}

pub fn config(server: &MockHttp, market: MarketType) -> ExchangeConfig {
    ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
}

pub async fn deribit(market: MarketType) -> (MockHttp, DeribitTrader) {
    let server = MockHttp::start().await;
    let ticker = match market {
        MarketType::Spot => "ticker_spot",
        MarketType::Swap => "ticker_inverse",
    };
    mount(&server, ticker);
    let trader = DeribitTrader::with_config(config(&server, market)).unwrap();
    (server, trader)
}

/// A row of the order lists and of the account stream.
pub fn order(id: &str, instrument: &str, state: &str) -> Value {
    json!({
        "order_id": id, "label": format!("mine-{id}"), "instrument_name": instrument,
        "order_state": state, "order_type": "limit", "direction": "buy",
        "time_in_force": "good_til_cancelled", "price": 47000.5, "amount": 100.0,
        "filled_amount": 0.0, "average_price": 0.0, "post_only": false,
        "reduce_only": false, "creation_timestamp": 1_798_085_000_000_i64,
        "last_update_timestamp": 1_798_085_001_000_i64,
    })
}

/// A row of the fill list and of the account stream.
pub fn fill(id: &str, time_ms: i64) -> Value {
    json!({
        "trade_id": id, "order_id": "o-1", "instrument_name": "BTC-PERPETUAL",
        "timestamp": time_ms, "direction": "sell", "price": 47110.5, "amount": 40.0,
        "liquidity": "T", "fee": 0.00000025, "fee_currency": "BTC",
    })
}

/// Check the signature of a request, as the authentication guide builds it.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("Authorization") else {
        return Signature::Missing;
    };
    let Some(fields) = sent.strip_prefix("deri-hmac-sha256 ") else {
        return Signature::Wrong("another scheme".into());
    };
    let field = |name: &str| {
        let mut parts = fields.split(',').filter_map(|part| part.split_once('='));
        parts
            .find(|(key, _)| *key == name)
            .map_or("", |(_, value)| value)
    };
    if field("id") != credentials.api_key.expose() {
        return Signature::Wrong("another key".into());
    }
    let path = match request.query.as_str() {
        "" => request.path.clone(),
        query => format!("{}?{query}", request.path),
    };
    let text = format!(
        "{}\n{}\n{}\n{path}\n{}\n",
        field("ts"),
        field("nonce"),
        request.method,
        request.body
    );
    match field("sig") == hmac_sign(credentials.api_secret.expose(), &text) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
