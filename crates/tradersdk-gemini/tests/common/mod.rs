//! A Gemini for the tests: the public answers in `tests/data` were recorded from
//! the real exchange on 2026-12-25, the others follow its documentation.
#![allow(dead_code)]

use base64::Engine;
use hmac::{Hmac, Mac};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::Sha384;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_gemini::GeminiTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SPOT: &str = "BTC/USD";
pub const SWAP: &str = "BTC/GUSD:GUSD";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// A refusal as the REST API words it.
pub fn refused(status: u16, reason: &str) -> Answer {
    Answer::json(json!({"result": "error", "reason": reason, "message": format!("{reason}!")}))
        .with_status(status)
}

/// A row of `/v1/order/status`, `/v1/orders` and `/v1/orders/history`.
pub fn order(id: u64, symbol: &str) -> Value {
    json!({
        "order_id": id.to_string(), "id": id.to_string(), "symbol": symbol,
        "exchange": "gemini", "avg_execution_price": "0.00", "side": "buy",
        "type": "exchange limit", "timestamp": "1798085000", "timestampms": 1_798_085_000_123_i64,
        "is_live": true, "is_cancelled": false, "is_hidden": false, "was_forced": false,
        "executed_amount": "0", "remaining_amount": "0.05", "original_amount": "0.05",
        "price": "47000.01", "client_order_id": format!("mine-{id}"), "options": [],
    })
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    server.on(
        "GET",
        "/v1/symbols/details/all",
        Answer::json(recorded("instruments")),
    );
    let (symbol, kind) = match market {
        MarketType::Spot => ("btcusd", "spot"),
        MarketType::Swap => ("btcgusdperp", "swap"),
    };
    for (path, file) in [
        (
            format!("/v1/pubticker/{symbol}"),
            format!("pubticker_{kind}"),
        ),
        (format!("/v2/ticker/{symbol}"), format!("ticker_{kind}")),
    ] {
        server.on("GET", &path, Answer::json(recorded(&file)));
    }
}

pub fn config(server: &MockHttp, market: MarketType) -> ExchangeConfig {
    ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        // Refuses the upgrade: nothing in a test may reach the exchange.
        .ws_host(server.ws_url())
}

pub async fn gemini(market: MarketType) -> (MockHttp, GeminiTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let trader = GeminiTrader::with_config(config(&server, market)).unwrap();
    (server, trader)
}

/// What a signed request carries in its payload header.
pub fn payload(request: &Request) -> Value {
    let header = request.header("X-GEMINI-PAYLOAD").expect("no payload");
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(header)
        .expect("not base64");
    serde_json::from_slice(&bytes).expect("not JSON")
}

pub fn hmac(secret: &str, text: &str) -> String {
    let mut mac = Hmac::<Sha384>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(text.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Check a signed request: the key, the signature of the payload, the path and
/// the nonce in seconds.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("X-GEMINI-SIGNATURE") else {
        return Signature::Missing;
    };
    if request.header("X-GEMINI-APIKEY") != Some(credentials.api_key.expose()) {
        return Signature::Wrong("another key".into());
    }
    let encoded = request.header("X-GEMINI-PAYLOAD").unwrap_or_default();
    if sent != hmac(credentials.api_secret.expose(), encoded) {
        return Signature::Wrong("the signature does not match".into());
    }
    let body = payload(request);
    if body["request"] != request.path.as_str() {
        return Signature::Wrong(format!("the payload is for {}", body["request"]));
    }
    let nonce = body["nonce"].as_i64().unwrap_or_default();
    let now = tradersdk_core::utils::timestamp_secs();
    if (nonce - now).abs() > 30 {
        return Signature::Wrong(format!("the nonce {nonce} is not the time in seconds"));
    }
    Signature::Valid
}
