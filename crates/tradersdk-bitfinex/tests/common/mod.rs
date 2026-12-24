//! A Bitfinex for the tests: its public answers were recorded on 2026-12-24,
//! the others follow the documentation of its API.
#![allow(dead_code)]

use hmac::{Hmac, Mac};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::Sha384;
use tradersdk_bitfinex::BitfinexTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";
pub const SWAP_NATIVE: &str = "tBTCF0:USTF0";
pub const SPOT_NATIVE: &str = "tBTCUST";

/// 2026-12-24 in milliseconds.
pub const NOW_MS: i64 = 1_798_140_000_000;

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn native(market: MarketType) -> &'static str {
    match market {
        MarketType::Spot => SPOT_NATIVE,
        MarketType::Swap => SWAP_NATIVE,
    }
}

/// The path of the request that lists the instruments.
pub fn conf(market: MarketType) -> &'static str {
    match market {
        MarketType::Spot => "/v2/conf/pub:list:pair:exchange,pub:info:pair,pub:map:currency:sym",
        MarketType::Swap => {
            "/v2/conf/pub:list:pair:futures,pub:info:pair:futures,pub:map:currency:sym"
        }
    }
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    let (instruments, ticker) = match market {
        MarketType::Spot => ("instruments_spot", "ticker_spot"),
        MarketType::Swap => ("instruments_swap", "ticker_swap"),
    };
    server.on("GET", conf(market), Answer::json(recorded(instruments)));
    let path = format!("/v2/ticker/{}", native(market));
    server.on("GET", &path, Answer::json(recorded(ticker)));
    server.on("GET", "/v2/status/deriv", Answer::json(recorded("status")));
    let orders = format!("/v2/auth/r/orders/{}", native(market));
    server.on("POST", &orders, Answer::json(json!([])));
}

pub fn config(market: MarketType, server: &MockHttp) -> ExchangeConfig {
    ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
}

pub async fn bitfinex(market: MarketType) -> (MockHttp, BitfinexTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let trader = BitfinexTrader::with_config(config(market, &server)).unwrap();
    (server, trader)
}

/// An order row. `amount` is what is left, `original` what was ordered, both
/// negative for a sale.
pub struct Row {
    pub id: i64,
    pub cid: i64,
    pub symbol: &'static str,
    pub amount: &'static str,
    pub original: &'static str,
    pub kind: &'static str,
    pub flags: i64,
    pub status: String,
    pub price: &'static str,
    pub created_ms: i64,
}

impl Default for Row {
    fn default() -> Self {
        Self {
            id: 7_310_042,
            cid: 7_310_043,
            symbol: SWAP_NATIVE,
            amount: "0.05",
            original: "0.05",
            kind: "LIMIT",
            flags: 0,
            status: "ACTIVE".to_owned(),
            price: "47001",
            created_ms: NOW_MS,
        }
    }
}

impl Row {
    pub fn json(&self) -> Value {
        let number = |text: &str| -> Value { serde_json::from_str(text).unwrap() };
        let mut row = vec![Value::Null; 32];
        for (index, value) in [
            (0, json!(self.id)),
            (2, json!(self.cid)),
            (3, json!(self.symbol)),
            (4, json!(self.created_ms)),
            (5, json!(self.created_ms + 1)),
            (6, number(self.amount)),
            (7, number(self.original)),
            (8, json!(self.kind)),
            (12, json!(self.flags)),
            (13, json!(self.status)),
            (16, number(self.price)),
            (17, json!(0)),
            (19, json!(0)),
        ] {
            row[index] = value;
        }
        Value::Array(row)
    }
}

/// A notification, the answer to everything that changes something.
pub fn note(kind: &str, data: Value) -> Value {
    json!([NOW_MS, kind, null, null, data, null, "SUCCESS", "done"])
}

pub fn failure(kind: &str, data: Value, code: i64, message: &str) -> Value {
    json!([NOW_MS, kind, null, null, data, code, "ERROR", message])
}

/// A refusal of a request. Bitfinex sends it with status 500, which the core
/// takes for a lost answer before the adapter sees it, so most tests send the
/// body with status 200.
pub fn error(code: i64, message: &str) -> Answer {
    Answer::json(json!(["error", code, message]))
}

pub fn hmac384(secret: &str, payload: &str) -> String {
    let mut mac = Hmac::<Sha384>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Check the signature: `/api/`, the path, the nonce and the body.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("bfx-signature") else {
        return Signature::Missing;
    };
    let header = |name| request.header(name).unwrap_or_default();
    if header("bfx-apikey") != credentials.api_key.expose() {
        return Signature::Wrong("another key".into());
    }
    let nonce = header("bfx-nonce");
    let payload = format!("/api{}{nonce}{}", request.path, request.body);
    match sent == hmac384(credentials.api_secret.expose(), &payload) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}

/// The answer to a submit: the row of the order that was asked for.
pub fn accepted(request: &Request) -> Answer {
    let body = request.json();
    let mut row = Row::default().json();
    row[2] = body["cid"].clone();
    row[3] = body["symbol"].clone();
    for index in [6, 7] {
        row[index] = body["amount"].clone();
    }
    row[8] = body["type"].clone();
    Answer::json(note("on-req", json!([row])))
}

/// The answer to a sign-in over the WebSocket.
pub fn signed_in() -> Value {
    json!({"event": "auth", "status": "OK", "chanId": 0, "userId": 1})
}
