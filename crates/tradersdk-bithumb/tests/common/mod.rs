//! A Bithumb for the tests. The public answers in `data` were recorded on
//! 2026-12-25, the private ones follow the documentation.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::{Digest, Sha512};
use tradersdk_bithumb::BithumbTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SYMBOL: &str = "BTC/KRW";
pub const NATIVE: &str = "KRW-BTC";

pub const PENDING: &str = "/v2/orders/pending";
pub const HISTORY: &str = "/v2/orders/history";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// A refusal as the documentation shows it.
pub fn refused(name: &str) -> Answer {
    let body = json!({"error": {"name": name, "message": "refused"}});
    Answer::text(400, body.to_string())
}

/// An order of the lists.
pub fn row(id: &str, state: &str, executed: &str) -> Value {
    json!({
        "order_id": id, "client_order_id": "7310043", "market": NATIVE,
        "side": "bid", "order_type": "limit", "state": state,
        "price": "47000000", "volume": "0.05", "executed_volume": executed,
        "executed_funds": "0", "paid_fee": "0",
        "created_at": "2026-12-25T11:00:00+09:00",
    })
}

/// The same order as `/v1/order` writes it.
pub fn single(id: &str, state: &str, executed: &str) -> Value {
    let mut order = row(id, state, executed);
    let fields = order.as_object_mut().unwrap();
    for (new, old) in [("uuid", "order_id"), ("ord_type", "order_type")] {
        let value = fields.remove(old).unwrap();
        fields.insert(new.into(), value);
    }
    fields.insert("trades".into(), json!([]));
    order
}

pub fn page(rows: Vec<Value>, next: Option<&str>) -> Answer {
    Answer::json(json!({"data": rows, "has_next": next.is_some(), "next_key": next}))
}

/// The public answers.
pub fn mount(server: &MockHttp) {
    for (path, file) in [
        ("/v1/market/all", "markets"),
        ("/v1/ticker", "ticker"),
        ("/v1/orderbook", "orderbook"),
        ("/v1/trades/ticks", "trades"),
        ("/v1/candles/minutes/*", "candles"),
    ] {
        server.on("GET", path, Answer::json(recorded(file)));
    }
}

/// And what an account without orders answers.
pub fn mount_account(server: &MockHttp) {
    let accounts = json!([
        {"currency": "KRW", "balance": "1000000.5", "locked": "0",
         "avg_buy_price": "0", "avg_buy_price_modified": false, "unit_currency": "KRW"},
        {"currency": "BTC", "balance": "0.4", "locked": "0.1",
         "avg_buy_price": "90000000", "avg_buy_price_modified": false, "unit_currency": "KRW"},
    ]);
    server.on("GET", "/v1/accounts", Answer::json(accounts));
    server.on("GET", PENDING, page(Vec::new(), None));
    server.on("GET", HISTORY, page(Vec::new(), None));
}

pub fn config(server: &MockHttp) -> ExchangeConfig {
    ExchangeConfig::new(MarketType::Spot)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(server.ws_url())
}

pub async fn bithumb() -> (MockHttp, BithumbTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    mount_account(&server);
    let trader = BithumbTrader::with_config(config(&server)).unwrap();
    (server, trader)
}

fn base64_url(text: &str) -> String {
    let letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let (mut bits, mut count, mut bytes) = (0u32, 0, Vec::new());
    for letter in text.chars() {
        bits = (bits << 6) | letters.find(letter).unwrap() as u32;
        count += 6;
        if count >= 8 {
            count -= 8;
            bytes.push((bits >> count) as u8);
        }
    }
    String::from_utf8(bytes).unwrap()
}

/// The names of a body in the order they are written.
fn in_order(body: &str) -> Vec<(String, Value)> {
    let parsed: serde_json::Map<String, Value> = serde_json::from_str(body).unwrap();
    let mut fields: Vec<_> = parsed.into_iter().collect();
    fields.sort_by_key(|(name, _)| body.find(&format!("\"{name}\":")));
    fields
}

/// What the hash of a request has to be made of.
fn hashed(request: &Request) -> String {
    let pairs: Vec<String> = if request.body.starts_with('{') {
        in_order(&request.body)
            .into_iter()
            .flat_map(|(name, value)| match value {
                Value::Array(items) => items
                    .iter()
                    .map(|item| format!("{name}[]={}", item.as_str().unwrap()))
                    .collect::<Vec<_>>(),
                other => vec![format!("{name}={}", other.as_str().unwrap())],
            })
            .collect()
    } else {
        request
            .params()
            .into_iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect()
    };
    pairs.join("&")
}

/// A JSON web token signed with HS256, with the SHA512 of the parameters.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("Authorization") else {
        return Signature::Missing;
    };
    let wrong = |what: &str| Signature::Wrong(format!("{what}: {sent}"));
    let Some(token) = sent.strip_prefix("Bearer ") else {
        return wrong("not a bearer token");
    };
    let parts: Vec<&str> = token.split('.').collect();
    let [head, payload, signature] = parts[..] else {
        return wrong("not three parts");
    };
    let expected = hmac_sign_base64(
        credentials.api_secret.expose(),
        &format!("{head}.{payload}"),
    );
    let expected = expected.trim_end_matches('=').replace('+', "-");
    if signature != expected.replace('/', "_") {
        return wrong("the signature");
    }
    let claims: Value = serde_json::from_str(&base64_url(payload)).unwrap();
    if claims["access_key"] != credentials.api_key.expose() {
        return wrong("the key");
    }
    if claims["nonce"].as_str().is_none_or(str::is_empty) || !claims["timestamp"].is_i64() {
        return wrong("nonce or time");
    }
    let hashed = hashed(request);
    let hash: String = Sha512::digest(hashed.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let right = match hashed.is_empty() {
        true => claims["query_hash"].is_null(),
        false => claims["query_hash"] == hash && claims["query_hash_alg"] == "SHA512",
    };
    match right {
        true => Signature::Valid,
        false => wrong("the hash of the parameters"),
    }
}
