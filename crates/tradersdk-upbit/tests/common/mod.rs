//! An Upbit for the tests: its public answers were recorded on 2026-12-25, the
//! private ones follow the documentation of its API.
#![allow(dead_code)]

use std::fmt;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use rust_decimal::Decimal;
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::{json, Value};
use sha2::{Digest, Sha512};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};
use tradersdk_upbit::UpbitTrader;

pub const SPOT: &str = "BTC/KRW";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp) {
    for (path, file) in [
        ("/v1/market/all", "markets"),
        ("/v1/ticker", "ticker"),
        ("/v1/orderbook", "orderbook"),
    ] {
        server.on("GET", path, Answer::json(recorded(file)));
    }
}

pub async fn trader() -> (MockHttp, UpbitTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(credentials())
        .http_host(server.url());
    (server, UpbitTrader::with_config(config).unwrap())
}

/// A limit order as `/v1/order` describes it.
pub fn order(uuid: &str, state: &str) -> Value {
    json!({
        "market": "KRW-BTC", "uuid": uuid, "side": "bid", "ord_type": "limit",
        "price": "66000000", "state": state,
        "created_at": "2026-12-25T11:00:00+09:00",
        "volume": "0.001", "remaining_volume": "0.001", "executed_volume": "0",
        "reserved_fee": "33", "remaining_fee": "33", "paid_fee": "0",
        "locked": "66033", "prevented_volume": "0", "prevented_locked": "0",
        "trades_count": 0,
    })
}

pub fn refused(status: u16, name: &str) -> Answer {
    let body = json!({"error": {"name": name, "message": format!("refused: {name}")}});
    Answer::text(status, body.to_string())
}

/// The body of a request with its keys in the order they were sent.
fn ordered(body: &str) -> Vec<(String, String)> {
    struct Pairs;
    impl<'de> Visitor<'de> for Pairs {
        type Value = Vec<(String, String)>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("an object of texts")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut pairs = Vec::new();
            while let Some(pair) = map.next_entry()? {
                pairs.push(pair);
            }
            Ok(pairs)
        }
    }
    serde_json::Deserializer::from_str(body)
        .deserialize_map(Pairs)
        .unwrap_or_default()
}

/// The token of a request as the "Authentication" page describes it.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(header) = request.header("authorization") else {
        return Signature::Missing;
    };
    match verify(request, header, credentials) {
        Ok(()) => Signature::Valid,
        Err(why) => Signature::Wrong(why),
    }
}

fn verify(request: &Request, header: &str, credentials: &Credentials) -> Result<(), String> {
    let token = header.strip_prefix("Bearer ").ok_or("not a bearer token")?;
    let (signed, sent) = token.rsplit_once('.').ok_or("no signature")?;
    let (head, claims) = signed.split_once('.').ok_or("no claims")?;
    let decode = |part: &str| -> Result<Value, String> {
        let bytes = URL_SAFE_NO_PAD.decode(part).map_err(|e| e.to_string())?;
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    };
    if decode(head)?["alg"] != "HS512" {
        return Err("not HS512".into());
    }
    let mut mac = Hmac::<Sha512>::new_from_slice(credentials.api_secret.expose().as_bytes())
        .map_err(|e| e.to_string())?;
    mac.update(signed.as_bytes());
    let sent = URL_SAFE_NO_PAD.decode(sent).map_err(|e| e.to_string())?;
    mac.verify_slice(&sent).map_err(|_| "wrong signature")?;
    let claims = decode(claims)?;
    if claims["access_key"] != credentials.api_key.expose() {
        return Err("wrong access key".into());
    }
    if claims["nonce"].as_str().is_none_or(str::is_empty) {
        return Err("no nonce".into());
    }
    let pairs = match request.method.as_str() {
        "POST" => ordered(&request.body),
        _ => request.params(),
    };
    if pairs.is_empty() {
        return match claims.get("query_hash") {
            None => Ok(()),
            Some(_) => Err("a query hash without a query".into()),
        };
    }
    let text: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let hash = hex::encode(Sha512::digest(text.join("&").as_bytes()));
    if claims["query_hash"] != hash.as_str() || claims["query_hash_alg"] != "SHA512" {
        return Err(format!("the hash is not of {}", text.join("&")));
    }
    Ok(())
}
