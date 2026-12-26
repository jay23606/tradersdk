//! A Ourbit for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its APIs.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_ourbit::OurbitTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

pub const CREATE: &str = "/api/v1/private/order/submit";
pub const CANCEL: &str = "/api/v1/private/order/cancel";
pub const CANCEL_EXTERNAL: &str = "/api/v1/private/order/cancel_with_external";
pub const SPOT_ORDER: &str = "/api/v3/order";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// An answer of the futures API.
pub fn ok(data: Value) -> Answer {
    Answer::json(json!({"success": true, "code": 0, "data": data}))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"success": false, "code": code, "message": message}))
}

/// A refusal of the spot API.
pub fn spot_refused(code: i64, message: &str) -> Answer {
    let body = json!({"code": code, "msg": message});
    Answer::text(400, body.to_string())
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    match market {
        MarketType::Spot => {
            for (path, file) in [
                ("/api/v3/exchangeInfo", "instruments_spot"),
                ("/api/v3/ticker/24hr", "ticker_spot"),
                ("/api/v3/time", "time_spot"),
            ] {
                server.on("GET", path, Answer::json(recorded(file)));
            }
        }
        MarketType::Swap => {
            for (path, file) in [
                ("/api/v1/contract/detail", "instruments_swap"),
                ("/api/v1/contract/ticker", "ticker_swap"),
                ("/api/v1/contract/ping", "time_swap"),
            ] {
                server.on("GET", path, Answer::json(recorded(file)));
            }
            server.on(
                "GET",
                "/api/v1/private/position/position_mode",
                ok(json!(2)),
            );
            server.on("GET", "/api/v1/private/position/leverage", ok(json!([])));
            server.on(
                "GET",
                "/api/v1/private/position/open_positions",
                ok(json!([])),
            );
        }
    }
}

pub async fn ourbit(market: MarketType) -> (MockHttp, OurbitTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(server.ws_url());
    (server, OurbitTrader::with_config(config).unwrap())
}

/// A futures order, as the order queries answer it.
pub fn order(id: &str, state: i64) -> Value {
    json!({
        "orderId": id, "symbol": "BTC_USDT", "positionId": 0, "price": 47000.1,
        "vol": 500, "leverage": 10, "side": 1, "category": 1, "orderType": 1,
        "dealAvgPrice": 0, "dealVol": 0, "takerFee": 0, "makerFee": 0,
        "feeCurrency": "USDT", "openType": 2, "state": state,
        "externalOid": "7310043", "createTime": 1_798_085_000_000_i64,
        "updateTime": 1_798_085_001_000_i64,
    })
}

/// A spot order, as the order queries answer it.
pub fn spot_order(id: &str, status: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "orderId": id, "orderListId": -1,
        "clientOrderId": "7310043", "price": "47000.1", "origQty": "0.05",
        "executedQty": "0", "cummulativeQuoteQty": "0", "status": status,
        "timeInForce": "GTC", "type": "LIMIT", "side": "BUY", "stopPrice": "0",
        "time": 1_798_085_000_000_i64, "updateTime": 1_798_085_001_000_i64,
    })
}

/// A position of the futures account: `position_type` 1 long, 2 short.
pub fn position(id: i64, position_type: i64, open_type: i64, contracts: i64) -> Value {
    json!({
        "positionId": id, "symbol": "BTC_USDT", "holdVol": contracts,
        "positionType": position_type, "openType": open_type, "state": 1,
        "holdAvgPrice": 47000, "liquidatePrice": 42000, "leverage": 10, "im": 141,
        "updateTime": 1_798_085_000_000_i64,
    })
}

/// The signature as the documentation describes it. Futures: the key, the time
/// and the query of a read or the body of a write, in headers. Spot: the query
/// without its last parameter, which is the signature.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let key = credentials.api_key.expose();
    let secret = credentials.api_secret.expose();
    let (sent, sender, payload) = if request.path.starts_with("/api/v3/") {
        let Some((payload, sent)) = request.query.split_once("&signature=") else {
            return Signature::Missing;
        };
        (sent, request.header("X-OURBIT-APIKEY"), payload.to_owned())
    } else {
        let Some(sent) = request.header("Signature") else {
            return Signature::Missing;
        };
        let time = request.header("Request-Time").unwrap_or_default();
        let parameters = match request.method.as_str() {
            "GET" => &request.query,
            _ => &request.body,
        };
        (
            sent,
            request.header("ApiKey"),
            format!("{key}{time}{parameters}"),
        )
    };
    if sender != Some(key) {
        return Signature::Wrong("another key".into());
    }
    match sent == hmac_sign(secret, &payload) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
