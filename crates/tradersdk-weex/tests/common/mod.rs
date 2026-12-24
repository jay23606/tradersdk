//! A WEEX for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};
use tradersdk_weex::WeexTrader;

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn answer(name: &str) -> Answer {
    Answer::json(recorded(name))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"code": code, "msg": message})).with_status(400)
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    let reads: &[(&str, &str)] = match market {
        MarketType::Spot => &[
            ("/api/v3/apiTradingSymbols", "listed_spot"),
            ("/api/v3/exchangeInfo", "instruments_spot"),
            ("/api/v3/market/ticker/24hr", "ticker_spot"),
            ("/api/v3/time", "time"),
        ],
        MarketType::Swap => &[
            ("/capi/v3/market/apiTradingSymbols", "listed_swap"),
            ("/capi/v3/market/exchangeInfo", "instruments_swap"),
            ("/capi/v3/market/ticker/24hr", "ticker_swap"),
            ("/capi/v3/market/ticker/bookTicker", "best_swap"),
            ("/capi/v3/market/time", "time"),
        ],
    };
    for (path, file) in reads {
        server.on("GET", path, answer(file));
    }
    if market == MarketType::Swap {
        // A cancel by client id may look among the trigger orders.
        let none = Answer::json(json!([]));
        server.on("GET", "/capi/v3/openAlgoOrders", none);
    }
}

pub async fn weex(market: MarketType) -> (MockHttp, WeexTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    (server, WeexTrader::with_config(config).unwrap())
}

/// A futures order as the order lists give it.
pub fn contract_order(id: &str, status: &str) -> Value {
    json!({
        "orderId": id, "clientOrderId": format!("mine-{id}"), "symbol": "BTCUSDT",
        "side": "BUY", "positionSide": "LONG", "type": "LIMIT", "status": status,
        "price": "47000.1", "origQty": "0.05", "executedQty": "0", "avgPrice": "0",
        "cumQuote": "0", "timeInForce": "GTC", "reduceOnly": false,
        "time": 1798085000000_i64, "updateTime": 1798085001000_i64,
    })
}

/// A spot order as the order lists give it.
pub fn spot_order(id: &str, status: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "orderId": id, "clientOrderId": format!("mine-{id}"),
        "price": "47000.10", "origQty": "0.05", "executedQty": "0",
        "cummulativeQuoteQty": "0", "status": status, "timeInForce": "GTC",
        "type": "LIMIT", "side": "BUY", "stopPrice": "0",
        "time": 1798085000000_i64, "updateTime": 1798085001000_i64,
    })
}

/// Check the signature: HMAC of time, method, path, query and body.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("ACCESS-SIGN") else {
        return Signature::Missing;
    };
    let header = |name| request.header(name).unwrap_or_default();
    if header("ACCESS-KEY") != credentials.api_key.expose() {
        return Signature::Wrong("another key".into());
    }
    let passphrase = credentials.passphrase.as_ref().map_or("", |p| p.expose());
    if header("ACCESS-PASSPHRASE") != passphrase {
        return Signature::Wrong("another passphrase".into());
    }
    let mark = if request.query.is_empty() { "" } else { "?" };
    let text = format!(
        "{}{}{}{mark}{}{}",
        header("ACCESS-TIMESTAMP"),
        request.method,
        request.path,
        request.query,
        request.body
    );
    match sent == hmac_sign_base64(credentials.api_secret.expose(), &text) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
