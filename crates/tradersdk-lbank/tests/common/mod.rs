//! An LBank for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of the V3 API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_lbank::LbankTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

pub const SYMBOLS: &str = "/api/v3/market/symbols";
pub const TICKERS: &str = "/api/v3/market/tickers";
pub const POSITIONS: &str = "/api/v3/position/list";
pub const CREATE: &str = "/api/v3/order/create";
pub const CANCEL: &str = "/api/v3/order/cancel";
pub const AMEND: &str = "/api/v3/order/amend";
pub const DETAIL: &str = "/api/v3/order/user/his/detail";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn ok(data: Value) -> Answer {
    Answer::json(json!({"code": 200, "message": "Success", "data": data, "extras": null}))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"code": code, "message": message, "data": null, "extras": null}))
}

pub fn positions(rows: Value) -> Answer {
    ok(json!({ "perpetualPositions": rows }))
}

/// A row of the position list. A size of zero is the empty position that is
/// listed for a symbol.
pub fn position(mode: u8, side: &str, size: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "side": side, "qty": size, "positionMode": mode,
        "accountMode": "CROSS", "leverage": "10", "entryPrice": "47000",
        "markPrice": "47112.9", "liquidationPrice": "", "positionIm": "235",
        "positionUpl": "5.6", "takeProfit": "", "stopLoss": "",
        "updatedTime": 1_798_141_000_000_i64,
    })
}

/// A row of the order lists and of the account stream.
pub fn order(id: &str, symbol: &str, status: &str) -> Value {
    json!({
        "orderId": id, "orderLinkId": format!("mine-{id}"), "symbol": symbol,
        "side": "BUY", "orderType": "LIMIT", "orderStatus": status,
        "price": "47000.1", "orderQty": "0.05", "cumExecQty": "0", "avgPrice": "0",
        "timeInForce": "GTC", "reduceOnly": 0,
        "createdTime": "1798141000000", "updatedTime": "1798141001000",
    })
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    let name = match market {
        MarketType::Spot => "spot",
        MarketType::Swap => "linear",
    };
    for (path, file) in [
        (SYMBOLS, format!("symbols_{name}")),
        (TICKERS, format!("ticker_{name}")),
        ("/api/v3/market/time", "time".to_owned()),
    ] {
        server.on("POST", path, Answer::json(recorded(&file)));
    }
    server.on("GET", POSITIONS, positions(json!([position(0, "", "0")])));
}

pub fn config(server: &MockHttp, market: MarketType) -> ExchangeConfig {
    ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
}

pub async fn lbank(market: MarketType) -> (MockHttp, LbankTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let trader = LbankTrader::with_config(config(&server, market)).unwrap();
    (server, trader)
}

/// Check the signature: the six lines the documentation names.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("ex-signature") else {
        return Signature::Missing;
    };
    let header = |name| request.header(name).unwrap_or_default();
    if header("ex-api-key") != credentials.api_key.expose() {
        return Signature::Wrong("another key".into());
    }
    let (time, nonce) = (header("ex-timestamp"), header("ex-nonce"));
    if time.len() != 19 || nonce.len() != 32 {
        return Signature::Wrong("the time or the nonce has another form".into());
    }
    let hash = match request.method.as_str() {
        "GET" => String::new(),
        _ => hex::encode(Sha256::digest(request.body.as_bytes())),
    };
    let payload = format!(
        "{}\n{}\n{}\n{hash}\n{time}\n{nonce}",
        request.method, request.path, request.query
    );
    match sent == hmac_sign(credentials.api_secret.expose(), &payload) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
