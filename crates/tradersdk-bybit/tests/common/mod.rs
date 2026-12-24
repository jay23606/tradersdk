//! A Bybit for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_bybit::BybitTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

/// A number of a request, as text or as a number.
pub fn number(request: &Request, name: &str) -> i64 {
    let text = request
        .field(name)
        .unwrap_or_else(|| panic!("no {name} in {request:?}"));
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn ok(result: Value) -> Answer {
    Answer::json(json!({
        "retCode": 0, "retMsg": "OK", "result": result, "retExtInfo": {},
        "time": 1_798_085_400_987_i64,
    }))
}

pub fn list(rows: Value) -> Answer {
    ok(json!({"list": rows, "nextPageCursor": ""}))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({
        "retCode": code, "retMsg": message, "result": {}, "retExtInfo": {},
        "time": 1_798_085_400_987_i64,
    }))
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    let name = match market {
        MarketType::Spot => "spot",
        MarketType::Swap => "linear",
    };
    for (path, file) in [
        ("instruments-info", format!("instruments_{name}")),
        ("tickers", format!("ticker_{name}")),
        ("time", "time".to_owned()),
    ] {
        let path = format!("/v5/market/{path}");
        server.on("GET", &path, Answer::json(recorded(&file)));
    }
    let rows = json!([position(0, "", "0")]);
    server.on("GET", "/v5/position/list", list(rows));
}

pub async fn bybit(market: MarketType) -> (MockHttp, BybitTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    (server, BybitTrader::with_config(config).unwrap())
}

/// A row of the position list. An instrument without a position has rows too,
/// with an empty side.
pub fn position(index: u8, side: &str, size: &str) -> Value {
    json!({
        "positionIdx": index, "symbol": "BTCUSDT", "side": side, "size": size,
        "avgPrice": "47000", "leverage": "10", "markPrice": "47112.9", "liqPrice": "",
        "positionIM": "141", "unrealisedPnl": "-3.387", "updatedTime": "1798085000000",
        "tradeMode": 0, "positionStatus": "Normal",
    })
}

/// A row of the order lists and of the account stream.
pub fn order(id: &str, status: &str) -> Value {
    json!({
        "orderId": id, "orderLinkId": format!("mine-{id}"), "symbol": "BTCUSDT",
        "price": "47000.1", "qty": "0.05", "side": "Buy", "positionIdx": 0,
        "orderStatus": status, "avgPrice": "", "cumExecQty": "0", "cumExecFee": "0",
        "cumFeeDetail": {}, "timeInForce": "GTC", "orderType": "Limit",
        "stopOrderType": "", "marketUnit": "", "triggerPrice": "0.0",
        "triggerDirection": 0, "reduceOnly": false,
        "createdTime": "1798085000000", "updatedTime": "1798085001000",
    })
}

/// A row of the fill list and of the account stream.
pub fn fill(id: &str, kind: &str, time_ms: i64) -> Value {
    json!({
        "symbol": "BTCUSDT", "orderId": "o-1", "orderLinkId": "", "side": "Sell",
        "execFee": "0.0259", "execId": id, "execPrice": "47110.5", "execQty": "0.001",
        "execType": kind, "execTime": time_ms.to_string(), "feeCurrency": "",
        "isMaker": false,
    })
}

/// Check the signature: the time, the key and the window, then the query of a
/// read or the body of a write.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("X-BAPI-SIGN") else {
        return Signature::Missing;
    };
    let header = |name| request.header(name).unwrap_or_default();
    let key = credentials.api_key.expose();
    if header("X-BAPI-API-KEY") != key {
        return Signature::Wrong("another key".into());
    }
    let payload = match request.method.as_str() {
        "GET" => &request.query,
        _ => &request.body,
    };
    let (time, window) = (header("X-BAPI-TIMESTAMP"), header("X-BAPI-RECV-WINDOW"));
    let expected = hmac_sign(
        credentials.api_secret.expose(),
        &format!("{time}{key}{window}{payload}"),
    );
    match sent == expected {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
