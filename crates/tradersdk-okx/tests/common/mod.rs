//! An OKX for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_okx::OkxTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const INVERSE: &str = "BTC/USD:BTC";
pub const SPOT: &str = "BTC/USDT";

pub const ORDER: &str = "/api/v5/trade/order";
pub const ALGO_ORDER: &str = "/api/v5/trade/order-algo";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// An accepted request with these rows.
pub fn ok(rows: Value) -> Answer {
    Answer::json(json!({"code": "0", "msg": "", "data": rows}))
}

/// A request refused as a whole.
pub fn refused(code: &str, message: &str) -> Answer {
    Answer::json(json!({"code": code, "msg": message, "data": []}))
}

/// A refused order, cancel or change: the reason is in its row.
pub fn refused_row(code: &str, message: &str) -> Answer {
    Answer::json(
        json!({"code": "1", "msg": "All operations failed", "data": [
            {"ordId": "", "clOrdId": "", "sCode": code, "sMsg": message},
        ]}),
    )
}

/// The answer to an accepted order, cancel or change.
pub fn done(id: &str) -> Answer {
    ok(json!([{
        "ordId": id, "algoId": id, "clOrdId": "", "sCode": "0", "sMsg": "",
        "ts": "1798106480335",
    }]))
}

pub fn account_config(position_mode: &str) -> Value {
    json!([{"acctLv": "2", "posMode": position_mode, "uid": "1"}])
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    let name = match market {
        MarketType::Spot => "spot",
        MarketType::Swap => "swap",
    };
    for (path, file) in [
        ("public/instruments", format!("instruments_{name}")),
        ("market/ticker", format!("ticker_{name}")),
        ("public/time", "time".to_owned()),
    ] {
        let path = format!("/api/v5/{path}");
        server.on("GET", &path, Answer::json(recorded(&file)));
    }
    if market == MarketType::Swap {
        let mark = json!([{
            "instType": "SWAP", "instId": "BTC-USDT-SWAP", "markPx": "48250.1",
            "ts": "1798106480000",
        }]);
        server.on("GET", "/api/v5/public/mark-price", ok(mark));
        let index = json!([{
            "instId": "BTC-USDT", "idxPx": "48271.6", "high24h": "48400", "low24h": "46100",
            "open24h": "47000", "sodUtc0": "47500", "sodUtc8": "47600", "ts": "1798106480000",
        }]);
        server.on("GET", "/api/v5/market/index-tickers", ok(index));
    }
    server.on(
        "GET",
        "/api/v5/account/config",
        ok(account_config("net_mode")),
    );
    server.on("GET", "/api/v5/account/positions", ok(json!([])));
    // An own id that no ordinary order has is looked for among the algo orders.
    let gone = refused_row(
        "51400",
        "Order cancellation failed as the order does not exist.",
    );
    server.on("POST", "/api/v5/trade/cancel-algos", gone);
    server.on("GET", ALGO_ORDER, refused("51603", "Order does not exist"));
}

pub async fn okx(market: MarketType) -> (MockHttp, OkxTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    (server, OkxTrader::with_config(config).unwrap())
}

/// A row of the positions. In net mode a short has a negative size.
pub fn position(side: &str, margin: &str, size: &str) -> Value {
    json!({
        "instType": "SWAP", "instId": "BTC-USDT-SWAP", "posSide": side, "mgnMode": margin,
        "pos": size, "avgPx": "47000", "markPx": "47112.9", "liqPx": "", "lever": "10",
        "margin": "", "imr": "141", "upl": "-3.387", "uTime": "1798085000000",
    })
}

/// A row of the order lists and of the account stream.
pub fn order(id: &str, state: &str) -> Value {
    json!({
        "instType": "SWAP", "instId": "BTC-USDT-SWAP", "ordId": id,
        "clOrdId": format!("mine{id}"), "px": "47000.1", "sz": "5", "side": "buy",
        "posSide": "net", "tdMode": "cross", "ordType": "limit", "state": state,
        "avgPx": "", "accFillSz": "0", "fillSz": "0", "fillPx": "", "tradeId": "",
        "fee": "0", "feeCcy": "USDT", "fillFee": "0", "fillFeeCcy": "", "fillTime": "",
        "execType": "", "reduceOnly": "false", "tgtCcy": "",
        "cTime": "1798085000000", "uTime": "1798085001000",
    })
}

/// A row of the fill lists.
pub fn fill(bill: &str, time_ms: i64) -> Value {
    json!({
        "instType": "SWAP", "instId": "BTC-USDT-SWAP", "billId": bill,
        "tradeId": format!("t{bill}"), "ordId": "o1", "clOrdId": "", "side": "sell",
        "posSide": "net", "fillPx": "47110.5", "fillSz": "2", "fee": "-0.0259",
        "feeCcy": "USDT", "execType": "T", "ts": time_ms.to_string(),
        "fillTime": time_ms.to_string(),
    })
}

/// Check the signature: the time, the method, the path with its query and the
/// body, in base64.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("OK-ACCESS-SIGN") else {
        return Signature::Missing;
    };
    let header = |name| request.header(name).unwrap_or_default();
    if header("OK-ACCESS-KEY") != credentials.api_key.expose() {
        return Signature::Wrong("another key".into());
    }
    let passphrase = credentials
        .passphrase
        .as_ref()
        .map(|secret| secret.expose());
    if header("OK-ACCESS-PASSPHRASE") != passphrase.unwrap_or_default() {
        return Signature::Wrong("another passphrase".into());
    }
    let time = header("OK-ACCESS-TIMESTAMP");
    if time.len() != 24 || !time.ends_with('Z') {
        return Signature::Wrong(format!("the time is {time:?}"));
    }
    let target = match request.query.as_str() {
        "" => request.path.clone(),
        query => format!("{}?{query}", request.path),
    };
    let expected = hmac_sign_base64(
        credentials.api_secret.expose(),
        &format!("{time}{}{target}{}", request.method, request.body),
    );
    match sent == expected {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
