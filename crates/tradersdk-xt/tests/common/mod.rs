//! An XT for the tests: public answers were recorded from XT on 2026-12-24,
//! the others follow its documentation.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};
use tradersdk_xt::XtTrader;

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

pub const SPOT_ORDER: &str = "/v4/order";
pub const CREATE: &str = "/future/trade/v1/order/create";
pub const CANCEL: &str = "/future/trade/v1/order/cancel";
pub const UPDATE: &str = "/future/trade/v1/order/update";
pub const DETAIL: &str = "/future/trade/v1/order/detail";
pub const LIST: &str = "/future/trade/v1/order/list";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// An answer of the spot API.
pub fn spot_ok(result: Value) -> Answer {
    Answer::json(json!({"rc": 0, "mc": "SUCCESS", "ma": [], "result": result}))
}

pub fn spot_refused(code: &str) -> Answer {
    Answer::json(json!({"rc": 1, "mc": code, "ma": [], "result": null}))
}

/// An answer of the contracts API.
pub fn ok(result: Value) -> Answer {
    Answer::json(json!({"returnCode": 0, "msgInfo": "success", "error": null, "result": result}))
}

pub fn refused(code: &str, message: &str) -> Answer {
    Answer::json(json!({
        "returnCode": 1, "msgInfo": "failure",
        "error": {"code": code, "msg": message}, "result": null,
    }))
}

/// The public answers an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    let now = 1_798_085_400_987_i64;
    match market {
        MarketType::Spot => {
            for (path, file) in [
                ("/v4/public/symbol", "spot_symbols"),
                ("/v4/public/ticker", "spot_ticker"),
                ("/v4/public/ticker/book", "spot_book_ticker"),
            ] {
                server.on("GET", path, Answer::json(recorded(file)));
            }
            server.on(
                "GET",
                "/v4/public/time",
                spot_ok(json!({"serverTime": now})),
            );
        }
        MarketType::Swap => {
            for (path, file) in [
                ("/future/market/v1/public/symbol/list", "futures_symbols"),
                ("/future/market/v1/public/q/agg-ticker", "futures_ticker"),
            ] {
                server.on("GET", path, Answer::json(recorded(file)));
            }
            server.on("GET", "/future/market/v1/public/time", ok(json!(now)));
            server.on("GET", "/future/user/v1/position", ok(json!([])));
        }
    }
}

pub async fn xt(market: MarketType) -> (MockHttp, XtTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(server.ws_url());
    (server, XtTrader::with_config(config).unwrap())
}

/// A contract order, as the order queries answer it.
pub fn order(id: &str, state: &str) -> Value {
    json!({
        "symbol": "btc_usdt", "orderId": id, "clientOrderId": "7310043",
        "orderSide": "BUY", "positionSide": "LONG", "orderType": "LIMIT",
        "timeInForce": "GTC", "price": "47000.1", "origQty": "40",
        "executedQty": "0", "avgPrice": "0", "triggerProfitPrice": null,
        "triggerStopPrice": null, "state": state,
        "createdTime": 1_798_085_000_000_i64, "updatedTime": 1_798_085_001_000_i64,
    })
}

pub fn page(items: Vec<Value>) -> Value {
    json!({"page": 1, "ps": 100, "total": items.len(), "items": items})
}

/// A spot order, as the order queries answer it.
pub fn spot_order(id: &str, state: &str) -> Value {
    json!({
        "symbol": "btc_usdt", "orderId": id, "clientOrderId": "7310043",
        "side": "BUY", "type": "LIMIT", "timeInForce": "GTC", "price": "47000.1",
        "origQty": "0.05", "origQuoteQty": "2350.005", "executedQty": "0",
        "tradeBase": "0", "tradeQuote": "0", "avgPrice": null, "fee": null,
        "feeCurrency": null, "state": state,
        "time": 1_798_085_000_000_i64, "updatedTime": 1_798_085_001_000_i64,
    })
}

/// A position of the contracts account.
pub fn position(side: &str, contracts: i64) -> Value {
    json!({
        "symbol": "btc_usdt", "positionSide": side, "positionType": "ISOLATED",
        "positionSize": contracts, "entryPrice": "47000", "calMarkPrice": "47100",
        "breakPrice": "42000", "leverage": 10, "isolatedMargin": "141",
        "floatingPL": "1.5", "closeOrderSize": "0", "availableCloseSize": contracts,
    })
}

/// The signature as the documentation describes it: HMAC-SHA256 over the
/// signed headers and the request, in the header `validate-signature`.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let key = credentials.api_key.expose();
    let secret = credentials.api_secret.expose();
    let Some(sent) = request.header("validate-signature") else {
        return Signature::Missing;
    };
    let time = request.header("validate-timestamp").unwrap_or_default();
    if request.header("validate-appkey") != Some(key) {
        return Signature::Wrong("another key".into());
    }
    let mut payload = if request.path.starts_with("/future/") {
        format!(
            "validate-appkey={key}&validate-timestamp={time}#{}",
            request.path
        )
    } else {
        let window = request.header("validate-recvwindow").unwrap_or_default();
        format!(
            "validate-algorithms=HmacSHA256&validate-appkey={key}\
             &validate-recvwindow={window}&validate-timestamp={time}#{}#{}",
            request.method, request.path
        )
    };
    // Contracts cover the body or else the query, spot covers both.
    let parts = match request.path.starts_with("/future/") && !request.body.is_empty() {
        true => ["", request.body.as_str()],
        false => [request.query.as_str(), request.body.as_str()],
    };
    for part in parts.iter().filter(|part| !part.is_empty()) {
        payload.push('#');
        payload.push_str(part);
    }
    match sent == hmac_sign(secret, &payload) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
