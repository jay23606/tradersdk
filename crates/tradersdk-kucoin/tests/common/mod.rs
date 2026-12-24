//! What the test files share: mounted instruments, rows as the documentation
//! shows them and a second reading of the signature.
#![allow(dead_code)]

use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_kucoin::KucoinTrader;
use tradersdk_testkit::{Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

const CONTRACTS: &str = include_str!("../fixtures/contracts.json");
const SYMBOLS: &str = include_str!("../fixtures/symbols.json");

pub fn credentials() -> Credentials {
    tradersdk_testkit::credentials().with_passphrase("test-passphrase-91ab")
}

pub fn ok(data: Value) -> Answer {
    Answer::json(json!({ "code": "200000", "data": data }))
}

pub fn refused(code: &str, message: &str) -> Answer {
    Answer::json(json!({ "code": code, "msg": message }))
}

fn contract(symbol: &str) -> Value {
    let list: Value = serde_json::from_str(CONTRACTS).unwrap();
    let rows = list["data"].as_array().unwrap();
    rows.iter()
        .find(|row| row["symbol"] == symbol)
        .unwrap_or_else(|| panic!("no contract {symbol} in the fixture"))
        .clone()
}

/// Instruments, prices and the two account settings of a market.
pub fn mount(server: &MockHttp, market: MarketType) {
    let fixture = |text| Answer::json(serde_json::from_str::<Value>(text).unwrap());
    if market == MarketType::Spot {
        server.on("GET", "/api/v2/symbols", fixture(SYMBOLS));
        server.on(
            "GET",
            "/api/v1/market/orderbook/level1",
            ok(json!({ "time": 1798106618957_i64, "price": "48327.9",
                "bestBid": "48327.8", "bestAsk": "48328" })),
        );
        server.on(
            "GET",
            "/api/v1/market/stats",
            ok(json!({ "high": "49000", "low": "47000", "vol": "1200.5",
                "volValue": "58000000", "changePrice": "327.9" })),
        );
        return;
    }
    server.on("GET", "/api/v1/contracts/active", fixture(CONTRACTS));
    server.on(
        "GET",
        "/api/v1/ticker",
        ok(
            json!({ "symbol": "XBTUSDTM", "price": "48327.9", "bestBidPrice": "48332.4",
            "bestAskPrice": "48332.5", "ts": 1798106618957000000_i64 }),
        ),
    );
    server.on(
        "GET",
        "/api/v1/contracts/XBTUSDTM",
        ok(contract("XBTUSDTM")),
    );
    margin_mode(server, "CROSS");
    position_mode(server, 0);
}

pub fn margin_mode(server: &MockHttp, mode: &str) {
    server.on(
        "GET",
        "/api/v2/position/getMarginMode",
        ok(json!({ "symbol": "XBTUSDTM", "marginMode": mode })),
    );
}

pub fn position_mode(server: &MockHttp, mode: u8) {
    server.on(
        "GET",
        "/api/v2/position/getPositionMode",
        ok(json!({ "positionMode": mode })),
    );
}

/// The answer to a new order.
pub fn created() -> Answer {
    ok(json!({ "orderId": "7310042" }))
}

/// A server with the market mounted and an adapter that talks to it.
pub async fn stand(market: MarketType) -> (MockHttp, Arc<KucoinTrader>) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let trader = trader(&server, market);
    (server, trader)
}

pub fn trader(server: &MockHttp, market: MarketType) -> Arc<KucoinTrader> {
    let config = ExchangeConfig::new(market)
        .http_host(server.url())
        .ws_host(server.ws_url())
        .credentials(credentials());
    Arc::new(KucoinTrader::with_config(config).unwrap())
}

pub fn order_path(market: MarketType) -> &'static str {
    match market {
        MarketType::Spot => "/api/v1/hf/orders",
        MarketType::Swap => "/api/v1/orders",
    }
}

/// A futures order as the order calls of the documentation show it.
pub fn futures_order(status: &str, size: u32, filled: u32, value: &str, cancelled: bool) -> Value {
    json!({ "id": "7310042", "symbol": "XBTUSDTM", "type": "limit", "side": "buy",
        "price": "48000", "size": size, "filledSize": filled, "filledValue": value,
        "value": "480", "status": status, "isActive": status == "open",
        "cancelExist": cancelled, "timeInForce": "GTC", "postOnly": false,
        "reduceOnly": false, "clientOid": "mine-1", "stop": "",
        "createdAt": 1798106618957_i64, "updatedAt": 1798106619000_i64 })
}

/// A spot order of the high frequency account.
pub fn spot_order(active: bool, cancelled: bool, deal: &str, funds: &str) -> Value {
    json!({ "id": "7310042", "symbol": "BTC-USDT", "type": "limit", "side": "buy",
        "price": "48000", "size": "0.01", "funds": "0", "dealSize": deal,
        "dealFunds": funds, "fee": "0.1", "feeCurrency": "USDT", "active": active,
        "cancelExist": cancelled, "timeInForce": "GTC", "clientOid": "mine-1",
        "createdAt": 1798106618957_i64, "lastUpdatedAt": 1798106619000_i64 })
}

/// The signature as the documentation builds it.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("KC-API-SIGN") else {
        return Signature::Missing;
    };
    let secret = credentials.api_secret.expose();
    let header = |name: &str| request.header(name).unwrap_or_default().to_owned();
    if header("KC-API-KEY") != credentials.api_key.expose() {
        return Signature::Wrong("another key".into());
    }
    if header("KC-API-KEY-VERSION") != "3" {
        return Signature::Wrong("no key version".into());
    }
    let passphrase = credentials.passphrase.as_ref().map(|text| text.expose());
    let expected = hmac_sign_base64(secret, passphrase.unwrap_or_default());
    if header("KC-API-PASSPHRASE") != expected {
        return Signature::Wrong("the passphrase is not signed".into());
    }
    let mut path = request.path.clone();
    if !request.query.is_empty() {
        path = format!("{path}?{}", request.query);
    }
    let text = format!(
        "{}{}{path}{}",
        header("KC-API-TIMESTAMP"),
        request.method,
        request.body
    );
    match sent == hmac_sign_base64(secret, &text) {
        true => Signature::Valid,
        false => Signature::Wrong(format!("not the signature of {text:?}")),
    }
}
