//! A Bitget for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_bitget::BitgetTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

pub const ORDER_DETAIL: &str = "/api/v2/mix/order/detail";
pub const PLACE: &str = "/api/v2/mix/order/place-order";
pub const PLACE_PLAN: &str = "/api/v2/mix/order/place-plan-order";
pub const PLACE_SPOT: &str = "/api/v2/spot/trade/place-order";
pub const SETTINGS: &str = "/api/v2/mix/account/account";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn ok(data: Value) -> Answer {
    Answer::json(json!({
        "code": "00000", "msg": "success", "requestTime": 1_798_106_420_987_i64, "data": data,
    }))
}

/// A refusal comes with a status of its own, usually 400.
pub fn refused(code: &str, message: &str) -> Answer {
    Answer::json(json!({
        "code": code, "msg": message, "requestTime": 1_798_106_420_987_i64, "data": null,
    }))
    .with_status(400)
}

/// The margin mode and the position mode of the account.
pub fn settings(margin: &str, position: &str) -> Answer {
    ok(json!({
        "marginCoin": "USDT", "marginMode": margin, "posMode": position,
        "available": "13168.86", "accountEquity": "13178.86",
    }))
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    server.on("GET", "/api/v2/public/time", Answer::json(recorded("time")));
    match market {
        MarketType::Spot => {
            for (path, file) in [
                ("public/symbols", "symbols_spot"),
                ("market/tickers", "ticker_spot"),
            ] {
                let path = format!("/api/v2/spot/{path}");
                server.on("GET", &path, Answer::json(recorded(file)));
            }
            let path = "/api/v2/spot/trade/current-plan-order";
            server.on("GET", path, ok(json!({"orderList": [], "idLessThan": ""})));
        }
        MarketType::Swap => {
            server.on_fn("GET", "/api/v2/mix/market/contracts", |request| {
                let usdc = request.query.contains("USDC-FUTURES");
                let file = if usdc {
                    "contracts_usdc"
                } else {
                    "contracts_usdt"
                };
                Answer::json(recorded(file))
            });
            let ticker = Answer::json(recorded("ticker_swap"));
            server.on("GET", "/api/v2/mix/market/ticker", ticker);
            server.on("GET", SETTINGS, settings("crossed", "one_way_mode"));
            let none = ok(json!({"entrustedList": null, "endId": null}));
            server.on("GET", "/api/v2/mix/order/orders-plan-pending", none);
        }
    }
}

pub async fn bitget(market: MarketType) -> (MockHttp, BitgetTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(server.ws_url());
    (server, BitgetTrader::with_config(config).unwrap())
}

/// An order as the detail and the lists of contracts write it.
pub fn order(id: &str, status: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "size": "0.05", "orderId": id, "clientOid": format!("mine-{id}"),
        "baseVolume": "0", "fee": "0", "price": "47000.1", "priceAvg": "", "state": status,
        "side": "buy", "force": "gtc", "totalProfits": "0", "posSide": "long",
        "marginCoin": "USDT", "quoteVolume": "0", "leverage": "20", "marginMode": "crossed",
        "reduceOnly": "NO", "enterPointSource": "API", "tradeSide": "open",
        "posMode": "one_way_mode", "orderType": "limit", "orderSource": "normal",
        "cTime": "1798106000000", "uTime": "1798106001000",
    })
}

/// An order as the detail and the lists of spot write it.
pub fn spot_order(id: &str, status: &str) -> Value {
    json!({
        "userId": "1", "symbol": "BTCUSDT", "orderId": id, "clientOid": format!("mine-{id}"),
        "price": "47000.1", "size": "0.05", "orderType": "limit", "side": "buy",
        "status": status, "priceAvg": "0", "baseVolume": "0", "quoteVolume": "0",
        "enterPointSource": "API", "feeDetail": "", "orderSource": "normal",
        "cTime": "1798106000000", "uTime": "1798106001000",
    })
}

/// Check the signature: the time, the method, the path with its query and the
/// body, with the key and the passphrase next to it.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("ACCESS-SIGN") else {
        return Signature::Missing;
    };
    let header = |name| request.header(name).unwrap_or_default();
    let passphrase = credentials.passphrase.as_ref().unwrap().expose();
    if header("ACCESS-KEY") != credentials.api_key.expose()
        || header("ACCESS-PASSPHRASE") != passphrase
    {
        return Signature::Wrong("another key or passphrase".into());
    }
    let joint = if request.query.is_empty() { "" } else { "?" };
    let payload = format!(
        "{}{}{}{joint}{}{}",
        header("ACCESS-TIMESTAMP"),
        request.method,
        request.path,
        request.query,
        request.body,
    );
    match sent == hmac_sign_base64(credentials.api_secret.expose(), &payload) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
