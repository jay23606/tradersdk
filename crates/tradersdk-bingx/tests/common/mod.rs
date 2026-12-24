//! A BingX for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_bingx::BingxTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_testkit::{credentials, Answer, MockHttp};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";
pub const COIN: &str = "BTC/USD:BTC";

pub const SWAP_ORDER: &str = "/openApi/swap/v2/trade/order";
pub const SPOT_ORDER: &str = "/openApi/spot/v1/trade/order";
pub const COIN_ORDER: &str = "/openApi/cswap/v1/trade/order";
pub const SPOT_QUERY: &str = "/openApi/spot/v1/trade/query";
pub const MODE: &str = "/openApi/swap/v1/positionSide/dual";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn ok(data: Value) -> Answer {
    Answer::json(json!({"code": 0, "msg": "", "data": data, "timestamp": 1_798_140_000_000_i64}))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"code": code, "msg": message, "data": {}}))
}

pub fn mode(server: &MockHttp, hedge: bool) {
    let data = json!({"dualSidePosition": hedge.to_string()});
    server.on("GET", MODE, ok(data));
}

/// What an adapter reads before an order.
pub fn mount(server: &MockHttp) {
    for (path, file) in [
        ("/openApi/spot/v1/common/symbols", "symbols_spot"),
        ("/openApi/swap/v2/quote/contracts", "contracts_swap"),
        ("/openApi/cswap/v1/market/contracts", "contracts_coin"),
        ("/openApi/swap/v2/server/time", "time"),
        ("/openApi/swap/v2/quote/premiumIndex", "premium"),
        ("/openApi/cswap/v1/market/premiumIndex", "premium_coin"),
        ("/openApi/swap/v2/quote/ticker", "ticker_swap"),
        ("/openApi/spot/v1/ticker/24hr", "ticker_spot"),
        ("/openApi/cswap/v1/market/ticker", "ticker_coin"),
    ] {
        server.on("GET", path, Answer::json(recorded(file)));
    }
    mode(server, false);
}

pub fn config(server: &MockHttp, market: MarketType) -> ExchangeConfig {
    ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
}

pub async fn bingx(market: MarketType) -> (MockHttp, BingxTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    let trader = BingxTrader::with_config(config(&server, market)).unwrap();
    (server, trader)
}

/// A row of the contract order calls.
pub fn order(id: &str, status: &str) -> Value {
    json!({
        "symbol": "BTC-USDT", "orderId": id.parse::<i64>().unwrap_or(1),
        "clientOrderId": format!("mine-{id}"), "side": "BUY", "positionSide": "BOTH",
        "type": "LIMIT", "origQty": "0.0500", "price": "47000.1", "executedQty": "0",
        "avgPrice": "0.0", "status": status, "timeInForce": "GTC", "reduceOnly": false,
        "time": 1_798_085_000_000_i64, "updateTime": 1_798_085_001_000_i64,
    })
}

/// A row of the spot order calls.
pub fn spot_order(id: &str, status: &str) -> Value {
    json!({
        "symbol": "BTC-USDT", "orderId": id.parse::<i64>().unwrap_or(1),
        "clientOrderID": format!("mine-{id}"), "side": "BUY", "type": "LIMIT",
        "origQty": "0.05", "price": "47000.1", "executedQty": "0",
        "cummulativeQuoteQty": "0", "status": status,
        "time": 1_798_085_000_000_i64, "updateTime": 1_798_085_001_000_i64,
    })
}
