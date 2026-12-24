//! A Binance for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_binance::BinanceTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const SPOT: &str = "BTC/USDT";

/// Where conditional orders of contracts live.
pub const ALGO: &str = "/fapi/v1/algoOrder";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

/// A number of a request.
pub fn number(request: &Request, name: &str) -> i64 {
    let text = request
        .field(name)
        .unwrap_or_else(|| panic!("no {name} in {request:?}"));
    text.parse().unwrap()
}

/// The fields of a request without the ones of its signature.
pub fn fields(request: &Request) -> Vec<(String, String)> {
    let mut fields = request.params();
    fields.retain(|(name, _)| !["recvWindow", "timestamp", "signature"].contains(&name.as_str()));
    fields
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"code": code, "msg": message})).with_status(400)
}

/// The answer about an order that Binance does not know.
pub fn no_order() -> Answer {
    refused(-2013, "Order does not exist.")
}

/// What an adapter reads before an order. No order is known.
pub fn mount(server: &MockHttp, market: MarketType) {
    let (base, name) = match market {
        MarketType::Spot => ("/api/v3", "spot"),
        MarketType::Swap => ("/fapi/v1", "perp"),
    };
    for (path, file) in [
        ("exchangeInfo", "instruments"),
        ("ticker/24hr", "ticker"),
        ("time", "time"),
    ] {
        let answer = Answer::json(recorded(&format!("{file}_{name}")));
        server.on("GET", &format!("{base}/{path}"), answer);
    }
    if market == MarketType::Spot {
        return;
    }
    for (path, file) in [
        ("ticker/bookTicker", "top_perp"),
        ("premiumIndex", "mark_perp"),
        ("fundingInfo", "funding_info"),
    ] {
        let path = format!("{base}/{path}");
        server.on("GET", &path, Answer::json(recorded(file)));
    }
    server.on("GET", "/fapi/v3/positionRisk", Answer::json(json!([])));
    hedged(server, false);
    server.on("GET", ALGO, no_order());
    server.on("DELETE", ALGO, refused(-2011, "Unknown order sent."));
}

/// Set the position mode of the account.
pub fn hedged(server: &MockHttp, hedged: bool) {
    let answer = Answer::json(json!({"dualSidePosition": hedged}));
    server.on("GET", "/fapi/v1/positionSide/dual", answer);
}

pub async fn binance(market: MarketType) -> (MockHttp, BinanceTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    (server, BinanceTrader::with_config(config).unwrap())
}

/// A row of the position list.
pub fn position(side: &str, size: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "positionSide": side, "positionAmt": size,
        "entryPrice": "47000.0", "breakEvenPrice": "47010.0", "markPrice": "48028.40000000",
        "unRealizedProfit": "-3.38700000", "liquidationPrice": "0", "isolatedMargin": "0",
        "notional": "-1440.85200000", "marginAsset": "USDT", "isolatedWallet": "0",
        "initialMargin": "144.08520000", "maintMargin": "5.76340800",
        "positionInitialMargin": "144.08520000", "openOrderInitialMargin": "0", "adl": 2,
        "bidNotional": "0", "askNotional": "0", "updateTime": 1_798_100_000_000_i64,
    })
}

/// A row of the order lists of both markets.
pub fn order(id: i64, status: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "orderId": id, "clientOrderId": format!("mine-{id}"),
        "price": "47000.10", "origQty": "0.050", "executedQty": "0", "status": status,
        "timeInForce": "GTC", "type": "LIMIT", "side": "BUY", "stopPrice": "0",
        "cummulativeQuoteQty": "0", "origQuoteOrderQty": "0", "avgPrice": "0.00000",
        "cumQuote": "0", "reduceOnly": false, "closePosition": false,
        "positionSide": "BOTH", "origType": "LIMIT",
        "time": 1_798_100_000_000_i64, "updateTime": 1_798_100_001_000_i64,
    })
}

/// A row of the lists of conditional orders.
pub fn algo(id: i64, status: &str) -> Value {
    json!({
        "algoId": id, "clientAlgoId": format!("mine-{id}"), "algoType": "CONDITIONAL",
        "orderType": "STOP_MARKET", "symbol": "BTCUSDT", "side": "SELL",
        "positionSide": "BOTH", "timeInForce": "GTC", "quantity": "0.021",
        "algoStatus": status, "actualOrderId": "", "actualPrice": "0.00000",
        "triggerPrice": "45000.00", "price": "0.00", "icebergQuantity": null,
        "workingType": "CONTRACT_PRICE", "closePosition": false, "priceProtect": false,
        "reduceOnly": true, "createTime": 1_798_100_002_000_i64,
        "updateTime": 1_798_100_002_000_i64, "triggerTime": 0, "goodTillDate": 0,
    })
}

/// A row of the list of fills.
pub fn fill(market: MarketType, id: i64, time_ms: i64) -> Value {
    let (buyer, maker) = match market {
        MarketType::Spot => ("isBuyer", "isMaker"),
        MarketType::Swap => ("buyer", "maker"),
    };
    json!({
        "symbol": "BTCUSDT", "id": id, "orderId": 77, "price": "48010.50",
        "qty": "0.002", "quoteQty": "96.02100000", "commission": "0.03840840",
        "commissionAsset": "USDT", "time": time_ms, buyer: false,
        maker: false, "side": "SELL", "positionSide": "BOTH",
    })
}

/// Check the signature of the parameters, of the query or of the form. It goes
/// last.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let sent = match request.body.is_empty() {
        true => &request.query,
        false => &request.body,
    };
    let Some((payload, signature)) = sent.split_once("&signature=") else {
        return Signature::Missing;
    };
    if request.header("X-MBX-APIKEY") != Some(credentials.api_key.expose()) {
        return Signature::Wrong("another key".into());
    }
    if !request.body.is_empty() && !request.query.is_empty() {
        return Signature::Wrong("parameters in the query and in the form".into());
    }
    match signature == hmac_sign(credentials.api_secret.expose(), payload) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
