//! An HTX for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_htx::HtxTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDT:USDT";
pub const INVERSE: &str = "BTC/USD:BTC";
pub const SPOT: &str = "BTC/USDT";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// A success of the spot and the coin margined APIs.
pub fn ok(data: Value) -> Answer {
    Answer::json(json!({"status": "ok", "data": data, "ts": 1_798_126_685_000_i64}))
}

/// A success of the v5 API.
pub fn v5(data: Value) -> Answer {
    Answer::json(json!({
        "code": 200, "message": "Success", "data": data, "ts": 1_798_126_685_000_i64,
    }))
}

pub fn v5_refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"code": code, "message": message, "ts": 1_798_126_685_000_i64}))
}

pub fn spot_refused(code: &str, message: &str) -> Answer {
    Answer::json(json!({"status": "error", "err-code": code, "err-msg": message, "data": null}))
}

pub fn inverse_refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({
        "status": "error", "err_code": code, "err_msg": message, "ts": 1_798_126_685_000_i64,
    }))
}

fn serve(server: &MockHttp, path: &str, file: &str) {
    server.on("GET", path, Answer::json(recorded(file)));
}

/// What anyone may read, and what an adapter reads before an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    if market == MarketType::Spot {
        serve(server, "/v1/common/symbols", "instruments_spot");
        serve(server, "/v1/common/timestamp", "time_spot");
        serve(server, "/market/detail/merged", "ticker_spot");
        serve(server, "/market/depth", "depth_spot");
        serve(server, "/market/history/kline", "candles_spot");
        serve(server, "/market/history/trade", "trades_spot");
        let accounts = json!([
            {"id": 7_000_001, "type": "point", "subtype": "", "state": "working"},
            {"id": 7_000_002, "type": "spot", "subtype": "", "state": "working"},
        ]);
        server.on("GET", "/v1/account/accounts", ok(accounts));
        return;
    }
    for (path, file) in [
        (
            "/linear-swap-api/v1/swap_contract_info",
            "instruments_linear",
        ),
        ("/swap-api/v1/swap_contract_info", "instruments_inverse"),
        ("/api/v1/timestamp", "time_swap"),
        ("/linear-swap-ex/market/detail/merged", "ticker_linear"),
        ("/swap-ex/market/detail/merged", "ticker_inverse"),
        ("/linear-swap-ex/market/depth", "depth_linear"),
        ("/swap-ex/market/depth", "depth_inverse"),
        ("/linear-swap-ex/market/history/kline", "candles_linear"),
        ("/swap-ex/market/history/kline", "candles_inverse"),
        ("/linear-swap-ex/market/history/trade", "trades_linear"),
        ("/swap-ex/market/history/trade", "trades_inverse"),
        ("/v5/market/funding_rate", "funding_linear"),
        ("/swap-api/v1/swap_funding_rate", "funding_inverse"),
        ("/v5/market/funding_rate_history", "funding_history_linear"),
        ("/v5/market/open_interest", "open_interest_linear"),
        ("/swap-api/v1/swap_open_interest", "open_interest_inverse"),
        (
            "/linear-swap-api/v1/swap_his_open_interest",
            "open_interest_history_linear",
        ),
        (
            "/swap-api/v1/swap_his_open_interest",
            "open_interest_history_inverse",
        ),
    ] {
        serve(server, path, file);
    }
    for (kind, coin, mark, index) in [
        ("linear_swap", "/linear-swap-api", "49352.6", 49_380.1),
        ("swap", "/swap-api", "49371.9", 49_379.4),
    ] {
        let candle = json!([{
            "id": 1_798_126_680, "open": mark, "close": mark, "high": mark, "low": mark,
            "amount": "0", "count": "0", "vol": "0", "trade_turnover": "0",
        }]);
        let path = format!("/index/market/history/{kind}_mark_price_kline");
        server.on("GET", &path, ok(candle));
        let row = json!([{"index_price": index, "index_ts": 1_798_126_685_000_i64}]);
        server.on("GET", &format!("{coin}/v1/swap_index"), ok(row));
    }
    server.on(
        "GET",
        "/v5/position/mode",
        v5(json!({"position_mode": "single_side"})),
    );
}

pub async fn htx(market: MarketType) -> (MockHttp, HtxTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    (server, HtxTrader::with_config(config).unwrap())
}

/// A row of the v5 order endpoints.
pub fn linear_order(id: &str, state: &str) -> Value {
    json!({
        "contract_code": "BTC-USDT", "order_id": id, "client_order_id": "7310043",
        "margin_mode": "cross", "side": "buy", "position_side": "both", "type": "limit",
        "price": "47000.1", "volume": "50", "trade_volume": "0", "trade_avg_price": "",
        "state": state, "time_in_force": "gtc", "reduce_only": 0, "fee": "0",
        "fee_currency": "USDT", "created_time": "1798126000000",
        "updated_time": "1798126001000",
    })
}

/// A row of the spot order endpoints.
pub fn spot_order(id: &str, state: &str) -> Value {
    json!({
        "id": id.parse::<i64>().unwrap(), "client-order-id": "mine-1", "symbol": "btcusdt",
        "account-id": 7_000_002, "type": "buy-limit", "amount": "0.050000000000000000",
        "price": "47000.100000000000000000", "state": state, "source": "spot-api",
        "field-amount": "0.0", "field-cash-amount": "0.0", "field-fees": "0.0",
        "created-at": 1_798_126_000_000_i64, "finished-at": 0, "canceled-at": 0,
    })
}

/// Check the signature of a request: a signed one names the key and the time in
/// its query, sorted, and signs the method, the host, the path and the query.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let parts: Vec<&str> = request.query.split('&').collect();
    let Some(sent) = parts
        .iter()
        .find_map(|part| part.strip_prefix("Signature="))
    else {
        return Signature::Missing;
    };
    let signed: Vec<&str> = parts
        .iter()
        .copied()
        .filter(|part| !part.starts_with("Signature="))
        .collect();
    let mut sorted = signed.clone();
    sorted.sort_unstable();
    if sorted != signed {
        return Signature::Wrong("the query is not sorted".into());
    }
    let key = format!("AccessKeyId={}", credentials.api_key.expose());
    for wanted in [
        key.as_str(),
        "SignatureMethod=HmacSHA256",
        "SignatureVersion=2",
    ] {
        if !signed.contains(&wanted) {
            return Signature::Wrong(format!("no {wanted}"));
        }
    }
    let host = request.header("host").unwrap_or_default();
    let text = format!(
        "{}\n{host}\n{}\n{}",
        request.method,
        request.path,
        signed.join("&")
    );
    let expected = hmac_sign_base64(credentials.api_secret.expose(), &text);
    let sent = sent
        .replace("%2B", "+")
        .replace("%2F", "/")
        .replace("%3D", "=");
    match sent == expected {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
