//! A Gate for the tests: its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API.
#![allow(dead_code)]

use hmac::{Hmac, Mac};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::{Digest, Sha512};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_gate::GateTrader;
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

/// A path as the request shows it.
pub fn path(rest: &str) -> String {
    format!("/api/v4{rest}")
}

pub fn on(server: &MockHttp, method: &'static str, rest: &str, answer: Answer) {
    server.on(method, &path(rest), answer);
}

/// A refusal of Gate: the HTTP status and the label.
pub fn refused(status: u16, label: &str) -> Answer {
    Answer::text(
        status,
        &json!({"label": label, "message": "no"}).to_string(),
    )
}

/// The contract account of a settlement coin.
pub fn account(dual: bool) -> Value {
    json!({
        "user": 1234, "total": "100", "available": "90", "unrealised_pnl": "1.5",
        "currency": "USDT", "in_dual_mode": dual,
        "position_mode": if dual { "dual" } else { "single" },
    })
}

/// A row of the position lists.
pub fn holding(mode: &str, size: i64, leverage: &str) -> Value {
    json!({
        "user": 1234, "contract": "BTC_USDT", "size": size, "leverage": leverage,
        "cross_leverage_limit": "0", "mode": mode, "entry_price": "47000",
        "mark_price": "47112.9", "liq_price": "0", "margin": "10",
        "unrealised_pnl": "-3.3", "update_time": 1_798_085_000,
    })
}

/// A contract order that is `open` or ended as `how` says, as the documentation of `/futures/{settle}/orders` shows it.
pub fn contract_order(id: i64, how: &str, size: i64, left: i64) -> Value {
    let status = if how == "open" { "open" } else { "finished" };
    let mut row = json!({
        "id": id, "contract": "BTC_USDT", "size": size, "left": left, "price": "47000.1",
        "fill_price": "0", "tif": "gtc", "status": status, "text": format!("t-mine-{id}"),
        "create_time": 1_798_085_000.5, "is_reduce_only": false, "is_close": false,
    });
    if status == "finished" {
        row["finish_as"] = json!(how);
        row["finish_time"] = json!(1_798_085_001.5);
    }
    row
}

/// A spot order, as the documentation of `/spot/orders` shows it.
pub fn spot_order(id: &str, status: &str, amount: &str, left: &str, filled: &str) -> Value {
    let finish_as = if status == "closed" { "filled" } else { status };
    json!({
        "id": id, "text": format!("t-mine-{id}"), "currency_pair": "BTC_USDT", "status": status,
        "finish_as": finish_as, "type": "limit", "side": "buy", "amount": amount,
        "price": "47000.1", "time_in_force": "gtc", "left": left, "filled_amount": filled,
        "filled_total": "0", "avg_deal_price": "0", "fee": "0", "fee_currency": "BTC",
        "create_time_ms": 1_798_085_000_500_i64, "update_time_ms": 1_798_085_001_500_i64,
    })
}

/// What an adapter reads before an order. The account is in one-way mode.
pub fn mount(server: &MockHttp, market: MarketType) {
    let data = |server: &MockHttp, rest: &str, name: &str| {
        on(server, "GET", rest, Answer::json(recorded(name)));
    };
    data(server, "/spot/time", "spot_time");
    if market == MarketType::Spot {
        data(server, "/spot/currency_pairs", "currency_pairs");
        data(server, "/spot/tickers", "spot_ticker");
        return;
    }
    data(server, "/futures/usdt/contracts", "contracts_usdt");
    data(server, "/futures/btc/contracts", "contracts_btc");
    on(
        server,
        "GET",
        "/futures/usd1/contracts",
        Answer::json(json!([])),
    );
    data(server, "/futures/usdt/tickers", "ticker_usdt");
    data(server, "/futures/btc/tickers", "ticker_btc");
    let answer = Answer::json(account(false));
    on(server, "GET", "/futures/usdt/accounts", answer);
    let answer = Answer::json(holding("single", 0, "10"));
    on(server, "GET", "/futures/usdt/positions/BTC_USDT", answer);
    on(
        server,
        "GET",
        "/futures/usdt/positions",
        Answer::json(json!([])),
    );
}

pub fn trader(server: &MockHttp, market: MarketType) -> GateTrader {
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url());
    GateTrader::with_config(config).unwrap()
}

pub async fn gate(market: MarketType) -> (MockHttp, GateTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let trader = trader(&server, market);
    (server, trader)
}

/// Check the signature as the documentation says it: method, path, query, the
/// SHA-512 of the body and the time, joined by new lines.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("SIGN") else {
        return Signature::Missing;
    };
    if request.header("KEY") != Some(credentials.api_key.expose()) {
        return Signature::Wrong("another key".into());
    }
    let time = request.header("Timestamp").unwrap_or_default();
    let body = hex::encode(Sha512::digest(request.body.as_bytes()));
    let query = decode(&request.query);
    let text = format!(
        "{}\n{}\n{query}\n{body}\n{time}",
        request.method, request.path
    );
    let mut mac =
        Hmac::<Sha512>::new_from_slice(credentials.api_secret.expose().as_bytes()).unwrap();
    mac.update(text.as_bytes());
    match sent == hex::encode(mac.finalize().into_bytes()) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}

/// Gate signs the query before it is encoded.
fn decode(query: &str) -> String {
    let mut bytes = Vec::new();
    let mut rest = query.bytes();
    while let Some(byte) = rest.next() {
        if byte != b'%' {
            bytes.push(byte);
            continue;
        }
        let hex: String = rest.by_ref().take(2).map(char::from).collect();
        bytes.push(u8::from_str_radix(&hex, 16).unwrap());
    }
    String::from_utf8(bytes).unwrap()
}
