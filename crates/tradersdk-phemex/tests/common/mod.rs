//! A Phemex that runs here. Answers follow the documentation of Phemex and
//! what its public endpoints sent; `data/` holds the recordings.

#![allow(dead_code)]

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_phemex::PhemexTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, Request, Signature};

pub const SPOT: &str = "BTC/USDT";
pub const SWAP: &str = "BTC/USDT:USDT";
pub const INVERSE: &str = "BTC/USD:BTC";

pub fn d(text: &str) -> Decimal {
    text.parse().expect("a number")
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).expect(&path);
    serde_json::from_str(&text).expect(&path)
}

/// An answer of the HTTP API.
pub fn ok(data: Value) -> Answer {
    Answer::json(json!({"code": 0, "msg": "", "data": data}))
}

pub fn refused(code: i64, message: &str) -> Answer {
    Answer::json(json!({"code": code, "msg": message, "data": null}))
}

pub fn rows(rows: Value) -> Answer {
    ok(json!({"rows": rows}))
}

/// What the adapter reads before it can place an order.
pub fn mount(server: &MockHttp) {
    server.on(
        "GET",
        "/public/products",
        Answer::json(recorded("products")),
    );
    for (path, name) in [
        ("/md/spot/ticker/24hr", "spot_ticker"),
        ("/md/v3/ticker/24hr", "linear_ticker"),
        ("/md/v1/ticker/24hr", "inverse_ticker"),
    ] {
        server.on("GET", path, Answer::json(recorded(name)));
    }
    for path in ["/g-orders/activeList", "/orders/activeList", "/spot/orders"] {
        server.on("GET", path, rows(json!([])));
    }
}

/// A server with the list of instruments and an adapter with a key.
pub async fn phemex(market: MarketType) -> (MockHttp, PhemexTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    let config = ExchangeConfig::new(market)
        .http_host(server.url())
        .ws_host(server.ws_url())
        .credentials(credentials());
    let trader = PhemexTrader::with_config(config).expect("the adapter");
    (server, trader)
}

/// The signature as the documentation describes it: path, query, expiry and
/// body, one after the other.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(signature) = request.header("x-phemex-request-signature") else {
        return Signature::Missing;
    };
    if request.header("x-phemex-access-token") != Some(credentials.api_key.expose()) {
        return Signature::Wrong("another key".into());
    }
    let expiry = request.header("x-phemex-request-expiry").unwrap_or("");
    if expiry.parse::<i64>().is_err() {
        return Signature::Wrong("no expiry".into());
    }
    let text = format!("{}{}{expiry}{}", request.path, request.query, request.body);
    match signature == hmac_sign(credentials.api_secret.expose(), &text) {
        true => Signature::Valid,
        false => Signature::Wrong(format!("not the signature of {text}")),
    }
}
