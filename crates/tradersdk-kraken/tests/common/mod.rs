//! A Kraken that answers on this machine. The answers to public calls were
//! recorded from the real exchange; the private ones follow its documentation.

#![allow(dead_code)]

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::{Digest, Sha256, Sha512};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_kraken::KrakenTrader;
use tradersdk_testkit::{Answer, MockHttp, MockWs, Request, Signature};

pub const SPOT: &str = "BTC/USD";
pub const SWAP: &str = "BTC/USD";
pub const PERP: &str = "PF_XBTUSD";

/// A made-up key. Kraken secrets are base64.
pub fn credentials() -> Credentials {
    Credentials::new("kraken-key-5f1c", "a3Jha2VuLXNlY3JldC1hOTNlLW5vdC1yZWFs")
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|_| panic!("no {path}"));
    serde_json::from_str(&text).unwrap()
}

pub fn ok(result: Value) -> Answer {
    Answer::json(json!({"error": [], "result": result}))
}

pub fn refused(message: &str) -> Answer {
    Answer::json(json!({"error": [message]}))
}

pub const TOKEN: &str = "ws-token-77";

/// Mount everything the adapter reads before it can place an order.
pub fn mount(server: &MockHttp, market: MarketType) {
    match market {
        MarketType::Spot => {
            for (path, name) in [
                ("/0/public/AssetPairs", "spot_pairs"),
                ("/0/public/Ticker", "spot_ticker"),
                ("/0/public/Depth", "spot_depth"),
                ("/0/public/Trades", "spot_trades"),
                ("/0/public/OHLC", "spot_ohlc"),
                ("/0/public/Time", "spot_time"),
            ] {
                server.on("GET", path, Answer::json(recorded(name)));
            }
        }
        MarketType::Swap => {
            for (path, name) in [
                ("/derivatives/api/v3/instruments", "swap_instruments"),
                ("/derivatives/api/v3/tickers/PF_XBTUSD", "swap_ticker"),
                ("/derivatives/api/v3/orderbook", "swap_depth"),
                ("/derivatives/api/v3/history", "swap_trades"),
                ("/derivatives/api/v4/historicalfundingrates", "swap_funding"),
            ] {
                server.on("GET", path, Answer::json(recorded(name)));
            }
        }
    }
    let token = ok(json!({"token": TOKEN, "expires": 900}));
    server.on("POST", "/0/private/GetWebSocketsToken", token);
}

/// An adapter in front of a mounted server.
pub async fn kraken(market: MarketType) -> (MockHttp, KrakenTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(server.ws_url());
    (server, KrakenTrader::with_config(config).unwrap())
}

/// The answer to a request on a private connection.
pub fn answer(frame: &Value, result: Value) -> Value {
    json!({"method": frame["method"], "req_id": frame["req_id"], "success": true,
           "result": result, "time_out": "2026-12-24T19:00:00.000001Z"})
}

pub fn denial(frame: &Value, error: &str) -> Value {
    json!({"method": frame["method"], "req_id": frame["req_id"], "success": false,
           "error": error})
}

/// A subscription acknowledged and followed by the snapshot of its channel.
pub fn subscribed(frame: &Value, data: Value) -> Vec<Value> {
    let channel = frame["params"]["channel"].clone();
    vec![
        json!({"method": "subscribe", "success": true,
               "result": {"channel": channel}}),
        json!({"channel": channel, "type": "snapshot", "data": data}),
    ]
}

/// An adapter whose private connection is answered by `reply`.
pub async fn kraken_ws(
    market: MarketType,
    reply: impl Fn(&Value) -> Vec<Value> + Send + Sync + 'static,
) -> (MockHttp, MockWs, KrakenTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let socket = MockWs::start(reply).await;
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    let kraken = KrakenTrader::with_config(config).unwrap();
    (server, socket, kraken)
}

/// The check of a signed request, written from the guide to REST authentication.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("API-Sign") else {
        return Signature::Missing;
    };
    if request.header("API-Key") != Some(credentials.api_key.expose()) {
        return Signature::Wrong("another key".into());
    }
    let Some(nonce) = request.field("nonce") else {
        return Signature::Wrong("no nonce".into());
    };
    let secret = STANDARD.decode(credentials.api_secret.expose()).unwrap();
    let mut mac = Hmac::<Sha512>::new_from_slice(&secret).unwrap();
    mac.update(request.path.as_bytes());
    mac.update(&Sha256::digest(format!("{nonce}{}", request.body)));
    match STANDARD.encode(mac.finalize().into_bytes()) == sent {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}
