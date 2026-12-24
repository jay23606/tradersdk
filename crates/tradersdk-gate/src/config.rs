//! Addresses of Gate.

use tradersdk_core::exchange::MarketType;

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "gate";

/// Hosts of the HTTP API. Every path starts with [`ROOT`], which is signed too.
pub(crate) const HTTP: &str = "https://api.gateio.ws";
pub(crate) const HTTP_TEST: &str = "https://api-testnet.gateapi.io";

/// The start of every HTTP path.
pub(crate) const ROOT: &str = "/api/v4";

/// Coins that perpetuals are settled in.
pub(crate) const SETTLES: [&str; 3] = ["usdt", "btc", "usd1"];

/// The websocket of the spot market, public and private.
pub(crate) fn spot_ws(testnet: bool) -> &'static str {
    match testnet {
        false => "wss://api.gateio.ws/ws/v4/",
        true => "wss://ws-testnet.gate.com/v4/ws/spot",
    }
}

/// The websocket of the contracts of one settlement coin. The test network has
/// none for USD1.
pub(crate) fn futures_ws(settle: &str, testnet: bool) -> Option<&'static str> {
    Some(match (settle, testnet) {
        ("usdt", false) => "wss://fx-ws.gateio.ws/v4/ws/usdt",
        ("btc", false) => "wss://fx-ws.gateio.ws/v4/ws/btc",
        ("usd1", false) => "wss://fx-ws.gateio.ws/v4/ws/usd1",
        ("usdt", true) => "wss://ws-testnet.gate.com/v4/ws/futures/usdt",
        ("btc", true) => "wss://fx-ws-testnet.gateio.ws/v4/ws/btc",
        _ => return None,
    })
}

/// The channel that keeps a stream of the market open.
pub(crate) fn ping_channel(market: MarketType) -> &'static str {
    match market {
        MarketType::Spot => "spot.ping",
        MarketType::Swap => "futures.ping",
    }
}
