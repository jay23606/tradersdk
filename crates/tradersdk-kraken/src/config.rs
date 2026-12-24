//! Hosts of Kraken. There is no public test network.

pub(crate) const NAME: &str = "kraken";

/// Spot REST API. It also makes the tokens of the private WebSockets.
pub(crate) const SPOT_HTTP: &str = "https://api.kraken.com";
/// Public market data of the contracts.
pub(crate) const FUTURES_HTTP: &str = "https://futures.kraken.com";

pub(crate) const SPOT_PRIVATE_WS: &str = "wss://ws-auth.kraken.com/v2";
pub(crate) const SPOT_PUBLIC_WS: &str = "wss://ws.kraken.com/v2";
pub(crate) const FUTURES_PRIVATE_WS: &str = "wss://uws.kraken.com/v2/private";
pub(crate) const FUTURES_PUBLIC_WS: &str = "wss://uws.kraken.com/v2/public";
