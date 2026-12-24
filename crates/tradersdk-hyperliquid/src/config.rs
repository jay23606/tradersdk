//! Addresses of Hyperliquid.

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "hyperliquid";

pub(crate) const HTTP: &str = "https://api.hyperliquid.xyz";
pub(crate) const HTTP_TEST: &str = "https://api.hyperliquid-testnet.xyz";

/// One address serves public data, account events and orders.
pub(crate) const WS: &str = "wss://api.hyperliquid.xyz/ws";
pub(crate) const WS_TEST: &str = "wss://api.hyperliquid-testnet.xyz/ws";

/// Text that keeps a connection open: the server drops one it hears nothing
/// from for 60 seconds.
pub(crate) const PING: &str = r#"{"method":"ping"}"#;
