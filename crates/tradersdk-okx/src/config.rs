//! Addresses of OKX.

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "okx";

/// Demo trading has the same HTTP host and is chosen by a header.
pub(crate) const HTTP: &str = "https://openapi.okx.com";
pub(crate) const DEMO_HEADER: &str = "x-simulated-trading";

pub(crate) const PUBLIC_WS: &str = "wss://ws.okx.com:8443/ws/v5/public";
pub(crate) const PUBLIC_WS_DEMO: &str = "wss://wspap.okx.com:8443/ws/v5/public";
pub(crate) const PRIVATE_WS: &str = "wss://ws.okx.com:8443/ws/v5/private";
pub(crate) const PRIVATE_WS_DEMO: &str = "wss://wspap.okx.com:8443/ws/v5/private";

/// Text that keeps a stream open. OKX answers it with `pong`.
pub(crate) const PING: &str = "ping";
