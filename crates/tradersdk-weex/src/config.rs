//! Addresses of WEEX.

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "weex";

pub(crate) const FUTURES_HTTP: &str = "https://api-contract.weex.com";
pub(crate) const SPOT_HTTP: &str = "https://api-spot.weex.com";
/// The futures simulation: same paths and signing, HTTP only.
pub(crate) const SIM_HTTP: &str = "https://api-sim.weex.com";

pub(crate) const FUTURES_PUBLIC_WS: &str = "wss://ws-contract.weex.com/v3/ws/public";
pub(crate) const FUTURES_PRIVATE_WS: &str = "wss://ws-contract.weex.com/v3/ws/private";
pub(crate) const SPOT_PUBLIC_WS: &str = "wss://ws-spot.weex.com/v3/ws/public";
pub(crate) const SPOT_PRIVATE_WS: &str = "wss://ws-spot.weex.com/v3/ws/private";

/// The part of the private stream address that is signed.
pub(crate) const PRIVATE_PATH: &str = "/v3/ws/private";

/// WEEX refuses a WebSocket without this header.
pub(crate) const USER_AGENT: &str = concat!("tradersdk/", env!("CARGO_PKG_VERSION"));

/// The answer to a ping of the server.
pub(crate) const PONG: &str = r#"{"method":"PONG","id":1}"#;
