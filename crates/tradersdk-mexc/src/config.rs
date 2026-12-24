//! Name and hosts.

pub(crate) const NAME: &str = "mexc";

/// Spot and futures share the HTTP host.
pub(crate) const HTTP: &str = "https://api.mexc.com";

/// Spot streams, protobuf frames.
pub(crate) const SPOT_WS: &str = "wss://wbs-api.mexc.com/ws";

/// Futures streams, JSON frames.
pub(crate) const FUTURES_WS: &str = "wss://contract.mexc.com/edge";
