//! Name and hosts.

pub(crate) const NAME: &str = "ourbit";

/// Spot has its own HTTP host; the futures host answers 404 to spot paths and
/// the other way round.
pub(crate) const SPOT_HTTP: &str = "https://api.ourbit.com";
/// The host of the official Postman collection, contract.ourbit.com, no longer
/// resolves; this one serves the same paths.
pub(crate) const FUTURES_HTTP: &str = "https://futures.ourbit.com";

/// Spot streams, JSON frames.
pub(crate) const SPOT_WS: &str = "wss://wbs.ourbit.com/ws";

/// Futures streams, JSON frames.
pub(crate) const FUTURES_WS: &str = "wss://futures.ourbit.com/edge";
