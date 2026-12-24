//! Name and addresses of Bitfinex.
//!
//! Paper trading has no hosts of its own: a paper sub-account key trades the
//! `TEST` pairs on the live hosts.

pub(crate) const NAME: &str = "bitfinex";

pub(crate) const PUBLIC_REST: &str = "https://api-pub.bitfinex.com";
pub(crate) const PRIVATE_REST: &str = "https://api.bitfinex.com";
pub(crate) const PUBLIC_WS: &str = "wss://api-pub.bitfinex.com/ws/2";
pub(crate) const PRIVATE_WS: &str = "wss://api.bitfinex.com/ws/2";

/// Bitfinex marks paper trading currencies with this prefix.
pub(crate) const TEST_PREFIX: &str = "TEST";
