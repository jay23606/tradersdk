//! Names and addresses.

use std::time::Duration;

pub(crate) const NAME: &str = "phemex";
pub(crate) const HTTP: &str = "https://api.phemex.com";
pub(crate) const HTTP_TEST: &str = "https://testnet-api.phemex.com";
pub(crate) const WS: &str = "wss://ws.phemex.com";
pub(crate) const WS_TEST: &str = "wss://testnet-api.phemex.com/ws";

/// Phemex closes a connection that does not ping for half a minute.
pub(crate) const PING: &str = r#"{"id":0,"method":"server.ping","params":[]}"#;
pub(crate) const PING_EVERY: Duration = Duration::from_secs(5);
/// Every ping is answered, so a longer silence is a dead connection.
pub(crate) const SILENCE: Duration = Duration::from_secs(20);
