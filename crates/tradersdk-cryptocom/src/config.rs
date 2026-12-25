//! Addresses of Crypto.com.

use std::time::Duration;

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "cryptocom";

pub(crate) const HTTP: &str = "https://api.crypto.com/exchange/v1";
pub(crate) const HTTP_TEST: &str = "https://uat-api.3ona.co/exchange/v1";

/// Orders and the events of the account.
pub(crate) const USER_WS: &str = "wss://stream.crypto.com/exchange/v1/user";
pub(crate) const USER_WS_TEST: &str = "wss://uat-stream.3ona.co/exchange/v1/user";

/// Public trades and order books.
pub(crate) const MARKET_WS: &str = "wss://stream.crypto.com/exchange/v1/market";
pub(crate) const MARKET_WS_TEST: &str = "wss://uat-stream.3ona.co/exchange/v1/market";

/// The exchange asks clients to wait this long after a connection opens: its
/// request limit is counted per whole second.
pub(crate) const SETTLE: Duration = Duration::from_secs(1);

/// The exchange sends a heartbeat every 30 seconds.
pub(crate) const SILENCE: Duration = Duration::from_secs(90);
