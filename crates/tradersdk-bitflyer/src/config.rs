//! Addresses of bitFlyer. There is no test environment.

use std::time::Duration;

use tradersdk_core::http::RateLimit;

pub(crate) const NAME: &str = "bitflyer";

pub(crate) const REST: &str = "https://api.bitflyer.com";
pub(crate) const WS: &str = "wss://ws.lightstream.bitflyer.com/json-rpc";

/// The documented budget per address and per key: 500 requests in 5 minutes.
pub(crate) const LIMIT: RateLimit = RateLimit {
    requests: 500,
    period: Duration::from_secs(300),
};

/// New and mass-cancel orders have a budget of 300 in 5 minutes. At this cost
/// they stay under it.
pub(crate) const ORDER_WEIGHT: u32 = 2;

/// The server pings every 15 seconds, so a longer silence is a dead connection.
pub(crate) const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a sign-in or a subscription.
pub(crate) const ANSWER: Duration = Duration::from_secs(10);
