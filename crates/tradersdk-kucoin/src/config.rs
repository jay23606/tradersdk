//! Hosts and the signed key version. KuCoin has no test environment any more.

pub(crate) const NAME: &str = "kucoin";

// Spot and futures are two APIs on two hosts.
pub(crate) const SPOT_HTTP: &str = "https://api.kucoin.com";
pub(crate) const FUTURES_HTTP: &str = "https://api-futures.kucoin.com";
// Orders of both markets. There is no test one.
pub(crate) const TRADE_WS: &str = "wss://wsapi.kucoin.com/v1/private";

pub(crate) const KEY_VERSION: &str = "3";

// Well under the public quota of 2000 weight per 30 seconds.
pub(crate) const REQUESTS_PER_SECOND: u32 = 20;
