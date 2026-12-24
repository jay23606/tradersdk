//! Addresses of HTX. There is no test network.

pub(crate) const NAME: &str = "htx";

pub(crate) const SPOT_HTTP: &str = "https://api.huobi.pro";
pub(crate) const CONTRACT_HTTP: &str = "https://api.hbdm.com";

/// Public spot data.
pub(crate) const SPOT_WS: &str = "wss://api.huobi.pro/ws";
/// The spot order book by increments.
pub(crate) const SPOT_FEED_WS: &str = "wss://api.huobi.pro/feed";
pub(crate) const SPOT_ACCOUNT_WS: &str = "wss://api.huobi.pro/ws/v2";
pub(crate) const SPOT_TRADE_WS: &str = "wss://api.huobi.pro/ws/trade";

pub(crate) const LINEAR_WS: &str = "wss://api.hbdm.com/linear-swap-ws";
pub(crate) const LINEAR_ACCOUNT_WS: &str = "wss://api.hbdm.com/ws/v5/notification";
pub(crate) const LINEAR_TRADE_WS: &str = "wss://api.hbdm.com/linear-swap-trade";

pub(crate) const INVERSE_WS: &str = "wss://api.hbdm.com/swap-ws";
pub(crate) const INVERSE_ACCOUNT_WS: &str = "wss://api.hbdm.com/swap-notification";
pub(crate) const INVERSE_TRADE_WS: &str = "wss://api.hbdm.com/swap-trade";
