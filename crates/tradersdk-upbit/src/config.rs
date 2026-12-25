//! Name and hosts. The hosts are the Korean ones: the other regions are set
//! with `ExchangeConfig::http_host` and `ExchangeConfig::ws_host`.

pub(crate) const NAME: &str = "upbit";
pub(crate) const HTTP: &str = "https://api.upbit.com";
pub(crate) const PUBLIC_WS: &str = "wss://api.upbit.com/websocket/v1";
pub(crate) const PRIVATE_WS: &str = "wss://api.upbit.com/websocket/v1/private";
