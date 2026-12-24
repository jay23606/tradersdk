//! Addresses of Deribit.

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "deribit";

pub(crate) const HTTP: &str = "https://www.deribit.com";
pub(crate) const HTTP_TEST: &str = "https://test.deribit.com";

/// One address serves orders, account events and market data.
pub(crate) const WS: &str = "wss://www.deribit.com/ws/api/v2";
pub(crate) const WS_TEST: &str = "wss://test.deribit.com/ws/api/v2";

/// Where the methods of the JSON-RPC API are reached over HTTP.
pub(crate) const API: &str = "/api/v2/";
