//! WEEX adapter for tradersdk: the V3 API, spot and perpetual contracts.
//!
//! [`WeexTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
//! [`MarketStreamService`] streams public trades and order books.
//!
//! WEEX has no WebSocket method to make or cancel an order, so orders go over
//! HTTP. Their statuses and fills come from the private stream.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::WeexTrader;
