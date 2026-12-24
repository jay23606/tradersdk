//! Bitfinex adapter for tradersdk: the exchange wallet on spot, or the USDT
//! settled perpetuals, over the v2 API.
//!
//! [`BitfinexTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
//! [`MarketStreamService`] streams public trades and order books.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod orders;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::BitfinexTrader;
