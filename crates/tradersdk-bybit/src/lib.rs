//! Bybit adapter for tradersdk: the unified account over the v5 API, spot and
//! USDT or USDC perpetuals.
//!
//! [`BybitTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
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
pub use trader::BybitTrader;
