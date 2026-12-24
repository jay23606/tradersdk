//! Bitget adapter for tradersdk: a classic account over version 2 of the API,
//! spot and USDT or USDC perpetuals.
//!
//! [`BitgetTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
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
pub use trader::BitgetTrader;
