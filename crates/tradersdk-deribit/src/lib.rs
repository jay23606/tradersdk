//! Deribit for tradersdk: spot and perpetual contracts, inverse and linear.
//!
//! [`DeribitTrader`] implements `tradersdk_core::exchange::Exchange`, and
//! [`MarketStreamService`] gives public trades and order books.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod orders;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::DeribitTrader;
