//! Deribit for tradersdk: spot and perpetual contracts, inverse and linear.
//!
//! [`DeribitTrader`] implements `tradersdk_core::exchange::Exchange`, and
//! [`MarketStreamService`] gives public trades and order books.
//!
//! Candles of 6 hours, 12 hours and a day are counted from 08:00 UTC, when
//! Deribit settles. It has none of 4 hours and of a week.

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
