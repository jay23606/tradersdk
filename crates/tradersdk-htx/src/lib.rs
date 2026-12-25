//! HTX for tradersdk: spot, USDT-margined and coin-margined perpetuals.
//!
//! Candles of 6 hours, 12 hours and a day are counted from 16:00 UTC, those of a
//! week from Sunday at that hour.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod orders;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::HtxTrader;
