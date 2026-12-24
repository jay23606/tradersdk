//! Binance adapter for tradersdk: spot pairs and USD-margined perpetuals.
//!
//! [`BinanceTrader`] is the account and market side, [`MarketStreamService`] the
//! live trades and order books.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod orders;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::BinanceTrader;
