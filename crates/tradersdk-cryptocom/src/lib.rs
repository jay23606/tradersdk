//! Crypto.com Exchange adapter for tradersdk: spot pairs and USD perpetuals
//! over the v1 API.
//!
//! [`CryptocomTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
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
pub use trader::CryptocomTrader;
