//! OKX adapter for tradersdk: the v5 API, spot pairs and linear and inverse
//! perpetuals.
//!
//! [`OkxTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
//! [`MarketStreamService`] streams public trades and order books.
//!
//! Sizes are in the base coin, on inverse contracts in the quote currency. OKX
//! counts contracts, and the adapter converts both ways.

mod account;
mod api;
mod config;
mod held;
mod history;
mod market_stream;
mod orders;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::OkxTrader;
