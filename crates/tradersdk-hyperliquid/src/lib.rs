//! Hyperliquid adapter for tradersdk: spot, and the perpetuals of the main
//! exchange. Perpetuals of builder deployed exchanges (HIP-3) are not covered.
//!
//! [`HyperliquidTrader`] implements
//! [`Exchange`](tradersdk_core::exchange::Exchange),
//! [`MarketStreamService`] streams public trades and order books.
//!
//! Credentials: `api_key` is the address of the account, `api_secret` the
//! private key of the account or of an API wallet it approved.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod orders;
mod signing;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::HyperliquidTrader;
