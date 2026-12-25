//! Gemini adapter for tradersdk: spot, and the linear perpetuals.
//!
//! Spot symbols are `BASE/QUOTE`, for example `BTC/USD` and `ETH/BTC`. A
//! perpetual is settled in the collateral currency that Gemini names for it,
//! which for some USDC contracts is GUSD: `BTC/GUSD:GUSD`, `BTC/USDC:GUSD`.
//! All sizes are in base coins.
//!
//! [`GeminiTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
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
pub use trader::GeminiTrader;
