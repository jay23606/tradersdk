//! Gate: spot, and perpetual contracts settled in USDT, BTC and USD1.
//!
//! [`GateTrader`] implements [`tradersdk_core::exchange::Exchange`] and
//! [`MarketStreamService`] the public streams. Sizes are in the base coin, or in
//! US dollars for an inverse contract.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod orders;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::GateTrader;
