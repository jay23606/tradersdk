//! WhiteBIT adapter: spot and USDT-margined perpetuals.
//!
//! Orders go over the order connection and fall back to REST only while that
//! connection is not open. WhiteBIT has no test network.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod orders;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::WhitebitTrader;
