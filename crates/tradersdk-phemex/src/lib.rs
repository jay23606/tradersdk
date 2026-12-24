//! Phemex: spot, USDT and USDC perpetuals, and inverse perpetuals.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::PhemexTrader;
