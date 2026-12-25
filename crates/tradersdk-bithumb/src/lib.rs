//! Bithumb spot (KRW and BTC markets) for tradersdk.
//!
//! [`BithumbTrader`] has the calls, its [`account_events`] the private stream,
//! [`MarketStreamService`] public trades and order books.
//!
//! [`account_events`]: tradersdk_core::exchange::Exchange::account_events

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod num;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::BithumbTrader;
