//! BingX adapter: spot, linear perpetuals and coin margined perpetuals behind
//! the `Exchange` trait, and public market streams.
//!
//! BingX has no WebSocket to place or cancel orders over, so orders go over
//! HTTP and there is no `ConnectOrders` capability. Orders and fills of the
//! account come from its listen key stream.

mod account;
mod api;
pub mod config;
mod history;
pub mod market_stream;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::BingxTrader;
