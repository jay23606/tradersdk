//! BingX adapter: spot, linear perpetuals and coin margined perpetuals behind
//! the `Exchange` trait, and public market streams.
//!
//! BingX has no WebSocket to place or cancel orders over, so orders go over
//! HTTP and there is no `ConnectOrders` capability. Orders and fills of the
//! account come from its listen key stream.
//!
//! What to know before trading:
//!
//! - Contracts keep client order ids in lowercase, so the adapter sends and
//!   returns them in lowercase. Spot keeps them as they are.
//! - Only market and limit orders are found by their client id. When the answer
//!   to a trigger order is lost, look for it among the open orders.
//! - Spot candles of 6 and 12 hours go back 360 days, those of a day and a week
//!   about 380 and 2,500 days. Shorter ones come from an archive that begins in
//!   2024 or 2025, by interval.

mod account;
mod api;
pub mod config;
mod history;
pub mod market_stream;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::BingxTrader;
