//! Kraken adapter for tradersdk: spot over the REST API and WebSocket v2, and
//! linear perpetual contracts (`PF_`) with orders over the unified WebSocket.
//!
//! [`KrakenTrader`] implements [`Exchange`](tradersdk_core::exchange::Exchange),
//! [`MarketStreamService`] streams public trades and order books.
//!
//! What is particular about Kraken:
//!
//! - The key needs the permission "Access WebSocket API".
//! - Contracts have no private REST API for such a key. An order, a change or a
//!   cancellation is not sent while the order connection is not open: call
//!   `connect_orders` first. Balances, positions and orders of contracts are
//!   read from the private stream, which holds no closed orders and only the
//!   last 50 fills: a read beyond that is an error, never an empty list.
//! - Spot keeps the last 720 candles of each interval: with an earlier start the
//!   answer begins at the oldest one kept.
//! - Kraken has no test network, so a configuration with one is refused.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod num;
mod orders;
mod private;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::KrakenTrader;
