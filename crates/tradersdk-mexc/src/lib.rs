//! MEXC adapter: spot, linear and inverse perpetuals.
//!
//! [`MexcTrader`] implements [`tradersdk_core::exchange::Exchange`].
//! [`MarketStreamService`] streams public trades and order books.
//!
//! MEXC takes no orders over WebSocket, on spot or on futures, so orders go
//! over HTTP and their statuses come from the private stream. It has no test
//! environment either.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod proto;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::MexcTrader;
