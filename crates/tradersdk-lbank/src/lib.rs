//! LBank spot and USDT perpetual contracts over the V3 API.
//!
//! LBank has no way to send orders over a WebSocket: the V3 WebSocket has
//! public topics and private streams of orders, trades, positions and wallets,
//! and no operation that places, changes or cancels an order. Orders therefore
//! go over HTTP and [`Capability::ConnectOrders`] is not offered. Their states
//! and fills come from the private stream.
//!
//! There is no test network. A configuration that asks for one is refused.
//!
//! Spot candles of 6 hours, 12 hours and a day are counted from 16:00 UTC, those
//! of a week from Saturday at that hour. Candles of contracts are counted from
//! 00:00 UTC and from Monday.
//!
//! LBank opens order placement to accounts on request (code 1710018 without
//! it), and only a V3 API key works (code 1710015 for a V2 key).
//!
//! [`Capability::ConnectOrders`]: tradersdk_core::exchange::Capability

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod md5;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::LbankTrader;
