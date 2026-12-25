//! Upbit spot markets.
//!
//! [`UpbitTrader`] implements `Exchange`, [`MarketStreamService`] gives public
//! trades and order books. There are no contracts and no test network.
//!
//! Upbit is several separate exchanges with one API. The default host is the
//! Korean one (`https://api.upbit.com`, markets in KRW, BTC and USDT). For
//! Singapore (`sg-api.upbit.com`), Indonesia (`api.upbit.co.id`) or Thailand
//! (`th-api.upbit.com`) set `ExchangeConfig::http_host` and, for the streams,
//! `ExchangeConfig::ws_host` (`wss://...`). An API key belongs to one region.
//!
//! A pair is `BASE/QUOTE` here and `QUOTE-BASE` at Upbit: `BTC/KRW` is
//! `KRW-BTC`, `ETH/BTC` is `BTC-ETH`. Market data streams take the Upbit form.

mod account;
mod api;
mod config;
mod history;
mod market_stream;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::UpbitTrader;
