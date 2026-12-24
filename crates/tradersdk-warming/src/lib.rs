//! # tradersdk-warming
//!
//! Keeps the connections of exchange adapters open, so that an order does not
//! wait for a TCP and TLS handshake.
//!
//! - [`Warmer`] has every adapter open its order connection, and asks each
//!   exchange for its time through the adapter itself. The request keeps the
//!   HTTP connections open that carry the rest. It also measures latency.
//! - A circuit breaker leaves an exchange alone for a while after several
//!   failures in a row.
//! - [`AccountDetector`] finds bots that share one exchange account.
//!
//! ```no_run
//! use std::{sync::Arc, time::Duration};
//! use tradersdk_bybit::BybitTrader;
//! use tradersdk_core::exchange::{Exchange, ExchangeConfig, MarketType};
//! use tradersdk_warming::{Warmer, KEEP_ALIVE};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let config = ExchangeConfig::new(MarketType::Swap);
//! let bybit: Arc<dyn Exchange> = Arc::new(BybitTrader::with_config(config)?);
//!
//! let warmer = Warmer::new(Duration::from_secs(5)).exchange("bybit", bybit.clone());
//! // Until this value is dropped, orders sent with `bybit` find an open connection.
//! let _warm = warmer.keep_alive(KEEP_ALIVE);
//! # Ok(())
//! # }
//! ```

pub mod account_detector;
mod breaker;
pub mod types;
pub mod warmer;

pub use account_detector::{AccountDetector, BotAccountInfo};
pub use breaker::CircuitBreakerConfig;
pub use types::{AccountStats, ConnectionMetrics, HealthSummary, Ping, UniqueAccount};
pub use warmer::{KeepAlive, Warmer, KEEP_ALIVE};
