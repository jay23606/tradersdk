//! TraderSDK - High-performance Rust SDK for cryptocurrency trading.
//!
//! This library provides a unified interface for trading across multiple
//! cryptocurrency exchanges with support for:
//!
//! - Modular exchange crates (24 exchanges via tradersdk-providers)
//! - REST and WebSocket APIs
//! - Market and limit orders
//! - Position management
//! - Real-time order updates
//!
//! # Example
//!
//! ```rust,no_run
//! use tradersdk::prelude::*;
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     let credentials = ExchangeCredentials {
//!         api_key: "your_key".into(),
//!         api_secret: "your_secret".into(),
//!         passphrase: None,
//!         testnet: true,
//!     };
//!
//!     let trader = create_trader("bybit", credentials, MarketType::Swap)?;
//!
//!     let price = trader.get_current_price("BTCUSDT").await?;
//!     println!("BTC price: {}", price);
//!
//!     Ok(())
//! }
//! ```
//!
//! # Optional parts
//!
//! The other crates of the workspace are modules behind features of the same
//! name: `utils`, `storage`, `notifications`, `api`, `stream`, `trading`,
//! `signal`, `price-cache`, `leverage-cache`, `monitoring`, `proxy` and
//! `warming`.

pub mod exchanges;
pub mod models;

/// Retry with growing pauses and time helpers. Feature `utils`.
#[cfg(feature = "utils")]
pub use tradersdk_utils as utils;

/// Caches in memory, files and the record of trades. Feature `storage`.
///
/// ```
/// use std::time::Duration;
/// use tradersdk::storage::MemoryCache;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let cache: MemoryCache<String, f64> = MemoryCache::with_max_size(1000);
/// let minute = Some(Duration::from_secs(60));
/// cache.set("BTCUSDT".into(), 50_000.0, minute).await;
/// assert_eq!(cache.get(&"BTCUSDT".into()).await, Some(50_000.0));
/// # }
/// ```
#[cfg(feature = "storage")]
pub use tradersdk_storage as storage;

/// Telegram and webhook alerts. Feature `notifications`.
#[cfg(feature = "notifications")]
pub use tradersdk_notifications as notifications;

/// The HTTP server for testing adapters. Feature `api`.
#[cfg(feature = "api")]
pub use tradersdk_api as api;

/// Stream (stream.marketmaker.cc) as a market data source. Feature `stream`.
#[cfg(feature = "stream")]
pub use tradersdk_stream as stream;

/// PnL, position sizes, exit grids and symbol spellings. Feature `trading`.
///
/// ```
/// use tradersdk::trading::format_symbol_for_exchange;
///
/// let symbol = format_symbol_for_exchange("BTC/USDT:USDT", "okx");
/// assert_eq!(symbol.unwrap(), "BTC-USDT-SWAP");
/// ```
#[cfg(feature = "trading")]
pub use tradersdk_trading as trading;

/// Tells new signals from repeated and outdated ones. Feature `signal`.
///
/// ```
/// use tradersdk::signal::{DedupKey, SignalConfig, SignalProcessor};
///
/// let processor = SignalProcessor::new(SignalConfig {
///     key: DedupKey::MessageId,
///     ..SignalConfig::default()
/// });
/// assert_eq!(processor.stats().total_messages_received, 0);
/// ```
#[cfg(feature = "signal")]
pub use tradersdk_signal as signal;

/// USD prices of coins with the age of each one, in a file. Feature `price-cache`.
///
/// ```
/// use std::time::Duration;
/// use tradersdk::price_cache::PriceCache;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let cache = PriceCache::new("prices.json", Duration::from_secs(3600));
/// assert_eq!(cache.get_price("BTC").await, None);
/// # }
/// ```
#[cfg(feature = "price-cache")]
pub use tradersdk_price_cache as price_cache;

/// The highest leverage of each pair, from a file. Feature `leverage-cache`.
///
/// ```
/// use tradersdk::leverage_cache::LeverageCacheManager;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let cache = LeverageCacheManager::new("leverage.json".into(), 60.0, 10);
/// assert_eq!(cache.get_max_leverage("bybit", "BTCUSDT").await, 10);
/// # }
/// ```
#[cfg(feature = "leverage-cache")]
pub use tradersdk_leverage_cache as leverage_cache;

/// Finds markets that an exchange has added or removed. Feature `monitoring`.
///
/// ```
/// use tradersdk::monitoring::{MarketDiffDetector, MarketInfo};
///
/// let mut detector = MarketDiffDetector::new();
/// detector.load_initial(vec![MarketInfo::new("BTC-USDT", "Bitcoin")]);
/// let changes = detector.detect_changes(vec![
///     MarketInfo::new("BTC-USDT", "Bitcoin"),
///     MarketInfo::new("SOL-USDT", "Solana"),
/// ]);
/// assert_eq!(changes[0].market, "SOL-USDT");
/// ```
#[cfg(feature = "monitoring")]
pub use tradersdk_monitoring as monitoring;

/// Proxy rotation with pauses, and requests on a schedule. Feature `proxy`.
///
/// ```
/// use std::time::Duration;
/// use tradersdk::proxy::ProxyManager;
///
/// let pool = ["http:10.0.0.1:8080:user:pass:enabled", "http:10.0.0.2:8080:user:pass:enabled"];
/// let mut proxies = ProxyManager::new(pool.map(String::from).to_vec(), Duration::from_secs(5), false);
/// // The first one rests for 5 seconds, so the second request goes through the other.
/// assert_ne!(proxies.get_next_proxy(), proxies.get_next_proxy());
/// ```
#[cfg(feature = "proxy")]
pub use tradersdk_proxy as proxy;

/// Keeps the connections of adapters open. Feature `warming`.
///
/// ```
/// use std::{sync::Arc, time::Duration};
/// use tradersdk::exchange::Exchange;
/// use tradersdk::warming::{Warmer, KEEP_ALIVE};
///
/// # fn keep(exchange: Arc<dyn Exchange>) {
/// let warmer = Warmer::new(Duration::from_secs(5)).exchange("bybit", exchange);
/// // The pings stop when this value is dropped.
/// let _warm = warmer.keep_alive(KEEP_ALIVE);
/// # }
/// ```
#[cfg(feature = "warming")]
pub use tradersdk_warming as warming;

/// Prelude module for convenient imports.
pub mod prelude {
    pub use crate::exchanges::{create_trader, ExchangeCredentials, ExchangeError, ExchangeTrader};
    pub use crate::models::*;
    pub use tradersdk_core::utils::timestamp_ms;
}

// Re-export main types at crate root
pub use exchanges::{
    create_exchange, create_market_stream, create_trader, ExchangeCredentials, ExchangeTrader,
};
pub use models::{
    AccountBalance, MarketType, OrderInfo, OrderResult, OrderSide, OrderStatus, OrderType,
    Orderbook, TickerInfo,
};
pub use tradersdk_core::{
    exchange, Credentials, ErrorKind, ExchangeError, ExchangeResult, MarketDataStream, Secret,
    Symbol, SymbolError,
};
