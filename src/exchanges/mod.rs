//! Exchange adapters for cryptocurrency trading.
//!
//! Re-exports from `tradersdk-providers` for backward compatibility.

pub use tradersdk_providers::ExchangeError;
pub use tradersdk_providers::ExchangeTrader;
pub use tradersdk_providers::{
    create_exchange, create_market_stream, create_trader, supported_exchanges, ExchangeCredentials,
};

// One module for each exchange, behind the feature of the same name.
#[cfg(feature = "bybit")]
pub use tradersdk_providers::bybit;

#[cfg(feature = "bingx")]
pub use tradersdk_providers::bingx;

#[cfg(feature = "binance")]
pub use tradersdk_providers::binance;

#[cfg(feature = "gate")]
pub use tradersdk_providers::gate;

#[cfg(feature = "okx")]
pub use tradersdk_providers::okx;

#[cfg(feature = "bitget")]
pub use tradersdk_providers::bitget;

#[cfg(feature = "mexc")]
pub use tradersdk_providers::mexc;

#[cfg(feature = "hyperliquid")]
pub use tradersdk_providers::hyperliquid;

#[cfg(feature = "kraken")]
pub use tradersdk_providers::kraken;

#[cfg(feature = "kucoin")]
pub use tradersdk_providers::kucoin;

#[cfg(feature = "deribit")]
pub use tradersdk_providers::deribit;

#[cfg(feature = "phemex")]
pub use tradersdk_providers::phemex;

#[cfg(feature = "upbit")]
pub use tradersdk_providers::upbit;

#[cfg(feature = "whitebit")]
pub use tradersdk_providers::whitebit;

#[cfg(feature = "bithumb")]
pub use tradersdk_providers::bithumb;

#[cfg(feature = "cryptocom")]
pub use tradersdk_providers::cryptocom;

#[cfg(feature = "gemini")]
pub use tradersdk_providers::gemini;

#[cfg(feature = "bitflyer")]
pub use tradersdk_providers::bitflyer;

#[cfg(feature = "xt")]
pub use tradersdk_providers::xt;

#[cfg(feature = "htx")]
pub use tradersdk_providers::htx;

#[cfg(feature = "bitfinex")]
pub use tradersdk_providers::bitfinex;

#[cfg(feature = "lbank")]
pub use tradersdk_providers::lbank;

#[cfg(feature = "weex")]
pub use tradersdk_providers::weex;

#[cfg(feature = "ourbit")]
pub use tradersdk_providers::ourbit;
