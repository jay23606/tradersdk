//! Exchange provider registry for tradersdk.
//!
//! Single import point for all exchange adapters. Provides:
//! - `ExchangeCredentials` for API authentication
//! - `create_exchange()`, the factory for the [`Exchange`](exchange::Exchange) interface
//! - `create_trader()`, the factory for the old `ExchangeTrader` interface
//! - `supported_exchanges()` to list available exchanges
//! - Feature-gated re-exports of individual exchange crates

// Re-export core crate and its public API
pub use tradersdk_core;
pub use tradersdk_core::ExchangeError;
pub use tradersdk_core::ExchangeTrader;
pub use tradersdk_core::{exchange, Credentials, ErrorKind, ExchangeResult, Secret};

// Feature-gated exchange crate re-exports
#[cfg(feature = "bybit")]
pub use tradersdk_bybit as bybit;

#[cfg(feature = "bingx")]
pub use tradersdk_bingx as bingx;

#[cfg(feature = "binance")]
pub use tradersdk_binance as binance;

#[cfg(feature = "gate")]
pub use tradersdk_gate as gate;

#[cfg(feature = "okx")]
pub use tradersdk_okx as okx;

#[cfg(feature = "bitget")]
pub use tradersdk_bitget as bitget;

#[cfg(feature = "mexc")]
pub use tradersdk_mexc as mexc;

#[cfg(feature = "hyperliquid")]
pub use tradersdk_hyperliquid as hyperliquid;

#[cfg(feature = "kraken")]
pub use tradersdk_kraken as kraken;

#[cfg(feature = "kucoin")]
pub use tradersdk_kucoin as kucoin;

#[cfg(feature = "deribit")]
pub use tradersdk_deribit as deribit;

#[cfg(feature = "phemex")]
pub use tradersdk_phemex as phemex;

#[cfg(feature = "upbit")]
pub use tradersdk_upbit as upbit;

#[cfg(feature = "whitebit")]
pub use tradersdk_whitebit as whitebit;

#[cfg(feature = "bithumb")]
pub use tradersdk_bithumb as bithumb;

#[cfg(feature = "cryptocom")]
pub use tradersdk_cryptocom as cryptocom;

#[cfg(feature = "gemini")]
pub use tradersdk_gemini as gemini;

#[cfg(feature = "bitflyer")]
pub use tradersdk_bitflyer as bitflyer;

#[cfg(feature = "xt")]
pub use tradersdk_xt as xt;

#[cfg(feature = "htx")]
pub use tradersdk_htx as htx;

#[cfg(feature = "bitfinex")]
pub use tradersdk_bitfinex as bitfinex;

#[cfg(feature = "lbank")]
pub use tradersdk_lbank as lbank;

#[cfg(feature = "weex")]
pub use tradersdk_weex as weex;

#[cfg(feature = "ourbit")]
pub use tradersdk_ourbit as ourbit;

use anyhow::Result;
use std::sync::Arc;
use tradersdk_core::exchange::{Exchange, ExchangeConfig};
use tradersdk_core::models::MarketType;

/// Exchange credentials for API authentication. `Debug` hides the key, the
/// secret and the passphrase.
#[derive(Clone)]
pub struct ExchangeCredentials {
    /// API key.
    pub api_key: String,
    /// API secret.
    pub api_secret: String,
    /// Passphrase (required for some exchanges like OKX, Bitget).
    pub passphrase: Option<String>,
    /// Whether to use testnet.
    pub testnet: bool,
}

impl std::fmt::Debug for ExchangeCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExchangeCredentials")
            .field("has_api_key", &!self.api_key.is_empty())
            .field("has_passphrase", &self.passphrase.is_some())
            .field("testnet", &self.testnet)
            .finish_non_exhaustive()
    }
}

impl ExchangeCredentials {
    /// Create new credentials.
    pub fn new(api_key: &str, api_secret: &str) -> Self {
        Self {
            api_key: api_key.to_string(),
            api_secret: api_secret.to_string(),
            passphrase: None,
            testnet: false,
        }
    }

    /// Set passphrase.
    pub fn with_passphrase(mut self, passphrase: &str) -> Self {
        self.passphrase = Some(passphrase.to_string());
        self
    }

    /// Enable testnet.
    pub fn with_testnet(mut self, testnet: bool) -> Self {
        self.testnet = testnet;
        self
    }
}

/// Connect to an exchange through the [`Exchange`] interface. Public calls need no
/// credentials.
///
/// # Errors
///
/// [`ErrorKind::Unsupported`] for an unknown name, for an exchange whose feature
/// is off, and for a test account where the exchange has no test environment.
pub fn create_exchange(name: &str, config: ExchangeConfig) -> ExchangeResult<Arc<dyn Exchange>> {
    let name = name.to_lowercase();
    match name.as_str() {
        #[cfg(feature = "bybit")]
        "bybit" => Ok(Arc::new(bybit::BybitTrader::with_config(config)?)),
        #[cfg(feature = "htx")]
        "htx" => Ok(Arc::new(htx::HtxTrader::with_config(config)?)),
        #[cfg(feature = "gate")]
        "gate" => Ok(Arc::new(gate::GateTrader::with_config(config)?)),
        #[cfg(feature = "binance")]
        "binance" => Ok(Arc::new(binance::BinanceTrader::with_config(config)?)),

        #[cfg(feature = "bitget")]
        "bitget" => Ok(Arc::new(bitget::BitgetTrader::with_config(config)?)),

        #[cfg(feature = "kucoin")]
        "kucoin" => Ok(Arc::new(kucoin::KucoinTrader::with_config(config)?)),

        #[cfg(feature = "okx")]
        "okx" => Ok(Arc::new(okx::OkxTrader::with_config(config)?)),

        #[cfg(feature = "hyperliquid")]
        "hyperliquid" => Ok(Arc::new(hyperliquid::HyperliquidTrader::with_config(
            config,
        )?)),

        #[cfg(feature = "mexc")]
        "mexc" => Ok(Arc::new(mexc::MexcTrader::with_config(config)?)),

        #[cfg(feature = "phemex")]
        "phemex" => Ok(Arc::new(phemex::PhemexTrader::with_config(config)?)),

        #[cfg(feature = "upbit")]
        "upbit" => Ok(Arc::new(upbit::UpbitTrader::with_config(config)?)),

        #[cfg(feature = "whitebit")]
        "whitebit" => Ok(Arc::new(whitebit::WhitebitTrader::with_config(config)?)),

        #[cfg(feature = "bithumb")]
        "bithumb" => Ok(Arc::new(bithumb::BithumbTrader::with_config(config)?)),

        #[cfg(feature = "cryptocom")]
        "cryptocom" => Ok(Arc::new(cryptocom::CryptocomTrader::with_config(config)?)),

        #[cfg(feature = "gemini")]
        "gemini" => Ok(Arc::new(gemini::GeminiTrader::with_config(config)?)),

        #[cfg(feature = "bitflyer")]
        "bitflyer" => Ok(Arc::new(bitflyer::BitflyerTrader::with_config(config)?)),

        #[cfg(feature = "kraken")]
        "kraken" => Ok(Arc::new(kraken::KrakenTrader::with_config(config)?)),

        #[cfg(feature = "bitfinex")]
        "bitfinex" => Ok(Arc::new(bitfinex::BitfinexTrader::with_config(config)?)),

        #[cfg(feature = "bingx")]
        "bingx" => Ok(Arc::new(bingx::BingxTrader::with_config(config)?)),

        #[cfg(feature = "deribit")]
        "deribit" => Ok(Arc::new(deribit::DeribitTrader::with_config(config)?)),

        #[cfg(feature = "lbank")]
        "lbank" => Ok(Arc::new(lbank::LbankTrader::with_config(config)?)),

        #[cfg(feature = "weex")]
        "weex" => Ok(Arc::new(weex::WeexTrader::with_config(config)?)),

        #[cfg(feature = "ourbit")]
        "ourbit" => Ok(Arc::new(ourbit::OurbitTrader::with_config(config)?)),

        #[cfg(feature = "xt")]
        "xt" => Ok(Arc::new(xt::XtTrader::with_config(config)?)),

        name => {
            let message = format!("no exchange with the name {name:?}, or its feature is off");
            Err(ExchangeError::unsupported("tradersdk", message))
        }
    }
}

/// Whether the adapter sends its requests to a test environment when asked to.
fn has_test_environment(exchange: &str, market_type: MarketType) -> bool {
    match exchange {
        // Bitfinex has its test pairs on the same hosts, only those are listed then.
        "binance" | "bitget" | "bybit" | "gate" | "okx" | "deribit" | "hyperliquid" | "phemex"
        | "bitfinex" | "cryptocom" | "gemini" => true,
        "bingx" | "weex" => market_type == MarketType::Swap,
        _ => false,
    }
}

/// What the credentials of a trader ask for, for the adapters that are created
/// from a configuration only.
#[allow(dead_code)]
fn config_of(credentials: &ExchangeCredentials, market_type: MarketType) -> ExchangeConfig {
    let config = ExchangeConfig::new(market_type).testnet(credentials.testnet);
    if credentials.api_key.is_empty() || credentials.api_secret.is_empty() {
        return config;
    }
    config.credentials(Credentials::new(
        credentials.api_key.as_str(),
        credentials.api_secret.as_str(),
    ))
}

/// Create a trader instance for the specified exchange.
///
/// # Errors
///
/// [`ErrorKind::Unsupported`](tradersdk_core::ErrorKind::Unsupported) when
/// `credentials.testnet` is set and the adapter has no test environment for
/// this market. An order meant for a test must never reach the real market.
pub fn create_trader(
    exchange: &str,
    credentials: ExchangeCredentials,
    market_type: MarketType,
) -> Result<Arc<dyn ExchangeTrader>> {
    let exchange = exchange.to_lowercase();
    let known = supported_exchanges()
        .into_iter()
        .find(|name| *name == exchange);
    if let Some(name) =
        known.filter(|name| credentials.testnet && !has_test_environment(name, market_type))
    {
        let message = format!("no test environment for {market_type}");
        return Err(ExchangeError::unsupported(name, message).into());
    }
    match exchange.as_str() {
        #[cfg(feature = "bybit")]
        "bybit" => Ok(Arc::new(bybit::BybitTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "bingx")]
        "bingx" => Ok(Arc::new(bingx::BingxTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "binance")]
        "binance" => Ok(Arc::new(binance::BinanceTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "gate")]
        "gate" => Ok(Arc::new(gate::GateTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "okx")]
        "okx" => Ok(Arc::new(okx::OkxTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.passphrase.as_deref(),
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "bitget")]
        "bitget" => Ok(Arc::new(bitget::BitgetTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.passphrase.as_deref(),
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "mexc")]
        "mexc" => Ok(Arc::new(mexc::MexcTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "hyperliquid")]
        "hyperliquid" => Ok(Arc::new(hyperliquid::HyperliquidTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "kraken")]
        "kraken" => Ok(Arc::new(kraken::KrakenTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "kucoin")]
        "kucoin" => Ok(Arc::new(kucoin::KucoinTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.passphrase.as_deref(),
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "deribit")]
        "deribit" => Ok(Arc::new(deribit::DeribitTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "phemex")]
        "phemex" => Ok(Arc::new(phemex::PhemexTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "xt")]
        "xt" => Ok(Arc::new(xt::XtTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "htx")]
        "htx" => Ok(Arc::new(htx::HtxTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "bitfinex")]
        "bitfinex" => Ok(Arc::new(bitfinex::BitfinexTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "lbank")]
        "lbank" => Ok(Arc::new(lbank::LbankTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "weex")]
        "weex" => Ok(Arc::new(weex::WeexTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.passphrase.as_deref(),
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "ourbit")]
        "ourbit" => Ok(Arc::new(ourbit::OurbitTrader::new(
            &credentials.api_key,
            &credentials.api_secret,
            credentials.testnet,
            market_type,
        ))),

        #[cfg(feature = "upbit")]
        "upbit" => {
            let config = config_of(&credentials, market_type);
            Ok(Arc::new(upbit::UpbitTrader::with_config(config)?))
        }

        #[cfg(feature = "whitebit")]
        "whitebit" => {
            let config = config_of(&credentials, market_type);
            Ok(Arc::new(whitebit::WhitebitTrader::with_config(config)?))
        }

        #[cfg(feature = "bithumb")]
        "bithumb" => {
            let config = config_of(&credentials, market_type);
            Ok(Arc::new(bithumb::BithumbTrader::with_config(config)?))
        }

        #[cfg(feature = "cryptocom")]
        "cryptocom" => {
            let config = config_of(&credentials, market_type);
            Ok(Arc::new(cryptocom::CryptocomTrader::with_config(config)?))
        }

        #[cfg(feature = "gemini")]
        "gemini" => {
            let config = config_of(&credentials, market_type);
            Ok(Arc::new(gemini::GeminiTrader::with_config(config)?))
        }

        #[cfg(feature = "bitflyer")]
        "bitflyer" => {
            let config = config_of(&credentials, market_type);
            Ok(Arc::new(bitflyer::BitflyerTrader::with_config(config)?))
        }

        _ => Err(anyhow::anyhow!("Unsupported exchange: {}", exchange)),
    }
}

/// Get list of supported exchanges.
#[allow(clippy::vec_init_then_push)] // each push is behind its own #[cfg]
pub fn supported_exchanges() -> Vec<&'static str> {
    let mut exchanges = Vec::new();

    #[cfg(feature = "bybit")]
    exchanges.push("bybit");

    #[cfg(feature = "bingx")]
    exchanges.push("bingx");

    #[cfg(feature = "binance")]
    exchanges.push("binance");

    #[cfg(feature = "gate")]
    exchanges.push("gate");

    #[cfg(feature = "okx")]
    exchanges.push("okx");

    #[cfg(feature = "bitget")]
    exchanges.push("bitget");

    #[cfg(feature = "mexc")]
    exchanges.push("mexc");

    #[cfg(feature = "hyperliquid")]
    exchanges.push("hyperliquid");

    #[cfg(feature = "kraken")]
    exchanges.push("kraken");

    #[cfg(feature = "kucoin")]
    exchanges.push("kucoin");

    #[cfg(feature = "deribit")]
    exchanges.push("deribit");

    #[cfg(feature = "phemex")]
    exchanges.push("phemex");

    #[cfg(feature = "xt")]
    exchanges.push("xt");

    #[cfg(feature = "htx")]
    exchanges.push("htx");

    #[cfg(feature = "bitfinex")]
    exchanges.push("bitfinex");

    #[cfg(feature = "lbank")]
    exchanges.push("lbank");

    #[cfg(feature = "weex")]
    exchanges.push("weex");

    #[cfg(feature = "ourbit")]
    exchanges.push("ourbit");

    #[cfg(feature = "upbit")]
    exchanges.push("upbit");

    #[cfg(feature = "whitebit")]
    exchanges.push("whitebit");

    #[cfg(feature = "bithumb")]
    exchanges.push("bithumb");

    #[cfg(feature = "cryptocom")]
    exchanges.push("cryptocom");

    #[cfg(feature = "gemini")]
    exchanges.push("gemini");

    #[cfg(feature = "bitflyer")]
    exchanges.push("bitflyer");

    exchanges
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_hides_the_credentials() {
        let credentials = ExchangeCredentials::new("AAAA-key", "BBBB-secret")
            .with_passphrase("CCCC-pass")
            .with_testnet(true);
        let text = format!("{credentials:?}");
        assert!(text.contains("testnet: true"), "{text}");
        for secret in ["AAAA", "BBBB", "CCCC"] {
            assert!(!text.contains(secret), "{text}");
        }
    }

    fn markets_of(name: &str) -> &'static [MarketType] {
        match name {
            "upbit" | "bithumb" => &[MarketType::Spot],
            _ => &[MarketType::Spot, MarketType::Swap],
        }
    }

    #[test]
    fn exchanges_are_created_by_name() {
        let create = |name: &str| create_exchange(name, ExchangeConfig::new(MarketType::Swap));
        for name in supported_exchanges() {
            let exchange = create_exchange(name, ExchangeConfig::new(markets_of(name)[0]))
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(exchange.name(), name);
        }
        #[cfg(feature = "bybit")]
        assert!(create("Bybit").is_ok());
        #[cfg(feature = "upbit")]
        assert_eq!(
            create("upbit").err().unwrap().kind(),
            ErrorKind::Unsupported
        );
        let error = create("nowhere").err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert!(error.message().contains("nowhere"), "{error}");
    }

    #[test]
    fn a_test_account_never_reaches_the_live_market() {
        use tradersdk_core::ErrorKind;
        let mut refused = Vec::new();
        for name in supported_exchanges() {
            for &market in markets_of(name) {
                let credentials = ExchangeCredentials::new("key", "secret").with_passphrase("p");
                assert!(create_trader(name, credentials.clone(), market).is_ok());
                let Err(error) = create_trader(name, credentials.with_testnet(true), market) else {
                    continue;
                };
                let error = error.downcast_ref::<ExchangeError>().unwrap();
                assert_eq!(error.kind(), ErrorKind::Unsupported);
                refused.push((name, market));
            }
        }
        #[cfg(feature = "upbit")]
        assert!(refused.contains(&("upbit", MarketType::Spot)));
        for name in [
            "kucoin", "mexc", "htx", "lbank", "xt", "ourbit", "whitebit", "bitflyer",
        ] {
            if supported_exchanges().contains(&name) {
                assert!(refused.contains(&(name, MarketType::Swap)), "{name}");
            }
        }
    }
}
