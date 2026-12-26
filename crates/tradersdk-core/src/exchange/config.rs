//! How an adapter is set up: market, credentials, test environment, hosts.

use crate::error::{ExchangeError, ExchangeResult};
use crate::models::MarketType;
use crate::secret::{Credentials, Secret};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use super::InstrumentCache;

/// Settings of one adapter instance.
///
/// Adapters and market streams made from clones of one config share the list
/// of instruments, so it is loaded once for all of them. Every exchange, market,
/// environment and host has a list of its own: one config serves them all.
///
/// ```
/// use tradersdk_core::exchange::ExchangeConfig;
/// use tradersdk_core::models::MarketType;
/// use tradersdk_core::secret::Credentials;
///
/// let config = ExchangeConfig::new(MarketType::Swap)
///     .credentials(Credentials::new("key", "secret"))
///     .testnet(true);
/// assert!(config.testnet);
/// ```
///
/// Two accounts with one list of instruments:
///
/// ```
/// # use tradersdk_core::exchange::ExchangeConfig;
/// # use tradersdk_core::models::MarketType;
/// # use tradersdk_core::secret::Credentials;
/// let market = ExchangeConfig::new(MarketType::Swap);
/// let first = market.clone().credentials(Credentials::new("key", "secret"));
/// let second = market.clone().credentials(Credentials::new("other", "secret"));
/// ```
#[derive(Debug, Clone)]
pub struct ExchangeConfig {
    /// Spot or perpetual swaps.
    pub market_type: MarketType,
    /// API key. Public calls work without one.
    pub credentials: Option<Credentials>,
    /// Use the test environment. An adapter without one refuses to start.
    pub testnet: bool,
    /// Scheme and host to use instead of the REST host of the exchange.
    pub http_host: Option<String>,
    /// Scheme and host to use instead of the WebSocket host of the exchange.
    pub ws_host: Option<String>,
    /// Broker for whom the exchange counts the orders of this account. Only
    /// KuCoin reads it.
    pub partner: Option<Partner>,
    lists: Lists,
}

/// A broker of an exchange, as the exchange has registered it.
///
/// It places no orders and opens no account: the orders of an account are only
/// counted for it. A broker with an id for each market gives each market a
/// config of its own.
///
/// ```
/// use tradersdk_core::exchange::{ExchangeConfig, Partner};
/// use tradersdk_core::models::MarketType;
///
/// let partner = Partner::new("goodbroker", "goodbrokerND", "broker-key");
/// let config = ExchangeConfig::new(MarketType::Spot).partner(partner);
/// assert!(!format!("{config:?}").contains("broker-key"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partner {
    /// Id of the partner.
    pub id: String,
    /// Name of the broker.
    pub name: String,
    /// Key of the broker, which signs the id. It is not the key of an account.
    pub key: Secret,
}

impl Partner {
    /// The three values that the exchange gave to the broker.
    pub fn new(id: impl Into<String>, name: impl Into<String>, key: impl Into<Secret>) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            key: key.into(),
        }
    }
}

/// The lists of instruments of a config and its clones.
#[derive(Clone, Default)]
struct Lists(Arc<Mutex<HashMap<ListOf, Arc<InstrumentCache>>>>);

/// What a list of instruments belongs to.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ListOf {
    exchange: &'static str,
    market_type: MarketType,
    testnet: bool,
    http_host: Option<String>,
}

impl std::fmt::Debug for Lists {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let lists = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        f.debug_set().entries(lists.keys()).finish()
    }
}

impl ExchangeConfig {
    /// Settings for public data of one market.
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            credentials: None,
            testnet: false,
            http_host: None,
            ws_host: None,
            partner: None,
            lists: Lists::default(),
        }
    }

    /// Set the API key.
    pub fn credentials(mut self, credentials: Credentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Use the test environment.
    pub fn testnet(mut self, testnet: bool) -> Self {
        self.testnet = testnet;
        self
    }

    /// Send REST requests to another host, for example `http://127.0.0.1:8080`.
    pub fn http_host(mut self, host: impl Into<String>) -> Self {
        self.http_host = Some(host.into());
        self
    }

    /// Open WebSockets on another host, for example `ws://127.0.0.1:8081`.
    pub fn ws_host(mut self, host: impl Into<String>) -> Self {
        self.ws_host = Some(host.into());
        self
    }

    /// Have the orders counted for a broker, where the adapter supports it.
    pub fn partner(mut self, partner: Partner) -> Self {
        self.partner = Some(partner);
        self
    }

    /// Where an adapter of `exchange` with these settings keeps its list of
    /// instruments: the same place for every clone of this config, and another
    /// one for another market, environment or host.
    pub fn instrument_cache(&self, exchange: &'static str) -> Arc<InstrumentCache> {
        let list = ListOf {
            exchange,
            market_type: self.market_type,
            testnet: self.testnet,
            http_host: self
                .http_host
                .as_ref()
                .map(|host| host.trim_end_matches('/').to_owned()),
        };
        let mut lists = self.lists.0.lock().unwrap_or_else(PoisonError::into_inner);
        lists.entry(list).or_default().clone()
    }

    /// Choose between the live and the test value.
    ///
    /// Without a test value a testnet config fails: orders meant for a test
    /// must never reach the real market.
    pub fn choose<T>(&self, exchange: &'static str, live: T, test: Option<T>) -> ExchangeResult<T> {
        if !self.testnet {
            return Ok(live);
        }
        test.ok_or_else(|| {
            ExchangeError::unsupported(exchange, "this market has no test environment")
        })
    }

    /// The REST address to use: `url`, or its path on the replacement host.
    pub fn http_url(&self, url: &str) -> String {
        replace_host(url, self.http_host.as_deref())
    }

    /// The WebSocket address to use: `url`, or its path on the replacement host.
    pub fn ws_url(&self, url: &str) -> String {
        replace_host(url, self.ws_host.as_deref())
    }

    /// The credentials, or an [`ErrorKind::Authentication`](crate::error::ErrorKind::Authentication) error.
    pub fn require_credentials(&self, exchange: &'static str) -> ExchangeResult<&Credentials> {
        let missing = || ExchangeError::no_credentials(exchange);
        self.credentials.as_ref().ok_or_else(missing)
    }
}

fn replace_host(url: &str, host: Option<&str>) -> String {
    let Some(host) = host else {
        return url.to_string();
    };
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let path = rest.find(['/', '?']).map_or("", |start| &rest[start..]);
    format!("{}{path}", host.trim_end_matches('/'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;

    #[test]
    fn replacement_host_keeps_the_path() {
        let config = ExchangeConfig::new(MarketType::Spot).http_host("http://127.0.0.1:9/");
        assert_eq!(
            config.http_url("https://api.example.com/v5/order?a=1"),
            "http://127.0.0.1:9/v5/order?a=1"
        );
        assert_eq!(
            config.http_url("https://api.example.com"),
            "http://127.0.0.1:9"
        );
        assert_eq!(
            config.ws_url("wss://ws.example.com/v5"),
            "wss://ws.example.com/v5"
        );
    }

    #[test]
    fn clones_share_a_list_of_instruments() {
        let config = ExchangeConfig::new(MarketType::Swap);
        let list = config.instrument_cache("bybit");
        let shared = |other: &ExchangeConfig, exchange: &'static str| {
            Arc::ptr_eq(&list, &other.instrument_cache(exchange))
        };
        let account = config.clone().credentials(Credentials::new("a", "b"));
        assert!(shared(&account, "bybit"));
        assert!(shared(&config.clone().ws_host("ws://127.0.0.1:9"), "bybit"));

        assert!(!shared(&config, "okx"));
        assert!(!shared(&config.clone().testnet(true), "bybit"));
        assert!(!shared(
            &config.clone().http_host("http://127.0.0.1:9"),
            "bybit"
        ));
        let mut spot = config.clone();
        spot.market_type = MarketType::Spot;
        assert!(!shared(&spot, "bybit"));
        assert!(!shared(&ExchangeConfig::new(MarketType::Swap), "bybit"));

        let host = config.clone().http_host("http://127.0.0.1:9");
        let slash = config.http_host("http://127.0.0.1:9/");
        assert!(Arc::ptr_eq(
            &host.instrument_cache("bybit"),
            &slash.instrument_cache("bybit")
        ));
    }

    #[test]
    fn testnet_without_a_test_host_is_refused() {
        let config = ExchangeConfig::new(MarketType::Spot).testnet(true);
        let error = config.choose("lbank", "live", None).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(
            config.choose("bybit", "live", Some("test")).unwrap(),
            "test"
        );
    }
}
