//! How an adapter is set up: market, credentials, test environment, hosts.

use crate::error::{ErrorKind, ExchangeError, ExchangeResult};
use crate::models::MarketType;
use crate::secret::Credentials;

/// Settings of one adapter instance.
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

    /// The credentials, or an [`ErrorKind::Authentication`] error.
    pub fn require_credentials(&self, exchange: &'static str) -> ExchangeResult<&Credentials> {
        self.credentials.as_ref().ok_or_else(|| {
            ExchangeError::new(
                ErrorKind::Authentication,
                exchange,
                "this call needs an API key",
            )
        })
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
