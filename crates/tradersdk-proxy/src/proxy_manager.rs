//! Proxy rotation: every proxy rests after a request.

use std::collections::HashMap;
use std::time::Duration;

use rand::seq::SliceRandom;
use serde::Serialize;
use tokio::time::Instant;
use tracing::{debug, info};

/// Special marker for direct connection (no proxy).
pub const HOST_CONNECTION: &str = "HOST";

/// Statistics about the proxy pool.
#[derive(Debug, Clone, Serialize)]
pub struct ProxyStats {
    pub total_proxies: usize,
    pub available_proxies: usize,
    pub on_cooldown: usize,
    pub cooldown_us: u64,
}

/// Manages proxy rotation with cooldown timing.
///
/// Proxies are filtered on creation: a proxy string is included if it contains
/// `:enabled` **or** does NOT contain `:disabled`.
///
/// When [`get_next_proxy`](ProxyManager::get_next_proxy) is called the manager
/// picks a random proxy whose cooldown has elapsed. If every proxy is still on
/// cooldown the least-recently-used proxy is returned instead.
pub struct ProxyManager {
    proxies: Vec<String>,
    /// When a proxy was given out. A proxy that was not used yet is absent.
    last_used: HashMap<String, Instant>,
    cooldown: Duration,
}

impl ProxyManager {
    /// Create a new `ProxyManager`.
    ///
    /// * `proxies` -- raw proxy strings (format `"protocol:host:port:user:pass:status"`).
    /// * `cooldown` -- the shortest time between uses of the same proxy.
    /// * `enable_host` -- if `true`, [`HOST_CONNECTION`] is appended to the pool.
    pub fn new(proxies: Vec<String>, cooldown: Duration, enable_host: bool) -> Self {
        let mut filtered: Vec<String> = proxies
            .into_iter()
            .filter(|p| p.contains(":enabled") || !p.contains(":disabled"))
            .collect();
        let proxy_count = filtered.len();
        if enable_host {
            filtered.push(HOST_CONNECTION.to_string());
        }
        info!(
            proxies = proxy_count,
            enable_host,
            ?cooldown,
            "proxy pool ready"
        );

        Self {
            proxies: filtered,
            last_used: HashMap::new(),
            cooldown,
        }
    }

    /// Get the next available proxy.
    ///
    /// Picks a random proxy whose cooldown has elapsed.  If all proxies are on
    /// cooldown the least-recently-used one is returned (LRU fallback).
    ///
    /// Returns `None` only when the pool is empty.
    pub fn get_next_proxy(&mut self) -> Option<String> {
        let now = Instant::now();
        let rested: Vec<&String> = self.rested(now).collect();
        let selected = match rested.choose(&mut rand::thread_rng()) {
            Some(proxy) => (*proxy).clone(),
            None => {
                let oldest = self.proxies.iter().min_by_key(|p| self.last_used.get(*p))?;
                debug!(
                    proxy = %Self::get_proxy_info(oldest),
                    "all proxies are on cooldown, using the one that rested longest"
                );
                oldest.clone()
            }
        };
        self.last_used.insert(selected.clone(), now);
        Some(selected)
    }

    /// Get a displayable summary of a proxy string, without its login and
    /// password.
    ///
    /// For `"protocol:host:port:user:pass:status"` it is
    /// `"protocol:host:port:status"`, for a URL `"protocol://host:port"`, for
    /// anything else `"host:port"`. For [`HOST_CONNECTION`] the string `"HOST"`
    /// is returned.
    pub fn get_proxy_info(proxy_str: &str) -> String {
        let url = proxy_str
            .split_once("://")
            .filter(|(protocol, _)| !protocol.contains(':'));
        let is_port = |text: &str| text.parse::<u16>().is_ok();
        let parts: Vec<&str> = proxy_str.split(':').collect();
        if let (None, [protocol, host, port, rest @ ..]) = (url, parts.as_slice()) {
            let login_first = protocol.contains('@') || host.contains('@');
            if is_port(port) && !is_port(host) && !login_first {
                let status = match rest.last() {
                    Some(status @ (&"enabled" | &"disabled")) => status,
                    _ => "unknown",
                };
                return format!("{protocol}:{host}:{port}:{status}");
            }
        }
        let (protocol, address) = match url {
            Some((protocol, address)) => (format!("{protocol}://"), address),
            None => (String::new(), proxy_str),
        };
        let address = address.rsplit_once('@').map_or(address, |(_, host)| host);
        let address: Vec<&str> = address.split(':').take(2).collect();
        format!("{protocol}{}", address.join(":"))
    }

    /// Return pool statistics.
    pub fn stats(&self) -> ProxyStats {
        let available_proxies = self.rested(Instant::now()).count();
        ProxyStats {
            total_proxies: self.proxies.len(),
            available_proxies,
            on_cooldown: self.proxies.len() - available_proxies,
            cooldown_us: u64::try_from(self.cooldown.as_micros()).unwrap_or(u64::MAX),
        }
    }

    /// Check whether a specific proxy is available (not on cooldown and present
    /// in the pool).
    pub fn is_available(&self, proxy: &str) -> bool {
        self.rested(Instant::now()).any(|p| p == proxy)
    }

    /// Return all proxies whose cooldown has elapsed.
    pub fn available_proxies(&self) -> Vec<String> {
        self.rested(Instant::now()).cloned().collect()
    }

    /// Reset all cooldowns.
    pub fn reset_cooldowns(&mut self) {
        self.last_used.clear();
        info!("All proxy cooldowns reset");
    }

    /// Number of proxies in the pool (including HOST if enabled).
    pub fn len(&self) -> usize {
        self.proxies.len()
    }

    /// Returns `true` when the pool is empty.
    pub fn is_empty(&self) -> bool {
        self.proxies.is_empty()
    }

    /// Proxies whose cooldown is over at `now`.
    fn rested(&self, now: Instant) -> impl Iterator<Item = &String> {
        self.proxies.iter().filter(move |proxy| {
            let last = self.last_used.get(*proxy);
            last.is_none_or(|last| now.duration_since(*last) >= self.cooldown)
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    fn sample_proxies() -> Vec<String> {
        vec![
            "http:1.2.3.4:8080:user:pass:enabled".to_string(),
            "socks5:5.6.7.8:1080:user:pass:enabled".to_string(),
            "http:9.10.11.12:3128:user:pass:disabled".to_string(),
        ]
    }

    #[test]
    fn test_creation_filters_disabled() {
        let pm = ProxyManager::new(sample_proxies(), SECOND, false);
        // The `:disabled` proxy must be excluded.
        assert_eq!(pm.len(), 2);
    }

    #[test]
    fn test_creation_with_host() {
        let pm = ProxyManager::new(sample_proxies(), SECOND, true);
        // 2 enabled proxies + HOST
        assert_eq!(pm.len(), 3);
        assert!(pm.proxies.contains(&HOST_CONNECTION.to_string()));
    }

    #[test]
    fn test_get_next_proxy_returns_some() {
        let mut pm = ProxyManager::new(sample_proxies(), Duration::ZERO, false);
        let proxy = pm.get_next_proxy();
        assert!(proxy.is_some());
    }

    #[test]
    fn test_get_next_proxy_empty_pool() {
        let mut pm = ProxyManager::new(vec![], Duration::ZERO, false);
        assert!(pm.get_next_proxy().is_none());
    }

    #[test]
    fn test_cooldown_puts_proxy_on_cooldown() {
        // Use a very long cooldown so the proxy stays on cooldown.
        let mut pm = ProxyManager::new(
            vec!["http:1.2.3.4:8080:user:pass:enabled".to_string()],
            SECOND * 60,
            false,
        );
        let proxy = pm.get_next_proxy().unwrap();
        // The single proxy should now be on cooldown.
        assert!(!pm.is_available(&proxy));
    }

    #[test]
    fn test_fallback_to_lru_when_all_on_cooldown() {
        let mut pm = ProxyManager::new(
            vec![
                "http:a:1:u:p:enabled".to_string(),
                "http:b:2:u:p:enabled".to_string(),
            ],
            SECOND * 60,
            false,
        );

        // The times are set by hand: get_next_proxy() picks at random.
        let now = Instant::now();
        pm.last_used
            .insert("http:a:1:u:p:enabled".to_string(), now - SECOND);
        pm.last_used.insert("http:b:2:u:p:enabled".to_string(), now);

        // Both are on cooldown, so the fallback returns the older one.
        let fallback = pm.get_next_proxy().unwrap();
        assert_eq!(fallback, "http:a:1:u:p:enabled");
    }

    #[test]
    fn test_stats() {
        let pm = ProxyManager::new(sample_proxies(), SECOND, false);
        let stats = pm.stats();
        assert_eq!(stats.total_proxies, 2);
        assert_eq!(stats.available_proxies, 2);
        assert_eq!(stats.on_cooldown, 0);
        assert_eq!(stats.cooldown_us, 1_000_000);
    }

    #[test]
    fn test_reset_cooldowns() {
        let mut pm =
            ProxyManager::new(vec!["http:a:1:u:p:enabled".to_string()], SECOND * 60, false);
        let proxy = pm.get_next_proxy().unwrap();
        assert!(!pm.is_available(&proxy));
        pm.reset_cooldowns();
        assert!(pm.is_available(&proxy));
    }

    #[test]
    fn test_available_proxies() {
        let mut pm = ProxyManager::new(
            vec![
                "http:a:1:u:p:enabled".to_string(),
                "http:b:2:u:p:enabled".to_string(),
            ],
            SECOND * 60,
            false,
        );
        assert_eq!(pm.available_proxies().len(), 2);
        let _ = pm.get_next_proxy();
        assert_eq!(pm.available_proxies().len(), 1);
    }

    #[test]
    fn test_get_proxy_info_host() {
        assert_eq!(ProxyManager::get_proxy_info(HOST_CONNECTION), "HOST");
    }

    #[test]
    fn test_get_proxy_info_full_format() {
        let info = ProxyManager::get_proxy_info("http:1.2.3.4:8080:user:pass:enabled");
        assert_eq!(info, "http:1.2.3.4:8080:enabled");
    }

    #[test]
    fn test_get_proxy_info_short_format() {
        let info = ProxyManager::get_proxy_info("http:1.2.3.4:8080");
        assert_eq!(info, "http:1.2.3.4:8080:unknown");
    }

    #[test]
    fn no_way_to_write_a_proxy_shows_its_login() {
        for (proxy, shown) in [
            ("http://login:secret@1.2.3.4:8080", "http://1.2.3.4:8080"),
            ("socks5://login:sec@ret@host:1080", "socks5://host:1080"),
            ("http://1.2.3.4:8080:login:secret", "http://1.2.3.4:8080"),
            ("login:secret@1.2.3.4:8080", "1.2.3.4:8080"),
            ("login:secret@host", "host"),
            ("1.2.3.4:8080:login:secret", "1.2.3.4:8080"),
            ("1.2.3.4:8080:12345:secret", "1.2.3.4:8080"),
            ("http:host:80:login:secret", "http:host:80:unknown"),
            ("http:host:80:login:s@://t:enabled", "http:host:80:enabled"),
            ("1.2.3.4:8080", "1.2.3.4:8080"),
        ] {
            assert_eq!(ProxyManager::get_proxy_info(proxy), shown, "{proxy}");
        }
    }

    #[test]
    fn test_is_empty() {
        let pm = ProxyManager::new(vec![], Duration::ZERO, false);
        assert!(pm.is_empty());
        let pm2 = ProxyManager::new(sample_proxies(), Duration::ZERO, false);
        assert!(!pm2.is_empty());
    }

    #[test]
    fn test_proxy_filtering_enabled_keyword() {
        let proxies = vec![
            "http:a:1:u:p:enabled".to_string(),
            "http:b:2:u:p:disabled".to_string(),
            "http:c:3:u:p".to_string(), // no status -- should be included
        ];
        let pm = ProxyManager::new(proxies, Duration::ZERO, false);
        // "enabled" is included, "disabled" is excluded, no-status is included
        assert_eq!(pm.len(), 2);
    }
}
