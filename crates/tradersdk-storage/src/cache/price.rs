//! Price cache for quick access to latest prices.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tradersdk_core::utils::timestamp_us;

/// Fast price cache for trading operations.
///
/// Stores the latest price of a symbol with its time. Updates may arrive out of
/// order, from several feeds: an older one does not replace a newer one.
pub struct PriceCache {
    prices: Arc<RwLock<HashMap<String, PriceEntry>>>,
}

/// Price entry with timestamp.
#[derive(Clone, Debug, PartialEq)]
pub struct PriceEntry {
    pub price: f64,
    /// When the price was true, in microseconds since the Unix epoch.
    pub timestamp_us: i64,
}

impl PriceCache {
    /// Create a new price cache.
    pub fn new() -> Self {
        Self {
            prices: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Get the price for a symbol, however old it is. See [`Self::is_stale`].
    pub async fn get(&self, symbol: &str) -> Option<f64> {
        let prices = self.prices.read().await;
        prices.get(symbol).map(|e| e.price)
    }

    /// Get price with timestamp.
    pub async fn get_with_timestamp(&self, symbol: &str) -> Option<PriceEntry> {
        let prices = self.prices.read().await;
        prices.get(symbol).cloned()
    }

    /// Set the price for a symbol. Returns whether it was stored: a price older
    /// than the stored one, or one that is not a number, is not.
    pub async fn set(&self, symbol: &str, price: f64, timestamp_us: i64) -> bool {
        if !price.is_finite() {
            return false;
        }
        let new = PriceEntry {
            price,
            timestamp_us,
        };
        match self.prices.write().await.entry(symbol.to_string()) {
            Entry::Occupied(old) if old.get().timestamp_us > timestamp_us => return false,
            Entry::Occupied(mut old) => {
                old.insert(new);
            }
            Entry::Vacant(place) => {
                place.insert(new);
            }
        }
        true
    }

    /// Set the price for a symbol as of now, by the clock of this computer.
    pub async fn update_from_ticker(&self, symbol: &str, price: f64) -> bool {
        self.set(symbol, price, timestamp_us()).await
    }

    /// Get all symbols in cache.
    pub async fn symbols(&self) -> Vec<String> {
        let prices = self.prices.read().await;
        prices.keys().cloned().collect()
    }

    /// Clear all prices.
    pub async fn clear(&self) {
        let mut prices = self.prices.write().await;
        prices.clear();
    }

    /// Get price age in microseconds.
    pub async fn price_age_us(&self, symbol: &str) -> Option<i64> {
        let prices = self.prices.read().await;
        prices.get(symbol).map(|e| timestamp_us() - e.timestamp_us)
    }

    /// Whether the price is older than `max_age`, or missing.
    pub async fn is_stale(&self, symbol: &str, max_age: Duration) -> bool {
        self.price_age_us(symbol)
            .await
            .is_none_or(|age| i128::from(age) > max_age.as_micros() as i128)
    }
}

impl Default for PriceCache {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for PriceCache {
    fn clone(&self) -> Self {
        Self {
            prices: Arc::clone(&self.prices),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_price_cache() {
        let cache = PriceCache::new();

        assert!(cache.update_from_ticker("BTCUSDT", 50000.0).await);

        assert_eq!(cache.get("BTCUSDT").await, Some(50000.0));
        assert!(cache.get_with_timestamp("BTCUSDT").await.is_some());
        assert!(!cache.is_stale("BTCUSDT", Duration::from_secs(10)).await);
        assert!(cache.is_stale("ETHUSDT", Duration::MAX).await);
    }

    #[tokio::test]
    async fn an_older_price_does_not_replace_a_newer_one() {
        let cache = PriceCache::new();
        assert!(cache.set("BTCUSDT", 2.0, 2).await);
        assert!(!cache.set("BTCUSDT", 1.0, 1).await);
        assert_eq!(cache.get("BTCUSDT").await, Some(2.0));

        // Two updates of one moment: the one that came last.
        assert!(cache.set("BTCUSDT", 3.0, 2).await);
        assert_eq!(cache.get("BTCUSDT").await, Some(3.0));

        assert!(!cache.set("BTCUSDT", f64::NAN, 3).await);
        assert_eq!(cache.get("BTCUSDT").await, Some(3.0));
        assert!(cache.is_stale("BTCUSDT", Duration::from_secs(3600)).await);
    }
}
