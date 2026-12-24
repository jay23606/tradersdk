use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, info, warn};
use tradersdk_core::file::write_atomic;
use tradersdk_core::utils::timestamp_us;

use crate::types::{PriceCacheData, PriceData, CACHE_VERSION};

/// How far ahead of this computer the clock of a price source may run.
const CLOCK_SKEW_US: i64 = 60_000_000;

/// Cache statistics
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheStats {
    pub total_prices: usize,
    /// How many of them are older than the maximum age.
    pub stale_prices: usize,
    /// When the last complete refresh ended, in microseconds since the Unix epoch.
    pub last_full_update_us: Option<i64>,
    /// Whether that was within the maximum age.
    pub is_fresh: bool,
}

/// Thread-safe price cache with file persistence.
///
/// Every price has its own age. [`PriceCache::get_price`] and
/// [`PriceCache::get_all_prices`] leave out a price older than the maximum age,
/// so an order is not sized by a price of yesterday.
/// [`PriceCache::get_price_data`] returns any price, with its time.
///
/// ```
/// use std::{collections::HashMap, time::Duration};
/// use tradersdk_price_cache::{PriceCache, PriceData};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let cache = PriceCache::new("prices.json", Duration::from_secs(3 * 3600));
/// let old = PriceData {
///     symbol: "BTC".into(),
///     price_usd: 42_000.0,
///     updated_at_us: 1_700_000_000_000_000,
///     name: None,
///     market_cap_rank: None,
///     price_change_24h: None,
/// };
/// cache.update_prices(HashMap::from([("BTC".into(), old)])).await;
/// assert_eq!(cache.get_price("BTC").await, None);
/// assert_eq!(cache.get_price_data("BTC").await.unwrap().price_usd, 42_000.0);
/// # }
/// ```
pub struct PriceCache {
    data: RwLock<PriceCacheData>,
    /// Held while a save runs, so that an earlier one cannot end last.
    saving: Mutex<()>,
    cache_file: PathBuf,
    max_age: Duration,
}

impl PriceCache {
    /// Create a new price cache.
    ///
    /// # Arguments
    /// * `cache_file` - Path to the JSON cache file on disk.
    /// * `max_age` - Age after which a price is stale.
    pub fn new(cache_file: impl Into<PathBuf>, max_age: Duration) -> Self {
        Self {
            data: RwLock::new(PriceCacheData::default()),
            saving: Mutex::new(()),
            cache_file: cache_file.into(),
            max_age,
        }
    }

    /// Load cache from a JSON file on disk.
    ///
    /// Without a file, or with a file of another version of this crate, the cache
    /// stays as it is. Returns an error if the file cannot be read or parsed.
    pub async fn load(&self) -> Result<()> {
        #[derive(Deserialize)]
        struct Header {
            version: u32,
        }

        let contents = match tokio::fs::read(&self.cache_file).await {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                info!("Cache file {:?} does not exist", self.cache_file);
                return Ok(());
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("Failed to read cache file {:?}", self.cache_file))
            }
        };
        let parsing = || format!("Failed to parse cache file {:?}", self.cache_file);
        let header: Header = serde_json::from_slice(&contents).with_context(parsing)?;
        if header.version != CACHE_VERSION {
            warn!(
                version = header.version,
                "Cache file {:?} is of another version and is not used", self.cache_file
            );
            return Ok(());
        }
        let mut loaded: PriceCacheData = serde_json::from_slice(&contents).with_context(parsing)?;
        let now_us = timestamp_us();
        loaded.prices.retain(|_, price| is_valid(price, now_us));

        info!(
            num_prices = loaded.prices.len(),
            last_full_update_us = loaded.last_full_update_us,
            "Loaded cache from file"
        );
        *self.data.write().await = loaded;
        Ok(())
    }

    /// Save cache to its JSON file.
    ///
    /// The file is replaced in one step: a crash leaves the old one or the new
    /// one. Saves may run at the same time; the file ends with the latest data.
    pub async fn save(&self) -> Result<()> {
        let _saving = self.saving.lock().await;
        let json = serde_json::to_string_pretty(&*self.data.read().await)
            .context("Failed to serialize cache data")?;

        if let Some(parent) = self.cache_file.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("Failed to create cache directory {:?}", parent))?;
        }
        write_atomic(&self.cache_file, json)
            .await
            .with_context(|| format!("Failed to write cache file {:?}", self.cache_file))?;

        debug!("Saved cache to {:?}", self.cache_file);
        Ok(())
    }

    /// Whether the last complete refresh ([`Self::refresh_prices`]) is within the
    /// maximum age. A single price can be fresh without it: see [`Self::is_stale`].
    pub async fn is_fresh(&self) -> bool {
        self.is_full_update_fresh(&*self.data.read().await, timestamp_us())
    }

    /// Whether the price of a symbol is older than the maximum age, or missing.
    pub async fn is_stale(&self, symbol: &str) -> bool {
        self.get_price(symbol).await.is_none()
    }

    /// Get the USD price for a symbol.
    ///
    /// Returns `None` if the symbol is not in the cache or its price is older than
    /// the maximum age of the cache.
    pub async fn get_price(&self, symbol: &str) -> Option<f64> {
        self.get_price_within(symbol, self.max_age).await
    }

    /// Get the USD price for a symbol if it is not older than `max_age`.
    pub async fn get_price_within(&self, symbol: &str, max_age: Duration) -> Option<f64> {
        let price = self.get_price_data(symbol).await?;
        is_within(price.updated_at_us, max_age, timestamp_us()).then_some(price.price_usd)
    }

    /// Get full price data for a symbol, however old it is.
    ///
    /// Returns `None` if the symbol is not in the cache.
    pub async fn get_price_data(&self, symbol: &str) -> Option<PriceData> {
        let data = self.data.read().await;
        data.prices.get(&symbol.to_uppercase()).cloned()
    }

    /// Get all prices within the maximum age as a symbol -> price_usd map.
    pub async fn get_all_prices(&self) -> HashMap<String, f64> {
        let now_us = timestamp_us();
        let data = self.data.read().await;
        data.prices
            .iter()
            .filter(|(_, price)| is_within(price.updated_at_us, self.max_age, now_us))
            .map(|(symbol, price)| (symbol.clone(), price.price_usd))
            .collect()
    }

    /// Update some prices. The others keep their age.
    ///
    /// A price older than the stored one does not replace it. Returns the symbols
    /// that were refused: the price is not a positive number, or its time is in
    /// the future.
    pub async fn update_prices(&self, prices: HashMap<String, PriceData>) -> Vec<String> {
        self.merge(prices, false).await
    }

    /// The same as [`Self::update_prices`] for a complete list of prices. It makes
    /// the cache fresh, unless there was nothing to store.
    pub async fn refresh_prices(&self, prices: HashMap<String, PriceData>) -> Vec<String> {
        self.merge(prices, true).await
    }

    async fn merge(&self, prices: HashMap<String, PriceData>, complete: bool) -> Vec<String> {
        let now_us = timestamp_us();
        let (valid, refused): (Vec<_>, Vec<_>) = prices
            .into_iter()
            .partition(|(_, price)| is_valid(price, now_us));
        let mut refused: Vec<String> = refused.into_iter().map(|(symbol, _)| symbol).collect();
        refused.sort_unstable();
        if !refused.is_empty() {
            warn!(?refused, "Refused prices");
        }

        let mut data = self.data.write().await;
        if complete && !valid.is_empty() {
            data.last_full_update_us = Some(now_us);
        }
        let count = valid.len();
        for (symbol, price) in valid {
            let symbol = symbol.to_uppercase();
            let newer = data
                .prices
                .get(&symbol)
                .is_none_or(|old| old.updated_at_us <= price.updated_at_us);
            if newer {
                data.prices.insert(symbol, price);
            }
        }
        info!(
            new_prices = count,
            total_prices = data.prices.len(),
            complete,
            "Updated prices"
        );
        refused
    }

    /// Get cache statistics.
    pub async fn stats(&self) -> CacheStats {
        let now_us = timestamp_us();
        let data = self.data.read().await;
        CacheStats {
            total_prices: data.prices.len(),
            stale_prices: data
                .prices
                .values()
                .filter(|price| !is_within(price.updated_at_us, self.max_age, now_us))
                .count(),
            last_full_update_us: data.last_full_update_us,
            is_fresh: self.is_full_update_fresh(&data, now_us),
        }
    }

    fn is_full_update_fresh(&self, data: &PriceCacheData, now_us: i64) -> bool {
        data.last_full_update_us
            .is_some_and(|updated_us| is_within(updated_us, self.max_age, now_us))
    }
}

fn is_within(time_us: i64, max_age: Duration, now_us: i64) -> bool {
    i128::from(now_us) - i128::from(time_us) <= max_age.as_micros() as i128
}

/// A price that is not a number cannot be saved, and one from the future would
/// never grow old.
fn is_valid(price: &PriceData, now_us: i64) -> bool {
    price.price_usd.is_finite()
        && price.price_usd > 0.0
        && price.updated_at_us <= now_us.saturating_add(CLOCK_SKEW_US)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    const HOUR_US: i64 = 3_600_000_000;
    const MAX_AGE: Duration = Duration::from_secs(3 * 3600);

    fn price(symbol: &str, price_usd: f64, age_us: i64) -> PriceData {
        PriceData {
            symbol: symbol.to_string(),
            price_usd,
            updated_at_us: timestamp_us() - age_us,
            name: Some(format!("{symbol} Coin")),
            market_cap_rank: Some(1),
            price_change_24h: Some(-0.5),
        }
    }

    fn prices<const N: usize>(list: [PriceData; N]) -> HashMap<String, PriceData> {
        list.map(|price| (price.symbol.clone(), price)).into()
    }

    /// A cache that no test saves.
    fn in_memory() -> PriceCache {
        PriceCache::new("never-saved.json", MAX_AGE)
    }

    #[tokio::test]
    async fn symbols_are_found_in_any_case() {
        let cache = in_memory();
        assert_eq!(cache.get_price("BTC").await, None);
        cache
            .update_prices(prices([
                price("btc", 42_000.0, 0),
                price("ETH", 2_200.0, 0),
            ]))
            .await;
        assert_eq!(cache.get_price("BTC").await, Some(42_000.0));
        assert_eq!(cache.get_price("btc").await, Some(42_000.0));
        assert_eq!(cache.get_price("eth").await, Some(2_200.0));
        assert_eq!(cache.get_all_prices().await.len(), 2);
    }

    #[tokio::test]
    async fn an_old_price_stays_old_when_another_one_is_updated() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("prices.json");
        let yesterday = PriceCache::new(&file, MAX_AGE);
        let old = price("BTC", 42_000.0, 24 * HOUR_US);
        yesterday.update_prices(prices([old.clone()])).await;
        yesterday.save().await.unwrap();

        let cache = PriceCache::new(&file, MAX_AGE);
        cache.load().await.unwrap();
        cache
            .update_prices(prices([price("ETH", 2_200.0, 0)]))
            .await;

        assert!(cache.is_stale("BTC").await);
        assert_eq!(cache.get_price("BTC").await, None);
        assert!(!cache.is_stale("ETH").await);
        assert_eq!(
            cache.get_all_prices().await,
            HashMap::from([("ETH".to_string(), 2_200.0)])
        );
        let two_days = Duration::from_secs(48 * 3600);
        assert_eq!(
            cache.get_price_within("BTC", two_days).await,
            Some(42_000.0)
        );
        assert_eq!(cache.get_price_data("BTC").await, Some(old));
        assert!(!cache.is_fresh().await);
        let stats = cache.stats().await;
        assert_eq!((stats.total_prices, stats.stale_prices), (2, 1));
        assert_eq!((stats.last_full_update_us, stats.is_fresh), (None, false));
    }

    #[tokio::test]
    async fn only_a_complete_refresh_makes_the_cache_fresh() {
        let cache = in_memory();
        cache
            .update_prices(prices([price("BTC", 42_000.0, 0)]))
            .await;
        assert!(!cache.is_fresh().await);
        // A failed fetch has nothing to store.
        cache.refresh_prices(HashMap::new()).await;
        cache
            .refresh_prices(prices([price("ETH", f64::NAN, 0)]))
            .await;
        assert!(!cache.is_fresh().await);

        cache
            .refresh_prices(prices([price("BTC", 43_000.0, 0)]))
            .await;
        assert!(cache.is_fresh().await);
        assert!(cache.stats().await.last_full_update_us.is_some());
        assert_eq!(cache.get_price("BTC").await, Some(43_000.0));
    }

    #[tokio::test]
    async fn an_older_price_does_not_replace_a_newer_one() {
        let cache = in_memory();
        cache
            .update_prices(prices([price("BTC", 43_000.0, 0)]))
            .await;
        cache
            .update_prices(prices([price("BTC", 42_000.0, HOUR_US)]))
            .await;
        assert_eq!(cache.get_price("BTC").await, Some(43_000.0));
    }

    #[tokio::test]
    async fn bad_prices_are_refused_and_the_file_loads() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("prices.json");
        let cache = PriceCache::new(&file, MAX_AGE);
        let refused = cache
            .update_prices(prices([
                price("GOOD", 1.0, 0),
                price("INF", f64::INFINITY, 0),
                price("LATER", 1.0, -HOUR_US),
                price("MINUS", -1.0, 0),
                price("NAN", f64::NAN, 0),
                price("ZERO", 0.0, 0),
            ]))
            .await;
        assert_eq!(refused, ["INF", "LATER", "MINUS", "NAN", "ZERO"]);
        cache.save().await.unwrap();

        let loaded = PriceCache::new(&file, MAX_AGE);
        loaded.load().await.unwrap();
        assert_eq!(
            loaded.get_all_prices().await,
            HashMap::from([("GOOD".to_string(), 1.0)])
        );
        assert_eq!(
            loaded.get_price_data("GOOD").await,
            cache.get_price_data("GOOD").await
        );
    }

    #[tokio::test]
    async fn parallel_saves_all_succeed() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("new").join("prices.json");
        let cache = Arc::new(PriceCache::new(&file, MAX_AGE));
        let saves: Vec<_> = (0..32)
            .map(|n| {
                let cache = cache.clone();
                tokio::spawn(async move {
                    let symbol = format!("COIN{n}");
                    cache.update_prices(prices([price(&symbol, 1.0, 0)])).await;
                    cache.save().await
                })
            })
            .collect();
        for save in saves {
            save.await.unwrap().unwrap();
        }
        let loaded = PriceCache::new(&file, MAX_AGE);
        loaded.load().await.unwrap();
        assert_eq!(loaded.get_all_prices().await.len(), 32);
    }

    #[tokio::test]
    async fn files_that_cannot_be_used() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("prices.json");
        let cache = PriceCache::new(&file, MAX_AGE);
        cache.load().await.unwrap();

        // The format of 0.7.0: seconds, and one time for all prices.
        let old = r#"{"prices": {}, "last_full_update": 1700000000.5, "version": 1}"#;
        std::fs::write(&file, old).unwrap();
        cache.load().await.unwrap();
        assert_eq!(cache.stats().await.total_prices, 0);

        std::fs::write(&file, "{").unwrap();
        assert!(cache.load().await.is_err());
    }
}
