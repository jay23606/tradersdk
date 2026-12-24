use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{Mutex, RwLock};
use tracing::{debug, info, warn};
use tradersdk_core::Symbol;

use crate::types::{CacheInfo, LeverageCacheFile};

/// Manager for leverage cache data.
///
/// Provides thread-safe access to max leverage data for trading pairs.
/// Reads a JSON file and looks at it again when a value is asked for and
/// `refresh_interval_seconds` have passed since the last look. A file that cannot
/// be read leaves the values as they are and writes a warning to the log.
pub struct LeverageCacheManager {
    cache_file: PathBuf,
    refresh_interval_seconds: f64,
    default_leverage: u32,
    loaded: RwLock<Loaded>,
    checked: Mutex<Option<Instant>>,
}

/// What was read from the file.
#[derive(Default)]
struct Loaded {
    data: LeverageCacheFile,
    /// Modification time and size of the file.
    version: Option<(SystemTime, u64)>,
    at: Option<SystemTime>,
}

impl LeverageCacheManager {
    /// Create a new LeverageCacheManager.
    ///
    /// # Arguments
    /// * `cache_file` - Path to the JSON cache file
    /// * `refresh_interval_seconds` - How often to look for a change of the file
    /// * `default_leverage` - Default leverage when symbol not found
    pub fn new(cache_file: PathBuf, refresh_interval_seconds: f64, default_leverage: u32) -> Self {
        Self {
            cache_file,
            refresh_interval_seconds,
            default_leverage,
            loaded: RwLock::default(),
            checked: Mutex::default(),
        }
    }

    /// Load cache from file.
    ///
    /// Checks the file modification time and only reloads if the file has changed.
    /// Returns `Ok(true)` if loaded successfully or file unchanged,
    /// `Ok(false)` if file not found, `Err` on parse/IO errors.
    pub async fn load(&self) -> anyhow::Result<bool> {
        let mut checked = self.checked.lock().await;
        *checked = Some(Instant::now());
        self.read_file().await
    }

    async fn read_file(&self) -> anyhow::Result<bool> {
        let metadata = match tokio::fs::metadata(&self.cache_file).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                warn!(
                    "Leverage cache file not found: {}",
                    self.cache_file.display()
                );
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        let version = Some((metadata.modified()?, metadata.len()));
        if self.loaded.read().await.version == version {
            return Ok(true);
        }

        let contents = tokio::fs::read_to_string(&self.cache_file).await?;
        let data: LeverageCacheFile = serde_json::from_str(&contents)?;
        info!(
            "Loaded leverage cache: {} symbols from {}",
            count_symbols(&data),
            self.cache_file.display()
        );
        *self.loaded.write().await = Loaded {
            data,
            version,
            at: Some(SystemTime::now()),
        };
        Ok(true)
    }

    /// Look at the file again when it is time to.
    async fn refresh(&self) {
        let mut checked = self.checked.lock().await;
        if checked.is_some_and(|at| at.elapsed().as_secs_f64() < self.refresh_interval_seconds) {
            return;
        }
        *checked = Some(Instant::now());
        if let Err(error) = self.read_file().await {
            warn!(
                "Leverage cache {} was not reloaded: {error:#}",
                self.cache_file.display()
            );
        }
    }

    /// Get max leverage for a symbol on an exchange, or `default_leverage` when it
    /// is not in the file. [`find_max_leverage`] tells the two apart.
    ///
    /// [`find_max_leverage`]: Self::find_max_leverage
    pub async fn get_max_leverage(&self, exchange: &str, symbol: &str) -> u32 {
        match self.find_max_leverage(exchange, symbol).await {
            Some(leverage) => leverage,
            None => {
                debug!(
                    "No leverage found for {}:{}, using default {}x",
                    exchange, symbol, self.default_leverage
                );
                self.default_leverage
            }
        }
    }

    /// Get max leverage for a symbol on an exchange, if the file has it.
    ///
    /// The symbol is looked up as it is written, then as a trading pair in any
    /// spelling: `BTC/USDT:USDT` finds `BTCUSDT`. Base and quote currency have to be
    /// the same, and the settlement currency too when both name one. When several
    /// contracts fit, the lowest leverage is returned.
    pub async fn find_max_leverage(&self, exchange: &str, symbol: &str) -> Option<u32> {
        self.refresh().await;
        let loaded = self.loaded.read().await;
        let symbols = &loaded.data.exchanges.get(&exchange.to_lowercase())?.symbols;
        find(symbols, symbol, |entry| entry.max_leverage)
    }

    /// Get the leverage that was actually set on exchange (from `set_leverages` section).
    ///
    /// The symbol is matched as in [`find_max_leverage`]. Returns `None` if not found.
    ///
    /// [`find_max_leverage`]: Self::find_max_leverage
    pub async fn get_set_leverage(&self, exchange: &str, symbol: &str) -> Option<u32> {
        self.refresh().await;
        let loaded = self.loaded.read().await;
        let symbols = loaded.data.set_leverages.get(&exchange.to_lowercase())?;
        find(symbols, symbol, |entry| entry.leverage)
    }

    /// Get all max leverages for an exchange.
    ///
    /// Returns a map of symbol -> max_leverage for all symbols that have a non-zero leverage.
    pub async fn get_all_leverages(&self, exchange: &str) -> HashMap<String, u32> {
        self.refresh().await;
        let loaded = self.loaded.read().await;
        let Some(data) = loaded.data.exchanges.get(&exchange.to_lowercase()) else {
            return HashMap::new();
        };
        data.symbols
            .iter()
            .filter_map(|(symbol, entry)| {
                let leverage = entry.max_leverage.filter(|leverage| *leverage > 0)?;
                Some((symbol.clone(), leverage))
            })
            .collect()
    }

    /// Check if cache has been loaded (i.e. has at least one exchange).
    pub async fn is_loaded(&self) -> bool {
        !self.loaded.read().await.data.exchanges.is_empty()
    }

    /// Get cache info for status display.
    pub async fn cache_info(&self) -> CacheInfo {
        let loaded = self.loaded.read().await;
        CacheInfo {
            cache_file: self.cache_file.display().to_string(),
            exchanges: loaded.data.exchanges.keys().cloned().collect(),
            total_symbols: count_symbols(&loaded.data),
            updated_at: loaded.data.updated_at.clone(),
            last_refresh_us: loaded
                .at
                .and_then(|at| at.duration_since(UNIX_EPOCH).ok())
                .and_then(|since| i64::try_from(since.as_micros()).ok()),
            refresh_interval_seconds: self.refresh_interval_seconds,
            default_leverage: self.default_leverage,
        }
    }
}

fn count_symbols(data: &LeverageCacheFile) -> usize {
    data.exchanges.values().map(|ex| ex.symbols.len()).sum()
}

/// The leverage of a pair among entries keyed by the pair. Zero means unknown.
fn find<T>(
    entries: &HashMap<String, T>,
    symbol: &str,
    leverage: impl Fn(&T) -> Option<u32>,
) -> Option<u32> {
    let known = |entry| leverage(entry).filter(|leverage| *leverage > 0);
    if let Some(found) = entries.get(symbol).and_then(known) {
        return Some(found);
    }
    let wanted: Symbol = symbol.parse().ok()?;
    entries
        .iter()
        .filter(|(key, _)| key.parse().is_ok_and(|key| same_pair(&key, &wanted)))
        .filter_map(|(_, entry)| known(entry))
        .min()
}

fn same_pair(a: &Symbol, b: &Symbol) -> bool {
    let settles = match (a.settle(), b.settle()) {
        (Some(a), Some(b)) => a == b,
        _ => true,
    };
    settles && a.base() == b.base() && a.quote() == b.quote()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    const TEST_DATA: &str = r#"{
        "exchanges": {
            "bybit": {
                "symbols": {
                    "BTCUSDT": {"max_leverage": 100},
                    "ETHUSDT": {"max_leverage": 75},
                    "SOLUSDT": {"max_leverage": 50}
                }
            }
        },
        "set_leverages": {
            "bybit": {
                "BTCUSDT": {"leverage": 20}
            }
        },
        "updated_at": "2024-01-01T00:00:00Z"
    }"#;

    fn create_test_file() -> NamedTempFile {
        let mut file = NamedTempFile::new().expect("Failed to create temp file");
        file.write_all(TEST_DATA.as_bytes())
            .expect("Failed to write test data");
        file.flush().expect("Failed to flush");
        file
    }

    async fn with_symbols(symbols: &str) -> LeverageCacheManager {
        let mut file = NamedTempFile::new().unwrap();
        write!(
            file,
            r#"{{"exchanges": {{"bybit": {{"symbols": {symbols}}}}}}}"#
        )
        .unwrap();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();
        manager
    }

    #[tokio::test]
    async fn test_load_from_file() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);

        let result = manager.load().await;
        assert!(result.is_ok());
        assert!(result.unwrap());
        assert!(manager.is_loaded().await);
    }

    #[tokio::test]
    async fn test_is_loaded_before_load() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);

        // Before loading, is_loaded should be false
        assert!(!manager.is_loaded().await);
    }

    #[tokio::test]
    async fn test_load_file_not_found() {
        let manager = LeverageCacheManager::new(
            PathBuf::from("/tmp/nonexistent_leverage_cache_test_file.json"),
            60.0,
            10,
        );

        let result = manager.load().await;
        assert!(result.is_ok());
        assert!(!result.unwrap()); // false because file not found
    }

    #[tokio::test]
    async fn test_get_max_leverage_exact_match() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        assert_eq!(manager.get_max_leverage("bybit", "BTCUSDT").await, 100);
        assert_eq!(manager.get_max_leverage("bybit", "ETHUSDT").await, 75);
        assert_eq!(manager.get_max_leverage("bybit", "SOLUSDT").await, 50);
    }

    #[tokio::test]
    async fn a_pair_is_found_in_any_spelling() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        for symbol in ["BTC/USDT:USDT", "BTC/USDT", "btc-usdt", "BTC-USDT-SWAP"] {
            assert_eq!(
                manager.get_max_leverage("bybit", symbol).await,
                100,
                "{symbol}"
            );
            assert_eq!(
                manager.get_set_leverage("bybit", symbol).await,
                Some(20),
                "{symbol}"
            );
        }
        assert_eq!(manager.get_max_leverage("bybit", "ETH/USDT:USDT").await, 75);
    }

    #[tokio::test]
    async fn another_pair_is_never_used() {
        let manager =
            with_symbols(r#"{"WIFUSDT": {"max_leverage": 75}, "BTCUSDT": {"max_leverage": 100}}"#)
                .await;

        // WIF starts with W.
        assert_eq!(manager.get_max_leverage("bybit", "W/USDT:USDT").await, 10);
        assert_eq!(
            manager.find_max_leverage("bybit", "W/USDT:USDT").await,
            None
        );
        // The same coin with another quote currency is another contract.
        assert_eq!(manager.get_max_leverage("bybit", "BTC/USDC:USDC").await, 10);
        assert_eq!(manager.get_max_leverage("bybit", "BTC").await, 10);
    }

    #[tokio::test]
    async fn of_several_contracts_the_lower_leverage_is_used() {
        let manager = with_symbols(
            r#"{"BTC/USD:BTC": {"max_leverage": 100}, "BTC/USD:USD": {"max_leverage": 50}}"#,
        )
        .await;

        assert_eq!(manager.get_max_leverage("bybit", "BTC/USD:BTC").await, 100);
        assert_eq!(manager.get_max_leverage("bybit", "BTC-USD-SWAP").await, 100);
        assert_eq!(manager.get_max_leverage("bybit", "BTCUSD").await, 50);
    }

    #[tokio::test]
    async fn a_changed_file_is_read_after_the_interval() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 0.05, 10);
        // The first question reads the file.
        assert_eq!(manager.get_max_leverage("bybit", "BTCUSDT").await, 100);

        std::fs::write(file.path(), TEST_DATA.replace("100", "125.0")).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        // 125.0 is not a whole number, so the file is refused and the old data stays.
        assert_eq!(manager.get_max_leverage("bybit", "BTCUSDT").await, 100);

        std::fs::write(file.path(), TEST_DATA.replace("100", "25")).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        assert_eq!(manager.get_max_leverage("bybit", "BTCUSDT").await, 25);
        assert_eq!(manager.get_all_leverages("bybit").await["BTCUSDT"], 25);

        std::fs::remove_file(file.path()).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        assert_eq!(manager.get_max_leverage("bybit", "BTCUSDT").await, 25);
    }

    #[tokio::test]
    async fn the_file_is_left_alone_within_the_interval() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();
        std::fs::write(file.path(), TEST_DATA.replace("100", "25")).unwrap();
        assert_eq!(manager.get_max_leverage("bybit", "BTCUSDT").await, 100);
    }

    #[tokio::test]
    async fn test_get_max_leverage_default() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        // Unknown symbol -> default leverage
        assert_eq!(manager.get_max_leverage("bybit", "UNKNOWNUSDT").await, 10);

        // Unknown exchange -> default leverage
        assert_eq!(manager.get_max_leverage("binance", "BTCUSDT").await, 10);
    }

    #[tokio::test]
    async fn test_get_max_leverage_case_insensitive_exchange() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        assert_eq!(manager.get_max_leverage("Bybit", "BTCUSDT").await, 100);
        assert_eq!(manager.get_max_leverage("BYBIT", "BTCUSDT").await, 100);
    }

    #[tokio::test]
    async fn test_get_set_leverage_found() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        assert_eq!(manager.get_set_leverage("bybit", "BTCUSDT").await, Some(20));
    }

    #[tokio::test]
    async fn test_get_set_leverage_not_found() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        assert_eq!(manager.get_set_leverage("bybit", "ETHUSDT").await, None);
        assert_eq!(manager.get_set_leverage("binance", "BTCUSDT").await, None);
    }

    #[tokio::test]
    async fn test_get_all_leverages() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        let all = manager.get_all_leverages("bybit").await;
        assert_eq!(all.len(), 3);
        assert_eq!(all.get("BTCUSDT"), Some(&100));
        assert_eq!(all.get("ETHUSDT"), Some(&75));
        assert_eq!(all.get("SOLUSDT"), Some(&50));
    }

    #[tokio::test]
    async fn test_get_all_leverages_unknown_exchange() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        let all = manager.get_all_leverages("binance").await;
        assert!(all.is_empty());
    }

    #[tokio::test]
    async fn test_cache_info() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);
        manager.load().await.unwrap();

        let info = manager.cache_info().await;
        assert_eq!(info.exchanges, vec!["bybit".to_string()]);
        assert_eq!(info.total_symbols, 3);
        assert_eq!(info.updated_at, Some("2024-01-01T00:00:00Z".to_string()));
        assert_eq!(info.refresh_interval_seconds, 60.0);
        assert_eq!(info.default_leverage, 10);
        assert!(info.last_refresh_us.is_some());
    }

    #[tokio::test]
    async fn test_reload_unchanged_file() {
        let file = create_test_file();
        let manager = LeverageCacheManager::new(file.path().to_path_buf(), 60.0, 10);

        // First load
        let result = manager.load().await.unwrap();
        assert!(result);

        // Second load should return true (unchanged)
        let result = manager.load().await.unwrap();
        assert!(result);
    }
}
