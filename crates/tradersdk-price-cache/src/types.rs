use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Version of the cache file. A file of another version is not read.
pub const CACHE_VERSION: u32 = 2;

/// Single price data entry with metadata
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceData {
    pub symbol: String,
    pub price_usd: f64,
    /// When the price was true, in microseconds since the Unix epoch.
    pub updated_at_us: i64,
    pub name: Option<String>,
    pub market_cap_rank: Option<u32>,
    pub price_change_24h: Option<f64>,
}

/// Serializable price cache
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceCacheData {
    pub version: u32,
    /// When the last complete refresh ended, in microseconds since the Unix epoch.
    pub last_full_update_us: Option<i64>,
    pub prices: HashMap<String, PriceData>,
}

impl Default for PriceCacheData {
    fn default() -> Self {
        Self {
            version: CACHE_VERSION,
            last_full_update_us: None,
            prices: HashMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_file_format_is_fixed() {
        let mut cache = PriceCacheData {
            last_full_update_us: Some(1_700_000_000_000_000),
            ..Default::default()
        };
        cache.prices.insert(
            "ETH".to_string(),
            PriceData {
                symbol: "ETH".to_string(),
                price_usd: 2200.5,
                updated_at_us: 1_700_000_000_000_001,
                name: Some("Ethereum".to_string()),
                market_cap_rank: None,
                price_change_24h: Some(-1.5),
            },
        );
        let json = serde_json::json!({
            "version": 2,
            "last_full_update_us": 1_700_000_000_000_000_i64,
            "prices": {"ETH": {
                "symbol": "ETH",
                "price_usd": 2200.5,
                "updated_at_us": 1_700_000_000_000_001_i64,
                "name": "Ethereum",
                "market_cap_rank": null,
                "price_change_24h": -1.5,
            }},
        });
        assert_eq!(serde_json::to_value(&cache).unwrap(), json);
        assert_eq!(
            serde_json::from_value::<PriceCacheData>(json).unwrap(),
            cache
        );
    }
}
