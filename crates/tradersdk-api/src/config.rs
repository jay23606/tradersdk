//! Bot configuration loading.

use serde::Deserialize;
use std::fmt;
use std::fs;
use std::path::Path;

/// Bot configuration. `Debug` hides the key, the secret and the passphrase.
#[derive(Clone, Deserialize)]
pub struct BotConfig {
    pub name: String,
    pub exchange: String,
    #[serde(default = "default_market_type")]
    pub market_type: String,
    #[serde(default)]
    pub testnet: bool,
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub api_secret: String,
    #[serde(default)]
    pub api_passphrase: String,
    /// Only enabled bots are listed and tested. A bot without this field is disabled.
    #[serde(default)]
    pub enabled: bool,
}

impl fmt::Debug for BotConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BotConfig")
            .field("name", &self.name)
            .field("exchange", &self.exchange)
            .field("market_type", &self.market_type)
            .field("testnet", &self.testnet)
            .field("has_api_key", &!self.api_key.is_empty())
            .field("has_api_secret", &!self.api_secret.is_empty())
            .field("has_passphrase", &!self.api_passphrase.is_empty())
            .field("enabled", &self.enabled)
            .finish()
    }
}

fn default_market_type() -> String {
    "swap".to_string()
}

/// Root configuration.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub bots: Vec<BotConfig>,
}

impl Config {
    /// Load configuration from a JSON file.
    pub fn load<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let content = fs::read_to_string(path)?;
        let config: Config = serde_json::from_str(&content)?;
        Ok(config)
    }

    /// Get a bot by name.
    pub fn get_bot(&self, name: &str) -> Option<&BotConfig> {
        self.bots.iter().find(|b| b.name == name)
    }

    /// Bots that may be listed and tested.
    pub fn enabled_bots(&self) -> impl Iterator<Item = &BotConfig> {
        self.bots.iter().filter(|b| b.enabled)
    }
}
