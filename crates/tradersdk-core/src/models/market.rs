//! Market types and symbol information.

use crate::error::UnknownName;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Market type for trading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum MarketType {
    #[default]
    Spot,
    Swap,
}

impl std::str::FromStr for MarketType {
    type Err = UnknownName;

    fn from_str(name: &str) -> Result<Self, UnknownName> {
        match name.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "swap" | "futures" | "future" | "perp" | "perpetual" | "linear" => Ok(Self::Swap),
            _ => Err(UnknownName::new("a market type: spot or swap", name)),
        }
    }
}

impl std::fmt::Display for MarketType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MarketType::Spot => write!(f, "spot"),
            MarketType::Swap => write!(f, "swap"),
        }
    }
}

/// Candlestick interval.
///
/// An exchange without candles of a length answers `Unsupported`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub enum Interval {
    #[serde(rename = "1m")]
    M1,
    #[serde(rename = "3m")]
    M3,
    #[serde(rename = "5m")]
    M5,
    #[serde(rename = "15m")]
    M15,
    #[serde(rename = "30m")]
    M30,
    #[serde(rename = "1h")]
    H1,
    #[serde(rename = "2h")]
    H2,
    #[serde(rename = "4h")]
    H4,
    #[serde(rename = "6h")]
    H6,
    #[serde(rename = "12h")]
    H12,
    #[serde(rename = "1d")]
    D1,
    #[serde(rename = "1w")]
    W1,
}

impl std::str::FromStr for Interval {
    type Err = UnknownName;

    fn from_str(name: &str) -> Result<Self, UnknownName> {
        match name.trim().to_ascii_lowercase().as_str() {
            "1" | "1m" | "1min" => Ok(Self::M1),
            "3" | "3m" | "3min" => Ok(Self::M3),
            "5" | "5m" | "5min" => Ok(Self::M5),
            "15" | "15m" | "15min" => Ok(Self::M15),
            "30" | "30m" | "30min" => Ok(Self::M30),
            "60" | "1h" | "60m" | "60min" => Ok(Self::H1),
            "120" | "2h" | "120m" | "120min" => Ok(Self::H2),
            "240" | "4h" | "240m" | "240min" => Ok(Self::H4),
            "360" | "6h" | "360m" | "360min" => Ok(Self::H6),
            "720" | "12h" | "720m" | "720min" => Ok(Self::H12),
            "d" | "1d" => Ok(Self::D1),
            "w" | "1w" => Ok(Self::W1),
            _ => Err(UnknownName::new(
                "an interval: 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d or 1w",
                name,
            )),
        }
    }
}

impl Interval {
    /// Convert to exchange-specific string.
    pub fn to_string(&self) -> &'static str {
        match self {
            Interval::M1 => "1",
            Interval::M3 => "3",
            Interval::M5 => "5",
            Interval::M15 => "15",
            Interval::M30 => "30",
            Interval::H1 => "60",
            Interval::H2 => "120",
            Interval::H4 => "240",
            Interval::H6 => "360",
            Interval::H12 => "720",
            Interval::D1 => "D",
            Interval::W1 => "W",
        }
    }

    /// Get interval duration in seconds.
    pub fn to_seconds(&self) -> u64 {
        match self {
            Interval::M1 => 60,
            Interval::M3 => 180,
            Interval::M5 => 300,
            Interval::M15 => 900,
            Interval::M30 => 1800,
            Interval::H1 => 3600,
            Interval::H2 => 7200,
            Interval::H4 => 14400,
            Interval::H6 => 21600,
            Interval::H12 => 43200,
            Interval::D1 => 86400,
            Interval::W1 => 604800,
        }
    }
}

/// Symbol trading information.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct SymbolInfo {
    /// Trading symbol (e.g., "BTCUSDT").
    pub symbol: String,
    /// Base asset (e.g., "BTC").
    pub base_asset: String,
    /// Quote asset (e.g., "USDT").
    pub quote_asset: String,
    /// Price decimal precision.
    pub price_precision: u8,
    /// Quantity decimal precision.
    pub quantity_precision: u8,
    /// Minimum order quantity.
    #[cfg_attr(feature = "json-schema", schemars(with = "String"))]
    pub min_quantity: Decimal,
    /// Maximum order quantity.
    #[cfg_attr(feature = "json-schema", schemars(with = "Option<String>"))]
    pub max_quantity: Option<Decimal>,
    /// Minimum notional value.
    #[cfg_attr(feature = "json-schema", schemars(with = "String"))]
    pub min_notional: Decimal,
    /// Price tick size.
    #[cfg_attr(feature = "json-schema", schemars(with = "String"))]
    pub tick_size: Decimal,
    /// Quantity step size.
    #[cfg_attr(feature = "json-schema", schemars(with = "String"))]
    pub step_size: Decimal,
    /// Maximum allowed leverage.
    pub max_leverage: u32,
}

impl Default for SymbolInfo {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            base_asset: String::new(),
            quote_asset: String::new(),
            price_precision: 8,
            quantity_precision: 8,
            min_quantity: Decimal::ZERO,
            max_quantity: None,
            min_notional: Decimal::ZERO,
            tick_size: Decimal::new(1, 8), // 0.00000001
            step_size: Decimal::new(1, 8),
            max_leverage: 125,
        }
    }
}

/// Exchange information.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct ExchangeInfo {
    /// Exchange name.
    pub name: String,
    /// Available symbols.
    pub symbols: Vec<SymbolInfo>,
}

impl ExchangeInfo {
    /// Find symbol info by symbol name.
    pub fn get_symbol(&self, symbol: &str) -> Option<&SymbolInfo> {
        self.symbols.iter().find(|s| s.symbol == symbol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_market_type_from_str() {
        assert_eq!("spot".parse::<MarketType>().unwrap(), MarketType::Spot);
        assert_eq!("swap".parse::<MarketType>().unwrap(), MarketType::Swap);
        assert_eq!("futures".parse::<MarketType>().unwrap(), MarketType::Swap);
        assert_eq!("perp".parse::<MarketType>().unwrap(), MarketType::Swap);
        assert_eq!("perpetual".parse::<MarketType>().unwrap(), MarketType::Swap);
    }

    #[test]
    fn test_interval_to_seconds() {
        assert_eq!(Interval::M1.to_seconds(), 60);
        assert_eq!(Interval::H1.to_seconds(), 3600);
        assert_eq!(Interval::D1.to_seconds(), 86400);
    }

    #[test]
    fn an_interval_is_read_by_its_name() {
        for (name, short, interval, minutes) in [
            ("1m", "1", Interval::M1, 1),
            ("3m", "3", Interval::M3, 3),
            ("5m", "5", Interval::M5, 5),
            ("15m", "15", Interval::M15, 15),
            ("30m", "30", Interval::M30, 30),
            ("1h", "60", Interval::H1, 60),
            ("2h", "120", Interval::H2, 120),
            ("4h", "240", Interval::H4, 240),
            ("6h", "360", Interval::H6, 360),
            ("12h", "720", Interval::H12, 720),
            ("1d", "D", Interval::D1, 1_440),
            ("1w", "W", Interval::W1, 10_080),
        ] {
            assert_eq!(name.parse::<Interval>().unwrap(), interval);
            assert_eq!(short.parse::<Interval>().unwrap(), interval);
            assert_eq!(interval.to_string(), short);
            assert_eq!(interval.to_seconds(), minutes * 60);
            let json = format!("\"{name}\"");
            assert_eq!(serde_json::to_string(&interval).unwrap(), json);
            assert_eq!(serde_json::from_str::<Interval>(&json).unwrap(), interval);
        }
        assert!("8h".parse::<Interval>().is_err());
    }
}
