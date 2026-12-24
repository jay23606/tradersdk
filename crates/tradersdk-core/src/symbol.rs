//! A trading pair and its unified spelling.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::models::MarketType;

/// Quote currencies that are recognised at the end of a spelling without a
/// separator, such as `BTCUSDT`. A longer name stands before its own ending.
///
/// `BUSD` and `TUSD` are left out on purpose: `BNBUSD` is BNB/USD and `DOTUSD` is
/// DOT/USD. Write those two with a separator.
const QUOTES: [&str; 15] = [
    "FDUSD", "USDT", "USDC", "USDE", "USD1", "USD", "EUR", "GBP", "TRY", "BRL", "JPY", "KRW",
    "BTC", "ETH", "BNB",
];

/// Coins whose own name ends like a quote currency. `WBTC` is a coin, not W/BTC.
const COINS: [&str; 28] = [
    "BUSD", "TUSD", "PYUSD", "RLUSD", "SUSD", "GUSD", "LUSD", "CRVUSD", "SUSDE", "SUSDC", "WBTC",
    "CBBTC", "TBTC", "SOLVBTC", "LBTC", "WETH", "STETH", "WSTETH", "WBETH", "CBETH", "RETH",
    "WEETH", "EZETH", "WBNB", "SLISBNB", "METH", "BETH", "RSETH",
];

/// A trading pair: a spot pair, or a perpetual when it has a settlement currency.
///
/// It is written the way the instruments of an exchange are:
/// `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual, `BTC/USD:BTC` for an
/// inverse one. Reading also accepts `BTC-USDT`, `BTC_USDT`, `BTCUSDT` (all spot)
/// and `BTC-USDT-SWAP`.
///
/// A bare coin is an error, and so is a dated future or an option: the quote
/// currency is never guessed.
///
/// ```
/// use tradersdk_core::{models::MarketType, Symbol};
///
/// let pair: Symbol = "btcusdc".parse().unwrap();
/// assert_eq!(pair.to_string(), "BTC/USDC");
///
/// let perp: Symbol = "BTC/USDT:USDT".parse().unwrap();
/// assert_eq!((perp.base(), perp.quote(), perp.settle()), ("BTC", "USDT", Some("USDT")));
/// assert_eq!(perp.market_type(), MarketType::Swap);
///
/// assert!("BTC".parse::<Symbol>().is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Symbol {
    base: String,
    quote: String,
    settle: Option<String>,
}

/// A text that is not a trading pair.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not a trading pair such as BTC/USDT, BTC/USDT:USDT or BTCUSDT")]
pub struct SymbolError(pub String);

impl Symbol {
    /// A spot pair.
    pub fn spot(base: &str, quote: &str) -> Result<Self, SymbolError> {
        Self::build(base, quote, None).ok_or_else(|| SymbolError(unified(base, quote, None)))
    }

    /// A perpetual that settles in `settle`.
    pub fn perp(base: &str, quote: &str, settle: &str) -> Result<Self, SymbolError> {
        Self::build(base, quote, Some(settle))
            .ok_or_else(|| SymbolError(unified(base, quote, Some(settle))))
    }

    /// Base coin.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Quote currency.
    pub fn quote(&self) -> &str {
        &self.quote
    }

    /// Settlement currency of a perpetual.
    pub fn settle(&self) -> Option<&str> {
        self.settle.as_deref()
    }

    /// Swap when the pair has a settlement currency, spot otherwise.
    pub fn market_type(&self) -> MarketType {
        match self.settle {
            Some(_) => MarketType::Swap,
            None => MarketType::Spot,
        }
    }

    /// Whether it is a perpetual that settles in its base coin.
    pub fn is_inverse(&self) -> bool {
        self.settle() == Some(self.base())
    }

    /// Base and quote with nothing between them: `BTCUSDT`.
    pub fn compact(&self) -> String {
        format!("{}{}", self.base, self.quote)
    }

    fn build(base: &str, quote: &str, settle: Option<&str>) -> Option<Self> {
        let fits = is_coin(base) && is_currency(quote) && settle.is_none_or(is_currency);
        fits.then(|| Self {
            base: base.to_uppercase(),
            quote: quote.to_uppercase(),
            settle: settle.map(str::to_uppercase),
        })
    }

    fn read(text: &str) -> Option<Self> {
        if let Some((base, rest)) = text.split_once('/') {
            return match rest.split_once(':') {
                Some((quote, settle)) => Self::build(base, quote, Some(settle)),
                None => Self::build(base, rest, None),
            };
        }
        let parts: Vec<&str> = text.split(['-', '_']).collect();
        match parts[..] {
            [base, quote, "SWAP"] if is_currency(base) => {
                let settle = if quote == "USD" { base } else { quote };
                Self::build(base, quote, Some(settle))
            }
            [_, "SWAP" | "PERP" | "PERPETUAL"] => None,
            [base, quote] if is_ticker(base) => Self::build(base, quote, None),
            [_] if QUOTES.contains(&text) || COINS.contains(&text) => None,
            [_] => QUOTES
                .iter()
                .find_map(|quote| text.strip_suffix(quote).map(|base| (base, quote)))
                .filter(|(base, _)| is_ticker(base))
                .and_then(|(base, quote)| Self::build(base, quote, None)),
            _ => None,
        }
    }
}

/// The unified spelling. The only place that knows it.
pub(crate) fn unified(base: &str, quote: &str, settle: Option<&str>) -> String {
    match settle {
        Some(settle) => format!("{base}/{quote}:{settle}"),
        None => format!("{base}/{quote}"),
    }
}

/// Letters and digits of any alphabet.
fn is_ticker(text: &str) -> bool {
    !text.is_empty() && text.chars().all(char::is_alphanumeric)
}

/// A base coin. Exchanges put dots, dashes and other signs into some of them.
fn is_coin(text: &str) -> bool {
    !text.is_empty()
        && !text
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '/' | ':'))
}

/// A quote or settlement currency. A name that starts with a digit is a date.
fn is_currency(text: &str) -> bool {
    is_ticker(text) && !text.starts_with(|c: char| c.is_ascii_digit())
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&unified(&self.base, &self.quote, self.settle()))
    }
}

impl FromStr for Symbol {
    type Err = SymbolError;

    fn from_str(text: &str) -> Result<Self, SymbolError> {
        Self::read(&text.trim().to_uppercase()).ok_or_else(|| SymbolError(text.to_string()))
    }
}

impl TryFrom<String> for Symbol {
    type Error = SymbolError;

    fn try_from(text: String) -> Result<Self, SymbolError> {
        text.parse()
    }
}

impl From<Symbol> for String {
    fn from(symbol: Symbol) -> Self {
        symbol.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> String {
        match text.parse::<Symbol>() {
            Ok(symbol) => symbol.to_string(),
            Err(_) => "error".to_string(),
        }
    }

    #[test]
    fn common_spellings_are_read() {
        for (text, expected) in [
            ("BTCUSDT", "BTC/USDT"),
            (" btc/usdt ", "BTC/USDT"),
            ("BTC-USDT", "BTC/USDT"),
            ("btc_usdt", "BTC/USDT"),
            ("BTCUSDC", "BTC/USDC"),
            ("BTCUSD", "BTC/USD"),
            ("BTCFDUSD", "BTC/FDUSD"),
            ("BNBUSD", "BNB/USD"),
            ("DOTUSD", "DOT/USD"),
            ("BNB/BUSD", "BNB/BUSD"),
            ("ETHBTC", "ETH/BTC"),
            ("WBTCBTC", "WBTC/BTC"),
            ("USDCUSDT", "USDC/USDT"),
            ("1000PEPEUSDT", "1000PEPE/USDT"),
            ("币安人生USDT", "币安人生/USDT"),
            ("BTC/USDT:USDT", "BTC/USDT:USDT"),
            ("BTC/USD:BTC", "BTC/USD:BTC"),
            ("BTC-USDT-SWAP", "BTC/USDT:USDT"),
            ("BTC-USD-SWAP", "BTC/USD:BTC"),
            ("XYZ-TSLA/USDC:USDC", "XYZ-TSLA/USDC:USDC"),
        ] {
            assert_eq!(read(text), expected, "{text}");
        }
    }

    #[test]
    fn what_is_not_a_pair_is_an_error() {
        for text in [
            "",
            "BTC",
            "WIF",
            "USDT",
            "BUSD",
            "WBTC",
            "STETH",
            "币安人生",
            "/USDT",
            "BTC/",
            "BTC/USDT:",
            "BTC/USDT/USDC",
            "BTC USDT",
            "BTC-PERPETUAL",
            "BTCUSD_PERP",
            "BTC_USDC-PERPETUAL",
            "BTCPERP",
            "XBTUSDTM",
            "BTC-30JAN26",
            "BTCUSDT_260327",
            "BTC-USDT-260327",
            "BTC/USDT:USDT-260327",
            "BTC/USDT:USDT-260327-100000-C",
        ] {
            assert_eq!(read(text), "error", "{text}");
        }
    }

    #[test]
    fn a_symbol_reads_what_it_writes() {
        let symbols = [
            Symbol::spot("btc", "usdt").unwrap(),
            Symbol::perp("BTC", "USDT", "USDT").unwrap(),
            Symbol::perp("BTC", "USD", "BTC").unwrap(),
        ];
        for symbol in symbols {
            assert_eq!(symbol.to_string().parse(), Ok(symbol.clone()));
            let json = serde_json::to_string(&symbol).unwrap();
            assert_eq!(json, format!("\"{symbol}\""));
            assert_eq!(serde_json::from_str::<Symbol>(&json).unwrap(), symbol);
        }
        assert!(serde_json::from_str::<Symbol>("\"BTC\"").is_err());
    }

    #[test]
    fn parts_are_checked() {
        assert!(Symbol::spot("", "USDT").is_err());
        assert!(Symbol::spot("BTC", "USDT:USDT").is_err());
        assert!(Symbol::perp("BTC", "USDT", "").is_err());
        let error = Symbol::spot("BTC/USDT", "USDT").unwrap_err().to_string();
        assert!(error.contains("BTC/USDT/USDT"), "{error}");
    }

    #[test]
    fn an_inverse_perpetual_settles_in_its_coin() {
        assert!("BTC/USD:BTC".parse::<Symbol>().unwrap().is_inverse());
        assert!(!"BTC/USDT:USDT".parse::<Symbol>().unwrap().is_inverse());
        assert!(!"BTC/USDT".parse::<Symbol>().unwrap().is_inverse());
    }
}
