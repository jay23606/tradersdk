//! The name an exchange gives to a pair.
//!
//! The names follow the naming rules of the exchanges, without asking them.
//! They fit the common pairs. For orders use the list of the exchange,
//! `Exchange::instruments()`: only it knows what is really listed.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use tradersdk_core::{Symbol, SymbolError, UnknownName};

/// Supported exchanges for symbol formatting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Exchange {
    Bybit,
    Binance,
    BingX,
    Hyperliquid,
    OKX,
    Gate,
    MEXC,
    Bitget,
    Kraken,
    Kucoin,
    Deribit,
    Phemex,
    XT,
    HTX,
    Bitfinex,
    Lbank,
    Weex,
    Ourbit,
    Upbit,
    Whitebit,
    Bithumb,
    Cryptocom,
    Gemini,
    Bitflyer,
}

/// Why a pair has no name on an exchange.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    /// The text is not a trading pair.
    #[error(transparent)]
    Symbol(#[from] SymbolError),
    /// The exchange is not known.
    #[error(transparent)]
    Exchange(#[from] UnknownName),
    /// The exchange has no such market, or its name cannot be worked out.
    #[error("{symbol} has no name on {exchange}: {reason}")]
    Unsupported {
        /// The exchange.
        exchange: Exchange,
        /// The pair.
        symbol: Symbol,
        /// What is missing.
        reason: &'static str,
    },
}

impl Exchange {
    /// Every exchange.
    pub const ALL: [Self; 24] = [
        Self::Bybit,
        Self::Binance,
        Self::BingX,
        Self::Hyperliquid,
        Self::OKX,
        Self::Gate,
        Self::MEXC,
        Self::Bitget,
        Self::Kraken,
        Self::Kucoin,
        Self::Deribit,
        Self::Phemex,
        Self::XT,
        Self::HTX,
        Self::Bitfinex,
        Self::Lbank,
        Self::Weex,
        Self::Ourbit,
        Self::Upbit,
        Self::Whitebit,
        Self::Bithumb,
        Self::Cryptocom,
        Self::Gemini,
        Self::Bitflyer,
    ];

    /// The name used in `create_exchange` and in configuration files.
    pub fn name(self) -> &'static str {
        match self {
            Exchange::Bybit => "bybit",
            Exchange::Binance => "binance",
            Exchange::BingX => "bingx",
            Exchange::Hyperliquid => "hyperliquid",
            Exchange::OKX => "okx",
            Exchange::Gate => "gate",
            Exchange::MEXC => "mexc",
            Exchange::Bitget => "bitget",
            Exchange::Kraken => "kraken",
            Exchange::Kucoin => "kucoin",
            Exchange::Deribit => "deribit",
            Exchange::Phemex => "phemex",
            Exchange::XT => "xt",
            Exchange::HTX => "htx",
            Exchange::Bitfinex => "bitfinex",
            Exchange::Lbank => "lbank",
            Exchange::Weex => "weex",
            Exchange::Ourbit => "ourbit",
            Exchange::Upbit => "upbit",
            Exchange::Whitebit => "whitebit",
            Exchange::Bithumb => "bithumb",
            Exchange::Cryptocom => "cryptocom",
            Exchange::Gemini => "gemini",
            Exchange::Bitflyer => "bitflyer",
        }
    }

    /// The name of a pair on this exchange. A pair with a settlement currency is
    /// a perpetual, a pair without one is spot.
    ///
    /// # Examples
    /// ```
    /// use tradersdk_trading::symbol::Exchange;
    ///
    /// let spot = "BTC/USDT".parse().unwrap();
    /// let perp = "BTC/USDT:USDT".parse().unwrap();
    /// assert_eq!(Exchange::OKX.format_symbol(&spot).unwrap(), "BTC-USDT");
    /// assert_eq!(Exchange::OKX.format_symbol(&perp).unwrap(), "BTC-USDT-SWAP");
    /// assert_eq!(Exchange::Kucoin.format_symbol(&perp).unwrap(), "XBTUSDTM");
    /// assert_eq!(Exchange::Phemex.format_symbol(&spot).unwrap(), "sBTCUSDT");
    /// ```
    pub fn format_symbol(self, symbol: &Symbol) -> Result<String, FormatError> {
        let (base, quote) = (symbol.base(), symbol.quote());
        let result = match symbol.settle() {
            None => self.spot(base, quote),
            Some(settle) if settle == base && quote == "USD" => self.inverse(base),
            Some(settle) if settle == quote => self.linear(base, quote),
            Some(_) => Err("it settles in neither its quote currency nor, for USD, its coin"),
        };
        result.map_err(|reason| FormatError::Unsupported {
            exchange: self,
            symbol: symbol.clone(),
            reason,
        })
    }

    fn spot(self, base: &str, quote: &str) -> Result<String, &'static str> {
        Ok(match self {
            Self::Binance
            | Self::Bybit
            | Self::Bitget
            | Self::MEXC
            | Self::Weex
            | Self::Ourbit
            | Self::Gemini => format!("{base}{quote}"),
            Self::OKX | Self::Kucoin | Self::BingX => format!("{base}-{quote}"),
            Self::Upbit | Self::Bithumb => format!("{quote}-{base}"),
            Self::Gate | Self::Deribit | Self::Whitebit | Self::Cryptocom | Self::Bitflyer => {
                format!("{base}_{quote}")
            }
            Self::HTX => format!("{base}{quote}").to_lowercase(),
            Self::Lbank | Self::XT => format!("{base}_{quote}").to_lowercase(),
            Self::Phemex => format!("s{base}{quote}"),
            Self::Kraken => format!("{}{}", kraken_spot(base), kraken_spot(quote)),
            Self::Bitfinex => {
                let (base, quote) = (bitfinex(base), bitfinex(quote));
                let colon = if base.len() > 3 || quote.len() > 3 {
                    ":"
                } else {
                    ""
                };
                format!("t{base}{colon}{quote}")
            }
            Self::Hyperliquid => {
                return Err("its spot pairs have numbers, see its instrument list")
            }
        })
    }

    /// A perpetual that settles in its quote currency.
    fn linear(self, base: &str, quote: &str) -> Result<String, &'static str> {
        if quote == "USD" && !matches!(self, Self::Kraken | Self::Cryptocom) {
            return Err("it has no regular name for a perpetual in USD, see the instrument list");
        }
        Ok(match self {
            Self::Bybit | Self::Bitget if quote == "USDC" => format!("{base}PERP"),
            Self::Binance
            | Self::Bybit
            | Self::Bitget
            | Self::Phemex
            | Self::Lbank
            | Self::Weex => format!("{base}{quote}"),
            Self::OKX => format!("{base}-{quote}-SWAP"),
            Self::BingX | Self::HTX => format!("{base}-{quote}"),
            Self::Gate | Self::MEXC | Self::Ourbit => format!("{base}_{quote}"),
            Self::XT => format!("{base}_{quote}").to_lowercase(),
            Self::Kucoin => format!("{}{quote}M", xbt(base)),
            Self::Deribit => format!("{base}_{quote}-PERPETUAL"),
            Self::Bitfinex => format!("t{}F0:{}F0", bitfinex(base), bitfinex(quote)),
            Self::Kraken if quote == "USD" => format!("PF_{}USD", xbt(base)),
            Self::Cryptocom if quote == "USD" => format!("{base}USD-PERP"),
            Self::Kraken | Self::Cryptocom => return Err("its perpetuals are quoted in USD"),
            Self::Hyperliquid if quote == "USDC" => base.to_string(),
            Self::Hyperliquid => return Err("its perpetuals are quoted in USDC"),
            Self::Whitebit if quote == "USDT" => format!("{base}_PERP"),
            Self::Whitebit => return Err("its perpetuals are quoted in USDT"),
            Self::Gemini if quote == "GUSD" => format!("{base}GUSDPERP"),
            Self::Gemini => return Err("its perpetuals are quoted in GUSD"),
            Self::Bitflyer if (base, quote) == ("BTC", "JPY") => "FX_BTC_JPY".to_string(),
            Self::Bitflyer => return Err("its only perpetual is BTC/JPY"),
            Self::Upbit | Self::Bithumb => return Err("it has spot pairs only"),
        })
    }

    /// A perpetual in USD that settles in its coin.
    fn inverse(self, base: &str) -> Result<String, &'static str> {
        Ok(match self {
            Self::Binance => format!("{base}USD_PERP"),
            Self::Bybit | Self::Bitget => format!("{base}USD"),
            Self::OKX => format!("{base}-USD-SWAP"),
            Self::BingX | Self::HTX => format!("{base}-USD"),
            Self::Gate | Self::MEXC | Self::Ourbit => format!("{base}_USD"),
            Self::XT => format!("{base}_usd").to_lowercase(),
            Self::Kucoin => format!("{}USDM", xbt(base)),
            Self::Deribit => format!("{base}-PERPETUAL"),
            Self::Kraken => format!("PI_{}USD", xbt(base)),
            Self::Phemex => return Err("its names in USD are irregular, see the instrument list"),
            Self::Bitfinex
            | Self::Hyperliquid
            | Self::Lbank
            | Self::Weex
            | Self::Whitebit
            | Self::Cryptocom
            | Self::Gemini
            | Self::Bitflyer => return Err("no perpetual that settles in its coin"),
            Self::Upbit | Self::Bithumb => return Err("it has spot pairs only"),
        })
    }
}

/// Bitcoin is XBT on the futures of KuCoin and on Kraken.
fn xbt(coin: &str) -> &str {
    match coin {
        "BTC" => "XBT",
        other => other,
    }
}

fn kraken_spot(coin: &str) -> &str {
    match coin {
        "DOGE" => "XDG",
        other => xbt(other),
    }
}

fn bitfinex(coin: &str) -> &str {
    match coin {
        "USDT" => "UST",
        "USDC" => "UDC",
        other => other,
    }
}

impl fmt::Display for Exchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Exchange {
    type Err = UnknownName;

    fn from_str(name: &str) -> Result<Self, UnknownName> {
        let wanted = name.trim();
        Self::ALL
            .into_iter()
            .find(|exchange| exchange.name().eq_ignore_ascii_case(wanted))
            .ok_or_else(|| UnknownName::new("a supported exchange", name))
    }
}

/// The base coin of a pair, in any spelling [`Symbol`] reads.
///
/// # Examples
/// ```
/// use tradersdk_trading::symbol::extract_base_symbol;
///
/// assert_eq!(extract_base_symbol("BTCUSDT").unwrap(), "BTC");
/// assert_eq!(extract_base_symbol("btc-usdc").unwrap(), "BTC");
/// assert_eq!(extract_base_symbol("BTC-USDT-SWAP").unwrap(), "BTC");
/// assert!(extract_base_symbol("BTC").is_err());
/// ```
pub fn extract_base_symbol(symbol: &str) -> Result<String, SymbolError> {
    Ok(symbol.parse::<Symbol>()?.base().to_string())
}

/// The name of a pair on an exchange, both given as text.
///
/// The quote currency is kept. A bare coin, an unknown exchange and a market the
/// exchange does not have are errors.
///
/// # Examples
/// ```
/// use tradersdk_trading::symbol::format_symbol_for_exchange;
///
/// assert_eq!(format_symbol_for_exchange("SOLUSDC", "okx").unwrap(), "SOL-USDC");
/// assert_eq!(format_symbol_for_exchange("SOL/USDT:USDT", "okx").unwrap(), "SOL-USDT-SWAP");
/// assert!(format_symbol_for_exchange("SOLUSDT", "nowhere").is_err());
/// ```
pub fn format_symbol_for_exchange(symbol: &str, exchange: &str) -> Result<String, FormatError> {
    let exchange: Exchange = exchange.parse()?;
    exchange.format_symbol(&symbol.parse()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NONE: &str = "-";

    fn name(exchange: Exchange, symbol: &str) -> String {
        exchange
            .format_symbol(&symbol.parse().unwrap())
            .unwrap_or_else(|_| NONE.to_string())
    }

    #[test]
    fn exchange_names_round_trip() {
        for exchange in Exchange::ALL {
            assert_eq!(exchange.to_string().parse(), Ok(exchange));
            assert_eq!(exchange.name().to_uppercase().parse(), Ok(exchange));
        }
        assert!("unknown".parse::<Exchange>().is_err());
    }

    /// Names read from the public market lists of the exchanges in December 2026.
    #[test]
    fn names_match_the_exchanges() {
        // BTC/USDT, BTC/USDC, BTC/USDT:USDT, BTC/USDC:USDC, BTC/USD:BTC
        for (exchange, expected) in [
            (
                "binance",
                ["BTCUSDT", "BTCUSDC", "BTCUSDT", "BTCUSDC", "BTCUSD_PERP"],
            ),
            (
                "bybit",
                ["BTCUSDT", "BTCUSDC", "BTCUSDT", "BTCPERP", "BTCUSD"],
            ),
            (
                "okx",
                [
                    "BTC-USDT",
                    "BTC-USDC",
                    "BTC-USDT-SWAP",
                    "BTC-USDC-SWAP",
                    "BTC-USD-SWAP",
                ],
            ),
            (
                "gate",
                ["BTC_USDT", "BTC_USDC", "BTC_USDT", "BTC_USDC", "BTC_USD"],
            ),
            (
                "bitget",
                ["BTCUSDT", "BTCUSDC", "BTCUSDT", "BTCPERP", "BTCUSD"],
            ),
            (
                "mexc",
                ["BTCUSDT", "BTCUSDC", "BTC_USDT", "BTC_USDC", "BTC_USD"],
            ),
            (
                "bingx",
                ["BTC-USDT", "BTC-USDC", "BTC-USDT", "BTC-USDC", "BTC-USD"],
            ),
            (
                "kucoin",
                ["BTC-USDT", "BTC-USDC", "XBTUSDTM", "XBTUSDCM", "XBTUSDM"],
            ),
            (
                "htx",
                ["btcusdt", "btcusdc", "BTC-USDT", "BTC-USDC", "BTC-USD"],
            ),
            (
                "phemex",
                ["sBTCUSDT", "sBTCUSDC", "BTCUSDT", "BTCUSDC", NONE],
            ),
            ("kraken", ["XBTUSDT", "XBTUSDC", NONE, NONE, "PI_XBTUSD"]),
            (
                "deribit",
                [
                    "BTC_USDT",
                    "BTC_USDC",
                    "BTC_USDT-PERPETUAL",
                    "BTC_USDC-PERPETUAL",
                    "BTC-PERPETUAL",
                ],
            ),
            (
                "bitfinex",
                ["tBTCUST", "tBTCUDC", "tBTCF0:USTF0", "tBTCF0:UDCF0", NONE],
            ),
            (
                "lbank",
                ["btc_usdt", "btc_usdc", "BTCUSDT", "BTCUSDC", NONE],
            ),
            (
                "xt",
                ["btc_usdt", "btc_usdc", "btc_usdt", "btc_usdc", "btc_usd"],
            ),
            ("weex", ["BTCUSDT", "BTCUSDC", "BTCUSDT", "BTCUSDC", NONE]),
            ("hyperliquid", [NONE, NONE, NONE, "BTC", NONE]),
            (
                "ourbit",
                ["BTCUSDT", "BTCUSDC", "BTC_USDT", "BTC_USDC", "BTC_USD"],
            ),
            ("upbit", ["USDT-BTC", "USDC-BTC", NONE, NONE, NONE]),
            ("whitebit", ["BTC_USDT", "BTC_USDC", "BTC_PERP", NONE, NONE]),
            ("bithumb", ["USDT-BTC", "USDC-BTC", NONE, NONE, NONE]),
            ("cryptocom", ["BTC_USDT", "BTC_USDC", NONE, NONE, NONE]),
            ("gemini", ["BTCUSDT", "BTCUSDC", NONE, NONE, NONE]),
            ("bitflyer", ["BTC_USDT", "BTC_USDC", NONE, NONE, NONE]),
        ] {
            let exchange: Exchange = exchange.parse().unwrap();
            let names = [
                "BTC/USDT",
                "BTC/USDC",
                "BTC/USDT:USDT",
                "BTC/USDC:USDC",
                "BTC/USD:BTC",
            ]
            .map(|symbol| name(exchange, symbol));
            assert_eq!(names, expected, "{exchange}");
        }
    }

    #[test]
    fn coins_with_another_name() {
        assert_eq!(name(Exchange::Kraken, "DOGE/USD"), "XDGUSD");
        assert_eq!(name(Exchange::Kraken, "ETH/BTC"), "ETHXBT");
        assert_eq!(name(Exchange::Kraken, "DOGE/USD:USD"), "PF_DOGEUSD");
        assert_eq!(name(Exchange::Kucoin, "DOGE/USDT:USDT"), "DOGEUSDTM");
        assert_eq!(name(Exchange::Bitfinex, "BTC/USD"), "tBTCUSD");
        assert_eq!(name(Exchange::Bitfinex, "DOGE/USDT"), "tDOGE:UST");
        assert_eq!(name(Exchange::Upbit, "BTC/KRW"), "KRW-BTC");
        assert_eq!(name(Exchange::Bitflyer, "BTC/JPY"), "BTC_JPY");
        assert_eq!(name(Exchange::Bitflyer, "BTC/JPY:JPY"), "FX_BTC_JPY");
        assert_eq!(name(Exchange::Bitflyer, "ETH/JPY:JPY"), NONE);
        assert_eq!(name(Exchange::Gemini, "BTC/USD"), "BTCUSD");
        assert_eq!(name(Exchange::Gemini, "BTC/GUSD:GUSD"), "BTCGUSDPERP");
        assert_eq!(name(Exchange::Cryptocom, "BTC/USD:USD"), "BTCUSD-PERP");
        assert_eq!(name(Exchange::Bithumb, "BTC/KRW"), "KRW-BTC");
    }

    #[test]
    fn a_market_without_a_name_is_an_error() {
        for exchange in Exchange::ALL {
            assert_eq!(name(exchange, "BTC/USDT:BTC"), NONE, "{exchange}");
            assert_eq!(name(exchange, "ETH/USD:USDT"), NONE, "{exchange}");
            if !matches!(exchange, Exchange::Kraken | Exchange::Cryptocom) {
                assert_eq!(name(exchange, "BTC/USD:USD"), NONE, "{exchange}");
            }
        }
        let error = format_symbol_for_exchange("BTC/USDT:USDT", "kraken").unwrap_err();
        assert_eq!(
            error.to_string(),
            "BTC/USDT:USDT has no name on kraken: its perpetuals are quoted in USD"
        );
    }

    #[test]
    fn nothing_is_guessed() {
        // The quote currency was replaced by USDT before.
        assert_eq!(
            format_symbol_for_exchange("BTCUSD", "bybit").unwrap(),
            "BTCUSD"
        );
        assert_eq!(
            format_symbol_for_exchange("BTCUSDC", "gate").unwrap(),
            "BTC_USDC"
        );
        assert!(matches!(
            format_symbol_for_exchange("SOL", "bybit"),
            Err(FormatError::Symbol(_))
        ));
        assert!(matches!(
            format_symbol_for_exchange("SOLUSDT", "foobar"),
            Err(FormatError::Exchange(_))
        ));
    }

    #[test]
    fn the_base_coin_is_found_in_any_alphabet() {
        assert_eq!(extract_base_symbol("币安人生USDT").unwrap(), "币安人生");
        assert_eq!(extract_base_symbol("sol_usdt").unwrap(), "SOL");
        assert!(extract_base_symbol("币安人生").is_err());
    }
}
