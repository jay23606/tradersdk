//! Utility functions for exchange operations.

use hmac::{Hmac, Mac};
use rust_decimal::RoundingStrategy;
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Sign a message with HMAC-SHA256.
///
/// Used for authenticating API requests to exchanges.
///
/// # Example
/// ```
/// use tradersdk_core::utils::hmac_sign;
///
/// let signature = hmac_sign("secret_key", "message_to_sign");
/// assert_eq!(signature.len(), 64); // 32 bytes = 64 hex chars
/// ```
pub fn hmac_sign(secret: &str, message: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC can take key of any size");
    mac.update(message.as_bytes());

    let result = mac.finalize();
    hex::encode(result.into_bytes())
}

/// Sign a message with HMAC-SHA256 and return base64.
pub fn hmac_sign_base64(secret: &str, message: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC can take key of any size");
    mac.update(message.as_bytes());

    let result = mac.finalize();
    base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        result.into_bytes(),
    )
}

/// Get current timestamp in milliseconds.
pub fn timestamp_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Get current timestamp in seconds.
pub fn timestamp_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Format a quantity with `precision` decimals, rounded towards zero.
///
/// ```
/// use tradersdk_core::utils::format_quantity;
///
/// assert_eq!(format_quantity(0.29, 2), "0.29");
/// assert_eq!(format_quantity(1.23456789, 4), "1.2345");
/// ```
pub fn format_quantity(quantity: f64, precision: u8) -> String {
    let precision = u32::from(precision);
    match crate::num::decimal_from_f64(quantity) {
        Some(quantity) => {
            let cut = quantity.round_dp_with_strategy(precision, RoundingStrategy::ToZero);
            format!("{cut:.width$}", width = precision as usize)
        }
        None => quantity.to_string(),
    }
}

/// Format price to exchange precision.
pub fn format_price(price: f64, precision: u8) -> String {
    format!("{:.prec$}", price, prec = precision as usize)
}

/// Parse symbol into base and quote currencies.
///
/// Handles formats like "BTCUSDT", "BTC/USDT", "BTC-USDT"
pub fn parse_symbol(symbol: &str) -> Option<(String, String)> {
    let symbol = symbol.to_uppercase();

    // Handle BTC/USDT or BTC-USDT format
    if symbol.contains('/') {
        let parts: Vec<&str> = symbol.split('/').collect();
        if parts.len() == 2 {
            return Some((parts[0].to_string(), parts[1].to_string()));
        }
    }

    if symbol.contains('-') {
        let parts: Vec<&str> = symbol.split('-').collect();
        if parts.len() == 2 {
            return Some((parts[0].to_string(), parts[1].to_string()));
        }
    }

    // Handle BTCUSDT format
    let quote_currencies = ["USDT", "USDC", "BUSD", "USD", "BTC", "ETH"];
    for quote in quote_currencies {
        if symbol.ends_with(quote) {
            let base = &symbol[..symbol.len() - quote.len()];
            if !base.is_empty() {
                return Some((base.to_string(), quote.to_string()));
            }
        }
    }

    None
}

/// Normalize symbol to standard format (BTCUSDT).
pub fn normalize_symbol(symbol: &str) -> String {
    let symbol = symbol.to_uppercase();
    symbol.replace("/", "").replace("-", "").replace("_", "")
}

/// Calculate slippage percentage.
pub fn calculate_slippage(expected_price: f64, actual_price: f64) -> f64 {
    if expected_price == 0.0 {
        return 0.0;
    }
    ((actual_price - expected_price) / expected_price).abs() * 100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Test cases 1 and 2 of RFC 4231, and a key longer than a block. The last
    /// one was computed with Python: the long keys of the RFC are not text.
    #[test]
    fn signatures_match_rfc_4231() {
        let cases = [
            (
                "\x0b".repeat(20),
                "Hi There",
                "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
                "sDRMYdjbOFNcqK/OrwvxK4gdwgDJgz2nJuk3bC4yz/c=",
            ),
            (
                "Jefe".to_string(),
                "what do ya want for nothing?",
                "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
                "W9zBRr9gdU5qBCQmCJV1x1oAPwidJzmDnexYuWTsOEM=",
            ),
            (
                "k".repeat(131),
                "Test Using Larger Than Block-Size Key",
                "46ac33ede86549300c0bf2805f311de06f51067bcac093c959fafa72295111ae",
                "Rqwz7ehlSTAMC/KAXzEd4G9RBnvKwJPJWfr6cilREa4=",
            ),
        ];
        for (key, data, hex, base64) in cases {
            assert_eq!(hmac_sign(&key, data), hex);
            assert_eq!(hmac_sign_base64(&key, data), base64);
        }
    }

    #[test]
    fn test_format_quantity() {
        assert_eq!(format_quantity(1.23456789, 4), "1.2345");
        assert_eq!(format_quantity(0.001, 8), "0.00100000");
    }

    #[test]
    fn test_parse_symbol() {
        assert_eq!(
            parse_symbol("BTCUSDT"),
            Some(("BTC".to_string(), "USDT".to_string()))
        );
        assert_eq!(
            parse_symbol("BTC/USDT"),
            Some(("BTC".to_string(), "USDT".to_string()))
        );
        assert_eq!(
            parse_symbol("BTC-USDT"),
            Some(("BTC".to_string(), "USDT".to_string()))
        );
        assert_eq!(
            parse_symbol("ETHBTC"),
            Some(("ETH".to_string(), "BTC".to_string()))
        );
    }

    #[test]
    fn test_normalize_symbol() {
        assert_eq!(normalize_symbol("BTC/USDT"), "BTCUSDT");
        assert_eq!(normalize_symbol("BTC-USDT"), "BTCUSDT");
        assert_eq!(normalize_symbol("btcusdt"), "BTCUSDT");
    }

    #[test]
    fn test_calculate_slippage() {
        assert_eq!(calculate_slippage(100.0, 101.0), 1.0);
        assert_eq!(calculate_slippage(100.0, 99.0), 1.0);
    }
}
