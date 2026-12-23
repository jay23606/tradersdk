//! Strict readers for the numbers, times and ids exchanges send.
//!
//! Exchanges send the same field as `"1.5"`, `1.5`, `"1.5e-7"`, `""` or `null`.
//! Every reader here accepts the forms that carry a value and fails on the
//! rest, so a missing price is an error and never a zero.
//!
//! ```
//! use rust_decimal::Decimal;
//! use serde::Deserialize;
//! use tradersdk_core::num;
//!
//! #[derive(Deserialize)]
//! struct Row {
//!     #[serde(with = "num::dec")]
//!     price: Decimal,
//!     #[serde(default, with = "num::dec_opt")]
//!     mark: Option<Decimal>,
//!     #[serde(with = "num::ms")]
//!     ts_us: i64,
//! }
//!
//! let row: Row = serde_json::from_str(r#"{"price":"1.5e-7","mark":"","ts_us":"1700000000123"}"#)?;
//! assert_eq!(row.price.to_string(), "0.00000015");
//! assert_eq!(row.mark, None);
//! assert_eq!(row.ts_us, 1_700_000_000_123_000);
//! assert!(serde_json::from_str::<Row>(r#"{"price":"","ts_us":1}"#).is_err());
//! # Ok::<(), serde_json::Error>(())
//! ```

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::de::{Deserializer, Error, Unexpected, Visitor};
use std::fmt;
use std::str::FromStr;

/// Read a decimal, plain or scientific. `None` when it is not a number.
pub fn parse_decimal(text: &str) -> Option<Decimal> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let value = if text.contains(['e', 'E']) {
        Decimal::from_scientific(text).ok()?
    } else {
        Decimal::from_str(text).ok()?
    };
    Some(value.normalize())
}

/// The decimal a float prints as: `0.1` becomes `0.1`, not `0.1000000000000000055`.
///
/// `None` for NaN, for an infinity and for a value out of range.
pub fn decimal_from_f64(value: f64) -> Option<Decimal> {
    if !value.is_finite() {
        return None;
    }
    parse_decimal(&format!("{value}"))
}

/// The nearest float.
pub fn decimal_to_f64(value: Decimal) -> f64 {
    value.to_f64().unwrap_or(f64::NAN)
}

/// A decimal as exchanges expect it: no exponent, no trailing zeros.
pub fn plain(value: Decimal) -> String {
    value.normalize().to_string()
}

/// A field that may hold a string, a number or nothing.
enum Scalar {
    Text(String),
    Int(i128),
    Float(f64),
    Nothing,
}

impl Scalar {
    fn read<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ScalarVisitor;

        impl<'de> Visitor<'de> for ScalarVisitor {
            type Value = Scalar;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a number or a string")
            }
            fn visit_str<E: Error>(self, value: &str) -> Result<Scalar, E> {
                let value = value.trim();
                Ok(if value.is_empty() {
                    Scalar::Nothing
                } else {
                    Scalar::Text(value.to_string())
                })
            }
            fn visit_i64<E: Error>(self, value: i64) -> Result<Scalar, E> {
                Ok(Scalar::Int(value.into()))
            }
            fn visit_u64<E: Error>(self, value: u64) -> Result<Scalar, E> {
                Ok(Scalar::Int(value.into()))
            }
            fn visit_f64<E: Error>(self, value: f64) -> Result<Scalar, E> {
                Ok(Scalar::Float(value))
            }
            fn visit_unit<E: Error>(self) -> Result<Scalar, E> {
                Ok(Scalar::Nothing)
            }
            fn visit_none<E: Error>(self) -> Result<Scalar, E> {
                Ok(Scalar::Nothing)
            }
            fn visit_some<D: Deserializer<'de>>(self, inner: D) -> Result<Scalar, D::Error> {
                inner.deserialize_any(ScalarVisitor)
            }
        }

        deserializer.deserialize_any(ScalarVisitor)
    }

    fn decimal<E: Error>(self) -> Result<Option<Decimal>, E> {
        let bad = |text: &str| E::invalid_value(Unexpected::Str(text), &"a decimal number");
        match self {
            Self::Nothing => Ok(None),
            Self::Text(text) => parse_decimal(&text).map(Some).ok_or_else(|| bad(&text)),
            Self::Int(value) => Decimal::try_from_i128_with_scale(value, 0)
                .map(Some)
                .map_err(|_| bad(&value.to_string())),
            Self::Float(value) => decimal_from_f64(value)
                .map(Some)
                .ok_or_else(|| E::invalid_value(Unexpected::Float(value), &"a decimal number")),
        }
    }

    fn integer<E: Error>(self) -> Result<Option<i64>, E> {
        let Some(value) = self.decimal::<E>()? else {
            return Ok(None);
        };
        if !value.is_integer() {
            return Err(E::custom(format!("{value} is not a whole number")));
        }
        value
            .to_i64()
            .map(Some)
            .ok_or_else(|| E::custom(format!("{value} is out of range")))
    }

    fn text(self) -> Option<String> {
        match self {
            Self::Nothing => None,
            Self::Text(text) => Some(text),
            Self::Int(value) => Some(value.to_string()),
            Self::Float(value) => Some(value.to_string()),
        }
    }
}

fn missing<E: Error>() -> E {
    E::custom("the value is empty")
}

macro_rules! readers {
    ($(#[$doc:meta])* $name:ident, $(#[$doc_opt:meta])* $name_opt:ident, $type:ty, $scalar:ident => $read:expr) => {
        $(#[$doc])*
        pub mod $name {
            use super::*;
            /// Read the field. An empty value is an error.
            pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<$type, D::Error> {
                super::$name_opt::deserialize(d)?.ok_or_else(missing)
            }
        }
        $(#[$doc_opt])*
        pub mod $name_opt {
            use super::*;
            /// Read the field. An empty value is `None`, a wrong one is an error.
            pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<$type>, D::Error> {
                let $scalar = Scalar::read(d)?;
                $read
            }
        }
    };
}

readers!(
    /// A decimal number that must be there.
    dec,
    /// A decimal number that may be missing. Add `#[serde(default)]`.
    dec_opt,
    Decimal,
    scalar => scalar.decimal()
);
readers!(
    /// A whole number that must be there.
    int,
    /// A whole number that may be missing. Add `#[serde(default)]`.
    int_opt,
    i64,
    scalar => scalar.integer()
);
readers!(
    /// A time in milliseconds, read as microseconds.
    ms,
    /// A time in milliseconds that may be missing, read as microseconds.
    ms_opt,
    i64,
    scalar => scaled(scalar, 1_000)
);
readers!(
    /// A time in seconds, with or without a fraction, read as microseconds.
    secs,
    /// A time in seconds that may be missing, read as microseconds.
    secs_opt,
    i64,
    scalar => scaled(scalar, 1_000_000)
);
readers!(
    /// An id sent as a string or as a number.
    text,
    /// An id that may be missing or empty.
    text_opt,
    String,
    scalar => Ok(scalar.text())
);

/// A time in units of `factor` microseconds. Zero means "no time" everywhere.
fn scaled<E: Error>(scalar: Scalar, factor: i64) -> Result<Option<i64>, E> {
    let Some(value) = scalar.decimal::<E>()? else {
        return Ok(None);
    };
    if value.is_zero() {
        return Ok(None);
    }
    value
        .checked_mul(Decimal::from(factor))
        .and_then(|us| us.trunc().to_i64())
        .map(Some)
        .ok_or_else(|| E::custom(format!("{value} is not a time")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct Row {
        #[serde(default, with = "dec_opt")]
        d: Option<Decimal>,
        #[serde(default, with = "int_opt")]
        i: Option<i64>,
        #[serde(default, with = "ms_opt")]
        ms: Option<i64>,
        #[serde(default, with = "secs_opt")]
        s: Option<i64>,
        #[serde(default, with = "text_opt")]
        id: Option<String>,
    }

    fn row(json: &str) -> Row {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn decimals_come_from_strings_numbers_and_exponents() {
        for (json, expected) in [
            (r#"{"d":"0.10"}"#, "0.1"),
            (r#"{"d":0.1}"#, "0.1"),
            (r#"{"d":1e-7}"#, "0.0000001"),
            (r#"{"d":"1E-7"}"#, "0.0000001"),
            (r#"{"d":"1.2e3"}"#, "1200"),
            (r#"{"d":65000}"#, "65000"),
            (r#"{"d":"-3"}"#, "-3"),
        ] {
            assert_eq!(plain(row(json).d.unwrap()), expected, "{json}");
        }
    }

    #[test]
    fn nothing_is_none_and_never_zero() {
        for json in [r#"{}"#, r#"{"d":null}"#, r#"{"d":""}"#, r#"{"d":" "}"#] {
            assert_eq!(row(json).d, None, "{json}");
        }
    }

    #[test]
    fn a_wrong_value_is_an_error() {
        for json in [
            r#"{"d":"--"}"#,
            r#"{"d":"abc"}"#,
            r#"{"d":[1]}"#,
            r#"{"i":"1.5"}"#,
        ] {
            assert!(serde_json::from_str::<Row>(json).is_err(), "{json}");
        }
    }

    #[test]
    fn times_become_microseconds() {
        assert_eq!(
            row(r#"{"ms":"1700000000123"}"#).ms,
            Some(1_700_000_000_123_000)
        );
        assert_eq!(
            row(r#"{"s":1700000000.123456}"#).s,
            Some(1_700_000_000_123_456)
        );
        assert_eq!(row(r#"{"s":"1700000000"}"#).s, Some(1_700_000_000_000_000));
        assert_eq!(row(r#"{"ms":0}"#).ms, None);
    }

    #[test]
    fn ids_and_whole_numbers() {
        assert_eq!(
            row(r#"{"id":18446744073709551615}"#).id.unwrap(),
            "18446744073709551615"
        );
        assert_eq!(row(r#"{"id":"a-1"}"#).id.unwrap(), "a-1");
        assert_eq!(row(r#"{"id":""}"#).id, None);
        assert_eq!(row(r#"{"i":"25.0"}"#).i, Some(25));
    }

    #[test]
    fn floats_keep_the_digits_they_print() {
        assert_eq!(
            decimal_from_f64(0.1 + 0.2).unwrap().to_string(),
            "0.30000000000000004"
        );
        assert_eq!(decimal_from_f64(0.29).unwrap().to_string(), "0.29");
        assert_eq!(decimal_from_f64(f64::NAN), None);
        assert_eq!(decimal_from_f64(f64::INFINITY), None);
    }
}
