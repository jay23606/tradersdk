//! Numbers and times as Kraken writes them.
//!
//! The WebSockets and the contract API send numbers as JSON numbers. They are
//! read from their text, never through a float.

use rust_decimal::Decimal;
use serde::de::Error;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use tradersdk_core::num::{parse_decimal, plain};

/// The text of a number, without the quotes of a string.
fn text(raw: &RawValue) -> &str {
    raw.get().trim_matches('"')
}

/// A number that has to be there.
pub(crate) fn dec<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
    let raw = Box::<RawValue>::deserialize(deserializer)?;
    parse_decimal(text(&raw)).ok_or_else(|| D::Error::custom(format!("not a number: {raw}")))
}

/// A number that may be absent, `null` or empty.
pub(crate) fn dec_opt<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Decimal>, D::Error> {
    let raw = Option::<Box<RawValue>>::deserialize(deserializer)?;
    match raw.as_deref().map(text) {
        None | Some("" | "null") => Ok(None),
        Some(value) => parse_decimal(value)
            .map(Some)
            .ok_or_else(|| D::Error::custom(format!("not a number: {value}"))),
    }
}

/// A number to send, as a JSON number with every digit.
pub(crate) fn json(value: Decimal) -> Box<RawValue> {
    RawValue::from_string(plain(value)).expect("a decimal is a JSON number")
}

/// Microseconds since 1970 of a time such as `2026-01-02T03:04:05.123456789Z`.
pub(crate) fn rfc3339_us(text: &str) -> Option<i64> {
    let rest = text
        .strip_suffix('Z')
        .or_else(|| text.strip_suffix("+00:00"))?;
    let (date, time) = rest.split_once('T')?;
    let mut date = date.splitn(3, '-').map(|part| part.parse::<i64>().ok());
    let (year, month, day) = (date.next()??, date.next()??, date.next()??);
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut time = time.splitn(3, ':').map(|part| part.parse::<i64>().ok());
    let (hour, minute, second) = (time.next()??, time.next()??, time.next()??);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    if !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let micros = format!("{fraction:0<6}")[..6].parse::<i64>().ok()?;
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second;
    Some(seconds * 1_000_000 + micros)
}

/// Days from 1970-01-01 in the Gregorian calendar.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

/// Microseconds of a time in seconds with a fraction, such as `1616666559.8974`.
pub(crate) fn seconds_us(value: Decimal) -> Option<i64> {
    let us = value.checked_mul(Decimal::from(1_000_000))?;
    rust_decimal::prelude::ToPrimitive::to_i64(&us.trunc())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_read() {
        for (text, us) in [
            ("1970-01-01T00:00:00.000000Z", 0),
            ("2023-09-22T10:33:05.709993Z", 1_695_378_785_709_993),
            ("2024-02-29T23:59:59.000001Z", 1_709_251_199_000_001),
        ] {
            assert_eq!(rfc3339_us(text), Some(us), "{text}");
        }
        assert_eq!(
            rfc3339_us("2023-09-22T10:33:05Z"),
            Some(1_695_378_785_000_000)
        );
        assert_eq!(
            rfc3339_us("2023-09-22T10:33:05.318297123Z"),
            Some(1_695_378_785_318_297)
        );
        assert_eq!(rfc3339_us("2023-09-22 10:33:05"), None);
    }

    #[test]
    fn numbers_keep_every_digit() {
        #[derive(Deserialize)]
        struct Row {
            #[serde(deserialize_with = "dec")]
            price: Decimal,
        }
        for (text, expected) in [
            ("0.1234567891234567891", "0.1234567891234567891"),
            ("\"64000.50\"", "64000.5"),
            ("1e-10", "0.0000000001"),
        ] {
            let row: Row = serde_json::from_str(&format!("{{\"price\":{text}}}")).unwrap();
            assert_eq!(row.price.to_string(), expected);
            assert_eq!(json(row.price).get(), expected);
        }
    }
}
