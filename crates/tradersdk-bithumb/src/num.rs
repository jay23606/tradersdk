//! Numbers and times as Bithumb writes them.

use rust_decimal::Decimal;
use serde::de::Error;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use tradersdk_core::num::parse_decimal;

/// Bithumb dates are Korean time, which has no summer time.
const KST_US: i64 = 9 * 3_600 * 1_000_000;

fn text(raw: &RawValue) -> &str {
    raw.get().trim_matches('"')
}

/// A number, written as a number or as text. It never passes through a float.
pub(crate) fn dec<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let raw = Box::<RawValue>::deserialize(d)?;
    parse_decimal(text(&raw)).ok_or_else(|| D::Error::custom(format!("not a number: {raw}")))
}

/// The same for a field that may be absent, `null` or empty.
pub(crate) fn dec_opt<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    let Some(raw) = Option::<Box<RawValue>>::deserialize(d)? else {
        return Ok(None);
    };
    match text(&raw) {
        "" | "null" => Ok(None),
        value => parse_decimal(value)
            .map(Some)
            .ok_or_else(|| D::Error::custom(format!("not a number: {raw}"))),
    }
}

/// Days from 1970-01-01 to a date.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

/// The date of a number of days from 1970-01-01.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days - era * 146_097;
    let year_of_era = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = (shifted + 2) % 12 + 1;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// `2024-07-14T13:35:41+09:00`, with or without a fraction and an offset.
/// Without an offset the time is UTC.
pub(crate) fn time_us(text: &str) -> Option<i64> {
    let number = |from: usize, to: usize| text.get(from..to)?.parse::<i64>().ok();
    let day = days_from_civil(number(0, 4)?, number(5, 7)?, number(8, 10)?);
    let seconds = day * 86_400 + number(11, 13)? * 3_600 + number(14, 16)? * 60 + number(17, 19)?;
    let mut rest = text.get(19..)?;
    let mut micros = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        let padded = format!("{:0<6}", &fraction[..digits]);
        micros = padded.get(..6)?.parse::<i64>().ok()?;
        rest = &fraction[digits..];
    }
    let offset = match rest {
        "" | "Z" => 0,
        _ => {
            let sign = match rest.get(..1)? {
                "+" => 1,
                "-" => -1,
                _ => return None,
            };
            let hours: i64 = rest.get(1..3)?.parse().ok()?;
            let minutes: i64 = rest.get(4..6)?.parse().ok()?;
            sign * (hours * 3_600 + minutes * 60)
        }
    };
    Some((seconds - offset) * 1_000_000 + micros)
}

/// Korean time of a moment, to the second, as the `to` of candles takes it.
pub(crate) fn kst_text(us: i64) -> String {
    let seconds = (us.saturating_add(KST_US)).div_euclid(1_000_000);
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    let of_day = seconds.rem_euclid(86_400);
    let (hour, minute, second) = (of_day / 3_600, of_day / 60 % 60, of_day % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_read_with_their_offset() {
        let utc = 1_720_931_741_000_000;
        assert_eq!(time_us("2024-07-14T13:35:41+09:00"), Some(utc));
        assert_eq!(time_us("2024-07-14T04:35:41"), Some(utc));
        assert_eq!(time_us("2024-07-14T04:35:41.25Z"), Some(utc + 250_000));
        assert_eq!(time_us("yesterday"), None);
    }

    #[test]
    fn the_end_of_a_window_is_korean_time() {
        assert_eq!(kst_text(1_720_931_741_999_999), "2024-07-14T13:35:41");
        assert_eq!(kst_text(1_735_657_200_000_000), "2025-01-01T00:00:00");
    }
}
