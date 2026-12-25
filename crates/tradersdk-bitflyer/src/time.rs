//! The times of bitFlyer: UTC, mostly without a zone.

/// Microseconds of `2026-12-24T19:26:29.507`, with or without `Z`. Digits past
/// the microsecond are cut. `None` for any other shape, a zone offset included.
pub(crate) fn parse_us(text: &str) -> Option<i64> {
    let text = text.strip_suffix('Z').unwrap_or(text);
    let (date, clock) = text.split_once('T')?;
    let mut date = date.split('-');
    let (year, month, day) = (
        number(date.next()?)?,
        number(date.next()?)?,
        number(date.next()?)?,
    );
    let (clock, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    let mut clock = clock.split(':');
    let (hour, minute, second) = (
        number(clock.next()?)?,
        number(clock.next()?)?,
        number(clock.next()?)?,
    );
    let valid = (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && hour < 24
        && minute < 60
        && second <= 60;
    if !valid || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let digits: String = fraction.chars().chain("000000".chars()).take(6).collect();
    let seconds = days(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
    Some(seconds * 1_000_000 + number(&digits)?)
}

/// Microseconds of an HTTP `Date` header: `Fri, 25 Dec 2026 02:33:00 GMT`.
pub(crate) fn parse_http_date_us(text: &str) -> Option<i64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let mut parts = text.split_once(", ")?.1.split(' ');
    let (day, month, year, clock) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    let month = MONTHS.iter().position(|name| *name == month)? + 1;
    parse_us(&format!("{year}-{month:02}-{day}T{clock}"))
}

/// The `from` and `to` parameter of a query, to the second.
pub(crate) fn format(us: i64) -> String {
    let seconds = us.div_euclid(1_000_000);
    let (days, rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (hour, minute, second) = (rest / 3_600, rest / 60 % 60, rest % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}")
}

fn number(text: &str) -> Option<i64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// Days since 1970-01-01.
fn days(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_shapes_of_bitflyer_are_utc() {
        let us = Some(1_798_140_389_507_000);
        assert_eq!(parse_us("2026-12-24T19:26:29.507"), us);
        assert_eq!(parse_us("2026-12-24T19:26:29.5070001Z"), us);
        assert_eq!(parse_us("1970-01-01T00:00:00"), Some(0));
        assert_eq!(parse_us("2026-12-24T19:26:29+09:00"), None);
        assert_eq!(parse_us("2026-12-24 19:26:29"), None);
    }

    #[test]
    fn a_time_is_written_as_it_is_read() {
        for text in ["2024-02-29T23:59:59", "2026-12-25T00:00:00"] {
            assert_eq!(format(parse_us(text).unwrap()), text);
        }
        let us = parse_us("2026-12-25T02:33:00");
        assert_eq!(parse_http_date_us("Fri, 25 Dec 2026 02:33:00 GMT"), us);
    }
}
