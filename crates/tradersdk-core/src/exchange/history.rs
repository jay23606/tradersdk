//! Reading a history from a moment on.
//!
//! Exchanges answer a question about the past with the newest entries of a
//! stretch of time, a page at a time and often for a week at most. A caller who
//! wants the first entries since a moment needs the oldest ones.

use std::future::Future;
use std::time::Duration;

use super::{Candle, Interval};
use crate::error::ExchangeResult;
use crate::utils::timestamp_us;

/// A stretch of time in microseconds, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    /// First moment.
    pub start_us: i64,
    /// Last moment.
    pub end_us: i64,
}

impl Window {
    /// The shortest window [`history_from`] asks for, in microseconds.
    const SHORTEST: i64 = 1_000_000;

    /// Whether the window will not be made any shorter. The adapter then reads
    /// all of its pages.
    #[must_use]
    pub fn is_shortest(&self) -> bool {
        self.end_us - self.start_us < Self::SHORTEST
    }

    /// The window to ask the exchange for. One without a whole second in it
    /// would begin after its end once an adapter has rounded both to seconds or
    /// milliseconds, and exchanges refuse that. The last second up to its end
    /// is asked for instead.
    fn to_ask(self) -> Self {
        let whole = self.end_us.div_euclid(Self::SHORTEST) * Self::SHORTEST;
        if whole >= self.start_us {
            return self;
        }
        Self {
            start_us: self.end_us - Self::SHORTEST + 1,
            ..self
        }
    }

    /// Both ends in milliseconds, inside the window.
    #[must_use]
    pub fn ms(&self) -> (i64, i64) {
        (
            self.start_us.div_euclid(1_000) + i64::from(self.start_us.rem_euclid(1_000) > 0),
            self.end_us.div_euclid(1_000),
        )
    }
}

/// What the exchange returned for a window.
#[derive(Debug, Clone, PartialEq)]
pub struct Part<T> {
    /// Entries, oldest first. With `complete: false` the newest of the window.
    pub entries: Vec<T>,
    /// Whether these are all entries of the window.
    pub complete: bool,
}

/// The first `limit` entries between two moments, oldest first.
///
/// `fetch` reads one window, no longer than `longest`. It reads one page and
/// says whether there was more; then a shorter window is asked for. Only a window
/// that [is the shortest](Window::is_shortest) has to be read to its end. Every
/// window has a whole second in it, so it may begin a moment before `since_us`.
/// Entries from before are left out here.
pub async fn history_from<T, F, R>(
    since_us: i64,
    until_us: i64,
    longest: Duration,
    limit: u32,
    time_us: impl Fn(&T) -> i64,
    mut fetch: F,
) -> ExchangeResult<Vec<T>>
where
    F: FnMut(Window) -> R,
    R: Future<Output = ExchangeResult<Part<T>>>,
{
    let limit = limit as usize;
    let longest = i64::try_from(longest.as_micros())
        .unwrap_or(i64::MAX)
        .max(Window::SHORTEST);
    let mut found: Vec<T> = Vec::new();
    let mut start_us = since_us;
    let mut span = longest;
    let mut page = None;
    while found.len() < limit && start_us <= until_us {
        let end_us = start_us.saturating_add(span - 1).min(until_us);
        let window = Window { start_us, end_us }.to_ask();
        let mut part = fetch(window).await?;
        part.entries
            .retain(|entry| (start_us..=end_us).contains(&time_us(entry)));
        if !part.complete && !window.is_shortest() {
            // The page covers the end of the window. A window as long as three
            // quarters of that should fit into one page.
            let length = end_us - start_us + 1;
            let covered = part
                .entries
                .iter()
                .map(&time_us)
                .min()
                .map_or(0, |oldest| end_us - oldest);
            span = (covered / 4 * 3)
                .clamp(length / 16, length / 2)
                .max(Window::SHORTEST);
            page = Some(part.entries.len());
            continue;
        }
        if page.is_none_or(|page| part.entries.len() * 2 <= page) {
            span = span.saturating_mul(2).min(longest);
        }
        found.extend(part.entries);
        start_us = end_us.saturating_add(1);
    }
    found.truncate(limit);
    Ok(found)
}

/// The first moment since which there are entries, in steps from `since_us`.
///
/// Exchanges keep some histories for a limited time. Walking through the empty
/// years before them takes thousands of requests, and this search about twenty.
/// `filled` says whether the page that begins at a moment has entries. That has
/// to hold for every page from the first entry up to `until_us`. `None` when no
/// page has any.
pub async fn first_filled<F, R>(
    since_us: i64,
    until_us: i64,
    step: Duration,
    mut filled: F,
) -> ExchangeResult<Option<i64>>
where
    F: FnMut(i64) -> R,
    R: Future<Output = ExchangeResult<bool>>,
{
    if since_us > until_us {
        return Ok(None);
    }
    let step = i64::try_from(step.as_micros()).unwrap_or(i64::MAX).max(1);
    let steps = until_us.saturating_sub(since_us) / step + 1;
    let (mut low, mut high) = (0, steps);
    while low < high {
        let middle = low + (high - low) / 2;
        match filled(since_us + middle * step).await? {
            true => high = middle,
            false => low = middle + 1,
        }
    }
    Ok((low < steps).then_some(since_us + low * step))
}

/// Candles since a moment, or the newest ones, oldest first.
///
/// `fetch` reads the candles that open inside a window, at most as many as the
/// number says, and without a window the newest ones. An answer holds up to
/// `newest` candles without a window and up to `page` with one. No window is
/// longer than `page` candles, so an answer is always whole. Exchanges leave
/// candles out without a word when a window holds more of them.
///
/// Years before the first candle cost about twenty requests, see
/// [`first_filled`].
pub async fn candles_from<F, R>(
    interval: Interval,
    since_us: Option<i64>,
    limit: u32,
    newest: u32,
    page: u32,
    fetch: F,
) -> ExchangeResult<Vec<Candle>>
where
    F: Fn(Option<Window>, u32) -> R,
    R: Future<Output = ExchangeResult<Vec<Candle>>>,
{
    let opened = |candle: &Candle| candle.open_us;
    let last = |mut candles: Vec<Candle>| {
        candles.sort_by_key(opened);
        let extra = candles.len().saturating_sub(limit as usize);
        candles.drain(..extra);
        candles
    };
    if limit == 0 {
        return Ok(Vec::new());
    }
    if since_us.is_none() && limit <= newest {
        return Ok(last(fetch(None, limit).await?));
    }
    let length = i64::try_from(interval.to_seconds()).unwrap_or(i64::MAX / 1_000_000) * 1_000_000;
    let longest = length.saturating_mul(page.max(1).into());
    let window = |start_us: i64, until_us: i64| {
        let end_us = start_us.saturating_add(longest - 1).min(until_us);
        Window { start_us, end_us }.to_ask()
    };
    let mut until = timestamp_us();
    // In the length of `limit` candles as many of them open.
    let mut since = since_us.unwrap_or_else(|| {
        let back = length.saturating_mul(limit.into()) - 1;
        until.saturating_sub(back)
    });
    if since > until {
        return Ok(Vec::new());
    }
    let first = window(since, until);
    let mut ready = Some(fetch(Some(first), page).await?);
    if ready.as_ref().is_some_and(Vec::is_empty) && first.end_us < until {
        // The history begins later. Up to its last candle no page is empty.
        let Some(newest) = fetch(None, 1).await?.iter().map(opened).max() else {
            return Ok(Vec::new());
        };
        until = newest;
        // Up to the next opening time: an exchange may refuse every start before
        // its first candle, and a start inside that candle would miss it.
        since = since.saturating_add(until.saturating_sub(since).rem_euclid(length.max(1)));
        let step = Duration::from_micros(length.unsigned_abs());
        let filled = |start| {
            let found = fetch(Some(window(start, until)), 1);
            async move { Ok(!found.await?.is_empty()) }
        };
        let Some(start) = first_filled(since, until, step, filled).await? else {
            return Ok(Vec::new());
        };
        since = start;
        ready = None;
    }
    let longest = Duration::from_micros(longest.unsigned_abs());
    let found = history_from(since, until, longest, limit, opened, |window| {
        let ready = ready.take();
        let page = ready.is_none().then(|| fetch(Some(window), page));
        async move {
            let mut entries = match page {
                Some(page) => page.await?,
                None => ready.unwrap_or_default(),
            };
            entries.sort_by_key(opened);
            Ok(Part {
                entries,
                complete: true,
            })
        }
    })
    .await?;
    Ok(last(found))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use std::sync::Mutex;

    /// An exchange with entries at these moments and pages of `page` entries.
    async fn read(
        entries: &[i64],
        page: usize,
        since_us: i64,
        limit: u32,
    ) -> (Vec<i64>, Vec<Window>) {
        let asked = Mutex::new(Vec::new());
        let found = history_from(
            since_us,
            1_000_000_000,
            Duration::from_secs(100),
            limit,
            |at| *at,
            |window: Window| {
                asked.lock().unwrap().push(window);
                let all: Vec<i64> = entries
                    .iter()
                    .copied()
                    .filter(|at| (window.start_us..=window.end_us).contains(at))
                    .collect();
                let complete = window.is_shortest() || all.len() <= page;
                let from = if complete { 0 } else { all.len() - page };
                let entries = all[from..].to_vec();
                async move { Ok(Part { entries, complete }) }
            },
        )
        .await
        .unwrap();
        (found, asked.into_inner().unwrap())
    }

    #[tokio::test]
    async fn a_quiet_history_is_read_window_by_window() {
        let entries = [5, 350_000_000, 999_000_000];
        let (found, asked) = read(&entries, 10, 0, 10).await;
        assert_eq!(found, entries);
        assert_eq!(
            asked.len(),
            11,
            "1000 s in windows of 100 s and the last moment"
        );
        assert!(asked
            .windows(2)
            .all(|pair| pair[1].start_us == pair[0].end_us + 1));
        assert!(asked
            .iter()
            .all(|window| window.end_us - window.start_us < 100_000_000));
    }

    #[tokio::test]
    async fn the_first_entries_come_even_from_a_busy_history() {
        // Ten entries a second for 1000 seconds, and 500 at one moment.
        let mut entries: Vec<i64> = (0..10_000).map(|i| i * 100_000).collect();
        entries.extend([7_000_000; 500]);
        entries.sort_unstable();
        let (found, asked) = read(&entries, 50, 2_000_000, 700).await;
        assert_eq!(found, entries[20..720]);
        assert!(asked.len() < 40, "{} requests", asked.len());
    }

    #[tokio::test]
    async fn nothing_is_asked_when_nothing_is_wanted() {
        assert_eq!(read(&[1, 2], 10, 0, 0).await, (vec![], vec![]));
        assert_eq!(read(&[1, 2], 10, 1_000_000_001, 5).await, (vec![], vec![]));
        assert_eq!(read(&[1, 2, 3], 10, 2, 1).await.0, [2]);
    }

    /// What is left after the last whole window can be a few microseconds long.
    #[tokio::test]
    async fn no_window_is_too_short_to_be_asked_for() {
        const UNTIL: i64 = 999_000_700;
        let longest = Duration::from_secs(100);
        for (since, entries, expected) in [
            // Ten windows of 100 s and 300 microseconds.
            (UNTIL - 1_000_000_299, vec![5, UNTIL], vec![5, UNTIL]),
            (UNTIL, vec![UNTIL - 1, UNTIL], vec![UNTIL]),
            (UNTIL - 600, vec![UNTIL - 601, UNTIL - 1], vec![UNTIL - 1]),
        ] {
            let read = |window: Window| {
                let (start, end) = window.ms();
                assert!(start <= end, "{window:?}");
                assert!(window.end_us - window.start_us < 100_000_000);
                let mut entries = entries.clone();
                entries.retain(|at| (window.start_us..=window.end_us).contains(at));
                let complete = true;
                async move { Ok(Part { entries, complete }) }
            };
            let found = history_from(since, UNTIL, longest, 10, |at| *at, read).await;
            assert_eq!(found.unwrap(), expected, "{since}");
        }
    }

    #[tokio::test]
    async fn the_first_page_with_entries_is_searched() {
        let step = Duration::from_micros(10);
        for (first, since, expected) in [
            (0, 5, Some(5)),
            (123_456, 5, Some(123_455)),
            (999_995, 5, Some(999_995)),
            (2_000_000, 5, None),
            (0, 1_000_001, None),
        ] {
            let asked = Mutex::new(0);
            let found = first_filled(since, 1_000_000, step, |start| {
                *asked.lock().unwrap() += 1;
                async move { Ok(start + 9 >= first) }
            })
            .await
            .unwrap();
            assert_eq!(found, expected, "{first}");
            assert!(*asked.lock().unwrap() <= 17, "{first}");
        }
    }

    const MINUTE: i64 = 60_000_000;

    /// An exchange with a candle a minute from `first` on. An answer holds 20
    /// candles, 50 without a window. Returns the opening times and the number
    /// of requests.
    async fn minutes(first: i64, since: Option<i64>, limit: u32) -> (Vec<i64>, usize) {
        minutes_since(first, i64::MIN, since, limit).await
    }

    /// The same of an exchange with no answer to a start before `earliest`.
    async fn minutes_since(
        first: i64,
        earliest: i64,
        since: Option<i64>,
        limit: u32,
    ) -> (Vec<i64>, usize) {
        let asked = Mutex::new(0);
        let now = timestamp_us();
        let candle = |open_us| Candle {
            open_us,
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::ONE,
            turnover: None,
        };
        let found = candles_from(Interval::M1, since, limit, 50, 20, |window, most| {
            *asked.lock().unwrap() += 1;
            let (start, end, page) = match window {
                Some(window) => (window.start_us, window.end_us, 20),
                None => (first, now, 50),
            };
            let second = end.div_euclid(1_000_000) * 1_000_000;
            assert!(
                window.is_none() || start <= second,
                "no whole second in {window:?}"
            );
            assert!(most <= page, "{most} candles");
            assert!(window.is_none_or(|_| end - start < 20 * MINUTE));
            let start = start.max(first).div_euclid(MINUTE)
                + i64::from(start.max(first).rem_euclid(MINUTE) > 0);
            let end = end.min(now).div_euclid(MINUTE);
            let refused = window.is_some_and(|window| window.start_us < earliest);
            // Newest first, as many exchanges answer.
            let candles = (start..=end)
                .rev()
                .filter(|_| !refused)
                .take(most as usize)
                .map(|minute| candle(minute * MINUTE))
                .collect();
            async move { Ok(candles) }
        })
        .await
        .unwrap();
        let times = found.iter().map(|candle| candle.open_us).collect();
        (times, asked.into_inner().unwrap())
    }

    #[tokio::test]
    async fn candles_come_oldest_first_and_without_holes() {
        let year = 365 * 24 * 60 * MINUTE;
        let last = timestamp_us().div_euclid(MINUTE) * MINUTE;
        let first = last - year;
        let row = |from: i64, count: i64| (0..count).map(|i| from + i * MINUTE).collect::<Vec<_>>();
        // The newest ones, in one request and in several.
        let (found, asked) = minutes(first, None, 50).await;
        assert_eq!((found.len(), asked), (50, 1));
        assert!(found.windows(2).all(|pair| pair[1] - pair[0] == MINUTE));
        let (found, asked) = minutes(first, None, 130).await;
        assert_eq!(found.len(), 130);
        assert!(*found.last().unwrap() >= last);
        assert!(found.windows(2).all(|pair| pair[1] - pair[0] == MINUTE));
        assert!(asked <= 8, "{asked} requests");
        // Whole pages, and nothing is asked for after the last of them.
        let (found, asked) = minutes(first, None, 100).await;
        assert_eq!((found.len(), asked), (100, 5));
        assert!(*found.last().unwrap() >= last);
        // From a moment inside the history, and from one between two candles.
        assert_eq!(
            minutes(first, Some(first + 90 * MINUTE), 45).await,
            (row(first + 90 * MINUTE, 45), 3)
        );
        assert_eq!(
            minutes(first, Some(first + 1), 5).await.0,
            row(first + MINUTE, 5)
        );
        // From ten years before the first candle.
        let (found, asked) = minutes(first, Some(first - 10 * year), 45).await;
        assert_eq!(found, row(first, 45));
        assert!(asked < 35, "{asked} requests");
        // Nothing yet, nothing wanted.
        assert!(minutes(last + year, Some(first), 5).await.0.is_empty());
        assert_eq!(minutes(first, Some(last + year), 5).await, (vec![], 0));
        assert_eq!(minutes(first, None, 0).await, (vec![], 0));
    }

    /// The archive of BingX refuses a request that starts before its first candle.
    #[tokio::test]
    async fn the_first_candle_is_found_when_earlier_starts_are_refused() {
        let year = 365 * 24 * 60 * MINUTE;
        let first = timestamp_us().div_euclid(MINUTE) * MINUTE - year;
        for since in [first - year, first - year - 1, first - year + 17, first - 1] {
            let (found, _) = minutes_since(first, first, Some(since), 3).await;
            let expected = [first, first + MINUTE, first + 2 * MINUTE];
            assert_eq!(found, expected, "{}", first - since);
        }
    }

    #[test]
    fn milliseconds_stay_inside_the_window() {
        let window = |start_us, end_us| Window { start_us, end_us }.ms();
        assert_eq!(window(1_000, 2_999), (1, 2));
        assert_eq!(window(1_001, 3_000), (2, 3));
    }
}
