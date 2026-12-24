//! Reading a history from a moment on.
//!
//! Exchanges answer a question about the past with the newest entries of a
//! stretch of time, a page at a time and often for a week at most. A caller who
//! wants the first entries since a moment needs the oldest ones.

use std::future::Future;
use std::time::Duration;

use crate::error::ExchangeResult;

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
/// that [is the shortest](Window::is_shortest) has to be read to its end.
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
        let window = Window { start_us, end_us };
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

#[cfg(test)]
mod tests {
    use super::*;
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

    #[test]
    fn milliseconds_stay_inside_the_window() {
        let window = |start_us, end_us| Window { start_us, end_us }.ms();
        assert_eq!(window(1_000, 2_999), (1, 2));
        assert_eq!(window(1_001, 3_000), (2, 3));
    }
}
