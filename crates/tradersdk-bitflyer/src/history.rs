//! Lists longer than one page.

use std::future::Future;

use tradersdk_core::exchange::*;

use crate::config::NAME;
use crate::wire::{invalid, FundingPast};

/// Rows of one page of orders, fills and funding rates.
pub(crate) const PAGE: usize = 500;

/// Most pages of one list.
const PAGES: usize = 100;

/// Pages of a list that is read newest first, by the id of its rows.
///
/// `fetch` reads the rows with an id below the given one. `enough` sees each
/// page and says that older rows are not wanted. A list that cannot be read as
/// far as asked is an error, never a shorter list.
pub(crate) async fn by_id<T, F, R>(
    mut fetch: F,
    id: impl Fn(&T) -> i64,
    mut enough: impl FnMut(&[T]) -> ExchangeResult<bool>,
) -> ExchangeResult<Vec<T>>
where
    F: FnMut(Option<i64>) -> R,
    R: Future<Output = ExchangeResult<Vec<T>>>,
{
    let mut rows = Vec::new();
    let mut before = None;
    for _ in 0..PAGES {
        let page = fetch(before).await?;
        let full = page.len() >= PAGE;
        let stop = enough(&page)?;
        // Open orders have the id 0.
        let oldest = page.iter().map(&id).filter(|id| *id > 0).min();
        rows.extend(page);
        if !full || stop {
            return Ok(rows);
        }
        match oldest {
            Some(oldest) if before.is_none_or(|before| oldest < before) => before = Some(oldest),
            _ => return Err(invalid("a page that does not lead further back")),
        }
    }
    Err(too_long())
}

pub(crate) fn too_long() -> ExchangeError {
    let message = "the list is longer than this call reads; ask since a later time";
    ExchangeError::new(ErrorKind::Exchange, NAME, message)
}

/// Keep the first `limit` entries from `since`, or the newest `limit` without
/// it, oldest first.
pub(crate) fn window<T>(
    mut entries: Vec<T>,
    since_us: Option<i64>,
    limit: u32,
    time_us: impl Fn(&T) -> i64,
) -> Vec<T> {
    entries.retain(|entry| since_us.is_none_or(|since| time_us(entry) >= since));
    entries.sort_by_key(&time_us);
    let limit = limit as usize;
    match since_us {
        Some(_) => entries.truncate(limit),
        None => {
            entries.drain(..entries.len().saturating_sub(limit));
        }
    }
    entries
}

/// Which way the funding history is walked.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Edge {
    /// The oldest rows calculated at or after this moment.
    From(i64),
    /// The newest rows calculated at or before this moment, or of all.
    To(Option<i64>),
}

/// Funding rates that were paid by `now_us`. A rate is calculated 8 hours
/// before it is paid, and the address filters by the calculation.
pub(crate) async fn funding<F, R>(
    symbol: &str,
    since_us: Option<i64>,
    limit: u32,
    now_us: i64,
    mut fetch: F,
) -> ExchangeResult<Vec<FundingRate>>
where
    F: FnMut(Edge) -> R,
    R: Future<Output = ExchangeResult<Vec<FundingPast>>>,
{
    const SECOND: i64 = 1_000_000;
    let mut found = Vec::new();
    if limit == 0 {
        return Ok(found);
    }
    let mut edge = match since_us {
        Some(since) => Edge::From(since - crate::wire::FUNDING_US - 3_600 * SECOND),
        None => Edge::To(None),
    };
    for _ in 0..PAGES {
        let page = fetch(edge).await?;
        let full = page.len() >= PAGE;
        let mut calculated = Vec::with_capacity(page.len());
        for row in page {
            calculated.push(row.calculated_us()?);
            let rate = row.rate(symbol.to_owned())?;
            let wanted = since_us.is_none_or(|since| rate.funding_us >= since);
            if wanted && rate.funding_us <= now_us {
                found.push(rate);
            }
        }
        if !full || found.len() >= limit as usize {
            return Ok(window(found, since_us, limit, |rate| rate.funding_us));
        }
        let next = match edge {
            Edge::From(_) => calculated.iter().max().map(|us| Edge::From(us + SECOND)),
            Edge::To(_) => calculated
                .iter()
                .min()
                .map(|us| Edge::To(Some(us - SECOND))),
        };
        edge = next.ok_or_else(|| invalid("an empty full page"))?;
    }
    Err(too_long())
}
