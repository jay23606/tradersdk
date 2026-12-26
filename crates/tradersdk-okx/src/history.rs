//! Lists. OKX gives them newest first and in pages.

use std::time::Duration;

use serde::de::DeserializeOwned;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::Access;
use crate::trader::OkxTrader;
use crate::wire::{AlgoRow, CandleRow, FillRow, FundingRow, InterestPoint, OrderRow};

const DAY_MS: i64 = 86_400_000;

const CANDLES: usize = 300;
/// How many of the last candles the faster of the two endpoints has.
const RECENT_CANDLES: i64 = 1_400;
const FUNDING_RATES: usize = 400;
const INTERESTS: usize = 100;
/// The size of a page of orders and fills.
pub(crate) const ORDERS: usize = 100;

/// Ordinary history of orders and fills, less a minute for the way of a request.
/// Older entries are in the archive, which has three months.
const RECENT_ORDERS_MS: i64 = 7 * DAY_MS - 60_000;
const RECENT_FILLS_MS: i64 = 3 * DAY_MS - 60_000;
const ARCHIVED_MS: i64 = 89 * DAY_MS;

/// Kinds of algo orders that the adapter can cancel. A list takes these
/// together or one of them.
pub(crate) const ALGO_KINDS: [&str; 2] = ["conditional,oco", "trigger"];

/// Ways for an algo order to end without making an order.
const ENDED_ALGOS: [&str; 2] = ["canceled", "order_failed"];

fn now_ms() -> i64 {
    timestamp_ms()
}

/// How many entries to read of a window: a page, or all of the shortest one.
fn wanted(window: Window, page: usize) -> usize {
    match window.is_shortest() {
        true => usize::MAX,
        false => page,
    }
}

fn bar(interval: Interval) -> &'static str {
    match interval {
        Interval::M1 => "1m",
        Interval::M3 => "3m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1H",
        Interval::H2 => "2H",
        Interval::H4 => "4H",
        // From here on those of UTC, not of Hong Kong.
        Interval::H6 => "6Hutc",
        Interval::H12 => "12Hutc",
        Interval::D1 => "1Dutc",
        Interval::W1 => "1Wutc",
    }
}

/// Rows of a list, newest first.
pub(crate) struct Listing<T> {
    pub rows: Vec<T>,
    /// Whether the list has nothing older.
    pub complete: bool,
}

impl OkxTrader {
    /// Read pages of `path?query` until there are `wanted` rows or no more.
    /// `cursor` is what a row is named by to ask for those after it.
    pub(crate) async fn pages<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &str,
        cursor: fn(&T) -> &str,
        wanted: usize,
    ) -> ExchangeResult<Listing<T>> {
        let mut rows: Vec<T> = Vec::new();
        loop {
            let after = match rows.last() {
                Some(row) => format!("&after={}", cursor(row)),
                None => String::new(),
            };
            let query = format!("{query}&limit={ORDERS}{after}");
            let page: Vec<T> = self.api().get(Access::Signed, path, &query).await?;
            let complete = page.len() < ORDERS;
            rows.extend(page);
            if complete || rows.len() >= wanted {
                return Ok(Listing { rows, complete });
            }
        }
    }

    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let limit = limit as usize;
        let query = format!("instId={}&bar={}", instrument.native, bar(interval));
        let step = interval.to_seconds() as i64 * 1_000;
        let page = |recent: bool, times: String, size: usize| {
            let query = format!("{query}&limit={size}{times}");
            async move {
                let path = match recent {
                    true => "/api/v5/market/candles",
                    false => "/api/v5/market/history-candles",
                };
                let rows: Vec<CandleRow> = self.api().get(Access::Public, path, &query).await?;
                rows.into_iter()
                    .map(|row| row.candle(instrument))
                    .collect::<ExchangeResult<Vec<_>>>()
            }
        };
        let mut found: Vec<Candle> = Vec::new();
        let Some(since) = since_us else {
            let mut recent = true;
            while found.len() < limit {
                let size = (limit - found.len()).min(CANDLES);
                let before = found
                    .last()
                    .map(|oldest| format!("&after={}", oldest.open_us / 1_000));
                let rows = page(recent, before.unwrap_or_default(), size).await?;
                let more = rows.len() == size;
                found.extend(rows);
                match (more, recent) {
                    (true, _) => {}
                    (false, true) => recent = false,
                    (false, false) => break,
                }
            }
            found.reverse();
            return Ok(found);
        };
        // Forward, one window of time after another.
        let now = now_ms();
        let mut from = (since.max(0) + 999) / 1_000;
        let mut span = CANDLES as i64;
        while found.len() < limit && from <= now {
            let end = from.saturating_add(span.saturating_mul(step));
            let recent = from >= now - RECENT_CANDLES * step;
            let after = |end: i64| format!("&before={}&after={end}", from - 1);
            let mut rows = page(recent, after(end), CANDLES).await?;
            // A wide window that is full has more, further back.
            let mut full = span > CANDLES as i64 && rows.len() == CANDLES;
            while full {
                let oldest = rows.last().map_or(end, |candle| candle.open_us / 1_000);
                let older = page(recent, after(oldest), CANDLES).await?;
                full = older.len() == CANDLES;
                rows.extend(older);
            }
            if rows.is_empty() {
                if end > now {
                    break;
                }
                // Nothing here, as before a listing: look further at once.
                span = span.saturating_mul(4);
                continue;
            }
            rows.reverse();
            found.extend(rows);
            from = end;
            span = CANDLES as i64;
        }
        found.truncate(limit);
        Ok(found)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let page = |times: String, size: usize| {
            let query = format!("instId={}&limit={size}{times}", instrument.native);
            async move {
                let path = "/api/v5/public/funding-rate-history";
                let rows: Vec<FundingRow> = self.api().get(Access::Public, path, &query).await?;
                rows.into_iter()
                    .map(|row| row.rate(instrument.symbol.clone()))
                    .collect::<ExchangeResult<Vec<_>>>()
            }
        };
        if let Some(since) = since_us {
            let read = |window: Window| {
                let (start, end) = window.ms();
                let times = format!("&before={}&after={}", start - 1, end + 1);
                let page = page(times, FUNDING_RATES);
                async move {
                    let mut entries = page.await?;
                    entries.reverse();
                    Ok(Part {
                        complete: entries.len() < FUNDING_RATES,
                        entries,
                    })
                }
            };
            let time = |rate: &FundingRate| rate.funding_us;
            let now = now_ms() * 1_000;
            return history_from(since, now, Duration::MAX, limit, time, read).await;
        }
        let mut found: Vec<FundingRate> = Vec::new();
        while found.len() < limit as usize {
            let size = (limit as usize - found.len()).min(FUNDING_RATES);
            let before = found
                .last()
                .map(|oldest| format!("&after={}", oldest.funding_us / 1_000));
            let rates = page(before.unwrap_or_default(), size).await?;
            let more = rates.len() == size;
            found.extend(rates);
            if !more {
                break;
            }
        }
        found.reverse();
        Ok(found)
    }

    pub(crate) async fn read_open_interest(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        if matches!(interval, Interval::M1 | Interval::M3) {
            return Err(self.unsupported(&format!("open interest every {interval:?}")));
        }
        let page = |times: String| {
            let query = format!(
                "instId={}&period={}&limit={INTERESTS}{times}",
                instrument.native,
                bar(interval)
            );
            async move {
                let path = "/api/v5/rubik/stat/contracts/open-interest-history";
                let rows: Vec<InterestPoint> = self.api().get(Access::Public, path, &query).await?;
                rows.into_iter()
                    .map(|row| row.interest(instrument))
                    .collect::<ExchangeResult<Vec<_>>>()
            }
        };
        let at = |interest: &OpenInterest| interest.ts_us.unwrap_or_default();
        if let Some(since) = since_us {
            let read = |window: Window| {
                let (start, end) = window.ms();
                let page = page(format!("&begin={start}&end={end}"));
                async move {
                    let mut entries = page.await?;
                    entries.reverse();
                    Ok(Part {
                        complete: entries.len() < INTERESTS,
                        entries,
                    })
                }
            };
            let now = now_ms() * 1_000;
            return history_from(since, now, Duration::MAX, limit, at, read).await;
        }
        let mut found: Vec<OpenInterest> = Vec::new();
        while found.len() < limit as usize {
            let before = found
                .last()
                .map(|oldest| format!("&end={}", at(oldest) / 1_000 - 1));
            let rows = page(before.unwrap_or_default()).await?;
            let more = rows.len() == INTERESTS;
            found.extend(rows);
            if !more {
                break;
            }
        }
        found.truncate(limit as usize);
        found.reverse();
        Ok(found)
    }

    /// Ended orders, those that waited for a trigger too. An algo order that did
    /// fire is in the list as the order it made.
    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let now = now_ms();
        let since = since_us.map(|since| since.max((now - ARCHIVED_MS) * 1_000));
        let (book, scope) = (&book, scope.as_str());
        let ordinary = |start_ms: Option<i64>, times: String, wanted: usize| {
            let recent = start_ms.is_none_or(|start| start > now - RECENT_ORDERS_MS);
            let path = match recent {
                true => "/api/v5/trade/orders-history",
                false => "/api/v5/trade/orders-history-archive",
            };
            let query = format!("{scope}{times}");
            async move {
                let cursor: fn(&OrderRow) -> &str = |row| &row.ord_id;
                let found = self.pages(path, &query, cursor, wanted).await?;
                let rows = found.rows.iter().rev();
                ExchangeResult::Ok(Part {
                    entries: rows
                        .filter_map(|row| listed(row.order(book)))
                        .map(|order| (order.created_us.unwrap_or_default(), order))
                        .collect(),
                    complete: found.complete,
                })
            }
        };
        let mut found: Vec<Order> = match since {
            Some(since) => {
                let window = |window: Window| {
                    let (start, end) = window.ms();
                    let times = format!("&begin={start}&end={end}");
                    ordinary(Some(start), times, wanted(window, ORDERS))
                };
                let at = |(at, _): &(i64, Order)| *at;
                let longest = Duration::MAX;
                let found = history_from(since, now * 1_000, longest, limit, at, window).await?;
                found.into_iter().map(|(_, order)| order).collect()
            }
            None => {
                let part = ordinary(None, String::new(), limit as usize).await?;
                part.entries.into_iter().map(|(_, order)| order).collect()
            }
        };
        // The lists of algo orders cannot be asked for a stretch of time.
        let cursor: fn(&AlgoRow) -> &str = |row| &row.algo_id;
        for kind in ALGO_KINDS {
            for state in ENDED_ALGOS {
                let query = format!("{scope}&ordType={kind}&state={state}&limit={ORDERS}");
                let mut after = String::new();
                let mut kept = 0;
                loop {
                    let path = "/api/v5/trade/orders-algo-history";
                    let page: Vec<AlgoRow> = self
                        .api()
                        .get(Access::Signed, path, &format!("{query}{after}"))
                        .await?;
                    let more = page.len() == ORDERS;
                    let mut older = false;
                    for row in &page {
                        if since.is_some_and(|since| row.created_us() < since) {
                            older = true;
                            continue;
                        }
                        let Some(order) = listed(row.order(book)) else {
                            continue;
                        };
                        found.push(order);
                        kept += 1;
                    }
                    let enough = since.is_none() && kept >= limit;
                    let Some(last) = page.last().filter(|_| more && !older && !enough) else {
                        break;
                    };
                    after = format!("&after={}", cursor(last));
                }
            }
        }
        found.sort_by_key(|order| order.created_us);
        let limit = limit as usize;
        match since {
            Some(_) => found.truncate(limit),
            None => drop(found.drain(..found.len().saturating_sub(limit))),
        }
        Ok(found)
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let now = now_ms();
        let (book, scope) = (&book, scope.as_str());
        let read = |start_ms: Option<i64>, times: String, wanted: usize| {
            let recent = start_ms.is_none_or(|start| start > now - RECENT_FILLS_MS);
            let path = match recent {
                true => "/api/v5/trade/fills",
                false => "/api/v5/trade/fills-history",
            };
            let query = format!("{scope}{times}");
            async move {
                let cursor: fn(&FillRow) -> &str = |row| &row.bill_id;
                let found = self.pages(path, &query, cursor, wanted).await?;
                let rows = found.rows.iter().rev();
                ExchangeResult::Ok(Part {
                    entries: rows.filter_map(|row| listed(row.fill(book))).collect(),
                    complete: found.complete,
                })
            }
        };
        let Some(since) = since_us else {
            let mut found = read(None, String::new(), limit as usize).await?.entries;
            found.drain(..found.len().saturating_sub(limit as usize));
            return Ok(found);
        };
        let since = since.max((now - ARCHIVED_MS) * 1_000);
        let window = |window: Window| {
            let (start, end) = window.ms();
            let times = format!("&begin={start}&end={end}");
            read(Some(start), times, wanted(window, ORDERS))
        };
        let at = |fill: &Fill| fill.ts_us;
        history_from(since, now * 1_000, Duration::MAX, limit, at, window).await
    }
}

/// An entry of a history. One about an instrument that is not listed any more is
/// left out: its sizes cannot be converted.
fn listed<T>(entry: ExchangeResult<T>) -> Option<T> {
    entry
        .map_err(|error| tracing::warn!("okx: a row of the history is left out: {error}"))
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_and_weeks_are_those_of_utc() {
        assert_eq!(bar(Interval::D1), "1Dutc");
        assert_eq!(bar(Interval::W1), "1Wutc");
        assert_eq!(bar(Interval::H4), "4H");
    }

    #[test]
    fn half_days_open_at_midnight_utc() {
        assert_eq!(bar(Interval::H6), "6Hutc");
        assert_eq!(bar(Interval::H12), "12Hutc");
    }
}
