//! Lists that go back in time. Bybit gives them newest first and in pages.

use std::cmp::Reverse;
use std::time::Duration;

use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::{Access, List, Rows};
use crate::trader::BybitTrader;
use crate::wire::{CandleRow, FillRow, FundingRow, InterestRow, OrderRow, Page};

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

/// Orders and fills are read for a week at most in one request.
const WEEK: Duration = Duration::from_secs(7 * 86_400);

/// Orders and fills are kept for two years.
const KEPT_US: i64 = 729 * DAY_MS * 1_000;

/// Funding rates and open interest are read for any stretch of time.
const ANY_TIME: Duration = Duration::MAX;

const CANDLES: u32 = 1_000;
const FUNDING_RATES: usize = 200;
const INTERESTS: usize = 200;
const ORDERS: usize = 50;
const FILLS: usize = 100;

/// Orders that ended without a fill. The history leaves them out unless asked,
/// and keeps them for a day.
const ENDED_EMPTY: &str = "Cancelled,Rejected,Deactivated";

fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

/// The week that ends now.
fn last_week() -> Window {
    let end_us = now_us();
    Window {
        start_us: end_us - 7 * DAY_MS * 1_000 + 1_000,
        end_us,
    }
}

/// The window as Bybit takes it. `None` when no whole millisecond is inside.
fn between(window: Window) -> Option<String> {
    let (start, end) = window.ms();
    (start <= end).then(|| format!("startTime={start}&endTime={end}"))
}

/// How many entries to read of a window: a page, or all of the shortest one.
fn wanted(window: Window, page: usize) -> usize {
    match window.is_shortest() {
        true => usize::MAX,
        false => page,
    }
}

/// A part of the history without entries.
fn nothing<T>() -> Part<T> {
    Part {
        entries: Vec::new(),
        complete: true,
    }
}

/// Start of the first candle that opens at a moment or after it.
fn first_candle(since_us: i64, interval: Interval) -> i64 {
    // Milliseconds, rounded up.
    let since = (since_us.max(0) + 999) / 1_000;
    let step = interval.to_seconds() as i64 * 1_000;
    // Weeks start on Monday, and the epoch was a Thursday.
    let offset = match interval {
        Interval::W1 => 4 * DAY_MS,
        _ => 0,
    };
    since + (offset - since).rem_euclid(step)
}

fn candle_name(interval: Interval) -> &'static str {
    match interval {
        Interval::M1 => "1",
        Interval::M3 => "3",
        Interval::M5 => "5",
        Interval::M15 => "15",
        Interval::M30 => "30",
        Interval::H1 => "60",
        Interval::H2 => "120",
        Interval::H4 => "240",
        Interval::H6 => "360",
        Interval::H12 => "720",
        Interval::D1 => "D",
        Interval::W1 => "W",
    }
}

impl BybitTrader {
    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let query = format!("{}&interval={}", self.of(instrument), candle_name(interval));
        let mut found: Vec<Candle> = Vec::new();
        // Forward from the moment, or back from now.
        let mut from = since_us.map(|since| format!("&start={}", first_candle(since, interval)));
        let forward = from.is_some();
        while found.len() < limit as usize {
            let size = (limit - found.len() as u32).min(CANDLES);
            let query = format!(
                "{query}&limit={size}{}",
                from.as_deref().unwrap_or_default()
            );
            let page: Page<CandleRow> = self
                .api()
                .get(Access::Public, "/v5/market/kline", &query)
                .await?
                .result;
            let mut page: Vec<Candle> = page.list.into_iter().map(Candle::from).collect();
            if forward {
                page.reverse();
            }
            let Some(last) = page.last() else { break };
            let last_ms = last.open_us / 1_000;
            from = Some(match forward {
                true => format!("&start={}", last_ms + interval.to_seconds() as i64 * 1_000),
                false => format!("&end={}", last_ms - 1),
            });
            let more = page.len() == size as usize;
            found.extend(page);
            if !more {
                break;
            }
        }
        if !forward {
            found.reverse();
        }
        Ok(found)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let scope = self.of(instrument);
        let page = |query: String, size: usize| {
            let query = format!("{scope}&limit={size}{query}");
            async move {
                let path = "/v5/market/funding/history";
                let answer = self.api().get(Access::Public, path, &query).await?;
                let page: Page<FundingRow> = answer.result;
                let rates = page.list.into_iter();
                let rates = rates.map(|row| row.rate(instrument.symbol.clone()));
                ExchangeResult::Ok(rates.collect::<Vec<_>>())
            }
        };
        if let Some(since) = since_us {
            let read = |window: Window| {
                let page = between(window).map(|times| page(format!("&{times}"), FUNDING_RATES));
                async move {
                    let Some(page) = page else {
                        return Ok(nothing());
                    };
                    let mut entries = page.await?;
                    entries.reverse();
                    Ok(Part {
                        complete: entries.len() < FUNDING_RATES,
                        entries,
                    })
                }
            };
            let time = |rate: &FundingRate| rate.funding_us;
            return history_from(since, now_us(), ANY_TIME, limit, time, read).await;
        }
        let mut found: Vec<FundingRate> = Vec::new();
        while found.len() < limit as usize {
            let size = (limit as usize - found.len()).min(FUNDING_RATES);
            let before = found
                .last()
                .map(|oldest| format!("&endTime={}", oldest.funding_us / 1_000 - 1));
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
        let name = match interval {
            Interval::M5 => "5min",
            Interval::M15 => "15min",
            Interval::M30 => "30min",
            Interval::H1 => "1h",
            Interval::H2 => "2h",
            Interval::H4 => "4h",
            Interval::D1 => "1d",
            // Bybit takes 6h and 12h too, but leaves out the older part of a
            // page and does not say so.
            Interval::M1 | Interval::M3 | Interval::H6 | Interval::H12 | Interval::W1 => {
                return Err(self.unsupported(&format!("open interest every {interval:?}")));
            }
        };
        let scope = format!("{}&intervalTime={name}", self.of(instrument));
        let read = |times: String, wanted: usize| {
            let list = List {
                access: Access::Public,
                path: "/v5/market/open-interest",
                query: format!("{scope}{times}"),
                page: INTERESTS,
            };
            async move {
                let found: Rows<InterestRow> = self.api().rows(&list, wanted, |_| true).await?;
                let found = found.newest(wanted);
                let rows = found.rows.into_iter().rev();
                ExchangeResult::Ok(Part {
                    entries: rows
                        .map(|row| row.interest(instrument.symbol.clone()))
                        .collect(),
                    complete: found.complete,
                })
            }
        };
        let Some(since) = since_us else {
            return Ok(read(String::new(), limit as usize).await?.entries);
        };
        let window = |window: Window| {
            let part =
                between(window).map(|times| read(format!("&{times}"), wanted(window, INTERESTS)));
            async move {
                match part {
                    Some(part) => part.await,
                    None => Ok(nothing()),
                }
            }
        };
        let time = |interest: &OpenInterest| interest.ts_us.unwrap_or_default();
        history_from(since, now_us(), ANY_TIME, limit, time, window).await
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        let Some(since) = since_us else {
            let mut found = self.ended(&scope, last_week(), limit as usize).await?.rows;
            found.truncate(limit as usize);
            return found.iter().rev().map(|row| row.order(names)).collect();
        };
        let scope = scope.as_str();
        let window = |window: Window| async move {
            let found = self.ended(scope, window, wanted(window, ORDERS)).await?;
            let entries = found.rows.iter().rev().map(|row| {
                // Bybit does not say which time of an order it filters by.
                let at = row.created_us().unwrap_or(window.end_us);
                Ok((at.clamp(window.start_us, window.end_us), row.order(names)?))
            });
            Ok(Part {
                entries: entries.collect::<ExchangeResult<Vec<_>>>()?,
                complete: found.complete,
            })
        };
        let now = now_us();
        let since = since.max(now - KEPT_US);
        let time = |(at, _): &(i64, Order)| *at;
        let found = history_from(since, now, WEEK, limit, time, window).await?;
        Ok(found.into_iter().map(|(_, order)| order).collect())
    }

    /// Orders that ended inside a window, newest first. The last page is not cut.
    async fn ended(
        &self,
        scope: &str,
        window: Window,
        wanted: usize,
    ) -> ExchangeResult<Rows<OrderRow>> {
        let list = |query: String| List {
            access: Access::Signed,
            path: "/v5/order/history",
            query,
            page: ORDERS,
        };
        let ended = |row: &OrderRow| !row.status().is_active();
        let mut found = match between(window) {
            Some(times) => {
                let list = list(format!("{scope}&{times}"));
                self.api().rows(&list, wanted, ended).await?
            }
            None => Rows {
                rows: Vec::new(),
                complete: true,
            },
        };
        // Those of the last day, less a minute for the way of the request.
        let last_day = now_us() - (DAY_MS - 60_000) * 1_000;
        let window = Window {
            start_us: window.start_us.max(last_day),
            ..window
        };
        if let Some(times) = between(window) {
            let list = list(format!("{scope}&orderStatus={ENDED_EMPTY}&{times}"));
            let empty = self.api().rows(&list, wanted, ended).await?;
            for row in empty.rows {
                if found
                    .rows
                    .iter()
                    .all(|known| known.order_id != row.order_id)
                {
                    found.rows.push(row);
                }
            }
            found.complete &= empty.complete;
        }
        found.rows.sort_by_key(|row| Reverse(row.created_us()));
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
        let names = self.names(&book);
        let read = |window: Window, wanted: usize| {
            let list = between(window).map(|times| List {
                access: Access::Signed,
                path: "/v5/execution/list",
                query: format!("{scope}&{times}"),
                page: FILLS,
            });
            async move {
                let Some(list) = list else {
                    return Ok(nothing());
                };
                let found = self.api().rows(&list, wanted, FillRow::is_trade).await?;
                let found = found.newest(wanted);
                let rows = found.rows.into_iter().rev();
                ExchangeResult::Ok(Part {
                    entries: rows
                        .map(|row| row.fill(names))
                        .collect::<ExchangeResult<Vec<_>>>()?,
                    complete: found.complete,
                })
            }
        };
        let Some(since) = since_us else {
            return Ok(read(last_week(), limit as usize).await?.entries);
        };
        let now = now_us();
        let since = since.max(now - KEPT_US);
        let window = |window: Window| read(window, wanted(window, FILLS));
        history_from(since, now, WEEK, limit, |fill: &Fill| fill.ts_us, window).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candles_start_on_their_boundaries() {
        // 2023-11-14 22:13:20 UTC, a Tuesday.
        let at = 1_700_000_000_000_000;
        let first = |interval| first_candle(at, interval);
        assert_eq!(first(Interval::M1), 1_700_000_040_000);
        assert_eq!(first(Interval::H4), 1_700_006_400_000);
        assert_eq!(first(Interval::D1), 1_700_006_400_000);
        // Monday, 2023-11-20.
        assert_eq!(first(Interval::W1), 1_700_438_400_000);
        assert_eq!(
            first_candle(1_700_438_400_000_000, Interval::W1),
            1_700_438_400_000
        );
        assert_eq!(
            first_candle(1_700_438_400_000_001, Interval::M1),
            1_700_438_460_000
        );
        assert_eq!(first_candle(-5, Interval::D1), 0);
    }

    #[test]
    fn a_window_without_a_whole_millisecond_is_not_asked_for() {
        let window = |start_us, end_us| Window { start_us, end_us };
        assert_eq!(between(window(1_001, 1_999)), None);
        let whole = between(window(1_001, 3_500));
        assert_eq!(whole.as_deref(), Some("startTime=2&endTime=3"));
    }
}
