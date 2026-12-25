//! Candles, funding, open interest, orders and fills of the past.

use std::time::Duration;

use serde::de::DeserializeOwned;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::{Access, Params};
use crate::trader::BinanceTrader;
use crate::wire::{AlgoRow, CandleRow, FillRow, FundingRow, InterestRow, OrderRow};

const HOUR_US: i64 = 3_600_000_000;
const DAY_US: i64 = 24 * HOUR_US;

/// Most entries that one request returns.
const PAGE: usize = 1_000;
const INTERESTS: usize = 500;

/// Orders and fills of contracts are asked for by up to seven days. The second
/// keeps both ends inside of that.
const WEEK: Duration = Duration::from_secs(7 * 86_400 - 1);

/// Contracts keep their orders for ninety days.
const ORDERS_KEPT_US: i64 = 90 * DAY_US - HOUR_US;

/// Open interest is kept for thirty days.
const INTERESTS_KEPT_US: i64 = 30 * DAY_US - HOUR_US;

/// The day the contracts opened, 2019-09-08: there are no older fills.
const CONTRACTS_OPENED_US: i64 = 1_567_900_800_000_000;

fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

/// The first whole millisecond of a moment or after it.
fn ms_from(time_us: i64) -> i64 {
    (time_us.max(0) + 999) / 1_000
}

fn candle_name(interval: Interval) -> &'static str {
    match interval {
        Interval::M1 => "1m",
        Interval::M3 => "3m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H2 => "2h",
        Interval::H4 => "4h",
        Interval::H6 => "6h",
        Interval::H12 => "12h",
        Interval::D1 => "1d",
        Interval::W1 => "1w",
    }
}

/// A list of an account that Binance has by instrument.
struct Log<'a> {
    path: &'static str,
    /// The parameter that asks for the entries from an id on.
    from: &'static str,
    weight: u32,
    native: &'a str,
}

/// An entry of such a list. Ids grow with time.
trait Entry: DeserializeOwned + Send {
    fn id(&self) -> i64;
    fn at(&self) -> i64;
}

impl Entry for OrderRow {
    fn id(&self) -> i64 {
        self.order_id
    }

    fn at(&self) -> i64 {
        self.time.unwrap_or_default()
    }
}

impl Entry for AlgoRow {
    fn id(&self) -> i64 {
        self.algo_id
    }

    fn at(&self) -> i64 {
        self.create_time.unwrap_or_default()
    }
}

impl Entry for FillRow {
    fn id(&self) -> i64 {
        self.id
    }

    fn at(&self) -> i64 {
        self.time
    }
}

/// The last entries of a list that is sorted from the oldest one.
fn last<T>(mut entries: Vec<T>, limit: u32) -> Vec<T> {
    let extra = entries.len().saturating_sub(limit as usize);
    entries.drain(..extra);
    entries
}

impl BinanceTrader {
    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let path = self.path("klines");
        let mut found: Vec<Candle> = Vec::new();
        // Forward from the moment, or back from now.
        let mut start = since_us.map(ms_from);
        let mut end = None;
        while found.len() < limit as usize {
            let size = (limit as usize - found.len()).min(PAGE);
            let weight = match (self.is_spot(), size) {
                (true, _) => 2,
                (false, ..=99) => 1,
                (false, 100..=499) => 2,
                (false, _) => 5,
            };
            let params = Params::of(&instrument.native)
                .set("interval", candle_name(interval))
                .set("limit", size)
                .maybe("startTime", start)
                .maybe("endTime", end);
            let page: Vec<CandleRow> = self
                .api()
                .get(Access::Public, &path, weight, &params)
                .await?;
            let page: Vec<Candle> = page.into_iter().map(Candle::from).collect();
            let (Some(first), Some(last)) = (page.first(), page.last()) else {
                break;
            };
            let more = page.len() == size;
            if start.is_some() {
                start = Some(last.open_us / 1_000 + 1);
                found.extend(page);
            } else {
                end = Some(first.open_us / 1_000 - 1);
                found.splice(..0, page);
            }
            if !more {
                break;
            }
        }
        Ok(found)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let path = "/fapi/v1/fundingRate";
        let mut found: Vec<FundingRow> = Vec::new();
        // Forward from the moment, or back from now.
        let mut start = since_us.map(ms_from);
        let mut end = None;
        while found.len() < limit as usize {
            let size = (limit as usize - found.len()).min(PAGE);
            let params = Params::of(&instrument.native)
                .set("limit", size)
                .maybe("startTime", start)
                .maybe("endTime", end);
            let page: Vec<FundingRow> = self.api().get(Access::Public, path, 1, &params).await?;
            let (Some(first), Some(last)) = (page.first(), page.last()) else {
                break;
            };
            let more = page.len() == size;
            if start.is_some() {
                start = Some(last.funding_time / 1_000 + 1);
                found.extend(page);
            } else {
                end = Some(first.funding_time / 1_000 - 1);
                found.splice(..0, page);
            }
            if !more {
                break;
            }
        }
        let rates = found.into_iter().map(|row| row.rate(&instrument.symbol));
        Ok(rates.collect())
    }

    pub(crate) async fn read_open_interest(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        if matches!(interval, Interval::M1 | Interval::M3 | Interval::W1) {
            return Err(self.unsupported(&format!("open interest every {interval:?}")));
        }
        // With more entries than fit, Binance returns the newest of them.
        let read = |start: Option<i64>, end: Option<i64>, size: usize| {
            let params = Params::of(&instrument.native)
                .set("period", candle_name(interval))
                .set("limit", size)
                .maybe("startTime", start)
                .maybe("endTime", end);
            async move {
                let path = "/futures/data/openInterestHist";
                let page = self.api().get(Access::Public, path, 1, &params).await;
                page.map(|page: Vec<InterestRow>| page)
            }
        };
        let now = now_us();
        let oldest = now - INTERESTS_KEPT_US;
        let Some(since) = since_us else {
            let mut found: Vec<InterestRow> = Vec::new();
            let mut end = None;
            while found.len() < limit as usize {
                let size = (limit as usize - found.len()).min(INTERESTS);
                let page = read(None, end, size).await?;
                let Some(first) = page.first() else { break };
                let first_us = first.timestamp;
                let more = page.len() == size;
                end = Some(first_us / 1_000 - 1);
                found.splice(..0, page);
                if !more || first_us <= oldest {
                    break;
                }
            }
            let found = found
                .into_iter()
                .map(|row| row.interest(&instrument.symbol));
            return Ok(found.collect());
        };
        let window = |window: Window| {
            let (start, end) = window.ms();
            let page = (start <= end).then(|| read(Some(start), Some(end), INTERESTS));
            async move {
                let rows = match page {
                    Some(page) => page.await?,
                    None => Vec::new(),
                };
                ExchangeResult::Ok(Part {
                    complete: rows.len() < INTERESTS,
                    entries: rows,
                })
            }
        };
        let time = |row: &InterestRow| row.timestamp;
        let any = Duration::MAX;
        let found = history_from(since.max(oldest), now, any, limit, time, window).await?;
        let found = found
            .into_iter()
            .map(|row| row.interest(&instrument.symbol));
        Ok(found.collect())
    }

    /// Orders that ended, by the time they were placed.
    pub(crate) async fn read_orders(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        let native = instrument.native.as_str();
        let ended = |row: &OrderRow| !row.is_active();
        if self.is_spot() {
            let log = Log {
                path: "/api/v3/allOrders",
                from: "orderId",
                weight: 20,
                native,
            };
            let rows = self.spot_log(&log, since_us, limit, ended).await?;
            return rows.iter().map(|row| row.order(names)).collect();
        }
        let orders = Log {
            path: "/fapi/v1/allOrders",
            from: "orderId",
            weight: 5,
            native,
        };
        let algos = Log {
            path: "/fapi/v1/allAlgoOrders",
            from: "algoId",
            weight: 5,
            native,
        };
        let since = since_us.map(|since| since.max(now_us() - ORDERS_KEPT_US));
        // A conditional order that was triggered is in the other list, as the
        // order it became.
        let ended_algo = |row: &AlgoRow| !row.is_active() && !row.is_placed();
        let (orders, algos) = tokio::try_join!(
            self.swap_log(&orders, since, limit, ended),
            self.swap_log(&algos, since, limit, ended_algo)
        )?;
        let orders = orders.iter().map(|row| row.order(names));
        let algos = algos.iter().map(|row| row.order(names));
        let mut found = orders
            .chain(algos)
            .collect::<ExchangeResult<Vec<Order>>>()?;
        found.sort_by_key(|order| order.created_us);
        if since_us.is_none() {
            return Ok(last(found, limit));
        }
        found.truncate(limit as usize);
        Ok(found)
    }

    pub(crate) async fn read_fills(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        let native = instrument.native.as_str();
        let any = |_: &FillRow| true;
        let rows = if self.is_spot() {
            let log = Log {
                path: "/api/v3/myTrades",
                from: "fromId",
                weight: 20,
                native,
            };
            self.spot_log(&log, since_us, limit, any).await?
        } else {
            let log = Log {
                path: "/fapi/v1/userTrades",
                from: "fromId",
                weight: 5,
                native,
            };
            let since = since_us.map(|since| since.max(CONTRACTS_OPENED_US));
            self.swap_log(&log, since, limit, any).await?
        };
        Ok(rows.into_iter().map(|row| row.fill(names)).collect())
    }

    /// One page of a list, oldest first: the newest entries, or those that the
    /// parameters ask for.
    async fn log_page<T: Entry>(
        &self,
        log: &Log<'_>,
        size: usize,
        asked: &[(&'static str, i64)],
    ) -> ExchangeResult<Vec<T>> {
        let mut params = Params::of(log.native).set("limit", size);
        for (name, value) in asked {
            params = params.set(name, value);
        }
        let mut page: Vec<T> = self
            .api()
            .get(Access::Signed, log.path, log.weight, &params)
            .await?;
        page.sort_by_key(Entry::id);
        Ok(page)
    }

    /// Entries of a spot account. It keeps everything, but a request by time
    /// covers a day only. So the first entry is looked for by its id.
    async fn spot_log<T: Entry>(
        &self,
        log: &Log<'_>,
        since_us: Option<i64>,
        limit: u32,
        keep: impl Fn(&T) -> bool,
    ) -> ExchangeResult<Vec<T>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut newest: Vec<T> = self.log_page(log, PAGE, &[]).await?;
        let Some(since) = since_us else {
            newest.retain(keep);
            return Ok(last(newest, limit));
        };
        let limit = limit as usize;
        let mut high = match newest.first() {
            Some(first) if newest.len() == PAGE && first.at() >= since => first.id(),
            _ => {
                newest.retain(|row| row.at() >= since && keep(row));
                newest.truncate(limit);
                return Ok(newest);
            }
        };
        // Every entry from `high` on is late enough, none before `low` is.
        let mut low = 0;
        while low < high {
            let middle = low + (high - low) / 2;
            let found: Vec<T> = self.log_page(log, 1, &[(log.from, middle)]).await?;
            match found.first() {
                Some(row) if row.at() < since => low = row.id() + 1,
                _ => high = middle,
            }
        }
        let mut found = Vec::new();
        while found.len() < limit {
            let page: Vec<T> = self.log_page(log, PAGE, &[(log.from, low)]).await?;
            let Some(last) = page.last() else { break };
            low = last.id() + 1;
            let more = page.len() == PAGE;
            found.extend(page.into_iter().filter(|row| keep(row)));
            if !more {
                break;
            }
        }
        found.truncate(limit);
        Ok(found)
    }

    /// Entries of a futures account, week by week from a moment on.
    async fn swap_log<T: Entry>(
        &self,
        log: &Log<'_>,
        since_us: Option<i64>,
        limit: u32,
        keep: impl Fn(&T) -> bool,
    ) -> ExchangeResult<Vec<T>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(since) = since_us else {
            let mut newest: Vec<T> = self.log_page(log, PAGE, &[]).await?;
            newest.retain(keep);
            return Ok(last(newest, limit));
        };
        let keep = &keep;
        let window = |window: Window| async move {
            let (rows, complete) = self.log_window(log, window).await?;
            let entries = rows.into_iter().filter(|row| keep(row)).map(|row| {
                // Binance does not say which time of an order it filters by.
                (row.at().clamp(window.start_us, window.end_us), row)
            });
            Ok(Part {
                entries: entries.collect(),
                complete,
            })
        };
        let time = |(at, _): &(i64, T)| *at;
        let found = history_from(since, now_us(), WEEK, limit, time, window).await?;
        Ok(found.into_iter().map(|(_, row)| row).collect())
    }

    /// The entries of a window, and whether these are all.
    async fn log_window<T: Entry>(
        &self,
        log: &Log<'_>,
        window: Window,
    ) -> ExchangeResult<(Vec<T>, bool)> {
        let mut found: Vec<T> = Vec::new();
        let mut parts = vec![window.ms()];
        while let Some((start, end)) = parts.pop() {
            if start > end {
                continue;
            }
            let times = [("startTime", start), ("endTime", end)];
            let mut page: Vec<T> = self.log_page(log, PAGE, &times).await?;
            if page.len() < PAGE {
                found.append(&mut page);
            } else if !window.is_shortest() {
                return Ok((page, false));
            } else if start < end {
                let middle = start + (end - start) / 2;
                parts.extend([(start, middle), (middle + 1, end)]);
            } else {
                // More than a page within a millisecond.
                while let Some(last) = page.last().map(Entry::id) {
                    found.append(&mut page);
                    page = self.log_page(log, PAGE, &[(log.from, last + 1)]).await?;
                    page.retain(|row| row.at() <= end * 1_000);
                }
            }
        }
        found.sort_by_key(Entry::id);
        Ok((found, true))
    }
}
