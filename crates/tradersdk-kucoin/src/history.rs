//! Paged reads: candles, funding, open interest, past orders and fills.

use std::time::Duration;

use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::{Access, Host};
use crate::config::NAME;
use crate::trader::KucoinTrader;
use crate::wire::{
    futures_candle, spot_candle, Cursor, FillRow, FundingPast, FuturesOrder, Names, Num,
    OpenInterestRow, SpotOrder,
};

const DAY_MS: i64 = 86_400_000;
const DAY_US: i64 = DAY_MS * 1_000;

const WEEK: Duration = Duration::from_secs(7 * 86_400);
const ANY_TIME: Duration = Duration::MAX;

const FUTURES_CANDLES: usize = 200;
const SPOT_CANDLES: usize = 1_500;
/// What spot gives without a start. A start of 0 counts as none.
const NEWEST_SPOT_CANDLES: u32 = 100;
const FUNDING_RATES: usize = 100;
const INTERESTS: usize = 200;
const SPOT_ROWS: usize = 100;
const FUTURES_ROWS: usize = 1_000;

// Futures lists reach this far back.
const KEPT_US: i64 = 90 * DAY_US;

fn now_ms() -> i64 {
    timestamp_ms()
}

fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

fn last_week() -> Window {
    let end_us = now_us();
    Window {
        start_us: end_us - 7 * DAY_US + 1_000,
        end_us,
    }
}

fn nothing<T>() -> Part<T> {
    Part {
        entries: Vec::new(),
        complete: true,
    }
}

fn minutes(interval: Interval) -> i64 {
    interval.to_seconds() as i64 / 60
}

fn candle_name(interval: Interval) -> &'static str {
    match interval {
        Interval::M1 => "1min",
        Interval::M3 => "3min",
        Interval::M5 => "5min",
        Interval::M15 => "15min",
        Interval::M30 => "30min",
        Interval::H1 => "1hour",
        Interval::H2 => "2hour",
        Interval::H4 => "4hour",
        Interval::H6 => "6hour",
        Interval::H12 => "12hour",
        Interval::D1 => "1day",
        Interval::W1 => "1week",
    }
}

impl KucoinTrader {
    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        match self.market_type() {
            MarketType::Swap => {
                self.futures_candles(instrument, interval, since_us, limit as usize)
                    .await
            }
            MarketType::Spot => {
                self.spot_candles(instrument, interval, since_us, limit)
                    .await
            }
        }
    }

    // A page holds 200: the oldest from `from`, or the newest without it.
    async fn futures_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: usize,
    ) -> ExchangeResult<Vec<Candle>> {
        if interval == Interval::H6 {
            return Err(self.unsupported("candles of H6"));
        }
        let base = format!(
            "/api/v1/kline/query?symbol={}&granularity={}",
            instrument.native,
            minutes(interval)
        );
        let step = interval.to_seconds() as i64 * 1_000;
        let now = now_ms();
        let page = |range: String| {
            let path = format!("{base}{range}");
            async move {
                let rows: Vec<Vec<Num>> = self.public(&path).await?;
                let candles = rows.iter().map(|row| futures_candle(row, instrument));
                candles.collect::<ExchangeResult<Vec<_>>>()
            }
        };
        let mut found: Vec<Candle> = Vec::new();
        if let Some(since) = since_us {
            let mut from = (since.max(0) + 999) / 1_000;
            while found.len() < limit && from <= now {
                let rows = page(format!("&from={from}&to={now}")).await?;
                let Some(last) = rows.last() else { break };
                let next = last.open_us / 1_000 + 1;
                if next <= from {
                    break;
                }
                let newest = next + step > now;
                found.extend(rows.into_iter().filter(|c| c.open_us >= since));
                from = next;
                if newest {
                    break;
                }
            }
            found.truncate(limit);
            return Ok(found);
        }
        let mut range = String::new();
        loop {
            let rows = page(range).await?;
            let Some(first) = rows.first() else { break };
            let to = first.open_us / 1_000 - 1;
            range = format!("&from={}&to={to}", to - FUTURES_CANDLES as i64 * step + 1);
            let older: Vec<Candle> = std::mem::take(&mut found);
            found = rows;
            found.extend(older);
            if found.len() >= limit {
                break;
            }
        }
        let extra = found.len().saturating_sub(limit);
        found.drain(..extra);
        Ok(found)
    }

    // Newest first, in seconds, up to 1500 a page.
    async fn spot_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let base = format!(
            "/api/v1/market/candles?symbol={}&type={}",
            instrument.native,
            candle_name(interval)
        );
        let page = |range: String| {
            let path = format!("{base}{range}");
            async move {
                let rows: Vec<Vec<Num>> = self.public(&path).await?;
                let candles = rows.iter().rev().map(|row| spot_candle(row));
                candles.collect::<ExchangeResult<Vec<_>>>()
            }
        };
        if let Some(since) = since_us {
            let read = |window: Window| {
                let start = window.start_us.div_euclid(1_000_000).max(1);
                // One second more: the end may be left out of the answer.
                let end = window.end_us.div_euclid(1_000_000) + 1;
                let page = page(format!("&startAt={start}&endAt={end}"));
                async move {
                    let entries = page.await?;
                    Ok(Part {
                        complete: entries.len() < SPOT_CANDLES,
                        entries,
                    })
                }
            };
            let time = |candle: &Candle| candle.open_us;
            return history_from(since, now_us(), ANY_TIME, limit, time, read).await;
        }
        let mut found: Vec<Candle> = Vec::new();
        let up_to = |end: i64| format!("&startAt=1&endAt={end}");
        let mut range = match limit <= NEWEST_SPOT_CANDLES {
            true => String::new(),
            false => up_to(now_us() / 1_000_000 + 1),
        };
        loop {
            let rows = page(range).await?;
            let Some(first) = rows.first() else { break };
            range = up_to(first.open_us / 1_000_000);
            let more = rows.len() >= SPOT_CANDLES;
            let older: Vec<Candle> = std::mem::take(&mut found);
            found = rows;
            // The row at the border may come twice.
            let newest_new = found.last().map_or(0, |c| c.open_us);
            found.extend(older.into_iter().filter(|c| c.open_us > newest_new));
            if !more || found.len() >= limit as usize {
                break;
            }
        }
        let extra = found.len().saturating_sub(limit as usize);
        found.drain(..extra);
        Ok(found)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let base = format!(
            "/api/v1/contract/funding-rates?symbol={}",
            instrument.native
        );
        // Oldest first, although they arrive newest first.
        let page = |from: i64, to: i64| {
            let path = format!("{base}&from={from}&to={to}");
            async move {
                let rows: Vec<FundingPast> = self.public(&path).await?;
                let mut rates: Vec<FundingRate> =
                    rows.into_iter().map(|row| row.rate(instrument)).collect();
                rates.sort_by_key(|rate| rate.funding_us);
                ExchangeResult::Ok(rates)
            }
        };
        if let Some(since) = since_us {
            let read = |window: Window| {
                let (start, end) = window.ms();
                let page = (start <= end).then(|| page(start, end));
                async move {
                    let Some(page) = page else {
                        return Ok(nothing());
                    };
                    let entries = page.await?;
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
        let mut to = now_ms();
        while found.len() < limit as usize {
            let from = to - 30 * DAY_MS;
            let mut rates = page(from, to).await?;
            let Some(oldest) = rates.first() else { break };
            to = match rates.len() < FUNDING_RATES {
                true => from - 1,
                false => oldest.funding_us / 1_000 - 1,
            };
            rates.append(&mut found);
            found = rates;
        }
        let extra = found.len().saturating_sub(limit as usize);
        found.drain(..extra);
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
            Interval::H1 => "1hour",
            Interval::H4 => "4hour",
            Interval::D1 => "1day",
            _ => {
                return Err(self.unsupported(&format!("open interest every {interval:?}")));
            }
        };
        let base = format!(
            "/api/ua/v1/market/open-interest?symbol={}&interval={name}&pageSize={INTERESTS}",
            instrument.native
        );
        let page = |range: String| {
            let path = format!("{base}{range}");
            async move {
                // This one lives on the spot host.
                let rows: Vec<OpenInterestRow> =
                    self.api().get(Access::Public, Host::Spot, &path).await?;
                let mut rows: Vec<OpenInterest> = rows
                    .into_iter()
                    .map(|row| row.open_interest(instrument))
                    .collect();
                rows.sort_by_key(|row| row.ts_us);
                ExchangeResult::Ok(rows)
            }
        };
        if let Some(since) = since_us {
            let read = |window: Window| {
                let (start, end) = window.ms();
                let page = (start <= end).then(|| page(format!("&startAt={start}&endAt={end}")));
                async move {
                    let Some(page) = page else {
                        return Ok(nothing());
                    };
                    let entries = page.await?;
                    Ok(Part {
                        complete: entries.len() < INTERESTS,
                        entries,
                    })
                }
            };
            let time = |row: &OpenInterest| row.ts_us.unwrap_or_default();
            return history_from(since, now_us(), ANY_TIME, limit, time, read).await;
        }
        let mut found: Vec<OpenInterest> = Vec::new();
        let mut range = String::new();
        while found.len() < limit as usize {
            let mut rows = page(range).await?;
            let Some(oldest) = rows.first().and_then(|row| row.ts_us) else {
                break;
            };
            range = format!("&endAt={}", oldest / 1_000 - 1);
            let more = rows.len() >= INTERESTS;
            rows.append(&mut found);
            found = rows;
            if !more {
                break;
            }
        }
        let extra = found.len().saturating_sub(limit as usize);
        found.drain(..extra);
        Ok(found)
    }

    // One window of a spot list, newest first and continued by `lastId`.
    // Reads until `wanted` rows, or all of them.
    async fn spot_rows<T: serde::de::DeserializeOwned>(
        &self,
        base: &str,
        window: Window,
        wanted: usize,
    ) -> ExchangeResult<(Vec<T>, bool)> {
        let (start, end) = window.ms();
        let mut rows: Vec<T> = Vec::new();
        if start > end {
            return Ok((rows, true));
        }
        let mut after = String::new();
        loop {
            let path = format!("{base}&startAt={start}&endAt={end}&limit={SPOT_ROWS}{after}");
            let page: Cursor<T> = self.private(&path).await?;
            let full = page.items.len() >= SPOT_ROWS;
            rows.extend(page.items);
            let Some(id) = page.last_id.filter(|_| full) else {
                return Ok((rows, true));
            };
            if rows.len() >= wanted {
                return Ok((rows, false));
            }
            after = format!("&lastId={id}");
        }
    }

    // One window of a futures list.
    async fn futures_rows<T: serde::de::DeserializeOwned>(
        &self,
        base: &str,
        window: Window,
    ) -> ExchangeResult<(Vec<T>, bool)> {
        let (start, end) = window.ms();
        if start > end {
            return Ok((Vec::new(), true));
        }
        let path = format!("{base}startAt={start}&endAt={end}");
        Ok((self.all_pages(&path, FUTURES_ROWS).await?, true))
    }

    // Without `since` the newest rows of the last week.
    async fn past<T, F, R>(
        &self,
        since_us: Option<i64>,
        limit: u32,
        time: impl Fn(&T) -> i64 + Send,
        read: F,
    ) -> ExchangeResult<Vec<T>>
    where
        F: Fn(Window, usize) -> R + Send,
        R: std::future::Future<Output = ExchangeResult<(Vec<T>, bool)>> + Send,
        T: Send,
    {
        let page = match self.market_type() {
            MarketType::Spot => SPOT_ROWS,
            MarketType::Swap => FUTURES_ROWS,
        };
        let ordered = |mut entries: Vec<T>| {
            entries.sort_by_key(&time);
            entries
        };
        let Some(since) = since_us else {
            let (entries, _) = read(last_week(), limit as usize).await?;
            let mut entries = ordered(entries);
            let extra = entries.len().saturating_sub(limit as usize);
            entries.drain(..extra);
            return Ok(entries);
        };
        let since = match self.market_type() {
            MarketType::Swap => since.max(now_us() - KEPT_US),
            MarketType::Spot => since,
        };
        let window = |window: Window| {
            let wanted = if window.is_shortest() {
                usize::MAX
            } else {
                page
            };
            let rows = read(window, wanted);
            let ordered = &ordered;
            async move {
                let (entries, complete) = rows.await?;
                Ok(Part {
                    entries: ordered(entries),
                    complete,
                })
            }
        };
        history_from(since, now_us(), WEEK, limit, &time, window).await
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let native = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        let time = |order: &Order| order.created_us.unwrap_or_default();
        if self.market_type() == MarketType::Spot {
            let Some(native) = native else {
                return Err(self.unsupported("order history without a symbol"));
            };
            let base = format!("/api/v1/hf/orders/done?symbol={native}");
            let read = |window: Window, wanted: usize| {
                let (base, book) = (base.clone(), book.clone());
                async move {
                    let (rows, complete) =
                        self.spot_rows::<SpotOrder>(&base, window, wanted).await?;
                    let orders = rows.into_iter().map(|row| row.order(Names(&book)));
                    Ok((orders.collect::<ExchangeResult<Vec<_>>>()?, complete))
                }
            };
            return self.past(since_us, limit, time, read).await;
        }
        let filter = native.map_or_else(String::new, |native| format!("symbol={native}&"));
        let base = format!("/api/v1/orders?status=done&{filter}");
        let read = |window: Window, _: usize| {
            let (base, book) = (base.clone(), book.clone());
            async move {
                let (rows, complete) = self.futures_rows::<FuturesOrder>(&base, window).await?;
                let orders = rows.into_iter().map(|row| row.order(Names(&book)));
                Ok((orders.collect::<ExchangeResult<Vec<_>>>()?, complete))
            }
        };
        self.past(since_us, limit, time, read).await
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let book = self.instruments().await?;
        let native = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        let time = |fill: &Fill| fill.ts_us;
        let spot = self.market_type() == MarketType::Spot;
        let base = match (spot, native) {
            (true, Some(native)) => format!("/api/v1/hf/fills?symbol={native}"),
            (true, None) => {
                let message = "fills without a symbol";
                return Err(ExchangeError::unsupported(NAME, message));
            }
            (false, Some(native)) => format!("/api/v1/fills?symbol={native}&"),
            (false, None) => "/api/v1/fills?".to_owned(),
        };
        let read = |window: Window, wanted: usize| {
            let (base, book) = (base.clone(), book.clone());
            async move {
                let (rows, complete) = match spot {
                    true => self.spot_rows::<FillRow>(&base, window, wanted).await?,
                    false => self.futures_rows::<FillRow>(&base, window).await?,
                };
                let fills = rows.into_iter().map(|row| row.fill(Names(&book)));
                Ok((fills.collect::<ExchangeResult<Vec<_>>>()?, complete))
            }
        };
        self.past(since_us, limit, time, read).await
    }
}
