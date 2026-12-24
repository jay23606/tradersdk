//! Lists that go back in time.

use std::collections::HashSet;
use std::time::Duration;

use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::trader::PhemexTrader;
use crate::wire::{self, kind_of, Kind, Meta, Row};

const DAY_US: i64 = 86_400_000_000;

/// Orders and fills are asked for this much at a time.
const WEEK: Duration = Duration::from_secs(7 * 86_400);

/// How far back orders and fills are looked for.
const LOOKED_BACK: i64 = 60 * DAY_US;
const KEPT: i64 = 365 * DAY_US;

/// Candles in one request. The endpoint answers with more, but documents less.
const CANDLES: i64 = 1_000;

/// Most funding rates in one answer.
const FUNDING_RATES: usize = 100;

/// Most orders or fills in one answer.
const PAGE: usize = 200;

/// More pages than this of one week mean that the offset is not honoured.
const MOST_PAGES: usize = 500;

/// Phemex opened in 2019, so there is nothing to ask for before it.
const OPENED_MS: i64 = 1_546_300_800_000;

fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

/// Start of the first candle that opens at a moment or after it, in seconds.
fn first_candle(since_ms: i64, interval: Interval) -> i64 {
    let since = (since_ms.max(0) + 999) / 1_000;
    let step = interval.to_seconds() as i64;
    // Weeks start on Monday, and the epoch was a Thursday.
    let offset = match interval {
        Interval::W1 => 4 * 86_400,
        _ => 0,
    };
    since + (offset - since).rem_euclid(step)
}

fn candle(row: &Value, instrument: &Instrument, meta: &Meta) -> ExchangeResult<Candle> {
    let number = |index: usize| {
        wire::decimal(&row[index]).ok_or_else(|| wire::unreadable("a candle without a number"))
    };
    let kind = kind_of(instrument);
    let price = |index: usize| {
        number(index).map(|price| match kind {
            Kind::Linear => price,
            _ => wire::unscale(price, meta.price_scale),
        })
    };
    let (volume, turnover) = match kind {
        Kind::Linear => (number(7)?, number(8)?),
        // Volume is in contracts, worth a fixed sum of the quote currency each.
        Kind::Inverse => {
            let volume = instrument.from_contracts(number(7)?);
            (volume, volume)
        }
        Kind::Spot => (
            wire::unscale(number(7)?, meta.base_scale),
            wire::unscale(number(8)?, meta.quote_scale),
        ),
    };
    let opened = row[0]
        .as_i64()
        .ok_or_else(|| wire::unreadable("a candle without a time"))?;
    Ok(Candle {
        open_us: opened * 1_000_000,
        open: price(3)?,
        high: price(4)?,
        low: price(5)?,
        close: price(6)?,
        volume,
        turnover: Some(turnover),
    })
}

impl PhemexTrader {
    /// The candles that open between two moments, both included, oldest first.
    async fn candle_window(
        &self,
        instrument: &Instrument,
        meta: &Meta,
        interval: Interval,
        from: i64,
        to: i64,
    ) -> ExchangeResult<Vec<Candle>> {
        let query = format!(
            "symbol={}&resolution={}&from={from}&to={to}",
            instrument.native,
            interval.to_seconds()
        );
        let path = "/exchange/public/md/v2/kline/list";
        let answer = self.api().public(path, &query).await?;
        let mut candles = wire::rows(&answer)?
            .into_iter()
            .map(|row| candle(row, instrument, meta))
            .collect::<ExchangeResult<Vec<_>>>()?;
        candles.retain(|candle| (from..=to).contains(&(candle.open_us / 1_000_000)));
        candles.sort_by_key(|candle| candle.open_us);
        candles.dedup_by_key(|candle| candle.open_us);
        Ok(candles)
    }

    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        meta: &Meta,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let limit = limit as usize;
        let step = interval.to_seconds() as i64;
        let span = step * CANDLES;
        let now = timestamp_ms() / 1_000;
        let mut found: Vec<Candle> = Vec::new();
        if let Some(since) = since_us {
            let listed = meta.listed_ms.unwrap_or(0).max(OPENED_MS);
            // A week before the listing, so that its first candle is inside.
            let floor = listed - 7 * 86_400_000;
            let mut from = first_candle((since / 1_000).max(floor), interval);
            while found.len() < limit && from <= now {
                // Phemex refuses a window that ends in the future.
                let to = (from + span - 1).min(now);
                let window = self.candle_window(instrument, meta, interval, from, to);
                found.extend(window.await?);
                from = to + 1;
            }
            found.truncate(limit);
            return Ok(found);
        }
        let mut to = now;
        while found.len() < limit {
            let from = (to - span + 1).max(0);
            let mut window = self
                .candle_window(instrument, meta, interval, from, to)
                .await?;
            if window.is_empty() {
                break;
            }
            window.append(&mut found);
            found = window;
            if from == 0 {
                break;
            }
            to = from - 1;
        }
        Ok(found.split_off(found.len().saturating_sub(limit)))
    }

    pub(crate) async fn read_funding_rate(
        &self,
        instrument: &Instrument,
    ) -> ExchangeResult<FundingRate> {
        let query = format!("symbol={}", instrument.native);
        let path = "/contract-biz/public/real-funding-rates";
        let answer = self.api().public(path, &query).await?;
        let found = wire::rows(&answer)?
            .into_iter()
            .find(|row| row["symbol"] == instrument.native.as_str());
        let Some(found) = found else {
            let message = format!("no funding rate of {}", instrument.symbol);
            return Err(wire::unreadable(message));
        };
        let row = Row(found);
        Ok(FundingRate {
            symbol: instrument.symbol.clone(),
            rate: row.need_dec(&["fundingRate"])?,
            funding_us: row
                .int(&["nextfundingTime"])
                .map(|ms| ms * 1_000)
                .ok_or_else(|| wire::unreadable("no time of the next funding"))?,
            interval_us: row
                .int(&["fundingInterval"])
                .map(|seconds| seconds * 1_000_000),
        })
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        meta: &Meta,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let Some(series) = meta.funding_symbol.as_deref() else {
            let message = format!("{} names no funding rate", instrument.symbol);
            return Err(wire::unreadable(message));
        };
        let limit = limit as usize;
        let page = |bounds: String| async move {
            let query = format!("symbol={series}&limit={FUNDING_RATES}{bounds}");
            let path = "/api-data/public/data/funding-rate-history";
            let answer = self.api().public(path, &query).await?;
            let mut rates = wire::rows(&answer)?
                .into_iter()
                .map(|row| {
                    let row = Row(row);
                    Ok(FundingRate {
                        symbol: instrument.symbol.clone(),
                        rate: row.need_dec(&["fundingRate"])?,
                        funding_us: row
                            .int(&["fundingTime"])
                            .map(|ms| ms * 1_000)
                            .ok_or_else(|| wire::unreadable("a rate without a time"))?,
                        interval_us: row
                            .int(&["intervalSeconds"])
                            .map(|seconds| seconds * 1_000_000),
                    })
                })
                .collect::<ExchangeResult<Vec<_>>>()?;
            rates.sort_by_key(|rate| rate.funding_us);
            ExchangeResult::Ok(rates)
        };
        let mut found: Vec<FundingRate> = Vec::new();
        if let Some(since) = since_us {
            // Rounded up: a rate before the moment is not wanted.
            let mut start = (since.max(0) + 999) / 1_000;
            while found.len() < limit {
                let rates = page(format!("&start={start}")).await?;
                let full = rates.len() >= FUNDING_RATES;
                let Some(last) = rates.last() else { break };
                if last.funding_us / 1_000 < start {
                    break;
                }
                start = last.funding_us / 1_000 + 1;
                found.extend(rates);
                if !full {
                    break;
                }
            }
            found.truncate(limit);
            return Ok(found);
        }
        let mut bounds = String::new();
        while found.len() < limit {
            let mut rates = page(bounds).await?;
            let full = rates.len() >= FUNDING_RATES;
            let Some(first) = rates.first() else { break };
            bounds = format!("&end={}", first.funding_us / 1_000 - 1);
            rates.append(&mut found);
            found = rates;
            if !full {
                break;
            }
        }
        Ok(found.split_off(found.len().saturating_sub(limit)))
    }

    /// All rows of a window of the history, in no particular order.
    async fn history_rows(
        &self,
        path: &str,
        instrument: &Instrument,
        window: Window,
    ) -> ExchangeResult<Vec<Value>> {
        let (start, end) = window.ms();
        let mut found = Vec::new();
        if start > end {
            return Ok(found);
        }
        for page in 0..MOST_PAGES {
            let query = format!(
                "symbol={}&start={start}&end={end}&offset={}&limit={PAGE}",
                instrument.native,
                page * PAGE
            );
            let answer = match self.api().private(path, &query).await {
                Ok(answer) => answer,
                Err(error) if error.kind() == ErrorKind::OrderNotFound => return Ok(found),
                Err(error) => return Err(error),
            };
            let rows = wire::rows(&answer)?;
            let full = rows.len() >= PAGE;
            found.extend(rows.into_iter().cloned());
            if !full {
                return Ok(found);
            }
        }
        Err(wire::unreadable("a history that does not end"))
    }

    /// The first entries since a moment, or the last ones, oldest first.
    async fn entries<T>(
        &self,
        path: &str,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
        key: impl Fn(&T) -> (i64, String),
        read: impl Fn(&Value) -> ExchangeResult<Option<T>>,
    ) -> ExchangeResult<Vec<T>> {
        let (read, key) = (&read, &key);
        let window = |window: Window| async move {
            let mut entries = Vec::new();
            // A new entry moves the offsets, so a row can come twice.
            let mut seen = HashSet::new();
            for row in self.history_rows(path, instrument, window).await? {
                if let Some(entry) = read(&row)? {
                    if seen.insert(key(&entry).1) {
                        entries.push(entry);
                    }
                }
            }
            entries.sort_by_key(|entry| key(entry));
            ExchangeResult::Ok(entries)
        };
        let now = now_us();
        if let Some(since) = since_us {
            let part = |asked: Window| {
                let entries = window(asked);
                async move {
                    Ok(Part {
                        entries: entries.await?,
                        complete: true,
                    })
                }
            };
            let since = since.max(now - KEPT);
            let time = |entry: &T| key(entry).0;
            return history_from(since, now, WEEK, limit, time, part).await;
        }
        let limit = limit as usize;
        let week = DAY_US * 7;
        let mut found: Vec<T> = Vec::new();
        let mut end_us = now;
        while found.len() < limit && end_us > now - LOOKED_BACK {
            let start_us = end_us - week + 1;
            let mut entries = window(Window { start_us, end_us }).await?;
            entries.append(&mut found);
            found = entries;
            end_us = start_us - 1;
        }
        Ok(found.split_off(found.len().saturating_sub(limit)))
    }

    pub(crate) async fn read_orders(
        &self,
        instrument: &Instrument,
        meta: &Meta,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let path = match kind_of(instrument) {
            Kind::Linear => "/api-data/g-futures/orders",
            Kind::Inverse => "/api-data/futures/orders",
            Kind::Spot => "/api-data/spots/orders",
        };
        let key = |order: &Order| {
            let at = order.created_us.unwrap_or_default();
            (at, order.order_id.clone())
        };
        let read = |row: &Value| {
            let order = wire::order(Row(row), instrument, meta)?;
            Ok((!order.status.is_active()).then_some(order))
        };
        self.entries(path, instrument, since_us, limit, key, read)
            .await
    }

    pub(crate) async fn read_fills(
        &self,
        instrument: &Instrument,
        meta: &Meta,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let path = match kind_of(instrument) {
            Kind::Linear => "/api-data/g-futures/trades",
            Kind::Inverse => "/api-data/futures/trades",
            Kind::Spot => "/api-data/spots/trades",
        };
        let key = |fill: &Fill| (fill.ts_us, fill.fill_id.clone());
        let read = |row: &Value| {
            let row = Row(row);
            match wire::is_trade(row) {
                true => wire::fill(row, instrument, meta).map(Some),
                false => Ok(None),
            }
        };
        self.entries(path, instrument, since_us, limit, key, read)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candles_start_on_their_boundaries() {
        // 2023-11-14 22:13:20 UTC, a Tuesday.
        let at = 1_700_000_000_000;
        assert_eq!(first_candle(at, Interval::M1), 1_700_000_040);
        assert_eq!(first_candle(at, Interval::H4), 1_700_006_400);
        // Monday, 2023-11-20.
        assert_eq!(first_candle(at, Interval::W1), 1_700_438_400);
        assert_eq!(first_candle(-5, Interval::D1), 0);
    }
}
