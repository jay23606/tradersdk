//! Lists that go back in time.

use std::collections::HashSet;
use std::time::Duration;

use serde_json::value::RawValue;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::config::NAME;
use crate::trader::DeribitTrader;
use crate::wire::{read, Chart, FillRow, FundingRow, OrderRow, Params};

const HOUR_US: i64 = 3_600_000_000;

/// Most candles in one answer; the newest of the range are kept.
const CANDLES: i64 = 5_000;

/// Most funding rates in one answer, one for each hour.
const FUNDING_RATES: usize = 744;
const FUNDING_WINDOW: Duration = Duration::from_secs(30 * 86_400);

/// Most orders and fills in one answer.
const PAGE: usize = 1_000;

/// Orders and fills are kept in two places: those of the last day or less, and
/// the history, which lags behind.
const SOURCES: [bool; 2] = [false, true];

fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

/// Only some lengths of the common list have candles here.
fn resolution(interval: Interval) -> Option<&'static str> {
    match interval {
        Interval::M1 => Some("1"),
        Interval::M3 => Some("3"),
        Interval::M5 => Some("5"),
        Interval::M15 => Some("15"),
        Interval::M30 => Some("30"),
        Interval::H1 => Some("60"),
        Interval::H2 => Some("120"),
        Interval::H6 => Some("360"),
        Interval::H12 => Some("720"),
        Interval::D1 => Some("1D"),
        Interval::H4 | Interval::W1 => None,
    }
}

/// The moment after which candles open on whole steps: those of six hours and
/// longer are counted from 08:00 UTC, when Deribit settles.
fn first_open_ms(interval: Interval) -> i64 {
    match interval {
        Interval::H6 | Interval::H12 | Interval::D1 => 8 * 3_600_000,
        _ => 0,
    }
}

/// Which orders or fills to read: those of one instrument, or those of the whole
/// market, which the exchange gives currency by currency.
enum Scope {
    Instrument(String),
    Currency(String),
}

impl Scope {
    fn method(&self, what: &str) -> String {
        let by = match self {
            Self::Instrument(_) => "instrument",
            Self::Currency(_) => "currency",
        };
        format!("private/get_{what}_by_{by}")
    }

    fn params(&self) -> Params {
        match self {
            Self::Instrument(name) => Params::new().text("instrument_name", name),
            Self::Currency(coin) => Params::new().text("currency", coin).text("kind", "future"),
        }
    }
}

/// The newest `limit` entries, or the first `limit` from a moment, oldest first.
fn cut<T>(mut found: Vec<(i64, String, T)>, since_us: Option<i64>, limit: u32) -> Vec<T> {
    found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut seen = HashSet::new();
    found.retain(|(_, id, _)| seen.insert(id.clone()));
    let limit = limit as usize;
    match since_us {
        Some(_) => found.truncate(limit),
        None => {
            found.drain(..found.len().saturating_sub(limit));
        }
    }
    found.into_iter().map(|(_, _, entry)| entry).collect()
}

impl DeribitTrader {
    async fn scopes(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Scope>> {
        if let Some(symbol) = symbol {
            let native = self.instrument(symbol).await?.native.clone();
            return Ok(vec![Scope::Instrument(native)]);
        }
        if self.market_type() == MarketType::Spot {
            return Err(ExchangeError::unsupported(
                NAME,
                "Deribit gives the history of spot by instrument: name a symbol",
            ));
        }
        let book = self.instruments().await?;
        let mut coins: Vec<String> = book
            .all()
            .iter()
            .filter_map(|instrument| instrument.settle.clone())
            .collect();
        coins.sort();
        coins.dedup();
        Ok(coins.into_iter().map(Scope::Currency).collect())
    }

    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let resolution = resolution(interval)
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        let step = interval.to_seconds() as i64 * 1_000;
        let shift = first_open_ms(interval);
        let now = timestamp_ms();
        let limit = limit as usize;
        // The range of one request, both ends included. A start inside a candle
        // gives that candle too.
        let chart = |resolution: &'static str, start: i64, end: i64| {
            let params = Params::new()
                .text("instrument_name", &instrument.native)
                .int("start_timestamp", start)
                .int("end_timestamp", end)
                .text("resolution", resolution);
            async move {
                let method = "public/get_tradingview_chart_data";
                let chart: Chart = self.api().get(method, &params).await?.result;
                chart.candles(instrument)
            }
        };
        let range = |start: i64, end: i64| chart(resolution, start, end);
        let mut found: Vec<Candle> = Vec::new();
        match since_us {
            Some(since) => {
                // Candles open on whole steps; round the moment up to one.
                let next_open =
                    |time: i64| (time - shift + step - 1).div_euclid(step) * step + shift;
                let mut start = next_open((since.max(0) + 999) / 1_000);
                let mut listed = false;
                while found.len() < limit && start <= now {
                    let count = ((limit - found.len()) as i64).min(CANDLES);
                    let end = start + (count - 1) * step;
                    let page = range(start, end.min(now)).await?;
                    // There may be years before the listing. One request of
                    // daily candles finds the first day.
                    if page.is_empty() && !listed {
                        listed = true;
                        let days = chart("1D", start, now).await?;
                        let Some(first) = days.first() else { break };
                        start = start.max(next_open(first.open_us / 1_000));
                        continue;
                    }
                    found.extend(page);
                    start = end + step;
                }
            }
            None => {
                let mut end = now;
                while found.len() < limit && end > 0 {
                    let count = ((limit - found.len()) as i64).min(CANDLES);
                    let last = (end - shift).div_euclid(step) * step + shift;
                    let start = last - (count - 1) * step;
                    let mut page = range(start.max(0), end).await?;
                    if page.is_empty() {
                        break;
                    }
                    page.append(&mut found);
                    found = page;
                    end = start - 1;
                }
                found.drain(..found.len().saturating_sub(limit));
            }
        }
        found.truncate(limit);
        Ok(found)
    }

    async fn funding_page(
        &self,
        instrument: &Instrument,
        window: Window,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let (start, end) = window.ms();
        if start > end {
            return Ok(Vec::new());
        }
        let params = Params::new()
            .text("instrument_name", &instrument.native)
            .int("start_timestamp", start)
            .int("end_timestamp", end);
        let method = "public/get_funding_rate_history";
        let rows: Vec<FundingRow> = self.api().get(method, &params).await?.result;
        let mut rates = rows
            .iter()
            .map(|row| row.rate(instrument.symbol.clone()))
            .collect::<ExchangeResult<Vec<_>>>()?;
        rates.sort_by_key(|rate| rate.funding_us);
        Ok(rates)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        if let Some(since) = since_us {
            let fetch = |window: Window| async move {
                let entries = self.funding_page(instrument, window).await?;
                Ok(Part {
                    complete: entries.len() < FUNDING_RATES,
                    entries,
                })
            };
            let time = |rate: &FundingRate| rate.funding_us;
            return history_from(since, now_us(), FUNDING_WINDOW, limit, time, fetch).await;
        }
        let limit = limit as usize;
        let mut found: Vec<FundingRate> = Vec::new();
        let mut end_us = now_us();
        while found.len() < limit {
            let hours = (limit - found.len()).min(FUNDING_RATES - 1) as i64;
            let window = Window {
                start_us: end_us - hours * HOUR_US,
                end_us,
            };
            let mut page = self.funding_page(instrument, window).await?;
            if page.is_empty() {
                break;
            }
            page.append(&mut found);
            found = page;
            end_us = window.start_us - 1_000;
        }
        found.drain(..found.len().saturating_sub(limit));
        Ok(found)
    }

    /// The orders of one instrument or currency, in one of the two places.
    async fn order_rows(
        &self,
        scope: &Scope,
        historical: bool,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OrderRow>> {
        let method = scope.method("order_history");
        let mut found: Vec<OrderRow> = Vec::new();
        let mut offset = 0;
        loop {
            let params = scope
                .params()
                .int("count", PAGE as i64)
                .int("offset", offset)
                .flag("include_old", true)
                .flag("include_unfilled", true)
                .flag("historical", historical);
            // The newest come first, and there is no way to ask for a time.
            let page: Vec<Box<RawValue>> = self.api().get(&method, &params).await?.result;
            let full = page.len() == PAGE;
            offset += page.len() as i64;
            let mut oldest = i64::MAX;
            for row in page {
                let row: OrderRow = read(row.get(), &method)?;
                oldest = oldest.min(row.created_us().unwrap_or(i64::MAX));
                found.push(row);
            }
            let enough = match since_us {
                Some(since) => oldest < since,
                None => found.len() >= limit as usize,
            };
            if !full || enough {
                return Ok(found);
            }
        }
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let mut found = Vec::new();
        for scope in self.scopes(symbol).await? {
            for historical in SOURCES {
                for row in self.order_rows(&scope, historical, since_us, limit).await? {
                    let order = row.order(self.names(&book))?;
                    let time = order.created_us.unwrap_or_default();
                    if since_us.is_none_or(|since| time >= since) {
                        found.push((time, order.order_id.clone(), order));
                    }
                }
            }
        }
        Ok(cut(found, since_us, limit))
    }

    /// The fills of one instrument or currency, in one of the two places.
    async fn fill_rows(
        &self,
        scope: &Scope,
        historical: bool,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FillRow>> {
        #[derive(serde::Deserialize)]
        struct Trades {
            trades: Vec<Box<RawValue>>,
            has_more: bool,
        }

        let method = scope.method("user_trades");
        // Only the methods by time take both ends for a currency.
        let method = match scope {
            Scope::Instrument(_) => method,
            Scope::Currency(_) => format!("{method}_and_time"),
        };
        let mut start = since_us.map_or(0, |since| (since.max(0) + 999) / 1_000);
        let mut end = timestamp_ms() + 60_000;
        let mut seen = HashSet::new();
        let mut found: Vec<FillRow> = Vec::new();
        loop {
            let params = scope
                .params()
                .int("start_timestamp", start)
                .int("end_timestamp", end)
                .int("count", PAGE as i64)
                .text("sorting", if since_us.is_some() { "asc" } else { "desc" })
                .flag("historical", historical);
            let page: Trades = self.api().get(&method, &params).await?.result;
            let mut new = 0;
            for row in page.trades {
                let row: FillRow = read(row.get(), &method)?;
                // Trades of one moment can fall on both sides of a page, so the
                // next page starts at the last moment again.
                if seen.insert(row.id().to_owned()) {
                    new += 1;
                    let time = row.ts_us() / 1_000;
                    match since_us {
                        Some(_) => start = start.max(time),
                        None => end = end.min(time),
                    }
                    found.push(row);
                }
            }
            if !page.has_more || new == 0 || found.len() >= limit as usize {
                return Ok(found);
            }
        }
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let book = self.instruments().await?;
        let mut found = Vec::new();
        for scope in self.scopes(symbol).await? {
            for historical in SOURCES {
                for row in self.fill_rows(&scope, historical, since_us, limit).await? {
                    let fill = row.fill(self.names(&book))?;
                    found.push((fill.ts_us, fill.fill_id.clone(), fill));
                }
            }
        }
        Ok(cut(found, since_us, limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(times: &[i64]) -> Vec<(i64, String, i64)> {
        let entry = |time: &i64| (*time, time.to_string(), *time);
        times.iter().map(entry).collect()
    }

    #[test]
    fn long_candles_open_when_deribit_settles() {
        let hour = |interval| first_open_ms(interval) / 3_600_000 % 24;
        assert_eq!(hour(Interval::H6), 8);
        assert_eq!(hour(Interval::H12), 8);
        assert_eq!(hour(Interval::D1), 8);
        assert_eq!(hour(Interval::H2), 0);
    }

    #[test]
    fn a_list_is_cut_at_the_right_end() {
        let found = entries(&[3, 1, 2, 3, 4]);
        assert_eq!(cut(found.clone(), None, 2), [3, 4]);
        assert_eq!(cut(found, Some(1), 2), [1, 2]);
    }
}
