//! Lists that go back in time.

use std::collections::HashSet;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::utils::timestamp_us;

use crate::trader::CryptocomTrader;
use crate::wire::{CandleRow, FillRow, OrderRow, Rows, Valuation};

const HOUR_US: i64 = 3_600_000_000;
const DAY_US: i64 = 24 * HOUR_US;

/// Orders and trades are asked for a day at most, the span the exchange takes
/// when none is named. No longest span is documented.
const DAY: Duration = Duration::from_secs(86_400);

/// Orders and trades are kept for six months.
const KEPT_US: i64 = 180 * DAY_US;

/// How far back a list is read when no start is named.
const RECENT_US: i64 = 7 * DAY_US;

/// Most rows of one page of orders or trades.
const PAGE: usize = 100;

/// Most candles of one answer.
const CANDLES: u32 = 300;

/// Nothing is older: no candle before September 2020 was found, so the walk
/// for the first one starts at the beginning of 2020.
const LISTED_US: i64 = 1_577_836_800_000_000;

/// One answer holds 14 days of funding rates at most, counted back from its end.
const FUNDING_SPAN: Duration = Duration::from_secs(14 * 86_400);

fn now_us() -> i64 {
    timestamp_us()
}

/// The time one page of candles covers.
fn span(interval: Interval) -> i64 {
    i64::try_from(interval.to_seconds()).unwrap_or(i64::MAX / 1_000_000_000)
        * 1_000_000
        * i64::from(CANDLES)
}

fn candle_name(interval: Interval) -> Option<&'static str> {
    Some(match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H2 => "2h",
        Interval::H4 => "4h",
        Interval::H6 => "6h",
        Interval::H12 => "12h",
        Interval::D1 => "1D",
        Interval::W1 => "7D",
        Interval::M3 => return None,
    })
}

/// A row of a private list.
pub(crate) trait Entry: DeserializeOwned {
    fn id(&self) -> &str;
    fn time_us(&self) -> Option<i64>;
}

impl Entry for OrderRow {
    fn id(&self) -> &str {
        &self.order_id
    }

    fn time_us(&self) -> Option<i64> {
        self.created_us()
    }
}

impl Entry for FillRow {
    fn id(&self) -> &str {
        &self.trade_id
    }

    fn time_us(&self) -> Option<i64> {
        self.ts_us()
    }
}

/// A list of the account: its method, and whether it takes the number of rows
/// as text.
#[derive(Clone, Copy)]
struct List {
    method: &'static str,
    text_limit: bool,
}

const ORDERS: List = List {
    method: "private/get-order-history",
    text_limit: false,
};
const TRIGGER_ORDERS: List = List {
    method: "private/advanced/get-order-history",
    text_limit: true,
};
const TRADES: List = List {
    method: "private/get-trades",
    text_limit: false,
};

fn oldest_first<T: Entry>(entries: &mut [T]) {
    entries.sort_by_key(|entry| entry.time_us().unwrap_or_default());
}

impl CryptocomTrader {
    /// One answer of candles: those of a window, or the newest ones.
    async fn fetch_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        window: Option<Window>,
        most: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let times = match window {
            // The end is left out of the answer.
            Some(window) => {
                let (start, end) = window.ms();
                format!("&start_ts={start}&end_ts={}", end + 1)
            }
            None => String::new(),
        };
        let name = candle_name(interval)
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        let query = format!(
            "instrument_name={}&timeframe={name}&count={}{times}",
            percent_encode(&instrument.native),
            most.min(CANDLES)
        );
        let rows: Rows<CandleRow> = self.api().public("public/get-candlestick", &query).await?;
        Ok(rows.data.into_iter().map(Candle::from).collect())
    }

    /// The first page, counted from a moment, that has candles: its start and
    /// the oldest candle in it.
    ///
    /// The pages are read one by one. The history has holes longer than a page,
    /// so a search that skips pages would take a hole for its beginning.
    async fn first_candle(
        &self,
        instrument: &Instrument,
        interval: Interval,
        from_us: i64,
    ) -> ExchangeResult<Option<(i64, i64)>> {
        let longest = span(interval);
        let until = now_us();
        let mut start_us = from_us;
        while start_us <= until {
            let window = Window {
                start_us,
                end_us: (start_us + longest - 1).min(until),
            };
            let found = self
                .fetch_candles(instrument, interval, Some(window), CANDLES)
                .await?;
            if let Some(first) = found.iter().map(|candle| candle.open_us).min() {
                return Ok(Some((start_us, first)));
            }
            start_us += longest;
        }
        Ok(None)
    }

    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        // A start further back than one page is moved to the first candle here:
        // the search of `candles_from` does not expect holes.
        let since_us = match since_us {
            Some(since) if limit > 0 && since < now_us() - span(interval) => {
                let mut from = since.max(LISTED_US);
                // Short candles would take thousands of pages, so their start is
                // looked for in hours first.
                if span(interval) < span(Interval::H1) {
                    match self.first_candle(instrument, Interval::H1, from).await? {
                        Some((page, _)) => from = page,
                        None => return Ok(Vec::new()),
                    }
                }
                match self.first_candle(instrument, interval, from).await? {
                    Some((_, first)) => Some(first),
                    None => return Ok(Vec::new()),
                }
            }
            other => other,
        };
        let fetch = |window: Option<Window>, most: u32| {
            self.fetch_candles(instrument, interval, window, most)
        };
        candles_from(interval, since_us, limit, CANDLES, CANDLES, fetch).await
    }

    /// Funding rates of a perpetual, one for each hour.
    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let limit = limit as usize;
        let name = percent_encode(&instrument.native);
        // The rates before an end, oldest first.
        let page = |times: String| {
            let query = format!("instrument_name={name}&valuation_type=funding_hist{times}");
            async move {
                let rows: Rows<Valuation> =
                    self.api().public("public/get-valuations", &query).await?;
                let rates = rows.data.into_iter().rev().map(|row| FundingRate {
                    symbol: instrument.symbol.clone(),
                    rate: row.value,
                    funding_us: row.ts_us,
                    interval_us: Some(HOUR_US),
                });
                ExchangeResult::Ok(rates.collect::<Vec<_>>())
            }
        };
        let window = |window: Window| {
            let (start, end) = window.ms();
            page(format!("&start_ts={start}&end_ts={}&count=1000", end + 1))
        };
        if limit == 0 {
            return Ok(Vec::new());
        }
        if let Some(since) = since_us {
            let until = now_us();
            let mut since = since.max(0);
            let span = FUNDING_SPAN.as_micros() as i64;
            let first = Window {
                start_us: since,
                end_us: (since + span - 1).min(until),
            };
            // The exchange has no rates from before the contract was listed.
            if since < until - span && window(first).await?.is_empty() {
                let filled = |start_us: i64| {
                    let rates = window(Window {
                        start_us,
                        end_us: (start_us + span - 1).min(until),
                    });
                    async move { Ok(!rates.await?.is_empty()) }
                };
                let Some(start) = first_filled(since, until, FUNDING_SPAN, filled).await? else {
                    return Ok(Vec::new());
                };
                since = start;
            }
            let time = |rate: &FundingRate| rate.funding_us;
            let read = |times: Window| {
                let rates = window(times);
                async move {
                    Ok(Part {
                        entries: rates.await?,
                        complete: true,
                    })
                }
            };
            return history_from(since, until, FUNDING_SPAN, limit as u32, time, read).await;
        }
        // Back from now.
        let mut found: Vec<FundingRate> = Vec::new();
        let mut before = String::new();
        while found.len() < limit {
            let mut rates = page(format!("{before}&count=1000")).await?;
            // Each page has to go further back than the one before it.
            if let Some(known) = found.first() {
                rates.retain(|rate| rate.funding_us < known.funding_us);
            }
            let Some(oldest) = rates.first() else { break };
            before = format!("&end_ts={}", oldest.funding_us / 1_000);
            rates.append(&mut found);
            found = rates;
        }
        found.drain(..found.len().saturating_sub(limit));
        Ok(found)
    }

    /// One window of a list, oldest first. With `false` there is more in it, and
    /// the rows are the newest ones.
    async fn window_of<T: Entry>(
        &self,
        list: List,
        instrument: Option<&str>,
        window: Window,
    ) -> ExchangeResult<(Vec<T>, bool)> {
        let start = window.start_us.saturating_mul(1_000);
        let mut end = window.end_us.saturating_add(1).saturating_mul(1_000);
        let mut found: Vec<T> = Vec::new();
        let mut seen = HashSet::new();
        loop {
            let mut params = Map::new();
            if let Some(instrument) = instrument {
                params.insert("instrument_name".into(), json!(instrument));
            }
            params.insert("start_time".into(), json!(start.to_string()));
            params.insert("end_time".into(), json!(end.to_string()));
            let limit = match list.text_limit {
                true => json!(PAGE.to_string()),
                false => json!(PAGE),
            };
            params.insert("limit".into(), limit);
            let rows: Rows<T> = self.api().read(list.method, &Value::Object(params)).await?;
            let full = rows.data.len() >= PAGE;
            let oldest = rows.data.iter().filter_map(Entry::time_us).min();
            let mut new = 0;
            for row in rows.data {
                if seen.insert(row.id().to_owned()) {
                    found.push(row);
                    new += 1;
                }
            }
            if !full {
                break;
            }
            if !window.is_shortest() {
                oldest_first(&mut found);
                return Ok((found, false));
            }
            // Rows of the same moment are asked for again, so none are skipped.
            let Some(oldest) = oldest.filter(|_| new > 0) else {
                tracing::warn!("cryptocom: {} has more rows than can be read", list.method);
                break;
            };
            end = oldest.saturating_add(1).saturating_mul(1_000);
        }
        oldest_first(&mut found);
        Ok((found, true))
    }

    /// The first rows since a moment, or the newest of the last days.
    async fn since<T: Entry, R>(
        &self,
        since_us: Option<i64>,
        limit: u32,
        fetch: impl FnMut(Window) -> R,
    ) -> ExchangeResult<Vec<T>>
    where
        R: std::future::Future<Output = ExchangeResult<Part<T>>>,
    {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let until = now_us();
        let time = |row: &T| row.time_us().unwrap_or_default();
        match since_us {
            Some(since) => {
                let since = since.max(until - KEPT_US);
                history_from(since, until, DAY, limit, time, fetch).await
            }
            None => {
                let since = until - RECENT_US;
                let mut rows = history_from(since, until, DAY, u32::MAX, time, fetch).await?;
                rows.drain(..rows.len().saturating_sub(limit as usize));
                Ok(rows)
            }
        }
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let native = self.native(symbol).await?;
        let native = native.as_deref();
        let book = self.instruments().await?;
        let names = self.names(&book);
        // Orders with a trigger have a list of their own.
        let fetch = |window: Window| async move {
            let (mut rows, complete) = self.window_of::<OrderRow>(ORDERS, native, window).await?;
            let (triggers, all) = self.window_of(TRIGGER_ORDERS, native, window).await?;
            let seen: HashSet<String> = rows.iter().map(|row| row.order_id.clone()).collect();
            rows.extend(
                triggers
                    .into_iter()
                    .filter(|row: &OrderRow| !seen.contains(&row.order_id)),
            );
            rows.retain(|row| names.has(&row.instrument_name));
            oldest_first(&mut rows);
            Ok(Part {
                entries: rows,
                complete: complete && all,
            })
        };
        let rows = self.since(since_us, limit, fetch).await?;
        rows.into_iter()
            .map(|row| {
                self.note(&row);
                row.order(names)
            })
            .collect()
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let native = self.native(symbol).await?;
        let native = native.as_deref();
        let book = self.instruments().await?;
        let names = self.names(&book);
        let fetch = |window: Window| async move {
            let (mut rows, complete) = self.window_of::<FillRow>(TRADES, native, window).await?;
            rows.retain(|row| names.has(&row.instrument_name));
            Ok(Part {
                entries: rows,
                complete,
            })
        };
        let rows = self.since(since_us, limit, fetch).await?;
        rows.into_iter().map(|row| row.fill(names)).collect()
    }
}
