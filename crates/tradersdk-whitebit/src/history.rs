//! Lists that take more than one call: candles, funding, orders and fills.

use std::collections::{BTreeMap, HashSet};

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::Mode;
use tradersdk_core::utils::timestamp_us;

use crate::config::NAME;
use crate::trader::WhitebitTrader;
use crate::wire::{is_of, DealRow, FundingRow, KlineRow, Listing, OrderRow};

/// Candles the exchange returns in one answer.
const CANDLES: u32 = 1_440;
const FUNDING_PAGE: usize = 100;
const ORDERS_PAGE: usize = 500;
const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;
/// The longest period of one history call is 31 days.
const WINDOW: i64 = 30 * DAY;
/// History older than six months is not kept.
const KEPT: i64 = 183 * DAY;

/// Rows of an answer that is a list, or an object of lists keyed by market.
pub(crate) fn keyed<T: DeserializeOwned>(value: Value) -> ExchangeResult<Vec<(Option<String>, T)>> {
    let lists: Vec<(Option<String>, Value)> = match value {
        Value::Array(rows) => rows.into_iter().map(|row| (None, row)).collect(),
        Value::Object(markets) => markets
            .into_iter()
            .flat_map(|(market, rows)| {
                let rows = match rows {
                    Value::Array(rows) => rows,
                    other => vec![other],
                };
                rows.into_iter().map(move |row| (Some(market.clone()), row))
            })
            .collect(),
        Value::Null => Vec::new(),
        other => {
            let message = format!("not a list: {other}");
            return Err(ExchangeError::invalid_response(NAME, message));
        }
    };
    lists
        .into_iter()
        .map(|(market, row)| {
            serde_json::from_value(row)
                .map(|row| (market, row))
                .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
        })
        .collect()
}

fn interval_name(interval: Interval) -> &'static str {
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

/// The newest `limit` entries, or the first ones when a start was asked for.
fn cut<T>(mut entries: Vec<T>, since_us: Option<i64>, limit: u32) -> Vec<T> {
    let limit = limit as usize;
    match since_us {
        Some(_) => entries.truncate(limit),
        None => {
            entries.drain(..entries.len().saturating_sub(limit));
        }
    }
    entries
}

impl WhitebitTrader {
    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let base = format!(
            "/api/v1/public/kline?market={}&interval={}",
            instrument.native,
            interval_name(interval)
        );
        candles_from(
            interval,
            since_us,
            limit,
            CANDLES - 1,
            CANDLES - 1,
            |window, count| {
                // Never `limit`: with it the exchange ignores `start` and leaves
                // out the candle that is still forming.
                let now = timestamp_us();
                let (start, end) = match window {
                    // An end in the future is refused.
                    Some(window) => (window.start_us, window.end_us.min(now)),
                    None => {
                        // A few more for months longer than the nominal one.
                        let spans = (count + count / 16 + 1).min(CANDLES - 1);
                        let length = interval.to_seconds() as i64 * SECOND;
                        (now - length * i64::from(spans), now)
                    }
                };
                let (start, end) = (start.min(end) / SECOND, end / SECOND);
                let path = format!("{base}&start={start}&end={end}");
                async move {
                    let rows: Vec<KlineRow> = self.api().rest().public(&path, 10).await?;
                    // The candle that holds the start comes too.
                    let start = window.map_or(i64::MIN, |window| window.start_us);
                    Ok(rows
                        .into_iter()
                        .map(Candle::from)
                        .filter(|candle| candle.open_us >= start)
                        .collect())
                }
            },
        )
        .await
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut base = format!(
            "/api/v4/public/funding-history/{}?limit={FUNDING_PAGE}",
            instrument.native
        );
        if let Some(since) = since_us {
            let end = timestamp_us() / SECOND;
            let start = since.saturating_add(SECOND - 1) / SECOND;
            if start > end {
                return Ok(Vec::new());
            }
            base.push_str(&format!("&startDate={start}&endDate={end}"));
        }
        // The exchange lists the newest first, so a start is reached last.
        let mut found = BTreeMap::new();
        let mut offset = 0;
        loop {
            let path = format!("{base}&offset={offset}");
            let rows: Vec<FundingRow> = self.api().rest().public(&path, 5).await?;
            let full = rows.len() >= FUNDING_PAGE;
            let before = found.len();
            for row in rows {
                found.insert(row.funding_time, row.rate(instrument.symbol.clone()));
            }
            let enough = since_us.is_none() && found.len() >= limit as usize;
            if !full || enough || found.len() == before {
                break;
            }
            offset += FUNDING_PAGE;
        }
        Ok(cut(found.into_values().collect(), since_us, limit))
    }

    /// All rows of a history call from `since_us`, 30 days at a time, until
    /// `limit` of them are found.
    async fn history_rows<T: DeserializeOwned>(
        &self,
        path: &str,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
        id: impl Fn(&T) -> String,
    ) -> ExchangeResult<Vec<(Option<String>, T)>> {
        let mut params = Map::new();
        if let Some(symbol) = symbol {
            let native = self.instrument(symbol).await?.native.clone();
            params.insert("market".into(), native.into());
        }
        let now = timestamp_us();
        let mut start = since_us.unwrap_or(now - WINDOW).max(now - KEPT);
        let mut found = Vec::new();
        let mut seen = HashSet::new();
        while start <= now && found.len() < limit as usize {
            let end = start.saturating_add(WINDOW).min(now);
            params.insert("startDate".into(), (start / SECOND).into());
            params.insert("endDate".into(), (end / SECOND + 1).into());
            let mut offset = 0;
            loop {
                params.insert("offset".into(), offset.into());
                params.insert("limit".into(), ORDERS_PAGE.into());
                let answer: Value = self.api().rest().private(Mode::Read, path, &params).await?;
                let rows = keyed::<T>(answer)?;
                let full = rows.len() >= ORDERS_PAGE;
                // Counted before the filter: a whole page may belong to the
                // other market type without being the last one.
                let before = seen.len();
                for (market, row) in rows {
                    let native = market.as_deref();
                    let ours = native.is_none_or(|name| is_of(name, self.market_type()));
                    if seen.insert(id(&row)) && ours {
                        found.push((market, row));
                    }
                }
                if !full || seen.len() == before {
                    break;
                }
                offset += ORDERS_PAGE;
            }
            start = end + 1;
        }
        Ok(found)
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let rows = self
            .history_rows::<OrderRow>(
                "/api/v4/trade-account/order/history",
                symbol,
                since_us,
                limit,
                |row| row.id.clone(),
            )
            .await?;
        let mut orders = Vec::with_capacity(rows.len());
        for (market, row) in rows {
            let market = market.or_else(|| row.market.clone());
            let order = row.order(self.names(&book), market.as_deref(), Listing::Done)?;
            if order.updated_us >= since_us {
                orders.push(order);
            }
        }
        orders.sort_by_key(|order| order.updated_us);
        Ok(cut(orders, since_us, limit))
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let book = self.instruments().await?;
        let asked = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        let rows = self
            .history_rows::<DealRow>(
                "/api/v4/trade-account/executed-history",
                symbol,
                since_us,
                limit,
                DealRow::id,
            )
            .await?;
        let mut fills = Vec::with_capacity(rows.len());
        for (market, row) in rows {
            let fill = row.fill(self.names(&book), market.as_deref().or(asked.as_deref()))?;
            if Some(fill.ts_us) >= since_us {
                fills.push(fill);
            }
        }
        fills.sort_by_key(|fill| fill.ts_us);
        Ok(cut(fills, since_us, limit))
    }
}
