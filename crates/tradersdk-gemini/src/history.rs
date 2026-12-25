//! Candles, trades and the history of an account.

use std::collections::HashSet;

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::Mode;

use crate::trader::GeminiTrader;
use crate::wire::{self, CandleRow, FillRow, Names, OrderRow, TradeRow};

/// Most entries in one answer of the lists below.
const PAGE: usize = 500;

/// The name Gemini gives to a candle length.
fn interval_name(interval: Interval) -> Option<&'static str> {
    Some(match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1hr",
        Interval::H4 => "4hr",
        Interval::H6 => "6hr",
        Interval::D1 => "1day",
        Interval::W1 => "1w",
        Interval::M3 | Interval::H2 | Interval::H12 => return None,
    })
}

/// The first `limit` candles from `since_us` on, or the last `limit`, oldest
/// first.
fn choose(mut candles: Vec<Candle>, since_us: Option<i64>, limit: usize) -> Vec<Candle> {
    candles.sort_by_key(|candle| candle.open_us);
    match since_us {
        Some(since) => {
            candles.retain(|candle| candle.open_us >= since);
            candles.truncate(limit);
        }
        None => {
            candles.drain(..candles.len().saturating_sub(limit));
        }
    }
    candles
}

/// The path of a list that Gemini pages by time, and the field of its limit.
struct List {
    path: &'static str,
    limit: &'static str,
}

const ORDERS: List = List {
    path: "/v1/orders/history",
    limit: "limit_orders",
};

const FILLS: List = List {
    path: "/v1/mytrades",
    limit: "limit_trades",
};

impl GeminiTrader {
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
        let name = interval_name(interval)
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        // Gemini has one answer with a fixed stretch of the newest candles.
        let path = format!("/v2/candles/{}/{name}", instrument.native.to_lowercase());
        let rows: Vec<CandleRow> = self.api().get(&path).await?;
        let candles = rows.into_iter().map(wire::candle).collect();
        Ok(choose(candles, since_us, limit as usize))
    }

    pub(crate) async fn read_trades(
        &self,
        instrument: &Instrument,
        limit: u32,
    ) -> ExchangeResult<Vec<PublicTrade>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let path = format!(
            "/v1/trades/{}?limit_trades={}",
            instrument.native.to_lowercase(),
            (limit as usize).min(PAGE)
        );
        let rows: Vec<TradeRow> = self.api().get(&path).await?;
        let mut trades: Vec<PublicTrade> = rows
            .into_iter()
            .filter_map(|row| row.trade(instrument.symbol.clone()))
            .collect();
        // The answer is newest first.
        trades.reverse();
        trades.sort_by_key(|trade| trade.ts_us);
        Ok(trades)
    }

    /// The entries of one of the account lists. With `since_us` the first
    /// `limit` from there on, without it the newest, at most one page of
    /// Gemini's. Oldest first either way.
    async fn listed<Row, T>(
        &self,
        list: &List,
        native: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
        read: impl Fn(Row) -> ExchangeResult<Option<T>>,
        key: impl Fn(&Row) -> (i64, String),
    ) -> ExchangeResult<Vec<T>>
    where
        Row: DeserializeOwned,
    {
        let limit = limit as usize;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // Without a symbol the answer mixes spot and contracts.
        let size = match native {
            Some(_) if since_us.is_none() => limit.min(PAGE),
            _ => PAGE,
        };
        let mut from = since_us.map(|since| since.div_euclid(1_000));
        let mut seen = HashSet::new();
        let mut found: Vec<(i64, T)> = Vec::new();
        loop {
            let mut params = json!({ list.limit: size });
            if let Some(native) = native {
                params["symbol"] = json!(native.to_lowercase());
            }
            if let Some(from) = from {
                params["timestamp"] = json!(from);
            }
            let rows: Vec<Value> = self.api().private(Mode::Read, list.path, &params).await?;
            let full = rows.len() >= size;
            let mut newest = None;
            let mut fresh = 0;
            for row in rows {
                let row: Row = serde_json::from_value(row)
                    .map_err(|error| wire::invalid(error.to_string()))?;
                let (time_ms, id) = key(&row);
                newest = newest.max(Some(time_ms));
                if !seen.insert(id) {
                    continue;
                }
                fresh += 1;
                if since_us.is_some_and(|since| time_ms * 1_000 < since) {
                    continue;
                }
                if let Some(entry) = read(row)? {
                    found.push((time_ms, entry));
                }
            }
            // Gemini answers with the oldest entries from the time on, so the
            // next page begins at the newest of this one. Entries of one
            // millisecond can span two pages: that time is asked for again.
            let Some(newest) = newest.filter(|_| full && since_us.is_some()) else {
                break;
            };
            if found.len() >= limit && found.iter().filter(|(at, _)| *at < newest).count() >= limit
            {
                break;
            }
            from = Some(match fresh {
                // A whole page of one millisecond: there is no way into it.
                0 => newest + 1,
                _ => newest,
            });
        }
        found.sort_by_key(|(time_ms, _)| *time_ms);
        match since_us {
            Some(_) => found.truncate(limit),
            None => {
                found.drain(..found.len().saturating_sub(limit));
            }
        }
        Ok(found.into_iter().map(|(_, entry)| entry).collect())
    }

    /// The symbol of a request, and the instruments to read the answer with.
    async fn asked(
        &self,
        symbol: Option<&str>,
    ) -> ExchangeResult<(Option<String>, std::sync::Arc<InstrumentBook>)> {
        let native = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        Ok((native, self.instruments().await?))
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let (native, book) = self.asked(symbol).await?;
        let names = self.names(&book);
        let native = native.as_deref();
        let read = |row: OrderRow| row.order(names);
        let key = |row: &OrderRow| (row.time_ms.unwrap_or_default(), row.order_id.clone());
        self.listed(&ORDERS, native, since_us, limit, read, key)
            .await
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let (native, book) = self.asked(symbol).await?;
        let names: Names<'_> = self.names(&book);
        let native = native.as_deref();
        let read = |row: FillRow| row.fill(names, native);
        let key = |row: &FillRow| (row.time_ms, row.tid.clone());
        self.listed(&FILLS, native, since_us, limit, read, key)
            .await
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;

    use super::*;

    fn at(open_us: i64) -> Candle {
        Candle {
            open_us,
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::ONE,
            turnover: None,
        }
    }

    #[test]
    fn a_start_takes_the_first_candles_and_none_the_last() {
        let newest_first = vec![at(40), at(30), at(20), at(10)];
        let opens = |candles: Vec<Candle>| -> Vec<i64> {
            candles.iter().map(|candle| candle.open_us).collect()
        };
        assert_eq!(opens(choose(newest_first.clone(), Some(15), 2)), [20, 30]);
        assert_eq!(opens(choose(newest_first.clone(), Some(10), 1)), [10]);
        assert_eq!(opens(choose(newest_first, None, 2)), [30, 40]);
    }
}
