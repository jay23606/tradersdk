//! Reads over a span of time: candles, funding, open interest, orders, fills.

use std::collections::{HashMap, HashSet};

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;
use tradersdk_core::http::{percent_encode, Mode};
use tradersdk_core::utils::timestamp_ms;

use crate::num::{dec_opt, rfc3339_us};
use crate::private::{self, Ask, Execution, SNAPSHOT_TRADES};
use crate::trader::KrakenTrader;
use crate::wire::{self, invalid, must, number, pair_of, pair_rows, ByPair, OrderRow, TradeRow};

/// An answer about open interest looks at no more periods than this.
const PERIODS: i64 = 2_000;
const DAY_S: i64 = 86_400;
const HOUR_US: i64 = 3_600_000_000;

fn now_s() -> i64 {
    timestamp_ms() / 1_000
}

/// The first `limit` entries after a start time, or the last ones without it.
/// The entries are oldest first.
fn cut<T>(mut entries: Vec<T>, forward: bool, limit: u32) -> Vec<T> {
    let limit = limit as usize;
    match forward {
        true => entries.truncate(limit),
        false => {
            entries.drain(..entries.len().saturating_sub(limit));
        }
    }
    entries
}

#[derive(Deserialize)]
struct ChartCandle {
    time: i64,
    open: Box<RawValue>,
    high: Box<RawValue>,
    low: Box<RawValue>,
    close: Box<RawValue>,
    volume: Box<RawValue>,
}

#[derive(Deserialize)]
struct Chart {
    candles: Vec<ChartCandle>,
    #[serde(default)]
    more_candles: bool,
}

#[derive(Deserialize)]
struct Analytics {
    result: AnalyticsRows,
}

#[derive(Deserialize)]
struct AnalyticsRows {
    #[serde(default)]
    timestamp: Vec<i64>,
    /// Open, high, low and close of each period.
    #[serde(default)]
    data: Vec<Vec<Box<RawValue>>>,
    #[serde(default)]
    more: bool,
}

#[derive(Deserialize)]
struct Rates {
    rates: Vec<Rate>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Rate {
    timestamp: String,
    #[serde(default, deserialize_with = "dec_opt")]
    relative_funding_rate: Option<Decimal>,
}

#[derive(Deserialize)]
struct Page {
    #[serde(alias = "closed", alias = "trades", alias = "open")]
    rows: HashMap<String, Box<RawValue>>,
    cursor: Option<Cursor>,
}

#[derive(Deserialize)]
struct Cursor {
    next: Option<String>,
}

fn resolution(interval: Interval) -> Option<&'static str> {
    Some(match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H4 => "4h",
        Interval::H12 => "12h",
        Interval::D1 => "1d",
        Interval::W1 => "1w",
        Interval::M3 | Interval::H2 | Interval::H6 => return None,
    })
}

impl KrakenTrader {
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
        let found = match self.market_type() {
            MarketType::Spot => self.spot_candles(instrument, interval, since_us).await?,
            MarketType::Swap => {
                self.chart_candles(instrument, interval, since_us, limit)
                    .await?
            }
        };
        Ok(cut(found, since_us.is_some(), limit))
    }

    /// Spot keeps the last 720 candles of an interval and no older ones.
    async fn spot_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
    ) -> ExchangeResult<Vec<Candle>> {
        if matches!(
            interval,
            Interval::M3 | Interval::H2 | Interval::H6 | Interval::H12
        ) {
            return Err(self.unsupported(&format!("spot candles of {interval:?}")));
        }
        let minutes = interval.to_seconds() / 60;
        let query = format!(
            "pair={}&interval={minutes}&assetVersion=1",
            percent_encode(&instrument.native)
        );
        let answer: ByPair = self.api().spot_public("OHLC", &query).await?;
        let mut found = Vec::new();
        for row in pair_rows(&answer)? {
            let open_us = must(row.first().map(|raw| &**raw))?
                .checked_mul(Decimal::from(1_000_000))
                .and_then(|us| i64::try_from(us).ok())
                .ok_or_else(|| invalid("a candle without time"))?;
            if since_us.is_some_and(|since| open_us < since) {
                continue;
            }
            found.push(Candle {
                open_us,
                open: must(row.get(1).map(|raw| &**raw))?,
                high: must(row.get(2).map(|raw| &**raw))?,
                low: must(row.get(3).map(|raw| &**raw))?,
                close: must(row.get(4).map(|raw| &**raw))?,
                volume: must(row.get(6).map(|raw| &**raw))?,
                turnover: None,
            });
        }
        Ok(found)
    }

    async fn chart_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let step = interval.to_seconds() as i64;
        let name = resolution(interval)
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        let path = format!("/api/charts/v1/trade/{}/{name}", instrument.native);
        let mut from = match since_us {
            Some(since) => since.max(0) / 1_000_000,
            None => (now_s() - step.saturating_mul(i64::from(limit) + 1)).max(0),
        };
        let mut found: Vec<Candle> = Vec::new();
        loop {
            // With an end in the present the answer starts at the first candle
            // there is, however long before it `from` lies. Without an end the
            // API may answer the newest candles instead.
            let query = format!("from={from}&to={}", now_s() + step);
            let page: Chart = self.api().futures(&path, &query).await?;
            let last = page.candles.last().map(|candle| candle.time / 1_000);
            for candle in page.candles {
                let open_us = candle.time * 1_000;
                if since_us.is_some_and(|since| open_us < since)
                    || found.last().is_some_and(|last| open_us <= last.open_us)
                {
                    continue;
                }
                let value = |raw: &RawValue| number(raw).ok_or_else(|| invalid("a candle"));
                found.push(Candle {
                    open_us,
                    open: value(&candle.open)?,
                    high: value(&candle.high)?,
                    low: value(&candle.low)?,
                    close: value(&candle.close)?,
                    volume: value(&candle.volume)?,
                    turnover: None,
                });
            }
            let enough = since_us.is_some() && found.len() >= limit as usize;
            match last {
                Some(last) if page.more_candles && !enough && last >= from => from = last + 1,
                _ => return Ok(found),
            }
        }
    }

    /// About a year of hourly rates comes in one answer.
    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let query = format!("symbol={}", instrument.native);
        let path = "/derivatives/api/v4/historicalfundingrates";
        let answer: Rates = self.api().futures(path, &query).await?;
        let mut found = Vec::new();
        for row in answer.rates {
            let funding_us =
                rfc3339_us(&row.timestamp).ok_or_else(|| invalid("a rate without time"))?;
            let Some(rate) = row.relative_funding_rate else {
                continue;
            };
            if since_us.is_some_and(|since| funding_us < since) {
                continue;
            }
            found.push(FundingRate {
                symbol: instrument.symbol.clone(),
                rate,
                funding_us,
                interval_us: Some(HOUR_US),
            });
        }
        found.sort_by_key(|rate| rate.funding_us);
        Ok(cut(found, since_us.is_some(), limit))
    }

    pub(crate) async fn read_open_interest(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        // The lengths are the same as those of the candles.
        if resolution(interval).is_none() {
            return Err(self.unsupported(&format!("open interest every {interval:?}")));
        }
        let step = interval.to_seconds() as i64;
        let path = format!(
            "/api/charts/v1/analytics/{}/open-interest",
            instrument.native
        );
        let mut since = match since_us {
            Some(since) => since.max(0) / 1_000_000,
            None => (now_s() - step.saturating_mul(i64::from(limit) + 1)).max(0),
        };
        let mut found: Vec<OpenInterest> = Vec::new();
        let mut looked_for_start = false;
        loop {
            let query = format!("since={since}&interval={step}");
            let page: Analytics = self.api().futures(&path, &query).await?;
            let rows = page.result;
            let last = rows.timestamp.last().copied();
            if last.is_none() && rows.more {
                // Nothing in these periods, but something after them. The days
                // tell where the history starts.
                let mut next = since.saturating_add(step * PERIODS);
                if !looked_for_start {
                    looked_for_start = true;
                    let query = format!("since={since}&interval={DAY_S}");
                    let days: Analytics = self.api().futures(&path, &query).await?;
                    next = days.result.timestamp.first().copied().unwrap_or(next);
                }
                if next > now_s() {
                    break;
                }
                since = next.max(since + step);
                continue;
            }
            for (time, values) in rows.timestamp.into_iter().zip(rows.data) {
                let ts_us = time * 1_000_000;
                if since_us.is_some_and(|since| ts_us < since)
                    || found.last().and_then(|last| last.ts_us) >= Some(ts_us)
                {
                    continue;
                }
                found.push(OpenInterest {
                    symbol: instrument.symbol.clone(),
                    quantity: must(values.get(3).map(|raw| &**raw))?,
                    value: None,
                    ts_us: Some(ts_us),
                });
            }
            let enough = since_us.is_some() && found.len() >= limit as usize;
            match last {
                Some(last) if rows.more && !enough && last >= since => since = last + 1,
                _ => break,
            }
        }
        Ok(cut(found, since_us.is_some(), limit))
    }

    /// The rows of a private spot list, newest page first. `enough` ends the
    /// paging early.
    async fn spot_rows(
        &self,
        call: &str,
        mut params: Vec<(&'static str, String)>,
        mut enough: impl FnMut(&str, &RawValue) -> ExchangeResult<bool>,
    ) -> ExchangeResult<()> {
        params.push(("with_cursor", "true".to_string()));
        let mut seen = HashSet::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut sent = params.clone();
            sent.extend(cursor.take().map(|next| ("cursor", next)));
            let page: Page = self.api().spot_private(Mode::Read, call, &sent).await?;
            let mut fresh = false;
            let mut done = false;
            for (id, row) in page.rows {
                if seen.insert(id.clone()) {
                    fresh = true;
                    done |= enough(&id, &row)?;
                }
            }
            cursor = page.cursor.and_then(|cursor| cursor.next);
            // A page is always read to its end, so that none of it is missing.
            if done || !fresh || cursor.is_none() {
                return Ok(());
            }
        }
    }

    /// The instrument of a row of a list, when it is the one asked for.
    fn row_instrument<'a>(
        &self,
        book: &'a InstrumentBook,
        pair: &str,
        only: Option<&Instrument>,
    ) -> Option<&'a Instrument> {
        let found = pair_of(book, pair);
        if found.is_none() {
            tracing::warn!("kraken: a row of the unknown pair {pair} is left out");
        }
        found.filter(|found| only.is_none_or(|only| only.symbol == found.symbol))
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        if self.market_type() == MarketType::Swap {
            return Err(self.unsupported("the history of contract orders"));
        }
        let only = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        self.api()
            .config()
            .require_credentials(crate::config::NAME)?;
        let mut params = vec![("closetime", "open".to_string())];
        // Kraken counts seconds and leaves the start itself out.
        params.extend(since_us.map(|since| ("start", (since / 1_000_000 - 1).to_string())));
        let mut found = Vec::new();
        if limit > 0 {
            self.spot_rows("ClosedOrders", params, |id, raw| {
                let row: OrderRow = wire::row(raw)?;
                if let Some(instrument) =
                    self.row_instrument(&book, &row.descr.pair, only.as_deref())
                {
                    let order = row.order(id, instrument)?;
                    if since_us.is_none_or(|since| order.created_us >= Some(since)) {
                        found.push(order);
                    }
                }
                Ok(since_us.is_none() && found.len() >= limit as usize)
            })
            .await?;
        }
        found.sort_by(|a, b| (a.created_us, &a.order_id).cmp(&(b.created_us, &b.order_id)));
        Ok(cut(found, since_us.is_some(), limit))
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let only = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        self.api()
            .config()
            .require_credentials(crate::config::NAME)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        if self.market_type() == MarketType::Swap {
            return self
                .contract_fills(&book, only.as_deref(), since_us, limit)
                .await;
        }
        let mut params = vec![("limit", "100".to_string())];
        params.extend(since_us.map(|since| ("start", (since / 1_000_000 - 1).to_string())));
        let mut found = Vec::new();
        self.spot_rows("TradesHistory", params, |id, raw| {
            let row: TradeRow = wire::row(raw)?;
            if let Some(instrument) = self.row_instrument(&book, &row.pair, only.as_deref()) {
                if since_us.is_none_or(|since| row.time_us() >= since) {
                    found.push(row.fill(id, instrument)?);
                }
            }
            Ok(since_us.is_none() && found.len() >= limit as usize)
        })
        .await?;
        found.sort_by(|a, b| (a.ts_us, &a.fill_id).cmp(&(b.ts_us, &b.fill_id)));
        Ok(cut(found, since_us.is_some(), limit))
    }

    /// Contract fills come from the snapshot of `executions` only, which holds
    /// the last 50. An answer that could be missing older ones is an error.
    async fn contract_fills(
        &self,
        book: &InstrumentBook,
        only: Option<&Instrument>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let ask = Ask {
            channel: "executions",
            params: json!({
                "asset_class": "derivatives",
                "snap_trades": true,
                "snap_orders": false,
            }),
            optional: false,
        };
        let found = private::snapshot(self.api(), vec![ask]).await?;
        let rows: Vec<Execution> = private::data(&found, "executions")?;
        let trades: Vec<&Execution> = rows.iter().filter(|row| row.is_trade()).collect();
        let full = trades.len() >= SNAPSHOT_TRADES;
        let oldest = trades.iter().filter_map(|row| row.time_us()).min();
        let mut fills = Vec::new();
        for row in trades {
            let fill = row.fill(None, book)?;
            if only.is_none_or(|only| only.symbol == fill.symbol)
                && since_us.is_none_or(|since| fill.ts_us >= since)
            {
                fills.push(fill);
            }
        }
        let cut_short = full
            && match since_us {
                Some(since) => oldest.is_none_or(|oldest| oldest > since),
                None => fills.is_empty(),
            };
        if cut_short {
            return Err(self.unsupported("contract fills older than the last 50"));
        }
        fills.sort_by(|a, b| (a.ts_us, &a.fill_id).cmp(&(b.ts_us, &b.fill_id)));
        Ok(cut(fills, since_us.is_some(), limit))
    }
}
