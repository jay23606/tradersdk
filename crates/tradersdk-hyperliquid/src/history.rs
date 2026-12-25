//! Candles, funding, past orders and fills.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde_json::json;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::HEAVY;
use crate::trader::HyperliquidTrader;
use crate::wire::{us, CandleRow, FillRow, FundingRow, StatusRow};

/// The exchange has only this many of the latest candles of an interval.
const CANDLES_KEPT: i64 = 5_000;

/// Most rows of one answer of funding rates and of fills by time.
const FUNDING_PAGE: usize = 500;
const FILLS_PAGE: usize = 2_000;

/// Funding is paid every hour.
const HOUR: Duration = Duration::from_secs(3_600);

fn name(interval: Interval) -> Option<&'static str> {
    Some(match interval {
        Interval::M1 => "1m",
        Interval::M3 => "3m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H2 => "2h",
        Interval::H4 => "4h",
        Interval::H12 => "12h",
        Interval::D1 => "1d",
        Interval::W1 => "1w",
        Interval::H6 => return None,
    })
}

/// The first `limit` rows since a moment, or else the newest.
fn take<T>(mut rows: Vec<T>, since_us: Option<i64>, limit: u32) -> Vec<T> {
    let limit = limit as usize;
    if since_us.is_some() {
        rows.truncate(limit);
    } else {
        rows.drain(..rows.len().saturating_sub(limit));
    }
    rows
}

fn milliseconds(since_us: i64) -> i64 {
    since_us.div_euclid(1_000) + i64::from(since_us.rem_euclid(1_000) > 0)
}

impl HyperliquidTrader {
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
        let name =
            name(interval).ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        let step =
            i64::try_from(interval.to_seconds()).unwrap_or(i64::MAX / CANDLES_KEPT / 1_000) * 1_000;
        let now = timestamp_ms();
        let oldest = now - step * CANDLES_KEPT;
        let asked = since_us.map(milliseconds);
        // Without a start, a little more than asked: the last candle is open.
        let mut start = asked
            .unwrap_or_else(|| now - step * (i64::from(limit).min(CANDLES_KEPT) + 1))
            .max(oldest);
        let mut found: Vec<Candle> = Vec::new();
        while start <= now && (asked.is_none() || found.len() < limit as usize) {
            let end = now.min(start + step * CANDLES_KEPT - 1);
            let body = json!({
                "type": "candleSnapshot",
                "req": {
                    "coin": instrument.native,
                    "interval": name,
                    "startTime": start,
                    "endTime": end,
                },
            });
            let rows: Vec<CandleRow> = self.api().info(body, HEAVY).await?;
            found.extend(
                rows.into_iter()
                    .filter(|row| (start..=end).contains(&row.t))
                    .map(Candle::from),
            );
            start = end + 1;
        }
        Ok(take(found, since_us, limit))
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
        let hour = i64::try_from(HOUR.as_millis()).unwrap_or(3_600_000);
        let mut start = match since_us {
            Some(since) => milliseconds(since).max(0),
            // The answer begins at its start, so go back far enough for the
            // newest ones.
            None => (timestamp_ms() - hour * (i64::from(limit) + 2)).max(0),
        };
        let mut found: Vec<FundingRate> = Vec::new();
        loop {
            let body = json!({
                "type": "fundingHistory",
                "coin": instrument.native,
                "startTime": start,
            });
            let rows: Vec<FundingRow> = self.api().info(body, HEAVY).await?;
            let count = rows.len();
            let Some(last) = rows.iter().map(|row| row.time).max() else {
                break;
            };
            found.extend(
                rows.into_iter()
                    .filter(|row| row.time >= start)
                    .map(|row| FundingRate {
                        symbol: instrument.symbol.clone(),
                        rate: row.funding_rate,
                        funding_us: us(row.time),
                        interval_us: Some(us(hour)),
                    }),
            );
            let enough = since_us.is_some() && found.len() >= limit as usize;
            if count < FUNDING_PAGE || enough || last < start {
                break;
            }
            start = last + 1;
        }
        Ok(take(found, since_us, limit))
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let user = self.api().user()?;
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let names = self.names(&book);
        let body = json!({ "type": "historicalOrders", "user": user });
        let rows: Vec<StatusRow> = self.api().info(body, HEAVY).await?;
        // An order is listed once for each status it had: keep the last one.
        let mut latest: HashMap<u64, StatusRow> = HashMap::with_capacity(rows.len());
        for row in rows {
            let rank = |row: &StatusRow| (row.status_timestamp, row.status != "open");
            match latest.get(&row.order.oid) {
                Some(known) if rank(known) >= rank(&row) => {}
                _ => {
                    latest.insert(row.order.oid, row);
                }
            }
        }
        let mut orders = Vec::new();
        for row in latest.into_values() {
            if wanted.as_ref().is_some_and(|w| w.native != row.order.coin) {
                continue;
            }
            if since_us.is_some_and(|since| us(row.order.timestamp) < since) {
                continue;
            }
            if let Some(symbol) = names.symbol(&row.order.coin)? {
                orders.push(row.order.order(symbol, &row.status, row.status_timestamp)?);
            }
        }
        orders.sort_by(|a, b| (a.created_us, &a.order_id).cmp(&(b.created_us, &b.order_id)));
        Ok(take(orders, since_us, limit))
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let user = self.api().user()?;
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        if limit == 0 {
            return Ok(Vec::new());
        }
        let book = self.instruments().await?;
        let names = self.names(&book);
        let mine = |row: &FillRow| wanted.as_ref().is_none_or(|w| w.native == row.coin);
        let mut found: Vec<Fill> = Vec::new();
        let Some(since) = since_us else {
            let body = json!({ "type": "userFills", "user": user });
            let mut rows: Vec<FillRow> = self.api().info(body, HEAVY).await?;
            rows.sort_by_key(|row| (row.time, row.tid));
            for row in rows.into_iter().filter(|row| mine(row)) {
                if let Some(symbol) = names.symbol(&row.coin)? {
                    found.push(row.fill(symbol)?);
                }
            }
            return Ok(take(found, None, limit));
        };
        let mut start = milliseconds(since).max(0);
        // Rows of the moment a page ended at, which the next page repeats.
        let mut seen: HashSet<(u64, u64, i64, String)> = HashSet::new();
        while found.len() < limit as usize {
            let body = json!({ "type": "userFillsByTime", "user": user, "startTime": start });
            let mut rows: Vec<FillRow> = self.api().info(body, HEAVY).await?;
            rows.sort_by_key(|row| (row.time, row.tid));
            let count = rows.len();
            let Some(last) = rows.last().map(|row| row.time) else {
                break;
            };
            for row in rows {
                let key = (row.tid, row.oid, row.time, row.coin.clone());
                if row.time < start || !seen.insert(key) || !mine(&row) {
                    continue;
                }
                if let Some(symbol) = names.symbol(&row.coin)? {
                    found.push(row.fill(symbol)?);
                }
            }
            if count < FILLS_PAGE {
                break;
            }
            // A page of one moment would be asked for again and again.
            start = if last > start { last } else { last + 1 };
        }
        Ok(take(found, since_us, limit))
    }
}
