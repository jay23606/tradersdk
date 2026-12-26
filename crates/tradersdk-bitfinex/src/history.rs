//! Lists that go back in time. Bitfinex gives them newest first unless asked
//! otherwise, with both ends of a time range included.

use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use tradersdk_core::exchange::*;

use crate::config::NAME;
use crate::trader::BitfinexTrader;
use crate::wire::{self, int};

const CANDLES: usize = 10_000;
/// Records of the funding status, about one a minute.
const STATUSES: usize = 5_000;
const ORDERS: usize = 2_500;
const FILLS: usize = 1_000;

/// Orders are kept for two weeks.
const ORDERS_KEPT_US: i64 = 14 * 86_400 * 1_000_000;

/// Funding is paid every 8 hours.
pub(crate) const FUNDING_EVERY_US: i64 = 8 * 3_600 * 1_000_000;

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_micros() as i64)
}

/// Milliseconds, rounded up.
fn start_ms(since_us: i64) -> i64 {
    since_us.max(0).saturating_add(999) / 1_000
}

fn candle_name(interval: Interval) -> Option<&'static str> {
    Some(match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H6 => "6h",
        Interval::H12 => "12h",
        Interval::D1 => "1D",
        Interval::W1 => "1W",
        Interval::M3 | Interval::H2 | Interval::H4 => return None,
    })
}

impl BitfinexTrader {
    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let name = candle_name(interval)
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        let path = format!("candles/trade:{name}:{}/hist", instrument.native);
        let mut found: Vec<Candle> = Vec::new();
        // Forward from the moment, or back from now.
        let mut from = since_us.map(start_ms);
        let mut until: Option<i64> = None;
        while found.len() < limit as usize {
            let size = (limit as usize - found.len()).min(CANDLES);
            let range = match (from, until) {
                (Some(start), _) => format!("&sort=1&start={start}"),
                (None, Some(end)) => format!("&sort=-1&end={end}"),
                (None, None) => "&sort=-1".to_owned(),
            };
            let query = format!("{path}?limit={size}{range}");
            let answer = self.api().get(&query, 3).await?;
            let rows = wire::rows(&answer, "candles")?;
            for row in rows {
                found.push(wire::candle(row)?);
            }
            let Some(last) = rows.last().and_then(|row| int(&row[0])) else {
                break;
            };
            if rows.len() < size {
                break;
            }
            match from {
                Some(_) => from = Some(last + 1),
                None => until = Some(last - 1),
            }
        }
        if since_us.is_none() {
            found.reverse();
        }
        Ok(found)
    }

    /// The rates that were paid. The status of a perpetual is recorded about
    /// once a minute, and the last record before a funding event has its rate.
    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let limit = limit as usize;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let path = format!("status/deriv/{}/hist", instrument.native);
        let now_ms = now_us() / 1_000;
        // By the time of the event: the time of the record and its rate.
        let mut events: BTreeMap<i64, (i64, Value)> = BTreeMap::new();
        let mut from = since_us.map(|since| start_ms(since - FUNDING_EVERY_US));
        let mut until: Option<i64> = None;
        loop {
            let range = match (from, until) {
                (Some(start), _) => format!("&sort=1&start={start}"),
                (None, Some(end)) => format!("&sort=-1&end={end}"),
                (None, None) => "&sort=-1".to_owned(),
            };
            let query = format!("{path}?limit={STATUSES}{range}");
            let answer = self.api().get(&query, 1).await?;
            let rows = wire::rows(&answer, "funding status")?;
            for row in rows {
                let (Some(at), Some(event)) = (int(&row[0]), int(&row[7])) else {
                    return Err(wire::unreadable("funding status"));
                };
                if event > now_ms || since_us.is_some_and(|since| event < start_ms(since)) {
                    continue;
                }
                let kept = events.entry(event).or_insert((at, row[11].clone()));
                if at > kept.0 {
                    *kept = (at, row[11].clone());
                }
            }
            let last = rows.last().and_then(|row| int(&row[0]));
            let (Some(last), false) = (last, rows.len() < STATUSES) else {
                break;
            };
            match from {
                // The event after those asked for has started, so the rate of
                // the last one is final.
                Some(_) if events.len() > limit => break,
                Some(_) => from = Some(last + 1),
                // The oldest event may not be whole yet, but its newest record
                // is, which is the one that counts.
                None if events.len() >= limit => break,
                None => until = Some(last - 1),
            }
        }
        let rates = events.into_iter().filter_map(|(event, (_, rate))| {
            Some(Ok(FundingRate {
                symbol: instrument.symbol.clone(),
                rate: wire::dec(&rate)?,
                funding_us: event * 1_000,
                interval_us: Some(FUNDING_EVERY_US),
            }))
        });
        let mut rates: Vec<FundingRate> = rates.collect::<ExchangeResult<_>>()?;
        match since_us {
            Some(_) => rates.truncate(limit),
            None => {
                rates.drain(..rates.len().saturating_sub(limit));
            }
        }
        Ok(rates)
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let path = match symbol {
            Some(symbol) => {
                let instrument = self.instrument(symbol).await?;
                format!("auth/r/orders/{}/hist", instrument.native)
            }
            None => "auth/r/orders/hist".to_owned(),
        };
        let book = self.instruments().await?;
        let names = self.names(&book);
        // One page of rows in a range of creation times, newest first.
        let page = |range: Value| {
            let path = path.clone();
            async move {
                let mut body = range;
                body["limit"] = json!(ORDERS);
                let answer = self.api().read(&path, &body).await?;
                ExchangeResult::Ok(wire::rows(&answer, "order history")?.to_vec())
            }
        };
        let read = |rows: &[Value]| {
            let orders = rows
                .iter()
                .filter_map(|row| names.order(row, false).transpose());
            let mut orders = orders.collect::<ExchangeResult<Vec<_>>>()?;
            orders.sort_by_key(|order| (order.created_us, order.order_id.clone()));
            ExchangeResult::Ok(orders)
        };
        let now = now_us();
        let Some(since) = since_us else {
            let mut orders = read(&page(json!({})).await?)?;
            orders.drain(..orders.len().saturating_sub(limit as usize));
            return Ok(orders);
        };
        let window = |window: Window| {
            let (start, end) = window.ms();
            let rows = (start <= end).then(|| page(json!({ "start": start, "end": end })));
            async move {
                let rows = match rows {
                    Some(rows) => rows.await?,
                    None => Vec::new(),
                };
                Ok(Part {
                    complete: rows.len() < ORDERS,
                    entries: read(&rows)?,
                })
            }
        };
        let since = since.max(now - ORDERS_KEPT_US);
        let time = |order: &Order| order.created_us.unwrap_or_default();
        history_from(since, now, Duration::MAX, limit, time, window).await
    }

    /// One page of trades, oldest first when `ascending`.
    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let limit = limit as usize;
        let path = match symbol {
            Some(symbol) => {
                let instrument = self.instrument(symbol).await?;
                format!("auth/r/trades/{}/hist", instrument.native)
            }
            None => "auth/r/trades/hist".to_owned(),
        };
        let book = self.instruments().await?;
        let names = self.names(&book);
        let currencies = self.currencies();
        let mut found: Vec<Fill> = Vec::new();
        // The border of the next page is included in it, so that fills of one
        // millisecond are not lost.
        let mut seen: HashSet<i64> = HashSet::new();
        let ascending = since_us.is_some();
        let mut border = since_us.map(start_ms);
        while found.len() < limit {
            let mut body = json!({ "limit": FILLS, "sort": if ascending { 1 } else { -1 } });
            if let Some(border) = border {
                body[if ascending { "start" } else { "end" }] = json!(border);
            }
            let answer = self.api().read(&path, &body).await?;
            let rows = wire::rows(&answer, "trades")?;
            let mut new = false;
            for row in rows {
                let id = int(&row[0]).ok_or_else(|| wire::unreadable("fill id"))?;
                if seen.insert(id) {
                    new = true;
                    found.extend(names.fill(row, &currencies)?);
                }
            }
            let Some(last) = rows.last().and_then(|row| int(&row[2])) else {
                break;
            };
            if rows.len() < FILLS {
                break;
            }
            if !new && border == Some(last) {
                let message = format!("more than {FILLS} fills in one millisecond");
                return Err(ExchangeError::invalid_response(NAME, message));
            }
            border = Some(last);
        }
        found.truncate(limit);
        if !ascending {
            found.reverse();
        }
        Ok(found)
    }
}
