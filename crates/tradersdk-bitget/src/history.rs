//! Lists that go back in time. Bitget gives the newest first and in pages.

use std::cmp::Reverse;
use std::time::Duration;

use serde::de::DeserializeOwned;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::{Access, Cursor, List};
use crate::trader::{contract_list, BitgetTrader, PLAN_LISTS, SPOT_LISTS};
use crate::wire::{candle, FillRow, FundingRow, OrderRow};

const DAY_MS: i64 = 86_400_000;

/// Orders and fills are read for 90 days at most, in one request and in all. A
/// day less covers the way of the request.
const KEPT: Duration = Duration::from_secs(89 * 86_400);

/// A request for candles of contracts covers 90 days at most. This is the
/// largest whole number of weeks in that.
const CONTRACT_SPAN_MS: i64 = 84 * DAY_MS;

/// Candles of one page of the newest ones and of one page of older ones.
const NEWEST_CANDLES: u32 = 1_000;
const CANDLES: u32 = 200;
const FUNDING_RATES: usize = 100;

fn now_ms() -> i64 {
    timestamp_ms()
}

/// Start of the first candle that opens at a moment or after it.
fn first_candle(since_us: i64, interval: Interval) -> i64 {
    // Milliseconds, rounded up.
    let since = (since_us.max(0) + 999) / 1_000;
    let step = interval.to_seconds() as i64 * 1_000;
    // Weeks start on Monday, and the epoch was a Thursday.
    let offset = match interval {
        Interval::W1 => 4 * DAY_MS,
        _ => 0,
    };
    since + (offset - since).rem_euclid(step)
}

/// The names of six hours and longer are those that open by UTC.
fn candle_name(interval: Interval, swap: bool) -> Option<&'static str> {
    Some(match (interval, swap) {
        (Interval::M1, true) => "1m",
        (Interval::M3, true) => "3m",
        (Interval::M5, true) => "5m",
        (Interval::M15, true) => "15m",
        (Interval::M30, true) => "30m",
        (Interval::H1, true) => "1H",
        (Interval::H2, true) => "2H",
        (Interval::H4, true) => "4H",
        (Interval::M1, false) => "1min",
        (Interval::M3, false) => "3min",
        (Interval::M5, false) => "5min",
        (Interval::M15, false) => "15min",
        (Interval::M30, false) => "30min",
        (Interval::H1, false) => "1h",
        (Interval::H2, false) => return None,
        (Interval::H4, false) => "4h",
        (Interval::H6, _) => "6Hutc",
        (Interval::H12, _) => "12Hutc",
        (Interval::D1, _) => "1Dutc",
        (Interval::W1, _) => "1Wutc",
    })
}

/// The window as Bitget takes it. `None` when no whole millisecond is inside.
fn between(window: Window) -> Option<String> {
    let (start, end) = window.ms();
    (start <= end).then(|| format!("startTime={start}&endTime={end}"))
}

fn joined(scope: &str, rest: &str) -> String {
    match (scope, rest) {
        ("", _) => rest.to_owned(),
        (_, "") => scope.to_owned(),
        _ => format!("{scope}&{rest}"),
    }
}

impl BitgetTrader {
    async fn candle_page(&self, history: bool, query: &str) -> ExchangeResult<Vec<Candle>> {
        let path = match (self.swap(), history) {
            (true, true) => "/api/v2/mix/market/history-candles",
            (true, false) => "/api/v2/mix/market/candles",
            (false, true) => "/api/v2/spot/market/history-candles",
            (false, false) => "/api/v2/spot/market/candles",
        };
        let answer = self.api().get(Access::Public, path, query).await?;
        let rows: Vec<Vec<String>> = answer.data;
        let mut candles = rows
            .iter()
            .map(|row| candle(row))
            .collect::<ExchangeResult<Vec<_>>>()?;
        candles.sort_by_key(|candle| candle.open_us);
        Ok(candles)
    }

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
        let name = candle_name(interval, self.swap())
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        let query = format!("{}&granularity={name}", self.of(instrument));
        match since_us {
            Some(since) => {
                self.candles_from(&query, interval, first_candle(since, interval), limit)
                    .await
            }
            None => self.newest_candles(&query, limit).await,
        }
    }

    /// The newest candles, then older pages of closed ones.
    async fn newest_candles(&self, query: &str, limit: u32) -> ExchangeResult<Vec<Candle>> {
        let size = limit.min(NEWEST_CANDLES);
        let mut found = self
            .candle_page(false, &format!("{query}&limit={size}"))
            .await?;
        while found.len() < limit as usize {
            let Some(oldest) = found.first().map(|candle| candle.open_us) else {
                break;
            };
            // Candles that have closed by the time the oldest one opened.
            let query = format!("{query}&limit={CANDLES}&endTime={}", oldest / 1_000);
            let mut older = self.candle_page(true, &query).await?;
            older.retain(|candle| candle.open_us < oldest);
            if older.is_empty() {
                break;
            }
            older.append(&mut found);
            found = older;
        }
        let extra = found.len().saturating_sub(limit as usize);
        found.drain(..extra);
        Ok(found)
    }

    /// Candles from a moment on. Bitget finds candles by their end only, so the
    /// time is walked in stretches. An empty stretch doubles the next one, one
    /// that does not fit in a page is halved.
    async fn candles_from(
        &self,
        query: &str,
        interval: Interval,
        from: i64,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let step = interval.to_seconds() as i64 * 1_000;
        let longest = if self.swap() {
            CONTRACT_SPAN_MS
        } else {
            i64::MAX / 4
        };
        let page = (i64::from(CANDLES) * step).min(longest);
        let mut span = page;
        let mut cursor = from;
        let mut found: Vec<Candle> = Vec::new();
        while found.len() < limit as usize {
            let now = now_ms();
            if cursor > now {
                break;
            }
            // Candles that open before the end of the stretch.
            let end = cursor.saturating_add(span);
            let older = format!("{query}&limit={CANDLES}&endTime={end}");
            let mut part = self.candle_page(true, &older).await?;
            let cut_off = part.len() == CANDLES as usize
                && part.first().is_some_and(|c| c.open_us / 1_000 > cursor);
            if cut_off && span > page {
                span = (span / 2).max(page);
                continue;
            }
            // The candle that is still open is only in the other list.
            if end > now {
                let newest = self.candle_page(false, &format!("{query}&limit=2")).await?;
                for candle in newest {
                    if part.iter().all(|known| known.open_us != candle.open_us) {
                        part.push(candle);
                    }
                }
                part.sort_by_key(|candle| candle.open_us);
            }
            let inside = |candle: &Candle| {
                let open = candle.open_us / 1_000;
                open >= cursor && open < end
            };
            part.retain(inside);
            span = match part.is_empty() {
                true => span.saturating_mul(2).min(longest),
                false => page,
            };
            found.append(&mut part);
            cursor = end;
        }
        found.truncate(limit as usize);
        Ok(found)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let scope = self.of(instrument);
        let mut found: Vec<FundingRow> = Vec::new();
        let mut page = 1_u32;
        loop {
            let query = format!("{scope}&pageSize={FUNDING_RATES}&pageNo={page}");
            let path = "/api/v2/mix/market/history-fund-rate";
            let answer = self.api().get(Access::Public, path, &query).await?;
            let rows: Vec<FundingRow> = answer.data;
            let full = rows.len() == FUNDING_RATES;
            let mut added = false;
            for row in rows {
                // A new rate pushes the others to the next page.
                if found
                    .last()
                    .is_none_or(|oldest| row.funding_time < oldest.funding_time)
                {
                    found.push(row);
                    added = true;
                }
            }
            let enough = match since_us {
                Some(since) => found
                    .last()
                    .is_some_and(|oldest| oldest.funding_time <= since),
                None => found.len() >= limit as usize,
            };
            if !full || !added || enough {
                break;
            }
            page += 1;
        }
        found.reverse();
        match since_us {
            Some(since) => {
                found.retain(|row| row.funding_time >= since);
                found.truncate(limit as usize);
            }
            None => {
                let extra = found.len().saturating_sub(limit as usize);
                found.drain(..extra);
            }
        }
        Ok(found
            .into_iter()
            .map(|row| row.rate(instrument.symbol.clone()))
            .collect())
    }

    /// The lists of regular orders that are over.
    fn order_lists(&self, scope: &str) -> Vec<List> {
        if self.swap() {
            let path = "/api/v2/mix/order/orders-history";
            return vec![contract_list(path, scope.to_owned())];
        }
        SPOT_LISTS
            .iter()
            .map(|kind| List {
                path: "/api/v2/spot/trade/history-orders",
                query: joined(scope, &format!("tpslType={kind}")),
                rows: "",
                cursor: Cursor::OfLastRow("orderId"),
                page: 100,
            })
            .collect()
    }

    /// The lists of trigger orders that are over.
    pub(crate) fn trigger_history_lists(&self, scope: &str) -> Vec<List> {
        if !self.swap() {
            return vec![List {
                path: "/api/v2/spot/trade/history-plan-order",
                query: scope.to_owned(),
                rows: "orderList",
                cursor: Cursor::Named("idLessThan"),
                page: 100,
            }];
        }
        PLAN_LISTS
            .iter()
            .map(|kind| {
                let query = format!("planType={kind}&{scope}");
                contract_list("/api/v2/mix/order/orders-plan-history", query)
            })
            .collect()
    }

    fn fill_list(&self, scope: &str) -> List {
        if self.swap() {
            return List {
                path: "/api/v2/mix/order/fills",
                query: scope.to_owned(),
                rows: "fillList",
                cursor: Cursor::Named("endId"),
                page: 100,
            };
        }
        List {
            path: "/api/v2/spot/trade/fills",
            query: scope.to_owned(),
            rows: "",
            cursor: Cursor::OfLastRow("tradeId"),
            page: 100,
        }
    }

    /// Read several lists as one, newest first. Where one of them has more, the
    /// others are only good as far back as it was read.
    async fn read_lists<T: DeserializeOwned>(
        &self,
        lists: &[List],
        wanted: usize,
        time: impl Fn(&T) -> i64,
    ) -> ExchangeResult<(Vec<T>, bool)> {
        let mut found: Vec<T> = Vec::new();
        let mut known_from = i64::MIN;
        let mut complete = true;
        for list in lists {
            let part = self.api().rows::<T>(list, wanted).await?;
            if !part.complete {
                complete = false;
                let oldest = part.rows.iter().map(&time).min();
                known_from = known_from.max(oldest.unwrap_or(i64::MIN));
            }
            found.extend(part.rows);
        }
        found.retain(|row| time(row) >= known_from);
        found.sort_by_key(|row| Reverse(time(row)));
        Ok((found, complete))
    }

    /// The part of the history inside a window, oldest first.
    async fn read_window<T: DeserializeOwned>(
        &self,
        lists: &[List],
        window: Window,
        time: impl Fn(&T) -> i64,
    ) -> ExchangeResult<(Vec<T>, bool)> {
        let Some(times) = between(window) else {
            return Ok((Vec::new(), true));
        };
        let lists: Vec<List> = lists
            .iter()
            .map(|list| List {
                path: list.path,
                query: joined(&list.query, &times),
                rows: list.rows,
                cursor: list.cursor,
                page: list.page,
            })
            .collect();
        // All of the shortest window, else a page of each list.
        let wanted = match window.is_shortest() {
            true => usize::MAX,
            false => 100,
        };
        let (mut rows, complete) = self.read_lists(&lists, wanted, time).await?;
        rows.reverse();
        Ok((rows, complete))
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        let mut lists = Vec::new();
        for scope in self.scopes(symbol).await? {
            lists.extend(self.order_lists(&scope));
            lists.extend(self.trigger_history_lists(&scope));
        }
        let created = |row: &OrderRow| row.created.unwrap_or_default();
        // A trigger order that was carried out goes on as a regular order.
        let ended = |row: &OrderRow| {
            row.raw_status() != "executed"
                && !matches!(
                    row.status(),
                    OrderStatus::New | OrderStatus::PartiallyFilled
                )
        };
        let Some(since) = since_us else {
            let (rows, _) = self.read_lists(&lists, limit as usize, created).await?;
            let mut orders = rows
                .iter()
                .filter(|row| ended(row))
                .take(limit as usize)
                .map(|row| row.order(names))
                .collect::<ExchangeResult<Vec<_>>>()?;
            orders.reverse();
            return Ok(orders);
        };
        let lists = lists.as_slice();
        let window = |window: Window| async move {
            let (rows, complete) = self.read_window(lists, window, created).await?;
            let entries = rows.iter().filter(|row| ended(row)).map(|row| {
                let at = created(row).clamp(window.start_us, window.end_us);
                Ok((at, row.order(names)?))
            });
            Ok(Part {
                entries: entries.collect::<ExchangeResult<Vec<_>>>()?,
                complete,
            })
        };
        let now = now_ms() * 1_000;
        let since = since.max(now - KEPT.as_micros() as i64);
        let time = |(at, _): &(i64, Order)| *at;
        let found = history_from(since, now, KEPT, limit, time, window).await?;
        Ok(found.into_iter().map(|(_, order)| order).collect())
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        let lists: Vec<List> = self
            .scopes(symbol)
            .await?
            .iter()
            .map(|scope| self.fill_list(scope))
            .collect();
        let created = |row: &FillRow| row.created;
        let Some(since) = since_us else {
            let (rows, _) = self.read_lists(&lists, limit as usize, created).await?;
            let mut fills = rows
                .into_iter()
                .take(limit as usize)
                .map(|row| row.fill(names, false))
                .collect::<ExchangeResult<Vec<_>>>()?;
            fills.reverse();
            return Ok(fills);
        };
        let lists = lists.as_slice();
        let window = |window: Window| async move {
            let (rows, complete) = self.read_window(lists, window, created).await?;
            let entries = rows.into_iter().map(|row| row.fill(names, false));
            Ok(Part {
                entries: entries.collect::<ExchangeResult<Vec<_>>>()?,
                complete,
            })
        };
        let now = now_ms() * 1_000;
        let since = since.max(now - KEPT.as_micros() as i64);
        let time = |fill: &Fill| fill.ts_us;
        history_from(since, now, KEPT, limit, time, window).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candles_start_on_their_boundaries() {
        // 2023-11-14 22:13:20 UTC, a Tuesday.
        let at = 1_700_000_000_000_000;
        let first = |interval| first_candle(at, interval);
        assert_eq!(first(Interval::M1), 1_700_000_040_000);
        assert_eq!(first(Interval::H6), 1_700_006_400_000);
        assert_eq!(first(Interval::H12), 1_700_006_400_000);
        assert_eq!(first(Interval::D1), 1_700_006_400_000);
        // Monday, 2023-11-20.
        assert_eq!(first(Interval::W1), 1_700_438_400_000);
        assert_eq!(first_candle(-5, Interval::D1), 0);
    }
}
