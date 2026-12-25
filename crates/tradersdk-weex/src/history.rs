//! Reading the past. The exchange answers for a stretch of time with its
//! newest entries, one page of them.

use std::future::Future;
use std::time::Duration;

use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::Access;
use crate::config::NAME;
use crate::trader::{joined, WeexTrader};
use crate::wire::{self, FillRow, FundingRow, OrderRow};

const DAY_US: i64 = 86_400_000_000;

/// The longest stretch of candles, orders and spot fills one request may cover.
const LONGEST: Duration = Duration::from_secs(89 * 24 * 3_600);
/// The longest stretch of funding rates and futures fills.
const WEEK: Duration = Duration::from_secs(7 * 24 * 3_600);
/// Entries of the past one request returns at most.
const CANDLE_PAGE: u32 = 100;
const ORDER_PAGE: usize = 100;
const SPOT_ORDER_PAGE: usize = 200;
const ALGO_PAGE: usize = 1_000;
const FILL_PAGE: usize = 100;
const SPOT_FILL_PAGE: usize = 200;

fn now_us() -> i64 {
    timestamp_ms().saturating_mul(1_000)
}

/// The oldest moment orders and fills are kept from: a year back.
fn a_year_ago_us() -> i64 {
    now_us() - 364 * DAY_US
}

/// The query for a stretch of time.
fn between((start, end): (i64, i64)) -> String {
    format!("startTime={start}&endTime={end}")
}

/// The newest `limit` of the entries, oldest first.
fn newest<T>(mut entries: Vec<T>, limit: u32, time_us: impl Fn(&T) -> i64) -> Vec<T> {
    entries.sort_by_key(time_us);
    let extra = entries.len().saturating_sub(limit as usize);
    entries.drain(..extra);
    entries
}

/// Every entry of a stretch of time, from requests that return one page and no
/// way to ask for the next. A full page is read again in two halves.
async fn all_between<T, F, R>(span: (i64, i64), page: usize, mut fetch: F) -> ExchangeResult<Vec<T>>
where
    F: FnMut((i64, i64)) -> R,
    R: Future<Output = ExchangeResult<Vec<T>>>,
{
    let mut found = Vec::new();
    let mut left = vec![span];
    while let Some((start, end)) = left.pop() {
        let rows = fetch((start, end)).await?;
        if rows.len() < page {
            found.extend(rows);
        } else if start < end {
            let middle = start + (end - start) / 2;
            left.push((middle + 1, end));
            left.push((start, middle));
        } else {
            let message = format!("more than {page} entries in one millisecond");
            return Err(ExchangeError::invalid_response(NAME, message));
        }
    }
    Ok(found)
}

impl WeexTrader {
    /// The 24 hours before a moment as one candle, exact to five minutes.
    pub(crate) async fn day_of_candles(
        &self,
        instrument: &Instrument,
        end_us: i64,
    ) -> ExchangeResult<Option<Candle>> {
        // A day, and the five minutes that are still running.
        let mut candles = self
            .read_candles(instrument, Interval::M5, None, 289)
            .await?;
        let length = Interval::M5.to_seconds() as i64 * 1_000_000;
        candles.retain(|candle| candle.open_us + length > end_us - DAY_US);
        Ok(Candle::join(&candles))
    }

    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        // The names the exchange has for the intervals.
        let spot = self.market_type() == MarketType::Spot;
        let name = match interval {
            Interval::M1 => "1m",
            Interval::M5 => "5m",
            Interval::M15 => "15m",
            Interval::M30 => "30m",
            Interval::H1 => "1h",
            Interval::H2 if spot => "2h",
            Interval::H4 => "4h",
            Interval::H6 if spot => "6h",
            Interval::H12 => "12h",
            Interval::D1 => "1d",
            Interval::W1 => "1w",
            Interval::M3 | Interval::H2 | Interval::H6 => {
                return Err(self.unsupported(&format!("candles of {interval:?}")));
            }
        };
        let query = format!("symbol={}&interval={name}", instrument.native);
        let length = Duration::from_secs(interval.to_seconds());
        // The latest candles come in one request, up to this many of them.
        let latest = match self.market_type() {
            MarketType::Spot => 300,
            MarketType::Swap => 1_000,
        };
        let page = CANDLE_PAGE.min((LONGEST.as_secs() / length.as_secs()) as u32);
        let opened = |candle: &Candle| candle.open_us;
        candles_from(interval, since_us, limit, latest, page, |window, count| {
            let query = &query;
            async move {
                let path = self.market_path("klines");
                let Some(window) = window else {
                    let query = format!("{query}&limit={count}");
                    let rows = self.candle_rows(&path, &query, 2).await?;
                    return Ok(newest(rows, count, opened));
                };
                // The past leaves out the candle that is still open.
                let mut rows = if window.end_us > now_us() - length.as_micros() as i64 {
                    let query = format!("{query}&limit={}", page + 2);
                    self.candle_rows(&path, &query, 2).await?
                } else {
                    let path = self.market_path("historyKlines");
                    let query = format!("{query}&{}&limit={count}", between(window.ms()));
                    self.candle_rows(&path, &query, 5).await?
                };
                rows.retain(|candle| (window.start_us..=window.end_us).contains(&candle.open_us));
                Ok(rows)
            }
        })
        .await
    }

    async fn candle_rows(
        &self,
        path: &str,
        query: &str,
        weight: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let rows: Vec<Vec<Value>> = self.api().get(Access::Public, path, query, weight).await?;
        let mut candles = rows
            .iter()
            .map(|row| wire::candle(row))
            .collect::<ExchangeResult<Vec<_>>>()?;
        // The history holds a few candles twice, once as they stood halfway.
        candles.sort_by_key(|candle| (candle.open_us, std::cmp::Reverse(candle.volume)));
        candles.dedup_by_key(|candle| candle.open_us);
        Ok(candles)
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
        let query = format!("symbol={}&limit=1000", instrument.native);
        let time = |rate: &FundingRate| rate.funding_us;
        let Some(since) = since_us else {
            let rows = self.funding_rows(instrument, &query).await?;
            return Ok(newest(rows, limit, time));
        };
        history_from(
            since.max(a_year_ago_us()),
            now_us(),
            WEEK,
            limit,
            time,
            |window| {
                let query = format!("{query}&{}", between(window.ms()));
                async move {
                    // A week has fewer rates than a page holds.
                    let mut entries = self.funding_rows(instrument, &query).await?;
                    entries.sort_by_key(time);
                    Ok(Part {
                        entries,
                        complete: true,
                    })
                }
            },
        )
        .await
    }

    async fn funding_rows(
        &self,
        instrument: &Instrument,
        query: &str,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let path = self.market_path("fundingRate");
        let rows: Vec<Value> = self.api().get(Access::Public, &path, query, 5).await?;
        let rows = wire::rows::<FundingRow>(rows, &path)?;
        Ok(rows
            .into_iter()
            .map(|row| FundingRate {
                symbol: instrument.symbol.clone(),
                rate: row.funding_rate,
                funding_us: row.funding_time,
                interval_us: None,
            })
            .collect())
    }

    /// The newest trigger orders, open and ended.
    pub(crate) async fn past_algo_rows(&self, scope: &str) -> ExchangeResult<Vec<OrderRow>> {
        let query = joined(scope, &format!("limit={ALGO_PAGE}"));
        Ok(self.algo_page(&query).await?.0)
    }

    /// One page of trigger orders, and whether there are more.
    async fn algo_page(&self, query: &str) -> ExchangeResult<(Vec<OrderRow>, bool)> {
        let path = "/capi/v3/allAlgoOrders";
        let mut answer: Value = self.api().get(Access::Signed, path, query, 5).await?;
        let more = answer["hasMore"].as_bool();
        let (Value::Array(rows), Some(more)) = (answer["orders"].take(), more) else {
            let message = format!("{path}: no list of orders");
            return Err(ExchangeError::invalid_response(NAME, message));
        };
        Ok((wire::rows(rows, path)?, more))
    }

    /// A page of the plain orders of contracts, or of the orders of spot.
    async fn past_rows(&self, query: &str) -> ExchangeResult<Vec<OrderRow>> {
        let (path, weight) = match self.market_type() {
            MarketType::Spot => ("/api/v3/allOrders", 10),
            MarketType::Swap => ("/capi/v3/order/history", 10),
        };
        let rows: Vec<Value> = self.api().get(Access::Signed, path, query, weight).await?;
        wire::rows(rows, path)
    }

    /// The orders of a stretch of time, or the newest ones without one.
    async fn order_part(&self, scope: &str, window: Option<Window>) -> ExchangeResult<Part<Order>> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        let time = window.map(|window| between(window.ms()));
        // Only a window that cannot be made shorter is read to its end.
        let whole = window.is_some_and(|window| window.is_shortest());
        let scope = match &time {
            Some(time) => joined(scope, time),
            None => scope.to_owned(),
        };
        let mut entries = Vec::new();
        let mut complete = true;
        if self.market_type() == MarketType::Spot {
            let query = joined(&scope, &format!("limit={SPOT_ORDER_PAGE}"));
            let rows = self.past_rows(&query).await?;
            complete = rows.len() < SPOT_ORDER_PAGE;
            if whole && !complete {
                let message = "more orders in one second than can be read";
                return Err(ExchangeError::invalid_response(NAME, message));
            }
            for row in rows {
                entries.push(row.order(names, false)?);
            }
        } else {
            for page in 0.. {
                let query = joined(&scope, &format!("limit={ORDER_PAGE}&page={page}"));
                let rows = self.past_rows(&query).await?;
                let more = rows.len() >= ORDER_PAGE;
                for row in rows {
                    entries.push(row.order(names, false)?);
                }
                complete = !more || whole;
                if !more || !whole {
                    break;
                }
            }
            let query = joined(&scope, &format!("limit={ALGO_PAGE}"));
            let (mut rows, more) = self.algo_page(&query).await?;
            if more && whole {
                let message = "more trigger orders in one second than can be read";
                return Err(ExchangeError::invalid_response(NAME, message));
            }
            complete &= !more;
            for row in rows.drain(..) {
                entries.push(row.order(names, true)?);
            }
        }
        entries.sort_by_key(|order: &Order| order.created_us);
        Ok(Part { entries, complete })
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let scope = self.scope(symbol).await?;
        let time = |order: &Order| order.created_us.unwrap_or_default();
        let Some(since) = since_us else {
            let part = self.order_part(&scope, None).await?;
            return Ok(newest(part.entries, limit, time));
        };
        history_from(
            since.max(a_year_ago_us()),
            now_us(),
            LONGEST,
            limit,
            time,
            |window| self.order_part(&scope, Some(window)),
        )
        .await
    }

    /// One page of fills.
    async fn fill_rows(&self, query: &str) -> ExchangeResult<Vec<Fill>> {
        let (path, weight) = match self.market_type() {
            MarketType::Spot => ("/api/v3/myTrades", 5),
            MarketType::Swap => ("/capi/v3/userTrades", 5),
        };
        let rows: Vec<Value> = self.api().get(Access::Signed, path, query, weight).await?;
        let book = self.instruments().await?;
        wire::rows::<FillRow>(rows, path)?
            .into_iter()
            .map(|row| row.fill(self.names(&book)))
            .collect()
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let scope = self.scope(symbol).await?;
        let (page, longest) = match self.market_type() {
            MarketType::Spot => (SPOT_FILL_PAGE, LONGEST),
            MarketType::Swap => (FILL_PAGE, WEEK),
        };
        let query = joined(&scope, &format!("limit={page}"));
        let time = |fill: &Fill| fill.ts_us;
        let Some(since) = since_us else {
            // The newest page of the days the exchange looks at by default.
            let rows = self.fill_rows(&query).await?;
            return Ok(newest(rows, limit, time));
        };
        history_from(
            since.max(a_year_ago_us()),
            now_us(),
            longest,
            limit,
            time,
            |window| {
                let query = &query;
                async move {
                    let read = |span| async move {
                        self.fill_rows(&format!("{query}&{}", between(span))).await
                    };
                    let (mut entries, complete) = if window.is_shortest() {
                        (all_between(window.ms(), page, read).await?, true)
                    } else {
                        let entries = read(window.ms()).await?;
                        let complete = entries.len() < page;
                        (entries, complete)
                    };
                    entries.sort_by_key(time);
                    Ok(Part { entries, complete })
                }
            },
        )
        .await
    }
}
