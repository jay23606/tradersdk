//! Candles, orders and executions of the past.

use std::time::Duration;

use serde::Deserialize;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_us;

use crate::api::{Access, Params};
use crate::config::NAME;
use crate::num::kst_text;
use crate::trader::BithumbTrader;
use crate::wire::{CandleRow, OrderRow};

/// Most candles of one answer. Bithumb gives this many when more are asked.
const CANDLES_AT_ONCE: u32 = 200;

/// Longest time that the closed orders are asked for at once.
const WEEK: Duration = Duration::from_secs(7 * 86_400);

/// Largest pages of the order lists.
const CLOSED_AT_ONCE: u32 = 1_000;
const OPEN_AT_ONCE: u32 = 100;

/// Ways an order ends.
const ENDED: [&str; 2] = ["done", "cancel"];

#[derive(Deserialize)]
struct Page {
    data: Vec<OrderRow>,
    has_next: bool,
    next_key: Option<String>,
}

fn path_of(interval: Interval) -> Option<&'static str> {
    Some(match interval {
        Interval::M1 => "/v1/candles/minutes/1",
        Interval::M3 => "/v1/candles/minutes/3",
        Interval::M5 => "/v1/candles/minutes/5",
        Interval::M15 => "/v1/candles/minutes/15",
        Interval::M30 => "/v1/candles/minutes/30",
        Interval::H1 => "/v1/candles/minutes/60",
        Interval::H4 => "/v1/candles/minutes/240",
        Interval::D1 => "/v1/candles/days",
        Interval::W1 => "/v1/candles/weeks",
        Interval::H2 | Interval::H6 | Interval::H12 => return None,
    })
}

/// A start whose first page of time has a candle, or `None` without any
/// candle since `since_us`.
///
/// The hourly history of Bithumb has holes of weeks in its first years, and
/// longer ones than a page. The search of [`candles_from`] takes an empty page
/// for a time before the listing and would skip what is before a hole, so the
/// question here is whether there is any candle between the start and a moment.
async fn first_since<F, R>(
    interval: Interval,
    since_us: i64,
    fetch: F,
) -> ExchangeResult<Option<i64>>
where
    F: Fn(Option<Window>, u32) -> R,
    R: std::future::Future<Output = ExchangeResult<Vec<Candle>>>,
{
    let length = Duration::from_secs(interval.to_seconds());
    let page = i64::try_from((length * CANDLES_AT_ONCE).as_micros()).unwrap_or(i64::MAX);
    let until = timestamp_us();
    let any_up_to = |start: i64| {
        let found = fetch(
            Some(Window {
                start_us: since_us,
                end_us: start.saturating_add(page - 1).min(until),
            }),
            1,
        );
        async move { Ok(!found.await?.is_empty()) }
    };
    if since_us > until || any_up_to(since_us).await? {
        return Ok(Some(since_us));
    }
    first_filled(since_us, until, length, any_up_to).await
}

impl BithumbTrader {
    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let path = path_of(interval)
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        let fetch = |window: Option<Window>, most: u32| {
            let mut params = vec![
                ("market", instrument.native.clone()),
                ("count", most.min(CANDLES_AT_ONCE).to_string()),
            ];
            // `to` is the first opening time that is not wanted, to the second.
            if let Some(window) = window {
                params.push(("to", kst_text(window.end_us.saturating_add(1_000_000))));
            }
            async move {
                let rows: Vec<CandleRow> = self.api().get(Access::Public, path, &params).await?;
                let mut candles = rows
                    .into_iter()
                    .map(CandleRow::candle)
                    .collect::<ExchangeResult<Vec<_>>>()?;
                if let Some(window) = window {
                    candles.retain(|c| (window.start_us..=window.end_us).contains(&c.open_us));
                }
                Ok(candles)
            }
        };
        let since_us = match since_us {
            Some(since) if limit > 0 => match first_since(interval, since, &fetch).await? {
                Some(start) => Some(start),
                None => return Ok(Vec::new()),
            },
            other => other,
        };
        candles_from(
            interval,
            since_us,
            limit,
            CANDLES_AT_ONCE,
            CANDLES_AT_ONCE,
            fetch,
        )
        .await
    }

    /// Read the pages of a list of orders until there is no more, or until
    /// there are `wanted` rows. The flag says whether the list was read whole.
    async fn pages(
        &self,
        path: &str,
        params: Params,
        states: &[&str],
        wanted: usize,
    ) -> ExchangeResult<(Vec<OrderRow>, bool)> {
        let mut rows = Vec::new();
        let mut next: Option<String> = None;
        loop {
            let mut asked = params.clone();
            if let Some(key) = &next {
                asked.push(("next_key", key.clone()));
            }
            asked.extend(states.iter().map(|state| ("states[]", (*state).to_owned())));
            let page: Page = self.api().get(Access::Signed, path, &asked).await?;
            rows.extend(page.data);
            if !page.has_next {
                return Ok((rows, true));
            }
            // A list that goes on without a new key would be read for ever.
            let key = page.next_key.filter(|key| next.as_ref() != Some(key));
            let Some(key) = key else {
                let message = "a list of orders goes on without a next key";
                return Err(ExchangeError::invalid_response(NAME, message));
            };
            if rows.len() >= wanted {
                return Ok((rows, false));
            }
            next = Some(key);
        }
    }

    /// All open orders, those waiting for a trigger too.
    pub(crate) async fn open_rows(&self, market: Option<&str>) -> ExchangeResult<Vec<OrderRow>> {
        let mut rows = Vec::new();
        for state in ["wait", "watch"] {
            let mut params = scope(market);
            params.push(("state", state.to_owned()));
            params.push(("limit", OPEN_AT_ONCE.to_string()));
            params.push(("order_by", "asc".to_owned()));
            let path = "/v2/orders/pending";
            rows.extend(self.pages(path, params, &[], usize::MAX).await?.0);
        }
        rows.sort_by_key(OrderRow::created_us);
        Ok(rows)
    }

    /// Closed orders of a window, or of the last week without one. The newest
    /// come first.
    async fn closed_page(
        &self,
        market: Option<&str>,
        window: Option<Window>,
        wanted: usize,
    ) -> ExchangeResult<(Vec<OrderRow>, bool)> {
        let mut params = scope(market);
        if let Some(window) = window {
            let (start, end) = window.ms();
            params.push(("start_time", start.to_string()));
            params.push(("end_time", end.to_string()));
        }
        let size = u32::try_from(wanted).unwrap_or(u32::MAX);
        params.push(("limit", size.clamp(1, CLOSED_AT_ONCE).to_string()));
        params.push(("order_by", "desc".to_owned()));
        self.pages("/v2/orders/history", params, &ENDED, wanted)
            .await
    }

    /// Finished orders, oldest first: the first `limit` since a moment, or the
    /// newest of the last week.
    pub(crate) async fn closed_rows(
        &self,
        market: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OrderRow>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(since_us) = since_us else {
            let (mut rows, _) = self.closed_page(market, None, limit as usize).await?;
            rows.truncate(limit as usize);
            rows.sort_by_key(OrderRow::created_us);
            return Ok(rows);
        };
        let until = timestamp_us();
        history_from(
            since_us,
            until,
            WEEK,
            limit,
            OrderRow::created_us,
            |window| async move {
                // One page, unless the window cannot be made shorter.
                let wanted = match window.is_shortest() {
                    true => usize::MAX,
                    false => CLOSED_AT_ONCE as usize,
                };
                let (mut entries, complete) =
                    self.closed_page(market, Some(window), wanted).await?;
                entries.sort_by_key(OrderRow::created_us);
                Ok(Part { entries, complete })
            },
        )
        .await
    }

    /// Executions, read from the orders that have them.
    pub(crate) async fn read_fills(
        &self,
        market: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let wanted = limit as usize;
        if wanted == 0 {
            return Ok(Vec::new());
        }
        let book = self.instruments().await?;
        // An order made up to a week earlier can have been filled since.
        let week = i64::try_from(WEEK.as_micros()).unwrap_or_default();
        let mut orders = self.open_rows(market).await?;
        match since_us {
            Some(since) => {
                let from = since.saturating_sub(week);
                orders.extend(self.closed_rows(market, Some(from), u32::MAX).await?);
            }
            None => orders.extend(self.closed_page(market, None, usize::MAX).await?.0),
        }
        orders.retain(|order| order.executed_volume > rust_decimal::Decimal::ZERO);
        orders.sort_by_key(OrderRow::created_us);
        // The first ones since a moment are in the oldest orders, the newest
        // ones in the newest.
        if since_us.is_none() {
            orders.reverse();
        }
        let mut fills = Vec::new();
        for order in orders {
            if fills.len() >= wanted {
                break;
            }
            let row = self
                .order_row(&OrderId::Exchange(order.order_id.clone()))
                .await?;
            let symbol = Self::symbol_of(&book, &row.market);
            let mut found = row.fills(&symbol)?;
            found.retain(|fill| since_us.is_none_or(|since| fill.ts_us >= since));
            fills.extend(found);
        }
        fills.sort_by_key(|fill| fill.ts_us);
        match since_us {
            Some(_) => fills.truncate(wanted),
            None => {
                fills.drain(..fills.len().saturating_sub(wanted));
            }
        }
        Ok(fills)
    }
}

fn scope(market: Option<&str>) -> Params {
    market
        .map(|market| ("market", market.to_owned()))
        .into_iter()
        .collect()
}
