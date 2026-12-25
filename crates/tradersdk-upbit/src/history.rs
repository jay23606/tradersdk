//! Lists that reach back in time: candles, public trades and closed orders.

use std::time::Duration;

use tradersdk_core::exchange::*;
use tradersdk_core::http::Method;
use tradersdk_core::utils::timestamp_us;

use crate::api::{Params, READ_WEIGHT};
use crate::config::NAME;
use crate::trader::UpbitTrader;
use crate::wire::*;

const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;

/// Candles of one request. A larger count is cut to this without an error.
const CANDLES: u32 = 200;
/// Trades of one request.
const TRADES: u32 = 500;
/// How many days before today the trade list reaches.
const TRADE_DAYS: u32 = 7;
/// Closed orders are asked for at most seven days at a time.
const ORDER_WINDOW: Duration = Duration::from_secs(7 * 86_400 - 1);
const ORDER_PAGE: usize = 1_000;
/// Upbit opened in October 2017: no account has an older order.
const FIRST_ORDER_US: i64 = 1_504_224_000 * SECOND;

/// Keep the last `limit` entries of a list that is oldest first.
fn newest<T>(list: &mut Vec<T>, limit: u32) {
    let extra = list.len().saturating_sub(limit as usize);
    list.drain(..extra);
}

fn candle_path(interval: Interval) -> Option<&'static str> {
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

impl UpbitTrader {
    /// Candles of a period without trades are not in the list: Upbit makes
    /// none for them.
    pub(crate) async fn read_candles(
        &self,
        market: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let path = candle_path(interval)
            .ok_or_else(|| self.unsupported(&format!("candles of {interval:?}")))?;
        candles_from(
            interval,
            since_us,
            limit,
            CANDLES,
            CANDLES,
            |window, count| async move {
                let mut params: Params = vec![
                    ("market", market.to_owned()),
                    ("count", count.min(CANDLES).to_string()),
                ];
                // `to` is exclusive and in whole seconds.
                if let Some(window) = window {
                    params.push(("to", iso(window.end_us.saturating_add(SECOND))));
                }
                let rows: Vec<CandleRow> = self.api().public(path, &params).await?;
                let mut candles = rows
                    .into_iter()
                    .map(CandleRow::candle)
                    .collect::<ExchangeResult<Vec<_>>>()?;
                if let Some(window) = window {
                    candles.retain(|candle| {
                        (window.start_us..=window.end_us).contains(&candle.open_us)
                    });
                }
                Ok(candles)
            },
        )
        .await
    }

    /// The newest trades, oldest first. A request reads one UTC day, so the
    /// days before are asked for one by one.
    pub(crate) async fn read_trades(
        &self,
        instrument: &Instrument,
        limit: u32,
    ) -> ExchangeResult<Vec<PublicTrade>> {
        let mut newest_first = Vec::new();
        for day in 0..=TRADE_DAYS {
            let mut cursor: Option<String> = None;
            while newest_first.len() < limit as usize {
                let left = limit - u32::try_from(newest_first.len()).unwrap_or(limit);
                let count = left.min(TRADES);
                let mut params: Params = vec![
                    ("market", instrument.native.clone()),
                    ("count", count.to_string()),
                ];
                if day > 0 {
                    params.push(("days_ago", day.to_string()));
                }
                if let Some(cursor) = &cursor {
                    params.push(("cursor", cursor.clone()));
                }
                let rows: Vec<TradeRow> = self.api().public("/v1/trades/ticks", &params).await?;
                let full = rows.len() >= count as usize;
                let last = rows.last().map(|row| row.sequential_id.get().to_owned());
                for row in rows {
                    newest_first.push(row.trade(&instrument.symbol)?);
                }
                if !full || last == cursor {
                    break;
                }
                cursor = last;
            }
            if newest_first.len() >= limit as usize {
                break;
            }
        }
        newest_first.reverse();
        Ok(newest_first)
    }

    async fn closed_rows(
        &self,
        market: Option<&str>,
        window: Window,
    ) -> ExchangeResult<Part<Order>> {
        let (start, end) = window.ms();
        let mut params: Params = Vec::new();
        if let Some(market) = market {
            params.push(("market", market.to_owned()));
        }
        params.push(("states[]", "done".to_owned()));
        params.push(("states[]", "cancel".to_owned()));
        params.push(("start_time", start.to_string()));
        // One more, in case the end is not part of the window.
        params.push(("end_time", (end + 1).to_string()));
        params.push(("limit", ORDER_PAGE.to_string()));
        let rows: Vec<OrderRow> = self
            .api()
            .private(Method::Get, READ_WEIGHT, "/v1/orders/closed", &params)
            .await?;
        let complete = rows.len() < ORDER_PAGE;
        if !complete && window.is_shortest() {
            return Err(ExchangeError::new(
                ErrorKind::Exchange,
                NAME,
                "more orders closed in one second than a request returns",
            ));
        }
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let order = row.order()?;
            // Without a time it cannot be placed in the history.
            if order.created_us.is_none() {
                return Err(ExchangeError::invalid_response(
                    NAME,
                    "a closed order without a readable time",
                ));
            }
            entries.push(order);
        }
        entries.sort_by_key(|order| order.created_us);
        Ok(Part { entries, complete })
    }

    /// Filled and cancelled orders by the time they were created. Without a
    /// start, those of the last seven days.
    pub(crate) async fn closed_orders(
        &self,
        market: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let until = timestamp_us();
        let (since, wanted) = match since_us {
            Some(since) => (since.max(FIRST_ORDER_US), limit),
            // One window of `ORDER_WINDOW`: both of its ends count.
            None => (until - 7 * DAY + SECOND + 1, u32::MAX),
        };
        let mut orders = history_from(
            since,
            until,
            ORDER_WINDOW,
            wanted,
            |order: &Order| order.created_us.unwrap_or_default(),
            |window| self.closed_rows(market, window),
        )
        .await?;
        if since_us.is_none() {
            newest(&mut orders, limit);
        }
        Ok(orders)
    }
}
