//! Reads that may take more than one page: candles, funding, orders and fills.

use std::time::Duration;

use serde_json::Value;
use tradersdk_core::exchange::{
    first_filled, history_from, Candle, ExchangeError, ExchangeResult, Fill, FundingRate,
    Instrument, InstrumentKind, Interval, MarketType, Order, Part, Window,
};
use tradersdk_core::utils::timestamp_us;

use crate::api::Params;
use crate::config::NAME;
use crate::trader::{rows, BingxTrader};
use crate::wire::{unreadable, CandleRow, FillRow, FundingRow, Names, OrderRow};

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
/// The most entries one page of orders or fills holds.
const PAGE: usize = 1_000;
const SPOT_PAGE: usize = 100;
/// The spot order history refuses pages past this many entries.
const SPOT_HISTORY_MOST: usize = 10_000;
/// The most candles one answer holds, whatever limit is asked for.
const CANDLES: usize = 1_000;
/// Spot candles shorter than a day from before the days `SPOT_CANDLES` keeps.
const SPOT_ARCHIVE: &str = "/openApi/market/his/v1/kline";
const SPOT_CANDLES: &str = "/openApi/spot/v2/market/kline";
/// The answer for a time BingX has no candles of.
const NO_CANDLES: &str = "100204";

pub(crate) fn interval_name(interval: Interval) -> (&'static str, i64) {
    match interval {
        Interval::M1 => ("1m", HOUR / 60),
        Interval::M5 => ("5m", HOUR / 12),
        Interval::M15 => ("15m", HOUR / 4),
        Interval::M30 => ("30m", HOUR / 2),
        Interval::H1 => ("1h", HOUR),
        Interval::H4 => ("4h", 4 * HOUR),
        Interval::D1 => ("1d", DAY),
        Interval::W1 => ("1w", 7 * DAY),
    }
}

fn times(window: Window, params: &mut Params, start: &'static str, end: &'static str) {
    let (from, to) = window.ms();
    params.push((start, from.to_string()));
    params.push((end, to.to_string()));
}

fn newest<T>(mut entries: Vec<T>, limit: u32) -> Vec<T> {
    let extra = entries.len().saturating_sub(limit as usize);
    entries.drain(..extra);
    entries
}

fn duration_us(us: i64) -> Duration {
    Duration::from_micros(us.unsigned_abs())
}

impl BingxTrader {
    async fn candles_at(
        &self,
        path: &str,
        instrument: &Instrument,
        interval: Interval,
        window: Option<Window>,
        limit: usize,
    ) -> ExchangeResult<Vec<Candle>> {
        let mut params = vec![
            ("symbol", instrument.native.clone()),
            ("interval", interval_name(interval).0.to_owned()),
            ("limit", limit.to_string()),
        ];
        if path == SPOT_CANDLES {
            // Without it a spot day opens at 16:00 UTC.
            params.push(("timeZone", "0".to_owned()));
        }
        if let Some(window) = window {
            times(window, &mut params, "startTime", "endTime");
            // The coin margined call leaves the end moment out.
            if instrument.kind == InstrumentKind::Inverse {
                if let Some((_, end)) = params.last_mut() {
                    *end = (window.ms().1 + 1).to_string();
                }
            }
        }
        let found: Vec<CandleRow> = match self.api.public(path, params).await {
            Ok(answer) => answer.data,
            Err(error) if error.code() == Some(NO_CANDLES) => Vec::new(),
            Err(error) => return Err(error),
        };
        let mut candles: Vec<Candle> = found.into_iter().map(|c| c.candle(instrument)).collect();
        candles.sort_by_key(|candle| candle.open_us);
        Ok(candles)
    }

    /// The candles of a window that holds no more than `limit`, or the newest.
    async fn candle_page(
        &self,
        instrument: &Instrument,
        interval: Interval,
        window: Option<Window>,
        limit: usize,
    ) -> ExchangeResult<Vec<Candle>> {
        let path = match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => SPOT_CANDLES,
            (_, InstrumentKind::Inverse) => "/openApi/cswap/v1/market/klines",
            _ => "/openApi/swap/v3/quote/klines",
        };
        let mut candles = self
            .candles_at(path, instrument, interval, window, limit)
            .await?;
        let (_, length) = interval_name(interval);
        let Some(window) = window.filter(|_| path == SPOT_CANDLES && length < DAY) else {
            return Ok(candles);
        };
        // The call leaves candles out without a word when they are too old for it.
        let first = candles
            .first()
            .map_or(window.end_us + 1, |candle| candle.open_us);
        if candles.len() < limit && first - length >= window.start_us {
            let older = Window {
                start_us: window.start_us,
                end_us: first - 1,
            };
            let mut all = self
                .candles_at(SPOT_ARCHIVE, instrument, interval, Some(older), limit)
                .await?;
            all.append(&mut candles);
            candles = all;
        }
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
        if since_us.is_none() && limit as usize <= CANDLES {
            return self
                .candle_page(instrument, interval, None, limit as usize)
                .await;
        }
        let (_, length) = interval_name(interval);
        let mut until = timestamp_us();
        let mut since = since_us.unwrap_or_else(|| until - length * i64::from(limit));
        // No window holds more candles than a page, so every page is complete.
        let longest = length * CANDLES as i64;
        let window = |start_us: i64| Window {
            start_us,
            end_us: start_us + longest - 1,
        };
        let first = Window {
            end_us: window(since).end_us.min(until),
            ..window(since)
        };
        let mut ready = Some(
            self.candle_page(instrument, interval, Some(first), CANDLES)
                .await?,
        );
        if ready.as_ref().is_some_and(Vec::is_empty) && first.end_us < until {
            // The history begins later: look for its start.
            let newest = self.candle_page(instrument, interval, None, 1).await?;
            let Some(newest) = newest.last() else {
                return Ok(Vec::new());
            };
            until = newest.open_us;
            let start = first_filled(since, until, duration_us(length), |start| async move {
                let page = Some(window(start));
                let found = self.candle_page(instrument, interval, page, 1).await?;
                Ok(!found.is_empty())
            })
            .await?;
            let Some(start) = start else {
                return Ok(Vec::new());
            };
            since = start;
            ready = None;
        }
        let found = history_from(
            since,
            until,
            duration_us(longest),
            match since_us {
                Some(_) => limit,
                None => limit.saturating_add(1),
            },
            |candle: &Candle| candle.open_us,
            |window| {
                let ready = ready.take();
                async move {
                    let entries = match ready {
                        Some(entries) => entries,
                        None => {
                            self.candle_page(instrument, interval, Some(window), CANDLES)
                                .await?
                        }
                    };
                    Ok(Part {
                        entries,
                        complete: true,
                    })
                }
            },
        )
        .await?;
        Ok(match since_us {
            Some(_) => found,
            None => newest(found, limit),
        })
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
        let page = |window: Option<Window>, size: usize| async move {
            let mut params = vec![
                ("symbol", instrument.native.clone()),
                ("limit", size.to_string()),
            ];
            if let Some(window) = window {
                times(window, &mut params, "startTime", "endTime");
            }
            let found: Vec<FundingRow> = self
                .api
                .public("/openApi/swap/v2/quote/fundingRate", params)
                .await?
                .data;
            let mut rates: Vec<FundingRate> = found
                .into_iter()
                .map(|row| FundingRate {
                    symbol: instrument.symbol.clone(),
                    rate: row.funding_rate,
                    funding_us: row.funding_time,
                    interval_us: None,
                })
                .collect();
            rates.sort_by_key(|rate| rate.funding_us);
            ExchangeResult::Ok(rates)
        };
        let Some(since) = since_us else {
            return page(None, (limit as usize).min(PAGE)).await;
        };
        history_from(
            since,
            timestamp_us(),
            duration_us(365 * DAY),
            limit,
            |rate: &FundingRate| rate.funding_us,
            |window| async move {
                let entries = page(Some(window), PAGE).await?;
                Ok(Part {
                    complete: entries.len() < PAGE,
                    entries,
                })
            },
        )
        .await
    }

    /// Every row of a window from a call that does not say which rows it drops
    /// when there are too many: the window is halved until nothing is dropped.
    async fn all_rows(
        &self,
        path: &str,
        params: &Params,
        names: (&'static str, &'static str),
        key: &str,
        window: Window,
    ) -> ExchangeResult<Vec<Value>> {
        let mut found = Vec::new();
        let mut waiting = vec![window];
        while let Some(window) = waiting.pop() {
            let mut asked = params.clone();
            times(window, &mut asked, names.0, names.1);
            // This start moment is not part of its window.
            if names.0 == "startTs" {
                if let Some((_, start)) = asked.iter_mut().find(|(name, _)| *name == names.0) {
                    *start = (window.ms().0 - 1).to_string();
                }
            }
            let data: Value = self.api.get(path, asked).await?;
            let page = rows(data, key)?;
            if page.len() >= PAGE && !window.is_shortest() {
                let middle = window.start_us + (window.end_us - window.start_us) / 2;
                waiting.push(Window {
                    start_us: middle + 1,
                    end_us: window.end_us,
                });
                waiting.push(Window {
                    start_us: window.start_us,
                    end_us: middle,
                });
                continue;
            }
            found.extend(page);
        }
        Ok(found)
    }

    async fn contract_orders(
        &self,
        names: Names<'_>,
        instrument: Option<&Instrument>,
        coin: bool,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let path = match coin {
            true => "/openApi/cswap/v1/trade/orderHistory",
            false => "/openApi/swap/v2/trade/allOrders",
        };
        let mut params = vec![("limit", PAGE.to_string())];
        if let Some(instrument) = instrument {
            params.push(("symbol", instrument.native.clone()));
        }
        let read = |values: Vec<Value>| -> ExchangeResult<Vec<Order>> {
            let mut orders = values
                .into_iter()
                .map(|value| {
                    serde_json::from_value::<OrderRow>(value)
                        .map_err(unreadable)?
                        .order(names, instrument)
                })
                .collect::<ExchangeResult<Vec<_>>>()?;
            orders.sort_by_key(created);
            Ok(orders)
        };
        let Some(since) = since_us else {
            let data: Value = self.api.get(path, params).await?;
            return Ok(newest(read(rows(data, "orders")?)?, limit));
        };
        // BingX reads at most seven days of orders at a time.
        history_from(
            since,
            timestamp_us(),
            duration_us(7 * DAY - HOUR),
            limit,
            created,
            |window| {
                let params = &params;
                async move {
                    let found = self
                        .all_rows(path, params, ("startTime", "endTime"), "orders", window)
                        .await?;
                    Ok(Part {
                        entries: read(found)?,
                        complete: true,
                    })
                }
            },
        )
        .await
    }

    /// The spot history comes newest first, in numbered pages.
    async fn spot_orders(
        &self,
        names: Names<'_>,
        instrument: Option<&Instrument>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let mut found: Vec<Order> = Vec::new();
        for index in 1..=SPOT_HISTORY_MOST / SPOT_PAGE {
            let mut params = vec![
                ("pageIndex", index.to_string()),
                ("pageSize", SPOT_PAGE.to_string()),
            ];
            if let Some(instrument) = instrument {
                params.push(("symbol", instrument.native.clone()));
            }
            if let Some(since) = since_us {
                params.push(("startTime", (since / 1_000).to_string()));
                params.push(("endTime", (timestamp_us() / 1_000).to_string()));
            }
            let data: Value = self
                .api
                .get("/openApi/spot/v1/trade/historyOrders", params)
                .await?;
            let page = rows(data, "orders")?;
            let last = page.len() < SPOT_PAGE;
            for value in page {
                let row: OrderRow = serde_json::from_value(value).map_err(unreadable)?;
                found.push(row.order(names, instrument)?);
            }
            if last || (since_us.is_none() && found.len() >= limit as usize) {
                found.sort_by_key(created);
                return Ok(match since_us {
                    Some(_) => {
                        found.truncate(limit as usize);
                        found
                    }
                    None => newest(found, limit),
                });
            }
        }
        Err(ExchangeError::invalid_response(
            NAME,
            "more spot orders than the history pages reach: ask for a later start",
        ))
    }

    pub(crate) async fn read_order_history(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let book = self.book().await?;
        let names = Names { book: &book };
        let instrument = symbol.map(|symbol| names.find(symbol)).transpose()?;
        let instrument = instrument.as_deref();
        if self.spot() {
            return self.spot_orders(names, instrument, since_us, limit).await;
        }
        let mut found = Vec::new();
        for coin in self.contract_families(instrument) {
            found.extend(
                self.contract_orders(names, instrument, coin, since_us, limit)
                    .await?,
            );
        }
        found.sort_by_key(created);
        Ok(match since_us {
            Some(_) => {
                found.truncate(limit as usize);
                found
            }
            None => newest(found, limit),
        })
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
        let book = self.book().await?;
        let names = Names { book: &book };
        let instrument = symbol.map(|symbol| names.find(symbol)).transpose()?;
        let instrument = instrument.as_deref();
        if self.spot() && instrument.is_none() {
            return Err(ExchangeError::invalid_order(
                NAME,
                "spot fills are read one symbol at a time",
            ));
        }
        let mut found = Vec::new();
        if self.spot() {
            found = self
                .ranged_fills(names, instrument, since_us, limit)
                .await?;
        } else {
            for coin in self.contract_families(instrument) {
                found.extend(match coin {
                    true => self.coin_fills(names, instrument, since_us, limit).await?,
                    false => {
                        self.ranged_fills(names, instrument, since_us, limit)
                            .await?
                    }
                });
            }
        }
        found.sort_by_key(|fill| fill.ts_us);
        Ok(match since_us {
            Some(_) => {
                found.truncate(limit as usize);
                found
            }
            None => newest(found, limit),
        })
    }

    /// Spot and linear contract fills, both read by a stretch of time.
    async fn ranged_fills(
        &self,
        names: Names<'_>,
        instrument: Option<&Instrument>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let spot = self.spot();
        let (path, key, keys) = match spot {
            true => (
                "/openApi/spot/v1/trade/myTrades",
                "fills",
                ("startTime", "endTime"),
            ),
            false => (
                "/openApi/swap/v2/trade/allFillOrders",
                "fill_orders",
                ("startTs", "endTs"),
            ),
        };
        let mut params = Vec::new();
        if let Some(instrument) = instrument {
            params.push(("symbol", instrument.native.clone()));
        }
        match spot {
            true => params.push(("limit", PAGE.to_string())),
            false => params.push(("tradingUnit", "COIN".to_owned())),
        }
        let read = |values: Vec<Value>| -> ExchangeResult<Vec<Fill>> {
            let mut fills = values
                .into_iter()
                .map(|value| {
                    serde_json::from_value::<FillRow>(value)
                        .map_err(unreadable)?
                        .fill(names, instrument)
                })
                .collect::<ExchangeResult<Vec<_>>>()?;
            fills.sort_by_key(|fill| fill.ts_us);
            Ok(fills)
        };
        let now = timestamp_us();
        let since = match since_us {
            Some(since) => since,
            None if spot => {
                let data: Value = self.api.get(path, params).await?;
                return read(rows(data, key)?);
            }
            None => now - 7 * DAY,
        };
        let wanted = match since_us {
            Some(_) => limit,
            None => u32::MAX,
        };
        history_from(
            since,
            now,
            duration_us(DAY),
            wanted,
            |fill: &Fill| fill.ts_us,
            |window| {
                let params = &params;
                async move {
                    let found = self.all_rows(path, params, keys, key, window).await?;
                    Ok(Part {
                        entries: read(found)?,
                        complete: true,
                    })
                }
            },
        )
        .await
    }

    /// Coin margined fills can only be asked for one order at a time.
    async fn coin_fills(
        &self,
        names: Names<'_>,
        instrument: Option<&Instrument>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        // An order may fill long after it was placed.
        let orders = self
            .contract_orders(names, instrument, true, None, u32::MAX)
            .await?;
        let mut found = Vec::new();
        for order in orders.iter().rev() {
            if order.filled.is_zero() {
                continue;
            }
            if since_us.is_none() && found.len() >= limit as usize {
                break;
            }
            let params = vec![("orderId", order.order_id.clone())];
            let data: Value = self
                .api
                .get("/openApi/cswap/v1/trade/allFillOrders", params)
                .await?;
            let asked = names.find(&order.symbol)?;
            for value in rows(data, "fills")? {
                let row: FillRow = serde_json::from_value(value).map_err(unreadable)?;
                let fill = row.fill(names, Some(&asked))?;
                if since_us.is_none_or(|since| fill.ts_us >= since) {
                    found.push(fill);
                }
            }
        }
        Ok(found)
    }
}

fn created(order: &Order) -> i64 {
    order.created_us.or(order.updated_us).unwrap_or(0)
}
