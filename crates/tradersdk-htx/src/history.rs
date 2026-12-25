//! Lists that go back in time. HTX reads orders and fills two days at a time.

use std::collections::HashSet;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::Access;
use crate::config::NAME;
use crate::orders::Venue;
use crate::trader::HtxTrader;
use crate::wire::{
    ContractFill, ContractOrder, Data, FundingRow, KlineRow, OpenInterestHistory, SpotFill,
    SpotOrder,
};

const DAY_US: i64 = 86_400 * 1_000_000;

/// The longest stretch of time one request for orders or fills covers.
const TWO_DAYS: Duration = Duration::from_secs(2 * 86_400);

/// How long HTX keeps orders and fills, less a few minutes on the way.
const CONTRACTS_KEPT_US: i64 = 90 * DAY_US - 600_000_000;
const SPOT_ORDERS_KEPT_US: i64 = 180 * DAY_US - 600_000_000;
const SPOT_FILLS_KEPT_US: i64 = 120 * DAY_US - 600_000_000;

/// No HTX derivative is older than this, so candles are not looked for before it.
const FIRST_CONTRACTS_US: i64 = 1_546_300_800 * 1_000_000;

const CANDLES: u32 = 2_000;
const FUNDING_RATES: usize = 100;
const INVERSE_FUNDING_RATES: usize = 50;
const INTERESTS: u32 = 200;

fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

fn candle_name(interval: Interval) -> &'static str {
    match interval {
        Interval::M1 => "1min",
        Interval::M3 => "3min",
        Interval::M5 => "5min",
        Interval::M15 => "15min",
        Interval::M30 => "30min",
        Interval::H1 => "60min",
        Interval::H2 => "2hour",
        Interval::H4 => "4hour",
        Interval::H6 => "6hour",
        Interval::H12 => "12hour",
        Interval::D1 => "1day",
        Interval::W1 => "1week",
    }
}

/// Where the candles of an instrument are, and the name of its parameter.
fn candle_path(instrument: &Instrument) -> (&'static str, &'static str) {
    match Venue::of(instrument) {
        Venue::Spot => ("/market/history/kline", "symbol"),
        Venue::Linear => ("/linear-swap-ex/market/history/kline", "contract_code"),
        Venue::Inverse => ("/swap-ex/market/history/kline", "contract_code"),
    }
}

/// Start of the first candle that opens at a moment or after it, in seconds.
fn first_candle(since_us: i64, interval: Interval) -> i64 {
    let since = (since_us.max(0) + 999_999) / 1_000_000;
    let step = interval.to_seconds() as i64;
    // The days of HTX start at midnight in Hong Kong, which is 16:00 UTC, and
    // its weeks on Sunday at that hour. Six and twelve hours are counted from
    // there too.
    let offset = match interval {
        Interval::H6 | Interval::H12 | Interval::D1 => 16 * 3_600,
        Interval::W1 => 3 * 86_400 + 16 * 3_600,
        _ => 0,
    };
    since + (offset - since).rem_euclid(step)
}

/// How a list is turned page by page.
pub(crate) struct List {
    pub(crate) path: &'static str,
    /// The parameters of a `GET`, or nothing when the list is read by `POST`.
    pub(crate) params: Vec<(&'static str, String)>,
    pub(crate) body: Option<Value>,
    /// Where a row has the number the next page starts from.
    pub(crate) cursor: &'static str,
    /// The name of that number in a request.
    pub(crate) from: &'static str,
}

#[derive(Deserialize)]
struct Paged {
    total_page: u32,
    data: Vec<FundingRow>,
}

impl HtxTrader {
    /// All rows of a list. The pages overlap at most by the row they start from.
    pub(crate) async fn rows(&self, list: List) -> ExchangeResult<Vec<Value>> {
        let mut found: Vec<Value> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut from: Option<i64> = None;
        loop {
            let answer: Data<Option<Vec<Value>>> = match &list.body {
                Some(body) => {
                    let mut body = body.clone();
                    if let Some(from) = from {
                        body[list.from] = json!(from);
                    }
                    self.api().post_read(list.path, &body).await?
                }
                None => {
                    let mut params = list.params.clone();
                    if let Some(from) = from {
                        params.push((list.from, from.to_string()));
                    }
                    self.api().get(Access::Signed, list.path, &params).await?
                }
            };
            let mut lowest = None;
            let mut new = false;
            for row in answer.data.unwrap_or_default() {
                let cursor = match &row[list.cursor] {
                    Value::Number(number) => number.as_i64(),
                    Value::String(text) => text.parse().ok(),
                    _ => None,
                };
                if let Some(cursor) = cursor {
                    lowest = Some(lowest.map_or(cursor, |lowest: i64| lowest.min(cursor)));
                }
                if seen.insert(row.to_string()) {
                    found.push(row);
                    new = true;
                }
            }
            match lowest {
                Some(lowest) if new && from != Some(lowest) => from = Some(lowest),
                _ => return Ok(found),
            }
        }
    }

    /// The last 24 hours as one candle, exact to five minutes. HTX has a candle
    /// for every five minutes, with trades or without.
    pub(crate) async fn last_day(&self, instrument: &Instrument) -> ExchangeResult<Option<Candle>> {
        let (path, key) = candle_path(instrument);
        let params = [
            (key, instrument.native.clone()),
            ("period", candle_name(Interval::M5).to_owned()),
            // A day, and the five minutes that are still running.
            ("size", "289".to_owned()),
        ];
        let answer: Data<Vec<KlineRow>> = self.api().get(Access::Public, path, &params).await?;
        let mut candles: Vec<Candle> = answer
            .data
            .iter()
            .map(|row| row.candle(instrument))
            .collect();
        candles.sort_by_key(|candle| candle.open_us);
        Ok(Candle::join(&candles))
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
        let (path, key) = candle_path(instrument);
        let scope = vec![
            (key, instrument.native.clone()),
            ("period", candle_name(interval).to_string()),
        ];
        let read = |more: Vec<(&'static str, String)>| {
            let mut params = scope.clone();
            params.extend(more);
            async move {
                let answer: Data<Vec<KlineRow>> =
                    self.api().get(Access::Public, path, &params).await?;
                let mut candles: Vec<Candle> = answer
                    .data
                    .iter()
                    .map(|row| row.candle(instrument))
                    .collect();
                candles.sort_by_key(|candle| candle.open_us);
                ExchangeResult::Ok(candles)
            }
        };
        let limit = limit as usize;

        // Spot has no way to ask for a time, only for the newest candles.
        if Venue::of(instrument) == Venue::Spot {
            let size = match since_us {
                Some(_) => CANDLES as usize,
                None => limit.min(CANDLES as usize),
            };
            let mut found = read(vec![("size", size.to_string())]).await?;
            match since_us {
                Some(since) => {
                    let first = first_candle(since, interval) * 1_000_000;
                    found.retain(|candle| candle.open_us >= first);
                    found.truncate(limit);
                }
                None => found
                    .drain(..found.len().saturating_sub(limit))
                    .for_each(drop),
            }
            return Ok(found);
        }

        let step = interval.to_seconds() as i64;
        let now = now_us() / 1_000_000;
        let span = |wanted: usize| step * (wanted.min(CANDLES as usize) as i64 - 1);
        let mut found: Vec<Candle> = Vec::new();
        let Some(since) = since_us else {
            let mut to = now;
            while found.len() < limit {
                let from = to - span(limit - found.len()).max(step - 1);
                let mut page =
                    read(vec![("from", from.to_string()), ("to", to.to_string())]).await?;
                page.retain(|candle| (from..=to).contains(&(candle.open_us / 1_000_000)));
                // Nothing left in this period: there is nothing older.
                if page.is_empty() {
                    break;
                }
                page.append(&mut found);
                found = page;
                to = from - 1;
            }
            found.drain(..found.len().saturating_sub(limit));
            return Ok(found);
        };
        let mut from = first_candle(since.max(FIRST_CONTRACTS_US), interval);
        while found.len() < limit && from <= now {
            let to = from + span(limit - found.len());
            let mut page = read(vec![("from", from.to_string()), ("to", to.to_string())]).await?;
            page.retain(|candle| (from..=to).contains(&(candle.open_us / 1_000_000)));
            found.append(&mut page);
            from = to + step;
        }
        found.truncate(limit);
        Ok(found)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let rate = |row: FundingRow| {
            Some(FundingRate {
                symbol: instrument.symbol.clone(),
                rate: row.funding_rate?,
                funding_us: row.funding_time,
                interval_us: None,
            })
        };
        let limit_rows = limit as usize;
        if Venue::of(instrument) == Venue::Inverse {
            // Numbered pages, the newest first.
            let mut found: Vec<FundingRate> = Vec::new();
            let mut index = 1;
            loop {
                let params = [
                    ("contract_code", instrument.native.clone()),
                    ("page_size", INVERSE_FUNDING_RATES.to_string()),
                    ("page_index", index.to_string()),
                ];
                let path = "/swap-api/v1/swap_historical_funding_rate";
                let page: Data<Paged> = self.api().get(Access::Public, path, &params).await?;
                let rates: Vec<FundingRate> = page.data.data.into_iter().filter_map(rate).collect();
                let done = match since_us {
                    Some(since) => rates.iter().any(|rate| rate.funding_us < since),
                    None => found.len() + rates.len() >= limit_rows,
                };
                found.extend(rates);
                if done || index >= page.data.total_page {
                    break;
                }
                index += 1;
            }
            found.sort_by_key(|rate| rate.funding_us);
            match since_us {
                Some(since) => {
                    found.retain(|rate| rate.funding_us >= since);
                    found.truncate(limit_rows);
                }
                None => found
                    .drain(..found.len().saturating_sub(limit_rows))
                    .for_each(drop),
            }
            return Ok(found);
        }
        let page = |times: Vec<(&'static str, String)>| {
            let mut params = vec![
                ("contract_code", instrument.native.clone()),
                ("limit", FUNDING_RATES.to_string()),
            ];
            params.extend(times);
            async move {
                let path = "/v5/market/funding_rate_history";
                let answer: Data<Option<Vec<FundingRow>>> =
                    self.api().get(Access::Public, path, &params).await?;
                let rows = answer.data.unwrap_or_default();
                let full = rows.len() >= FUNDING_RATES;
                let mut rates: Vec<FundingRate> = rows.into_iter().filter_map(rate).collect();
                rates.sort_by_key(|rate| rate.funding_us);
                ExchangeResult::Ok(Part {
                    entries: rates,
                    complete: !full,
                })
            }
        };
        if let Some(since) = since_us {
            let read = |window: Window| {
                let (start, end) = window.ms();
                page(vec![
                    ("start_time", start.to_string()),
                    ("end_time", end.to_string()),
                ])
            };
            let time = |rate: &FundingRate| rate.funding_us;
            return history_from(since, now_us(), Duration::MAX, limit, time, read).await;
        }
        let mut found: Vec<FundingRate> = Vec::new();
        while found.len() < limit_rows {
            let before = found
                .first()
                .map(|oldest| ("end_time", (oldest.funding_us / 1_000 - 1).to_string()));
            let mut part = page(before.into_iter().collect()).await?;
            let last = part.complete || part.entries.is_empty();
            part.entries.append(&mut found);
            found = part.entries;
            if last {
                break;
            }
        }
        found.drain(..found.len().saturating_sub(limit_rows));
        Ok(found)
    }

    pub(crate) async fn read_open_interest(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        let inverse = Venue::of(instrument) == Venue::Inverse;
        let period = match interval {
            Interval::H1 => "60min",
            Interval::H2 if !inverse => "2hour",
            Interval::H4 => "4hour",
            Interval::H12 => "12hour",
            Interval::D1 => "1day",
            _ => return Err(self.unsupported(&format!("open interest every {interval:?}"))),
        };
        // 1 counts contracts, 2 counts coins.
        let (path, amount_type) = match inverse {
            true => ("/swap-api/v1/swap_his_open_interest", "1"),
            false => ("/linear-swap-api/v1/swap_his_open_interest", "2"),
        };
        let size = match since_us {
            Some(_) => INTERESTS,
            None => limit.min(INTERESTS),
        };
        if size == 0 {
            return Ok(Vec::new());
        }
        let params = [
            ("contract_code", instrument.native.clone()),
            ("period", period.to_string()),
            ("amount_type", amount_type.to_string()),
            ("size", size.to_string()),
        ];
        let answer: Data<OpenInterestHistory> =
            self.api().get(Access::Public, path, &params).await?;
        let mut found: Vec<OpenInterest> = answer
            .data
            .tick
            .into_iter()
            .map(|point| OpenInterest {
                symbol: instrument.symbol.clone(),
                quantity: match inverse {
                    true => crate::wire::size(instrument, point.volume),
                    false => point.volume,
                },
                value: point.value,
                ts_us: Some(point.ts),
            })
            .collect();
        found.sort_by_key(|interest| interest.ts_us);
        match since_us {
            Some(since) => {
                found.retain(|interest| interest.ts_us >= Some(since));
                found.truncate(limit as usize);
            }
            None => found
                .drain(..found.len().saturating_sub(limit as usize))
                .for_each(drop),
        }
        Ok(found)
    }

    /// Read a history two days at a time, forward from a moment or back from now.
    async fn history<T, F, R>(
        &self,
        since_us: Option<i64>,
        limit: u32,
        kept_us: i64,
        time_us: impl Fn(&T) -> i64,
        mut read: F,
    ) -> ExchangeResult<Vec<T>>
    where
        F: FnMut(Window) -> R,
        R: std::future::Future<Output = ExchangeResult<Vec<T>>>,
    {
        let now = now_us();
        let oldest = now - kept_us;
        if let Some(since) = since_us {
            let window = |window: Window| {
                let rows = read(window);
                async move {
                    Ok(Part {
                        entries: rows.await?,
                        complete: true,
                    })
                }
            };
            return history_from(since.max(oldest), now, TWO_DAYS, limit, time_us, window).await;
        }
        let limit = limit as usize;
        let mut found: Vec<T> = Vec::new();
        let mut end_us = now;
        while found.len() < limit && end_us >= oldest {
            let start_us = (end_us - TWO_DAYS.as_micros() as i64 + 1).max(oldest);
            let mut rows = read(Window { start_us, end_us }).await?;
            rows.sort_by_key(&time_us);
            rows.append(&mut found);
            found = rows;
            end_us = start_us - 1;
        }
        found.drain(..found.len().saturating_sub(limit));
        Ok(found)
    }

    /// The instrument of a history that is kept by symbol only.
    async fn of_history(
        &self,
        call: &str,
        symbol: Option<&str>,
    ) -> ExchangeResult<std::sync::Arc<Instrument>> {
        let Some(symbol) = symbol else {
            let message = format!("{call} without a symbol: HTX lists one symbol at a time");
            return Err(ExchangeError::unsupported(NAME, message));
        };
        self.instrument(symbol).await
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let instrument = self.of_history("order_history", symbol).await?;
        let venue = Venue::of(&instrument);
        let book = self.instruments().await?;
        let kept = match venue {
            Venue::Spot => SPOT_ORDERS_KEPT_US,
            _ => CONTRACTS_KEPT_US,
        };
        let read = |window: Window| {
            let (start, end) = window.ms();
            let native = instrument.native.clone();
            let book = book.clone();
            async move {
                let names = self.names(&book);
                let mut orders = Vec::new();
                // A window may hold no whole millisecond.
                if start > end {
                    return Ok(orders);
                }
                match venue {
                    Venue::Spot => {
                        let list = List {
                            path: "/v1/order/orders",
                            params: vec![
                                ("symbol", native),
                                ("states", "filled,partial-canceled,canceled".into()),
                                ("start-time", start.to_string()),
                                ("end-time", end.to_string()),
                                ("direct", "next".into()),
                                ("size", "100".into()),
                            ],
                            body: None,
                            cursor: "id",
                            from: "from",
                        };
                        for row in self.rows(list).await? {
                            orders.push(row_of::<SpotOrder>(row)?.order(names)?);
                        }
                    }
                    Venue::Linear => {
                        for margin_mode in ["cross", "isolated"] {
                            let list = List {
                                path: "/v5/trade/order/history",
                                params: vec![
                                    ("contract_code", native.clone()),
                                    ("margin_mode", margin_mode.into()),
                                    ("states", "filled,partially_canceled,canceled".into()),
                                    ("start_time", start.to_string()),
                                    ("end_time", end.to_string()),
                                    ("direct", "prev".into()),
                                    ("limit", "100".into()),
                                ],
                                body: None,
                                cursor: "id",
                                from: "from",
                            };
                            for row in self.rows(list).await? {
                                orders.push(row_of::<ContractOrder>(row)?.order(names)?);
                            }
                        }
                    }
                    Venue::Inverse => {
                        let list = List {
                            path: "/swap-api/v3/swap_hisorders",
                            params: Vec::new(),
                            body: Some(json!({
                                "contract": native,
                                "trade_type": 0,
                                "type": 1,
                                "status": "0",
                                "start_time": start,
                                "end_time": end,
                                "direct": "prev",
                            })),
                            cursor: "query_id",
                            from: "from_id",
                        };
                        for row in self.rows(list).await? {
                            orders.push(row_of::<ContractOrder>(row)?.order(names)?);
                        }
                    }
                }
                orders.retain(|order| !order.status.is_active());
                for order in &mut orders {
                    let at = order.created_us.unwrap_or(window.end_us);
                    order.created_us = Some(at);
                }
                Ok(orders)
            }
        };
        let time = |order: &Order| order.created_us.unwrap_or_default();
        self.history(since_us, limit, kept, time, read).await
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let instrument = self.of_history("fills", symbol).await?;
        let venue = Venue::of(&instrument);
        let book = self.instruments().await?;
        let kept = match venue {
            Venue::Spot => SPOT_FILLS_KEPT_US,
            _ => CONTRACTS_KEPT_US,
        };
        let read = |window: Window| {
            let (start, end) = window.ms();
            let native = instrument.native.clone();
            let book = book.clone();
            async move {
                let names = self.names(&book);
                let mut fills = Vec::new();
                if start > end {
                    return Ok(fills);
                }
                let list = match venue {
                    Venue::Spot => List {
                        path: "/v1/order/matchresults",
                        params: vec![
                            ("symbol", native),
                            ("start-time", start.to_string()),
                            ("end-time", end.to_string()),
                            ("direct", "next".into()),
                            ("size", "500".into()),
                        ],
                        body: None,
                        cursor: "id",
                        from: "from",
                    },
                    Venue::Linear => List {
                        path: "/v5/trade/order/details",
                        params: vec![
                            ("contract_code", native),
                            ("start_time", start.to_string()),
                            ("end_time", end.to_string()),
                            ("direct", "prev".into()),
                            ("limit", "100".into()),
                        ],
                        body: None,
                        cursor: "id",
                        from: "from",
                    },
                    Venue::Inverse => List {
                        path: "/swap-api/v3/swap_matchresults",
                        params: Vec::new(),
                        body: Some(json!({
                            "contract": native,
                            "trade_type": 0,
                            "start_time": start,
                            "end_time": end,
                            "direct": "prev",
                        })),
                        cursor: "query_id",
                        from: "from_id",
                    },
                };
                for row in self.rows(list).await? {
                    fills.push(match venue {
                        Venue::Spot => row_of::<SpotFill>(row)?.fill(names)?,
                        _ => row_of::<ContractFill>(row)?.fill(names)?,
                    });
                }
                Ok(fills)
            }
        };
        let time = |fill: &Fill| fill.ts_us;
        self.history(since_us, limit, kept, time, read).await
    }
}

fn row_of<T: DeserializeOwned>(row: Value) -> ExchangeResult<T> {
    serde_json::from_value(row)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("unreadable row: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_candles_open_at_midnight_in_hong_kong() {
        // 2023-11-14 22:13:20 UTC, a Tuesday.
        let first = |interval| first_candle(1_700_000_000_000_000, interval);
        // 04:00, 04:00 and 16:00 UTC of the next day.
        assert_eq!(first(Interval::H6), 1_700_020_800);
        assert_eq!(first(Interval::H12), 1_700_020_800);
        assert_eq!(first(Interval::D1), 1_700_064_000);
        // 00:00 UTC.
        assert_eq!(first(Interval::H4), 1_700_006_400);
        // A Sunday, 16:00 UTC.
        assert_eq!(first(Interval::W1), 1_700_409_600);
    }
}
