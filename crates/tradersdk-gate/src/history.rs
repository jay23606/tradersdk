//! Lists that go back in time.

use std::collections::HashSet;
use std::time::Duration;

use serde::de::DeserializeOwned;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::Call;
use crate::trader::{settle_of, GateTrader, Scope};
use crate::wire::{
    ContractCandle, ContractOrder, ContractStat, Executed, FundingRow, SpotCandle, SpotOrder,
};

const DAY_US: i64 = 86_400_000_000;

/// The longest stretch one request of orders or fills may cover: Gate allows 30
/// days.
const STRETCH: Duration = Duration::from_secs(29 * 86_400);

/// Gate opened in 2013, so there is nothing to read before.
const OPENED_US: i64 = 1_356_998_400_000_000;

/// Funding rates and contract statistics start at most 180 days ago.
const STATS_KEPT_US: i64 = 179 * DAY_US;

/// Gate keeps the last 10000 candles of each interval.
const CANDLES_KEPT: i64 = 9_998;

const CANDLES: u32 = 1_000;
const FUNDING_RATES: usize = 1_000;
const STATS: usize = 500;
const ROWS: usize = 100;

pub(crate) fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

/// The seconds that cover a window. Gate takes no fractions.
fn seconds(window: Window) -> (i64, i64) {
    (
        window.start_us.div_euclid(1_000_000),
        window.end_us.div_euclid(1_000_000) + i64::from(window.end_us % 1_000_000 != 0),
    )
}

/// How many entries to read of a window: a page, or all of the shortest one.
fn wanted(window: Window) -> usize {
    match window.is_shortest() {
        true => usize::MAX,
        false => ROWS,
    }
}

/// How a list is turned from page to page.
#[derive(Clone, Copy)]
pub(crate) enum Turn {
    /// `page`, starting at 1.
    Page,
    /// `offset`, counted in rows.
    Offset,
}

/// Start of the first candle that opens at a moment or after it, in seconds.
fn first_candle(since_us: i64, interval: Interval) -> i64 {
    // Seconds, rounded up.
    let since = (since_us.max(0) + 999_999) / 1_000_000;
    let step = interval.to_seconds() as i64;
    // Weeks start on Monday, and the epoch was a Thursday.
    let offset = match interval {
        Interval::W1 => 4 * 86_400,
        _ => 0,
    };
    since + (offset - since).rem_euclid(step)
}

fn interval_name(interval: Interval, market: MarketType) -> &'static str {
    match interval {
        Interval::M1 => "1m",
        Interval::M3 => "3m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H2 => "2h",
        Interval::H4 => "4h",
        Interval::H6 => "6h",
        Interval::H12 => "12h",
        Interval::D1 => "1d",
        // Both start on Monday. The other market's name means other days or
        // is not taken.
        Interval::W1 => match market {
            MarketType::Spot => "7d",
            MarketType::Swap => "1w",
        },
    }
}

impl GateTrader {
    /// Rows of a list, page by page, and whether these were all.
    pub(crate) async fn pages<T: DeserializeOwned>(
        &self,
        call: impl Fn() -> Call,
        turn: Turn,
        page: usize,
        wanted: usize,
    ) -> ExchangeResult<(Vec<T>, bool)> {
        let mut found: Vec<T> = Vec::new();
        let mut number = 0_usize;
        loop {
            let request = call().query("limit", page);
            let request = match turn {
                Turn::Page => request.query("page", number + 1),
                Turn::Offset => request.query("offset", number * page),
            };
            let rows: Vec<T> = self.api().send(&request).await?;
            let last = rows.len() < page;
            found.extend(rows);
            if last {
                return Ok((found, true));
            }
            if found.len() >= wanted {
                return Ok((found, false));
            }
            number += 1;
        }
    }

    pub(crate) async fn read_candles(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let market = instrument.market_type;
        let step = interval.to_seconds() as i64;
        let now = now_us() / 1_000_000;
        // The newest candles, when no moment is given.
        let since = since_us.unwrap_or_else(|| (now - i64::from(limit) * step) * 1_000_000);
        let floor = (now - CANDLES_KEPT * step) * 1_000_000;
        let mut start = first_candle(since.max(floor), interval);
        let name = interval_name(interval, market);
        let mut found: Vec<Candle> = Vec::new();
        while found.len() < limit as usize && start <= now {
            let size = i64::from((limit - found.len() as u32).min(CANDLES));
            // Past the opening of the last candle: a contract's candle that opens
            // at `to` comes without its trades.
            let end = (start + size * step - 1).min(now);
            let page: Vec<Candle> = match market {
                MarketType::Spot => {
                    let call = Call::public("/spot/candlesticks")
                        .query("currency_pair", &instrument.native)
                        .query("interval", name)
                        .query("from", start)
                        .query("to", end);
                    let rows: Vec<SpotCandle> = self.api().send(&call).await?;
                    rows.into_iter()
                        .map(SpotCandle::candle)
                        .collect::<ExchangeResult<_>>()?
                }
                MarketType::Swap => {
                    let path = format!("/futures/{}/candlesticks", settle_of(instrument));
                    let call = Call::public(path)
                        .query("contract", &instrument.native)
                        .query("interval", name)
                        .query("from", start)
                        .query("to", end);
                    let rows: Vec<ContractCandle> = self.api().send(&call).await?;
                    rows.into_iter()
                        .map(|row| row.candle(instrument))
                        .collect::<ExchangeResult<_>>()?
                }
            };
            let span = start * 1_000_000..=end * 1_000_000;
            found.extend(page.into_iter().filter(|c| span.contains(&c.open_us)));
            // An empty page is a time without trades, not the end.
            start += size * step;
        }
        found.sort_by_key(|candle| candle.open_us);
        found.dedup_by_key(|candle| candle.open_us);
        found.truncate(limit as usize);
        Ok(found)
    }

    pub(crate) async fn read_funding(
        &self,
        instrument: &Instrument,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let path = format!("/futures/{}/funding_rate", settle_of(instrument));
        let call = |size: usize| {
            Call::public(path.clone())
                .query("contract", &instrument.native)
                .query("limit", size)
        };
        // Newest first from Gate, oldest first from here.
        let read = |call: Call| async move {
            let rows: Vec<FundingRow> = self.api().send(&call).await?;
            let mut rates: Vec<FundingRate> = rows
                .into_iter()
                .filter_map(|row| row.rate(&instrument.symbol))
                .collect();
            rates.sort_by_key(|rate| rate.funding_us);
            ExchangeResult::Ok(rates)
        };
        if let Some(since) = since_us {
            let window = |window: Window| {
                let (from, to) = seconds(window);
                let page = read(call(FUNDING_RATES).query("from", from).query("to", to));
                async move {
                    let entries = page.await?;
                    Ok(Part {
                        complete: entries.len() < FUNDING_RATES,
                        entries,
                    })
                }
            };
            let now = now_us();
            let since = since.max(now - STATS_KEPT_US);
            let time = |rate: &FundingRate| rate.funding_us;
            return history_from(since, now, Duration::MAX, limit, time, window).await;
        }
        let mut found: Vec<FundingRate> = Vec::new();
        while found.len() < limit as usize {
            let size = (limit as usize - found.len()).min(FUNDING_RATES);
            let mut request = call(size);
            if let Some(oldest) = found.first() {
                request = request.query("to", oldest.funding_us / 1_000_000 - 1);
            }
            let mut rates = read(request).await?;
            let more = rates.len() == size;
            rates.append(&mut found);
            found = rates;
            if !more {
                break;
            }
        }
        Ok(found)
    }

    pub(crate) async fn read_open_interest(
        &self,
        instrument: &Instrument,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        if interval == Interval::W1 {
            return Err(self.unsupported("open interest every week"));
        }
        let name = interval_name(interval, MarketType::Swap);
        let step = interval.to_seconds() as i64;
        let now = now_us();
        // Without a moment the newest values: a little earlier than needed.
        let since = since_us.unwrap_or_else(|| now - (i64::from(limit) + 1) * step * 1_000_000);
        let since = since.max(now - STATS_KEPT_US);
        let path = format!("/futures/{}/contract_stats", settle_of(instrument));
        let mut from = (since + 999_999) / 1_000_000;
        let mut found: Vec<OpenInterest> = Vec::new();
        // Gate reads forward from `from`.
        while limit > 0 && from <= now / 1_000_000 {
            let call = Call::public(path.clone())
                .query("contract", &instrument.native)
                .query("from", from)
                .query("interval", name)
                .query("limit", STATS);
            let rows: Vec<ContractStat> = self.api().send(&call).await?;
            let count = rows.len();
            let newest = found.last().and_then(|interest| interest.ts_us);
            found.extend(
                rows.into_iter()
                    .filter_map(|row| row.interest(instrument))
                    .filter(|interest| interest.ts_us >= Some(since) && interest.ts_us > newest),
            );
            let next = found.last().and_then(|interest| interest.ts_us);
            if count < STATS || next == newest {
                break;
            }
            from = next.unwrap_or_default() / 1_000_000 + 1;
            if since_us.is_some() && found.len() >= limit as usize {
                break;
            }
        }
        match since_us {
            Some(_) => found.truncate(limit as usize),
            None => {
                found.drain(..found.len().saturating_sub(limit as usize));
            }
        }
        Ok(found)
    }

    pub(crate) async fn read_orders(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let scopes = self.scopes(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        // Orders that ended inside a window, or the latest ones, oldest first.
        let scopes = &scopes;
        let ended = |window: Option<Window>, wanted: usize| async move {
            let mut orders: Vec<Order> = Vec::new();
            let mut complete = true;
            for scope in scopes {
                let found = match self.ended(scope, window, wanted, names).await {
                    Err(error) if scope.may_skip(&error) => continue,
                    found => found?,
                };
                orders.extend(found.0);
                complete &= found.1;
            }
            orders.sort_by_key(|order| order.updated_us.or(order.created_us));
            ExchangeResult::Ok((orders, complete))
        };
        let Some(since) = since_us else {
            let mut orders = ended(None, limit as usize).await?.0;
            orders.drain(..orders.len().saturating_sub(limit as usize));
            return Ok(orders);
        };
        let window = |window: Window| async move {
            let (orders, complete) = ended(Some(window), wanted(window)).await?;
            // Gate takes whole seconds and filters by the end of an order.
            let entries = orders.into_iter().map(|order| {
                let at = order.updated_us.or(order.created_us);
                let at = at.unwrap_or(window.end_us);
                (at.clamp(window.start_us, window.end_us), order)
            });
            Ok(Part {
                entries: entries.collect(),
                complete,
            })
        };
        let time = |(at, _): &(i64, Order)| *at;
        let since = since.max(OPENED_US);
        let found = history_from(since, now_us(), STRETCH, limit, time, window).await?;
        // Two windows that meet inside a second both get what ended in it.
        let mut seen = HashSet::new();
        Ok(found
            .into_iter()
            .map(|(_, order)| order)
            .filter(|order| seen.insert(order.order_id.clone()))
            .collect())
    }

    async fn ended(
        &self,
        scope: &Scope,
        window: Option<Window>,
        wanted: usize,
        names: crate::wire::Names<'_>,
    ) -> ExchangeResult<(Vec<Order>, bool)> {
        let times = |call: Call| match window {
            Some(window) => {
                let (from, to) = seconds(window);
                call.query("from", from).query("to", to)
            }
            None => call,
        };
        let Some(settle) = &scope.settle else {
            let call = || {
                let call = Call::get("/spot/orders").query("status", "finished");
                times(scope.of("currency_pair", call))
            };
            let page = wanted.min(ROWS);
            let (rows, complete) = self
                .pages::<SpotOrder>(call, Turn::Page, page, wanted)
                .await?;
            let orders = rows.into_iter().filter(|row| names.knows(row.native()));
            let orders = orders.map(|row| row.order(names));
            return Ok((orders.collect::<ExchangeResult<_>>()?, complete));
        };
        let call = || match window {
            Some(_) => times(scope.of(
                "contract",
                Call::get(format!("/futures/{settle}/orders_timerange")),
            )),
            None => scope
                .of("contract", Call::get(format!("/futures/{settle}/orders")))
                .query("status", "finished"),
        };
        let page = wanted.min(ROWS);
        let (rows, complete) = self
            .pages::<ContractOrder>(call, Turn::Offset, page, wanted)
            .await?;
        let orders = self.contract_orders(rows, names)?;
        let orders = orders.into_iter().filter(|order| !order.status.is_active());
        Ok((orders.collect(), complete))
    }

    pub(crate) async fn read_fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let scopes = self.scopes(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        let scopes = &scopes;
        let read = |window: Option<Window>, wanted: usize| async move {
            let mut fills: Vec<Fill> = Vec::new();
            let mut complete = true;
            for scope in scopes {
                let call = || {
                    let call = match &scope.settle {
                        None => scope.of("currency_pair", Call::get("/spot/my_trades")),
                        Some(settle) => {
                            let list = match window {
                                Some(_) => "my_trades_timerange",
                                None => "my_trades",
                            };
                            let path = format!("/futures/{settle}/{list}");
                            scope.of("contract", Call::get(path))
                        }
                    };
                    match window {
                        Some(window) => {
                            let (from, to) = seconds(window);
                            call.query("from", from).query("to", to)
                        }
                        None => call,
                    }
                };
                let turn = match scope.settle {
                    None => Turn::Page,
                    Some(_) => Turn::Offset,
                };
                let page = wanted.min(ROWS);
                let found = match self.pages::<Executed>(call, turn, page, wanted).await {
                    Err(error) if scope.may_skip(&error) => continue,
                    found => found?,
                };
                complete &= found.1;
                for row in found.0 {
                    if names.knows(row.native()) {
                        fills.push(row.fill(names)?);
                    }
                }
            }
            fills.sort_by_key(|fill| fill.ts_us);
            ExchangeResult::Ok((fills, complete))
        };
        let Some(since) = since_us else {
            let mut fills = read(None, limit as usize).await?.0;
            fills.drain(..fills.len().saturating_sub(limit as usize));
            return Ok(fills);
        };
        let window = |window: Window| async move {
            let (entries, complete) = read(Some(window), wanted(window)).await?;
            Ok(Part { entries, complete })
        };
        let time = |fill: &Fill| fill.ts_us;
        history_from(since.max(OPENED_US), now_us(), STRETCH, limit, time, window).await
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
        assert_eq!(first(Interval::M1), 1_700_000_040);
        assert_eq!(first(Interval::H4), 1_700_006_400);
        assert_eq!(first(Interval::D1), 1_700_006_400);
        // Monday, 2023-11-20.
        assert_eq!(first(Interval::W1), 1_700_438_400);
        assert_eq!(
            first_candle(1_700_438_400_000_001, Interval::M1),
            1_700_438_460
        );
        assert_eq!(first_candle(-5, Interval::D1), 0);
    }

    #[test]
    fn the_seconds_of_a_window_cover_it() {
        let window = |start_us, end_us| Window { start_us, end_us };
        assert_eq!(seconds(window(1_500_000, 3_000_000)), (1, 3));
        assert_eq!(seconds(window(2_000_000, 3_000_001)), (2, 4));
    }
}
