//! Lists that reach back in time: candles, funding, orders and fills.

use std::time::Duration;

use tradersdk_core::exchange::*;
use tradersdk_core::http::{Method, Mode};
use tradersdk_core::utils::timestamp_ms;

use crate::api::Access;
use crate::config::NAME;
use crate::trader::MexcTrader;
use crate::wire::*;

const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;

/// Candles of one spot and one futures request.
const SPOT_CANDLES: i64 = 500;
const FUTURES_CANDLES: i64 = 2000;

/// Spot takes at most seven days in one request of orders.
const SPOT_WINDOW: Duration = Duration::from_secs(7 * 86_400);
/// How far back spot keeps orders and fills. Older ones are on the web site.
const SPOT_ORDERS_KEPT: i64 = 90 * DAY;
const SPOT_FILLS_KEPT: i64 = 30 * DAY;
const SPOT_PAGE: usize = 1000;

/// Futures lists are read in windows of this length.
const FUTURES_WINDOW: Duration = Duration::from_secs(90 * 86_400);
const FUTURES_KEPT: i64 = 540 * DAY;
const ORDER_PAGE: usize = 100;
const FILL_PAGE: usize = 1000;
const FUNDING_PAGE: usize = 1000;
/// Pages read of one window before it is made shorter.
const MOST_PAGES: u32 = 10;

fn now_us() -> i64 {
    timestamp_ms() * 1000
}

/// Keep the last `limit` entries of a list that is oldest first.
pub(crate) fn newest<T>(list: &mut Vec<T>, limit: u32) {
    let extra = list.len().saturating_sub(limit as usize);
    list.drain(..extra);
}

/// Name, length and how far back the exchange keeps them.
fn intervals(interval: Interval, spot: bool) -> Option<(&'static str, i64, Option<i64>)> {
    let minute = 60 * SECOND;
    let (name, length, kept) = match interval {
        Interval::M1 => (("1m", "Min1"), minute, Some(31 * DAY)),
        Interval::M5 => (("5m", "Min5"), 5 * minute, Some(366 * DAY)),
        Interval::M15 => (("15m", "Min15"), 15 * minute, Some(366 * DAY)),
        Interval::M30 => (("30m", "Min30"), 30 * minute, Some(366 * DAY)),
        Interval::H1 => (("60m", "Min60"), 60 * minute, None),
        Interval::H4 => (("4h", "Hour4"), 240 * minute, None),
        Interval::D1 => (("1d", "Day1"), DAY, None),
        Interval::W1 => (("1W", "Week1"), 7 * DAY, None),
        Interval::M3 | Interval::H2 | Interval::H6 | Interval::H12 => return None,
    };
    Some((if spot { name.0 } else { name.1 }, length, kept))
}

/// Before MEXC opened.
const FIRST: i64 = 1_483_228_800 * SECOND;

pub(crate) async fn candles(
    trader: &MexcTrader,
    instrument: &Instrument,
    interval: Interval,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Candle>> {
    let spot = instrument.market_type == MarketType::Spot;
    let (name, length, kept) = intervals(interval, spot)
        .ok_or_else(|| trader.unsupported(&format!("candles of {interval:?}")))?;
    let most = if spot { SPOT_CANDLES } else { FUTURES_CANDLES };
    let span = length * most;
    let now = now_us();
    let wanted = limit as usize;
    // Spot answers nothing when the first candles of a range are older than
    // what it keeps, so the start is moved up.
    let floor = kept.map_or(FIRST, |kept| now - kept);
    let mut found: Vec<Candle> = Vec::new();
    match since_us {
        Some(since) => {
            let mut start = since.max(floor);
            while found.len() < wanted && start <= now {
                let end = start + span - 1;
                let mut rows = read(trader, instrument, name, Some(start), end.min(now)).await?;
                rows.retain(|candle| (start.max(since)..=end).contains(&candle.open_us));
                found.append(&mut rows);
                start = end + 1;
            }
            found.truncate(wanted);
        }
        None => {
            let mut end = now;
            while found.len() < wanted && end >= floor {
                // Without a start spot gives the latest candles whatever the
                // end is.
                let start = spot.then(|| (end - span + 1).max(floor));
                let mut rows = read(trader, instrument, name, start, end).await?;
                rows.retain(|candle| candle.open_us <= end);
                let Some(oldest) = rows.first().map(|candle| candle.open_us) else {
                    break;
                };
                rows.append(&mut found);
                found = rows;
                end = oldest - SECOND;
            }
            newest(&mut found, limit);
        }
    }
    Ok(found)
}

/// Candles that open between `start` and `end`, oldest first. Without a start
/// futures give the last ones before `end`; spot needs a start.
async fn read(
    trader: &MexcTrader,
    instrument: &Instrument,
    interval: &str,
    start_us: Option<i64>,
    end_us: i64,
) -> ExchangeResult<Vec<Candle>> {
    let mut candles: Vec<Candle> = if instrument.market_type == MarketType::Spot {
        let mut params = vec![
            ("symbol", instrument.native.clone()),
            ("interval", interval.to_owned()),
            ("limit", SPOT_CANDLES.to_string()),
            ("endTime", (end_us / 1000).to_string()),
        ];
        if let Some(start) = start_us {
            params.push(("startTime", (start / 1000).to_string()));
        }
        let rows: Vec<SpotCandle> = trader
            .api()
            .spot(
                Method::Get,
                Mode::Read,
                Access::Public,
                "/api/v3/klines",
                &params,
            )
            .await?;
        rows.into_iter().map(SpotCandle::candle).collect()
    } else {
        let mut params = vec![
            ("interval", interval.to_owned()),
            ("end", (end_us / SECOND).to_string()),
        ];
        if let Some(start) = start_us {
            params.push(("start", (start / SECOND).to_string()));
        }
        let path = format!("/api/v1/contract/kline/{}", instrument.native);
        let rows: FuturesCandles = trader.api().get(Access::Public, &path, &params).await?;
        rows.candles(instrument)?
    };
    candles.sort_by_key(|candle| candle.open_us);
    Ok(candles)
}

pub(crate) async fn funding(
    trader: &MexcTrader,
    instrument: &Instrument,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<FundingRate>> {
    let mut found: Vec<FundingRate> = Vec::new();
    // Pages are newest first: read until the start is passed.
    for page in 1.. {
        let params = [
            ("symbol", instrument.native.clone()),
            ("page_num", page.to_string()),
            ("page_size", FUNDING_PAGE.to_string()),
        ];
        let rows: Page<Funding> = trader
            .api()
            .get(
                Access::Public,
                "/api/v1/contract/funding_rate/history",
                &params,
            )
            .await?;
        let rows = rows.rows();
        let full = rows.len() == FUNDING_PAGE;
        let mut reached = false;
        for row in rows {
            let rate = row.rate(&instrument.symbol)?;
            if since_us.is_some_and(|since| rate.funding_us < since) {
                reached = true;
            } else {
                found.push(rate);
            }
        }
        let enough = since_us.is_none() && found.len() >= limit as usize;
        if !full || reached || enough {
            break;
        }
    }
    found.sort_by_key(|rate| rate.funding_us);
    found.dedup_by_key(|rate| rate.funding_us);
    match since_us {
        Some(_) => found.truncate(limit as usize),
        None => newest(&mut found, limit),
    }
    Ok(found)
}

/// What a list of the account is read from.
struct Listing {
    path: &'static str,
    page: usize,
    params: Vec<(&'static str, String)>,
}

/// Pages of a futures list, newest first, until it ends or holds `wanted`
/// entries. `false` when there are more.
async fn pages<T: serde::de::DeserializeOwned>(
    trader: &MexcTrader,
    listing: &Listing,
    wanted: usize,
    most: u32,
) -> ExchangeResult<(Vec<T>, bool)> {
    let mut found = Vec::new();
    for page in 1..=most {
        let mut params = listing.params.clone();
        params.push(("page_num", page.to_string()));
        params.push(("page_size", listing.page.to_string()));
        let rows: Page<T> = trader
            .api()
            .get(Access::Signed, listing.path, &params)
            .await?;
        let rows = rows.rows();
        let full = rows.len() == listing.page;
        found.extend(rows);
        if !full {
            return Ok((found, true));
        }
        if found.len() >= wanted {
            break;
        }
    }
    Ok((found, false))
}

fn window_params(
    window: Window,
    names: (&'static str, &'static str),
) -> Vec<(&'static str, String)> {
    let (start, end) = window.ms();
    vec![(names.0, start.to_string()), (names.1, end.to_string())]
}

pub(crate) async fn orders(
    trader: &MexcTrader,
    instrument: &Instrument,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Order>> {
    let book = trader.instruments().await?;
    let names = Names(&book);
    let now = now_us();
    let symbol = ("symbol", instrument.native.clone());
    let convert = |rows: Vec<FuturesOrder>| -> ExchangeResult<Vec<Order>> {
        rows.into_iter().map(|row| row.order(&names)).collect()
    };
    let time = |order: &Order| order.created_us.unwrap_or_default();
    let mut found = if instrument.market_type == MarketType::Spot {
        let kept = now - SPOT_ORDERS_KEPT;
        let start = match since_us {
            Some(since) => since.max(kept),
            // Without a start the exchange looks at one day only.
            None => kept,
        };
        let read = |window: Window| {
            let mut params = window_params(window, ("startTime", "endTime"));
            params.push(symbol.clone());
            params.push(("limit", SPOT_PAGE.to_string()));
            let names = &names;
            async move {
                let rows: Vec<SpotOrder> = trader
                    .api()
                    .spot(
                        Method::Get,
                        Mode::Read,
                        Access::Signed,
                        "/api/v3/allOrders",
                        &params,
                    )
                    .await?;
                let complete = rows.len() < SPOT_PAGE;
                let mut entries = rows
                    .into_iter()
                    .map(|row| row.order(names))
                    .collect::<ExchangeResult<Vec<_>>>()?;
                entries.sort_by_key(|order| order.created_us);
                Ok(Part { entries, complete })
            }
        };
        let most = if since_us.is_some() { limit } else { u32::MAX };
        history_from(start, now, SPOT_WINDOW, most, time, read).await?
    } else {
        let listing = |mut params: Vec<(&'static str, String)>| {
            params.push(symbol.clone());
            // Only orders that are over: filled, cancelled and invalid.
            params.push(("states", "3,4,5".to_owned()));
            Listing {
                path: "/api/v1/private/order/list/history_orders",
                page: ORDER_PAGE,
                params,
            }
        };
        match since_us {
            Some(since) => {
                let read = |window: Window| {
                    let listing = listing(window_params(window, ("start_time", "end_time")));
                    let convert = &convert;
                    async move {
                        let most = if window.is_shortest() {
                            u32::MAX
                        } else {
                            MOST_PAGES
                        };
                        let (rows, complete) = pages(trader, &listing, usize::MAX, most).await?;
                        let mut entries = convert(rows)?;
                        entries.sort_by_key(|order| order.created_us);
                        Ok(Part { entries, complete })
                    }
                };
                let start = since.max(now - FUTURES_KEPT);
                history_from(start, now, FUTURES_WINDOW, limit, time, read).await?
            }
            None => {
                let listing = listing(Vec::new());
                let (rows, _) = pages(trader, &listing, limit as usize, u32::MAX).await?;
                convert(rows)?
            }
        }
    };
    found.sort_by_key(|order| order.created_us);
    if since_us.is_none() {
        newest(&mut found, limit);
    }
    Ok(found)
}

pub(crate) async fn fills(
    trader: &MexcTrader,
    instrument: &Instrument,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Fill>> {
    let book = trader.instruments().await?;
    let names = Names(&book);
    let now = now_us();
    let symbol = ("symbol", instrument.native.clone());
    let time = |fill: &Fill| fill.ts_us;
    let convert = |rows: Vec<FuturesFill>| -> ExchangeResult<Vec<Fill>> {
        rows.into_iter().map(|row| row.fill(&names)).collect()
    };
    let mut found = if instrument.market_type == MarketType::Spot {
        let kept = now - SPOT_FILLS_KEPT;
        let read = |window: Window| {
            let mut params = window_params(window, ("startTime", "endTime"));
            params.push(symbol.clone());
            params.push(("limit", SPOT_PAGE.to_string()));
            let names = &names;
            async move {
                let rows: Vec<SpotFill> = trader
                    .api()
                    .spot(
                        Method::Get,
                        Mode::Read,
                        Access::Signed,
                        "/api/v3/myTrades",
                        &params,
                    )
                    .await?;
                if rows.len() >= SPOT_PAGE && window.is_shortest() {
                    return Err(ExchangeError::invalid_response(
                        NAME,
                        "more fills in one second than one answer holds",
                    ));
                }
                let complete = rows.len() < SPOT_PAGE;
                let mut entries: Vec<Fill> = rows.into_iter().map(|row| row.fill(names)).collect();
                entries.sort_by_key(|fill| fill.ts_us);
                Ok(Part { entries, complete })
            }
        };
        let start = since_us.map_or(kept, |since| since.max(kept));
        let most = if since_us.is_some() { limit } else { u32::MAX };
        history_from(start, now, SPOT_WINDOW, most, time, read).await?
    } else {
        let listing = |mut params: Vec<(&'static str, String)>| {
            params.push(symbol.clone());
            Listing {
                path: "/api/v1/private/order/list/order_deals/v3",
                page: FILL_PAGE,
                params,
            }
        };
        match since_us {
            Some(since) => {
                let read = |window: Window| {
                    let listing = listing(window_params(window, ("start_time", "end_time")));
                    let convert = &convert;
                    async move {
                        let most = if window.is_shortest() {
                            u32::MAX
                        } else {
                            MOST_PAGES
                        };
                        let (rows, complete) = pages(trader, &listing, usize::MAX, most).await?;
                        let mut entries = convert(rows)?;
                        entries.sort_by_key(|fill| fill.ts_us);
                        Ok(Part { entries, complete })
                    }
                };
                let start = since.max(now - FUTURES_KEPT);
                history_from(start, now, FUTURES_WINDOW, limit, time, read).await?
            }
            None => {
                let listing = listing(Vec::new());
                let (rows, _) = pages(trader, &listing, limit as usize, u32::MAX).await?;
                convert(rows)?
            }
        }
    };
    found.sort_by_key(|fill| fill.ts_us);
    if since_us.is_none() {
        newest(&mut found, limit);
    }
    Ok(found)
}
