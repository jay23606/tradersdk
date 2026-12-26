//! Lists that reach back in time: candles, funding, orders and fills.

use std::collections::{HashMap, HashSet};

use tradersdk_core::exchange::*;
use tradersdk_core::models::OrderSide;

use crate::api::Access;
use crate::config::NAME;
use crate::trader::XtTrader;
use crate::wire::*;

const MILLI: i64 = 1_000;

/// Candles of one request.
const CANDLES: u32 = 1000;
const FUNDING_PAGE: usize = 100;
/// Rows of one page of orders and trades.
const PAGE: usize = 100;
/// Pages of one call. A list that goes on past them is an error, so that a
/// part of it is never taken for the whole.
const MOST_PAGES: usize = 500;

/// Keep the last `limit` entries of a list that is oldest first.
pub(crate) fn newest<T>(list: &mut Vec<T>, limit: u32) {
    let extra = list.len().saturating_sub(limit as usize);
    list.drain(..extra);
}

/// The oldest `limit` entries from a given start, else the newest ones.
fn cut<T>(list: &mut Vec<T>, since_us: Option<i64>, limit: u32) {
    match since_us {
        Some(_) => list.truncate(limit as usize),
        None => newest(list, limit),
    }
}

fn too_long() -> ExchangeError {
    ExchangeError::new(
        ErrorKind::Other,
        NAME,
        "the list is too long for one call: ask from a later time",
    )
}

/// XT's name of an interval.
fn interval_name(interval: Interval) -> &'static str {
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
        Interval::W1 => "1w",
    }
}

pub(crate) async fn candles(
    trader: &XtTrader,
    instrument: &Instrument,
    interval: Interval,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Candle>> {
    let path = match trader.is_spot() {
        true => "/v4/public/kline",
        false => "/future/market/v1/public/q/kline",
    };
    let length_ms = i64::try_from(interval.to_seconds()).unwrap_or(0) * 1000;
    // One less in a window, see below.
    let page = CANDLES - 1;
    candles_from(interval, since_us, limit, CANDLES, page, |window, count| {
        let mut query = vec![
            ("symbol", instrument.native.clone()),
            ("interval", interval_name(interval).to_owned()),
        ];
        match &window {
            None => query.push(("limit", count.to_string())),
            // XT answers with the last candles that have closed by `endTime`, so
            // it is asked one candle further. When that lies ahead, the candle
            // still forming comes on top, and it may open after the window.
            // Contracts ignore `startTime` when there is an `endTime`.
            Some(window) => {
                let (start, end) = window.ms();
                query.push(("limit", (count + 1).to_string()));
                query.push(("startTime", start.to_string()));
                query.push(("endTime", (end + length_ms).to_string()));
            }
        }
        async move {
            let rows: Vec<Kline> = trader.public(path, &query).await?;
            let mut candles = rows
                .into_iter()
                .map(|row| row.candle(instrument))
                .collect::<ExchangeResult<Vec<_>>>()?;
            if let Some(window) = window {
                candles
                    .retain(|candle| (window.start_us..=window.end_us).contains(&candle.open_us));
            }
            Ok(candles)
        }
    })
    .await
}

pub(crate) async fn funding(
    trader: &XtTrader,
    instrument: &Instrument,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<FundingRate>> {
    let mut found: Vec<FundingRate> = Vec::new();
    let mut cursor: Option<String> = None;
    for page in 0.. {
        if page == MOST_PAGES {
            return Err(too_long());
        }
        let mut query = vec![
            ("symbol", instrument.native.clone()),
            ("limit", FUNDING_PAGE.to_string()),
            ("direction", "NEXT".to_owned()),
        ];
        if let Some(id) = &cursor {
            query.push(("id", id.clone()));
        }
        let rows: Cursor<PastFunding> = trader
            .public("/future/market/v1/public/q/funding-rate-record", &query)
            .await?;
        // Newest first: the last row is where the next page starts.
        let Some(last) = rows.items.last() else { break };
        let (id, time) = (last.id.clone(), last.created_time);
        if cursor.as_deref() == Some(&id) {
            break;
        }
        found.extend(
            rows.items
                .into_iter()
                .map(|row| row.rate(&instrument.symbol)),
        );
        cursor = Some(id);
        let enough = match since_us {
            Some(since) => time < since,
            None => found.len() >= limit as usize,
        };
        if enough || !rows.has_next {
            break;
        }
    }
    found.retain(|rate| since_us.is_none_or(|since| rate.funding_us >= since));
    found.sort_by_key(|rate| rate.funding_us);
    found.dedup_by_key(|rate| rate.funding_us);
    cut(&mut found, since_us, limit);
    Ok(found)
}

/// Ids are numbers that may not fit in an integer: the longer one is larger.
fn older(left: Option<String>, right: &str) -> Option<String> {
    match left {
        Some(left) if (left.len(), left.as_str()) <= (right.len(), right) => Some(left),
        _ => Some(right.to_owned()),
    }
}

/// One row of a list that is walked by id, newest first.
struct Row<T> {
    id: String,
    ts_us: i64,
    item: T,
}

/// Walk a list by id from its newest row back to `since`, or until there are
/// `limit` rows when there is no start. The rows come oldest first.
async fn walk<W, T>(
    trader: &XtTrader,
    path: &str,
    cursor_name: &'static str,
    query: Vec<(&'static str, String)>,
    since_us: Option<i64>,
    limit: u32,
    row: impl Fn(W) -> ExchangeResult<Row<T>>,
) -> ExchangeResult<Vec<T>>
where
    W: serde::de::DeserializeOwned,
{
    let mut found: Vec<Row<T>> = Vec::new();
    let mut seen = HashSet::new();
    let mut cursor: Option<String> = None;
    for page in 0.. {
        if page == MOST_PAGES {
            return Err(too_long());
        }
        let mut query = query.clone();
        query.push(("direction", "NEXT".to_owned()));
        query.push(("limit", PAGE.to_string()));
        if let Some(since) = since_us {
            query.push(("startTime", (since / MILLI).to_string()));
        }
        if let Some(id) = &cursor {
            query.push((cursor_name, id.clone()));
        }
        let rows: Cursor<W> = trader.get(Access::Signed, path, &query).await?;
        let mut new = false;
        for wire in rows.items {
            let row = row(wire)?;
            cursor = older(cursor, &row.id);
            if seen.insert(row.id.clone()) {
                new = true;
                found.push(row);
            }
        }
        let enough = since_us.is_none() && found.len() >= limit as usize;
        if !new || !rows.has_next || enough {
            break;
        }
    }
    found.retain(|row| since_us.is_none_or(|since| row.ts_us >= since));
    found.sort_by_key(|row| (row.ts_us, row.id.len(), row.id.clone()));
    let mut items: Vec<T> = found.into_iter().map(|row| row.item).collect();
    cut(&mut items, since_us, limit);
    Ok(items)
}

pub(crate) async fn orders(
    trader: &XtTrader,
    instrument: Option<&Instrument>,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Order>> {
    let book = trader.instruments().await?;
    let names = Names(&book);
    let mut query: Vec<(&'static str, String)> = instrument
        .iter()
        .map(|instrument| ("symbol", instrument.native.clone()))
        .collect();
    let row = |order: Order| Row {
        id: order.order_id.clone(),
        ts_us: order.created_us.unwrap_or_default(),
        item: order,
    };
    if trader.is_spot() {
        query.push(("bizType", "SPOT".to_owned()));
        walk(
            trader,
            "/v4/history-order",
            "fromId",
            query,
            since_us,
            limit,
            |wire: SpotOrder| wire.order(&names).map(row),
        )
        .await
    } else {
        walk(
            trader,
            "/future/trade/v1/order/list-history",
            "id",
            query,
            since_us,
            limit,
            |wire: ContractOrder| wire.order(&names).map(row),
        )
        .await
    }
}

pub(crate) async fn fills(
    trader: &XtTrader,
    instrument: Option<&Instrument>,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Fill>> {
    let book = trader.instruments().await?;
    let names = Names(&book);
    let mut query: Vec<(&'static str, String)> = instrument
        .iter()
        .map(|instrument| ("symbol", instrument.native.clone()))
        .collect();
    if !trader.is_spot() {
        return contract_fills(trader, &names, query, since_us, limit).await;
    }
    query.push(("bizType", "SPOT".to_owned()));
    walk(
        trader,
        "/v4/trade",
        "fromId",
        query,
        since_us,
        limit,
        |wire: SpotFill| {
            let id = wire.trade_id.clone();
            wire.fill(&names).map(|fill| Row {
                id,
                ts_us: fill.ts_us,
                item: fill,
            })
        },
    )
    .await
}

/// The trades of contract orders are walked by page number. A row does not say
/// its side, so the order behind it is read.
async fn contract_fills(
    trader: &XtTrader,
    names: &Names<'_>,
    query: Vec<(&'static str, String)>,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Fill>> {
    let mut rows: Vec<ContractFill> = Vec::new();
    let mut read = 0_i64;
    for page in 1.. {
        if page > MOST_PAGES {
            return Err(too_long());
        }
        let mut query = query.clone();
        query.push(("page", page.to_string()));
        query.push(("size", PAGE.to_string()));
        if let Some(since) = since_us {
            query.push(("startTime", (since / MILLI).to_string()));
        }
        let answer: Page<ContractFill> = trader
            .get(Access::Signed, "/future/trade/v1/order/trade-list", &query)
            .await?;
        let count = answer.items.len();
        read += count as i64;
        rows.extend(answer.items);
        let all = answer.total.is_some_and(|total| read >= total);
        let enough = since_us.is_none() && rows.len() >= limit as usize;
        if count == 0 || all || enough || (answer.total.is_none() && count < PAGE) {
            break;
        }
    }
    rows.retain(|row| since_us.is_none_or(|since| row.timestamp >= since));
    rows.sort_by_key(|row| row.timestamp);
    cut(&mut rows, since_us, limit);

    let mut orders: HashMap<String, (OrderSide, Option<String>)> = HashMap::new();
    let mut fills = Vec::with_capacity(rows.len());
    for row in rows {
        let (side, client) = match &row.order_side {
            Some(side) => (crate::wire::side(side)?, None),
            None => {
                if !orders.contains_key(&row.order_id) {
                    let query = [("orderId", row.order_id.clone())];
                    let order: Option<ContractOrder> = trader
                        .get(Access::Signed, "/future/trade/v1/order/detail", &query)
                        .await?;
                    let order = order.ok_or_else(|| {
                        ExchangeError::invalid_response(NAME, "a trade of an unknown order")
                    })?;
                    let order = order.order(names)?;
                    orders.insert(row.order_id.clone(), (order.side, order.client_order_id));
                }
                orders[&row.order_id].clone()
            }
        };
        fills.push(row.fill(names, side, client)?);
    }
    Ok(fills)
}
