//! Lists that reach back in time: candles, funding, orders and fills.

use std::collections::{HashMap, HashSet};

use tradersdk_core::exchange::*;
use tradersdk_core::models::OrderSide;
use tradersdk_core::utils::timestamp_ms;

use crate::api::Access;
use crate::config::NAME;
use crate::trader::XtTrader;
use crate::wire::*;

const SECOND: i64 = 1_000_000;
const MILLI: i64 = 1_000;

/// Candles of one request.
const CANDLES: i64 = 1000;
const FUNDING_PAGE: usize = 100;
/// Rows of one page of orders and trades.
const PAGE: usize = 100;
/// Pages of one call. A list that goes on past them is an error, so that a
/// part of it is never taken for the whole.
const MOST_PAGES: usize = 500;

fn now_us() -> i64 {
    timestamp_ms() * 1000
}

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

/// XT's name of an interval and its length.
fn intervals(interval: Interval) -> (&'static str, i64) {
    let minute = 60 * SECOND;
    match interval {
        Interval::M1 => ("1m", minute),
        Interval::M5 => ("5m", 5 * minute),
        Interval::M15 => ("15m", 15 * minute),
        Interval::M30 => ("30m", 30 * minute),
        Interval::H1 => ("1h", 60 * minute),
        Interval::H4 => ("4h", 240 * minute),
        Interval::D1 => ("1d", 1440 * minute),
        Interval::W1 => ("1w", 7 * 1440 * minute),
    }
}

/// Candles that open between `start` and `end`, oldest first: the last ones XT
/// has of them, and whether earlier ones may be left.
///
/// XT gives only candles that have closed by `endTime`, or the one still
/// forming when that lies ahead, so it is asked for more than the range.
/// Contracts ignore `startTime` when there is an `endTime`.
async fn read_candles(
    trader: &XtTrader,
    instrument: &Instrument,
    (interval, length): (&str, i64),
    start_us: Option<i64>,
    end_us: i64,
) -> ExchangeResult<(Vec<Candle>, bool)> {
    // Twice, as a month may be longer than the length it goes by.
    let asked = end_us.saturating_add(length.saturating_mul(2));
    let mut query = vec![
        ("symbol", instrument.native.clone()),
        ("interval", interval.to_owned()),
        ("limit", CANDLES.to_string()),
        ("endTime", (asked / MILLI).to_string()),
    ];
    if let Some(start) = start_us {
        query.push(("startTime", (start / MILLI).to_string()));
    }
    let path = match trader.is_spot() {
        true => "/v4/public/kline",
        false => "/future/market/v1/public/q/kline",
    };
    let rows: Vec<Kline> = trader.public(path, &query).await?;
    let mut candles = rows
        .into_iter()
        .map(|row| row.candle(instrument))
        .collect::<ExchangeResult<Vec<_>>>()?;
    candles.sort_by_key(|candle| candle.open_us);
    let more = candles.len() as i64 >= CANDLES
        && candles
            .first()
            .is_some_and(|oldest| start_us.is_none_or(|start| oldest.open_us > start));
    candles.retain(|candle| {
        candle.open_us <= end_us && start_us.is_none_or(|start| candle.open_us >= start)
    });
    Ok((candles, more))
}

pub(crate) async fn candles(
    trader: &XtTrader,
    instrument: &Instrument,
    interval: Interval,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Candle>> {
    let (name, length) = intervals(interval);
    let now = now_us();
    let wanted = limit as usize;
    let mut found: Vec<Candle> = Vec::new();
    let mut pages = 0;
    let Some(since) = since_us else {
        let mut end = now;
        while found.len() < wanted {
            pages += 1;
            if pages > MOST_PAGES {
                return Err(too_long());
            }
            let (mut rows, _) = read_candles(trader, instrument, (name, length), None, end).await?;
            let Some(oldest) = rows.first().map(|candle| candle.open_us) else {
                break;
            };
            rows.append(&mut found);
            found = rows;
            end = oldest - MILLI;
        }
        newest(&mut found, limit);
        return Ok(found);
    };
    // XT answers with the last candles of a range, so a range is no longer
    // than what is still wanted, and it is read from its end backwards.
    let mut start = since.max(0);
    let mut widen = 1;
    while found.len() < wanted && start <= now {
        let missing = (wanted - found.len()) as i64;
        let span = length
            .saturating_mul(missing.min(CANDLES))
            .saturating_mul(widen);
        let end = start.saturating_add(span - MILLI).min(now);
        let mut window: Vec<Candle> = Vec::new();
        let mut before = end;
        loop {
            pages += 1;
            if pages > MOST_PAGES {
                return Err(too_long());
            }
            let (mut rows, more) =
                read_candles(trader, instrument, (name, length), Some(start), before).await?;
            let Some(oldest) = rows.first().map(|candle| candle.open_us) else {
                break;
            };
            rows.append(&mut window);
            window = rows;
            if !more {
                break;
            }
            before = oldest - MILLI;
        }
        // Nothing there: the market is younger than the start, so look further.
        widen = if window.is_empty() {
            widen.saturating_mul(2)
        } else {
            1
        };
        found.append(&mut window);
        start = end + MILLI;
    }
    found.truncate(wanted);
    Ok(found)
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
