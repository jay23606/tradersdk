//! Lists that LBank gives in pages or in limited stretches of time.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;

use crate::api::Api;
use crate::config::NAME;
use crate::trader::LbankTrader;
use crate::wire::{ExecutionRow, Executions, Funding, KlineRow, List, Names, OrderRow, Orders};

/// The longest stretch of one request for funding rates, orders or fills.
const WINDOW: Duration = Duration::from_secs(90 * 24 * 3600);
const WINDOW_MS: i64 = 90 * 24 * 3600 * 1000;
/// Entries of a page of funding rates, orders and fills.
const PAGE: usize = 100;
/// Candles of one answer.
const CANDLES: u32 = 1_000;
/// Pages read before a list is taken to be endless.
const MOST_PAGES: u32 = 1_000;

fn now_us() -> i64 {
    timestamp_ms() * 1_000
}

fn interval_name(interval: Interval) -> &'static str {
    match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H4 => "4h",
        Interval::D1 => "1d",
        Interval::W1 => "1w",
    }
}

fn too_many_pages() -> ExchangeError {
    ExchangeError::invalid_response(NAME, "the list does not end")
}

pub(crate) async fn candles(
    trader: &LbankTrader,
    instrument: &Instrument,
    interval: Interval,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Candle>> {
    let mut body = json!({
        "category": trader.category(),
        "symbol": instrument.native,
        "interval": interval_name(interval),
    });
    let step_us = i64::try_from(interval.to_seconds()).unwrap_or(60) * 1_000_000;
    if limit == 0 {
        return Ok(Vec::new());
    }
    // One answer gives the latest candles without a start. More than that are
    // read forward from where they begin.
    let start = match since_us {
        Some(since) => Some(since),
        None if limit > CANDLES => Some(now_us() - step_us.saturating_mul(limit.into())),
        None => None,
    };
    let path = "/api/v3/market/kline";
    let Some(start_us) = start else {
        body["limit"] = json!(limit);
        let page: List<KlineRow> = trader.api().public(path, &body).await?;
        return Ok(page.list.into_iter().map(Candle::from).collect());
    };
    let wanted = limit as usize;
    let mut found: Vec<Candle> = Vec::new();
    let mut from_us = start_us;
    loop {
        let left = match since_us {
            Some(_) => wanted - found.len(),
            None => CANDLES as usize,
        };
        let asked = left.min(CANDLES as usize);
        // With a start and no end LBank answers with candles that end there.
        body["startTime"] = json!(from_us.div_euclid(1_000));
        body["endTime"] = json!(timestamp_ms());
        body["limit"] = json!(asked);
        let page: List<KlineRow> = trader.api().public(path, &body).await?;
        let got = page.list.len();
        let before = found.len();
        let last = found.last().map(|candle| candle.open_us);
        found.extend(
            page.list
                .into_iter()
                .map(Candle::from)
                .filter(|candle| candle.open_us >= start_us)
                .filter(|candle| last.is_none_or(|last| candle.open_us > last)),
        );
        let done = since_us.is_some() && found.len() >= wanted;
        if done || got < asked || found.len() == before {
            break;
        }
        from_us = found
            .last()
            .map_or(from_us, |candle| candle.open_us + 1_000);
    }
    match since_us {
        Some(_) => found.truncate(wanted),
        None => {
            found.drain(..found.len().saturating_sub(wanted));
        }
    }
    Ok(found)
}

pub(crate) async fn funding(
    trader: &LbankTrader,
    instrument: &Instrument,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<FundingRate>> {
    let path = "/api/v3/market/funding-history";
    let api = trader.api();
    let symbol = instrument.symbol.as_str();
    let native = instrument.native.as_str();
    let ask = |window: Option<(i64, i64)>, page: u32| {
        let mut body = json!({ "symbol": native, "pageIndex": page, "size": PAGE });
        if let Some((start, end)) = window {
            body["startTimeMs"] = json!(start);
            body["endTimeMs"] = json!(end);
        }
        async move { api.public::<Funding>(path, &body).await }
    };
    // Pages are newest first.
    let Some(since_us) = since_us else {
        let mut found = Vec::new();
        for page in 1..=MOST_PAGES {
            if found.len() >= limit as usize {
                break;
            }
            let answer = ask(None, page).await?;
            let got = answer.list.len();
            found.extend(answer.list);
            let all = answer.total.and_then(|total| usize::try_from(total).ok());
            if got < PAGE || all.is_some_and(|all| found.len() >= all) {
                break;
            }
        }
        found.truncate(limit as usize);
        found.reverse();
        let rates = found.into_iter();
        return Ok(rates.map(|row| row.funding(symbol.to_owned())).collect());
    };
    let time = |rate: &FundingRate| rate.funding_us;
    history_from(
        since_us,
        now_us(),
        WINDOW,
        limit,
        time,
        |window| async move {
            let mut found = Vec::new();
            let mut complete = false;
            for page in 1..=MOST_PAGES {
                let answer = ask(Some(window.ms()), page).await?;
                let got = answer.list.len();
                found.extend(answer.list);
                let all = answer.total.and_then(|total| usize::try_from(total).ok());
                complete = got < PAGE || all.is_some_and(|all| found.len() >= all);
                // A window that can still be shortened is read one page at a time.
                if complete || !window.is_shortest() {
                    break;
                }
            }
            found.sort_by_key(|row| row.fd_rt_time);
            Ok(Part {
                entries: found
                    .into_iter()
                    .map(|row| row.funding(symbol.to_owned()))
                    .collect(),
                complete,
            })
        },
    )
    .await
}

/// Every order that is waiting, of one symbol or of all.
pub(crate) async fn open_orders(
    trader: &LbankTrader,
    native: Option<&str>,
) -> ExchangeResult<Vec<Order>> {
    let book = trader.instruments().await?;
    let mut orders = Vec::new();
    let mut seen = HashSet::new();
    let mut cursor = String::new();
    for _ in 0..MOST_PAGES {
        let mut params = vec![("category", trader.category()), ("limit", "100")];
        if let Some(native) = native {
            params.push(("symbol", native));
        }
        if !cursor.is_empty() {
            params.push(("cursor", &cursor));
        }
        let page: Orders = trader.api().get("/api/v3/order/realtime", &params).await?;
        let before = seen.len();
        for row in &page.orders {
            let order = row.order(Names(&book), trader.market_type())?;
            if seen.insert(order.order_id.clone()) && !order.status.is_final() {
                orders.push(order);
            }
        }
        let next = page.cursor.unwrap_or_default();
        if seen.len() == before || next.is_empty() || next == cursor {
            orders.sort_by_key(|order| order.created_us);
            return Ok(orders);
        }
        cursor = next;
    }
    Err(too_many_pages())
}

/// What a page of the history of orders or of fills holds.
trait Page: DeserializeOwned + Send {
    type Row: Send;

    fn split(self) -> (Vec<Self::Row>, Option<String>);
}

impl Page for Orders {
    type Row = OrderRow;

    fn split(self) -> (Vec<OrderRow>, Option<String>) {
        (self.item_list, self.cursor)
    }
}

impl Page for Executions {
    type Row = ExecutionRow;

    fn split(self) -> (Vec<ExecutionRow>, Option<String>) {
        (self.list, self.cursor)
    }
}

/// Read a history: between two moments, at most 90 days apart for one request.
///
/// LBank does not say in which order it lists, so a stretch of time is read to
/// its end. Without a start, the last 90 days are read, and reading stops early
/// when the first page shows that the newest come first.
async fn history<P: Page>(
    api: &Api,
    path: &str,
    body: &Value,
    since_us: Option<i64>,
    limit: u32,
    time_us: fn(&P::Row) -> i64,
    id: fn(&P::Row) -> Option<String>,
) -> ExchangeResult<Vec<P::Row>> {
    let Some(since_us) = since_us else {
        let end = timestamp_ms();
        let span = (end - WINDOW_MS + 1, end);
        let enough = Some(limit as usize);
        let mut found = stretch::<P>(api, path, body, span, enough, time_us, id).await?;
        found.drain(..found.len().saturating_sub(limit as usize));
        return Ok(found);
    };
    history_from(
        since_us,
        now_us(),
        WINDOW,
        limit,
        time_us,
        |window| async move {
            Ok(Part {
                entries: stretch::<P>(api, path, body, window.ms(), None, time_us, id).await?,
                complete: true,
            })
        },
    )
    .await
}

/// All pages between two moments in milliseconds, oldest first.
async fn stretch<P: Page>(
    api: &Api,
    path: &str,
    body: &Value,
    (start_ms, end_ms): (i64, i64),
    enough: Option<usize>,
    time_us: fn(&P::Row) -> i64,
    id: fn(&P::Row) -> Option<String>,
) -> ExchangeResult<Vec<P::Row>> {
    let mut body = body.clone();
    body["startTime"] = json!(start_ms);
    body["endTime"] = json!(end_ms);
    body["pageSize"] = json!(PAGE);
    let mut found: Vec<P::Row> = Vec::new();
    let mut seen = HashSet::new();
    let mut newest_first = false;
    for page in 1..=MOST_PAGES {
        body["pageIndex"] = json!(page);
        let (rows, cursor) = api.read::<P>(path, &body).await?.split();
        let got = rows.len();
        if page == 1 {
            newest_first = rows
                .first()
                .zip(rows.last())
                .is_some_and(|(first, last)| time_us(first) > time_us(last));
        }
        let before = found.len();
        found.extend(
            rows.into_iter()
                .filter(|row| id(row).is_none_or(|id| seen.insert(id))),
        );
        let full = newest_first && enough.is_some_and(|enough| found.len() >= enough);
        if got < PAGE || found.len() == before || full {
            found.sort_by_key(time_us);
            return Ok(found);
        }
        if let Some(cursor) = cursor.filter(|cursor| !cursor.is_empty()) {
            body["cursor"] = json!(cursor);
        }
    }
    Err(too_many_pages())
}

pub(crate) async fn orders(
    trader: &LbankTrader,
    native: Option<&str>,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Order>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let book = trader.instruments().await?;
    let mut body = json!({ "category": trader.category(), "sortType": "createTime" });
    if let Some(native) = native {
        body["symbol"] = json!(native);
    }
    let rows = history::<Orders>(
        trader.api(),
        "/api/v3/order/user/history",
        &body,
        since_us,
        limit,
        OrderRow::created_us,
        |row| Some(row.id().to_owned()),
    )
    .await?;
    rows.iter()
        .map(|row| row.order(Names(&book), trader.market_type()))
        .collect()
}

pub(crate) async fn fills(
    trader: &LbankTrader,
    instrument: &Instrument,
    since_us: Option<i64>,
    limit: u32,
) -> ExchangeResult<Vec<Fill>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let book = trader.instruments().await?;
    let body = json!({ "category": trader.category(), "symbol": instrument.native });
    let rows = history::<Executions>(
        trader.api(),
        "/api/v3/order/user/trade-history",
        &body,
        since_us,
        limit,
        ExecutionRow::time_us,
        ExecutionRow::exec_id,
    )
    .await?;
    let mut numbers = HashMap::new();
    rows.into_iter()
        .map(|row| {
            let made = row.made_id();
            let mut fill = row.fill(Names(&book))?;
            if let Some(made) = made {
                fill.fill_id = numbered(&mut numbers, made);
            }
            Ok(fill)
        })
        .collect()
}

/// Executions that look the same get a number after the first.
pub(crate) fn numbered(seen: &mut HashMap<String, u32>, id: String) -> String {
    let times = seen.entry(id.clone()).or_insert(0);
    *times += 1;
    match *times {
        1 => id,
        times => format!("{id}:{times}"),
    }
}
