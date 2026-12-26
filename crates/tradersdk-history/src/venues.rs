//! Per-venue page readers. Each returns (symbol, trades, cut): cut is None when the whole
//! window was read, or Some(t) when the request cap stopped it and every trade before t
//! is in. The caller drops trades at or after the cut, filters to the window, sorts and
//! drops duplicates. Parsers are pure functions so they are
//! tested on captured answers without the network.

use std::collections::HashSet;

use serde_json::Value;

use crate::{HistTrade, History, HistoryError, Side, Venue};

type Read = Result<(String, Vec<HistTrade>, Option<i64>), HistoryError>;

const MS: i64 = 1_000;

/// Bitget refuses startTime >= endTime, so a one-millisecond window becomes two.
fn ms_span(start_us: i64, end_us: i64) -> (i64, i64) {
    let (s, e) = (start_us / MS, end_us / MS);
    (s, e.max(s + 1))
}

/// A trade from a row of an answer. A row that cannot be read is an error: the tape must
/// not miss a trade without a word.
fn row(venue: &str, trade: Option<HistTrade>, raw: &Value) -> Result<HistTrade, HistoryError> {
    trade.ok_or_else(|| {
        let raw: String = raw.to_string().chars().take(160).collect();
        HistoryError::Decode(format!("{venue}: {raw}"))
    })
}

/// Pages of one chunk. When they do not reach its start, the rest is read in shorter chunks.
const MAX_PAGES: usize = 5;

/// The shortest chunk. It is read to its start however many pages that takes.
const MIN_CHUNK_US: i64 = 1_000_000;

/// A venue that answers a time range newest first and pages back by trade id or by page.
struct Backward<U, P> {
    venue: Venue,
    /// Most trades in one answer.
    limit: usize,
    /// Longest range of one request.
    max_us: i64,
    /// Path for the trades of `[start_us, end_us)`: the next page after the oldest trade
    /// id so far and the number of pages read, whichever the venue takes.
    path: U,
    parse: P,
}

impl<U, P> Backward<U, P>
where
    U: Fn(i64, i64, Option<&str>, usize) -> String,
    P: Fn(&Value) -> Result<Vec<HistTrade>, HistoryError>,
{
    /// Reads the window in chunks, oldest first, so a spent budget cuts the end of the
    /// window, never its start. The first chunk is as long as the venue allows: a quiet
    /// market takes one request. The next ones are as long as three pages of trades lasted.
    async fn read(
        &self,
        h: &mut History,
        from_us: i64,
        to_us: i64,
    ) -> Result<(Vec<HistTrade>, Option<i64>), HistoryError> {
        let mut out = Vec::new();
        // Ends of chunks that were too busy to reach their start: (start, end, trades),
        // the nearest one last. They are used when the read comes to them.
        let mut ahead: Vec<(i64, i64, Vec<HistTrade>)> = Vec::new();
        let mut len = self.max_us;
        let mut start = from_us;
        while start <= to_us {
            if let Some((_, end, trades)) = ahead.pop_if(|(at, ..)| *at == start) {
                out.extend(trades);
                start = end;
                continue;
            }
            let limit = ahead.last().map_or(to_us + 1, |(at, ..)| *at);
            let end = start.saturating_add(len).min(limit);
            let mut chunk = Vec::new();
            let mut before: Option<String> = None;
            let mut pages = 0;
            // Everything from here to the end of the chunk is read.
            let mut read_from = end;
            while read_from > start && (pages < MAX_PAGES || end - start <= MIN_CHUNK_US) {
                if !h.take() {
                    return Ok((out, Some(start)));
                }
                let path = (self.path)(start, end, before.as_deref(), pages);
                let page = (self.parse)(&h.get(self.venue, &path).await?)?;
                pages += 1;
                let oldest = page
                    .iter()
                    .min_by_key(|t| (t.ts_us, t.id.parse::<u64>().unwrap_or(0)))
                    .map(|t| (t.ts_us, t.id.clone()));
                let full = page.len() >= self.limit;
                chunk.extend(page);
                match oldest {
                    Some((ts, id)) if full && ts >= start => {
                        if before.as_ref() == Some(&id) {
                            return Err(HistoryError::Venue("the same page twice".into()));
                        }
                        before = Some(id);
                        // The next page can have more trades of the same millisecond.
                        read_from = (ts + MS).min(end);
                    }
                    _ => read_from = start,
                }
            }
            chunk.retain(|t| (read_from..end).contains(&t.ts_us));
            let three_pages = (end - read_from) as i128 * 3 * self.limit as i128;
            let next = three_pages / chunk.len().max(1) as i128;
            let longest = len.saturating_mul(8).min(self.max_us);
            len = next.clamp(MIN_CHUNK_US.into(), longest.into()) as i64;
            if read_from > start {
                ahead.push((read_from, end, chunk));
            } else {
                out.extend(chunk);
                start = end;
            }
        }
        Ok((out, None))
    }
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

fn int(v: &Value) -> Option<i64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        _ => None,
    }
}

fn id_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

fn side_of(s: &str) -> Option<Side> {
    match s.to_ascii_lowercase().as_str() {
        "buy" | "b" => Some(Side::Buy),
        "sell" | "s" => Some(Side::Sell),
        _ => None,
    }
}

/// Answers that mean "slow down" rather than "no data".
pub(crate) fn rate_limited(venue: Venue, j: &Value) -> bool {
    match venue {
        Venue::BinanceSpot => j.get("code").and_then(Value::as_i64) == Some(-1003),
        Venue::OkxSpot | Venue::OkxSwap => j.get("code").and_then(Value::as_str) == Some("50011"),
        Venue::BitgetSpot | Venue::BitgetFutures => {
            j.get("code").and_then(Value::as_str) == Some("429")
                || j.get("msg")
                    .and_then(Value::as_str)
                    .is_some_and(|m| m.to_ascii_lowercase().contains("too many"))
        }
        Venue::KrakenSpot => j.get("error").and_then(Value::as_array).is_some_and(|e| {
            e.iter()
                .filter_map(Value::as_str)
                .any(|m| m.contains("Too many requests") || m.contains("Rate limit"))
        }),
        Venue::BitfinexSpot => {
            j.get(0).and_then(Value::as_str) == Some("error")
                && j.get(1).and_then(Value::as_i64) == Some(11010)
        }
        Venue::GateSpot | Venue::GateFutures => {
            j.get("label").and_then(Value::as_str) == Some("TOO_MANY_REQUESTS")
        }
    }
}

// ---------------------------------------------------------------- Binance spot

pub(crate) fn parse_binance(j: &Value) -> Result<Vec<(i64, HistTrade)>, HistoryError> {
    if let Some(code) = j.get("code").and_then(Value::as_i64) {
        return Err(if code == -1121 || code == -1100 {
            HistoryError::NoSymbol
        } else {
            HistoryError::Venue(j.to_string())
        });
    }
    let arr = j
        .as_array()
        .ok_or_else(|| HistoryError::Decode("binance: not an array".into()))?;
    arr.iter()
        .map(|r| {
            let agg = r.get("a").and_then(Value::as_i64);
            let trade = || {
                Some(HistTrade {
                    ts_us: r.get("T")?.as_i64()? * MS,
                    price: num(r.get("p")?)?,
                    qty: num(r.get("q")?)?,
                    side: if r.get("m")?.as_bool()? {
                        Side::Sell
                    } else {
                        Side::Buy
                    },
                    id: agg?.to_string(),
                })
            };
            Ok((agg.unwrap_or_default(), row("binance", trade(), r)?))
        })
        .collect()
}

pub(crate) async fn binance_spot(h: &mut History, base: &str, from_us: i64, to_us: i64) -> Read {
    const LIMIT: usize = 1000;
    let symbol = format!("{base}USDT");
    let (from_ms, to_ms) = (from_us / MS, to_us / MS);
    let mut out = Vec::new();
    let mut start = from_ms;
    while start <= to_ms {
        let end = (start + 3_599_999).min(to_ms);
        if !h.take() {
            return Ok((symbol, out, Some(start * MS)));
        }
        let path = format!(
            "/api/v3/aggTrades?symbol={symbol}&startTime={start}&endTime={end}&limit={LIMIT}"
        );
        let page = parse_binance(&h.get(Venue::BinanceSpot, &path).await?)?;
        if page.len() < LIMIT {
            out.extend(page.into_iter().map(|(_, t)| t));
            start = end + 1;
            continue;
        }
        // A full page: walk on by aggregate id until past the window.
        let mut next_id = page.last().map(|(a, _)| a + 1).unwrap_or(0);
        out.extend(page.into_iter().map(|(_, t)| t));
        loop {
            if !h.take() {
                let cut = out
                    .iter()
                    .map(|t: &HistTrade| t.ts_us)
                    .max()
                    .unwrap_or(start * MS);
                return Ok((symbol, out, Some(cut)));
            }
            let path = format!("/api/v3/aggTrades?symbol={symbol}&fromId={next_id}&limit={LIMIT}");
            let page = parse_binance(&h.get(Venue::BinanceSpot, &path).await?)?;
            let full = page.len() == LIMIT;
            let past = page.last().is_some_and(|(_, t)| t.ts_us > to_us);
            next_id = page.last().map(|(a, _)| a + 1).unwrap_or(next_id);
            out.extend(page.into_iter().map(|(_, t)| t));
            if !full || past {
                return Ok((symbol, out, None));
            }
        }
    }
    Ok((symbol, out, None))
}

// ---------------------------------------------------------------- OKX

pub(crate) fn parse_okx(j: &Value, ct_val: f64) -> Result<Vec<HistTrade>, HistoryError> {
    match j.get("code").and_then(Value::as_str) {
        Some("0") => {}
        Some("51001") => return Err(HistoryError::NoSymbol),
        _ => {
            return Err(HistoryError::Venue(
                j.to_string().chars().take(160).collect(),
            ))
        }
    }
    let arr = j
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| HistoryError::Decode("okx: data".into()))?;
    arr.iter()
        .map(|r| {
            let trade = || {
                Some(HistTrade {
                    ts_us: int(r.get("ts")?)? * MS,
                    price: num(r.get("px")?)?,
                    qty: num(r.get("sz")?)? * ct_val,
                    side: side_of(r.get("side")?.as_str()?)?,
                    id: id_str(r.get("tradeId")?),
                })
            };
            row("okx", trade(), r)
        })
        .collect()
}

async fn okx_ct_val(h: &mut History, inst: &str) -> Result<f64, HistoryError> {
    if let Some(v) = h.ct_val.get(inst) {
        return Ok(*v);
    }
    h.take();
    let path = format!("/api/v5/public/instruments?instType=SWAP&instId={inst}");
    let j = h.get(Venue::OkxSwap, &path).await?;
    if j.get("code").and_then(Value::as_str) == Some("51001") {
        return Err(HistoryError::NoSymbol);
    }
    let v = j
        .get("data")
        .and_then(|d| d.get(0))
        .and_then(|d| d.get("ctVal"))
        .and_then(num)
        .ok_or(HistoryError::NoSymbol)?;
    h.ct_val.insert(inst.to_string(), v);
    Ok(v)
}

pub(crate) async fn okx(
    h: &mut History,
    venue: Venue,
    base: &str,
    from_us: i64,
    to_us: i64,
) -> Read {
    const LIMIT: usize = 100;
    let inst = if venue == Venue::OkxSwap {
        format!("{base}-USDT-SWAP")
    } else {
        format!("{base}-USDT")
    };
    let ct_val = if venue == Venue::OkxSwap {
        okx_ct_val(h, &inst).await?
    } else {
        1.0
    };
    let source = Backward {
        venue,
        limit: LIMIT,
        max_us: i64::MAX,
        // type=2 pages by time (records before a millisecond), type=1 by trade id. Ids
        // continue a chunk, so a millisecond with more than 100 trades is not cut.
        path: |_, end_us: i64, before: Option<&str>, _| {
            let (kind, after) = match before {
                Some(id) => (1, id.to_string()),
                None => (2, ((end_us + MS - 1) / MS).to_string()),
            };
            format!("/api/v5/market/history-trades?instId={inst}&type={kind}&after={after}&limit={LIMIT}")
        },
        parse: |j: &Value| parse_okx(j, ct_val),
    };
    let (trades, cut) = source.read(h, from_us, to_us).await?;
    Ok((inst, trades, cut))
}

// ---------------------------------------------------------------- Bitget

pub(crate) fn parse_bitget(j: &Value) -> Result<Vec<HistTrade>, HistoryError> {
    match j.get("code").and_then(Value::as_str) {
        Some("00000") => {}
        Some("40034") | Some("40309") | Some("40019") => return Err(HistoryError::NoSymbol),
        _ => {
            return Err(HistoryError::Venue(
                j.to_string().chars().take(160).collect(),
            ))
        }
    }
    let Some(arr) = j.get("data").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    arr.iter()
        .map(|r| {
            let trade = || {
                Some(HistTrade {
                    ts_us: int(r.get("ts")?)? * MS,
                    price: num(r.get("price")?)?,
                    qty: num(r.get("size")?)?,
                    side: side_of(r.get("side")?.as_str()?)?,
                    id: id_str(r.get("tradeId")?),
                })
            };
            row("bitget", trade(), r)
        })
        .collect()
}

pub(crate) async fn bitget(
    h: &mut History,
    venue: Venue,
    base: &str,
    from_us: i64,
    to_us: i64,
) -> Read {
    const LIMIT: usize = 1000;
    let symbol = format!("{base}USDT");
    let market = if venue == Venue::BitgetFutures {
        format!("mix/market/fills-history?symbol={symbol}&productType=USDT-FUTURES")
    } else {
        format!("spot/market/fills-history?symbol={symbol}")
    };
    let source = Backward {
        venue,
        limit: LIMIT,
        // "startTime and endTime interval cannot be greater than 7 days"
        max_us: 7 * 86_400_000_000,
        path: |start_us: i64, end_us: i64, before: Option<&str>, _| {
            let (start, end) = ms_span(start_us, end_us - 1);
            let before = before
                .map(|id| format!("&idLessThan={id}"))
                .unwrap_or_default();
            format!("/api/v2/{market}&startTime={start}&endTime={end}&limit={LIMIT}{before}")
        },
        parse: parse_bitget,
    };
    let (trades, cut) = source.read(h, from_us, to_us).await?;
    Ok((symbol, trades, cut))
}

// ---------------------------------------------------------------- Kraken

/// Kraken asset names that differ from the common ticker.
fn kraken_base(base: &str) -> &str {
    match base {
        "BTC" => "XBT",
        "DOGE" => "XDG",
        b => b,
    }
}

pub(crate) fn parse_kraken(j: &Value) -> Result<(Vec<HistTrade>, Option<String>), HistoryError> {
    if let Some(errs) = j.get("error").and_then(Value::as_array) {
        if let Some(e) = errs.iter().filter_map(Value::as_str).next() {
            return Err(if e.contains("Unknown asset pair") {
                HistoryError::NoSymbol
            } else {
                HistoryError::Venue(e.to_string())
            });
        }
    }
    let res = j
        .get("result")
        .and_then(Value::as_object)
        .ok_or_else(|| HistoryError::Decode("kraken: result".into()))?;
    let last = res.get("last").map(id_str);
    let rows = res
        .iter()
        .find(|(k, _)| k.as_str() != "last")
        .and_then(|(_, v)| v.as_array());
    let trades = rows
        .into_iter()
        .flatten()
        .map(|r| {
            let trade = || {
                let ts_us = (num(r.get(2)?)? * 1e6).round() as i64;
                Some(HistTrade {
                    ts_us,
                    price: num(r.get(0)?)?,
                    qty: num(r.get(1)?)?,
                    side: side_of(r.get(3)?.as_str()?)?,
                    id: r
                        .get(6)
                        .map(id_str)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| format!("t{ts_us}")),
                })
            };
            row("kraken", trade(), r)
        })
        .collect::<Result<_, _>>()?;
    Ok((trades, last))
}

pub(crate) async fn kraken(h: &mut History, base: &str, from_us: i64, to_us: i64) -> Read {
    // 500 trades gzip to about 9 KB: one page per fresh connection stays well under
    // the ~20 KB after which some networks freeze a connection to api.kraken.com.
    const COUNT: usize = 500;
    let kb = kraken_base(base);
    for quote in ["USD", "USDT"] {
        let pair = format!("{kb}{quote}");
        let mut out = Vec::new();
        let mut since = (from_us * 1_000).to_string();
        let mut first = true;
        loop {
            if !h.take() {
                let cut = out
                    .iter()
                    .map(|t: &HistTrade| t.ts_us)
                    .max()
                    .unwrap_or(from_us);
                return Ok((pair, out, Some(cut)));
            }
            let path = format!("/0/public/Trades?pair={pair}&since={since}&count={COUNT}");
            let (page, last) = match parse_kraken(&h.get(Venue::KrakenSpot, &path).await?) {
                Err(HistoryError::NoSymbol) if first => break,
                r => r?,
            };
            first = false;
            let n = page.len();
            let past = page.last().is_some_and(|t| t.ts_us > to_us);
            out.extend(page);
            match last {
                Some(l) if n == COUNT && !past && l != since => since = l,
                _ => return Ok((pair, out, None)),
            }
        }
    }
    Err(HistoryError::NoSymbol)
}

// ---------------------------------------------------------------- Bitfinex

pub(crate) fn parse_bitfinex(j: &Value) -> Result<Vec<HistTrade>, HistoryError> {
    let arr = j
        .as_array()
        .ok_or_else(|| HistoryError::Decode("bitfinex: not an array".into()))?;
    if arr.first().and_then(Value::as_str) == Some("error") {
        return Err(HistoryError::Venue(j.to_string()));
    }
    arr.iter()
        .map(|r| {
            let trade = || {
                let amount = num(r.get(2)?)?;
                Some(HistTrade {
                    ts_us: int(r.get(1)?)? * MS,
                    price: num(r.get(3)?)?,
                    qty: amount.abs(),
                    side: if amount < 0.0 { Side::Sell } else { Side::Buy },
                    id: id_str(r.get(0)?),
                })
            };
            row("bitfinex", trade(), r)
        })
        .collect()
}

fn bitfinex_symbol(base: &str, quote: &str) -> String {
    if base.len() == 3 {
        format!("t{base}{quote}")
    } else {
        format!("t{base}:{quote}")
    }
}

/// Bitfinex answers [] for an unknown pair, so an empty tape here can also mean "no market".
pub(crate) async fn bitfinex(h: &mut History, base: &str, from_us: i64, to_us: i64) -> Read {
    const LIMIT: usize = 5000;
    let mut first_symbol = None;
    for quote in ["USD", "UST"] {
        let symbol = bitfinex_symbol(base, quote);
        first_symbol.get_or_insert_with(|| symbol.clone());
        let mut out = Vec::new();
        let mut start = from_us / MS;
        loop {
            if !h.take() {
                let cut = out
                    .iter()
                    .map(|t: &HistTrade| t.ts_us)
                    .max()
                    .unwrap_or(from_us);
                return Ok((symbol, out, Some(cut)));
            }
            let path = format!(
                "/v2/trades/{symbol}/hist?start={start}&end={}&limit={LIMIT}&sort=1",
                to_us / MS
            );
            let page = parse_bitfinex(&h.get(Venue::BitfinexSpot, &path).await?)?;
            let n = page.len();
            let last_ms = page.last().map(|t| t.ts_us / MS);
            out.extend(page);
            match last_ms {
                Some(l) if n == LIMIT && l > start => start = l,
                _ => break,
            }
        }
        if !out.is_empty() {
            return Ok((symbol, out, None));
        }
    }
    Ok((first_symbol.unwrap_or_default(), Vec::new(), None))
}

// ---------------------------------------------------------------- Gate

/// An error of Gate is an object with a label.
fn gate_ok(j: &Value) -> Result<&Value, HistoryError> {
    match j.get("label").and_then(Value::as_str) {
        None => Ok(j),
        Some("INVALID_CURRENCY_PAIR" | "INVALID_CURRENCY" | "CONTRACT_NOT_FOUND") => {
            Err(HistoryError::NoSymbol)
        }
        Some(_) => Err(HistoryError::Venue(
            j.to_string().chars().take(160).collect(),
        )),
    }
}

/// `create_time_ms` is in milliseconds on spot and in seconds on futures, both with a
/// fraction. The size of the number tells which.
fn gate_time_us(v: &Value) -> Option<i64> {
    let time = num(v).filter(|t| *t > 0.0)?;
    let scale = if time > 1e11 { 1e3 } else { 1e6 };
    Some((time * scale).round() as i64)
}

/// Spot rows have a side and an amount in coins. Futures rows have a size in contracts,
/// negative when the taker sold.
pub(crate) fn parse_gate(j: &Value, contract: Option<f64>) -> Result<Vec<HistTrade>, HistoryError> {
    let arr = gate_ok(j)?
        .as_array()
        .ok_or_else(|| HistoryError::Decode("gate: not an array".into()))?;
    arr.iter()
        .map(|r| {
            let trade = || {
                let (qty, side) = match contract {
                    Some(coins) => {
                        let size = num(r.get("size")?)?;
                        let side = if size < 0.0 { Side::Sell } else { Side::Buy };
                        (size.abs() * coins, side)
                    }
                    None => (num(r.get("amount")?)?, side_of(r.get("side")?.as_str()?)?),
                };
                Some(HistTrade {
                    ts_us: gate_time_us(r.get("create_time_ms")?)?,
                    price: num(r.get("price")?)?,
                    qty,
                    side,
                    id: id_str(r.get("id")?),
                })
            };
            row("gate", trade(), r)
        })
        .collect()
}

/// Coins in one contract. Gate answers for delisted contracts too.
async fn gate_contract(h: &mut History, name: &str) -> Result<f64, HistoryError> {
    if let Some(v) = h.ct_val.get(name) {
        return Ok(*v);
    }
    h.take();
    let path = format!("/api/v4/futures/usdt/contracts/{name}");
    let j = h.get(Venue::GateFutures, &path).await?;
    let v = gate_ok(&j)?
        .get("quanto_multiplier")
        .and_then(num)
        .filter(|v| *v > 0.0)
        .ok_or_else(|| HistoryError::Decode(format!("gate: no multiplier of {name}")))?;
    h.ct_val.insert(name.to_string(), v);
    Ok(v)
}

pub(crate) async fn gate(
    h: &mut History,
    venue: Venue,
    base: &str,
    from_us: i64,
    to_us: i64,
) -> Read {
    const LIMIT: usize = 1000;
    const SEC: i64 = 1_000_000;
    let symbol = format!("{base}_USDT");
    let contract = if venue == Venue::GateFutures {
        Some(gate_contract(h, &symbol).await?)
    } else {
        None
    };
    let source = Backward {
        venue,
        limit: LIMIT,
        max_us: i64::MAX,
        // The range is in whole seconds, its end is not in it. A trade that comes while
        // the pages are read moves older ones to the next page: twice, but never lost.
        path: |start_us: i64, end_us: i64, _: Option<&str>, pages: usize| {
            let (from, to) = (start_us / SEC, (end_us + SEC - 1) / SEC);
            let range = format!("from={from}&to={to}&limit={LIMIT}");
            if contract.is_some() {
                let offset = pages * LIMIT;
                format!("/api/v4/futures/usdt/trades?contract={symbol}&{range}&offset={offset}")
            } else {
                let page = pages + 1;
                format!("/api/v4/spot/trades?currency_pair={symbol}&{range}&page={page}")
            }
        },
        parse: |j: &Value| parse_gate(j, contract),
    };
    let (trades, cut) = source.read(h, from_us, to_us).await?;
    Ok((symbol, trades, cut))
}

// ---------------------------------------------------------------- market lists

/// None for a venue whose list is not read.
pub(crate) fn market_list_path(venue: Venue) -> Option<&'static str> {
    Some(match venue {
        Venue::BinanceSpot => "/api/v3/ticker/price",
        Venue::OkxSpot => "/api/v5/public/instruments?instType=SPOT",
        Venue::OkxSwap => "/api/v5/public/instruments?instType=SWAP",
        Venue::BitgetSpot => "/api/v2/spot/public/symbols",
        Venue::BitgetFutures => "/api/v2/mix/market/contracts?productType=USDT-FUTURES",
        // info=fees keeps the answer near 6 KB gzip; it carries the pair keys only.
        Venue::KrakenSpot => "/0/public/AssetPairs?info=fees",
        Venue::BitfinexSpot => "/v2/conf/pub:list:pair:exchange",
        Venue::GateSpot | Venue::GateFutures => return None,
    })
}

/// Market names as [market_names] spells them; None when the answer has another shape.
pub(crate) fn parse_market_list(venue: Venue, j: &Value) -> Option<HashSet<String>> {
    let field = |rows: &Vec<Value>, key: &str| -> HashSet<String> {
        rows.iter()
            .filter_map(|r| r.get(key)?.as_str().map(str::to_string))
            .collect()
    };
    let set = match venue {
        Venue::BinanceSpot => field(j.as_array()?, "symbol"),
        Venue::OkxSpot | Venue::OkxSwap => field(j.get("data")?.as_array()?, "instId"),
        Venue::BitgetSpot | Venue::BitgetFutures => field(j.get("data")?.as_array()?, "symbol"),
        Venue::KrakenSpot => {
            let mut s = HashSet::new();
            for k in j.get("result")?.as_object()?.keys() {
                // Legacy keys carry X/Z class prefixes: XETHZUSD is traded as ETHUSD.
                let b = k.as_bytes();
                if k.len() == 8 && b[0] == b'X' && b[4] == b'Z' {
                    s.insert(format!("{}{}", &k[1..4], &k[5..]));
                }
                s.insert(k.clone());
            }
            s
        }
        Venue::BitfinexSpot => j
            .as_array()?
            .first()?
            .as_array()?
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        Venue::GateSpot | Venue::GateFutures => return None,
    };
    (!set.is_empty()).then_some(set)
}

/// Every market name the venue code may read for `base`.
pub(crate) fn market_names(venue: Venue, base: &str) -> Vec<String> {
    match venue {
        Venue::BinanceSpot | Venue::BitgetSpot | Venue::BitgetFutures => {
            vec![format!("{base}USDT")]
        }
        Venue::OkxSpot => vec![format!("{base}-USDT")],
        Venue::OkxSwap => vec![format!("{base}-USDT-SWAP")],
        Venue::KrakenSpot => {
            let kb = kraken_base(base);
            vec![format!("{kb}USD"), format!("{kb}USDT")]
        }
        Venue::BitfinexSpot => ["USD", "UST"]
            .iter()
            .map(|q| bitfinex_symbol(base, q)[1..].to_string())
            .collect(),
        Venue::GateSpot | Venue::GateFutures => vec![format!("{base}_USDT")],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn binance_page_and_errors() {
        let j = json!([{"a":1710655329,"p":"4480.29","q":"0.1578","f":1,"l":1,"T":1758471406975i64,"m":true,"M":true},
                       {"a":1710655330,"p":"4480.30","q":"2","f":2,"l":2,"T":1758471406976i64,"m":false,"M":true}]);
        let p = parse_binance(&j).unwrap();
        assert_eq!(p.len(), 2);
        assert_eq!(p[0].1.ts_us, 1_758_471_406_975_000);
        assert_eq!(p[0].1.side, Side::Sell);
        assert_eq!(p[1].1.side, Side::Buy);
        assert_eq!(p[1].0, 1710655330);
        assert!(matches!(
            parse_binance(&json!({"code":-1121,"msg":"Invalid symbol."})),
            Err(HistoryError::NoSymbol)
        ));
        assert!(rate_limited(
            Venue::BinanceSpot,
            &json!({"code":-1003,"msg":"Too much request weight used"})
        ));
    }

    #[test]
    fn okx_page_scales_contracts() {
        let j = json!({"code":"0","data":[{"instId":"ETH-USDT-SWAP","tradeId":"4527309117","px":"1806.51","sz":"2.4","side":"sell","ts":"1794759468939","source":"0"}],"msg":""});
        let p = parse_okx(&j, 0.1).unwrap();
        assert_eq!(p[0].ts_us, 1_794_759_468_939_000);
        assert!((p[0].qty - 0.24).abs() < 1e-12);
        assert_eq!(p[0].side, Side::Sell);
        assert!(matches!(
            parse_okx(&json!({"code":"51001","data":[],"msg":"x"}), 1.0),
            Err(HistoryError::NoSymbol)
        ));
        assert!(rate_limited(
            Venue::OkxSpot,
            &json!({"code":"50011","data":[],"msg":"Too Many Requests"})
        ));
    }

    #[test]
    fn bitget_page_and_errors() {
        let j = json!({"code":"00000","msg":"success","requestTime":1,"data":[{"symbol":"ETHUSDT","tradeId":"1505910945206779940","side":"Buy","price":"1813.87","size":"2.0693","ts":"1794763068486"}]});
        let p = parse_bitget(&j).unwrap();
        assert_eq!(p[0].side, Side::Buy);
        assert_eq!(p[0].id, "1505910945206779940");
        assert!((p[0].qty - 2.0693).abs() < 1e-12);
        assert!(matches!(
            parse_bitget(&json!({"code":"40034","msg":"Parameter X does not exist","data":null})),
            Err(HistoryError::NoSymbol)
        ));
    }

    #[test]
    fn kraken_page_and_errors() {
        let j = json!({"error":[],"result":{"XETHZUSD":[["1806.18000","0.00471523",1794759475.2229123,"b","l","",69363299],["1806.52000","0.01193397",1794759478.8544157,"s","l","",69363300]],"last":"1794759478854415720"}});
        let (p, last) = parse_kraken(&j).unwrap();
        assert_eq!(p.len(), 2);
        assert_eq!(p[0].ts_us, 1_794_759_475_222_912);
        assert_eq!(p[1].side, Side::Sell);
        assert_eq!(p[0].id, "69363299");
        assert_eq!(last.as_deref(), Some("1794759478854415720"));
        assert!(matches!(
            parse_kraken(&json!({"error":["EQuery:Unknown asset pair"]})),
            Err(HistoryError::NoSymbol)
        ));
        assert!(rate_limited(
            Venue::KrakenSpot,
            &json!({"error":["EGeneral:Too many requests"]})
        ));
    }

    #[test]
    fn bitget_span_never_empty() {
        assert_eq!(ms_span(5_000, 5_999), (5, 6));
        assert_eq!(ms_span(5_000, 9_000), (5, 9));
    }

    #[test]
    fn bitfinex_page_and_symbols() {
        let p = parse_bitfinex(&json!([
            [2012163070i64, 1794759482764i64, -0.00733969, 1807.2],
            [2012163071i64, 1794759482796i64, 0.002, 1807.1]
        ]))
        .unwrap();
        assert_eq!(p[0].side, Side::Sell);
        assert!((p[0].qty - 0.00733969).abs() < 1e-12);
        assert_eq!(p[1].side, Side::Buy);
        assert_eq!(bitfinex_symbol("ETH", "USD"), "tETHUSD");
        assert_eq!(bitfinex_symbol("PEPE", "USD"), "tPEPE:USD");
        assert!(rate_limited(
            Venue::BitfinexSpot,
            &json!(["error", 11010, "ratelimit: error"])
        ));
    }

    #[test]
    fn gate_pages_and_errors() {
        let spot = json!([{"id":"245222882","create_time":"1798290707","create_time_ms":"1798290707621.076000","currency_pair":"BTC_USDT","side":"sell","amount":"0.000061","price":"49401.8","sequence_id":"245222882"}]);
        let p = parse_gate(&spot, None).unwrap();
        assert_eq!(p[0].ts_us, 1_798_290_707_621_076);
        assert_eq!((p[0].side, p[0].qty), (Side::Sell, 0.000061));
        assert_eq!(p[0].id, "245222882");

        // With the header for decimals a size is a string, without it a number.
        let futures = json!([
            {"id":9140598,"contract":"ARIA_USDT","create_time":1798290551.946,"create_time_ms":1798290551.946,"size":"-1.3","price":"0.1582"},
            {"id":958793983,"contract":"BTC_USDT","create_time":1798290569.442,"create_time_ms":1798290569.442,"size":10,"price":"49339.8"}
        ]);
        let p = parse_gate(&futures, Some(10.0)).unwrap();
        assert_eq!(p[0].ts_us, 1_798_290_551_946_000);
        assert_eq!((p[0].side, p[0].qty), (Side::Sell, 13.0));
        assert_eq!((p[1].side, p[1].qty), (Side::Buy, 100.0));
        assert_eq!(p[1].id, "958793983");

        for label in ["INVALID_CURRENCY_PAIR", "CONTRACT_NOT_FOUND"] {
            assert!(matches!(
                parse_gate(&json!({"label": label, "message": "x"}), None),
                Err(HistoryError::NoSymbol)
            ));
        }
        assert!(matches!(
            parse_gate(
                &json!({"label": "INVALID_PARAM_VALUE", "message": "x"}),
                None
            ),
            Err(HistoryError::Venue(_))
        ));
        assert!(rate_limited(
            Venue::GateSpot,
            &json!({"label": "TOO_MANY_REQUESTS", "message": "Request Rate limit Exceeded"})
        ));
    }

    #[test]
    fn market_lists_parse_and_match() {
        let kr = json!({"error": [], "result": {"XETHZUSD": {}, "XDGUSD": {}, "0GUSD": {}, "ETHUSDT": {}}});
        let s = parse_market_list(Venue::KrakenSpot, &kr).unwrap();
        for n in ["ETHUSD", "XETHZUSD", "XDGUSD", "0GUSD", "ETHUSDT"] {
            assert!(s.contains(n), "{n}");
        }
        assert!(market_names(Venue::KrakenSpot, "DOGE").contains(&"XDGUSD".to_string()));
        let bf = json!([["BTCUSD", "AAVE:USD", "ETHUST"]]);
        let s = parse_market_list(Venue::BitfinexSpot, &bf).unwrap();
        assert!(market_names(Venue::BitfinexSpot, "AAVE")
            .iter()
            .any(|m| s.contains(m)));
        assert!(market_names(Venue::BitfinexSpot, "ETH")
            .iter()
            .any(|m| s.contains(m)));
        assert!(!market_names(Venue::BitfinexSpot, "SOL")
            .iter()
            .any(|m| s.contains(m)));
        let okx = json!({"code": "0", "data": [{"instId": "ETH-USDT-SWAP"}]});
        let s = parse_market_list(Venue::OkxSwap, &okx).unwrap();
        assert!(s.contains(&market_names(Venue::OkxSwap, "ETH")[0]));
        let bn = json!([{"symbol": "ETHUSDT", "price": "1"}]);
        let s = parse_market_list(Venue::BinanceSpot, &bn).unwrap();
        assert!(s.contains(&market_names(Venue::BinanceSpot, "ETH")[0]));
        // An error answer is not a list: the caller then tries every base.
        assert!(
            parse_market_list(Venue::BitgetSpot, &json!({"code": "40001", "msg": "x"})).is_none()
        );
        assert!(parse_market_list(Venue::BinanceSpot, &json!([])).is_none());
    }
}
