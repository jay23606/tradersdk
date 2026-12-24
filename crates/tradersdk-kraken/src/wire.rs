//! The rows of Kraken's answers and how they read as the types of the SDK.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;

use crate::config::NAME;
use crate::num::{dec, dec_opt, rfc3339_us, seconds_us};

pub(crate) fn invalid(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, what.to_string())
}

/// Read a row from JSON text, keeping the digits of its numbers.
pub(crate) fn row<T: serde::de::DeserializeOwned>(raw: &RawValue) -> ExchangeResult<T> {
    serde_json::from_str(raw.get()).map_err(invalid)
}

/// An asset as the SDK names it: `XXBT`, `XBT` and `BTC` are one.
pub(crate) fn asset_name(name: &str) -> String {
    let (name, suffix) = name
        .split_once('.')
        .map_or((name, None), |(a, b)| (a, Some(b)));
    let name = match name {
        "XXBT" | "XBT" => "BTC",
        "XXDG" | "XDG" => "DOGE",
        "XETH" => "ETH",
        "XLTC" => "LTC",
        "XXRP" => "XRP",
        "XXLM" => "XLM",
        "XXMR" => "XMR",
        "XZEC" => "ZEC",
        "XETC" => "ETC",
        "XMLN" => "MLN",
        "XREP" => "REP",
        "ZUSD" => "USD",
        "ZEUR" => "EUR",
        "ZGBP" => "GBP",
        "ZCAD" => "CAD",
        "ZJPY" => "JPY",
        "ZAUD" => "AUD",
        "ZCHF" => "CHF",
        other => other,
    };
    match suffix {
        Some(suffix) => format!("{name}.{suffix}"),
        None => name.to_string(),
    }
}

/// The short name of a pair for its internal key, such as `XBTUSD` for `XXBTZUSD`.
fn short_pair(key: &str) -> Option<String> {
    let bytes = key.as_bytes();
    let marked = |i: usize| matches!(bytes[i], b'X' | b'Z');
    (key.is_ascii() && bytes.len() == 8 && marked(0) && marked(4))
        .then(|| format!("{}{}", &key[1..4], &key[5..8]))
}

/// The instrument of a pair however Kraken wrote it.
pub(crate) fn pair_of<'a>(book: &'a InstrumentBook, pair: &str) -> Option<&'a Instrument> {
    let short = short_pair(pair);
    let found = book.all().iter().find(|instrument| {
        instrument.native == pair
            || instrument.native_id.as_deref() == Some(pair)
            || (short.is_some() && instrument.native_id == short)
    });
    found.map(|instrument| &**instrument)
}

#[derive(Deserialize)]
struct AssetPair {
    base: String,
    quote: String,
    altname: String,
    #[serde(default)]
    aclass_base: String,
    lot_decimals: u32,
    #[serde(default, deserialize_with = "dec_opt")]
    ordermin: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    costmin: Option<Decimal>,
    #[serde(deserialize_with = "dec")]
    tick_size: Decimal,
    #[serde(default)]
    status: String,
    #[serde(default)]
    leverage_buy: Vec<u32>,
}

/// The spot instrument of a row, or none for a pair this adapter does not cover.
pub(crate) fn pair_instrument(name: &str, raw: &RawValue) -> ExchangeResult<Option<Instrument>> {
    let pair: AssetPair = row(raw)?;
    if !matches!(pair.aclass_base.as_str(), "" | "currency") {
        return Ok(None);
    }
    let step = Decimal::try_new(1, pair.lot_decimals).map_err(invalid)?;
    let mut instrument = Instrument::spot(name, &pair.base, &pair.quote)
        .with_sizes(step, pair.ordermin, None)
        .with_tick(pair.tick_size);
    instrument.native_id = Some(pair.altname);
    instrument.min_notional = pair.costmin;
    instrument.max_leverage = pair.leverage_buy.iter().copied().max();
    instrument.active = matches!(
        pair.status.as_str(),
        "" | "online" | "post_only" | "limit_only"
    );
    Ok(Some(instrument))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
    symbol: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(deserialize_with = "dec")]
    tick_size: Decimal,
    tradeable: bool,
    #[serde(default)]
    suspended: bool,
    base: String,
    quote: String,
    contract_value_trade_precision: i32,
    #[serde(default)]
    margin_levels: Vec<MarginLevel>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarginLevel {
    #[serde(deserialize_with = "dec")]
    initial_margin: Decimal,
}

#[derive(Deserialize)]
pub(crate) struct Contracts {
    pub instruments: Vec<Box<RawValue>>,
}

/// The perpetual instrument of a row, or none for a dated or inverse contract.
pub(crate) fn contract_instrument(raw: &RawValue) -> ExchangeResult<Option<Instrument>> {
    let contract: Contract = row(raw)?;
    if contract.kind != "flexible_futures" || !contract.symbol.starts_with("PF_") {
        return Ok(None);
    }
    // A negative precision means lots of tens or thousands of coins.
    let precision = contract.contract_value_trade_precision;
    let step = match u32::try_from(precision) {
        Ok(places) => Decimal::try_new(1, places).map_err(invalid)?,
        Err(_) => Decimal::from(
            10_i64
                .checked_pow(precision.unsigned_abs())
                .ok_or_else(|| invalid("a lot size out of range"))?,
        ),
    };
    let (base, quote) = (asset_name(&contract.base), asset_name(&contract.quote));
    let mut instrument = Instrument::perp(contract.symbol, &base, &quote, &quote)
        .with_sizes(step, Some(step), None)
        .with_tick(contract.tick_size);
    instrument.max_leverage = contract
        .margin_levels
        .first()
        .filter(|level| level.initial_margin > Decimal::ZERO)
        .and_then(|level| {
            (Decimal::ONE / level.initial_margin)
                .trunc()
                .try_into()
                .ok()
        });
    instrument.active = contract.tradeable && !contract.suspended;
    Ok(Some(instrument))
}

/// A row of the spot ticker: each field is a list, the value of interest first.
#[derive(Deserialize)]
pub(crate) struct SpotTicker {
    a: Vec<Box<RawValue>>,
    b: Vec<Box<RawValue>>,
    c: Vec<Box<RawValue>>,
    v: Vec<Box<RawValue>>,
    p: Vec<Box<RawValue>>,
    h: Vec<Box<RawValue>>,
    l: Vec<Box<RawValue>>,
}

pub(crate) fn number(raw: &RawValue) -> Option<Decimal> {
    tradersdk_core::num::parse_decimal(raw.get().trim_matches('"'))
}

pub(crate) fn must(raw: Option<&RawValue>) -> ExchangeResult<Decimal> {
    raw.and_then(number)
        .ok_or_else(|| invalid("a row without a number it has to have"))
}

impl SpotTicker {
    pub fn ticker(&self, symbol: String) -> Ticker {
        let at = |list: &[Box<RawValue>], i: usize| list.get(i).and_then(|raw| number(raw));
        // Index 1 is the last 24 hours, index 0 is today.
        let volume = at(&self.v, 1);
        Ticker {
            symbol,
            last: at(&self.c, 0),
            bid: at(&self.b, 0),
            ask: at(&self.a, 0),
            high_24h: at(&self.h, 1),
            low_24h: at(&self.l, 1),
            volume_24h: volume,
            turnover_24h: volume
                .zip(at(&self.p, 1))
                .and_then(|(volume, price)| volume.checked_mul(price)),
            ..Ticker::default()
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContractTicker {
    #[serde(default, deserialize_with = "dec_opt")]
    last: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    bid: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    ask: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    index_price: Option<Decimal>,
    #[serde(default, rename = "high24h", deserialize_with = "dec_opt")]
    high_24h: Option<Decimal>,
    #[serde(default, rename = "low24h", deserialize_with = "dec_opt")]
    low_24h: Option<Decimal>,
    #[serde(default, rename = "open24h", deserialize_with = "dec_opt")]
    open_24h: Option<Decimal>,
    #[serde(default, rename = "vol24h", deserialize_with = "dec_opt")]
    volume_24h: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    volume_quote: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    pub open_interest: Option<Decimal>,
    /// The rate as a share of the price. `fundingRate` is in the currency of
    /// the contract instead.
    #[serde(default, deserialize_with = "dec_opt")]
    pub relative_funding_rate: Option<Decimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContractTickerAnswer {
    pub ticker: ContractTicker,
    #[serde(default)]
    server_time: String,
}

impl ContractTickerAnswer {
    pub fn ts_us(&self) -> Option<i64> {
        rfc3339_us(&self.server_time)
    }

    pub fn ticker(&self, symbol: String) -> Ticker {
        let row = &self.ticker;
        Ticker {
            symbol,
            last: row.last,
            bid: row.bid,
            ask: row.ask,
            mark: row.mark_price,
            index: row.index_price,
            high_24h: row.high_24h,
            low_24h: row.low_24h,
            open_24h: row.open_24h,
            volume_24h: row.volume_24h,
            turnover_24h: row.volume_quote,
            ts_us: self.ts_us(),
        }
    }
}

type Level = (Box<RawValue>, Box<RawValue>);

/// A spot level carries its time as a third value.
type TimedLevel = (Box<RawValue>, Box<RawValue>, serde::de::IgnoredAny);

#[derive(Deserialize)]
pub(crate) struct SpotDepth {
    bids: Vec<TimedLevel>,
    asks: Vec<TimedLevel>,
}

#[derive(Deserialize)]
pub(crate) struct ContractDepth {
    #[serde(rename = "orderBook")]
    pub book: ContractLevels,
    #[serde(default, rename = "serverTime")]
    pub server_time: String,
}

#[derive(Deserialize)]
pub(crate) struct ContractLevels {
    bids: Vec<Level>,
    asks: Vec<Level>,
}

fn levels<'a>(
    rows: impl Iterator<Item = (&'a RawValue, &'a RawValue)>,
) -> ExchangeResult<Vec<BookLevel>> {
    rows.map(|(price, quantity)| {
        number(price)
            .zip(number(quantity))
            .map(|(price, quantity)| BookLevel { price, quantity })
            .ok_or_else(|| invalid("a book level that is not two numbers"))
    })
    .collect()
}

/// A book with the best price of each side first, cut to `depth`.
fn book(
    symbol: String,
    mut bids: Vec<BookLevel>,
    mut asks: Vec<BookLevel>,
    depth: u32,
    ts_us: Option<i64>,
) -> OrderBook {
    bids.sort_by_key(|level| std::cmp::Reverse(level.price));
    asks.sort_by_key(|level| level.price);
    bids.truncate(depth as usize);
    asks.truncate(depth as usize);
    OrderBook {
        symbol,
        bids,
        asks,
        sequence: None,
        ts_us,
    }
}

impl SpotDepth {
    pub fn book(&self, symbol: String, depth: u32) -> ExchangeResult<OrderBook> {
        let side = |rows: &[TimedLevel]| levels(rows.iter().map(|row| (&*row.0, &*row.1)));
        Ok(book(
            symbol,
            side(&self.bids)?,
            side(&self.asks)?,
            depth,
            None,
        ))
    }
}

impl ContractDepth {
    pub fn book(&self, symbol: String, depth: u32) -> ExchangeResult<OrderBook> {
        let side = |rows: &[Level]| levels(rows.iter().map(|row| (&*row.0, &*row.1)));
        Ok(book(
            symbol,
            side(&self.book.bids)?,
            side(&self.book.asks)?,
            depth,
            rfc3339_us(&self.server_time),
        ))
    }
}

/// An answer that maps the pair to its rows, next to a cursor.
pub(crate) type ByPair = BTreeMap<String, Box<RawValue>>;

/// The rows of the pair in an answer of `OHLC` or `Trades`.
pub(crate) fn pair_rows(answer: &ByPair) -> ExchangeResult<Vec<Vec<Box<RawValue>>>> {
    let rows = answer.iter().find(|(key, _)| *key != "last");
    row(rows.ok_or_else(|| invalid("an answer without the pair"))?.1)
}

fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "b" | "buy" => Ok(OrderSide::Buy),
        "s" | "sell" => Ok(OrderSide::Sell),
        other => Err(invalid(format!("a side of {other}"))),
    }
}

/// `[price, volume, time, side, type, misc, id]`.
pub(crate) fn spot_trade(symbol: &str, fields: &[Box<RawValue>]) -> ExchangeResult<PublicTrade> {
    let text = |i: usize| fields.get(i).map_or("", |raw| raw.get().trim_matches('"'));
    Ok(PublicTrade {
        id: fields.get(6).map(|raw| raw.get().to_string()),
        symbol: symbol.to_string(),
        price: must(fields.first().map(|raw| &**raw))?,
        quantity: must(fields.get(1).map(|raw| &**raw))?,
        side: side(text(3))?,
        ts_us: seconds_us(must(fields.get(2).map(|raw| &**raw))?)
            .ok_or_else(|| invalid("a trade without time"))?,
    })
}

#[derive(Deserialize)]
pub(crate) struct ContractTrades {
    pub history: Vec<ContractTrade>,
}

#[derive(Deserialize)]
pub(crate) struct ContractTrade {
    time: String,
    #[serde(deserialize_with = "dec")]
    price: Decimal,
    #[serde(deserialize_with = "dec")]
    size: Decimal,
    #[serde(default)]
    side: String,
    #[serde(default)]
    uid: Option<String>,
}

impl ContractTrade {
    pub fn trade(&self, symbol: &str) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: self.uid.clone(),
            symbol: symbol.to_string(),
            price: self.price,
            quantity: self.size,
            side: side(&self.side)?,
            ts_us: rfc3339_us(&self.time).ok_or_else(|| invalid("a trade without time"))?,
        })
    }
}

/// The status of an order from the words of the spot API and the WebSockets.
pub(crate) fn order_status(raw: &str, filled: Decimal) -> OrderStatus {
    let part = |status| match filled > Decimal::ZERO {
        true => OrderStatus::PartiallyFilled,
        false => status,
    };
    match raw {
        "pending" | "pending_new" => OrderStatus::Pending,
        "open" | "new" => part(OrderStatus::New),
        "partially_filled" => OrderStatus::PartiallyFilled,
        "closed" | "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Cancelled,
        "expired" => OrderStatus::Expired,
        "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

pub(crate) fn order_type(raw: &str) -> Option<OrderType> {
    Some(match raw {
        "market" | "settle-position" => OrderType::Market,
        "limit" | "iceberg" => OrderType::Limit,
        "stop-loss" => OrderType::StopMarket,
        "stop-loss-limit" => OrderType::StopLimit,
        "take-profit" => OrderType::TakeProfitMarket,
        "take-profit-limit" => OrderType::TakeProfitLimit,
        "trailing-stop" | "trailing-stop-limit" => OrderType::TrailingStop,
        _ => return None,
    })
}

/// Whether the price of an order of this type is the price that triggers it.
pub(crate) fn is_triggered(kind: Option<OrderType>) -> bool {
    !matches!(kind, None | Some(OrderType::Market | OrderType::Limit))
}

/// Zero is how Kraken writes that there is no such price.
pub(crate) fn set(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

#[derive(Deserialize)]
pub(crate) struct OrderDescription {
    pub pair: String,
    #[serde(rename = "type")]
    side: String,
    ordertype: String,
    #[serde(default, deserialize_with = "dec_opt")]
    price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    price2: Option<Decimal>,
}

/// An order of `OpenOrders`, `ClosedOrders` or `QueryOrders`.
#[derive(Deserialize)]
pub(crate) struct OrderRow {
    status: String,
    pub descr: OrderDescription,
    #[serde(default)]
    pub cl_ord_id: Option<String>,
    #[serde(default, deserialize_with = "dec_opt")]
    opentm: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    closetm: Option<Decimal>,
    #[serde(deserialize_with = "dec")]
    vol: Decimal,
    #[serde(default, deserialize_with = "dec_opt")]
    vol_exec: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    oflags: String,
    #[serde(default)]
    time_in_force: Option<String>,
    #[serde(default)]
    reduce_only: bool,
    #[serde(default)]
    reason: Option<String>,
}

impl OrderRow {
    pub fn closed_us(&self) -> Option<i64> {
        self.closetm.and_then(seconds_us)
    }

    pub fn order(&self, order_id: &str, instrument: &Instrument) -> ExchangeResult<Order> {
        let filled = self.vol_exec.unwrap_or_default();
        let mut raw = self.status.clone();
        if let Some(reason) = self.reason.as_deref().filter(|reason| !reason.is_empty()) {
            raw = format!("{raw}: {reason}");
        }
        let status = order_status(&self.status, filled);
        let mut order = Order::new(
            order_id.to_string(),
            instrument.symbol.clone(),
            side(&self.descr.side)?,
            status,
            raw,
        );
        let flags: Vec<&str> = self.oflags.split(',').collect();
        order.client_order_id = self.cl_ord_id.clone().filter(|id| !id.is_empty());
        order.order_type = order_type(&self.descr.ordertype);
        if is_triggered(order.order_type) {
            order.trigger_price = set(self.descr.price);
            order.price = set(self.descr.price2);
        } else {
            order.price = set(self.descr.price);
        }
        // With `viqc` the size was given in the quote currency.
        match flags.contains(&"viqc") {
            true => order.quote_quantity = Some(self.vol),
            false => order.quantity = Some(self.vol),
        }
        order.filled = filled;
        order.avg_price = set(self.price);
        order.fee = set(self.fee).map(|amount| Fee {
            amount,
            asset: match flags.contains(&"fcib") {
                true => instrument.base.clone(),
                false => instrument.quote.clone(),
            },
        });
        order.time_in_force = match (self.time_in_force.as_deref(), flags.contains(&"post")) {
            (_, true) => Some(TimeInForce::PostOnly),
            (Some("IOC"), _) => Some(TimeInForce::IOC),
            (Some("FOK"), _) => Some(TimeInForce::FOK),
            (Some("GTC"), _) => Some(TimeInForce::GTC),
            _ => None,
        };
        order.reduce_only = self.reduce_only;
        order.created_us = self.opentm.and_then(seconds_us);
        order.updated_us = self.closed_us().or(order.created_us);
        Ok(order)
    }
}

/// A trade of `TradesHistory`. The fee is in the quote currency.
#[derive(Deserialize)]
pub(crate) struct TradeRow {
    ordertxid: String,
    pub pair: String,
    #[serde(deserialize_with = "dec")]
    time: Decimal,
    #[serde(rename = "type")]
    side: String,
    #[serde(deserialize_with = "dec")]
    price: Decimal,
    #[serde(deserialize_with = "dec")]
    vol: Decimal,
    #[serde(default, deserialize_with = "dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    maker: Option<bool>,
}

impl TradeRow {
    pub fn time_us(&self) -> i64 {
        seconds_us(self.time).unwrap_or_default()
    }

    pub fn fill(&self, id: &str, instrument: &Instrument) -> ExchangeResult<Fill> {
        Ok(Fill {
            fill_id: id.to_string(),
            order_id: self.ordertxid.clone(),
            client_order_id: None,
            symbol: instrument.symbol.clone(),
            side: side(&self.side)?,
            price: self.price,
            quantity: self.vol,
            fee: self.fee.map(|amount| Fee {
                amount,
                asset: instrument.quote.clone(),
            }),
            is_maker: self.maker,
            ts_us: seconds_us(self.time).ok_or_else(|| invalid("a fill without time"))?,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct BalanceRow {
    #[serde(deserialize_with = "dec")]
    pub balance: Decimal,
    /// What open orders hold back.
    #[serde(default, deserialize_with = "dec_opt")]
    pub hold_trade: Option<Decimal>,
}
