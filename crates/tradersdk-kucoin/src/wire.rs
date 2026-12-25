//! What KuCoin sends, and its translation into the shared types.
//!
//! Futures sizes are contracts and futures names use XBT for bitcoin. Both are
//! undone here, so the rest of the crate sees base coins and BTC.

use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::{
    AssetBalance, BookLevel, Candle, ExchangeError, ExchangeResult, Fee, Fill, FundingRate,
    Instrument, InstrumentBook, MarginMode, OpenInterest, Order, OrderBook, OrderSide, OrderStatus,
    OrderType, Position, PositionSide, PublicTrade, TimeInForce,
};
use tradersdk_core::num;

use crate::config::NAME;

pub(crate) fn coin(name: &str) -> String {
    match name {
        "XBT" => "BTC".to_owned(),
        _ => name.to_owned(),
    }
}

fn bad(message: String) -> ExchangeError {
    ExchangeError::invalid_response(NAME, message)
}

fn missing(what: &str) -> ExchangeError {
    bad(format!("no {what} in the reply"))
}

fn non_zero(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

pub(crate) fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        _ => Err(bad(format!("unknown side {text:?}"))),
    }
}

/// Unified names and contract sizes of native symbols.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a>(pub &'a InstrumentBook);

impl Names<'_> {
    pub(crate) fn instrument(&self, native: &str) -> ExchangeResult<std::sync::Arc<Instrument>> {
        self.0
            .find(NAME, native)
            .map_err(|_| bad(format!("a row for the unknown symbol {native}")))
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
pub(crate) struct Num(#[serde(with = "num::dec")] pub Decimal);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Contract {
    pub symbol: String,
    #[serde(rename = "type")]
    kind: String,
    base_currency: String,
    quote_currency: String,
    settle_currency: String,
    status: String,
    #[serde(with = "num::dec")]
    lot_size: Decimal,
    #[serde(with = "num::dec")]
    tick_size: Decimal,
    #[serde(with = "num::dec")]
    multiplier: Decimal,
    #[serde(default, with = "num::dec_opt")]
    max_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    market_max_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_leverage: Option<Decimal>,
}

impl Contract {
    // Dated futures are not part of the swap market.
    pub(crate) fn instrument(self) -> Option<Instrument> {
        if self.kind != "FFWCSX" {
            return None;
        }
        let (base, quote, settle) = (
            coin(&self.base_currency),
            coin(&self.quote_currency),
            coin(&self.settle_currency),
        );
        // Inverse contracts carry a negative multiplier.
        let size = self.multiplier.abs();
        let mut instrument = Instrument::perp(self.symbol, &base, &quote, &settle)
            .with_contract_size(size)
            .with_lots(self.lot_size, Some(self.lot_size), self.max_order_qty)
            .with_tick(self.tick_size);
        instrument.max_market_qty = non_zero(self.market_max_order_qty).map(|max| max * size);
        instrument.max_leverage = self
            .max_leverage
            .and_then(|max| u32::try_from(max.trunc()).ok());
        instrument.active = self.status == "Open";
        Some(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotSymbol {
    symbol: String,
    base_currency: String,
    quote_currency: String,
    #[serde(with = "num::dec")]
    base_increment: Decimal,
    #[serde(with = "num::dec")]
    price_increment: Decimal,
    #[serde(default, with = "num::dec_opt")]
    base_min_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    base_max_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quote_increment: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_funds: Option<Decimal>,
    enable_trading: bool,
}

impl SpotSymbol {
    pub(crate) fn instrument(self) -> Instrument {
        let mut instrument =
            Instrument::spot(self.symbol, &self.base_currency, &self.quote_currency)
                .with_sizes(self.base_increment, self.base_min_size, self.base_max_size)
                .with_tick(self.price_increment);
        if let Some(step) = self.quote_increment {
            instrument.quote_step = step;
        }
        instrument.min_notional = self.min_funds;
        instrument.active = self.enable_trading;
        instrument
    }
}

#[derive(Deserialize)]
pub(crate) struct DepthRow {
    #[serde(default, with = "num::int_opt")]
    pub sequence: Option<i64>,
    pub bids: Vec<(Num, Num)>,
    pub asks: Vec<(Num, Num)>,
    // Futures stamp nanoseconds as `ts`, spot milliseconds as `time`.
    #[serde(default, with = "num::int_opt")]
    pub ts: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    pub time: Option<i64>,
}

impl DepthRow {
    pub(crate) fn book(self, instrument: &Instrument, depth: u32) -> OrderBook {
        let levels = |rows: Vec<(Num, Num)>| {
            rows.into_iter()
                .take(depth as usize)
                .map(|(price, size)| BookLevel {
                    price: price.0,
                    quantity: instrument.from_contracts(size.0),
                })
                .collect()
        };
        OrderBook {
            symbol: instrument.symbol.clone(),
            sequence: self.sequence.and_then(|n| u64::try_from(n).ok()),
            ts_us: self.ts.map(|ns| ns / 1_000).or(self.time),
            bids: levels(self.bids),
            asks: levels(self.asks),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TradeRow {
    #[serde(default, with = "num::text_opt")]
    trade_id: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    size: Decimal,
    side: String,
    // Nanoseconds, named `ts` on futures and `time` on spot.
    #[serde(alias = "ts", with = "num::int")]
    time: i64,
}

impl TradeRow {
    pub(crate) fn trade(self, instrument: &Instrument) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: self.trade_id,
            symbol: instrument.symbol.clone(),
            price: self.price,
            quantity: instrument.from_contracts(self.size),
            side: side(&self.side)?,
            ts_us: self.time / 1_000,
        })
    }
}

fn column(row: &[Num], at: usize) -> ExchangeResult<Decimal> {
    row.get(at)
        .map(|value| value.0)
        .ok_or_else(|| bad("a short candle row".to_owned()))
}

fn stamp(value: Decimal, to_us: i64) -> ExchangeResult<i64> {
    i64::try_from(value)
        .ok()
        .and_then(|time| time.checked_mul(to_us))
        .ok_or_else(|| bad(format!("{value} is not a time")))
}

/// `[time ms, open, high, low, close, contracts, turnover]`
pub(crate) fn futures_candle(row: &[Num], instrument: &Instrument) -> ExchangeResult<Candle> {
    Ok(Candle {
        open_us: stamp(column(row, 0)?, 1_000)?,
        open: column(row, 1)?,
        high: column(row, 2)?,
        low: column(row, 3)?,
        close: column(row, 4)?,
        volume: instrument.from_contracts(column(row, 5)?),
        turnover: row.get(6).map(|value| value.0),
    })
}

/// `[time s, open, close, high, low, volume, turnover]`, close before high.
pub(crate) fn spot_candle(row: &[Num]) -> ExchangeResult<Candle> {
    Ok(Candle {
        open_us: stamp(column(row, 0)?, 1_000_000)?,
        open: column(row, 1)?,
        close: column(row, 2)?,
        high: column(row, 3)?,
        low: column(row, 4)?,
        volume: column(row, 5)?,
        turnover: row.get(6).map(|value| value.0),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesTicker {
    #[serde(default, with = "num::dec_opt")]
    pub price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub best_bid_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub best_ask_price: Option<Decimal>,
    /// Nanoseconds.
    #[serde(default, with = "num::int_opt")]
    pub ts: Option<i64>,
}

/// KuCoin counts the buyer and the seller of every trade in the volume and
/// turnover of 24 hours. Its candles and trades count them once.
pub(crate) fn one_side(both: Decimal) -> Decimal {
    (both / Decimal::TWO).normalize()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContractStats {
    #[serde(default, with = "num::dec_opt")]
    pub mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub index_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub high_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub low_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub price_chg: Option<Decimal>,
    #[serde(default, rename = "volumeOf24h", with = "num::dec_opt")]
    pub volume: Option<Decimal>,
    #[serde(default, rename = "turnoverOf24h", with = "num::dec_opt")]
    pub turnover: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub open_interest: Option<Decimal>,
}

impl ContractStats {
    pub(crate) fn open_interest(&self, instrument: &Instrument) -> ExchangeResult<OpenInterest> {
        let contracts = self.open_interest.ok_or_else(|| missing("open interest"))?;
        let quantity = instrument.from_contracts(contracts);
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            // An inverse contract is already one unit of the quote coin.
            value: match instrument.settle.as_deref() == Some(instrument.base.as_str()) {
                true => Some(quantity),
                false => self.mark_price.map(|price| quantity * price),
            },
            ts_us: None,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotLevel {
    #[serde(default, with = "num::dec_opt")]
    pub price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub best_bid: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub best_ask: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    pub time: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotStats {
    #[serde(default, with = "num::dec_opt")]
    pub high: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub low: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub vol: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub vol_value: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub change_price: Option<Decimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingNow {
    #[serde(with = "num::dec")]
    value: Decimal,
    #[serde(with = "num::ms")]
    funding_time: i64,
    #[serde(default, with = "num::ms_opt")]
    granularity: Option<i64>,
}

impl FundingNow {
    pub(crate) fn rate(self, instrument: &Instrument) -> FundingRate {
        FundingRate {
            symbol: instrument.symbol.clone(),
            rate: self.value,
            funding_us: self.funding_time,
            interval_us: self.granularity,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingPast {
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
    #[serde(with = "num::ms")]
    timepoint: i64,
}

impl FundingPast {
    pub(crate) fn rate(self, instrument: &Instrument) -> FundingRate {
        FundingRate {
            symbol: instrument.symbol.clone(),
            rate: self.funding_rate,
            funding_us: self.timepoint,
            interval_us: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OpenInterestRow {
    #[serde(with = "num::dec")]
    open_interest: Decimal,
    #[serde(with = "num::ms")]
    ts: i64,
}

impl OpenInterestRow {
    pub(crate) fn open_interest(self, instrument: &Instrument) -> OpenInterest {
        OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity: instrument.from_contracts(self.open_interest),
            value: None,
            ts_us: Some(self.ts),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesAccount {
    pub currency: String,
    #[serde(with = "num::dec")]
    pub account_equity: Decimal,
    #[serde(with = "num::dec")]
    margin_balance: Decimal,
    #[serde(with = "num::dec")]
    pub available_balance: Decimal,
}

impl FuturesAccount {
    pub(crate) fn asset(&self) -> AssetBalance {
        AssetBalance {
            asset: coin(&self.currency),
            total: self.margin_balance,
            available: self.available_balance,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotAccount {
    currency: String,
    #[serde(with = "num::dec")]
    balance: Decimal,
    #[serde(with = "num::dec")]
    available: Decimal,
}

impl SpotAccount {
    pub(crate) fn asset(self) -> AssetBalance {
        AssetBalance {
            asset: self.currency,
            total: self.balance,
            available: self.available,
        }
    }
}

pub(crate) fn margin_mode(text: &str) -> ExchangeResult<MarginMode> {
    match text {
        "CROSS" => Ok(MarginMode::Cross),
        "ISOLATED" => Ok(MarginMode::Isolated),
        _ => Err(bad(format!("unknown margin mode {text:?}"))),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    symbol: String,
    #[serde(with = "num::dec")]
    current_qty: Decimal,
    position_side: Option<String>,
    margin_mode: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    avg_entry_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidation_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pos_margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    unrealised_pnl: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    current_timestamp: Option<i64>,
}

impl PositionRow {
    /// `None` for a slot that holds nothing.
    pub(crate) fn position(self, names: Names<'_>) -> ExchangeResult<Option<Position>> {
        if self.current_qty.is_zero() {
            return Ok(None);
        }
        let instrument = names.instrument(&self.symbol)?;
        let (side, hedged) = match self.position_side.as_deref() {
            Some("LONG") => (PositionSide::Long, true),
            Some("SHORT") => (PositionSide::Short, true),
            _ if self.current_qty.is_sign_negative() => (PositionSide::Short, false),
            _ => (PositionSide::Long, false),
        };
        Ok(Some(Position {
            symbol: instrument.symbol.clone(),
            side,
            quantity: instrument.from_contracts(self.current_qty.abs()),
            entry_price: non_zero(self.avg_entry_price),
            mark_price: non_zero(self.mark_price),
            liquidation_price: non_zero(self.liquidation_price),
            leverage: non_zero(self.leverage),
            margin_mode: self.margin_mode.as_deref().map(margin_mode).transpose()?,
            margin: self.pos_margin,
            unrealized_pnl: self.unrealised_pnl,
            hedged,
            updated_us: self.current_timestamp,
        }))
    }
}

fn time_in_force(text: Option<&str>, post_only: bool) -> Option<TimeInForce> {
    if post_only {
        return Some(TimeInForce::PostOnly);
    }
    match text {
        Some("GTC") => Some(TimeInForce::GTC),
        Some("IOC") => Some(TimeInForce::IOC),
        Some("FOK") => Some(TimeInForce::FOK),
        _ => None,
    }
}

// `rises` is whether the trigger fires on a price going up.
fn order_type(limit: bool, rises: Option<bool>, side: OrderSide) -> OrderType {
    let stop = rises.map(|rises| rises == (side == OrderSide::Buy));
    match (stop, limit) {
        (None, false) => OrderType::Market,
        (None, true) => OrderType::Limit,
        (Some(true), false) => OrderType::StopMarket,
        (Some(true), true) => OrderType::StopLimit,
        (Some(false), false) => OrderType::TakeProfitMarket,
        (Some(false), true) => OrderType::TakeProfitLimit,
    }
}

/// A futures order. Status and fill have no default: a reply without them is
/// an error rather than a filled or an empty order.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesOrder {
    pub id: String,
    symbol: String,
    side: String,
    status: String,
    #[serde(with = "num::dec")]
    size: Decimal,
    #[serde(with = "num::dec")]
    filled_size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    filled_value: Option<Decimal>,
    cancel_exist: bool,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    stop: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    stop_price: Option<Decimal>,
    time_in_force: Option<String>,
    #[serde(default)]
    post_only: bool,
    #[serde(default)]
    reduce_only: bool,
    client_oid: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    created_at: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    updated_at: Option<i64>,
}

impl FuturesOrder {
    pub(crate) fn order(self, names: Names<'_>) -> ExchangeResult<Order> {
        let instrument = names.instrument(&self.symbol)?;
        let side = side(&self.side)?;
        let status = match self.status.as_str() {
            "open" if self.filled_size.is_zero() => OrderStatus::New,
            "open" => OrderStatus::PartiallyFilled,
            "done" if self.cancel_exist => OrderStatus::Cancelled,
            "done" if self.filled_size.is_zero() || self.filled_size < self.size => {
                OrderStatus::Cancelled
            }
            "done" => OrderStatus::Filled,
            _ => OrderStatus::Unknown,
        };
        let filled = instrument.from_contracts(self.filled_size);
        let inverse = instrument.settle.as_deref() == Some(instrument.base.as_str());
        // The value is in the settle coin: quote for linear, base for inverse.
        let avg_price = non_zero(self.filled_value).and_then(|value| match inverse {
            true => filled.checked_div(value),
            false => value.checked_div(filled),
        });
        let rises = match self.stop.as_deref() {
            Some("up") => Some(true),
            Some("down") => Some(false),
            _ => None,
        };
        let limit = self.kind.as_deref() == Some("limit");
        let mut order = Order::new(
            self.id,
            instrument.symbol.clone(),
            side,
            status,
            self.status,
        );
        order.client_order_id = self.client_oid.filter(|id| !id.is_empty());
        order.order_type = Some(order_type(limit, rises, side));
        order.price = non_zero(self.price).filter(|_| limit);
        order.trigger_price = non_zero(self.stop_price).filter(|_| rises.is_some());
        order.quantity = non_zero(Some(self.size)).map(|size| instrument.from_contracts(size));
        order.filled = filled;
        order.avg_price = non_zero(avg_price);
        order.time_in_force = time_in_force(self.time_in_force.as_deref(), self.post_only);
        order.reduce_only = self.reduce_only;
        order.created_us = self.created_at;
        order.updated_us = self.updated_at;
        Ok(order)
    }
}

/// A spot order of the high frequency account.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotOrder {
    id: String,
    symbol: String,
    side: String,
    active: bool,
    cancel_exist: bool,
    #[serde(with = "num::dec")]
    deal_size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    deal_funds: Option<Decimal>,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    funds: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    fee_currency: Option<String>,
    time_in_force: Option<String>,
    #[serde(default)]
    post_only: bool,
    client_oid: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    created_at: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    last_updated_at: Option<i64>,
}

fn fee(amount: Option<Decimal>, currency: Option<String>) -> Option<Fee> {
    Some(Fee {
        amount: amount?,
        asset: coin(&currency?),
    })
}

impl SpotOrder {
    pub(crate) fn order(self, names: Names<'_>) -> ExchangeResult<Order> {
        let instrument = names.instrument(&self.symbol)?;
        let side = side(&self.side)?;
        let filled = self.deal_size;
        let (status, raw) = match (self.active, self.cancel_exist) {
            (true, _) if filled.is_zero() => (OrderStatus::New, "active"),
            (true, _) => (OrderStatus::PartiallyFilled, "active"),
            (false, true) => (OrderStatus::Cancelled, "cancelled"),
            (false, false) if !filled.is_zero() => (OrderStatus::Filled, "done"),
            (false, false) => (OrderStatus::Unknown, "done"),
        };
        let limit = self.kind.as_deref() == Some("limit");
        let mut order = Order::new(self.id, instrument.symbol.clone(), side, status, raw);
        order.client_order_id = self.client_oid.filter(|id| !id.is_empty());
        order.order_type = Some(order_type(limit, None, side));
        order.price = non_zero(self.price).filter(|_| limit);
        order.quantity = non_zero(self.size);
        order.quote_quantity = non_zero(self.funds);
        order.filled = filled;
        order.avg_price = self.deal_funds.and_then(|funds| {
            let price = funds.checked_div(filled);
            non_zero(price)
        });
        order.fee = fee(self.fee, self.fee_currency);
        order.time_in_force = time_in_force(self.time_in_force.as_deref(), self.post_only);
        order.created_us = self.created_at;
        order.updated_us = self.last_updated_at;
        Ok(order)
    }
}

/// A spot stop order that has not become an order yet.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotStop {
    pub id: String,
    symbol: String,
    side: String,
    status: String,
    stop: String,
    #[serde(with = "num::dec")]
    stop_price: Decimal,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    funds: Option<Decimal>,
    time_in_force: Option<String>,
    client_oid: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    created_at: Option<i64>,
}

impl SpotStop {
    pub(crate) fn order(self, names: Names<'_>) -> ExchangeResult<Order> {
        let instrument = names.instrument(&self.symbol)?;
        let side = side(&self.side)?;
        let status = match self.status.as_str() {
            "NEW" | "TRIGGERED" => OrderStatus::New,
            _ => OrderStatus::Unknown,
        };
        let limit = self.kind.as_deref() == Some("limit");
        let rises = Some(self.stop == "entry");
        let mut order = Order::new(
            self.id,
            instrument.symbol.clone(),
            side,
            status,
            self.status,
        );
        order.client_order_id = self.client_oid.filter(|id| !id.is_empty());
        order.order_type = Some(order_type(limit, rises, side));
        order.price = non_zero(self.price).filter(|_| limit);
        order.trigger_price = Some(self.stop_price);
        order.quantity = non_zero(self.size);
        order.quote_quantity = non_zero(self.funds);
        order.time_in_force = time_in_force(self.time_in_force.as_deref(), false);
        order.created_us = self.created_at;
        Ok(order)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow {
    #[serde(with = "num::text")]
    trade_id: String,
    order_id: String,
    symbol: String,
    side: String,
    liquidity: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    fee_currency: Option<String>,
    #[serde(with = "num::ms")]
    created_at: i64,
    /// Nanoseconds, on futures only.
    #[serde(default, with = "num::int_opt")]
    trade_time: Option<i64>,
}

impl FillRow {
    pub(crate) fn fill(self, names: Names<'_>) -> ExchangeResult<Fill> {
        let instrument = names.instrument(&self.symbol)?;
        Ok(Fill {
            fill_id: self.trade_id,
            order_id: self.order_id,
            client_order_id: None,
            symbol: instrument.symbol.clone(),
            side: side(&self.side)?,
            price: self.price,
            quantity: instrument.from_contracts(self.size),
            fee: fee(self.fee, self.fee_currency),
            is_maker: self.liquidity.map(|liquidity| liquidity == "maker"),
            ts_us: self.trade_time.map_or(self.created_at, |ns| ns / 1_000),
        })
    }
}

// Spot sends the time of an order in milliseconds, futures in nanoseconds.
fn order_time(time: Option<i64>) -> Option<i64> {
    let time = time.filter(|time| *time > 0)?;
    Some(match time > 100_000_000_000_000_000 {
        true => time / 1_000,
        false => time * 1_000,
    })
}

/// An order of the private stream, spot or futures.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StreamOrder {
    order_id: String,
    client_oid: Option<String>,
    symbol: String,
    side: String,
    /// What happened.
    #[serde(rename = "type")]
    event: String,
    status: Option<String>,
    order_type: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    origin_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    filled_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    remain_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    match_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    match_size: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    trade_id: Option<String>,
    liquidity: Option<String>,
    #[serde(default, with = "num::int_opt")]
    order_time: Option<i64>,
    #[serde(default, with = "num::int_opt")]
    ts: Option<i64>,
}

impl StreamOrder {
    // The event says what happened; a status of `done` covers a cancel too.
    fn state(&self) -> OrderStatus {
        let filled = self.filled_size.is_some_and(|size| !size.is_zero());
        let open = match filled {
            true => OrderStatus::PartiallyFilled,
            false => OrderStatus::New,
        };
        let done = self.status.as_deref() == Some("done");
        match self.event.as_str() {
            "filled" => OrderStatus::Filled,
            "canceled" => OrderStatus::Cancelled,
            "received" | "open" => open,
            "match" => OrderStatus::PartiallyFilled,
            // What was not filled has been cancelled.
            "update" if done => OrderStatus::Cancelled,
            "update" => open,
            _ => match self.status.as_deref() {
                Some("new" | "open") => open,
                Some("match") => OrderStatus::PartiallyFilled,
                _ => OrderStatus::Unknown,
            },
        }
    }

    pub(crate) fn order(&self, names: Names<'_>) -> ExchangeResult<Order> {
        let instrument = names.instrument(&self.symbol)?;
        let side = side(&self.side)?;
        let limit = self.order_type.as_deref() == Some("limit");
        let base = |size: Option<Decimal>| size.map(|size| instrument.from_contracts(size));
        let mut order = Order::new(
            self.order_id.clone(),
            instrument.symbol.clone(),
            side,
            self.state(),
            self.event.clone(),
        );
        order.client_order_id = self.client_oid.clone().filter(|id| !id.is_empty());
        order.order_type = Some(order_type(limit, None, side));
        order.price = non_zero(self.price).filter(|_| limit);
        order.quantity = base(non_zero(self.origin_size).or(non_zero(self.size)));
        // A message can leave the filled size out; what is left tells it then.
        let filled = self.filled_size.or_else(|| {
            let whole = self.size?;
            (self.event == "filled").then(|| whole - self.remain_size.unwrap_or_default())
        });
        order.filled = base(filled).unwrap_or_default();
        order.created_us = order_time(self.order_time);
        order.updated_us = self.ts.map(|ns| ns / 1_000);
        Ok(order)
    }

    /// The execution a `match` message reports.
    pub(crate) fn fill(&self, names: Names<'_>) -> ExchangeResult<Option<Fill>> {
        if self.event != "match" {
            return Ok(None);
        }
        let instrument = names.instrument(&self.symbol)?;
        Ok(Some(Fill {
            fill_id: self.trade_id.clone().ok_or_else(|| missing("tradeId"))?,
            order_id: self.order_id.clone(),
            client_order_id: self.client_oid.clone().filter(|id| !id.is_empty()),
            symbol: instrument.symbol.clone(),
            side: side(&self.side)?,
            price: self.match_price.ok_or_else(|| missing("matchPrice"))?,
            quantity: instrument
                .from_contracts(self.match_size.ok_or_else(|| missing("matchSize"))?),
            // The stream does not say what was paid.
            fee: None,
            is_maker: self
                .liquidity
                .as_ref()
                .map(|liquidity| liquidity == "maker"),
            ts_us: self.ts.ok_or_else(|| missing("ts"))? / 1_000,
        }))
    }
}

/// A stop order of the private stream, spot or futures.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StreamStop {
    order_id: String,
    symbol: String,
    side: String,
    #[serde(rename = "type")]
    event: String,
    stop: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    stop_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    order_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(default, with = "num::int_opt")]
    created_at: Option<i64>,
    #[serde(default, with = "num::int_opt")]
    ts: Option<i64>,
}

impl StreamStop {
    pub(crate) fn order(&self, names: Names<'_>) -> ExchangeResult<Order> {
        let instrument = names.instrument(&self.symbol)?;
        let side = side(&self.side)?;
        let status = match self.event.as_str() {
            "open" | "triggered" => OrderStatus::New,
            "cancel" | "canceled" => OrderStatus::Cancelled,
            _ => OrderStatus::Unknown,
        };
        let rises = match self.stop.as_deref() {
            Some("up" | "entry") => Some(true),
            Some("down" | "loss") => Some(false),
            _ => None,
        };
        let price = non_zero(self.order_price);
        let mut order = Order::new(
            self.order_id.clone(),
            instrument.symbol.clone(),
            side,
            status,
            self.event.clone(),
        );
        order.order_type = Some(order_type(price.is_some(), rises, side));
        order.price = price;
        order.trigger_price = non_zero(self.stop_price);
        order.quantity = non_zero(self.size).map(|size| instrument.from_contracts(size));
        order.created_us = order_time(self.created_at);
        order.updated_us = self.ts.map(|ns| ns / 1_000);
        Ok(order)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Paged<T> {
    pub items: Vec<T>,
    #[serde(with = "num::int")]
    pub total_page: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Cursor<T> {
    pub items: Vec<T>,
    #[serde(default, with = "num::int_opt")]
    pub last_id: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Created {
    pub order_id: String,
}

/// The order that took the place of a changed one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Changed {
    pub new_order_id: Option<String>,
    pub client_oid: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Cancelled {
    #[serde(default)]
    pub cancelled_order_ids: Vec<String>,
}
