//! The messages of WEEX, and what they say in the terms of the library.
//!
//! An order or an execution has other field names over HTTP, over the stream,
//! for plain and for trigger orders. One row type reads them all.

use std::sync::Arc;

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{
    AssetBalance, Candle, ErrorKind, ExchangeError, ExchangeResult, Fee, Fill, FundingRate,
    Instrument, InstrumentBook, MarginMode, MarketType, Order, OrderSide, OrderStatus, OrderType,
    Position, PositionSide, Ticker, TimeInForce,
};
use tradersdk_core::num;

use crate::api::refusal;
use crate::config::NAME;

/// Prefix of the id of a trigger order. The futures market numbers them apart
/// from other orders and cancels them on other paths.
pub(crate) const ALGO: &str = "algo-";

/// Turns the symbols of WEEX into unified ones.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    fn find(&self, native: &str) -> Option<Arc<Instrument>> {
        self.book.find(NAME, native).ok()
    }

    /// The unified symbol. A symbol the list does not have stays as it is.
    fn unified(&self, native: &str) -> String {
        self.find(native)
            .map_or_else(|| native.to_owned(), |found| found.symbol.clone())
    }

    /// The coin a fee is taken in: the settlement coin of a perpetual, on spot
    /// the coin that is received.
    fn fee_asset(&self, native: &str, side: OrderSide) -> Option<String> {
        let instrument = self.find(native)?;
        Some(match (self.market, side) {
            (MarketType::Swap, _) => instrument.settle.clone()?,
            (MarketType::Spot, OrderSide::Buy) => instrument.base.clone(),
            (MarketType::Spot, OrderSide::Sell) => instrument.quote.clone(),
        })
    }
}

/// Read rows one by one, so that a bad row says which call sent it.
pub(crate) fn rows<T: serde::de::DeserializeOwned>(
    values: Vec<Value>,
    what: &str,
) -> ExchangeResult<Vec<T>> {
    values.into_iter().map(|value| row(value, what)).collect()
}

pub(crate) fn row<T: serde::de::DeserializeOwned>(value: Value, what: &str) -> ExchangeResult<T> {
    serde_json::from_value(value)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("{what}: {error}")))
}

/// The answer to an order or to a cancellation. The HTTP status says little:
/// a refused order comes with 200 and `success: false`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Answered {
    #[serde(default, with = "num::text_opt")]
    pub order_id: Option<String>,
    #[serde(default)]
    success: Option<bool>,
    #[serde(default)]
    error_code: Value,
    #[serde(default)]
    error_message: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    pub transact_time: Option<i64>,
}

impl Answered {
    /// An error when the answer refuses what `path` asked for.
    pub fn accepted(self, path: &str) -> ExchangeResult<Self> {
        if self.success != Some(false) {
            return Ok(self);
        }
        let code = match &self.error_code {
            Value::String(code) => code.clone(),
            Value::Null => String::new(),
            other => other.to_string(),
        };
        let message = self.error_message.unwrap_or_default();
        let error = refusal(&code, &message, path);
        Err(match error.kind() {
            // Not known whether the order was taken.
            ErrorKind::Unavailable => {
                ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, message).with_code(code)
            }
            _ => error,
        })
    }
}

/// How an account is set up for one contract.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SymbolConfig {
    pub symbol: String,
    pub margin_type: String,
}

/// How the account is set up for all contracts.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountConfig {
    /// Whether an instrument holds a long and a short position apart.
    pub dual_side_position: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    #[serde(with = "num::ms")]
    pub server_time: i64,
}

#[derive(Deserialize)]
pub(crate) struct ExchangeInfo {
    pub symbols: Vec<Value>,
}

/// A perpetual contract. Sizes are in the base coin.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesSymbol {
    symbol: String,
    base_asset: String,
    quote_asset: String,
    margin_asset: String,
    /// Decimals of a price. Negative for steps of ten and more.
    #[serde(with = "num::int")]
    price_precision: i64,
    #[serde(with = "num::int")]
    quantity_precision: i64,
    #[serde(default, with = "num::dec_opt")]
    min_order_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_order_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    market_open_limit_size: Option<Decimal>,
    #[serde(default, with = "num::int_opt")]
    max_leverage: Option<i64>,
}

/// The step of a number with so many decimals.
fn step(decimals: i64) -> ExchangeResult<Decimal> {
    let scale = u32::try_from(decimals.unsigned_abs())
        .ok()
        .filter(|scale| *scale <= 18)
        .ok_or_else(|| {
            ExchangeError::invalid_response(NAME, format!("{decimals} decimals in a symbol"))
        })?;
    Ok(match decimals >= 0 {
        true => Decimal::new(1, scale),
        false => Decimal::from(10_u64.pow(scale)),
    })
}

impl FuturesSymbol {
    /// `listed`: whether the API may trade it.
    pub fn instrument(self, listed: bool) -> ExchangeResult<Instrument> {
        let step_size = step(self.quantity_precision)?;
        let mut instrument = Instrument::perp(
            self.symbol,
            &self.base_asset,
            &self.quote_asset,
            &self.margin_asset,
        )
        .with_sizes(step_size, self.min_order_size, self.max_order_size)
        .with_tick(step(self.price_precision)?);
        instrument.max_market_qty = self.market_open_limit_size.filter(|size| !size.is_zero());
        instrument.max_leverage = self
            .max_leverage
            .and_then(|leverage| u32::try_from(leverage).ok());
        instrument.active = listed;
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotSymbol {
    symbol: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    #[serde(with = "num::dec")]
    tick_size: Decimal,
    #[serde(with = "num::dec")]
    step_size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    min_trade_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_trade_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    market_buy_limit_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    market_sell_limit_size: Option<Decimal>,
    #[serde(default)]
    enable_trade: bool,
}

impl SpotSymbol {
    pub fn instrument(self, listed: bool) -> Instrument {
        let mut instrument = Instrument::spot(self.symbol, &self.base_asset, &self.quote_asset)
            .with_sizes(self.step_size, self.min_trade_amount, self.max_trade_amount)
            .with_tick(self.tick_size);
        // One limit for both sides: the smaller of the two.
        instrument.max_market_qty = [self.market_buy_limit_size, self.market_sell_limit_size]
            .into_iter()
            .flatten()
            .filter(|size| !size.is_zero())
            .min();
        instrument.active = listed && self.enable_trade && self.status == "TRADING";
        instrument
    }
}

/// A day of one instrument. Spot also sends the best prices here.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub(crate) struct TickerRow {
    pub symbol: String,
    #[serde(with = "num::dec_opt")]
    pub last_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub bid_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub ask_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub mark_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub index_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub high_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub low_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub open_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub volume: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    pub quote_volume: Option<Decimal>,
    /// Start of the time the row covers. For some spot pairs this is more than
    /// 24 hours ago.
    #[serde(with = "num::ms_opt")]
    pub open_time: Option<i64>,
    /// End of that time. It moves on every 15 minutes, and the prices are newer.
    #[serde(with = "num::ms_opt")]
    pub close_time: Option<i64>,
}

impl TickerRow {
    /// The end of the row when it covers more or less than 24 hours.
    pub fn wrong_day(&self) -> Option<i64> {
        const DAY_US: i64 = 86_400_000_000;
        const CLOSE_ENOUGH_US: i64 = 300_000_000;
        let (start, end) = self.open_time.zip(self.close_time)?;
        ((end - start - DAY_US).abs() > CLOSE_ENOUGH_US).then_some(end)
    }

    pub fn ticker(self, symbol: String) -> Ticker {
        Ticker {
            symbol,
            last: self.last_price,
            bid: self.bid_price,
            ask: self.ask_price,
            mark: self.mark_price,
            index: self.index_price,
            high_24h: self.high_price,
            low_24h: self.low_price,
            open_24h: self.open_price,
            volume_24h: self.volume,
            turnover_24h: self.quote_volume,
            // WEEX does not say when the prices were taken.
            ts_us: None,
        }
    }
}

/// The best prices of a perpetual.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BookTickerRow {
    pub symbol: String,
    #[serde(default, with = "num::dec_opt")]
    pub bid_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub ask_price: Option<Decimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PremiumRow {
    pub symbol: String,
    #[serde(with = "num::dec")]
    last_funding_rate: Decimal,
    #[serde(with = "num::ms")]
    next_funding_time: i64,
    /// Minutes between two payments.
    #[serde(default, with = "num::int_opt")]
    collect_cycle: Option<i64>,
}

impl PremiumRow {
    pub fn funding(self, symbol: &str) -> FundingRate {
        FundingRate {
            symbol: symbol.to_owned(),
            rate: self.last_funding_rate,
            funding_us: self.next_funding_time,
            interval_us: self.collect_cycle.map(|minutes| minutes * 60_000_000),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    #[serde(with = "num::dec")]
    pub funding_rate: Decimal,
    #[serde(with = "num::ms")]
    pub funding_time: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OpenInterestRow {
    pub symbol: String,
    #[serde(with = "num::dec")]
    pub open_interest: Decimal,
    #[serde(default, with = "num::ms_opt")]
    pub time: Option<i64>,
}

/// One price and the size at it.
#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] pub Decimal,
    #[serde(with = "num::dec")] pub Decimal,
);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BookRow {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    #[serde(default, with = "num::int_opt")]
    pub last_update_id: Option<i64>,
}

/// A candle is a list: open time, open, high, low, close, volume, close time,
/// turnover, and more that differs between the markets.
pub(crate) fn candle(row: &[Value]) -> ExchangeResult<Candle> {
    let number = |at: usize| {
        row.get(at)
            .and_then(|value| num::dec::deserialize(value).ok())
            .ok_or_else(|| ExchangeError::invalid_response(NAME, format!("candle field {at}")))
    };
    let open_us = row
        .first()
        .and_then(|value| num::ms::deserialize(value).ok())
        .ok_or_else(|| ExchangeError::invalid_response(NAME, "candle time"))?;
    Ok(Candle {
        open_us,
        open: number(1)?,
        high: number(2)?,
        low: number(3)?,
        close: number(4)?,
        volume: number(5)?,
        turnover: Some(number(7)?),
    })
}

/// One public execution.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TradeRow {
    #[serde(with = "num::text")]
    pub id: String,
    #[serde(with = "num::ms")]
    pub time: i64,
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub qty: Decimal,
    /// True when the taker sold.
    pub is_buyer_maker: bool,
}

/// An order, plain or with a trigger.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    #[serde(alias = "algoId", alias = "id", with = "num::text")]
    order_id: String,
    #[serde(default, alias = "clientAlgoId", with = "num::text_opt")]
    client_order_id: Option<String>,
    symbol: String,
    #[serde(alias = "orderSide")]
    side: String,
    #[serde(default, rename = "type", alias = "orderType")]
    kind: String,
    #[serde(alias = "algoStatus")]
    status: String,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, alias = "stopPrice", with = "num::dec_opt")]
    trigger_price: Option<Decimal>,
    #[serde(default, alias = "quantity", alias = "size", with = "num::dec_opt")]
    orig_qty: Option<Decimal>,
    #[serde(default, alias = "value", with = "num::dec_opt")]
    quote_order_qty: Option<Decimal>,
    #[serde(default, alias = "cumFillSize", with = "num::dec_opt")]
    executed_qty: Option<Decimal>,
    /// Value of what was filled.
    #[serde(
        default,
        alias = "cummulativeQuoteQty",
        alias = "cumFillValue",
        with = "num::dec_opt"
    )]
    cum_quote: Option<Decimal>,
    #[serde(default, alias = "actualPrice", with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cum_fill_fee: Option<Decimal>,
    #[serde(default)]
    time_in_force: Option<String>,
    #[serde(default)]
    reduce_only: Option<bool>,
    #[serde(
        default,
        alias = "createTime",
        alias = "createdTime",
        with = "num::ms_opt"
    )]
    time: Option<i64>,
    #[serde(default, alias = "updatedTime", with = "num::ms_opt")]
    update_time: Option<i64>,
}

fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "BUY" | "buy" => Ok(OrderSide::Buy),
        "SELL" | "sell" => Ok(OrderSide::Sell),
        other => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown side {other:?}"),
        )),
    }
}

/// Zero stands for "none" in prices and sizes.
fn set(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

fn order_type(kind: &str, market: MarketType) -> Option<OrderType> {
    Some(match (kind, market) {
        ("MARKET", _) => OrderType::Market,
        ("LIMIT", _) => OrderType::Limit,
        ("STOP_MARKET" | "STOP_LOSS", _) => OrderType::StopMarket,
        ("STOP" | "STOP_LOSS_LIMIT", _) => OrderType::StopLimit,
        ("TAKE_PROFIT_MARKET", _) | ("TAKE_PROFIT", MarketType::Spot) => {
            OrderType::TakeProfitMarket
        }
        ("TAKE_PROFIT_LIMIT", _) | ("TAKE_PROFIT", MarketType::Swap) => OrderType::TakeProfitLimit,
        ("TRAILING_MARKET", _) => OrderType::TrailingStop,
        _ => return None,
    })
}

/// Whether the order waits for a trigger before it is one.
pub(crate) fn is_conditional(kind: &str) -> bool {
    matches!(
        kind,
        "STOP" | "STOP_MARKET" | "TAKE_PROFIT" | "TAKE_PROFIT_MARKET" | "TRAILING_MARKET"
    )
}

fn status(text: &str, filled: Decimal) -> OrderStatus {
    let open = match filled.is_zero() {
        true => OrderStatus::New,
        false => OrderStatus::PartiallyFilled,
    };
    match text {
        // A cancel that is under way has not happened yet.
        "NEW" | "PENDING" | "UNTRIGGERED" | "UNACTIVATED" | "CANCELING" => open,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" | "CANCELLED" => OrderStatus::Cancelled,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" => OrderStatus::Expired,
        _ => OrderStatus::Unknown,
    }
}

impl OrderRow {
    pub fn id(&self) -> &str {
        &self.order_id
    }

    pub fn native(&self) -> &str {
        &self.symbol
    }

    pub fn client_order_id(&self) -> Option<&str> {
        self.client_order_id.as_deref()
    }

    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// `algo`: whether it is a trigger order of the futures market.
    pub fn order(self, names: Names<'_>, algo: bool) -> ExchangeResult<Order> {
        let side = side(&self.side)?;
        let filled = self.executed_qty.unwrap_or_default();
        let order_id = match algo {
            true => format!("{ALGO}{}", self.order_id),
            false => self.order_id,
        };
        let mut order = Order::new(
            order_id,
            names.unified(&self.symbol),
            side,
            status(&self.status, filled),
            self.status,
        );
        order.client_order_id = self.client_order_id;
        order.order_type = order_type(&self.kind, names.market);
        order.price = set(self.price);
        order.trigger_price = set(self.trigger_price);
        order.quantity = set(self.orig_qty);
        if order.quantity.is_none() {
            order.quote_quantity = set(self.quote_order_qty);
        }
        order.filled = filled;
        order.avg_price = set(self.avg_price).or_else(|| {
            let value = set(self.cum_quote)?;
            value.checked_div(filled)
        });
        order.fee = set(self.cum_fill_fee).and_then(|amount| {
            let asset = names.fee_asset(&self.symbol, side)?;
            Some(Fee { amount, asset })
        });
        order.time_in_force = match self.time_in_force.as_deref() {
            Some("GTC") => Some(TimeInForce::GTC),
            Some("IOC") => Some(TimeInForce::IOC),
            Some("FOK") => Some(TimeInForce::FOK),
            Some("POST_ONLY") => Some(TimeInForce::PostOnly),
            _ => None,
        };
        order.reduce_only = self.reduce_only.unwrap_or(false);
        order.created_us = self.time;
        order.updated_us = self.update_time.or(self.time);
        Ok(order)
    }
}

/// One execution of an order of the account.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow {
    #[serde(with = "num::text")]
    id: String,
    #[serde(with = "num::text")]
    order_id: String,
    symbol: String,
    #[serde(default, alias = "orderSide")]
    side: Option<String>,
    /// Sent instead of the side by the spot history.
    #[serde(default)]
    is_buyer: Option<bool>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(alias = "fillSize", with = "num::dec")]
    qty: Decimal,
    #[serde(default, alias = "fillValue", with = "num::dec_opt")]
    quote_qty: Option<Decimal>,
    #[serde(default, alias = "fillFee", with = "num::dec_opt")]
    commission: Option<Decimal>,
    #[serde(default)]
    commission_asset: Option<String>,
    #[serde(default, alias = "isMaker")]
    maker: Option<bool>,
    #[serde(default)]
    direction: Option<String>,
    #[serde(alias = "createdTime", with = "num::ms")]
    time: i64,
}

impl FillRow {
    pub fn fill(self, names: Names<'_>) -> ExchangeResult<Fill> {
        let side = match (self.side.as_deref(), self.is_buyer) {
            (Some(text), _) => side(text)?,
            (None, Some(true)) => OrderSide::Buy,
            (None, Some(false)) => OrderSide::Sell,
            (None, None) => {
                return Err(ExchangeError::invalid_response(NAME, "a fill with no side"))
            }
        };
        let price = self
            .price
            .or_else(|| self.quote_qty?.checked_div(self.qty))
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "a fill with no price"))?;
        let asset = self
            .commission_asset
            .filter(|asset| !asset.is_empty())
            .or_else(|| names.fee_asset(&self.symbol, side));
        Ok(Fill {
            fill_id: self.id,
            order_id: self.order_id,
            client_order_id: None,
            symbol: names.unified(&self.symbol),
            side,
            price,
            quantity: self.qty,
            fee: self
                .commission
                .zip(asset)
                .map(|(amount, asset)| Fee { amount, asset }),
            is_maker: self
                .maker
                .or_else(|| self.direction.map(|direction| direction == "MAKER")),
            ts_us: self.time,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotAccount {
    pub balances: Vec<SpotBalance>,
}

#[derive(Deserialize)]
pub(crate) struct SpotBalance {
    asset: String,
    #[serde(with = "num::dec")]
    free: Decimal,
    #[serde(with = "num::dec")]
    locked: Decimal,
}

impl SpotBalance {
    pub fn balance(self) -> AssetBalance {
        AssetBalance {
            asset: self.asset,
            total: self.free + self.locked,
            available: self.free,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesBalance {
    asset: String,
    #[serde(with = "num::dec")]
    balance: Decimal,
    #[serde(with = "num::dec")]
    available_balance: Decimal,
}

impl FuturesBalance {
    pub fn balance(self) -> AssetBalance {
        AssetBalance {
            asset: self.asset,
            total: self.balance,
            available: self.available_balance,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    pub symbol: String,
    side: String,
    #[serde(with = "num::dec")]
    size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    #[serde(default)]
    margin_type: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    open_value: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    margin_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    unrealize_pnl: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidate_price: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

pub(crate) fn margin_mode(text: &str) -> Option<MarginMode> {
    match text {
        "CROSSED" => Some(MarginMode::Cross),
        "ISOLATED" => Some(MarginMode::Isolated),
        _ => None,
    }
}

impl PositionRow {
    /// `None` for a row of no size.
    pub fn position(self, names: Names<'_>, hedged: bool) -> ExchangeResult<Option<Position>> {
        if self.size.is_zero() {
            return Ok(None);
        }
        let side = match self.side.as_str() {
            "LONG" => PositionSide::Long,
            "SHORT" => PositionSide::Short,
            other => {
                return Err(ExchangeError::invalid_response(
                    NAME,
                    format!("unknown position side {other:?}"),
                ))
            }
        };
        Ok(Some(Position {
            symbol: names.unified(&self.symbol),
            side,
            quantity: self.size.abs(),
            entry_price: set(self.open_value).and_then(|value| value.checked_div(self.size.abs())),
            mark_price: None,
            liquidation_price: set(self.liquidate_price),
            leverage: set(self.leverage),
            margin_mode: self.margin_type.as_deref().and_then(margin_mode),
            margin: self.margin_size,
            unrealized_pnl: self.unrealize_pnl,
            hedged,
            updated_us: self.updated_time,
        }))
    }
}
