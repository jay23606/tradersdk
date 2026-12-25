//! What Gate sends, and how it reads in the common types.

use std::sync::Arc;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::{
    BookLevel, Candle, EditAck, ExchangeError, ExchangeResult, Fee, Fill, FundingRate, Instrument,
    InstrumentBook, MarginMode, MarketType, OpenInterest, Order, OrderBook, OrderId, OrderSide,
    OrderStatus, OrderType, Position, PositionSide, PublicTrade, Ticker, TimeInForce,
};
use tradersdk_core::num;

use crate::config::NAME;

pub(crate) fn invalid(message: impl Into<String>) -> ExchangeError {
    ExchangeError::invalid_response(NAME, message.into())
}

/// Gate writes times in seconds or in milliseconds, both with fractions, under
/// names that do not say which. The size of the number does.
pub(crate) fn time_us(value: Decimal) -> Option<i64> {
    if value <= Decimal::ZERO {
        return None;
    }
    let milliseconds = value > Decimal::from(100_000_000_000_i64);
    let scale = if milliseconds { 1_000 } else { 1_000_000 };
    value.checked_mul(Decimal::from(scale))?.trunc().to_i64()
}

fn time(first: Option<Decimal>, second: Option<Decimal>) -> Option<i64> {
    first.and_then(time_us).or_else(|| second.and_then(time_us))
}

/// Gate writes a price that is not there as zero.
fn nonzero(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

/// Our id in an order. Gate puts its own words there for other orders.
fn ours(text: Option<String>) -> Option<String> {
    text.filter(|text| text.starts_with("t-"))
}

fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        _ => Err(invalid(format!("unknown side {text:?}"))),
    }
}

fn time_in_force(text: &str) -> Option<TimeInForce> {
    Some(match text {
        "gtc" => TimeInForce::GTC,
        "ioc" => TimeInForce::IOC,
        "fok" => TimeInForce::FOK,
        "poc" => TimeInForce::PostOnly,
        _ => return None,
    })
}

/// The instruments a row is read with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    /// Whether a row of a list can be read. One of an instrument that is not
    /// listed is left out with a warning, never read with a guessed size.
    pub fn knows(&self, native: &str) -> bool {
        let found = self.book.find(NAME, native).is_ok();
        if !found {
            tracing::warn!(exchange = NAME, native, "a row of an unlisted instrument");
        }
        found
    }

    /// The instrument of a row. Without it the sizes of a contract mean nothing.
    pub fn listed(&self, native: &str) -> ExchangeResult<Arc<Instrument>> {
        self.book
            .find(NAME, native)
            .map_err(|_| invalid(format!("{native} is not among the instruments")))
    }
}

#[derive(Deserialize)]
pub(crate) struct TickerRow {
    #[serde(with = "num::dec")]
    last: Decimal,
    #[serde(default, with = "num::dec_opt")]
    lowest_ask: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    highest_bid: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    index_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    high_24h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    low_24h: Option<Decimal>,
    /// Change in 24 hours, of a contract.
    #[serde(default, with = "num::dec_opt")]
    change_price: Option<Decimal>,
    /// Change in 24 hours, per cent.
    #[serde(default, with = "num::dec_opt")]
    change_percentage: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    base_volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quote_volume: Option<Decimal>,
    /// Contracts.
    #[serde(default, with = "num::dec_opt")]
    volume_24h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume_24h_base: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume_24h_quote: Option<Decimal>,
    /// Open contracts, long and short ones together.
    #[serde(default, with = "num::dec_opt")]
    total_size: Option<Decimal>,
}

impl TickerRow {
    pub fn ticker(self, instrument: &Instrument, ts_us: Option<i64>) -> ExchangeResult<Ticker> {
        // Zero would be taken for a price by whoever sizes an order with it.
        let last = nonzero(Some(self.last))
            .ok_or_else(|| invalid(format!("{} has no last price", instrument.symbol)))?;
        let open = match (self.change_price, self.change_percentage) {
            (Some(change), _) => Some(last - change),
            (None, Some(percent)) => instrument.price_before(last, percent / Decimal::ONE_HUNDRED),
            _ => None,
        };
        let (volume, turnover) = match instrument.market_type {
            MarketType::Spot => (self.base_volume, self.quote_volume),
            // An inverse contract is sized in dollars. Its value in the quote
            // currency is the same number, and Gate sends none: coins are not it.
            // Of these contracts alone Gate counts the buyer and the seller.
            MarketType::Swap if is_inverse(instrument) => {
                let volume = self.volume_24h.map(|v| instrument.from_contracts(v));
                (volume.map(one_side), None)
            }
            MarketType::Swap => (self.volume_24h_base, self.volume_24h_quote),
        };
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            last: Some(last),
            bid: nonzero(self.highest_bid),
            ask: nonzero(self.lowest_ask),
            mark: nonzero(self.mark_price),
            index: nonzero(self.index_price),
            high_24h: nonzero(self.high_24h),
            low_24h: nonzero(self.low_24h),
            open_24h: nonzero(open),
            volume_24h: volume,
            turnover_24h: turnover,
            ts_us,
        })
    }

    /// The open contracts of a ticker, in coins (US dollars when inverse).
    pub fn open_interest(
        &self,
        instrument: &Instrument,
        ts_us: Option<i64>,
    ) -> ExchangeResult<OpenInterest> {
        let contracts = self
            .total_size
            .ok_or_else(|| invalid(format!("{} has no open interest", instrument.symbol)))?;
        let quantity = one_side(instrument.from_contracts(contracts));
        // Inverse: the size is already in dollars, and Gate sends no value.
        let value = nonzero(self.mark_price)
            .filter(|_| !is_inverse(instrument))
            .map(|mark| quantity * mark);
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            value,
            ts_us,
        })
    }
}

/// Gate adds up the long and the short positions in its open interest.
fn one_side(both: Decimal) -> Decimal {
    (both / Decimal::TWO).normalize()
}

pub(crate) fn is_inverse(instrument: &Instrument) -> bool {
    instrument.settle.as_deref() == Some(instrument.base.as_str())
}

#[derive(Deserialize)]
pub(crate) struct ServerTime {
    #[serde(with = "num::int")]
    pub server_time: i64,
}

#[derive(Deserialize)]
pub(crate) struct Pair {
    id: String,
    base: String,
    quote: String,
    #[serde(default, with = "num::dec_opt")]
    min_base_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_base_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_quote_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    market_order_max_stock: Option<Decimal>,
    #[serde(with = "num::int")]
    amount_precision: i64,
    #[serde(with = "num::int")]
    precision: i64,
    trade_status: String,
}

/// `10^-decimals`.
fn step(decimals: i64) -> ExchangeResult<Decimal> {
    u32::try_from(decimals)
        .ok()
        .and_then(|scale| Decimal::try_from_i128_with_scale(1, scale).ok())
        .ok_or_else(|| invalid(format!("{decimals} decimals")))
}

impl Pair {
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let lot = step(self.amount_precision)?;
        let price = step(self.precision)?;
        let mut instrument = Instrument::spot(&self.id, &self.base, &self.quote)
            .with_sizes(lot, self.min_base_amount, self.max_base_amount)
            .with_tick(price);
        instrument.quote_step = price;
        instrument.min_notional = nonzero(self.min_quote_amount);
        instrument.max_market_qty = nonzero(self.market_order_max_stock);
        instrument.active = self.trade_status == "tradable";
        Ok(instrument)
    }
}

#[derive(Deserialize)]
pub(crate) struct Contract {
    pub name: String,
    #[serde(with = "num::dec")]
    quanto_multiplier: Decimal,
    #[serde(with = "num::dec")]
    order_price_round: Decimal,
    #[serde(with = "num::dec")]
    order_size_min: Decimal,
    #[serde(default, with = "num::dec_opt")]
    order_size_max: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    market_order_size_max: Option<Decimal>,
    #[serde(default)]
    enable_decimal: bool,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    in_delisting: bool,
    #[serde(default, with = "num::dec_opt")]
    leverage_max: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub funding_rate: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub funding_next_apply: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub funding_interval: Option<Decimal>,
}

impl Contract {
    pub fn funding(&self, instrument: &Instrument) -> ExchangeResult<FundingRate> {
        let missing = || invalid(format!("{} has no funding", instrument.symbol));
        let seconds = |value: Option<Decimal>| value.and_then(|v| v.to_i64());
        Ok(FundingRate {
            symbol: instrument.symbol.clone(),
            rate: self.funding_rate.ok_or_else(missing)?,
            funding_us: self
                .funding_next_apply
                .and_then(time_us)
                .ok_or_else(missing)?,
            interval_us: seconds(self.funding_interval).map(|s| s * 1_000_000),
        })
    }

    pub fn instrument(self, settle: &str) -> ExchangeResult<Instrument> {
        let (base, quote) = self
            .name
            .split_once('_')
            .ok_or_else(|| invalid(format!("contract {}", self.name)))?;
        let settle = settle.to_ascii_uppercase();
        // A contract whose name has a date is not a perpetual.
        if quote.contains('_') {
            return Err(invalid(format!("contract {}", self.name)));
        }
        // An inverse contract is one US dollar and has a multiplier of zero.
        let size = match self.quanto_multiplier {
            zero if zero.is_zero() && base == settle => Decimal::ONE,
            zero if zero.is_zero() => {
                return Err(invalid(format!("{} has no multiplier", self.name)))
            }
            size => size,
        };
        let lot = match self.enable_decimal {
            true => self.order_size_min,
            false => Decimal::ONE,
        };
        let mut instrument = Instrument::perp(&self.name, base, quote, &settle)
            .with_contract_size(size)
            .with_lots(lot, Some(self.order_size_min), nonzero(self.order_size_max))
            .with_tick(self.order_price_round);
        instrument.max_market_qty = nonzero(self.market_order_size_max).map(|max| max * size);
        instrument.max_leverage = self.leverage_max.and_then(|max| max.to_u32());
        instrument.active = !self.in_delisting
            && self
                .status
                .as_deref()
                .is_none_or(|status| status == "trading");
        Ok(instrument)
    }
}

/// A level of a book: a pair on spot, an object on a contract.
#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum Level {
    Spot(
        #[serde(with = "num::dec")] Decimal,
        #[serde(with = "num::dec")] Decimal,
    ),
    Contract {
        #[serde(with = "num::dec")]
        p: Decimal,
        #[serde(with = "num::dec")]
        s: Decimal,
    },
}

#[derive(Deserialize)]
pub(crate) struct Depth {
    #[serde(default, with = "num::int_opt")]
    id: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    current: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    update: Option<Decimal>,
    asks: Vec<Level>,
    bids: Vec<Level>,
}

impl Depth {
    pub fn book(self, instrument: &Instrument) -> OrderBook {
        let levels = |levels: Vec<Level>| {
            levels
                .into_iter()
                .map(|level| match level {
                    Level::Spot(price, quantity) => BookLevel { price, quantity },
                    Level::Contract { p, s } => BookLevel {
                        price: p,
                        quantity: instrument.from_contracts(s),
                    },
                })
                .collect()
        };
        OrderBook {
            symbol: instrument.symbol.clone(),
            bids: levels(self.bids),
            asks: levels(self.asks),
            sequence: self.id.and_then(|id| u64::try_from(id).ok()),
            ts_us: time(self.current, self.update),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct FundingRow {
    #[serde(with = "num::dec")]
    r: Decimal,
    #[serde(with = "num::dec")]
    t: Decimal,
}

impl FundingRow {
    /// `None` for a row without a time.
    pub fn rate(self, symbol: &str) -> Option<FundingRate> {
        Some(FundingRate {
            symbol: symbol.to_owned(),
            rate: self.r,
            funding_us: time_us(self.t)?,
            interval_us: None,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct ContractStat {
    #[serde(with = "num::dec")]
    time: Decimal,
    #[serde(with = "num::dec")]
    open_interest: Decimal,
    #[serde(default, with = "num::dec_opt")]
    open_interest_usd: Option<Decimal>,
}

impl ContractStat {
    pub fn interest(self, instrument: &Instrument) -> Option<OpenInterest> {
        Some(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity: one_side(instrument.from_contracts(self.open_interest)),
            value: self.open_interest_usd.map(one_side),
            ts_us: Some(time_us(self.time)?),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotCandle(Vec<String>);

impl SpotCandle {
    /// `[time, quote volume, close, high, low, open, base volume, closed]`
    pub fn candle(self) -> ExchangeResult<Candle> {
        let field = |index: usize| {
            self.0
                .get(index)
                .and_then(|text| num::parse_decimal(text))
                .ok_or_else(|| invalid("a candle without a number"))
        };
        Ok(Candle {
            open_us: time_us(field(0)?).ok_or_else(|| invalid("a candle without a time"))?,
            open: field(5)?,
            high: field(3)?,
            low: field(4)?,
            close: field(2)?,
            volume: field(6)?,
            turnover: Some(field(1)?),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct ContractCandle {
    #[serde(with = "num::dec")]
    t: Decimal,
    #[serde(with = "num::dec")]
    o: Decimal,
    #[serde(with = "num::dec")]
    h: Decimal,
    #[serde(with = "num::dec")]
    l: Decimal,
    #[serde(with = "num::dec")]
    c: Decimal,
    #[serde(with = "num::dec")]
    v: Decimal,
    #[serde(default, with = "num::dec_opt")]
    sum: Option<Decimal>,
}

impl ContractCandle {
    pub fn candle(self, instrument: &Instrument) -> ExchangeResult<Candle> {
        // The turnover of an inverse contract repeats its volume in dollars.
        let inverse = is_inverse(instrument);
        Ok(Candle {
            open_us: time_us(self.t).ok_or_else(|| invalid("a candle without a time"))?,
            open: self.o,
            high: self.h,
            low: self.l,
            close: self.c,
            volume: instrument.from_contracts(self.v),
            turnover: self.sum.filter(|_| !inverse),
        })
    }
}

/// A trade of the market, of either kind.
#[derive(Deserialize)]
pub(crate) struct Traded {
    #[serde(default, with = "num::text_opt")]
    pub id: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    create_time: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    create_time_ms: Option<Decimal>,
    /// Spot.
    side: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    amount: Option<Decimal>,
    /// A contract: the sign says who took.
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(with = "num::dec")]
    price: Decimal,
}

impl Traded {
    pub fn trade(self, instrument: &Instrument) -> ExchangeResult<PublicTrade> {
        let (side, quantity) = match (self.size, self.amount) {
            (Some(size), _) => (
                if size.is_sign_negative() {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                },
                instrument.from_contracts(size.abs()),
            ),
            (None, Some(amount)) => (side(self.side.as_deref().unwrap_or_default())?, amount),
            (None, None) => return Err(invalid("a trade without a size")),
        };
        Ok(PublicTrade {
            id: self.id,
            symbol: instrument.symbol.clone(),
            price: self.price,
            quantity,
            side,
            ts_us: time(self.create_time_ms, self.create_time)
                .ok_or_else(|| invalid("a trade without a time"))?,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotOrder {
    #[serde(with = "num::text")]
    id: String,
    text: Option<String>,
    currency_pair: String,
    /// Of the HTTP API. The stream says `finish_as` only.
    status: Option<String>,
    finish_as: Option<String>,
    #[serde(rename = "type")]
    order_type: Option<String>,
    side: String,
    #[serde(default, with = "num::dec_opt")]
    amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    time_in_force: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    left: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    filled_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    filled_total: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_deal_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    fee_currency: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    create_time_ms: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    create_time: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    update_time_ms: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    update_time: Option<Decimal>,
}

impl SpotOrder {
    pub fn native(&self) -> &str {
        &self.currency_pair
    }

    pub fn order(self, names: Names<'_>) -> ExchangeResult<Order> {
        let symbol = names.listed(&self.currency_pair)?.symbol.clone();
        let side = side(&self.side)?;
        let market = self.order_type.as_deref() == Some("market");
        // A market buy says its amount and what is left in the quote currency.
        let spent_in_quote = market && side == OrderSide::Buy;
        let filled = self
            .filled_amount
            .or_else(|| match (spent_in_quote, self.amount, self.left) {
                (false, Some(amount), Some(left)) => Some(amount - left),
                _ => None,
            })
            .ok_or_else(|| invalid(format!("order {} does not say what filled", self.id)))?;
        let raw = self
            .status
            .clone()
            .or_else(|| self.finish_as.clone())
            .unwrap_or_default();
        let open = match filled.is_zero() {
            true => OrderStatus::New,
            false => OrderStatus::PartiallyFilled,
        };
        let status = match (self.status.as_deref(), self.finish_as.as_deref()) {
            (Some("open"), _) | (None, Some("open")) => open,
            (Some("closed"), _) | (None, Some("filled")) => OrderStatus::Filled,
            (Some("cancelled"), _) => OrderStatus::Cancelled,
            (
                None,
                Some(
                    "cancelled"
                    | "ioc"
                    | "stp"
                    | "poc"
                    | "fok"
                    | "trader_not_enough"
                    | "depth_not_enough"
                    | "small"
                    | "liquidate_cancelled"
                    | "unified_check_failed",
                ),
            ) => OrderStatus::Cancelled,
            _ => OrderStatus::Unknown,
        };
        let mut order = Order::new(&self.id, symbol, side, status, raw);
        order.client_order_id = ours(self.text);
        order.order_type = match self.order_type.as_deref() {
            Some("limit") => Some(OrderType::Limit),
            Some("market") => Some(OrderType::Market),
            _ => None,
        };
        order.price = nonzero(self.price);
        match spent_in_quote {
            true => order.quote_quantity = self.amount,
            false => order.quantity = self.amount,
        }
        order.filled = filled;
        order.avg_price = nonzero(self.avg_deal_price).or_else(|| {
            let total = nonzero(self.filled_total)?;
            total.checked_div(filled)
        });
        order.fee = match (nonzero(self.fee), self.fee_currency) {
            (Some(amount), Some(asset)) => Some(Fee { amount, asset }),
            _ => None,
        };
        order.time_in_force = self.time_in_force.as_deref().and_then(time_in_force);
        order.created_us = time(self.create_time_ms, self.create_time);
        order.updated_us = time(self.update_time_ms, self.update_time);
        Ok(order)
    }
}

#[derive(Deserialize)]
pub(crate) struct ContractOrder {
    #[serde(with = "num::text")]
    id: String,
    /// The id as text, on the stream, where `id` can lose digits.
    id_string: Option<String>,
    contract: String,
    text: Option<String>,
    #[serde(with = "num::dec")]
    pub size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    left: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fill_price: Option<Decimal>,
    tif: Option<String>,
    status: String,
    finish_as: Option<String>,
    auto_size: Option<String>,
    #[serde(default)]
    is_reduce_only: bool,
    #[serde(default)]
    is_close: bool,
    #[serde(default, with = "num::dec_opt")]
    create_time_ms: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    create_time: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    update_time: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    finish_time_ms: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    finish_time: Option<Decimal>,
}

impl ContractOrder {
    pub fn native(&self) -> &str {
        &self.contract
    }

    /// Whether the answer says if this buys or sells.
    pub fn has_side(&self) -> bool {
        self.side().is_ok()
    }

    /// The sign of the size is the side. An order that closes a whole position
    /// has no size of its own.
    fn side(&self) -> ExchangeResult<OrderSide> {
        let sign = [Some(self.size), self.left]
            .into_iter()
            .flatten()
            .find(|size| !size.is_zero());
        match (sign, self.auto_size.as_deref()) {
            (Some(size), _) if size.is_sign_negative() => Ok(OrderSide::Sell),
            (Some(_), _) => Ok(OrderSide::Buy),
            (None, Some("close_long")) => Ok(OrderSide::Sell),
            (None, Some("close_short")) => Ok(OrderSide::Buy),
            _ => Err(invalid(format!("order {} has no side", self.id))),
        }
    }

    pub fn order(self, names: Names<'_>) -> ExchangeResult<Order> {
        let instrument = names.listed(&self.contract)?;
        let side = self.side()?;
        let left = self
            .left
            .ok_or_else(|| invalid(format!("order {} does not say what is left", self.id)))?;
        let filled = instrument.from_contracts((self.size.abs() - left.abs()).max(Decimal::ZERO));
        let raw = match (self.status.as_str(), &self.finish_as) {
            ("finished", Some(how)) => how.clone(),
            _ => self.status.clone(),
        };
        let status = match (self.status.as_str(), self.finish_as.as_deref()) {
            ("open", _) if filled.is_zero() => OrderStatus::New,
            ("open", _) => OrderStatus::PartiallyFilled,
            ("finished", Some("filled")) => OrderStatus::Filled,
            (
                "finished",
                Some(
                    "cancelled" | "ioc" | "reduce_only" | "position_closed" | "reduce_out" | "stp"
                    | "liquidated" | "auto_deleveraged",
                ),
            ) => OrderStatus::Cancelled,
            _ => OrderStatus::Unknown,
        };
        let id = self.id_string.unwrap_or(self.id);
        let mut order = Order::new(&id, instrument.symbol.clone(), side, status, raw);
        order.client_order_id = ours(self.text);
        order.price = nonzero(self.price);
        order.order_type = Some(match order.price {
            Some(_) => OrderType::Limit,
            None => OrderType::Market,
        });
        order.quantity = nonzero(Some(instrument.from_contracts(self.size.abs())));
        order.filled = filled;
        order.avg_price = nonzero(self.fill_price);
        order.time_in_force = self.tif.as_deref().and_then(time_in_force);
        order.reduce_only = self.is_reduce_only || self.is_close;
        order.created_us = time(self.create_time_ms, self.create_time);
        order.updated_us = time(self.finish_time_ms, self.update_time)
            .or_else(|| self.finish_time.and_then(time_us));
        Ok(order)
    }
}

/// An execution of an order of ours, of either kind.
#[derive(Deserialize)]
pub(crate) struct Executed {
    #[serde(default, with = "num::text_opt")]
    id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    trade_id: Option<String>,
    #[serde(with = "num::text")]
    order_id: String,
    currency_pair: Option<String>,
    contract: Option<String>,
    text: Option<String>,
    side: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    fee_currency: Option<String>,
    role: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    create_time_ms: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    create_time: Option<Decimal>,
}

impl Executed {
    pub fn native(&self) -> &str {
        self.contract
            .as_deref()
            .or(self.currency_pair.as_deref())
            .unwrap_or_default()
    }

    pub fn fill(self, names: Names<'_>) -> ExchangeResult<Fill> {
        let instrument = names.listed(self.native())?;
        let (side, quantity, asset) = match names.market {
            MarketType::Swap => {
                let size = self.size.ok_or_else(|| invalid("a fill without a size"))?;
                let side = if size.is_sign_negative() {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                let quantity = instrument.from_contracts(size.abs());
                (side, quantity, instrument.settle.clone())
            }
            MarketType::Spot => (
                side(self.side.as_deref().unwrap_or_default())?,
                self.amount
                    .ok_or_else(|| invalid("a fill without a size"))?,
                self.fee_currency,
            ),
        };
        Ok(Fill {
            fill_id: self
                .trade_id
                .or(self.id)
                .ok_or_else(|| invalid("a fill without an id"))?,
            order_id: self.order_id,
            client_order_id: ours(self.text),
            symbol: instrument.symbol.clone(),
            side,
            price: self.price,
            quantity,
            fee: match (self.fee, asset) {
                (Some(amount), Some(asset)) => Some(Fee { amount, asset }),
                _ => None,
            },
            is_maker: self.role.map(|role| role == "maker"),
            ts_us: time(self.create_time_ms, self.create_time)
                .ok_or_else(|| invalid("a fill without a time"))?,
        })
    }
}

/// What became of one order of a list that was cancelled or changed.
#[derive(Deserialize)]
pub(crate) struct Done {
    pub succeeded: bool,
    pub label: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(flatten)]
    pub order: Changed,
}

/// The order that a change was made to.
#[derive(Deserialize)]
pub(crate) struct Changed {
    #[serde(default, with = "num::text_opt")]
    id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    order_id: Option<String>,
    text: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    update_time_ms: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    update_time: Option<Decimal>,
}

impl Changed {
    pub fn ack(self, asked: &OrderId) -> ExchangeResult<EditAck> {
        let ack = EditAck::kept(NAME, asked, self.order_id.or(self.id), ours(self.text))?;
        Ok(ack.at(time(self.update_time_ms, self.update_time)))
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotAccount {
    pub currency: String,
    #[serde(with = "num::dec")]
    pub available: Decimal,
    #[serde(with = "num::dec")]
    pub locked: Decimal,
}

#[derive(Deserialize)]
pub(crate) struct ContractAccount {
    #[serde(with = "num::dec")]
    pub total: Decimal,
    #[serde(with = "num::dec")]
    pub available: Decimal,
    #[serde(default, with = "num::dec_opt")]
    pub unrealised_pnl: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    pub user: Option<String>,
    position_mode: Option<String>,
    #[serde(default)]
    in_dual_mode: bool,
}

impl ContractAccount {
    pub fn is_dual(&self) -> bool {
        match self.position_mode.as_deref() {
            Some(mode) => mode != "single",
            None => self.in_dual_mode,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Holding {
    pub contract: String,
    #[serde(with = "num::dec")]
    pub size: Decimal,
    /// Zero for cross margin.
    #[serde(with = "num::dec")]
    pub leverage: Decimal,
    #[serde(default, with = "num::dec_opt")]
    pub cross_leverage_limit: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    entry_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liq_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    unrealised_pnl: Option<Decimal>,
    /// `single`, `dual_long` or `dual_short`.
    pub mode: String,
    #[serde(default, with = "num::dec_opt")]
    update_time: Option<Decimal>,
}

impl Holding {
    pub fn is_cross(&self) -> bool {
        self.leverage.is_zero()
    }

    /// `None` for a position of size zero.
    pub fn position(self, names: Names<'_>) -> ExchangeResult<Option<Position>> {
        if self.size.is_zero() {
            return Ok(None);
        }
        let instrument = names.listed(&self.contract)?;
        let cross = self.is_cross();
        let leverage = match cross {
            true => nonzero(self.cross_leverage_limit),
            false => Some(self.leverage),
        };
        Ok(Some(Position {
            symbol: instrument.symbol.clone(),
            side: match self.size.is_sign_negative() {
                true => PositionSide::Short,
                false => PositionSide::Long,
            },
            quantity: instrument.from_contracts(self.size.abs()),
            entry_price: nonzero(self.entry_price),
            mark_price: nonzero(self.mark_price),
            liquidation_price: nonzero(self.liq_price),
            leverage,
            margin_mode: Some(match cross {
                true => MarginMode::Cross,
                false => MarginMode::Isolated,
            }),
            margin: nonzero(self.margin),
            unrealized_pnl: self.unrealised_pnl,
            hedged: self.mode != "single",
            updated_us: self.update_time.and_then(time_us),
        }))
    }
}
