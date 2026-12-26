//! Rows XT sends, and what they become.
//!
//! Spot sizes are in coins. Contract sizes are in contracts and are turned into
//! coins here, so nothing above sees a contract.

use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    MarginMode, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
};
use tradersdk_core::num;

use crate::config::NAME;

/// Unified names of the instruments, to translate rows with.
pub(crate) struct Names<'a>(pub &'a InstrumentBook);

impl Names<'_> {
    /// The instrument of a native name. Lists of the account can name one that
    /// is delisted or not offered.
    pub fn find(&self, native: &str) -> Option<&Instrument> {
        self.0
            .all()
            .iter()
            .find(|instrument| instrument.native == native)
            .map(|instrument| &**instrument)
    }

    pub fn symbol(&self, native: &str) -> String {
        match self.find(native) {
            Some(instrument) => instrument.symbol.clone(),
            None => native.to_owned(),
        }
    }

    /// A contract of unknown size cannot be converted to coins.
    pub fn coins(&self, native: &str, contracts: Decimal) -> ExchangeResult<Decimal> {
        match self.find(native) {
            Some(instrument) => Ok(instrument.from_contracts(contracts)),
            None => Err(bad(format!("no contract size for {native}"))),
        }
    }
}

fn bad(message: String) -> ExchangeError {
    ExchangeError::invalid_response(NAME, message)
}

/// XT writes zero for a price or a size it does not have.
fn positive(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| *value > Decimal::ZERO)
}

/// A direction that is neither of the two is an error, never a guess.
pub(crate) fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "BUY" => Ok(OrderSide::Buy),
        "SELL" => Ok(OrderSide::Sell),
        other => Err(bad(format!("unknown side {other:?}"))),
    }
}

pub(crate) fn position_side(text: &str) -> ExchangeResult<PositionSide> {
    match text {
        "LONG" => Ok(PositionSide::Long),
        "SHORT" => Ok(PositionSide::Short),
        other => Err(bad(format!("unknown position side {other:?}"))),
    }
}

/// The states of spot and contract orders.
pub(crate) fn status(state: &str) -> OrderStatus {
    match state {
        "NEW" => OrderStatus::New,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED"
        | "CANCELLED"
        | "PARTIALLY_CANCELED"
        | "USER_REVOCATION"
        | "PLATFORM_REVOCATION" => OrderStatus::Cancelled,
        "REJECTED" | "DELEGATION_FAILED" => OrderStatus::Rejected,
        "EXPIRED" => OrderStatus::Expired,
        _ => OrderStatus::Unknown,
    }
}

pub(crate) fn order_type(text: &str) -> Option<OrderType> {
    match text {
        "LIMIT" => Some(OrderType::Limit),
        "MARKET" => Some(OrderType::Market),
        _ => None,
    }
}

pub(crate) fn time_in_force(text: &str) -> Option<TimeInForce> {
    match text {
        "GTC" => Some(TimeInForce::GTC),
        "IOC" => Some(TimeInForce::IOC),
        "FOK" => Some(TimeInForce::FOK),
        "GTX" => Some(TimeInForce::PostOnly),
        _ => None,
    }
}

fn fee(amount: Option<Decimal>, asset: Option<String>) -> Option<Fee> {
    let asset = asset.filter(|asset| !asset.is_empty())?;
    Some(Fee {
        amount: amount.filter(|amount| !amount.is_zero())?,
        asset: asset.to_uppercase(),
    })
}

// Instruments.

#[derive(Deserialize)]
pub(crate) struct SpotSymbols {
    pub symbols: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotSymbol {
    symbol: String,
    state: String,
    trading_enabled: bool,
    openapi_enabled: bool,
    base_currency: String,
    quote_currency: String,
    #[serde(with = "num::int")]
    price_precision: i64,
    #[serde(with = "num::int")]
    quantity_precision: i64,
    #[serde(with = "num::int")]
    quote_currency_precision: i64,
    #[serde(default)]
    filters: Vec<Filter>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Filter {
    filter: String,
    #[serde(default, with = "num::dec_opt")]
    min: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    tick_size: Option<Decimal>,
}

/// One step of a number with this many decimals.
fn step(decimals: i64) -> ExchangeResult<Decimal> {
    u32::try_from(decimals)
        .ok()
        .and_then(|scale| Decimal::try_new(1, scale).ok())
        .ok_or_else(|| bad(format!("{decimals} decimals")))
}

impl SpotSymbol {
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let find = |name: &str| self.filters.iter().find(|filter| filter.filter == name);
        let price = find("PRICE");
        let quantity = find("QUANTITY");
        let tick = match price.and_then(|filter| positive(filter.tick_size)) {
            Some(tick) => tick,
            None => step(self.price_precision)?,
        };
        let qty_step = match quantity.and_then(|filter| positive(filter.tick_size)) {
            Some(tick) => tick,
            None => step(self.quantity_precision)?,
        };
        let min_qty = quantity
            .and_then(|filter| positive(filter.min))
            .map_or(qty_step, |min| min.max(qty_step));
        let max_qty = quantity.and_then(|filter| positive(filter.max));
        let mut instrument =
            Instrument::spot(&self.symbol, &self.base_currency, &self.quote_currency)
                .with_tick(tick)
                .with_sizes(qty_step, Some(min_qty), max_qty);
        instrument.quote_step = step(self.quote_currency_precision)?;
        instrument.min_notional = find("QUOTE_QTY").and_then(|filter| positive(filter.min));
        instrument.active = self.state == "ONLINE" && self.trading_enabled && self.openapi_enabled;
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Contract {
    symbol: String,
    contract_type: String,
    underlying_type: String,
    #[serde(with = "num::dec")]
    contract_size: Decimal,
    #[serde(default)]
    trade_switch: bool,
    #[serde(default)]
    open_switch: bool,
    #[serde(default)]
    is_open_api: bool,
    #[serde(default, with = "num::int_opt")]
    state: Option<i64>,
    base_coin: String,
    quote_coin: String,
    #[serde(with = "num::dec")]
    min_step_price: Decimal,
    #[serde(default, with = "num::dec_opt")]
    min_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_notional: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_limit_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_market_order_qty: Option<Decimal>,
}

impl Contract {
    /// Whether it is a USDT margined perpetual, and not a dated contract.
    pub fn is_linear_perpetual(&self) -> bool {
        self.contract_type == "PERPETUAL" && self.underlying_type == "U_BASED"
    }

    pub fn instrument(self) -> Instrument {
        let mut instrument = Instrument::perp(
            &self.symbol,
            &self.base_coin,
            &self.quote_coin,
            &self.quote_coin,
        )
        .with_contract_size(self.contract_size)
        .with_tick(self.min_step_price)
        .with_lots(
            Decimal::ONE,
            Some(positive(self.min_qty).unwrap_or(Decimal::ONE)),
            positive(self.max_limit_order_qty),
        );
        instrument.max_market_qty =
            positive(self.max_market_order_qty).map(|most| instrument.from_contracts(most));
        instrument.min_notional = positive(self.min_notional);
        instrument.active = self.trade_switch
            && self.open_switch
            && self.is_open_api
            && self.state.unwrap_or(0) == 0;
        instrument
    }
}

// Market data.

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotTime {
    #[serde(with = "num::ms")]
    pub server_time: i64,
}

#[derive(Deserialize)]
pub(crate) struct SpotTicker {
    #[serde(default, with = "num::ms_opt")]
    t: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    c: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    o: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    l: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    q: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    v: Option<Decimal>,
}

impl SpotTicker {
    pub fn ticker(self, symbol: &str) -> Ticker {
        Ticker {
            symbol: symbol.to_owned(),
            last: positive(self.c),
            open_24h: positive(self.o),
            high_24h: positive(self.h),
            low_24h: positive(self.l),
            volume_24h: self.q,
            turnover_24h: self.v,
            ts_us: self.t,
            ..Ticker::default()
        }
    }
}

/// The best prices of a spot symbol, a list of their own.
#[derive(Deserialize)]
pub(crate) struct SpotBest {
    #[serde(default, with = "num::dec_opt")]
    bp: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ap: Option<Decimal>,
}

impl SpotBest {
    pub fn add_to(self, ticker: &mut Ticker) {
        ticker.bid = positive(self.bp);
        ticker.ask = positive(self.ap);
    }
}

#[derive(Deserialize)]
pub(crate) struct ContractTicker {
    #[serde(default, with = "num::ms_opt")]
    t: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    c: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bp: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ap: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    m: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    i: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    o: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    l: Option<Decimal>,
    /// Volume in contracts.
    #[serde(default, with = "num::dec_opt")]
    a: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    v: Option<Decimal>,
}

impl ContractTicker {
    pub fn ticker(self, instrument: &Instrument) -> Ticker {
        Ticker {
            symbol: instrument.symbol.clone(),
            last: positive(self.c),
            bid: positive(self.bp),
            ask: positive(self.ap),
            mark: positive(self.m),
            index: positive(self.i),
            open_24h: positive(self.o),
            high_24h: positive(self.h),
            low_24h: positive(self.l),
            volume_24h: self.a.map(|contracts| instrument.from_contracts(contracts)),
            turnover_24h: self.v,
            ts_us: self.t,
        }
    }
}

/// A price and a size.
#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] pub Decimal,
    #[serde(with = "num::dec")] pub Decimal,
);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotBook {
    #[serde(with = "num::int")]
    pub last_update_id: i64,
    #[serde(default, with = "num::ms_opt")]
    pub timestamp: Option<i64>,
    #[serde(default)]
    pub bids: Vec<Level>,
    #[serde(default)]
    pub asks: Vec<Level>,
}

#[derive(Deserialize)]
pub(crate) struct ContractBook {
    #[serde(with = "num::int")]
    pub u: i64,
    #[serde(default, with = "num::ms_opt")]
    pub t: Option<i64>,
    #[serde(default)]
    pub b: Vec<Level>,
    #[serde(default)]
    pub a: Vec<Level>,
}

#[derive(Deserialize)]
pub(crate) struct SpotTrade {
    #[serde(with = "num::text")]
    i: String,
    #[serde(with = "num::ms")]
    t: i64,
    #[serde(with = "num::dec")]
    p: Decimal,
    #[serde(with = "num::dec")]
    q: Decimal,
    /// The buyer was the maker, so the taker sold.
    b: bool,
}

impl SpotTrade {
    pub fn trade(self, symbol: &str) -> PublicTrade {
        PublicTrade {
            id: Some(self.i),
            symbol: symbol.to_owned(),
            price: self.p,
            quantity: self.q,
            side: match self.b {
                true => OrderSide::Sell,
                false => OrderSide::Buy,
            },
            ts_us: self.t,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct ContractTrade {
    #[serde(with = "num::ms")]
    t: i64,
    #[serde(with = "num::dec")]
    p: Decimal,
    #[serde(with = "num::dec")]
    a: Decimal,
    /// The side of the taker: `BID` bought, `ASK` sold.
    m: String,
}

impl ContractTrade {
    pub fn trade(self, instrument: &Instrument) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: None,
            symbol: instrument.symbol.clone(),
            price: self.p,
            quantity: instrument.from_contracts(self.a),
            side: match self.m.as_str() {
                "BID" => OrderSide::Buy,
                "ASK" => OrderSide::Sell,
                other => return Err(bad(format!("unknown side {other:?}"))),
            },
            ts_us: self.t,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct Kline {
    #[serde(with = "num::ms")]
    t: i64,
    #[serde(with = "num::dec")]
    o: Decimal,
    #[serde(with = "num::dec")]
    h: Decimal,
    #[serde(with = "num::dec")]
    l: Decimal,
    #[serde(with = "num::dec")]
    c: Decimal,
    /// Volume of a spot candle, in coins.
    #[serde(default, with = "num::dec_opt")]
    q: Option<Decimal>,
    /// Volume of a contract candle, in contracts.
    #[serde(default, with = "num::dec_opt")]
    a: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    v: Option<Decimal>,
}

impl Kline {
    pub fn candle(self, instrument: &Instrument) -> ExchangeResult<Candle> {
        let volume = match instrument.market_type == MarketType::Spot {
            true => self.q,
            false => self.a.map(|contracts| instrument.from_contracts(contracts)),
        };
        Ok(Candle {
            open_us: self.t,
            open: self.o,
            high: self.h,
            low: self.l,
            close: self.c,
            volume: volume.ok_or_else(|| bad("a candle without a volume".to_owned()))?,
            turnover: self.v,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Funding {
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
    #[serde(with = "num::ms")]
    next_collection_time: i64,
    /// Hours, on this endpoint.
    #[serde(default, with = "num::int_opt")]
    collection_internal: Option<i64>,
}

impl Funding {
    pub fn rate(self, symbol: &str) -> FundingRate {
        FundingRate {
            symbol: symbol.to_owned(),
            rate: self.funding_rate,
            funding_us: self.next_collection_time,
            interval_us: self.collection_internal.map(|hours| hours * 3_600_000_000),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PastFunding {
    #[serde(with = "num::text")]
    pub id: String,
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
    #[serde(with = "num::ms")]
    pub created_time: i64,
    /// Seconds, on this endpoint.
    #[serde(default, with = "num::int_opt")]
    collection_internal: Option<i64>,
}

impl PastFunding {
    pub fn rate(self, symbol: &str) -> FundingRate {
        FundingRate {
            symbol: symbol.to_owned(),
            rate: self.funding_rate,
            funding_us: self.created_time,
            interval_us: self.collection_internal.map(|seconds| seconds * 1_000_000),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Interest {
    /// In coins.
    #[serde(with = "num::dec")]
    open_interest: Decimal,
    #[serde(default, with = "num::dec_opt")]
    open_interest_usd: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    time: Option<i64>,
}

impl Interest {
    pub fn interest(self, symbol: &str) -> OpenInterest {
        OpenInterest {
            symbol: symbol.to_owned(),
            quantity: self.open_interest,
            value: self.open_interest_usd,
            ts_us: self.time,
        }
    }
}

// Orders.

/// A page of a list that is walked by the id of its last item.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Cursor<T> {
    #[serde(default)]
    pub has_next: bool,
    #[serde(default = "Vec::new")]
    pub items: Vec<T>,
}

/// A page of a list that is walked by its number.
#[derive(Deserialize)]
pub(crate) struct Page<T> {
    #[serde(default = "Vec::new")]
    pub items: Vec<T>,
    #[serde(default, with = "num::int_opt")]
    pub total: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotOrder {
    pub symbol: String,
    #[serde(with = "num::text")]
    pub order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    side: String,
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    time_in_force: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    pub price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub orig_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    orig_quote_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    executed_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trade_base: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    fee_currency: Option<String>,
    state: String,
    #[serde(default, with = "num::ms_opt")]
    time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

impl SpotOrder {
    pub fn order(self, names: &Names) -> ExchangeResult<Order> {
        let mut order = Order::new(
            self.order_id,
            names.symbol(&self.symbol),
            side(&self.side)?,
            status(&self.state),
            self.state.clone(),
        );
        order.client_order_id = self.client_order_id;
        order.order_type = self.kind.as_deref().and_then(order_type);
        order.time_in_force = self.time_in_force.as_deref().and_then(time_in_force);
        order.price = positive(self.price);
        order.quantity = positive(self.orig_qty);
        order.quote_quantity = positive(self.orig_quote_qty);
        // A market buy is ordered in money, and `tradeBase` is what it got.
        order.filled = self.trade_base.or(self.executed_qty).unwrap_or_default();
        order.avg_price = positive(self.avg_price);
        order.fee = fee(self.fee, self.fee_currency);
        order.created_us = self.time;
        order.updated_us = self.updated_time.or(self.time);
        Ok(order)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContractOrder {
    pub symbol: String,
    #[serde(with = "num::text")]
    pub order_id: String,
    #[serde(default, with = "num::text_opt")]
    pub client_order_id: Option<String>,
    order_side: String,
    #[serde(default)]
    position_side: Option<String>,
    #[serde(default)]
    order_type: Option<String>,
    #[serde(default)]
    time_in_force: Option<String>,
    /// In contracts, like every size of this row.
    #[serde(default, with = "num::dec_opt")]
    pub price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub orig_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    executed_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub trigger_profit_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub trigger_stop_price: Option<Decimal>,
    state: String,
    #[serde(default, with = "num::ms_opt")]
    created_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

/// An order that sells a long or buys back a short can only close.
pub(crate) fn closes(side: OrderSide, position: PositionSide) -> bool {
    matches!(
        (position, side),
        (PositionSide::Long, OrderSide::Sell) | (PositionSide::Short, OrderSide::Buy)
    )
}

impl ContractOrder {
    pub fn order(self, names: &Names) -> ExchangeResult<Order> {
        let side = side(&self.order_side)?;
        let coins = |contracts: Decimal| names.coins(&self.symbol, contracts);
        let quantity = positive(self.orig_qty).map(coins).transpose()?;
        let filled = positive(self.executed_qty).map(coins).transpose()?;
        let mut order = Order::new(
            self.order_id,
            names.symbol(&self.symbol),
            side,
            status(&self.state),
            self.state.clone(),
        );
        if let Some(position) = self
            .position_side
            .as_deref()
            .filter(|side| !side.is_empty())
        {
            order.reduce_only = closes(side, position_side(position)?);
        }
        order.client_order_id = self.client_order_id;
        order.order_type = self.order_type.as_deref().and_then(order_type);
        order.time_in_force = self.time_in_force.as_deref().and_then(time_in_force);
        order.price = positive(self.price);
        order.quantity = quantity;
        order.filled = filled.unwrap_or_default();
        order.avg_price = positive(self.avg_price);
        order.created_us = self.created_time;
        order.updated_us = self.updated_time.or(self.created_time);
        Ok(order)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotFill {
    symbol: String,
    #[serde(with = "num::text")]
    pub trade_id: String,
    #[serde(with = "num::text")]
    order_id: String,
    order_side: String,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    quantity: Decimal,
    #[serde(default)]
    taker_maker: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    fee_currency: Option<String>,
    #[serde(with = "num::ms")]
    time: i64,
}

impl SpotFill {
    pub fn fill(self, names: &Names) -> ExchangeResult<Fill> {
        Ok(Fill {
            fill_id: self.trade_id,
            order_id: self.order_id,
            client_order_id: None,
            symbol: names.symbol(&self.symbol),
            side: side(&self.order_side)?,
            price: self.price,
            quantity: self.quantity,
            fee: fee(self.fee, self.fee_currency),
            is_maker: self.taker_maker.as_deref().map(|role| role == "MAKER"),
            ts_us: self.time,
        })
    }
}

/// A trade of a contract order. It does not say which side it was.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContractFill {
    pub symbol: String,
    #[serde(with = "num::text")]
    pub order_id: String,
    #[serde(with = "num::text")]
    exec_id: String,
    #[serde(default)]
    pub order_side: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    quantity: Decimal,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    fee_coin: Option<String>,
    #[serde(default)]
    taker_maker: Option<String>,
    #[serde(with = "num::ms")]
    pub timestamp: i64,
}

impl ContractFill {
    pub fn fill(
        self,
        names: &Names,
        side: OrderSide,
        client_order_id: Option<String>,
    ) -> ExchangeResult<Fill> {
        Ok(Fill {
            quantity: names.coins(&self.symbol, self.quantity)?,
            symbol: names.symbol(&self.symbol),
            fill_id: self.exec_id,
            order_id: self.order_id,
            client_order_id,
            side,
            price: self.price,
            fee: fee(self.fee, self.fee_coin),
            is_maker: self
                .taker_maker
                .as_deref()
                .map(|role| role.eq_ignore_ascii_case("MAKER")),
            ts_us: self.timestamp,
        })
    }
}

// The account.

#[derive(Deserialize)]
pub(crate) struct SpotBalances {
    pub assets: Vec<SpotBalance>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotBalance {
    currency: String,
    #[serde(with = "num::dec")]
    available_amount: Decimal,
    #[serde(with = "num::dec")]
    total_amount: Decimal,
}

impl SpotBalance {
    pub fn balance(self) -> AssetBalance {
        AssetBalance {
            asset: self.currency.to_uppercase(),
            total: self.total_amount,
            available: self.available_amount,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContractBalance {
    coin: String,
    #[serde(with = "num::dec")]
    wallet_balance: Decimal,
    #[serde(with = "num::dec")]
    available_balance: Decimal,
}

impl ContractBalance {
    pub fn balance(self) -> AssetBalance {
        AssetBalance {
            asset: self.coin.to_uppercase(),
            total: self.wallet_balance,
            available: self.available_balance,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContractPosition {
    pub symbol: String,
    position_side: String,
    #[serde(default)]
    position_type: Option<String>,
    #[serde(with = "num::dec")]
    position_size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    entry_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cal_mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    break_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    isolated_margin: Option<Decimal>,
    #[serde(default, rename = "floatingPL", with = "num::dec_opt")]
    floating_pl: Option<Decimal>,
}

impl ContractPosition {
    /// `None` for a side with nothing open.
    pub fn position(self, names: &Names) -> ExchangeResult<Option<Position>> {
        if self.position_size.is_zero() {
            return Ok(None);
        }
        let margin_mode = match self.position_type.as_deref() {
            Some("CROSSED") => Some(MarginMode::Cross),
            Some("ISOLATED") => Some(MarginMode::Isolated),
            _ => None,
        };
        Ok(Some(Position {
            quantity: names.coins(&self.symbol, self.position_size.abs())?,
            symbol: names.symbol(&self.symbol),
            side: position_side(&self.position_side)?,
            entry_price: positive(self.entry_price),
            mark_price: positive(self.cal_mark_price),
            liquidation_price: positive(self.break_price),
            leverage: positive(self.leverage),
            margin_mode,
            margin: positive(self.isolated_margin),
            unrealized_pnl: self.floating_pl,
            hedged: true,
            updated_us: None,
        }))
    }
}
