//! What Gemini sends, and what it means in unified types.

use std::sync::Arc;

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

use crate::config::NAME;

/// The instruments to read rows of one market with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    /// The instrument of a symbol of Gemini, in any case. `None` for a symbol
    /// of the other market or one that is not listed.
    pub fn instrument(&self, native: &str) -> Option<Arc<Instrument>> {
        let native = native.to_uppercase();
        let found = self.book.find(NAME, &native).ok()?;
        (found.native == native && found.market_type == self.market).then_some(found)
    }
}

/// A number that comes alone in a list.
#[derive(Deserialize, Clone, Copy)]
pub(crate) struct Number(#[serde(with = "num::dec")] pub Decimal);

/// A row of the symbol details.
#[derive(Deserialize)]
pub(crate) struct SymbolRow {
    pub symbol: String,
    base_currency: String,
    quote_currency: String,
    /// Step of a size.
    #[serde(with = "num::dec")]
    tick_size: Decimal,
    /// Step of a price.
    #[serde(with = "num::dec")]
    quote_increment: Decimal,
    #[serde(default, with = "num::dec_opt")]
    min_order_size: Option<Decimal>,
    status: String,
    product_type: String,
    #[serde(default)]
    contract_type: Option<String>,
    #[serde(default)]
    contract_price_currency: Option<String>,
}

impl SymbolRow {
    /// The instrument, when it is of this market and of a kind the crate covers.
    pub fn instrument(&self, market: MarketType) -> Option<Instrument> {
        let native = self.symbol.as_str();
        let (base, quote) = (&self.base_currency, &self.quote_currency);
        let instrument = match (market, self.product_type.as_str()) {
            (MarketType::Spot, "spot") => Instrument::spot(native, base, quote),
            (MarketType::Swap, "swap") if self.contract_type.as_deref() == Some("linear") => {
                // The currency that holds the collateral.
                let settle = self.contract_price_currency.as_deref().unwrap_or(quote);
                Instrument::perp(native, base, quote, settle)
            }
            _ => return None,
        };
        let mut instrument = instrument
            .with_sizes(self.tick_size, self.min_order_size, None)
            .with_tick(self.quote_increment);
        instrument.active = matches!(self.status.as_str(), "open" | "limit_only" | "post_only");
        Some(instrument)
    }
}

/// The book over HTTP.
#[derive(Deserialize)]
pub(crate) struct Depth {
    pub bids: Vec<LevelRow>,
    pub asks: Vec<LevelRow>,
}

#[derive(Deserialize)]
pub(crate) struct LevelRow {
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub amount: Decimal,
}

pub(crate) fn levels(rows: Vec<LevelRow>, depth: usize) -> Vec<BookLevel> {
    rows.into_iter()
        .take(depth)
        .map(|row| BookLevel {
            price: row.price,
            quantity: row.amount,
        })
        .collect()
}

/// `/v1/pubticker`.
#[derive(Deserialize)]
pub(crate) struct PubTicker {
    #[serde(default, with = "num::dec_opt")]
    pub bid: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub ask: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub last: Option<Decimal>,
    /// The traded size under the name of the base coin, the value under the
    /// name of the quote currency, and the time.
    pub volume: serde_json::Map<String, Value>,
}

impl PubTicker {
    pub fn volume_of(&self, currency: &str) -> Option<Decimal> {
        match self.volume.get(currency)? {
            Value::String(text) => num::parse_decimal(text),
            Value::Number(number) => num::parse_decimal(&number.to_string()),
            _ => None,
        }
    }

    pub fn time_us(&self) -> Option<i64> {
        self.volume.get("timestamp")?.as_i64().map(|ms| ms * 1_000)
    }
}

/// `/v2/ticker`.
#[derive(Deserialize)]
pub(crate) struct DayTicker {
    #[serde(default, with = "num::dec_opt")]
    pub open: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub high: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub low: Option<Decimal>,
}

/// `/v1/riskstats`.
#[derive(Deserialize)]
pub(crate) struct RiskStats {
    #[serde(default, with = "num::dec_opt")]
    pub mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub index_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub open_interest: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub open_interest_notional: Option<Decimal>,
}

/// A public trade.
#[derive(Deserialize)]
pub(crate) struct TradeRow {
    #[serde(rename = "timestampms")]
    pub time_ms: i64,
    #[serde(with = "num::text")]
    pub tid: String,
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub amount: Decimal,
    #[serde(rename = "type")]
    pub kind: String,
}

impl TradeRow {
    /// `None` for a trade without a taker, such as one of an auction.
    pub fn trade(self, symbol: String) -> Option<PublicTrade> {
        Some(PublicTrade {
            side: side(&self.kind)?,
            id: Some(self.tid),
            symbol,
            price: self.price,
            quantity: self.amount,
            ts_us: self.time_ms * 1_000,
        })
    }
}

/// A candle: open time in milliseconds, open, high, low, close, size.
pub(crate) type CandleRow = (i64, Number, Number, Number, Number, Number);

pub(crate) fn candle(row: CandleRow) -> Candle {
    let (time_ms, open, high, low, close, volume) = row;
    Candle {
        open_us: time_ms * 1_000,
        open: open.0,
        high: high.0,
        low: low.0,
        close: close.0,
        volume: volume.0,
        turnover: None,
    }
}

#[derive(Deserialize)]
pub(crate) struct BalanceRow {
    pub currency: String,
    #[serde(with = "num::dec")]
    pub amount: Decimal,
    #[serde(with = "num::dec")]
    pub available: Decimal,
}

#[derive(Deserialize)]
pub(crate) struct PositionRow {
    pub symbol: String,
    #[serde(default)]
    pub instrument_type: Option<String>,
    /// Signed, in base coins.
    #[serde(with = "num::dec")]
    pub quantity: Decimal,
    #[serde(default, with = "num::dec_opt")]
    pub average_cost: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub unrealised_pnl: Option<Decimal>,
}

impl PositionRow {
    /// `None` for a row of spot, a closed position or an unknown symbol.
    pub fn position(self, names: Names<'_>) -> Option<Position> {
        if self.instrument_type.as_deref() == Some("spot") || self.quantity.is_zero() {
            return None;
        }
        let instrument = names.instrument(&self.symbol)?;
        let side = match self.quantity.is_sign_positive() {
            true => PositionSide::Long,
            false => PositionSide::Short,
        };
        Some(Position {
            symbol: instrument.symbol.clone(),
            side,
            quantity: self.quantity.abs(),
            entry_price: price(self.average_cost),
            mark_price: price(self.mark_price),
            liquidation_price: None,
            leverage: None,
            margin_mode: None,
            margin: None,
            unrealized_pnl: self.unrealised_pnl,
            hedged: false,
            updated_us: None,
        })
    }
}

/// An order as HTTP gives it.
#[derive(Deserialize)]
pub(crate) struct OrderRow {
    #[serde(with = "num::text")]
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    pub symbol: String,
    pub side: String,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default, with = "num::dec_opt")]
    pub price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub stop_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub avg_execution_price: Option<Decimal>,
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(default, rename = "timestampms")]
    pub time_ms: Option<i64>,
    pub is_live: bool,
    pub is_cancelled: bool,
    #[serde(default, with = "num::dec_opt")]
    pub executed_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub original_amount: Option<Decimal>,
}

impl OrderRow {
    /// The state from the two flags of Gemini, with the text for it.
    pub fn state(&self) -> (OrderStatus, &'static str) {
        let filled = self.executed_amount.unwrap_or_default();
        let whole = self
            .original_amount
            .is_some_and(|size| size > Decimal::ZERO && filled >= size);
        match (self.is_live, self.is_cancelled) {
            (true, true) => (OrderStatus::Unknown, "live,cancelled"),
            (true, false) if filled > Decimal::ZERO => (OrderStatus::PartiallyFilled, "live"),
            (true, false) => (OrderStatus::New, "live"),
            // An order that filled at once can carry the flag of a cancel.
            (false, true) if whole => (OrderStatus::Filled, "cancelled"),
            (false, true) => (OrderStatus::Cancelled, "cancelled"),
            (false, false) if whole => (OrderStatus::Filled, "closed"),
            (false, false) => (OrderStatus::Unknown, "closed"),
        }
    }

    /// `None` for an order of the other market.
    pub fn order(self, names: Names<'_>) -> ExchangeResult<Option<Order>> {
        let Some(instrument) = names.instrument(&self.symbol) else {
            return Ok(None);
        };
        let side =
            side(&self.side).ok_or_else(|| invalid(format!("unknown side {}", self.side)))?;
        let (status, raw) = self.state();
        let mut order = Order::new(self.order_id, instrument.symbol.clone(), side, status, raw);
        order.client_order_id = self.client_order_id.filter(|id| !id.is_empty());
        order.order_type = match self.kind.as_str() {
            "exchange limit" => Some(OrderType::Limit),
            "exchange stop limit" => Some(OrderType::StopLimit),
            "exchange market" => Some(OrderType::Market),
            _ => None,
        };
        order.price = price(self.price);
        order.trigger_price = price(self.stop_price);
        order.quantity = self.original_amount;
        order.filled = self.executed_amount.unwrap_or_default();
        order.avg_price = price(self.avg_execution_price);
        order.time_in_force = lifetime(&self.options, order.order_type);
        order.created_us = self.time_ms.map(|ms| ms * 1_000);
        Ok(Some(order))
    }
}

/// The lifetime that the options of an order name.
fn lifetime(options: &[String], kind: Option<OrderType>) -> Option<TimeInForce> {
    for option in options {
        match option.as_str() {
            "maker-or-cancel" => return Some(TimeInForce::PostOnly),
            "immediate-or-cancel" => return Some(TimeInForce::IOC),
            "fill-or-kill" => return Some(TimeInForce::FOK),
            _ => {}
        }
    }
    (kind == Some(OrderType::Limit)).then_some(TimeInForce::GTC)
}

/// An own execution of `/v1/mytrades`.
#[derive(Deserialize)]
pub(crate) struct FillRow {
    #[serde(with = "num::text")]
    pub tid: String,
    #[serde(with = "num::text")]
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub amount: Decimal,
    #[serde(default, with = "num::dec_opt")]
    pub fee_amount: Option<Decimal>,
    #[serde(default)]
    pub fee_currency: Option<String>,
    #[serde(default)]
    pub aggressor: Option<bool>,
    #[serde(rename = "timestampms")]
    pub time_ms: i64,
    /// `full` marks a trade that was broken.
    #[serde(default, rename = "break")]
    pub broken: Option<String>,
}

impl FillRow {
    /// `None` for a broken trade, an order of the other market or an unknown
    /// symbol. `asked` is the symbol of the request, for a row without one.
    pub fn fill(self, names: Names<'_>, asked: Option<&str>) -> ExchangeResult<Option<Fill>> {
        if self.broken.as_deref() == Some("full") {
            return Ok(None);
        }
        let native = self.symbol.as_deref().or(asked);
        let native = native.ok_or_else(|| invalid("a fill without a symbol"))?;
        let Some(instrument) = names.instrument(native) else {
            return Ok(None);
        };
        let side =
            side(&self.kind).ok_or_else(|| invalid(format!("unknown side {}", self.kind)))?;
        Ok(Some(Fill {
            fill_id: self.tid,
            order_id: self.order_id,
            client_order_id: self.client_order_id.filter(|id| !id.is_empty()),
            symbol: instrument.symbol.clone(),
            side,
            price: self.price,
            quantity: self.amount,
            fee: match (self.fee_amount, self.fee_currency) {
                (Some(amount), Some(asset)) => Some(Fee { amount, asset }),
                _ => None,
            },
            is_maker: self.aggressor.map(|aggressor| !aggressor),
            ts_us: self.time_ms * 1_000,
        }))
    }
}

/// The side of a word of Gemini, in any case.
pub(crate) fn side(text: &str) -> Option<OrderSide> {
    match text.to_ascii_lowercase().as_str() {
        "buy" => Some(OrderSide::Buy),
        "sell" => Some(OrderSide::Sell),
        _ => None,
    }
}

/// A price that is there: Gemini writes zero for none.
pub(crate) fn price(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|price| !price.is_zero())
}

pub(crate) fn invalid(message: impl Into<String>) -> ExchangeError {
    ExchangeError::invalid_response(NAME, message)
}
