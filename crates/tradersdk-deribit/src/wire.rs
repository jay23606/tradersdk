//! What Deribit sends and receives.

use std::fmt::Write;

use rust_decimal::Decimal;
use serde::de::{Deserializer, Error as _};
use serde::Deserialize;
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::{self, plain};

use crate::config::NAME;

/// A number of the exchange, read from its own text. Absent, empty and the word
/// a stop market order has for its price are all nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct Num(pub Option<Decimal>);

impl<'de> Deserialize<'de> for Num {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        match raw.get().trim_matches('"') {
            "" | "null" | "market_price" => Ok(Self(None)),
            text => num::parse_decimal(text)
                .map(|value| Self(Some(value)))
                .ok_or_else(|| D::Error::custom(format!("not a number: {text}"))),
        }
    }
}

impl Num {
    pub fn need(self, field: &str) -> ExchangeResult<Decimal> {
        self.0
            .ok_or_else(|| ExchangeError::invalid_response(NAME, format!("no {field}")))
    }

    /// The value when it says something: zero stands for "none" in prices.
    pub fn above_zero(self) -> Option<Decimal> {
        self.0.filter(|value| *value > Decimal::ZERO)
    }
}

pub(crate) fn us(time_ms: i64) -> i64 {
    time_ms.saturating_mul(1_000)
}

/// Reads JSON text into a row. Rows are read from text and never from a parsed
/// tree, which would have turned the numbers into floats.
pub(crate) fn read<'a, T: Deserialize<'a>>(text: &'a str, what: &str) -> ExchangeResult<T> {
    serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("{what}: {error}")))
}

// Requests.

#[derive(Debug, Clone)]
pub(crate) enum Arg {
    Text(String),
    /// Written with all its digits, never through a float.
    Number(Decimal),
    Int(i64),
    Bool(bool),
    Texts(Vec<String>),
    List(Vec<Params>),
}

/// The parameters of a call, the same for a query, a POST body and a socket
/// message.
#[derive(Debug, Clone, Default)]
pub(crate) struct Params(Vec<(&'static str, Arg)>);

impl Params {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, name: &'static str, arg: Arg) -> Self {
        self.set(name, arg);
        self
    }

    pub fn set(&mut self, name: &'static str, arg: Arg) {
        self.0.push((name, arg));
    }

    pub fn text(self, name: &'static str, value: impl Into<String>) -> Self {
        self.with(name, Arg::Text(value.into()))
    }

    pub fn number(self, name: &'static str, value: Decimal) -> Self {
        self.with(name, Arg::Number(value))
    }

    pub fn int(self, name: &'static str, value: i64) -> Self {
        self.with(name, Arg::Int(value))
    }

    pub fn flag(self, name: &'static str, value: bool) -> Self {
        self.with(name, Arg::Bool(value))
    }

    pub fn json(&self) -> String {
        let mut text = String::from("{");
        for (index, (name, arg)) in self.0.iter().enumerate() {
            if index > 0 {
                text.push(',');
            }
            let _ = write!(text, "{}:{}", quoted(name), arg.json());
        }
        text.push('}');
        text
    }

    /// For a GET request. Lists of objects are never sent this way.
    pub fn query(&self) -> String {
        let pairs = self.0.iter().map(|(name, arg)| {
            let value = match arg {
                Arg::Text(text) => percent_encode(text),
                Arg::Number(value) => plain(*value),
                Arg::Int(value) => value.to_string(),
                Arg::Bool(value) => value.to_string(),
                Arg::Texts(_) | Arg::List(_) => percent_encode(&arg.json()),
            };
            format!("{name}={value}")
        });
        pairs.collect::<Vec<_>>().join("&")
    }
}

impl Arg {
    fn json(&self) -> String {
        let list = |items: Vec<String>| format!("[{}]", items.join(","));
        match self {
            Self::Text(text) => quoted(text),
            Self::Number(value) => plain(*value),
            Self::Int(value) => value.to_string(),
            Self::Bool(value) => value.to_string(),
            Self::Texts(texts) => list(texts.iter().map(|text| quoted(text)).collect()),
            Self::List(items) => list(items.iter().map(Params::json).collect()),
        }
    }
}

fn quoted(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

/// A JSON-RPC request. The id is made of letters and digits, so it needs no
/// escaping of its own.
pub(crate) fn message(id: &str, method: &str, params: &Params) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","id":{},"method":{},"params":{}}}"#,
        quoted(id),
        quoted(method),
        params.json()
    )
}

// Instruments.

#[derive(Deserialize)]
pub(crate) struct InstrumentRow {
    pub instrument_name: String,
    kind: String,
    #[serde(default)]
    settlement_period: String,
    base_currency: String,
    quote_currency: String,
    #[serde(default)]
    settlement_currency: Option<String>,
    #[serde(default)]
    tick_size: Num,
    #[serde(default)]
    tick_size_steps: Vec<TickStep>,
    #[serde(default)]
    min_trade_amount: Num,
    #[serde(default)]
    contract_size: Num,
    #[serde(default)]
    max_leverage: Num,
    is_active: bool,
    state: Option<String>,
    instrument_id: Option<i64>,
}

#[derive(Deserialize)]
struct TickStep {
    above_price: Num,
    tick_size: Num,
}

impl InstrumentRow {
    /// Spot pairs and perpetual contracts. Options, combos and dated futures are
    /// left out.
    pub fn is_covered(&self, market: MarketType) -> bool {
        match market {
            MarketType::Spot => self.kind == "spot",
            MarketType::Swap => self.kind == "future" && self.settlement_period == "perpetual",
        }
    }

    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let (base, quote) = (&self.base_currency, &self.quote_currency);
        let name = self.instrument_name.clone();
        let mut instrument = match self.kind.as_str() {
            "spot" => Instrument::spot(name, base, quote),
            _ => {
                let settle = self.settlement_currency.as_deref().ok_or_else(|| {
                    ExchangeError::invalid_response(NAME, "a contract without settlement_currency")
                })?;
                Instrument::perp(name, base, quote, settle)
                    .with_contract_size(self.contract_size.need("contract_size")?)
            }
        };
        let tick = self.tick_size.need("tick_size")?;
        instrument.price_rule = match self.tick_size_steps.is_empty() {
            true => PriceRule::Tick(tick),
            false => {
                let mut bands = vec![PriceBand {
                    from: Decimal::ZERO,
                    tick,
                }];
                for step in &self.tick_size_steps {
                    bands.push(PriceBand {
                        from: step.above_price.need("above_price")?,
                        tick: step.tick_size.need("tick_size")?,
                    });
                }
                PriceRule::Bands(bands)
            }
        };
        // Sizes move in steps of the smallest size.
        let smallest = self.min_trade_amount.need("min_trade_amount")?;
        let mut instrument = instrument.with_sizes(smallest, Some(smallest), None);
        instrument.native_id = self.instrument_id.map(|id| id.to_string());
        instrument.max_leverage = self
            .max_leverage
            .0
            .and_then(|leverage| u32::try_from(leverage.trunc().mantissa()).ok());
        instrument.active =
            self.is_active && self.state.as_deref().is_none_or(|state| state == "open");
        Ok(instrument)
    }
}

/// Turns the native names of one market into unified symbols.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
}

impl Names<'_> {
    /// An instrument this adapter does not list, a dated future for example,
    /// keeps its own name.
    pub fn unified(&self, native: &str) -> String {
        self.book
            .all()
            .iter()
            .find(|instrument| instrument.native == native)
            .map_or_else(|| native.to_owned(), |instrument| instrument.symbol.clone())
    }
}

// Market data.

#[derive(Deserialize)]
pub(crate) struct TickerRow {
    timestamp: Option<i64>,
    #[serde(default)]
    last_price: Num,
    #[serde(default)]
    best_bid_price: Num,
    #[serde(default)]
    best_ask_price: Num,
    #[serde(default)]
    mark_price: Num,
    #[serde(default)]
    index_price: Num,
    #[serde(default)]
    open_interest: Num,
    #[serde(default)]
    funding_8h: Num,
    #[serde(default)]
    stats: Stats,
}

#[derive(Deserialize, Default)]
struct Stats {
    #[serde(default)]
    high: Num,
    #[serde(default)]
    low: Num,
    /// Change in 24 hours, per cent.
    #[serde(default)]
    price_change: Num,
    #[serde(default)]
    volume: Num,
    #[serde(default)]
    volume_usd: Num,
    #[serde(default)]
    volume_notional: Num,
}

/// Funding is taken every eight hours' worth at a time in the rate that is
/// quoted, though the exchange charges it continuously.
const EIGHT_HOURS_US: i64 = 8 * 3_600_000_000;

impl TickerRow {
    pub fn ticker(self, instrument: &Instrument) -> Ticker {
        // Sizes of an inverse contract are in the quote currency, dollars.
        let inverse = instrument.kind == InstrumentKind::Inverse;
        let stats = self.stats;
        let (volume, turnover) = match inverse {
            true => (stats.volume_usd.0, stats.volume_usd.0),
            false => (
                stats.volume.0,
                stats.volume_notional.0.or(stats.volume_usd.0),
            ),
        };
        let last = self.last_price.above_zero();
        let open = last.zip(stats.price_change.0).and_then(|(last, change)| {
            instrument.price_before(last, change / Decimal::ONE_HUNDRED)
        });
        Ticker {
            symbol: instrument.symbol.clone(),
            last,
            bid: self.best_bid_price.above_zero(),
            ask: self.best_ask_price.above_zero(),
            mark: self.mark_price.above_zero(),
            index: self.index_price.above_zero(),
            high_24h: stats.high.above_zero(),
            low_24h: stats.low.above_zero(),
            open_24h: open,
            volume_24h: volume,
            turnover_24h: turnover,
            ts_us: self.timestamp.map(us),
        }
    }

    /// The eight hour rate, due at the next of 00:00, 08:00 and 16:00 UTC.
    pub fn funding(&self, instrument: &Instrument) -> ExchangeResult<FundingRate> {
        let now = us(self
            .timestamp
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "a ticker without timestamp"))?);
        Ok(FundingRate {
            symbol: instrument.symbol.clone(),
            rate: self.funding_8h.need("funding_8h")?,
            funding_us: (now.div_euclid(EIGHT_HOURS_US) + 1) * EIGHT_HOURS_US,
            interval_us: Some(EIGHT_HOURS_US),
        })
    }

    pub fn open_interest(&self, instrument: &Instrument) -> ExchangeResult<OpenInterest> {
        let quantity = self.open_interest.need("open_interest")?;
        let value = match instrument.kind {
            InstrumentKind::Inverse => Some(quantity),
            _ => self
                .mark_price
                .above_zero()
                .and_then(|mark| quantity.checked_mul(mark)),
        };
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            value,
            ts_us: self.timestamp.map(us),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct BookRow {
    change_id: u64,
    timestamp: Option<i64>,
    bids: Vec<(Num, Num)>,
    asks: Vec<(Num, Num)>,
}

impl BookRow {
    pub fn book(self, symbol: String, depth: usize) -> ExchangeResult<OrderBook> {
        let side = |levels: Vec<(Num, Num)>| {
            levels
                .into_iter()
                .take(depth)
                .map(|(price, quantity)| {
                    Ok(BookLevel {
                        price: price.need("price")?,
                        quantity: quantity.need("amount")?,
                    })
                })
                .collect::<ExchangeResult<Vec<_>>>()
        };
        Ok(OrderBook {
            symbol,
            bids: side(self.bids)?,
            asks: side(self.asks)?,
            sequence: Some(self.change_id),
            ts_us: self.timestamp.map(us),
        })
    }
}

/// Candles come as one list for each field.
#[derive(Deserialize)]
pub(crate) struct Chart {
    #[serde(default)]
    ticks: Vec<i64>,
    #[serde(default)]
    open: Vec<Num>,
    #[serde(default)]
    high: Vec<Num>,
    #[serde(default)]
    low: Vec<Num>,
    #[serde(default)]
    close: Vec<Num>,
    #[serde(default)]
    volume: Vec<Num>,
    #[serde(default)]
    cost: Vec<Num>,
}

impl Chart {
    /// Oldest first. `volume` is in the base currency and `cost` in dollars,
    /// which is what sizes of an inverse contract are in.
    pub fn candles(self, instrument: &Instrument) -> ExchangeResult<Vec<Candle>> {
        let inverse = instrument.kind == InstrumentKind::Inverse;
        let size = match inverse {
            true => &self.cost,
            false => &self.volume,
        };
        let at = |column: &[Num], index: usize, field: &str| {
            column.get(index).copied().unwrap_or_default().need(field)
        };
        self.ticks
            .iter()
            .enumerate()
            .map(|(index, tick)| {
                Ok(Candle {
                    open_us: us(*tick),
                    open: at(&self.open, index, "open")?,
                    high: at(&self.high, index, "high")?,
                    low: at(&self.low, index, "low")?,
                    close: at(&self.close, index, "close")?,
                    volume: at(size, index, "volume")?,
                    turnover: self.cost.get(index).and_then(|cost| cost.0),
                })
            })
            .collect()
    }
}

#[derive(Deserialize)]
pub(crate) struct Trades {
    pub trades: Vec<Box<RawValue>>,
}

#[derive(Deserialize)]
pub(crate) struct TradeRow {
    trade_id: String,
    timestamp: i64,
    price: Num,
    amount: Num,
    direction: String,
}

pub(crate) fn side(direction: &str) -> ExchangeResult<OrderSide> {
    match direction {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        other => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown direction {other}"),
        )),
    }
}

impl TradeRow {
    pub fn trade(self, symbol: String) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: Some(self.trade_id),
            symbol,
            price: self.price.need("price")?,
            quantity: self.amount.need("amount")?,
            side: side(&self.direction)?,
            ts_us: us(self.timestamp),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct FundingRow {
    timestamp: i64,
    interest_1h: Num,
}

impl FundingRow {
    /// One hour of the continuous funding.
    pub fn rate(&self, symbol: String) -> ExchangeResult<FundingRate> {
        Ok(FundingRate {
            symbol,
            rate: self.interest_1h.need("interest_1h")?,
            funding_us: us(self.timestamp),
            interval_us: Some(3_600_000_000),
        })
    }
}

// The account.

#[derive(Deserialize)]
pub(crate) struct Summaries {
    pub summaries: Vec<Summary>,
}

#[derive(Deserialize)]
pub(crate) struct Summary {
    currency: String,
    equity: Num,
    available_funds: Num,
}

impl Summaries {
    pub fn balances(self) -> ExchangeResult<Balances> {
        let assets = self.summaries.into_iter().map(|row| {
            Ok(AssetBalance {
                asset: row.currency,
                total: row.equity.need("equity")?,
                available: row.available_funds.need("available_funds")?,
            })
        });
        Ok(Balances {
            assets: assets.collect::<ExchangeResult<Vec<_>>>()?,
            ..Balances::default()
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct PositionRow {
    pub instrument_name: String,
    direction: String,
    #[serde(default)]
    size: Num,
    #[serde(default)]
    size_currency: Num,
    #[serde(default)]
    average_price: Num,
    #[serde(default)]
    mark_price: Num,
    #[serde(default)]
    estimated_liquidation_price: Num,
    #[serde(default)]
    leverage: Num,
    #[serde(default)]
    initial_margin: Num,
    #[serde(default)]
    floating_profit_loss: Num,
}

impl PositionRow {
    /// Nothing for a position that is closed.
    pub fn position(self, names: Names<'_>) -> ExchangeResult<Option<Position>> {
        let size = self.size.need("size")?;
        if size.is_zero() || self.direction == "zero" {
            return Ok(None);
        }
        let side = match self.direction.as_str() {
            "buy" => PositionSide::Long,
            "sell" => PositionSide::Short,
            other => {
                let message = format!("unknown direction {other}");
                return Err(ExchangeError::invalid_response(NAME, message));
            }
        };
        // `size` is in dollars for every future. A linear future, which has a
        // pair for its name, is traded in the base currency, given apart.
        let linear = self.instrument_name.contains('_');
        let quantity = match linear {
            true => self.size_currency.need("size_currency")?,
            false => size,
        };
        Ok(Some(Position {
            symbol: names.unified(&self.instrument_name),
            side,
            quantity: quantity.abs(),
            entry_price: self.average_price.above_zero(),
            mark_price: self.mark_price.above_zero(),
            liquidation_price: self.estimated_liquidation_price.above_zero(),
            leverage: self.leverage.above_zero(),
            margin_mode: None,
            margin: self.initial_margin.0,
            unrealized_pnl: self.floating_profit_loss.0,
            hedged: false,
            updated_us: None,
        }))
    }
}

#[derive(Deserialize)]
pub(crate) struct OrderRow {
    pub order_id: String,
    pub order_state: String,
    pub order_type: String,
    original_order_type: Option<String>,
    time_in_force: Option<String>,
    pub instrument_name: String,
    creation_timestamp: Option<i64>,
    last_update_timestamp: Option<i64>,
    direction: String,
    #[serde(default)]
    pub price: Num,
    #[serde(default)]
    pub trigger_price: Num,
    pub label: Option<String>,
    #[serde(default)]
    post_only: bool,
    #[serde(default)]
    pub reject_post_only: bool,
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default)]
    pub amount: Num,
    #[serde(default)]
    filled_amount: Num,
    #[serde(default)]
    average_price: Num,
}

impl OrderRow {
    pub fn status(&self) -> OrderStatus {
        let filled = self.filled_amount.above_zero().is_some();
        match self.order_state.as_str() {
            "open" if filled => OrderStatus::PartiallyFilled,
            "open" | "untriggered" | "triggered" => OrderStatus::New,
            "filled" => OrderStatus::Filled,
            "rejected" => OrderStatus::Rejected,
            "cancelled" => OrderStatus::Cancelled,
            _ => OrderStatus::Unknown,
        }
    }

    pub fn avg_price(&self) -> Option<Decimal> {
        self.average_price.above_zero()
    }

    pub fn filled(&self) -> Option<Decimal> {
        self.filled_amount.0
    }

    pub fn created_us(&self) -> Option<i64> {
        self.creation_timestamp.map(us)
    }

    pub fn label(&self) -> Option<String> {
        self.label.clone().filter(|label| !label.is_empty())
    }

    pub fn order(&self, names: Names<'_>) -> ExchangeResult<Order> {
        let mut order = Order::new(
            &self.order_id,
            names.unified(&self.instrument_name),
            side(&self.direction)?,
            self.status(),
            &self.order_state,
        );
        let order_type = self
            .original_order_type
            .as_ref()
            .unwrap_or(&self.order_type);
        order.order_type = match order_type.as_str() {
            "limit" | "market_limit" => Some(OrderType::Limit),
            "market" => Some(OrderType::Market),
            "stop_limit" => Some(OrderType::StopLimit),
            "stop_market" => Some(OrderType::StopMarket),
            "take_limit" => Some(OrderType::TakeProfitLimit),
            "take_market" => Some(OrderType::TakeProfitMarket),
            "trailing_stop" => Some(OrderType::TrailingStop),
            _ => None,
        };
        order.time_in_force = match self.time_in_force.as_deref() {
            Some("good_til_cancelled") if self.post_only => Some(TimeInForce::PostOnly),
            Some("good_til_cancelled") => Some(TimeInForce::GTC),
            Some("immediate_or_cancel") => Some(TimeInForce::IOC),
            Some("fill_or_kill") => Some(TimeInForce::FOK),
            _ => None,
        };
        order.client_order_id = self.label();
        // A market order has the price of its band here, not one that was asked.
        let priced = !matches!(
            order.order_type,
            Some(OrderType::Market | OrderType::StopMarket | OrderType::TakeProfitMarket)
        );
        order.price = self.price.above_zero().filter(|_| priced);
        order.trigger_price = self.trigger_price.above_zero();
        order.quantity = self.amount.above_zero();
        order.filled = self.filled_amount.0.unwrap_or_default();
        order.avg_price = self.avg_price();
        order.reduce_only = self.reduce_only;
        order.created_us = self.created_us();
        order.updated_us = self.last_update_timestamp.map(us);
        Ok(order)
    }
}

/// What a new or changed order is answered with.
#[derive(Deserialize)]
pub(crate) struct Placed {
    pub order: OrderRow,
}

#[derive(Deserialize)]
pub(crate) struct FillRow {
    trade_id: String,
    order_id: String,
    instrument_name: String,
    timestamp: i64,
    direction: String,
    price: Num,
    amount: Num,
    liquidity: Option<String>,
    #[serde(default)]
    fee: Num,
    fee_currency: Option<String>,
    label: Option<String>,
}

impl FillRow {
    pub fn id(&self) -> &str {
        &self.trade_id
    }

    pub fn ts_us(&self) -> i64 {
        us(self.timestamp)
    }

    pub fn fill(self, names: Names<'_>) -> ExchangeResult<Fill> {
        let fee = self
            .fee
            .0
            .zip(self.fee_currency)
            .map(|(amount, asset)| Fee { amount, asset });
        Ok(Fill {
            fill_id: self.trade_id,
            order_id: self.order_id,
            client_order_id: self.label.filter(|label| !label.is_empty()),
            symbol: names.unified(&self.instrument_name),
            side: side(&self.direction)?,
            price: self.price.need("price")?,
            quantity: self.amount.need("amount")?,
            fee,
            is_maker: match self.liquidity.as_deref() {
                Some("M") => Some(true),
                Some("T") => Some(false),
                _ => None,
            },
            ts_us: us(self.timestamp),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_keep_every_digit() {
        let read = |text: &str| serde_json::from_str::<Num>(text).unwrap().0;
        let long = "0.123456789012345678";
        assert_eq!(read(long).map(plain).as_deref(), Some(long));
        assert_eq!(read("1e-8").map(plain).as_deref(), Some("0.00000001"));
        assert_eq!(read(r#""market_price""#), None);
        assert_eq!(read("null"), None);
        let params = Params::new().number("price", read(long).unwrap());
        assert_eq!(params.json(), format!(r#"{{"price":{long}}}"#));
    }

    #[test]
    fn parameters_are_written_for_a_query_and_a_body() {
        let params = Params::new()
            .text("label", "a b&c")
            .int("count", 3)
            .flag("reduce_only", true);
        assert_eq!(params.query(), "label=a%20b%26c&count=3&reduce_only=true");
        assert_eq!(
            params.json(),
            r#"{"label":"a b&c","count":3,"reduce_only":true}"#
        );
    }
}
