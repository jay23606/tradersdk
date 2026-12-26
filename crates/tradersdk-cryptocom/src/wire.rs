//! What Crypto.com sends, and how it reads in the common types.
//!
//! Numbers come as text. Order and trade ids come as text or as numbers.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

use crate::config::NAME;

/// The part of a message that says what it is.
#[derive(Deserialize)]
pub(crate) struct Head {
    #[serde(default, with = "num::int_opt")]
    pub id: Option<i64>,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default, with = "num::int_opt")]
    pub code: Option<i64>,
    #[serde(default)]
    pub message: Option<String>,
    /// The request, when the server could not read it.
    #[serde(default)]
    pub original: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct Body<T> {
    pub result: T,
}

#[derive(Deserialize)]
pub(crate) struct Rows<T> {
    pub data: Vec<T>,
}

/// The only row of a list that has one.
pub(crate) fn first<T>(rows: Rows<T>, what: &str) -> ExchangeResult<T> {
    rows.data
        .into_iter()
        .next()
        .ok_or_else(|| ExchangeError::invalid_response(NAME, format!("an empty list of {what}")))
}

/// A name of a spot pair, such as `BTC_USDT`, or of a perpetual, such as
/// `BTCUSD-PERP`. Dated futures and the pairs of other venues, with `@` in
/// their names, belong to neither.
pub(crate) fn belongs(market: MarketType, native: &str) -> bool {
    match market {
        MarketType::Swap => native.ends_with("-PERP"),
        MarketType::Spot => native.contains('_') && !native.contains(['-', '@']),
    }
}

/// The instruments a row is read with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    /// Whether a row of this name is one of this market.
    pub fn has(&self, native: &str) -> bool {
        belongs(self.market, native)
    }

    /// The unified symbol. An instrument that is no longer listed keeps the
    /// name the exchange gives it.
    pub fn unified(&self, native: &str) -> String {
        self.book
            .find(NAME, native)
            .map_or_else(|_| native.to_owned(), |found| found.symbol.clone())
    }
}

pub(crate) fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "BUY" | "buy" => Ok(OrderSide::Buy),
        "SELL" | "sell" => Ok(OrderSide::Sell),
        _ => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown side {text:?}"),
        )),
    }
}

/// A price or size that is not there is written as zero.
fn set(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

#[derive(Deserialize)]
pub(crate) struct Listed {
    pub symbol: String,
    #[serde(default)]
    pub inst_type: String,
    base_ccy: String,
    quote_ccy: String,
    #[serde(with = "num::dec")]
    price_tick_size: Decimal,
    #[serde(with = "num::dec")]
    qty_tick_size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    max_leverage: Option<Decimal>,
    tradable: bool,
    #[serde(default, with = "num::dec_opt")]
    contract_size: Option<Decimal>,
}

impl Listed {
    /// Whether this row is an instrument of the market.
    pub fn is_of(&self, market: MarketType) -> bool {
        let kind = match market {
            MarketType::Spot => "CCY_PAIR",
            MarketType::Swap => "PERPETUAL_SWAP",
        };
        self.inst_type == kind && belongs(market, &self.symbol)
    }

    pub fn instrument(self, market: MarketType) -> ExchangeResult<Instrument> {
        // Sizes are sent and read in the base coin.
        if self.contract_size.is_some_and(|size| size != Decimal::ONE) {
            let message = format!("{} has a contract of another size than one", self.symbol);
            return Err(ExchangeError::invalid_response(NAME, message));
        }
        let (base, quote) = (&self.base_ccy, &self.quote_ccy);
        let instrument = match market {
            MarketType::Spot => Instrument::spot(&self.symbol, base, quote),
            MarketType::Swap => Instrument::perp(&self.symbol, base, quote, quote),
        };
        let mut instrument = instrument
            .with_sizes(self.qty_tick_size, None, None)
            .with_tick(self.price_tick_size);
        if market == MarketType::Swap {
            instrument.max_leverage = self.max_leverage.and_then(|most| most.to_u32());
        }
        instrument.active = self.tradable;
        Ok(instrument)
    }
}

/// The ticker of an instrument.
#[derive(Deserialize)]
pub(crate) struct TickerRow {
    #[serde(default, rename = "a", with = "num::dec_opt")]
    last: Option<Decimal>,
    #[serde(default, rename = "b", with = "num::dec_opt")]
    bid: Option<Decimal>,
    #[serde(default, rename = "k", with = "num::dec_opt")]
    ask: Option<Decimal>,
    #[serde(default, rename = "h", with = "num::dec_opt")]
    high: Option<Decimal>,
    #[serde(default, rename = "l", with = "num::dec_opt")]
    low: Option<Decimal>,
    /// Change in 24 hours, as a share.
    #[serde(default, rename = "c", with = "num::dec_opt")]
    change: Option<Decimal>,
    #[serde(default, rename = "v", with = "num::dec_opt")]
    volume: Option<Decimal>,
    #[serde(default, rename = "vv", with = "num::dec_opt")]
    turnover: Option<Decimal>,
    #[serde(default, rename = "oi", with = "num::dec_opt")]
    open_interest: Option<Decimal>,
    #[serde(default, rename = "t", with = "num::ms_opt")]
    pub ts_us: Option<i64>,
}

impl TickerRow {
    /// The exchange gives the traded value in US dollars whatever the quote
    /// currency is, so other pairs have none.
    pub fn ticker(self, instrument: &Instrument) -> Ticker {
        Ticker {
            symbol: instrument.symbol.clone(),
            last: self.last,
            bid: self.bid,
            ask: self.ask,
            mark: None,
            index: None,
            high_24h: self.high,
            low_24h: self.low,
            open_24h: self
                .last
                .zip(self.change)
                .and_then(|(last, change)| instrument.price_before(last, change)),
            volume_24h: self.volume,
            turnover_24h: self.turnover.filter(|_| instrument.quote == "USD"),
            ts_us: self.ts_us,
        }
    }

    /// Open interest is given in the base coin.
    pub fn open_interest(self, symbol: String) -> ExchangeResult<OpenInterest> {
        let quantity = self.open_interest.ok_or_else(|| {
            ExchangeError::invalid_response(NAME, format!("{symbol} has no open interest"))
        })?;
        Ok(OpenInterest {
            symbol,
            quantity,
            value: None,
            ts_us: self.ts_us,
        })
    }
}

/// A level of a book: price, size and number of orders.
#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] pub Decimal,
    #[serde(with = "num::dec")] pub Decimal,
    serde::de::IgnoredAny,
);

#[derive(Deserialize)]
pub(crate) struct Depth {
    bids: Vec<Level>,
    asks: Vec<Level>,
    #[serde(default, rename = "t", with = "num::ms_opt")]
    ts_us: Option<i64>,
}

impl Depth {
    pub fn book(self, symbol: String, depth: usize) -> OrderBook {
        let side = |levels: Vec<Level>| {
            levels
                .into_iter()
                .take(depth)
                .map(|level| BookLevel {
                    price: level.0,
                    quantity: level.1,
                })
                .collect()
        };
        OrderBook {
            symbol,
            bids: side(self.bids),
            asks: side(self.asks),
            sequence: None,
            ts_us: self.ts_us,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct CandleRow {
    #[serde(rename = "t", with = "num::ms")]
    open_us: i64,
    #[serde(rename = "o", with = "num::dec")]
    open: Decimal,
    #[serde(rename = "h", with = "num::dec")]
    high: Decimal,
    #[serde(rename = "l", with = "num::dec")]
    low: Decimal,
    #[serde(rename = "c", with = "num::dec")]
    close: Decimal,
    #[serde(rename = "v", with = "num::dec")]
    volume: Decimal,
}

impl From<CandleRow> for Candle {
    fn from(row: CandleRow) -> Self {
        Candle {
            open_us: row.open_us,
            open: row.open,
            high: row.high,
            low: row.low,
            close: row.close,
            volume: row.volume,
            turnover: None,
        }
    }
}

/// A public trade. The side is that of the taker.
#[derive(Deserialize)]
pub(crate) struct TradeRow {
    #[serde(rename = "d", with = "num::text")]
    pub id: String,
    #[serde(rename = "t", with = "num::ms")]
    pub ts_us: i64,
    #[serde(rename = "p", with = "num::dec")]
    pub price: Decimal,
    #[serde(rename = "q", with = "num::dec")]
    pub quantity: Decimal,
    #[serde(rename = "s")]
    pub side: String,
}

impl TradeRow {
    pub fn trade(self, symbol: String) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: Some(self.id),
            symbol,
            price: self.price,
            quantity: self.quantity,
            side: side(&self.side)?,
            ts_us: self.ts_us,
        })
    }
}

/// A value of a contract at a time, such as a funding rate.
#[derive(Deserialize)]
pub(crate) struct Valuation {
    #[serde(rename = "v", with = "num::dec")]
    pub value: Decimal,
    #[serde(rename = "t", with = "num::ms")]
    pub ts_us: i64,
}

/// An order, ordinary or with a trigger.
#[derive(Deserialize)]
pub(crate) struct OrderRow {
    #[serde(with = "num::text")]
    pub order_id: String,
    #[serde(default, with = "num::text_opt")]
    pub client_oid: Option<String>,
    #[serde(default)]
    order_type: Option<String>,
    #[serde(default)]
    time_in_force: Option<String>,
    side: String,
    #[serde(default)]
    exec_inst: Option<Vec<String>>,
    #[serde(default, with = "num::dec_opt")]
    quantity: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    limit_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    order_value: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cumulative_quantity: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ref_price: Option<Decimal>,
    status: String,
    pub instrument_name: String,
    #[serde(default, with = "num::ms_opt")]
    create_time: Option<i64>,
    /// Nanoseconds.
    #[serde(default, with = "num::int_opt")]
    create_time_ns: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    update_time: Option<i64>,
}

impl OrderRow {
    /// When the order was made.
    pub fn created_us(&self) -> Option<i64> {
        self.create_time_ns
            .map(|nanos| nanos / 1_000)
            .or(self.create_time)
    }

    /// Whether the order waits for a trigger, or did.
    pub fn is_trigger(&self) -> bool {
        matches!(
            self.kind(),
            Some(
                OrderType::StopMarket
                    | OrderType::StopLimit
                    | OrderType::TakeProfitMarket
                    | OrderType::TakeProfitLimit
            )
        )
    }

    fn kind(&self) -> Option<OrderType> {
        Some(match self.order_type.as_deref()? {
            "MARKET" => OrderType::Market,
            "LIMIT" => OrderType::Limit,
            "STOP_LOSS" => OrderType::StopMarket,
            "STOP_LIMIT" => OrderType::StopLimit,
            "TAKE_PROFIT" => OrderType::TakeProfitMarket,
            "TAKE_PROFIT_LIMIT" => OrderType::TakeProfitLimit,
            _ => return None,
        })
    }

    pub fn status(&self) -> OrderStatus {
        match self.status.as_str() {
            "PENDING" => OrderStatus::Pending,
            "NEW" => OrderStatus::New,
            // A partly filled order is an active one.
            "ACTIVE" => match set(self.cumulative_quantity) {
                Some(_) => OrderStatus::PartiallyFilled,
                None => OrderStatus::New,
            },
            "FILLED" => OrderStatus::Filled,
            "CANCELED" => OrderStatus::Cancelled,
            "EXPIRED" => OrderStatus::Expired,
            "REJECTED" => OrderStatus::Rejected,
            _ => OrderStatus::Unknown,
        }
    }

    /// The fee stays empty: the exchange does not say which sign its total has.
    /// Each [`Fill`] has a signed one.
    pub fn order(self, names: Names<'_>) -> ExchangeResult<Order> {
        let mut order = Order::new(
            self.order_id.clone(),
            names.unified(&self.instrument_name),
            side(&self.side)?,
            self.status(),
            self.status.clone(),
        );
        let has = |wanted: &str| self.exec_inst.iter().flatten().any(|flag| flag == wanted);
        order.client_order_id = self.client_oid.clone().filter(|id| !id.is_empty());
        order.order_type = self.kind();
        order.price = set(self.limit_price);
        order.trigger_price = set(self.ref_price);
        order.quantity = set(self.quantity);
        // A market buy by value has no size of its own.
        if order.quantity.is_none() {
            order.quote_quantity = set(self.order_value);
        }
        order.filled = self.cumulative_quantity.unwrap_or_default();
        order.avg_price = set(self.avg_price);
        order.time_in_force = match self.time_in_force.as_deref() {
            Some("GOOD_TILL_CANCEL") if has("POST_ONLY") => Some(TimeInForce::PostOnly),
            Some("GOOD_TILL_CANCEL") => Some(TimeInForce::GTC),
            Some("IMMEDIATE_OR_CANCEL") => Some(TimeInForce::IOC),
            Some("FILL_OR_KILL") => Some(TimeInForce::FOK),
            _ => None,
        };
        order.reduce_only = has("REDUCE_ONLY");
        order.created_us = self.created_us();
        order.updated_us = self.update_time;
        Ok(order)
    }
}

/// One execution of an order of the account.
#[derive(Deserialize)]
pub(crate) struct FillRow {
    #[serde(with = "num::text")]
    pub trade_id: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_oid: Option<String>,
    pub instrument_name: String,
    side: String,
    #[serde(with = "num::dec")]
    traded_price: Decimal,
    #[serde(with = "num::dec")]
    traded_quantity: Decimal,
    /// Negative is a charge.
    #[serde(default, with = "num::dec_opt")]
    fees: Option<Decimal>,
    #[serde(default)]
    fee_instrument_name: Option<String>,
    /// `MAKER` or `TAKER`.
    #[serde(default)]
    taker_side: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    create_time: Option<i64>,
    /// Nanoseconds.
    #[serde(default, with = "num::int_opt")]
    create_time_ns: Option<i64>,
}

impl FillRow {
    pub fn ts_us(&self) -> Option<i64> {
        self.create_time_ns
            .map(|nanos| nanos / 1_000)
            .or(self.create_time)
    }

    pub fn fill(self, names: Names<'_>) -> ExchangeResult<Fill> {
        let ts_us = self.ts_us().ok_or_else(|| {
            ExchangeError::invalid_response(NAME, format!("trade {} has no time", self.trade_id))
        })?;
        let fee = match (self.fees, self.fee_instrument_name) {
            (Some(fees), Some(asset)) => Some(Fee {
                amount: -fees,
                asset,
            }),
            _ => None,
        };
        Ok(Fill {
            fill_id: self.trade_id,
            order_id: self.order_id,
            client_order_id: self.client_oid.filter(|id| !id.is_empty()),
            symbol: names.unified(&self.instrument_name),
            side: side(&self.side)?,
            price: self.traded_price,
            quantity: self.traded_quantity,
            fee,
            is_maker: match self.taker_side.as_deref() {
                Some("MAKER") => Some(true),
                Some("TAKER") => Some(false),
                _ => None,
            },
            ts_us,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct Wallet {
    #[serde(default, with = "num::dec_opt")]
    total_margin_balance: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    total_available_balance: Option<Decimal>,
    #[serde(default)]
    instrument_name: Option<String>,
    #[serde(default)]
    position_balances: Vec<Holding>,
}

#[derive(Deserialize)]
struct Holding {
    instrument_name: String,
    #[serde(with = "num::dec")]
    quantity: Decimal,
    /// What is in use and not there for new orders.
    #[serde(default, with = "num::dec_opt")]
    reserved_qty: Option<Decimal>,
}

impl From<Wallet> for Balances {
    fn from(wallet: Wallet) -> Self {
        let assets = wallet
            .position_balances
            .into_iter()
            .map(|holding| AssetBalance {
                asset: holding.instrument_name,
                total: holding.quantity,
                available: (holding.quantity - holding.reserved_qty.unwrap_or_default())
                    .max(Decimal::ZERO),
            })
            .collect();
        Balances {
            assets,
            equity: wallet.total_margin_balance,
            available: wallet.total_available_balance,
            currency: wallet.instrument_name,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct PositionRow {
    pub instrument_name: String,
    /// In the base coin, negative for a short position.
    #[serde(with = "num::dec")]
    quantity: Decimal,
    #[serde(default, with = "num::dec_opt")]
    open_position_pnl: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    isolation_id: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    update_timestamp_ms: Option<i64>,
}

impl PositionRow {
    /// `None` for an empty row.
    pub fn position(self, names: Names<'_>) -> Option<Position> {
        if self.quantity.is_zero() {
            return None;
        }
        let isolated = self
            .isolation_id
            .is_some_and(|id| id != "0" && !id.is_empty());
        Some(Position {
            symbol: names.unified(&self.instrument_name),
            side: match self.quantity.is_sign_negative() {
                true => PositionSide::Short,
                false => PositionSide::Long,
            },
            quantity: self.quantity.abs(),
            entry_price: None,
            mark_price: None,
            liquidation_price: None,
            leverage: None,
            margin_mode: Some(match isolated {
                true => MarginMode::Isolated,
                false => MarginMode::Cross,
            }),
            margin: None,
            unrealized_pnl: self.open_position_pnl,
            hedged: false,
            updated_us: self.update_timestamp_ms,
        })
    }
}
