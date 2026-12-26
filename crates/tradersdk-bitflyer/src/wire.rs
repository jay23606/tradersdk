//! The rows of bitFlyer and what they mean in the crate.

use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

use crate::config::NAME;
use crate::time::parse_us;

/// Most that one size step can be: bitFlyer has no address for its rules, and
/// it shows sizes with up to 8 decimals.
const SIZE_STEP: Decimal = Decimal::from_parts(1, 0, 0, false, 8);

/// Decimals of prices and the smallest size, by product. From public data and
/// the help pages: bitFlyer publishes no rules over the API.
type Rule = (&'static str, u32, Option<(u32, u32)>);

const RULES: [Rule; 9] = [
    ("BTC_JPY", 0, Some((1, 3))),
    ("ETH_JPY", 0, Some((1, 2))),
    ("FX_BTC_JPY", 0, Some((1, 3))),
    ("XRP_JPY", 2, Some((1, 1))),
    ("XLM_JPY", 3, Some((1, 1))),
    ("MONA_JPY", 3, Some((1, 1))),
    ("ELF_JPY", 2, None),
    ("ETH_BTC", 5, Some((1, 2))),
    ("BCH_BTC", 5, Some((1, 2))),
];

pub(crate) fn invalid(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, what.to_string())
}

fn time(text: &str) -> ExchangeResult<i64> {
    parse_us(text).ok_or_else(|| invalid(format!("a time that cannot be read: {text}")))
}

fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "BUY" => Ok(OrderSide::Buy),
        "SELL" => Ok(OrderSide::Sell),
        other => Err(invalid(format!("an unknown side: {other:?}"))),
    }
}

/// bitFlyer writes 0 for a price that an order does not have.
fn price(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|price| !price.is_zero())
}

#[derive(Deserialize)]
pub(crate) struct Market {
    pub product_code: String,
    pub market_type: String,
}

impl Market {
    /// The instrument, when the product belongs to this market.
    pub fn instrument(&self, market: MarketType) -> Option<Instrument> {
        let code = self.product_code.as_str();
        let (pair, swap) = match self.market_type.as_str() {
            "Spot" => (code, false),
            "FX" => (code.strip_prefix("FX_")?, true),
            _ => return None,
        };
        if swap != (market == MarketType::Swap) {
            return None;
        }
        let (base, quote) = pair.split_once('_')?;
        let mut instrument = match swap {
            true => Instrument::perp(code, base, quote, quote),
            false => Instrument::spot(code, base, quote),
        };
        instrument.qty_step = SIZE_STEP;
        if let Some((_, decimals, min)) = RULES.iter().find(|(name, ..)| *name == code) {
            let min = min.map(|(units, scale)| Decimal::new(i64::from(units), scale));
            instrument = instrument
                .with_tick(Decimal::new(1, *decimals))
                .with_sizes(SIZE_STEP, min, None);
        }
        Some(instrument)
    }
}

/// How rows name instruments.
pub(crate) fn symbol(book: &InstrumentBook, native: &str) -> String {
    book.find(NAME, native)
        .map_or_else(|_| native.to_owned(), |found| found.symbol.clone())
}

#[derive(Deserialize)]
pub(crate) struct TickerRow {
    pub timestamp: String,
    #[serde(default, with = "num::dec_opt")]
    pub best_bid: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub best_ask: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub ltp: Option<Decimal>,
    /// The volume of this product. `volume` of `BTC_JPY` also counts the CFD.
    #[serde(default, with = "num::dec_opt")]
    pub volume_by_product: Option<Decimal>,
}

impl TickerRow {
    pub fn ticker(self, symbol: String) -> ExchangeResult<Ticker> {
        Ok(Ticker {
            symbol,
            last: price(self.ltp),
            bid: price(self.best_bid),
            ask: price(self.best_ask),
            mark: None,
            index: None,
            high_24h: None,
            low_24h: None,
            open_24h: None,
            volume_24h: self.volume_by_product,
            turnover_24h: None,
            ts_us: Some(time(&self.timestamp)?),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct Level {
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub size: Decimal,
}

#[derive(Deserialize)]
pub(crate) struct Board {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

impl Board {
    /// The best `depth` levels of each side. A level with the price 0 is a
    /// market order that waits, not a price.
    pub fn book(self, symbol: String, depth: u32) -> OrderBook {
        let levels = |side: Vec<Level>| {
            let mut levels: Vec<BookLevel> = side
                .into_iter()
                .filter(|level| level.price > Decimal::ZERO && level.size > Decimal::ZERO)
                .map(|level| BookLevel {
                    price: level.price,
                    quantity: level.size,
                })
                .collect();
            levels.sort_by_key(|level| level.price);
            levels
        };
        let mut bids = levels(self.bids);
        bids.reverse();
        let mut asks = levels(self.asks);
        bids.truncate(depth as usize);
        asks.truncate(depth as usize);
        OrderBook {
            symbol,
            bids,
            asks,
            sequence: None,
            ts_us: None,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct TradeRow {
    pub id: i64,
    /// Empty for the trades of an auction, which have no taker.
    pub side: String,
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub size: Decimal,
    pub exec_date: String,
}

impl TradeRow {
    pub fn trade(&self, symbol: String) -> ExchangeResult<Option<PublicTrade>> {
        if self.side.is_empty() {
            return Ok(None);
        }
        Ok(Some(PublicTrade {
            id: Some(self.id.to_string()),
            symbol,
            price: self.price,
            quantity: self.size,
            side: side(&self.side)?,
            ts_us: time(&self.exec_date)?,
        }))
    }
}

/// bitFlyer settles the funding of the CFD every 8 hours.
pub(crate) const FUNDING_US: i64 = 8 * 3_600 * 1_000_000;

#[derive(Deserialize)]
pub(crate) struct FundingNow {
    #[serde(with = "num::dec")]
    pub current_funding_rate: Decimal,
    pub next_funding_rate_settledate: String,
}

impl FundingNow {
    pub fn rate(self, symbol: String) -> ExchangeResult<FundingRate> {
        Ok(FundingRate {
            symbol,
            rate: self.current_funding_rate,
            funding_us: time(&self.next_funding_rate_settledate)?,
            interval_us: Some(FUNDING_US),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct FundingPast {
    pub calculation_date: String,
    pub settlement_date: String,
    #[serde(with = "num::dec")]
    pub rate: Decimal,
}

impl FundingPast {
    pub fn calculated_us(&self) -> ExchangeResult<i64> {
        time(&self.calculation_date)
    }

    pub fn rate(&self, symbol: String) -> ExchangeResult<FundingRate> {
        Ok(FundingRate {
            symbol,
            rate: self.rate,
            funding_us: time(&self.settlement_date)?,
            interval_us: Some(FUNDING_US),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct BalanceRow {
    pub currency_code: String,
    #[serde(with = "num::dec")]
    pub amount: Decimal,
    #[serde(with = "num::dec")]
    pub available: Decimal,
}

/// The money of the CFD account, in yen.
#[derive(Deserialize)]
pub(crate) struct Collateral {
    #[serde(with = "num::dec")]
    pub collateral: Decimal,
    #[serde(with = "num::dec")]
    pub open_position_pnl: Decimal,
    #[serde(with = "num::dec")]
    pub require_collateral: Decimal,
}

impl From<Collateral> for Balances {
    fn from(row: Collateral) -> Self {
        let equity = row.collateral + row.open_position_pnl;
        // An open profit is not counted before it is taken.
        let free = equity.min(row.collateral) - row.require_collateral;
        let available = free.max(Decimal::ZERO);
        Self {
            assets: vec![AssetBalance {
                asset: "JPY".into(),
                total: row.collateral,
                available,
            }],
            equity: Some(equity),
            available: Some(available),
            currency: Some("JPY".into()),
        }
    }
}

/// One lot of an open position. bitFlyer lists every opening fill apart.
#[derive(Deserialize)]
pub(crate) struct PositionRow {
    pub side: String,
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    pub leverage: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub require_collateral: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub pnl: Option<Decimal>,
    pub open_date: String,
}

/// The lots of one instrument as one position.
pub(crate) fn position(symbol: String, lots: &[PositionRow]) -> ExchangeResult<Option<Position>> {
    let mut net = Decimal::ZERO;
    for lot in lots {
        match side(&lot.side)? {
            OrderSide::Buy => net += lot.size,
            OrderSide::Sell => net -= lot.size,
        }
    }
    if net.is_zero() {
        return Ok(None);
    }
    let long = net > Decimal::ZERO;
    let (mut size, mut value, mut updated) = (Decimal::ZERO, Decimal::ZERO, 0);
    for lot in lots {
        updated = updated.max(time(&lot.open_date)?);
        if (side(&lot.side)? == OrderSide::Buy) == long {
            size += lot.size;
            value += lot.size * lot.price;
        }
    }
    let sum = |field: fn(&PositionRow) -> Option<Decimal>| {
        lots.iter()
            .map(field)
            .try_fold(Decimal::ZERO, |sum, value| Some(sum + value?))
    };
    Ok(Some(Position {
        symbol,
        side: match long {
            true => PositionSide::Long,
            false => PositionSide::Short,
        },
        quantity: net.abs(),
        entry_price: value
            .checked_div(size)
            .map(|price| price.round_dp(8).normalize()),
        mark_price: None,
        liquidation_price: None,
        leverage: lots.first().and_then(|lot| lot.leverage),
        margin_mode: None,
        margin: sum(|lot| lot.require_collateral),
        unrealized_pnl: sum(|lot| lot.pnl),
        hedged: false,
        updated_us: Some(updated),
    }))
}

fn status(state: &str, filled: Decimal) -> OrderStatus {
    match state {
        "ACTIVE" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "ACTIVE" => OrderStatus::New,
        "COMPLETED" => OrderStatus::Filled,
        "CANCELED" => OrderStatus::Cancelled,
        "EXPIRED" => OrderStatus::Expired,
        "REJECTED" => OrderStatus::Rejected,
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

#[derive(Deserialize)]
pub(crate) struct OrderRow {
    /// 0 while the order is open.
    #[serde(default)]
    pub id: i64,
    pub child_order_id: String,
    pub child_order_acceptance_id: String,
    pub product_code: String,
    pub side: String,
    #[serde(default)]
    pub child_order_type: String,
    #[serde(default, with = "num::dec_opt")]
    pub price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub average_price: Option<Decimal>,
    #[serde(with = "num::dec")]
    pub size: Decimal,
    pub child_order_state: String,
    pub child_order_date: String,
    #[serde(with = "num::dec")]
    pub executed_size: Decimal,
    pub time_in_force: Option<String>,
}

impl OrderRow {
    pub fn created_us(&self) -> ExchangeResult<i64> {
        time(&self.child_order_date)
    }

    /// The order id is the acceptance id: the answer to a new order has no
    /// other one.
    pub fn order(&self, book: &InstrumentBook) -> ExchangeResult<Order> {
        let mut order = Order::new(
            &self.child_order_acceptance_id,
            symbol(book, &self.product_code),
            side(&self.side)?,
            status(&self.child_order_state, self.executed_size),
            &self.child_order_state,
        );
        order.order_type = order_type(&self.child_order_type);
        order.price = price(self.price);
        order.quantity = Some(self.size);
        order.filled = self.executed_size;
        order.avg_price = price(self.average_price);
        order.time_in_force = match self.time_in_force.as_deref() {
            Some("GTC") => Some(TimeInForce::GTC),
            Some("IOC") => Some(TimeInForce::IOC),
            Some("FOK") => Some(TimeInForce::FOK),
            _ => None,
        };
        order.created_us = Some(self.created_us()?);
        Ok(order)
    }
}

#[derive(Deserialize)]
pub(crate) struct FillRow {
    pub id: i64,
    pub side: String,
    #[serde(with = "num::dec")]
    pub price: Decimal,
    #[serde(with = "num::dec")]
    pub size: Decimal,
    pub exec_date: String,
    pub child_order_acceptance_id: String,
}

impl FillRow {
    pub fn time_us(&self) -> ExchangeResult<i64> {
        time(&self.exec_date)
    }

    /// The commission is left out: bitFlyer does not say in which coin it is.
    pub fn fill(&self, symbol: String) -> ExchangeResult<Fill> {
        Ok(Fill {
            fill_id: self.id.to_string(),
            order_id: self.child_order_acceptance_id.clone(),
            client_order_id: None,
            symbol,
            side: side(&self.side)?,
            price: self.price,
            quantity: self.size,
            fee: None,
            is_maker: None,
            ts_us: self.time_us()?,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct Created {
    pub child_order_acceptance_id: String,
}
