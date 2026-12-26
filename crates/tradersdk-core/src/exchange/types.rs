//! What exchange calls return.
//!
//! Prices and sizes are decimals. Sizes are in base coins, on inverse
//! perpetuals in the quote currency, never in contracts. Times are
//! microseconds since 1970 and their names end in `_us`. A value the exchange
//! did not send is `None`, never zero.

use crate::error::ExchangeError;
use crate::models::{MarginMode, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Prices and 24-hour statistics of an instrument.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Ticker {
    /// Unified symbol.
    pub symbol: String,
    /// Price of the last trade.
    pub last: Option<Decimal>,
    /// Best bid.
    pub bid: Option<Decimal>,
    /// Best ask.
    pub ask: Option<Decimal>,
    /// Mark price.
    pub mark: Option<Decimal>,
    /// Index price.
    pub index: Option<Decimal>,
    /// Highest price in 24 hours.
    pub high_24h: Option<Decimal>,
    /// Lowest price in 24 hours.
    pub low_24h: Option<Decimal>,
    /// Price 24 hours ago. Some exchanges send only the change since then. The
    /// price is worked out from it there, and is as exact as that change.
    pub open_24h: Option<Decimal>,
    /// Traded size in 24 hours, in base coins. A trade counts once, not once
    /// for the buyer and once for the seller.
    pub volume_24h: Option<Decimal>,
    /// Traded value in 24 hours, in the quote currency.
    pub turnover_24h: Option<Decimal>,
    /// Time of the values.
    pub ts_us: Option<i64>,
}

impl Ticker {
    /// The price an order of this side would get now: the other side of the
    /// book, else the last trade, else the mark price.
    pub fn price_for(&self, side: OrderSide) -> Option<Decimal> {
        let touch = match side {
            OrderSide::Buy => self.ask,
            OrderSide::Sell => self.bid,
        };
        touch
            .or(self.last)
            .or(self.mark)
            .filter(|price| *price > Decimal::ZERO)
    }
}

/// One price level of a book.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BookLevel {
    /// Price.
    pub price: Decimal,
    /// Size at the price.
    pub quantity: Decimal,
}

/// Snapshot of an order book, best prices first.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OrderBook {
    /// Unified symbol.
    pub symbol: String,
    /// Bids, highest first.
    pub bids: Vec<BookLevel>,
    /// Asks, lowest first.
    pub asks: Vec<BookLevel>,
    /// Update number of the exchange.
    pub sequence: Option<u64>,
    /// Time of the snapshot.
    pub ts_us: Option<i64>,
}

/// One candle.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Candle {
    /// Start of the candle.
    pub open_us: i64,
    /// First price.
    pub open: Decimal,
    /// Highest price.
    pub high: Decimal,
    /// Lowest price.
    pub low: Decimal,
    /// Last price.
    pub close: Decimal,
    /// Traded size in base coins. A trade counts once.
    pub volume: Decimal,
    /// Traded value in the quote currency.
    pub turnover: Option<Decimal>,
}

impl Candle {
    /// One candle in place of several that follow each other, oldest first.
    /// It has a turnover when each of them has one.
    pub fn join(candles: &[Self]) -> Option<Self> {
        let (first, rest) = candles.split_first()?;
        Some(rest.iter().fold(*first, |joined, next| Self {
            open_us: joined.open_us,
            open: joined.open,
            high: joined.high.max(next.high),
            low: joined.low.min(next.low),
            close: next.close,
            volume: joined.volume + next.volume,
            turnover: joined.turnover.zip(next.turnover).map(|(a, b)| a + b),
        }))
    }
}

/// A trade of the public tape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicTrade {
    /// Id of the exchange.
    pub id: Option<String>,
    /// Unified symbol.
    pub symbol: String,
    /// Price.
    pub price: Decimal,
    /// Size.
    pub quantity: Decimal,
    /// Side of the taker.
    pub side: OrderSide,
    /// Time of the trade.
    pub ts_us: i64,
}

/// A funding rate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FundingRate {
    /// Unified symbol.
    pub symbol: String,
    /// Rate of one interval: 0.0001 is 0.01%.
    pub rate: Decimal,
    /// When the rate is or was paid.
    pub funding_us: i64,
    /// Time between two payments.
    pub interval_us: Option<i64>,
}

/// Open interest of a perpetual.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenInterest {
    /// Unified symbol.
    pub symbol: String,
    /// Open size. A long position and the short one against it count once.
    pub quantity: Decimal,
    /// Open value in the quote currency.
    pub value: Option<Decimal>,
    /// Time of the value.
    pub ts_us: Option<i64>,
}

/// One coin of an account.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetBalance {
    /// Coin.
    pub asset: String,
    /// Everything the account owns of it.
    pub total: Decimal,
    /// What a new order can use.
    pub available: Decimal,
}

/// Money of an account.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Balances {
    /// Coins with a balance.
    pub assets: Vec<AssetBalance>,
    /// Value of the account with open profit, when the exchange counts it.
    pub equity: Option<Decimal>,
    /// Margin a new position can use, when the exchange counts it.
    pub available: Option<Decimal>,
    /// Currency of `equity` and `available`.
    pub currency: Option<String>,
}

impl Balances {
    /// The balance of one coin.
    pub fn asset(&self, asset: &str) -> Option<&AssetBalance> {
        self.assets
            .iter()
            .find(|balance| balance.asset.eq_ignore_ascii_case(asset))
    }
}

/// An open position.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// Unified symbol.
    pub symbol: String,
    /// Long or short.
    pub side: PositionSide,
    /// Size, always positive.
    pub quantity: Decimal,
    /// Average entry price.
    pub entry_price: Option<Decimal>,
    /// Mark price.
    pub mark_price: Option<Decimal>,
    /// Liquidation price.
    pub liquidation_price: Option<Decimal>,
    /// Leverage.
    pub leverage: Option<Decimal>,
    /// Cross or isolated.
    pub margin_mode: Option<MarginMode>,
    /// Margin of the position, in the settlement currency.
    pub margin: Option<Decimal>,
    /// Open profit, in the settlement currency.
    pub unrealized_pnl: Option<Decimal>,
    /// Whether the account can hold a long and a short at once.
    pub hedged: bool,
    /// Time of the last change.
    pub updated_us: Option<i64>,
}

/// Whether an account holds one position per instrument or two.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionMode {
    /// One position: a sell reduces a long.
    OneWay,
    /// A long and a short side by side.
    Hedge,
}

/// A fee.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fee {
    /// Amount paid. Negative for a rebate.
    pub amount: Decimal,
    /// Coin it was paid in.
    pub asset: String,
}

/// State of an order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Order {
    /// Id of the exchange.
    pub order_id: String,
    /// Id given by the client.
    pub client_order_id: Option<String>,
    /// Unified symbol.
    pub symbol: String,
    /// Side.
    pub side: OrderSide,
    /// Type. `None` when the crate has no name for it.
    pub order_type: Option<OrderType>,
    /// Status. [`OrderStatus::Unknown`] when the crate has no name for it.
    pub status: OrderStatus,
    /// Status as the exchange sent it.
    pub raw_status: String,
    /// Limit price.
    pub price: Option<Decimal>,
    /// Trigger price.
    pub trigger_price: Option<Decimal>,
    /// Ordered size.
    pub quantity: Option<Decimal>,
    /// Ordered amount, for an order given in the quote currency.
    pub quote_quantity: Option<Decimal>,
    /// Filled size.
    pub filled: Decimal,
    /// Average price of the fills.
    pub avg_price: Option<Decimal>,
    /// Fee so far.
    pub fee: Option<Fee>,
    /// How long the order lives.
    pub time_in_force: Option<TimeInForce>,
    /// Whether it can only reduce a position.
    pub reduce_only: bool,
    /// Creation time.
    pub created_us: Option<i64>,
    /// Time of the last change.
    pub updated_us: Option<i64>,
}

impl Order {
    /// An order with the fields every exchange sends. Set the rest by name.
    pub fn new(
        order_id: impl Into<String>,
        symbol: impl Into<String>,
        side: OrderSide,
        status: OrderStatus,
        raw_status: impl Into<String>,
    ) -> Self {
        Self {
            order_id: order_id.into(),
            client_order_id: None,
            symbol: symbol.into(),
            side,
            order_type: None,
            status,
            raw_status: raw_status.into(),
            price: None,
            trigger_price: None,
            quantity: None,
            quote_quantity: None,
            filled: Decimal::ZERO,
            avg_price: None,
            fee: None,
            time_in_force: None,
            reduce_only: false,
            created_us: None,
            updated_us: None,
        }
    }

    /// Size not filled yet.
    pub fn remaining(&self) -> Option<Decimal> {
        self.quantity
            .map(|quantity| (quantity - self.filled).max(Decimal::ZERO))
    }
}

/// One execution of an order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fill {
    /// Id of the execution.
    pub fill_id: String,
    /// Order it belongs to.
    pub order_id: String,
    /// Client id of the order.
    pub client_order_id: Option<String>,
    /// Unified symbol.
    pub symbol: String,
    /// Side of the order.
    pub side: OrderSide,
    /// Price.
    pub price: Decimal,
    /// Size.
    pub quantity: Decimal,
    /// Fee.
    pub fee: Option<Fee>,
    /// Whether the order was in the book.
    pub is_maker: Option<bool>,
    /// Time of the execution.
    pub ts_us: i64,
}

/// What happens on an account, as it happens.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AccountEvent {
    /// An order changed.
    Order(Order),
    /// An order was executed, in part or in full.
    Fill(Fill),
    /// The connection was lost and is back. Events in between are gone: read
    /// open orders and positions again.
    Reconnected,
    /// A message could not be read. The connection stays open.
    Unreadable(ExchangeError),
    /// The stream ended and will not come back.
    Closed(ExchangeError),
}

/// A call an adapter may support.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Capability {
    /// `server_time_us`
    ServerTime,
    /// `ticker`
    Ticker,
    /// `order_book`
    OrderBook,
    /// `candles`
    Candles,
    /// `public_trades`
    PublicTrades,
    /// `funding_rate`
    FundingRate,
    /// `funding_history`
    FundingHistory,
    /// `open_interest`
    OpenInterest,
    /// `open_interest_history`
    OpenInterestHistory,
    /// `balances`
    Balances,
    /// `positions`
    Positions,
    /// `set_leverage`
    SetLeverage,
    /// `set_margin_mode`
    SetMarginMode,
    /// `position_mode` and `set_position_mode`
    PositionMode,
    /// `connect_orders`
    ConnectOrders,
    /// `place_order`
    PlaceOrder,
    /// `edit_order`
    EditOrder,
    /// `cancel_order`
    CancelOrder,
    /// `cancel_all_orders`
    CancelAllOrders,
    /// `order`
    GetOrder,
    /// `open_orders`
    OpenOrders,
    /// `order_history`
    OrderHistory,
    /// `fills`
    Fills,
    /// `account_events`
    AccountEvents,
}

impl Capability {
    /// Every capability.
    pub const ALL: [Self; 24] = [
        Self::ServerTime,
        Self::Ticker,
        Self::OrderBook,
        Self::Candles,
        Self::PublicTrades,
        Self::FundingRate,
        Self::FundingHistory,
        Self::OpenInterest,
        Self::OpenInterestHistory,
        Self::Balances,
        Self::Positions,
        Self::SetLeverage,
        Self::SetMarginMode,
        Self::PositionMode,
        Self::ConnectOrders,
        Self::PlaceOrder,
        Self::EditOrder,
        Self::CancelOrder,
        Self::CancelAllOrders,
        Self::GetOrder,
        Self::OpenOrders,
        Self::OrderHistory,
        Self::Fills,
        Self::AccountEvents,
    ];
}

/// The calls an adapter supports.
///
/// ```
/// use tradersdk_core::exchange::{Capabilities, Capability};
///
/// const PUBLIC: Capabilities = Capabilities::of(&[Capability::Ticker, Capability::OrderBook]);
/// assert!(PUBLIC.has(Capability::Ticker));
/// assert!(!PUBLIC.has(Capability::PlaceOrder));
/// ```
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Capabilities(u32);

impl Capabilities {
    /// A set of calls.
    pub const fn of(list: &[Capability]) -> Self {
        let mut bits = 0;
        let mut index = 0;
        while index < list.len() {
            bits |= 1 << list[index] as u32;
            index += 1;
        }
        Self(bits)
    }

    /// Add calls.
    pub const fn with(self, list: &[Capability]) -> Self {
        Self(self.0 | Self::of(list).0)
    }

    /// Whether a call is supported.
    pub const fn has(self, capability: Capability) -> bool {
        self.0 & (1 << capability as u32) != 0
    }

    /// The supported calls.
    pub fn iter(self) -> impl Iterator<Item = Capability> {
        Capability::ALL
            .into_iter()
            .filter(move |capability| self.has(*capability))
    }
}

impl std::fmt::Debug for Capabilities {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capability_bits_do_not_overlap() {
        for (index, capability) in Capability::ALL.into_iter().enumerate() {
            assert_eq!(capability as usize, index);
            assert_eq!(Capabilities::of(&[capability]).iter().count(), 1);
        }
        assert_eq!(Capabilities::of(&Capability::ALL).iter().count(), 24);
    }

    #[test]
    fn price_for_a_side() {
        let mut ticker = Ticker {
            last: Some(Decimal::from(10)),
            ask: Some(Decimal::from(11)),
            ..Ticker::default()
        };
        assert_eq!(ticker.price_for(OrderSide::Buy), Some(Decimal::from(11)));
        assert_eq!(ticker.price_for(OrderSide::Sell), Some(Decimal::from(10)));
        ticker.last = Some(Decimal::ZERO);
        assert_eq!(ticker.price_for(OrderSide::Sell), None);
    }

    #[test]
    fn candles_in_a_row_make_one() {
        let candle = |open_us, prices: [i64; 4], volume: i64, turnover: Option<i64>| Candle {
            open_us,
            open: prices[0].into(),
            high: prices[1].into(),
            low: prices[2].into(),
            close: prices[3].into(),
            volume: volume.into(),
            turnover: turnover.map(Decimal::from),
        };
        let first = candle(0, [10, 12, 9, 11], 5, Some(50));
        let second = candle(60, [11, 15, 10, 14], 7, Some(90));
        let third = candle(120, [14, 14, 8, 9], 1, None);
        assert_eq!(Candle::join(&[]), None);
        assert_eq!(Candle::join(&[first]), Some(first));
        assert_eq!(
            Candle::join(&[first, second]),
            Some(candle(0, [10, 15, 9, 14], 12, Some(140)))
        );
        assert_eq!(
            Candle::join(&[first, second, third]),
            Some(candle(0, [10, 15, 8, 9], 13, None))
        );
    }
}
