//! Orders: what a caller asks for and what an adapter receives.
//!
//! A caller fills an [`OrderRequest`]. The crate checks it against the rules
//! of the instrument and of the adapter, rounds it, gives it a client id and
//! hands the adapter a [`PreparedOrder`]. Nothing is sent when a check fails.

use super::instrument::{Instrument, InstrumentKind};
use crate::error::{ErrorKind, ExchangeError, ExchangeResult};
use crate::models::{OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Size of an order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Amount {
    /// In base coins (on inverse perpetuals in the quote currency).
    Base(Decimal),
    /// Value in the quote currency.
    Quote(Decimal),
}

/// Which price sets off a trigger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerBy {
    /// Last trade.
    #[default]
    Last,
    /// Mark price.
    Mark,
    /// Index price.
    Index,
}

/// A take profit or a stop loss of a new position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitTrigger {
    /// Price that sets it off.
    pub trigger_price: Decimal,
    /// Limit price of the exit. Without one it leaves at the market price.
    pub order_price: Option<Decimal>,
    /// Which price is watched. `None` leaves the choice to the exchange:
    /// the first of [`OrderRules::trigger_by`].
    #[serde(default)]
    pub trigger_by: Option<TriggerBy>,
}

impl ExitTrigger {
    /// Leave at the market price when `trigger_price` is reached.
    pub fn market(trigger_price: Decimal) -> Self {
        Self {
            trigger_price,
            order_price: None,
            trigger_by: None,
        }
    }

    /// Choose the price that sets off the exit.
    pub fn trigger_by(mut self, trigger_by: TriggerBy) -> Self {
        self.trigger_by = Some(trigger_by);
        self
    }
}

/// An order to place.
///
/// ```
/// use tradersdk_core::exchange::{Amount, OrderRequest};
/// use tradersdk_core::models::{OrderSide, TimeInForce};
///
/// let order = OrderRequest::limit(
///     "BTC/USDT:USDT",
///     OrderSide::Buy,
///     Amount::Base("0.01".parse().unwrap()),
///     "60000".parse().unwrap(),
/// )
/// .time_in_force(TimeInForce::PostOnly)
/// .client_order_id("entry1");
/// assert!(!order.reduce_only);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRequest {
    /// Symbol, in any spelling [`super::InstrumentBook::find`] accepts.
    pub symbol: String,
    /// Buy or sell.
    pub side: OrderSide,
    /// Type.
    pub order_type: OrderType,
    /// Size.
    pub amount: Amount,
    /// Limit price.
    pub price: Option<Decimal>,
    /// Trigger price of a stop or a take profit order.
    pub trigger_price: Option<Decimal>,
    /// Which price sets off the trigger. `None` leaves the choice to the
    /// exchange: the first of [`OrderRules::trigger_by`].
    #[serde(default)]
    pub trigger_by: Option<TriggerBy>,
    /// How long the order lives. Default: until cancelled.
    pub time_in_force: Option<TimeInForce>,
    /// Only reduce a position, never open one.
    pub reduce_only: bool,
    /// The position to act on when the account holds a long and a short.
    /// `None` for an account with one position per instrument.
    pub position_side: Option<PositionSide>,
    /// Take profit of the new position.
    pub take_profit: Option<ExitTrigger>,
    /// Stop loss of the new position.
    pub stop_loss: Option<ExitTrigger>,
    /// Your id of the order. Without one the crate makes it, where the exchange
    /// takes one ([`OrderRules::client_id`]).
    pub client_order_id: Option<String>,
    /// Leverage of this order, where the exchange takes one with it
    /// ([`OrderRules::leverage`]). `None` leaves what
    /// [`set_leverage`](super::Exchange::set_leverage) has set.
    #[serde(default)]
    pub leverage: Option<u32>,
}

impl OrderRequest {
    /// An order of any type.
    pub fn new(
        symbol: impl Into<String>,
        side: OrderSide,
        order_type: OrderType,
        amount: Amount,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            order_type,
            amount,
            price: None,
            trigger_price: None,
            trigger_by: None,
            time_in_force: None,
            reduce_only: false,
            position_side: None,
            take_profit: None,
            stop_loss: None,
            client_order_id: None,
            leverage: None,
        }
    }

    /// A market order.
    pub fn market(symbol: impl Into<String>, side: OrderSide, amount: Amount) -> Self {
        Self::new(symbol, side, OrderType::Market, amount)
    }

    /// A limit order.
    pub fn limit(
        symbol: impl Into<String>,
        side: OrderSide,
        amount: Amount,
        price: Decimal,
    ) -> Self {
        Self::new(symbol, side, OrderType::Limit, amount).price(price)
    }

    /// A market order that waits for the price to move against the position.
    pub fn stop_market(
        symbol: impl Into<String>,
        side: OrderSide,
        amount: Amount,
        trigger_price: Decimal,
    ) -> Self {
        Self::new(symbol, side, OrderType::StopMarket, amount).trigger_price(trigger_price)
    }

    /// Set the limit price.
    pub fn price(mut self, price: Decimal) -> Self {
        self.price = Some(price);
        self
    }

    /// Set the trigger price.
    pub fn trigger_price(mut self, price: Decimal) -> Self {
        self.trigger_price = Some(price);
        self
    }

    /// Choose the price that sets off the trigger.
    pub fn trigger_by(mut self, trigger_by: TriggerBy) -> Self {
        self.trigger_by = Some(trigger_by);
        self
    }

    /// Set how long the order lives.
    pub fn time_in_force(mut self, time_in_force: TimeInForce) -> Self {
        self.time_in_force = Some(time_in_force);
        self
    }

    /// Only reduce a position.
    pub fn reduce_only(mut self, reduce_only: bool) -> Self {
        self.reduce_only = reduce_only;
        self
    }

    /// Choose the position of a hedged account.
    pub fn position_side(mut self, side: PositionSide) -> Self {
        self.position_side = Some(side);
        self
    }

    /// Add a take profit.
    pub fn take_profit(mut self, exit: ExitTrigger) -> Self {
        self.take_profit = Some(exit);
        self
    }

    /// Add a stop loss.
    pub fn stop_loss(mut self, exit: ExitTrigger) -> Self {
        self.stop_loss = Some(exit);
        self
    }

    /// Set your id of the order.
    pub fn client_order_id(mut self, id: impl Into<String>) -> Self {
        self.client_order_id = Some(id.into());
        self
    }

    /// Set the leverage of this order.
    pub fn leverage(mut self, leverage: u32) -> Self {
        self.leverage = Some(leverage);
        self
    }
}

/// How an exchange names an order.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderId {
    /// By the id of the exchange.
    Exchange(String),
    /// By the id of the client.
    Client(String),
}

impl OrderId {
    /// The id itself.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Exchange(id) | Self::Client(id) => id,
        }
    }
}

/// The unit an exchange takes for the size of a spot market order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketUnit {
    /// Base coins only.
    Base,
    /// Quote currency only. A size in coins is converted at the best price.
    Quote,
    /// Both.
    Either,
}

/// Which client ids an exchange accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientIdRule {
    /// Shape of the id.
    pub format: ClientIdFormat,
    /// Longest id, with the prefix.
    pub max_len: usize,
    /// Text every id starts with. It is added when it is missing.
    pub prefix: &'static str,
}

/// Shape of a client id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientIdFormat {
    /// Letters and digits.
    Alphanumeric,
    /// Letters, digits, `-` and `_`.
    Dashed,
    /// Digits, a positive number that fits 63 bits.
    Digits,
    /// A UUID with dashes.
    Uuid,
    /// `0x` and 32 hexadecimal digits.
    Hex128,
}

impl ClientIdRule {
    /// A rule without a prefix.
    pub const fn new(format: ClientIdFormat, max_len: usize) -> Self {
        Self {
            format,
            max_len,
            prefix: "",
        }
    }

    /// Require a prefix.
    pub const fn with_prefix(mut self, prefix: &'static str) -> Self {
        self.prefix = prefix;
        self
    }

    /// A new random id.
    pub fn generate(&self) -> String {
        let random = uuid::Uuid::new_v4();
        let room = self.max_len.saturating_sub(self.prefix.len());
        let body = match self.format {
            ClientIdFormat::Uuid => random.hyphenated().to_string(),
            ClientIdFormat::Hex128 => format!("0x{}", random.simple()),
            ClientIdFormat::Digits => {
                let digits = room.clamp(1, 18) as u32;
                let floor = 10u128.pow(digits - 1);
                (floor + random.as_u128() % (floor * 9)).to_string()
            }
            ClientIdFormat::Alphanumeric | ClientIdFormat::Dashed => {
                let mut text = random.simple().to_string();
                text.truncate(room);
                text
            }
        };
        format!("{}{body}", self.prefix)
    }

    /// The id as the exchange takes it, or what is wrong with it.
    pub fn accept(&self, id: &str) -> Result<String, String> {
        let body = id.strip_prefix(self.prefix).unwrap_or(id);
        let full = format!("{}{body}", self.prefix);
        if body.is_empty() || full.len() > self.max_len {
            return Err(format!(
                "a client order id has 1 to {} characters",
                self.max_len.saturating_sub(self.prefix.len())
            ));
        }
        let (good, shape) = match self.format {
            ClientIdFormat::Alphanumeric => (
                body.bytes().all(|b| b.is_ascii_alphanumeric()),
                "letters and digits",
            ),
            ClientIdFormat::Dashed => (
                body.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                "letters, digits, - and _",
            ),
            ClientIdFormat::Digits => (
                body.bytes().all(|b| b.is_ascii_digit())
                    && !body.starts_with('0')
                    && body.parse::<i64>().is_ok(),
                "digits and is a positive number",
            ),
            ClientIdFormat::Uuid => (
                body.len() == 36 && uuid::Uuid::parse_str(body).is_ok(),
                "a UUID",
            ),
            ClientIdFormat::Hex128 => (
                body.len() == 34
                    && body.starts_with("0x")
                    && body[2..].bytes().all(|b| b.is_ascii_hexdigit()),
                "0x and 32 hexadecimal digits",
            ),
        };
        if good {
            Ok(full)
        } else {
            Err(format!("a client order id here has {shape}, got {id}"))
        }
    }
}

/// What an adapter can send in an order. Checked before anything is sent.
#[derive(Debug, Clone, Copy)]
pub struct OrderRules {
    /// Order types.
    pub order_types: &'static [OrderType],
    /// Lifetimes of a limit order. `GTX` is read as `PostOnly`.
    pub time_in_force: &'static [TimeInForce],
    /// Prices that can set off a trigger. The first is taken when the caller
    /// names none.
    pub trigger_by: &'static [TriggerBy],
    /// Unit of a spot market buy.
    pub spot_market_buy: MarketUnit,
    /// Unit of a spot market sell.
    pub spot_market_sell: MarketUnit,
    /// Whether an order can be limited to reducing a position.
    pub reduce_only: bool,
    /// Whether an order can name the long or the short of a hedged account.
    pub position_side: bool,
    /// Whether an order can carry its take profit and stop loss.
    pub attached_exits: bool,
    /// Client ids. `None` when an order of the exchange has no field for one.
    /// An order that names one is then refused, and an order whose answer is
    /// lost has no id to ask for.
    pub client_id: Option<ClientIdRule>,
    /// Contracts whose orders carry their leverage. Elsewhere it is a setting
    /// of the contract or of the account, and an order that names one is
    /// refused.
    pub leverage: &'static [InstrumentKind],
}

impl OrderRules {
    /// Market and limit orders with the usual lifetimes, nothing else.
    pub const BASIC: Self = Self {
        order_types: &[OrderType::Market, OrderType::Limit],
        time_in_force: &[
            TimeInForce::GTC,
            TimeInForce::IOC,
            TimeInForce::FOK,
            TimeInForce::PostOnly,
        ],
        trigger_by: &[],
        spot_market_buy: MarketUnit::Base,
        spot_market_sell: MarketUnit::Base,
        reduce_only: true,
        position_side: true,
        attached_exits: false,
        client_id: Some(ClientIdRule::new(ClientIdFormat::Alphanumeric, 32)),
        leverage: &[],
    };

    /// Whether an order type is accepted.
    pub fn accepts(&self, order_type: OrderType) -> bool {
        self.order_types.contains(&order_type)
    }
}

/// A take profit or a stop loss ready to send: checked and rounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedExit {
    /// Price that sets it off.
    pub trigger_price: Decimal,
    /// Limit price of the exit. `None` to leave at the market price.
    pub order_price: Option<Decimal>,
    /// Which price is watched.
    pub trigger_by: TriggerBy,
}

/// An order ready to send: checked, rounded and named.
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedOrder {
    /// The instrument.
    pub instrument: Arc<Instrument>,
    /// Buy or sell.
    pub side: OrderSide,
    /// Type.
    pub order_type: OrderType,
    /// Rounded size. `Quote` only for a spot market order.
    pub amount: Amount,
    /// Rounded limit price. Present for limit types only.
    pub price: Option<Decimal>,
    /// Rounded trigger price. Present for stop and take profit types only.
    pub trigger_price: Option<Decimal>,
    /// Which price sets off the trigger.
    pub trigger_by: TriggerBy,
    /// How long the order lives. Never `GTX`.
    pub time_in_force: TimeInForce,
    /// Only reduce a position.
    pub reduce_only: bool,
    /// The position of a hedged account.
    pub position_side: Option<PositionSide>,
    /// Take profit to attach.
    pub take_profit: Option<PreparedExit>,
    /// Stop loss to attach.
    pub stop_loss: Option<PreparedExit>,
    /// Client id to send. It is there exactly when [`OrderRules::client_id`] is.
    pub client_order_id: Option<String>,
    /// Leverage the caller named for this order. Only where
    /// [`OrderRules::leverage`] has the kind of the instrument.
    pub leverage: Option<u32>,
}

impl PreparedOrder {
    /// The client id as text, for an adapter whose rules have client ids. Empty
    /// without one.
    pub fn client_id(&self) -> &str {
        self.client_order_id.as_deref().unwrap_or_default()
    }

    /// Size in coins. `None` when the order is given in the quote currency.
    pub fn quantity(&self) -> Option<Decimal> {
        match self.amount {
            Amount::Base(quantity) => Some(quantity),
            Amount::Quote(_) => None,
        }
    }

    /// Size in contracts. `None` when the order is given in the quote currency.
    pub fn contracts(&self) -> Option<Decimal> {
        self.quantity()
            .map(|quantity| self.instrument.to_contracts(quantity))
    }

    /// Whether the trigger fires on the way up. `None` without a trigger.
    pub fn trigger_rises(&self) -> Option<bool> {
        let buy = self.side == OrderSide::Buy;
        match self.order_type {
            OrderType::StopMarket | OrderType::StopLimit => Some(buy),
            OrderType::TakeProfitMarket | OrderType::TakeProfitLimit => Some(!buy),
            _ => None,
        }
    }

    /// Whether the order closes the position it names on a hedged account.
    pub fn closes_position(&self) -> bool {
        self.reduce_only
            || matches!(
                (self.position_side, self.side),
                (Some(PositionSide::Long), OrderSide::Sell)
                    | (Some(PositionSide::Short), OrderSide::Buy)
            )
    }
}

/// What happened to a take profit or a stop loss.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitLeg {
    /// Not asked for.
    #[default]
    NotRequested,
    /// Part of the order itself.
    Attached,
    /// A separate order.
    Placed {
        /// Its id.
        order_id: String,
    },
    /// Not placed. The position is open without it.
    Failed {
        /// Why.
        error: ExchangeError,
    },
}

/// An order the exchange took.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OrderAck {
    /// Id of the exchange.
    pub order_id: String,
    /// Id of the client, as it was sent. `None` when the exchange takes none.
    pub client_order_id: Option<String>,
    /// Unified symbol.
    pub symbol: String,
    /// Side.
    pub side: OrderSide,
    /// Status in the answer. [`OrderStatus::Pending`] when the answer has none:
    /// the order is taken, whether it filled is not known yet.
    pub status: OrderStatus,
    /// Size that was sent, in coins.
    pub quantity: Option<Decimal>,
    /// Size filled so far, when the answer says it.
    pub filled: Option<Decimal>,
    /// Average price of the fills, when the answer says it.
    pub avg_price: Option<Decimal>,
    /// Take profit.
    pub take_profit: ExitLeg,
    /// Stop loss.
    pub stop_loss: ExitLeg,
    /// Time of the exchange.
    pub ts_us: Option<i64>,
}

impl OrderAck {
    /// The answer to `order`. Exits that were part of it count as attached.
    pub fn new(order: &PreparedOrder, order_id: impl Into<String>) -> Self {
        let leg = |exit: &Option<PreparedExit>| match exit {
            Some(_) => ExitLeg::Attached,
            None => ExitLeg::NotRequested,
        };
        Self {
            order_id: order_id.into(),
            client_order_id: order.client_order_id.clone(),
            symbol: order.instrument.symbol.clone(),
            side: order.side,
            status: OrderStatus::Pending,
            quantity: order.quantity(),
            filled: None,
            avg_price: None,
            take_profit: leg(&order.take_profit),
            stop_loss: leg(&order.stop_loss),
            ts_us: None,
        }
    }

    /// Whether the order ended without a fill. The exchange took it, and then
    /// rejected or cancelled it.
    pub fn died(&self) -> bool {
        let ended = matches!(
            self.status,
            OrderStatus::Rejected | OrderStatus::Cancelled | OrderStatus::Expired
        );
        ended && self.filled.unwrap_or_default().is_zero()
    }
}

/// The ids of an order after [`Exchange::edit_order`](super::Exchange::edit_order).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EditAck {
    /// Id of the exchange. It is a new one where the exchange replaces the order.
    pub order_id: String,
    /// Id of the client, when the answer or the call named it.
    pub client_order_id: Option<String>,
    /// Time of the exchange.
    pub ts_us: Option<i64>,
}

impl EditAck {
    /// For an exchange that keeps the ids of a changed order. What its answer
    /// left out is taken from the id the order was `asked` for by.
    pub fn kept(
        exchange: &'static str,
        asked: &OrderId,
        order_id: Option<String>,
        client_order_id: Option<String>,
    ) -> ExchangeResult<Self> {
        let named = |id: Option<String>| id.filter(|id| !id.is_empty());
        let (known, client) = match asked {
            OrderId::Exchange(id) => (Some(id.clone()), None),
            OrderId::Client(id) => (None, Some(id.clone())),
        };
        let client_order_id = named(client_order_id).or(client);
        Self::replaced(exchange, named(order_id).or(known), client_order_id)
    }

    /// For an exchange that puts a new order in the place of the old one. An
    /// answer without the new id leaves the outcome unknown: the old id names
    /// nothing any more.
    pub fn replaced(
        exchange: &'static str,
        order_id: Option<String>,
        client_order_id: Option<String>,
    ) -> ExchangeResult<Self> {
        Ok(Self {
            order_id: order_id
                .filter(|id| !id.is_empty())
                .ok_or_else(|| no_id(exchange))?,
            client_order_id: client_order_id.filter(|id| !id.is_empty()),
            ts_us: None,
        })
    }

    /// Set the time of the exchange.
    pub fn at(mut self, ts_us: Option<i64>) -> Self {
        self.ts_us = ts_us;
        self
    }
}

/// Whether an order has a limit price of its own.
fn is_limit(order_type: OrderType) -> bool {
    matches!(
        order_type,
        OrderType::Limit | OrderType::StopLimit | OrderType::TakeProfitLimit
    )
}

/// Whether an order waits for a trigger.
fn is_trigger(order_type: OrderType) -> bool {
    matches!(
        order_type,
        OrderType::StopMarket
            | OrderType::StopLimit
            | OrderType::TakeProfitMarket
            | OrderType::TakeProfitLimit
    )
}

/// The unit in which the size of a request is sent.
fn unit(request: &OrderRequest, instrument: &Instrument, rules: &OrderRules) -> MarketUnit {
    if instrument.kind != InstrumentKind::Spot || request.order_type != OrderType::Market {
        return MarketUnit::Base;
    }
    match request.side {
        OrderSide::Buy => rules.spot_market_buy,
        OrderSide::Sell => rules.spot_market_sell,
    }
}

/// Whether a market price is needed to work out the size.
pub(super) fn needs_market_price(
    request: &OrderRequest,
    instrument: &Instrument,
    rules: &OrderRules,
) -> bool {
    if instrument.kind == InstrumentKind::Inverse
        || request.price.or(request.trigger_price).is_some()
    {
        return false;
    }
    matches!(
        (request.amount, unit(request, instrument, rules)),
        (Amount::Quote(_), MarketUnit::Base) | (Amount::Base(_), MarketUnit::Quote)
    )
}

/// Check and round a request. `market_price` is the price of the other side of
/// the book, when it is known.
pub(super) fn prepare(
    exchange: &'static str,
    request: &OrderRequest,
    instrument: Arc<Instrument>,
    rules: &OrderRules,
    market_price: Option<Decimal>,
) -> ExchangeResult<PreparedOrder> {
    let invalid = |message: String| ExchangeError::invalid_order(exchange, message);
    let unsupported = |what: String| ExchangeError::unsupported(exchange, what);
    let symbol = &instrument.symbol;
    let order_type = request.order_type;
    let is_swap = instrument.kind != InstrumentKind::Spot;

    let closes_named_side = matches!(
        (request.position_side, request.side),
        (Some(PositionSide::Long), OrderSide::Sell) | (Some(PositionSide::Short), OrderSide::Buy)
    );
    // Before a delisting exchanges take orders that reduce a position.
    if !instrument.active && !request.reduce_only && !closes_named_side {
        return Err(invalid(format!("{symbol} does not trade now")));
    }
    if !rules.accepts(order_type) {
        return Err(unsupported(format!("{order_type:?} orders")));
    }

    // Position.
    if !is_swap && (request.reduce_only || request.position_side.is_some()) {
        return Err(invalid("a spot order has no position to act on".into()));
    }
    if request.reduce_only && !rules.reduce_only {
        return Err(unsupported("reduce-only orders".into()));
    }
    if request.position_side.is_some() && !rules.position_side {
        return Err(unsupported(
            "orders for one side of a hedged account".into(),
        ));
    }
    let opens_named_side = matches!(
        (request.position_side, request.side),
        (Some(PositionSide::Long), OrderSide::Buy) | (Some(PositionSide::Short), OrderSide::Sell)
    );
    if request.reduce_only && opens_named_side {
        return Err(invalid(format!(
            "a {} cannot reduce a {} position",
            request.side,
            request
                .position_side
                .map_or(String::new(), |s| s.to_string())
        )));
    }

    // Leverage.
    if let Some(leverage) = request.leverage {
        if !is_swap {
            return Err(invalid("a spot order has no leverage".into()));
        }
        if !rules.leverage.contains(&instrument.kind) {
            return Err(unsupported(
                "a leverage in the order, see set_leverage".into(),
            ));
        }
        if leverage == 0 {
            return Err(invalid("a leverage of 0 is not possible".into()));
        }
        if let Some(most) = instrument.max_leverage.filter(|most| leverage > *most) {
            return Err(invalid(format!(
                "a leverage of {leverage} is not possible: {symbol} takes 1 to {most}"
            )));
        }
    }

    // Prices.
    let positive = |name: &str, price: Decimal| {
        if price > Decimal::ZERO {
            Ok(price)
        } else {
            Err(invalid(format!(
                "the {name} must be above zero, got {price}"
            )))
        }
    };
    let price = match (is_limit(order_type), request.price) {
        (true, Some(price)) => {
            let rounded = instrument.round_price(positive("price", price)?, request.side);
            Some(positive("price after rounding to the tick", rounded)?)
        }
        (true, None) => return Err(invalid("a limit order needs a price".into())),
        (false, Some(_)) => return Err(invalid("a market order has no price".into())),
        (false, None) => None,
    };
    let trigger = |price: Decimal, asked: Option<TriggerBy>| {
        let by = match asked {
            Some(by) if rules.trigger_by.contains(&by) => by,
            Some(by) => return Err(unsupported(format!("a trigger by the {by:?} price"))),
            None => *rules
                .trigger_by
                .first()
                .ok_or_else(|| unsupported("a trigger price".into()))?,
        };
        let rounded = instrument.nearest_price(positive("trigger price", price)?);
        let price = positive("trigger price after rounding to the tick", rounded)?;
        Ok((price, by))
    };
    let triggered = match (is_trigger(order_type), request.trigger_price) {
        (true, Some(price)) => Some(trigger(price, request.trigger_by)?),
        (true, None) => return Err(invalid("a trigger order needs a trigger price".into())),
        (false, Some(_)) => return Err(invalid(format!("{order_type:?} has no trigger price"))),
        (false, None) => None,
    };
    let trigger_price = triggered.map(|(price, _)| price);

    // Lifetime.
    let time_in_force = match (request.time_in_force, is_limit(order_type)) {
        (None, true) => TimeInForce::GTC,
        (None, false) => TimeInForce::IOC,
        (Some(TimeInForce::GTX | TimeInForce::PostOnly), false) => {
            return Err(invalid("a market order cannot be post-only".into()))
        }
        (Some(TimeInForce::GTX), true) => TimeInForce::PostOnly,
        (Some(asked), _) => asked,
    };
    if is_limit(order_type) && !rules.time_in_force.contains(&time_in_force) {
        return Err(unsupported(format!("{time_in_force:?} orders")));
    }

    // Exits.
    let has_exits = request.take_profit.is_some() || request.stop_loss.is_some();
    if has_exits && (request.reduce_only || !is_swap && !rules.attached_exits) {
        return Err(if request.reduce_only {
            invalid("an order that closes a position has no take profit or stop loss".into())
        } else {
            unsupported("a take profit or a stop loss on spot".into())
        });
    }
    if has_exits && !rules.attached_exits && order_type != OrderType::Market {
        // They would be separate orders that close a position nobody has yet.
        return Err(unsupported(
            "a take profit or a stop loss on a waiting order".into(),
        ));
    }
    let exit = |exit: Option<ExitTrigger>| -> ExchangeResult<Option<PreparedExit>> {
        let Some(exit) = exit else { return Ok(None) };
        let order_price = match exit.order_price {
            Some(price) => {
                let price = positive("price of the exit", price)?;
                Some(instrument.round_price(price, request.side.opposite()))
            }
            None => None,
        };
        let (trigger_price, trigger_by) = trigger(exit.trigger_price, exit.trigger_by)?;
        Ok(Some(PreparedExit {
            trigger_price,
            order_price,
            trigger_by,
        }))
    };
    let (take_profit, stop_loss) = (exit(request.take_profit)?, exit(request.stop_loss)?);
    let entry = price.or(trigger_price).or(market_price);
    let ladder = [
        stop_loss.map(|exit| exit.trigger_price),
        entry.filter(|_| has_exits),
        take_profit.map(|exit| exit.trigger_price),
    ];
    let ladder: Vec<Decimal> = ladder.into_iter().flatten().collect();
    let ordered = ladder.windows(2).all(|pair| match request.side {
        OrderSide::Buy => pair[0] < pair[1],
        OrderSide::Sell => pair[0] > pair[1],
    });
    if !ordered {
        return Err(invalid(format!(
            "the stop loss, the entry and the take profit of a {} are in the wrong order: {}",
            request.side,
            ladder
                .iter()
                .map(Decimal::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    // Size.
    let reference = price.or(trigger_price).or(market_price);
    let need_reference = || {
        reference.ok_or_else(|| {
            invalid(format!(
                "no price of {symbol} to work out the size of the order"
            ))
        })
    };
    let (Amount::Base(asked) | Amount::Quote(asked)) = request.amount;
    positive("size", asked)?;
    let to_quote = |amount: Decimal| {
        let step = instrument.quote_step;
        let rest = if step > Decimal::ZERO {
            amount % step
        } else {
            Decimal::ZERO
        };
        Amount::Quote((amount - rest).normalize())
    };
    let amount = match (request.amount, unit(request, &instrument, rules)) {
        (Amount::Quote(quote), MarketUnit::Quote | MarketUnit::Either) => to_quote(quote),
        (Amount::Base(base), MarketUnit::Quote) => to_quote(base * need_reference()?),
        (Amount::Base(base), _) => Amount::Base(instrument.round_qty(base)),
        (Amount::Quote(quote), MarketUnit::Base) => {
            let price = match instrument.kind {
                InstrumentKind::Inverse => Decimal::ONE,
                _ => need_reference()?,
            };
            Amount::Base(instrument.round_qty(instrument.qty_for_quote(quote, price)))
        }
    };
    let notional = match amount {
        Amount::Quote(quote) => Some(quote),
        Amount::Base(base) => {
            let market = !is_limit(order_type);
            if base.is_zero() {
                return Err(invalid(format!(
                    "{asked} is less than the size step {} of {symbol}",
                    instrument.qty_step
                )));
            }
            if let Some(min) = instrument.min_qty.filter(|min| base < *min) {
                return Err(invalid(format!(
                    "{base} is less than the smallest size {min} of {symbol}"
                )));
            }
            if let Some(max) = instrument.max_order_qty(market).filter(|max| base > *max) {
                return Err(invalid(format!(
                    "{base} is more than the largest size {max} of {symbol}"
                )));
            }
            match instrument.kind {
                InstrumentKind::Inverse => Some(base),
                _ => reference.map(|price| base * price),
            }
        }
    };
    let too_small = |min: &Decimal| notional.is_some_and(|value| value < *min);
    if let Some(min) = instrument.min_notional.filter(too_small) {
        if !request.reduce_only {
            return Err(invalid(format!(
                "the order is worth {}, less than the smallest value {min} of {symbol}",
                notional.unwrap_or_default().round_dp(8).normalize()
            )));
        }
    }

    let client_order_id = match (&rules.client_id, &request.client_order_id) {
        (Some(rule), Some(id)) => Some(rule.accept(id).map_err(invalid)?),
        (Some(rule), None) => Some(rule.generate()),
        (None, Some(_)) => return Err(unsupported("client order ids".into())),
        (None, None) => None,
    };
    Ok(PreparedOrder {
        side: request.side,
        order_type,
        amount,
        price,
        trigger_price,
        trigger_by: triggered.map_or(TriggerBy::default(), |(_, by)| by),
        time_in_force,
        reduce_only: request.reduce_only,
        position_side: request.position_side,
        take_profit,
        stop_loss,
        client_order_id,
        leverage: request.leverage,
        instrument,
    })
}

/// The order that carries an exit when the entry cannot.
pub(super) fn exit_request(
    entry: &PreparedOrder,
    exit: PreparedExit,
    profit: bool,
) -> OrderRequest {
    let order_type = match (profit, exit.order_price) {
        (true, None) => OrderType::TakeProfitMarket,
        (true, Some(_)) => OrderType::TakeProfitLimit,
        (false, None) => OrderType::StopMarket,
        (false, Some(_)) => OrderType::StopLimit,
    };
    OrderRequest {
        price: exit.order_price,
        trigger_price: Some(exit.trigger_price),
        trigger_by: Some(exit.trigger_by),
        reduce_only: true,
        position_side: entry.position_side,
        leverage: entry.leverage,
        ..OrderRequest::new(
            &entry.instrument.symbol,
            entry.side.opposite(),
            order_type,
            entry.amount,
        )
    }
}

/// Every error about a sent order names it, where the exchange takes an id.
pub(super) fn name_order(error: ExchangeError, order: &PreparedOrder) -> ExchangeError {
    match &order.client_order_id {
        Some(id) if error.client_order_id().is_none() => error.with_client_order_id(id),
        _ => error,
    }
}

/// An acknowledgement without an id says nothing about the order.
pub(super) fn check_ack(exchange: &'static str, ack: OrderAck) -> ExchangeResult<OrderAck> {
    if ack.order_id.is_empty() {
        return Err(no_id(exchange));
    }
    Ok(ack)
}

fn no_id(exchange: &'static str) -> ExchangeError {
    let message = "the answer has no order id";
    ExchangeError::new(ErrorKind::OutcomeUnknown, exchange, message)
}
