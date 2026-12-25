//! The interface every exchange adapter implements.
//!
//! [`Exchange`] is one market (spot or perpetual swaps) of one exchange. Ask
//! [`Exchange::capabilities`] which calls an adapter supports: the others
//! return [`ErrorKind::Unsupported`] and send nothing.
//!
//! Three promises hold for every adapter:
//!
//! - Prices and sizes are decimals, sizes are in coins and never in contracts,
//!   times are microseconds.
//! - An order is checked and rounded before it is sent. A symbol, a side or a
//!   size the crate cannot read is an error, never a guess.
//! - A lost answer to an order is [`ErrorKind::OutcomeUnknown`] with the client
//!   id of the order, and the order is not sent twice.

mod account;
mod compat;
mod config;
mod history;
mod instrument;
mod order;
mod order_socket;
#[cfg(test)]
mod tests;
mod types;

pub use account::*;
pub use config::*;
pub use history::*;
pub use instrument::*;
pub use order::*;
pub use order_socket::*;
pub use types::*;

pub use crate::error::{ErrorKind, ExchangeError, ExchangeResult};
pub use crate::models::{
    Interval, MarginMode, MarketType, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
};

use async_trait::async_trait;
use rust_decimal::Decimal;
use std::sync::Arc;

/// One market of one exchange.
///
/// An adapter implements the calls it supports and lists them in
/// [`Exchange::capabilities`]. The calls at the end of the trait are written
/// once for all adapters and are not meant to be replaced.
#[async_trait]
pub trait Exchange: Send + Sync {
    /// Lowercase name, for example `bybit`.
    fn name(&self) -> &'static str;

    /// Spot or swap.
    fn market_type(&self) -> MarketType;

    /// The calls this adapter supports.
    fn capabilities(&self) -> Capabilities;

    /// What an order of this adapter can carry.
    fn order_rules(&self) -> OrderRules;

    /// Where the adapter keeps its instruments.
    fn instrument_cache(&self) -> &InstrumentCache;

    /// Read the instruments of this market from the exchange. Callers use
    /// [`Exchange::instruments`], which keeps them in memory.
    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>>;

    /// Clock of the exchange, in microseconds.
    async fn server_time_us(&self) -> ExchangeResult<i64> {
        Err(self.unsupported("server_time_us"))
    }

    /// Prices and 24-hour statistics.
    async fn ticker(&self, _symbol: &str) -> ExchangeResult<Ticker> {
        Err(self.unsupported("ticker"))
    }

    /// The best bid and ask, without waiting for anything else.
    ///
    /// The library asks for them before a market order that needs a price. The
    /// answer is a [`Ticker`] with whatever else the same request brings. An
    /// adapter whose ticker takes more than one request has its own version.
    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        self.ticker(symbol).await
    }

    /// Best `depth` levels of the book.
    async fn order_book(&self, _symbol: &str, _depth: u32) -> ExchangeResult<OrderBook> {
        Err(self.unsupported("order_book"))
    }

    /// Candles, oldest first. `since_us` is the start of the first one; without
    /// it the last `limit` candles are returned.
    async fn candles(
        &self,
        _symbol: &str,
        _interval: Interval,
        _since_us: Option<i64>,
        _limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        Err(self.unsupported("candles"))
    }

    /// Last trades, oldest first.
    async fn public_trades(&self, _symbol: &str, _limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        Err(self.unsupported("public_trades"))
    }

    /// Next funding payment.
    async fn funding_rate(&self, _symbol: &str) -> ExchangeResult<FundingRate> {
        Err(self.unsupported("funding_rate"))
    }

    /// Past funding payments, oldest first.
    ///
    /// Like every history call: with `since_us` the first `limit` entries from
    /// that time on, without it the newest `limit` of the period the exchange
    /// looks back by default. The adapter turns as many pages as this takes.
    async fn funding_history(
        &self,
        _symbol: &str,
        _since_us: Option<i64>,
        _limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        Err(self.unsupported("funding_history"))
    }

    /// Open interest now.
    async fn open_interest(&self, _symbol: &str) -> ExchangeResult<OpenInterest> {
        Err(self.unsupported("open_interest"))
    }

    /// Past open interest, oldest first. See [`Exchange::funding_history`] for
    /// `since_us` and `limit`.
    async fn open_interest_history(
        &self,
        _symbol: &str,
        _interval: Interval,
        _since_us: Option<i64>,
        _limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        Err(self.unsupported("open_interest_history"))
    }

    /// Money of the account.
    async fn balances(&self) -> ExchangeResult<Balances> {
        Err(self.unsupported("balances"))
    }

    /// Open positions of one symbol or of all.
    async fn positions(&self, _symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        Err(self.unsupported("positions"))
    }

    /// Set the leverage of a symbol. `Ok` when it already has this value.
    ///
    /// Where [`OrderRules::leverage`] names the contract, the exchange may keep
    /// no such setting: the adapter then remembers the value for its next orders,
    /// and a new client does not know it. Name it in
    /// [`OrderRequest::leverage`] there.
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err(self.unsupported("set_leverage"))
    }

    /// Set cross or isolated margin. `Ok` when it is already set.
    async fn set_margin_mode(&self, _symbol: &str, _mode: MarginMode) -> ExchangeResult<()> {
        Err(self.unsupported("set_margin_mode"))
    }

    /// Whether the account holds one position in this symbol or two. Most
    /// exchanges have one mode for the whole account and ignore the symbol.
    async fn position_mode(&self, _symbol: &str) -> ExchangeResult<PositionMode> {
        Err(self.unsupported("position_mode"))
    }

    /// Change the position mode. `Ok` when it is already set. The change is for
    /// this symbol, or for the whole account where the exchange has one mode.
    async fn set_position_mode(&self, _symbol: &str, _mode: PositionMode) -> ExchangeResult<()> {
        Err(self.unsupported("set_position_mode"))
    }

    /// Open the connection that orders go over, and wait until it is ready.
    ///
    /// Call it once at the start. The connection stays open and comes back by
    /// itself. Without this call the first order opens it and goes over HTTP,
    /// and so does every order that finds it closed.
    async fn connect_orders(&self) -> ExchangeResult<()> {
        Err(self.unsupported("connect_orders"))
    }

    /// Send a prepared order. Callers use [`Exchange::place_order`].
    async fn submit_order(&self, _order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        Err(self.unsupported("place_order"))
    }

    /// Change the size or the price of an open order. The size is the new
    /// total, with the part already filled.
    ///
    /// Use the ids of the answer from now on: some exchanges replace the order
    /// with a new one.
    async fn edit_order(
        &self,
        _symbol: &str,
        _id: &OrderId,
        _quantity: Option<Decimal>,
        _price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        Err(self.unsupported("edit_order"))
    }

    /// Cancel an order. [`ErrorKind::OrderNotFound`] when it is not open.
    async fn cancel_order(&self, _symbol: &str, _id: &OrderId) -> ExchangeResult<()> {
        Err(self.unsupported("cancel_order"))
    }

    /// Cancel all open orders of one symbol or of all.
    async fn cancel_all_orders(&self, _symbol: Option<&str>) -> ExchangeResult<()> {
        Err(self.unsupported("cancel_all_orders"))
    }

    /// State of an order.
    async fn order(&self, _symbol: &str, _id: &OrderId) -> ExchangeResult<Order> {
        Err(self.unsupported("order"))
    }

    /// Open orders of one symbol or of all.
    async fn open_orders(&self, _symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        Err(self.unsupported("open_orders"))
    }

    /// Finished orders, oldest first. See [`Exchange::funding_history`] for
    /// `since_us` and `limit`.
    async fn order_history(
        &self,
        _symbol: Option<&str>,
        _since_us: Option<i64>,
        _limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        Err(self.unsupported("order_history"))
    }

    /// Executions, oldest first. See [`Exchange::funding_history`] for
    /// `since_us` and `limit`.
    async fn fills(
        &self,
        _symbol: Option<&str>,
        _since_us: Option<i64>,
        _limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        Err(self.unsupported("fills"))
    }

    /// Order changes and executions as they happen. `buffer` is the number of
    /// events kept for a slow reader. Dropping the stream closes it.
    async fn account_events(&self, _buffer: usize) -> ExchangeResult<AccountStream> {
        Err(self.unsupported("account_events"))
    }

    // Written once for all adapters.

    /// The error of a call the adapter does not have.
    fn unsupported(&self, call: &str) -> ExchangeError {
        ExchangeError::unsupported(self.name(), format!("{call} on {:?}", self.market_type()))
    }

    /// Reach the exchange with a public HTTP request, always a new one. Returns
    /// its clock in microseconds, or `None` where the answer has no time. An
    /// exchange that tells no time is asked for its list of instruments.
    async fn ping(&self) -> ExchangeResult<Option<i64>> {
        if self.capabilities().has(Capability::ServerTime) {
            return self.server_time_us().await.map(Some);
        }
        self.load_instruments().await.map(|_| None)
    }

    /// All instruments of this market, at most an hour old.
    async fn instruments(&self) -> ExchangeResult<Arc<InstrumentBook>> {
        self.instrument_cache()
            .get(self.name(), InstrumentCache::FRESH, || {
                self.load_instruments()
            })
            .await
    }

    /// One instrument, by its unified or native symbol.
    ///
    /// A symbol that is not in the list is looked up once more in a new list,
    /// at most every ten seconds: it may have been listed since.
    async fn instrument(&self, symbol: &str) -> ExchangeResult<Arc<Instrument>> {
        let load = || self.load_instruments();
        let cache = self.instrument_cache();
        let book = cache
            .get(self.name(), InstrumentCache::USABLE, load)
            .await?;
        match book.find(self.name(), symbol) {
            Ok(found) => Ok(found),
            Err(_) => cache
                .get(self.name(), InstrumentCache::RETRY, load)
                .await?
                .find(self.name(), symbol),
        }
    }

    /// Check and round an order without sending it.
    async fn prepare_order(&self, request: &OrderRequest) -> ExchangeResult<PreparedOrder> {
        let instrument = self.instrument(&request.symbol).await?;
        let rules = self.order_rules();
        let price = if order::needs_market_price(request, &instrument, &rules) {
            let prices = self.best_prices(&instrument.symbol).await?;
            prices.price_for(request.side)
        } else {
            None
        };
        order::prepare(self.name(), request, instrument, &rules, price)
    }

    /// Place an order.
    ///
    /// The size is rounded down to the step of the instrument. A buy price is
    /// rounded down and a sell price up. A take profit and a stop loss go with
    /// the order where the exchange allows it. Elsewhere a market entry is
    /// followed by separate reduce-only orders, and the answer says what became
    /// of each; a limit entry with exits is refused there.
    ///
    /// # Errors
    ///
    /// After [`ErrorKind::OutcomeUnknown`] the order may exist. Read it with
    /// [`Exchange::order`] and the client id from the error before trying again.
    async fn place_order(&self, request: &OrderRequest) -> ExchangeResult<OrderAck> {
        let order = self.prepare_order(request).await?;
        place_prepared(self, order).await
    }

    /// Close the position of a symbol at the market price: both sides of a
    /// hedged account, or only `side`.
    ///
    /// [`ErrorKind::PositionNotFound`] when there is nothing to close, and
    /// [`ErrorKind::Unsupported`] on an exchange without reduce-only orders.
    async fn close_position(
        &self,
        symbol: &str,
        side: Option<PositionSide>,
    ) -> ExchangeResult<Vec<ClosedPosition>> {
        close_positions(self, symbol, side).await
    }

    /// Set the leverage and open a position worth `margin` × `leverage`.
    ///
    /// An exchange without [`Capability::SetLeverage`] has no such setting. The
    /// position has the same size there, and the exchange works out its margin.
    ///
    /// On a hedged account the order names the side of the position, where the
    /// adapter can read the mode ([`Capability::PositionMode`]).
    async fn open_position(&self, entry: &EntryRequest) -> ExchangeResult<OrderAck> {
        open_position(self, entry).await
    }
}

/// A position to open from an amount of margin.
#[derive(Debug, Clone, PartialEq)]
pub struct EntryRequest {
    /// Symbol.
    pub symbol: String,
    /// Long or short.
    pub side: PositionSide,
    /// Margin in the settlement currency. The position is worth `margin` ×
    /// `leverage`.
    pub margin: Decimal,
    /// Leverage. 1 on spot.
    pub leverage: u32,
    /// Take profit, in percent of price movement from the entry.
    pub take_profit_percent: Option<Decimal>,
    /// Stop loss, in percent of price movement from the entry.
    pub stop_loss_percent: Option<Decimal>,
    /// Price to work with. Without one the ticker is read first.
    pub reference_price: Option<Decimal>,
    /// Your id of the order.
    pub client_order_id: Option<String>,
}

impl EntryRequest {
    /// A position without exits.
    pub fn new(
        symbol: impl Into<String>,
        side: PositionSide,
        margin: Decimal,
        leverage: u32,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            margin,
            leverage,
            take_profit_percent: None,
            stop_loss_percent: None,
            reference_price: None,
            client_order_id: None,
        }
    }
}

/// One order sent to close a position.
#[derive(Debug, Clone, PartialEq)]
pub struct ClosedPosition {
    /// Side of the position.
    pub side: PositionSide,
    /// Size the order closes.
    pub quantity: Decimal,
    /// What the exchange answered.
    pub result: ExchangeResult<OrderAck>,
}

async fn place_prepared<E: Exchange + ?Sized>(
    exchange: &E,
    mut order: PreparedOrder,
) -> ExchangeResult<OrderAck> {
    let rules = exchange.order_rules();
    let mut exits = Vec::new();
    if !rules.attached_exits && (order.take_profit.is_some() || order.stop_loss.is_some()) {
        // Check both before the entry is sent.
        for (exit, profit) in [
            (order.take_profit.take(), true),
            (order.stop_loss.take(), false),
        ] {
            if let Some(exit) = exit {
                let request = order::exit_request(&order, exit, profit);
                let exit = order::prepare(
                    exchange.name(),
                    &request,
                    order.instrument.clone(),
                    &rules,
                    None,
                )?;
                exits.push((exit, profit));
            }
        }
    }
    let mut ack = submit(exchange, &order).await?;
    for (exit, profit) in exits {
        let placed = match ack.died() {
            true => Err(ExchangeError::new(
                ErrorKind::PositionNotFound,
                exchange.name(),
                "the entry was not filled",
            )),
            false => submit(exchange, &exit).await,
        };
        let leg = match placed {
            Ok(placed) if placed.died() => ExitLeg::Failed {
                error: ExchangeError::new(
                    ErrorKind::OrderRejected,
                    exchange.name(),
                    format!("order {} ended as {:?}", placed.order_id, placed.status),
                ),
            },
            Ok(placed) => ExitLeg::Placed {
                order_id: placed.order_id,
            },
            Err(error) => ExitLeg::Failed { error },
        };
        if profit {
            ack.take_profit = leg;
        } else {
            ack.stop_loss = leg;
        }
    }
    Ok(ack)
}

async fn submit<E: Exchange + ?Sized>(
    exchange: &E,
    order: &PreparedOrder,
) -> ExchangeResult<OrderAck> {
    exchange
        .submit_order(order)
        .await
        .and_then(|ack| order::check_ack(exchange.name(), ack))
        .map_err(|error| order::name_order(error, order))
}

async fn close_positions<E: Exchange + ?Sized>(
    exchange: &E,
    symbol: &str,
    side: Option<PositionSide>,
) -> ExchangeResult<Vec<ClosedPosition>> {
    // An order that is not reduce-only could open the opposite position.
    if exchange.market_type() == MarketType::Spot || !exchange.order_rules().reduce_only {
        return Err(exchange.unsupported("close_position"));
    }
    let instrument = exchange.instrument(symbol).await?;
    let mut closed = Vec::new();
    for position in exchange.positions(Some(&instrument.symbol)).await? {
        let wanted = side.is_none_or(|side| side == position.side);
        if !wanted || position.quantity.is_zero() || position.symbol != instrument.symbol {
            continue;
        }
        let order_side = match position.side {
            PositionSide::Long => OrderSide::Sell,
            PositionSide::Short => OrderSide::Buy,
        };
        let mut left = position.quantity;
        while left > Decimal::ZERO {
            let most = instrument
                .max_order_qty(true)
                .filter(|max| *max > Decimal::ZERO);
            let quantity = most.map_or(left, |most| left.min(most));
            left -= quantity;
            let mut request =
                OrderRequest::market(&instrument.symbol, order_side, Amount::Base(quantity))
                    .reduce_only(true);
            request.position_side = position.hedged.then_some(position.side);
            closed.push(ClosedPosition {
                side: position.side,
                quantity,
                result: exchange.place_order(&request).await,
            });
        }
    }
    if closed.is_empty() {
        return Err(ExchangeError::new(
            ErrorKind::PositionNotFound,
            exchange.name(),
            &instrument.symbol,
        ));
    }
    Ok(closed)
}

async fn open_position<E: Exchange + ?Sized>(
    exchange: &E,
    entry: &EntryRequest,
) -> ExchangeResult<OrderAck> {
    let invalid = |message: &str| ExchangeError::invalid_order(exchange.name(), message);
    let instrument = exchange.instrument(&entry.symbol).await?;
    let spot = instrument.kind == InstrumentKind::Spot;
    if entry.leverage == 0 || spot && entry.leverage != 1 {
        return Err(invalid("the leverage must be 1 or more, and 1 on spot"));
    }
    if spot && entry.side == PositionSide::Short {
        return Err(exchange.unsupported("a short position"));
    }
    let side = match entry.side {
        PositionSide::Long => OrderSide::Buy,
        PositionSide::Short => OrderSide::Sell,
    };
    let price = match entry.reference_price {
        Some(price) => Some(price),
        None => {
            let prices = exchange.best_prices(&instrument.symbol).await?;
            prices.price_for(side)
        }
    };
    let price = price
        .filter(|price| *price > Decimal::ZERO)
        .ok_or_else(|| invalid("no price to work out the size of the position"))?;

    let value = entry.margin * Decimal::from(entry.leverage);
    let amount = match instrument.kind {
        InstrumentKind::Inverse => Amount::Base(value * price),
        InstrumentKind::Linear => Amount::Base(value / price),
        InstrumentKind::Spot => Amount::Quote(value),
    };
    let exit_at = |percent: Decimal, profit: bool| {
        let share = percent / Decimal::ONE_HUNDRED;
        let up = profit == (entry.side == PositionSide::Long);
        let factor = if up {
            Decimal::ONE + share
        } else {
            Decimal::ONE - share
        };
        ExitTrigger::market(price * factor)
    };
    let mut request = OrderRequest::market(&instrument.symbol, side, amount);
    request.take_profit = entry
        .take_profit_percent
        .map(|percent| exit_at(percent, true));
    request.stop_loss = entry
        .stop_loss_percent
        .map(|percent| exit_at(percent, false));
    request.client_order_id = entry.client_order_id.clone();

    // Refuse a bad order before the leverage of the account is changed.
    let rules = exchange.order_rules();
    let mut order = order::prepare(
        exchange.name(),
        &request,
        instrument.clone(),
        &rules,
        Some(price),
    )?;
    if !spot {
        let symbol = &instrument.symbol;
        let known = rules.position_side && exchange.capabilities().has(Capability::PositionMode);
        if known && exchange.position_mode(symbol).await? == PositionMode::Hedge {
            order.position_side = Some(entry.side);
        }
        if exchange.capabilities().has(Capability::SetLeverage) {
            exchange.set_leverage(symbol, entry.leverage).await?;
        }
    }
    place_prepared(exchange, order).await
}
