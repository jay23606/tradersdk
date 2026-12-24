//! The first trait of this crate, [`ExchangeTrader`], for every new adapter.
//!
//! Code written against `ExchangeTrader` keeps working while adapters move to
//! [`Exchange`]. It gets floats and milliseconds, as before, and the checks of
//! the new trait: an unknown direction, a size below the step or a leverage the
//! exchange refused is an error and nothing is sent.

use super::{
    AccountEvent, Amount, Capability, EntryRequest, Exchange, ExitLeg, OrderAck, OrderId,
    OrderRequest,
};
use crate::error::{ErrorKind, ExchangeError};
use crate::models::{
    AccountBalance, Balance, CapabilityStatus, ExchangeCapabilities, FundingRateEntry, Interval,
    MarketType, OpenInterestEntry, OrderInfo, OrderResult, OrderSide, OrderTestResult, OrderType,
    OrderUpdateEvent, Orderbook, OrderbookLevel, PositionSide, TickerInfo, TimeInForce,
};
use crate::num::{decimal_from_f64, decimal_to_f64};
use crate::traits::ExchangeTrader;
use anyhow::Result;
use async_trait::async_trait;
use rust_decimal::Decimal;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

/// Events kept for a slow reader of the account stream.
const EVENTS: usize = 1024;

#[async_trait]
impl<T: Exchange + 'static> ExchangeTrader for T {
    fn exchange_name(&self) -> &str {
        self.name()
    }

    fn market_type(&self) -> MarketType {
        Exchange::market_type(self)
    }

    fn capabilities(&self) -> ExchangeCapabilities {
        capabilities(self)
    }

    async fn test_connection(&self) -> Result<bool> {
        self.server_time_us().await?;
        if Exchange::capabilities(self).has(Capability::Balances) {
            // Only a signed call shows that the key works.
            if let Err(error) = self.balances().await {
                if !error.is_no_credentials() {
                    return Err(error.into());
                }
            }
        }
        Ok(true)
    }

    async fn get_server_time(&self) -> Result<i64> {
        Ok(self.server_time_us().await? / 1000)
    }

    async fn get_balance(&self) -> Result<AccountBalance> {
        let balances = self.balances().await?;
        let currency = balances.currency.clone().unwrap_or_else(|| "USDT".into());
        let main = balances.asset(&currency);
        let total = balances.equity.or(main.map(|asset| asset.total));
        let available = balances.available.or(main.map(|asset| asset.available));
        Ok(AccountBalance {
            total_balance: total.map_or(0.0, decimal_to_f64),
            available_balance: available.map_or(0.0, decimal_to_f64),
            currency,
            balances: balances
                .assets
                .iter()
                .map(|asset| Balance {
                    asset: asset.asset.clone(),
                    free: decimal_to_f64(asset.available),
                    locked: decimal_to_f64((asset.total - asset.available).max(Decimal::ZERO)),
                })
                .collect(),
            ..AccountBalance::default()
        })
    }

    async fn get_current_price(&self, symbol: &str) -> Result<f64> {
        Ok(decimal_to_f64(last_price(self, symbol).await?))
    }

    async fn get_ticker(&self, symbol: &str) -> Result<TickerInfo> {
        let has = |capability| Exchange::capabilities(self).has(capability);
        let (ticker, funding, interest) = tokio::join!(
            self.ticker(symbol),
            async {
                match has(Capability::FundingRate) {
                    true => self.funding_rate(symbol).await.map(Some),
                    false => Ok(None),
                }
            },
            async {
                match has(Capability::OpenInterest) {
                    true => self.open_interest(symbol).await.map(Some),
                    false => Ok(None),
                }
            },
        );
        let (ticker, funding, interest) = (ticker?, funding?, interest?);
        let float = |value: Option<Decimal>| value.map(decimal_to_f64);
        let last = ticker
            .last
            .or(ticker.mark)
            .ok_or_else(|| no_price(self, symbol))?;
        let change = ticker
            .open_24h
            .filter(|open| !open.is_zero())
            .map(|open| (last - open) / open * Decimal::ONE_HUNDRED);
        Ok(TickerInfo {
            last_price: decimal_to_f64(last),
            bid_price: float(ticker.bid),
            ask_price: float(ticker.ask),
            high_24h: float(ticker.high_24h),
            low_24h: float(ticker.low_24h),
            volume_24h: float(ticker.volume_24h),
            turnover_24h: float(ticker.turnover_24h),
            change_24h: float(change),
            open_interest: interest.as_ref().map(|now| decimal_to_f64(now.quantity)),
            open_interest_value: float(interest.and_then(|now| now.value)),
            funding_rate: funding.as_ref().map(|next| decimal_to_f64(next.rate)),
            next_funding_time: funding.map(|next| next.funding_us / 1000),
            mark_price: float(ticker.mark),
            index_price: float(ticker.index),
            timestamp: millis(ticker.ts_us),
            symbol: ticker.symbol,
        })
    }

    async fn get_orderbook(&self, symbol: &str, depth: u32) -> Result<Orderbook> {
        let book = self.order_book(symbol, depth).await?;
        let levels = |side: &[super::BookLevel]| {
            side.iter()
                .map(|level| {
                    OrderbookLevel::new(decimal_to_f64(level.price), decimal_to_f64(level.quantity))
                })
                .collect()
        };
        Ok(Orderbook {
            bids: levels(&book.bids),
            asks: levels(&book.asks),
            timestamp: millis(book.ts_us),
            symbol: book.symbol,
        })
    }

    async fn get_funding_rate_history(
        &self,
        symbol: &str,
        limit: u32,
    ) -> Result<Vec<FundingRateEntry>> {
        let history = self.funding_history(symbol, None, limit).await?;
        Ok(history
            .into_iter()
            .map(|entry| FundingRateEntry {
                symbol: entry.symbol,
                funding_rate: decimal_to_f64(entry.rate),
                funding_time: entry.funding_us / 1000,
            })
            .collect())
    }

    async fn get_open_interest_history(
        &self,
        symbol: &str,
        interval: &str,
        limit: u32,
    ) -> Result<Vec<OpenInterestEntry>> {
        let interval: Interval = interval.parse()?;
        let history = self
            .open_interest_history(symbol, interval, None, limit)
            .await?;
        Ok(history
            .into_iter()
            .map(|entry| OpenInterestEntry {
                symbol: entry.symbol,
                open_interest: decimal_to_f64(entry.quantity),
                open_interest_value: entry.value.map_or(0.0, decimal_to_f64),
                timestamp: millis(entry.ts_us),
            })
            .collect())
    }

    async fn set_leverage(&self, symbol: Option<&str>, leverage: u32) -> Result<bool> {
        let symbol = symbol.ok_or_else(|| {
            ExchangeError::invalid_order(self.name(), "the leverage is set for one symbol: name it")
        })?;
        Exchange::set_leverage(self, symbol, leverage).await?;
        Ok(true)
    }

    async fn execute_fast_entry(
        &self,
        symbol: &str,
        direction: &str,
        usdt_amount: f64,
        leverage: u32,
        tp_percent: Option<f64>,
        sl_percent: Option<f64>,
        current_price: Option<f64>,
    ) -> Result<OrderResult> {
        let side: PositionSide = direction.parse()?;
        // Zero percent and a zero price have always meant "not set" here.
        let set = |name, value: Option<f64>| {
            let value = value.filter(|value| *value != 0.0);
            value.map(|value| decimal(self, name, value)).transpose()
        };
        let mut entry = EntryRequest::new(
            symbol,
            side,
            decimal(self, "amount", usdt_amount)?,
            leverage,
        );
        entry.take_profit_percent = set("take profit", tp_percent)?;
        entry.stop_loss_percent = set("stop loss", sl_percent)?;
        entry.reference_price = set("price", current_price)?;
        Ok(result(self.open_position(&entry).await?, OrderType::Market))
    }

    async fn place_market_order(
        &self,
        symbol: &str,
        side: OrderSide,
        quantity: f64,
    ) -> Result<OrderResult> {
        let amount = Amount::Base(decimal(self, "size", quantity)?);
        let ack = self
            .place_order(&OrderRequest::market(symbol, side, amount))
            .await?;
        Ok(result(ack, OrderType::Market))
    }

    async fn place_limit_order(
        &self,
        symbol: &str,
        side: OrderSide,
        quantity: f64,
        price: f64,
        reduce_only: bool,
    ) -> Result<OrderResult> {
        let amount = Amount::Base(decimal(self, "size", quantity)?);
        let price = decimal(self, "price", price)?;
        let request = OrderRequest::limit(symbol, side, amount, price).reduce_only(reduce_only);
        Ok(result(self.place_order(&request).await?, OrderType::Limit))
    }

    /// `false` when the order was not open any more.
    async fn cancel_order(&self, symbol: &str, order_id: &str) -> Result<bool> {
        match Exchange::cancel_order(self, symbol, &OrderId::Exchange(order_id.into())).await {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == ErrorKind::OrderNotFound => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn get_order_status(&self, symbol: &str, order_id: &str) -> Result<OrderInfo> {
        let order = self
            .order(symbol, &OrderId::Exchange(order_id.into()))
            .await?;
        let quantity = order.quantity.unwrap_or(order.filled);
        Ok(OrderInfo {
            order_type: order_type(&order),
            price: order.price.map_or(0.0, decimal_to_f64),
            quantity: decimal_to_f64(quantity),
            filled_quantity: decimal_to_f64(order.filled),
            remaining_quantity: order.remaining().map_or(0.0, decimal_to_f64),
            avg_price: order.avg_price.map(decimal_to_f64),
            timestamp: millis(order.updated_us.or(order.created_us)),
            time_in_force: order.time_in_force.unwrap_or(TimeInForce::GTC),
            reduce_only: order.reduce_only,
            order_id: order.order_id,
            client_order_id: order.client_order_id,
            symbol: order.symbol,
            status: order.status,
            side: order.side,
        })
    }

    async fn close_position(&self, symbol: &str) -> Result<OrderResult> {
        let mut closed = Vec::new();
        let mut failed = Vec::new();
        for order in Exchange::close_position(self, symbol, None).await? {
            match order.result {
                Ok(ack) => closed.push(ack),
                Err(error) => failed.push((order.side, order.quantity, error)),
            }
        }
        if closed.is_empty() {
            if let Some((_, _, error)) = failed.into_iter().next() {
                return Err(error.into());
            }
            return Err(
                ExchangeError::new(ErrorKind::PositionNotFound, self.name(), symbol).into(),
            );
        }
        let mut total = result(closed.remove(0), OrderType::Market);
        for ack in closed {
            let next = result(ack, OrderType::Market);
            total.success &= next.success;
            total.quantity = Some(total.quantity.unwrap_or(0.0) + next.quantity.unwrap_or(0.0));
            total.position_size = total.quantity;
            total.entry_price = None;
            total.position_usdt = None;
        }
        if !failed.is_empty() {
            total.success = false;
            let left: Vec<String> = failed
                .iter()
                .map(|(side, quantity, error)| format!("{side} {quantity} is still open: {error}"))
                .collect();
            total.error = Some(left.join("; "));
        }
        Ok(total)
    }

    async fn test_market_order(
        &self,
        symbol: &str,
        side: OrderSide,
        usdt_amount: f64,
    ) -> Result<OrderTestResult> {
        let price = last_price(self, symbol).await?;
        dry_run(self, symbol, side, usdt_amount, price, OrderType::Market).await
    }

    async fn test_limit_order(
        &self,
        symbol: &str,
        side: OrderSide,
        usdt_amount: f64,
        price: f64,
    ) -> Result<OrderTestResult> {
        let price = decimal(self, "price", price)?;
        dry_run(self, symbol, side, usdt_amount, price, OrderType::Limit).await
    }

    async fn subscribe_order_updates(
        &self,
        sender: broadcast::Sender<OrderUpdateEvent>,
    ) -> Result<JoinHandle<()>> {
        let exchange = self.name();
        let mut events = self.account_events(EVENTS).await?;
        Ok(tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                match event {
                    // An error means that nobody listens now. Somebody may later.
                    AccountEvent::Order(order) => drop(sender.send(update(exchange, order))),
                    AccountEvent::Fill(_) => {}
                    AccountEvent::Reconnected => {
                        tracing::warn!(
                            exchange,
                            "account stream reconnected, orders may be missed"
                        );
                    }
                    AccountEvent::Unreadable(error) => {
                        tracing::warn!(exchange, %error, "unreadable account event");
                    }
                    AccountEvent::Closed(error) => {
                        tracing::error!(exchange, %error, "account stream closed");
                    }
                }
            }
        }))
    }
}

fn millis(us: Option<i64>) -> i64 {
    us.map_or_else(crate::utils::timestamp_ms, |us| us / 1000)
}

fn decimal<T: Exchange>(exchange: &T, name: &str, value: f64) -> Result<Decimal> {
    decimal_from_f64(value).ok_or_else(|| {
        ExchangeError::invalid_order(exchange.name(), format!("{value} is not a {name}")).into()
    })
}

fn no_price<T: Exchange>(exchange: &T, symbol: &str) -> ExchangeError {
    ExchangeError::invalid_response(exchange.name(), format!("no price of {symbol}"))
}

async fn last_price<T: Exchange>(exchange: &T, symbol: &str) -> Result<Decimal> {
    let ticker = exchange.ticker(symbol).await?;
    let price = ticker.last.or(ticker.mark);
    Ok(price.ok_or_else(|| no_price(exchange, symbol))?)
}

fn result(ack: OrderAck, order_type: OrderType) -> OrderResult {
    let exits = [
        ("take profit", &ack.take_profit),
        ("stop loss", &ack.stop_loss),
    ];
    let mut problems: Vec<String> = exits
        .into_iter()
        .filter_map(|(name, leg)| match leg {
            ExitLeg::Failed { error } => Some(format!("no {name}: {error}")),
            _ => None,
        })
        .collect();
    let success = !ack.died();
    if !success {
        problems.insert(
            0,
            format!("the order ended as {:?} without a fill", ack.status),
        );
    }
    let quantity = ack.quantity.or(ack.filled);
    OrderResult {
        success,
        position_usdt: quantity
            .zip(ack.avg_price)
            .map(|(quantity, price)| decimal_to_f64(quantity * price)),
        quantity: quantity.map(decimal_to_f64),
        position_size: quantity.map(decimal_to_f64),
        entry_price: ack.avg_price.map(decimal_to_f64),
        error: (!problems.is_empty()).then(|| problems.join("; ")),
        order_id: Some(ack.order_id),
        symbol: ack.symbol,
        side: ack.side,
        order_type,
        raw_response: None,
    }
}

async fn dry_run<T: Exchange>(
    exchange: &T,
    symbol: &str,
    side: OrderSide,
    cost: f64,
    price: Decimal,
    order_type: OrderType,
) -> Result<OrderTestResult> {
    let amount = Amount::Quote(decimal(exchange, "amount", cost)?);
    let mut request = OrderRequest::new(symbol, side, order_type, amount);
    request.price = (order_type == OrderType::Limit).then_some(price);
    let (quantity, error) = match exchange.prepare_order(&request).await {
        Ok(order) => {
            let bought = |quote: Decimal| quote.checked_div(price).unwrap_or_default();
            let quantity = match order.amount {
                Amount::Base(quantity) => quantity,
                Amount::Quote(quote) => bought(quote),
            };
            (decimal_to_f64(quantity), None)
        }
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::InvalidOrder | ErrorKind::Unsupported | ErrorKind::SymbolNotFound
            ) =>
        {
            (0.0, Some(error.to_string()))
        }
        Err(error) => return Err(error.into()),
    };
    Ok(OrderTestResult {
        valid: error.is_none(),
        order_type: order_type.to_string(),
        side: side.to_string(),
        symbol: symbol.to_string(),
        quantity,
        price: Some(decimal_to_f64(price)),
        estimated_cost: cost,
        error,
    })
}

fn order_type(order: &super::Order) -> OrderType {
    order.order_type.unwrap_or(match order.price {
        Some(price) if !price.is_zero() => OrderType::Limit,
        _ => OrderType::Market,
    })
}

fn update(exchange: &str, order: super::Order) -> OrderUpdateEvent {
    let received_at = crate::utils::timestamp_ms();
    let (fee, fee_currency) = match order.fee.clone() {
        Some(fee) => (Some(decimal_to_f64(fee.amount)), Some(fee.asset)),
        None => (None, None),
    };
    OrderUpdateEvent {
        exchange: exchange.to_string(),
        order_type: order_type(&order),
        price: order.price.map_or(0.0, decimal_to_f64),
        quantity: decimal_to_f64(order.quantity.unwrap_or(order.filled)),
        filled_quantity: decimal_to_f64(order.filled),
        avg_fill_price: order.avg_price.map(decimal_to_f64),
        fee,
        fee_currency,
        exchange_timestamp: order
            .updated_us
            .or(order.created_us)
            .map_or(received_at, |us| us / 1000),
        received_at,
        raw: None,
        order_id: order.order_id,
        client_order_id: order.client_order_id,
        symbol: order.symbol,
        status: order.status,
        side: order.side,
    }
}

fn capabilities<T: Exchange>(exchange: &T) -> ExchangeCapabilities {
    let calls = Exchange::capabilities(exchange);
    let rules = exchange.order_rules();
    let swap = Exchange::market_type(exchange) == MarketType::Swap;
    let when = |yes: bool| match yes {
        true => CapabilityStatus::Supported,
        false => CapabilityStatus::NotSupported,
    };
    let has = |capability| when(calls.has(capability));
    let places = calls.has(Capability::PlaceOrder);
    let takes = |order_type| places && rules.accepts(order_type);
    let no = CapabilityStatus::NotSupported;
    // One adapter is one market: ask an adapter of the other market about it.
    let market = |mine: bool| match mine {
        true => CapabilityStatus::Supported,
        false => CapabilityStatus::Unknown,
    };
    ExchangeCapabilities {
        spot: market(!swap),
        swap: market(swap),
        futures: no,
        option: no,
        margin: no,
        create_market_order: when(takes(OrderType::Market)),
        create_limit_order: when(takes(OrderType::Limit)),
        create_stop_market_order: when(takes(OrderType::StopMarket)),
        create_stop_limit_order: when(takes(OrderType::StopLimit)),
        create_take_profit_order: when(
            takes(OrderType::TakeProfitMarket) || takes(OrderType::TakeProfitLimit),
        ),
        create_trailing_stop_order: when(takes(OrderType::TrailingStop)),
        create_post_only_order: when(
            places && rules.time_in_force.contains(&TimeInForce::PostOnly),
        ),
        create_reduce_only_order: when(places && swap && rules.reduce_only),
        create_orders_batch: no,
        cancel_order: has(Capability::CancelOrder),
        cancel_all_orders: has(Capability::CancelAllOrders),
        edit_order: has(Capability::EditOrder),
        get_order_status: has(Capability::GetOrder),
        get_open_orders: has(Capability::OpenOrders),
        get_order_history: has(Capability::OrderHistory),
        get_order_trades: has(Capability::Fills),
        set_leverage: has(Capability::SetLeverage),
        set_margin_mode: has(Capability::SetMarginMode),
        set_position_mode: has(Capability::PositionMode),
        close_position: when(places && swap && calls.has(Capability::Positions)),
        get_position: has(Capability::Positions),
        get_positions: has(Capability::Positions),
        get_current_price: has(Capability::Ticker),
        get_ticker: has(Capability::Ticker),
        get_orderbook: has(Capability::OrderBook),
        get_ohlcv: has(Capability::Candles),
        get_trades: has(Capability::PublicTrades),
        get_funding_rate: has(Capability::FundingRate),
        get_funding_rate_history: has(Capability::FundingHistory),
        get_open_interest: has(Capability::OpenInterest),
        get_open_interest_history: has(Capability::OpenInterestHistory),
        get_balance: has(Capability::Balances),
        get_server_time: CapabilityStatus::Supported,
        test_connection: CapabilityStatus::Supported,
        ws_orderbook: no,
        ws_trades: no,
        ws_ticker: no,
        ws_orders: has(Capability::AccountEvents),
        ws_positions: no,
        ws_balance: no,
        execute_fast_entry: when(places && (!swap || calls.has(Capability::SetLeverage))),
        format_symbol: CapabilityStatus::Supported,
        withdraw: no,
        get_deposit_address: no,
        transfer: no,
    }
}
