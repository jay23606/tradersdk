//! The exchange interface over the JSON-RPC API.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::Api;
use crate::config::NAME;
use crate::wire::{
    read, us, Arg, BookRow, InstrumentRow, Names, OrderRow, Params, Placed, PositionRow, Summaries,
    TickerRow, TradeRow, Trades,
};

/// Depths that the order book can be asked for.
const DEPTHS: [u32; 8] = [1, 5, 10, 20, 50, 100, 1_000, 10_000];

/// Most trades in one answer.
const TRADES: u32 = 1_000;

const SPOT: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::Balances,
    Capability::ConnectOrders,
    Capability::PlaceOrder,
    Capability::EditOrder,
    Capability::CancelOrder,
    Capability::CancelAllOrders,
    Capability::GetOrder,
    Capability::OpenOrders,
    Capability::OrderHistory,
    Capability::Fills,
    Capability::AccountEvents,
]);

const SWAP: Capabilities = SPOT.with(&[
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::Positions,
]);

/// Deribit: spot, or perpetual contracts, inverse and linear.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about Deribit:
///
/// - Sizes of inverse perpetuals are in US dollars.
/// - Orders, changes and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders).
/// - The funding rate is the one of eight hours. Funding is charged all the
///   time, and its history has one rate for each hour.
/// - Positions are net: there is no hedge mode, and no call sets leverage or the
///   margin mode. [`open_position`](Exchange::open_position) uses the leverage
///   for the size only, and the whole account is the margin of the position.
/// - A client id is a label, which Deribit does not keep unique. Cancelling by
///   it cancels every open order that has it.
/// - Daily candles open at 08:00 UTC.
/// - Spot pairs that are routed to Coinbase have no public trades, and take
///   market, limit and stop limit orders only.
/// - The history of spot orders and fills is read by instrument, so it needs a
///   symbol.
/// - Candles of four hours and of a week are not offered.
#[derive(Clone)]
pub struct DeribitTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl DeribitTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    /// Connect with an API key. An empty key or secret leaves the public calls.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`DeribitTrader::with_config`] returns
    /// that as an error.
    #[must_use]
    pub fn new(api_key: &str, api_secret: &str, testnet: bool, market_type: MarketType) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            config = config.credentials(Credentials::new(api_key, api_secret));
        }
        Self::with_config(config).expect("the HTTP client starts")
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    /// The name of the market in requests.
    pub(crate) fn kind(&self) -> &'static str {
        match self.market_type() {
            MarketType::Spot => "spot",
            MarketType::Swap => "future",
        }
    }

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names { book }
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    async fn ticker_row(&self, instrument: &Instrument) -> ExchangeResult<TickerRow> {
        let params = Params::new().text("instrument_name", &instrument.native);
        Ok(self.api.get("public/ticker", &params).await?.result)
    }

    async fn order_list(&self, method: &str, params: &Params) -> ExchangeResult<Vec<OrderRow>> {
        let rows: Vec<Box<RawValue>> = self.api.get(method, params).await?.result;
        rows.iter().map(|row| read(row.get(), method)).collect()
    }

    /// The orders with a label, which is not unique. The exchange only knows
    /// those that are open or ended not long ago.
    async fn labelled(
        &self,
        instrument: &Instrument,
        label: &str,
    ) -> ExchangeResult<Vec<OrderRow>> {
        // A contract is filed under the currency it settles in, and a spot pair
        // under one of its two.
        let currencies = match &instrument.settle {
            Some(settle) => vec![settle.clone()],
            None => vec![instrument.base.clone(), instrument.quote.clone()],
        };
        let mut found = Vec::new();
        for currency in currencies {
            let params = Params::new()
                .text("currency", currency)
                .text("label", label);
            let method = "private/get_order_state_by_label";
            found = self.order_list(method, &params).await?;
            found.retain(|row| row.instrument_name == instrument.native);
            if !found.is_empty() {
                break;
            }
        }
        Ok(found)
    }

    /// The one order an id names on an instrument.
    async fn look_up(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<OrderRow> {
        let missing = || {
            let message = format!("no order {} on {}", id.as_str(), instrument.symbol);
            ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
        };
        let mut rows = match id {
            OrderId::Exchange(id) => {
                let params = Params::new().text("order_id", id);
                let method = "private/get_order_state";
                vec![self.api.get::<OrderRow>(method, &params).await?.result]
            }
            OrderId::Client(label) => {
                let mut rows = self.labelled(instrument, label).await?;
                let open = |row: &OrderRow| !row.status().is_final();
                if rows.iter().any(open) {
                    rows.retain(open);
                }
                rows
            }
        };
        rows.retain(|row| row.instrument_name == instrument.native);
        if rows.len() > 1 {
            let message = format!("more than one order has the client id {}", id.as_str());
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        rows.pop().ok_or_else(missing)
    }

    /// An order with a client id that ended too long ago to be looked up.
    async fn in_history(&self, symbol: &str, label: &str) -> ExchangeResult<Option<Order>> {
        let orders = self.read_orders(Some(symbol), None, TRADES).await?;
        let mut found = orders
            .into_iter()
            .filter(|order| order.client_order_id.as_deref() == Some(label));
        let order = found.next();
        match found.next() {
            None => Ok(order),
            Some(_) => {
                let message = format!("more than one order has the client id {label}");
                Err(ExchangeError::invalid_order(NAME, message))
            }
        }
    }

    /// The socket can say that there is no such order when there is one that it
    /// does not reach, so the order is looked up before that is reported.
    async fn confirm_gone(
        &self,
        instrument: &Instrument,
        id: &OrderId,
        refused: ExchangeError,
    ) -> ExchangeResult<()> {
        match self.look_up(instrument, id).await {
            Ok(row) if !row.status().is_final() => Err(ExchangeError::new(
                ErrorKind::Exchange,
                NAME,
                format!("order {} is still open", id.as_str()),
            )),
            _ => Err(refused),
        }
    }
}

fn trigger_name(trigger: TriggerBy) -> &'static str {
    match trigger {
        TriggerBy::Last => "last_price",
        TriggerBy::Mark => "mark_price",
        TriggerBy::Index => "index_price",
    }
}

fn order_type_name(order_type: OrderType) -> ExchangeResult<&'static str> {
    Ok(match order_type {
        OrderType::Market => "market",
        OrderType::Limit => "limit",
        OrderType::StopMarket => "stop_market",
        OrderType::StopLimit => "stop_limit",
        OrderType::TakeProfitMarket => "take_market",
        OrderType::TakeProfitLimit => "take_limit",
        other => {
            let message = format!("no orders of type {other:?}");
            return Err(ExchangeError::invalid_order(NAME, message));
        }
    })
}

/// The method and the parameters of a new order.
fn new_order(order: &PreparedOrder) -> ExchangeResult<(&'static str, Params)> {
    let method = match order.side {
        OrderSide::Buy => "private/buy",
        OrderSide::Sell => "private/sell",
    };
    // Base coins, and dollars on an inverse contract, which is what `amount`
    // is here.
    let amount = order.quantity().ok_or_else(|| {
        ExchangeError::invalid_order(NAME, "Deribit takes no size in the quote currency")
    })?;
    let mut params = Params::new()
        .text("instrument_name", &order.instrument.native)
        .number("amount", amount)
        .text("type", order_type_name(order.order_type)?)
        .text("label", order.client_id());
    if let Some(price) = order.price {
        params = params.number("price", price);
    }
    let priced = order.price.is_some();
    match order.time_in_force {
        // What a market order does anyway is not sent.
        TimeInForce::GTC if !priced => {}
        TimeInForce::GTC => params = params.text("time_in_force", "good_til_cancelled"),
        TimeInForce::IOC => params = params.text("time_in_force", "immediate_or_cancel"),
        TimeInForce::FOK => params = params.text("time_in_force", "fill_or_kill"),
        TimeInForce::GTX | TimeInForce::PostOnly => {
            // Without the second flag the exchange moves the price instead.
            params = params
                .flag("post_only", true)
                .flag("reject_post_only", true);
        }
    }
    if order.reduce_only {
        params = params.flag("reduce_only", true);
    }
    if let Some(price) = order.trigger_price {
        params = params
            .text("trigger", trigger_name(order.trigger_by))
            .number("trigger_price", price);
    }
    attach_exits(order, amount, &mut params);
    Ok((method, params))
}

/// Take profit and stop loss, placed when the order fills.
fn attach_exits(order: &PreparedOrder, amount: Decimal, params: &mut Params) {
    let direction = match order.side {
        OrderSide::Buy => "sell",
        OrderSide::Sell => "buy",
    };
    let exits: Vec<Params> = [
        (&order.take_profit, "take_market", "take_limit"),
        (&order.stop_loss, "stop_market", "stop_limit"),
    ]
    .into_iter()
    .filter_map(|(exit, market, limit)| {
        let exit = exit.as_ref()?;
        let kind = match exit.order_price {
            Some(_) => limit,
            None => market,
        };
        let mut leg = Params::new()
            .number("amount", amount)
            .text("direction", direction)
            .text("type", kind)
            .text("trigger", trigger_name(exit.trigger_by))
            .number("trigger_price", exit.trigger_price)
            .flag("reduce_only", true);
        if let Some(price) = exit.order_price {
            leg = leg.number("price", price);
        }
        Some(leg)
    })
    .collect();
    let linked = match exits.len() {
        0 => return,
        1 => "one_triggers_other",
        _ => "one_triggers_one_cancels_other",
    };
    params.set("linked_order_type", Arg::Text(linked.into()));
    params.set("trigger_fill_condition", Arg::Text("incremental".into()));
    params.set("otoco_config", Arg::List(exits));
}

#[async_trait]
impl Exchange for DeribitTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.config().market_type
    }

    fn capabilities(&self) -> Capabilities {
        match self.market_type() {
            MarketType::Spot => SPOT,
            MarketType::Swap => SWAP,
        }
    }

    fn order_rules(&self) -> OrderRules {
        let swap = self.market_type() == MarketType::Swap;
        OrderRules {
            order_types: &[
                OrderType::Market,
                OrderType::Limit,
                OrderType::StopMarket,
                OrderType::StopLimit,
                OrderType::TakeProfitMarket,
                OrderType::TakeProfitLimit,
            ],
            trigger_by: match swap {
                true => &[TriggerBy::Last, TriggerBy::Mark, TriggerBy::Index],
                false => &[TriggerBy::Last],
            },
            spot_market_buy: MarketUnit::Base,
            spot_market_sell: MarketUnit::Base,
            reduce_only: swap,
            position_side: false,
            attached_exits: swap,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 64)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let method = "public/get_instruments";
        let params = Params::new()
            .text("currency", "any")
            .text("kind", self.kind());
        let rows: Vec<Box<RawValue>> = self.api.get(method, &params).await?.result;
        let mut instruments = Vec::with_capacity(rows.len());
        for row in rows {
            // One listing in a new shape must not take the others away.
            let listed = read::<InstrumentRow>(row.get(), method).and_then(|row| {
                row.is_covered(self.market_type())
                    .then(|| row.instrument())
                    .transpose()
            });
            match listed {
                Ok(instrument) => instruments.extend(instrument),
                Err(error) => tracing::warn!("deribit: an instrument is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let answer = self.api.get("public/get_time", &Params::new()).await?;
        let time_ms: i64 = answer.result;
        Ok(us(time_ms))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        Ok(self.ticker_row(&instrument).await?.ticker(&instrument))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let wanted = depth.max(1);
        let asked = DEPTHS
            .into_iter()
            .find(|offered| *offered >= wanted)
            .unwrap_or(10_000);
        let params = Params::new()
            .text("instrument_name", &instrument.native)
            .int("depth", i64::from(asked));
        let method = "public/get_order_book";
        let book: BookRow = self.api.get(method, &params).await?.result;
        book.book(instrument.symbol.clone(), wanted as usize)
    }

    async fn candles(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let instrument = self.instrument(symbol).await?;
        self.read_candles(&instrument, interval, since_us, limit)
            .await
    }

    async fn public_trades(&self, symbol: &str, limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        let instrument = self.instrument(symbol).await?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let params = Params::new()
            .text("instrument_name", &instrument.native)
            .int("count", i64::from(limit.min(TRADES)))
            .text("sorting", "desc");
        let method = "public/get_last_trades_by_instrument";
        let page: Trades = self.api.get(method, &params).await?.result;
        let trades = page
            .trades
            .iter()
            .rev()
            .map(|row| read::<TradeRow>(row.get(), method)?.trade(instrument.symbol.clone()));
        trades.collect()
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        self.ticker_row(&instrument).await?.funding(&instrument)
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        self.contracts_only("funding history")?;
        let instrument = self.instrument(symbol).await?;
        self.read_funding(&instrument, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        self.contracts_only("open interest")?;
        let instrument = self.instrument(symbol).await?;
        self.ticker_row(&instrument)
            .await?
            .open_interest(&instrument)
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let method = "private/get_account_summaries";
        let rows: Summaries = self.api.get(method, &Params::new()).await?.result;
        rows.balances()
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        let method = "private/get_positions";
        let params = Params::new()
            .text("currency", "any")
            .text("kind", self.kind());
        let rows: Vec<Box<RawValue>> = self.api.get(method, &params).await?.result;
        let mut positions = Vec::new();
        for row in rows {
            let row: PositionRow = read(row.get(), method)?;
            if wanted
                .as_ref()
                .is_some_and(|native| *native != row.instrument_name)
            {
                continue;
            }
            positions.extend(row.position(self.names(&book))?);
        }
        Ok(positions)
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let (method, params) = new_order(order)?;
        let answer = self.api.trade::<Placed>(method, &params).await?;
        let placed = answer.result.order;
        let mut ack = OrderAck::new(order, placed.order_id.clone());
        ack.status = placed.status();
        ack.filled = placed.filled();
        ack.avg_price = placed.avg_price();
        ack.ts_us = answer.time_us;
        Ok(ack)
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        let instrument = self.instrument(symbol).await?;
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let quantity = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        for (field, value) in [("size", quantity), ("price", price)] {
            if value.is_some_and(|value| value <= Decimal::ZERO) {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                return Err(ExchangeError::invalid_order(NAME, message));
            }
        }
        // A change sends the size whether or not it is new, and what is left out
        // of some fields is taken as off.
        let current = self.look_up(&instrument, id).await?;
        let amount = match quantity {
            Some(quantity) => quantity,
            None => current.amount.need("amount")?,
        };
        let mut params = Params::new()
            .text("order_id", &current.order_id)
            .number("amount", amount);
        let limit = current.order_type.ends_with("limit");
        if let Some(price) = price.or(current.price.0.filter(|_| limit)) {
            params = params.number("price", price);
        }
        if let Some(trigger) = current.trigger_price.above_zero() {
            if current.order_state == "untriggered" {
                params = params.number("trigger_price", trigger);
            }
        }
        if current.reduce_only {
            params = params.flag("reduce_only", true);
        }
        if current.reject_post_only {
            params = params
                .flag("post_only", true)
                .flag("reject_post_only", true);
        }
        let answer = self.api.trade::<Placed>("private/edit", &params).await?;
        let changed = answer.result.order;
        let label = changed.label();
        let ack = EditAck::kept(NAME, id, Some(changed.order_id), label)?;
        Ok(ack.at(answer.time_us))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let sent = match id {
            OrderId::Exchange(order_id) => {
                let params = Params::new().text("order_id", order_id);
                self.api
                    .trade::<OrderRow>("private/cancel", &params)
                    .await
                    .map(|_| ())
            }
            OrderId::Client(label) => {
                let mut params = Params::new().text("label", label);
                if let Some(settle) = &instrument.settle {
                    params = params.text("currency", settle);
                }
                let method = "private/cancel_by_label";
                // The answer is how many orders had the label.
                match self.api.trade::<u64>(method, &params).await {
                    Ok(answer) if answer.result == 0 => Err(ExchangeError::new(
                        ErrorKind::OrderNotFound,
                        NAME,
                        format!("no open order {label} on {symbol}"),
                    )),
                    answer => answer.map(|_| ()),
                }
            }
        };
        match sent {
            Err(error) if error.kind() == ErrorKind::OrderNotFound => {
                self.confirm_gone(&instrument, id, error).await
            }
            sent => sent,
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let (method, params) = match symbol {
            Some(symbol) => {
                let native = self.instrument(symbol).await?.native.clone();
                let params = Params::new().text("instrument_name", native);
                ("private/cancel_all_by_instrument", params)
            }
            None => {
                let params = Params::new()
                    .text("currency", "any")
                    .text("kind", self.kind());
                ("private/cancel_all_by_kind_or_type", params)
            }
        };
        self.api.trade::<Box<RawValue>>(method, &params).await?;
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        match (self.look_up(&instrument, id).await, id) {
            (Ok(row), _) => row.order(self.names(&book)),
            (Err(error), OrderId::Client(label)) if error.kind() == ErrorKind::OrderNotFound => {
                self.in_history(symbol, label).await?.ok_or(error)
            }
            (Err(error), _) => Err(error),
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let (method, params) = match symbol {
            Some(symbol) => {
                let native = self.instrument(symbol).await?.native.clone();
                let params = Params::new().text("instrument_name", native);
                ("private/get_open_orders_by_instrument", params)
            }
            None => (
                "private/get_open_orders",
                Params::new().text("kind", self.kind()),
            ),
        };
        let rows = self.order_list(method, &params).await?;
        rows.iter()
            .map(|row| row.order(self.names(&book)))
            .collect()
    }

    async fn order_history(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        self.read_orders(symbol, since_us, limit).await
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        self.read_fills(symbol, since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}
