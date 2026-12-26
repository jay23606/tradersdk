//! The exchange interface.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::IgnoredAny;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::{self, plain};

use crate::account::Feed;
use crate::api::Api;
use crate::config::NAME;
use crate::wire::{
    first, Depth, Listed, Names, OrderRow, PositionRow, Rows, TickerRow, TradeRow, Valuation,
    Wallet,
};

/// Most levels of a book over HTTP.
const DEPTH: u32 = 50;

/// Most trades of one answer.
const TRADES: u32 = 150;

/// Most orders with a trigger that are remembered.
const REMEMBERED: usize = 1024;

const HOUR_US: i64 = 3_600_000_000;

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

/// The ids of a trigger order: of the exchange and of the client.
type Trigger = (String, Option<String>);

/// Crypto.com Exchange: spot pairs, or perpetuals quoted and settled in USD.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about Crypto.com:
///
/// - A pair is `BTC/USDT`, a perpetual `BTC/USD:USD`. Sizes are in the base
///   coin.
/// - Orders, changes and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders). All reads go over HTTP.
/// - An accepted request says nothing about the order: its state comes from
///   [`account_events`](Exchange::account_events) or
///   [`order`](Exchange::order).
/// - Orders with a trigger are a separate kind, with calls of their own. The
///   adapter remembers which ids are such orders.
/// - A change reads the order first, then sends its price and its size. The
///   exchange cancels and places it again, so it loses its place in the queue
///   unless only the size goes down. A failed change can leave no order.
/// - The fee of an [`Order`] is empty, the fee of each [`Fill`] is signed.
/// - Positions have no entry price, mark price or leverage.
/// - Leverage belongs to the account, so
///   [`set_leverage`](Exchange::set_leverage) for one instrument is not there.
/// - The order history and the trade list answer one request a second and are
///   read a day at a time.
#[derive(Clone)]
pub struct CryptocomTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    triggers: Arc<Mutex<VecDeque<Trigger>>>,
}

/// The answer to a new or changed order.
#[derive(Deserialize)]
struct Created {
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_oid: Option<String>,
}

/// The answer to a cancel: it only says that the request arrived.
type Received = Option<IgnoredAny>;

impl CryptocomTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
            triggers: Arc::default(),
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names {
            book,
            market: self.market_type(),
        }
    }

    /// The exchange name of an instrument, when one is asked for.
    pub(crate) async fn native(&self, symbol: Option<&str>) -> ExchangeResult<Option<String>> {
        Ok(match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        })
    }

    /// Remember an order with a trigger: it is changed and cancelled with calls
    /// of its own.
    pub(crate) fn note(&self, row: &OrderRow) {
        if row.is_trigger() {
            self.remember(&row.order_id, row.client_oid.as_deref());
        }
    }

    fn remember(&self, order_id: &str, client_id: Option<&str>) {
        let mut triggers = self.triggers.lock().unwrap_or_else(PoisonError::into_inner);
        if triggers.iter().any(|(known, _)| known == order_id) {
            return;
        }
        if triggers.len() == REMEMBERED {
            triggers.pop_front();
        }
        triggers.push_back((order_id.to_owned(), client_id.map(str::to_owned)));
    }

    fn is_trigger(&self, id: &OrderId) -> bool {
        let triggers = self.triggers.lock().unwrap_or_else(PoisonError::into_inner);
        triggers.iter().any(|(order_id, client_id)| match id {
            OrderId::Exchange(id) => order_id == id,
            OrderId::Client(id) => client_id.as_ref() == Some(id),
        })
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    async fn ticker_row(&self, native: &str) -> ExchangeResult<TickerRow> {
        let query = format!("instrument_name={}", percent_encode(native));
        let rows: Rows<TickerRow> = self.api.public("public/get-tickers", &query).await?;
        first(rows, "tickers")
    }

    /// The newest value of a kind, such as the mark price.
    async fn valuation(&self, native: &str, kind: &str) -> ExchangeResult<Option<Valuation>> {
        let query = format!(
            "instrument_name={}&valuation_type={kind}&count=1",
            percent_encode(native)
        );
        let rows: Rows<Valuation> = self.api.public("public/get-valuations", &query).await?;
        Ok(rows.data.into_iter().next())
    }

    /// One order from one of the two order lists.
    async fn detail(&self, method: &str, id: &OrderId) -> ExchangeResult<OrderRow> {
        let params = named(id, "client_oid");
        let row: OrderRow = self.api.read(method, &Value::Object(params)).await?;
        self.note(&row);
        Ok(row)
    }

    /// An order, with or without a trigger.
    async fn find(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<OrderRow> {
        let mut details = [
            "private/get-order-detail",
            "private/advanced/get-order-detail",
        ];
        if self.is_trigger(id) {
            details.reverse();
        }
        for method in details {
            match self.detail(method, id).await {
                Ok(row) if row.instrument_name == instrument.native => return Ok(row),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                Err(error) => return Err(error),
            }
        }
        let message = format!("no order {} on {}", id.as_str(), instrument.symbol);
        Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message))
    }

    /// The open orders of both lists.
    async fn open_rows(&self, instrument: Option<&str>) -> ExchangeResult<Vec<OrderRow>> {
        let mut params = Map::new();
        if let Some(instrument) = instrument {
            params.insert("instrument_name".into(), json!(instrument));
        }
        let params = Value::Object(params);
        let mut rows: Vec<OrderRow> = Vec::new();
        let mut seen = HashSet::new();
        for method in [
            "private/get-open-orders",
            "private/advanced/get-open-orders",
        ] {
            let list: Rows<OrderRow> = self.api.read(method, &params).await?;
            for row in list.data {
                if seen.insert(row.order_id.clone()) {
                    self.note(&row);
                    rows.push(row);
                }
            }
        }
        Ok(rows)
    }

    async fn cancel_with(&self, method: &str, id: &OrderId) -> ExchangeResult<()> {
        let params = Value::Object(named(id, "client_oid"));
        self.api.command::<Received>(method, &params).await?;
        Ok(())
    }

    /// Cancel all orders of one instrument. A refused step does not stop the
    /// ones after it, and the first refusal is returned.
    async fn cancel_of(&self, instrument: &str) -> ExchangeResult<()> {
        let params = json!({ "instrument_name": instrument, "type": "ALL" });
        let ordinary = self
            .api
            .command::<Received>("private/cancel-all-orders", &params)
            .await;
        let params = json!({ "instrument_name": instrument });
        let linked = self
            .api
            .command::<Received>("private/advanced/cancel-all-orders", &params)
            .await;
        let triggers = self.cancel_triggers(&params).await;
        ordinary.map(drop).and(linked.map(drop)).and(triggers)
    }

    /// Cancel the orders with a trigger one by one. The exchange describes its
    /// call for all of them for linked orders only, so a single stop could
    /// outlive it.
    async fn cancel_triggers(&self, params: &Value) -> ExchangeResult<()> {
        let left: Rows<OrderRow> = self
            .api
            .read("private/advanced/get-open-orders", params)
            .await?;
        let mut outcome = Ok(());
        for row in left.data {
            let id = OrderId::Exchange(row.order_id);
            let done = match self.cancel_with("private/advanced/cancel-order", &id).await {
                Err(error) if error.kind() == ErrorKind::OrderNotFound => Ok(()),
                answer => answer,
            };
            outcome = outcome.and(done);
        }
        outcome
    }
}

/// The field that names an order, with its value.
fn named(id: &OrderId, client_field: &str) -> Map<String, Value> {
    let field = match id {
        OrderId::Exchange(_) => "order_id",
        OrderId::Client(_) => client_field,
    };
    Map::from_iter([(field.to_owned(), json!(id.as_str()))])
}

fn trigger_name(trigger: TriggerBy) -> &'static str {
    match trigger {
        TriggerBy::Last => "LAST_PRICE",
        TriggerBy::Mark => "MARK_PRICE",
        TriggerBy::Index => "INDEX_PRICE",
    }
}

/// The method and the parameters of a new order.
fn new_order(order: &PreparedOrder) -> ExchangeResult<(&'static str, Value)> {
    let kind = match order.order_type {
        OrderType::Market => "MARKET",
        OrderType::Limit => "LIMIT",
        OrderType::StopMarket => "STOP_LOSS",
        OrderType::StopLimit => "STOP_LIMIT",
        OrderType::TakeProfitMarket => "TAKE_PROFIT",
        OrderType::TakeProfitLimit => "TAKE_PROFIT_LIMIT",
        OrderType::TrailingStop => {
            return Err(ExchangeError::unsupported(NAME, "trailing stop"));
        }
    };
    let trigger = order.trigger_price.is_some();
    let mut params = Map::new();
    let mut set = |field: &str, value: Value| {
        params.insert(field.to_owned(), value);
    };
    set("instrument_name", json!(order.instrument.native));
    set(
        "side",
        json!(match order.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        }),
    );
    set("type", json!(kind));
    set("client_oid", json!(order.client_order_id));
    match order.amount {
        Amount::Base(size) => set("quantity", json!(plain(size))),
        Amount::Quote(value) => set("notional", json!(plain(value))),
    }
    let mut flags = Vec::new();
    match order.price {
        Some(price) => {
            set("price", json!(plain(price)));
            let time_in_force = match order.time_in_force {
                TimeInForce::GTC => "GOOD_TILL_CANCEL",
                TimeInForce::IOC => "IMMEDIATE_OR_CANCEL",
                TimeInForce::FOK => "FILL_OR_KILL",
                TimeInForce::PostOnly | TimeInForce::GTX => {
                    if trigger {
                        let message = "an order with a trigger cannot be post only";
                        return Err(ExchangeError::invalid_order(NAME, message));
                    }
                    flags.push("POST_ONLY");
                    "GOOD_TILL_CANCEL"
                }
            };
            set("time_in_force", json!(time_in_force));
        }
        // A market order fills at once; only "all or nothing" needs a word.
        None => {
            if order.time_in_force == TimeInForce::FOK {
                if trigger {
                    let message = "a market order with a trigger cannot be fill or kill";
                    return Err(ExchangeError::invalid_order(NAME, message));
                }
                set("time_in_force", json!("FILL_OR_KILL"));
            }
        }
    }
    if order.reduce_only {
        flags.push("REDUCE_ONLY");
    }
    if !flags.is_empty() {
        set("exec_inst", json!(flags));
    }
    let method = match order.trigger_price {
        Some(price) => {
            set("ref_price", json!(plain(price)));
            set("ref_price_type", json!(trigger_name(order.trigger_by)));
            "private/advanced/create-order"
        }
        None => "private/create-order",
    };
    Ok((method, Value::Object(params)))
}

#[async_trait]
impl Exchange for CryptocomTrader {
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
        OrderRules {
            order_types: &[
                OrderType::Market,
                OrderType::Limit,
                OrderType::StopMarket,
                OrderType::StopLimit,
                OrderType::TakeProfitMarket,
                OrderType::TakeProfitLimit,
            ],
            trigger_by: &[TriggerBy::Last, TriggerBy::Mark, TriggerBy::Index],
            spot_market_buy: MarketUnit::Either,
            spot_market_sell: MarketUnit::Base,
            reduce_only: self.market_type() == MarketType::Swap,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 36)),
            // Positions are net: there is no side to name.
            position_side: false,
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let rows: Rows<Value> = self.api.public("public/get-instruments", "").await?;
        let market = self.market_type();
        let mut instruments = Vec::new();
        for row in rows.data {
            let name = row["symbol"].as_str().unwrap_or("?").to_owned();
            // One listing in a new shape must not take the others away.
            let read = serde_json::from_value::<Listed>(row)
                .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                .and_then(|row| {
                    row.is_of(market)
                        .then(|| row.instrument(market))
                        .transpose()
                });
            match read {
                Ok(instrument) => instruments.extend(instrument),
                Err(error) => tracing::warn!("cryptocom: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    /// The exchange has no call for its clock. This is the time of the ticker
    /// of its busiest contract, which can be some seconds old.
    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let row = self.ticker_row("BTCUSD-PERP").await?;
        row.ts_us
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "a ticker without a time"))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let native = &instrument.native;
        // The index of BTCUSD-PERP is BTCUSD-INDEX.
        let Some(pair) = native.strip_suffix("-PERP") else {
            return self.best_prices(symbol).await;
        };
        let index = format!("{pair}-INDEX");
        let (row, mark, index) = tokio::try_join!(
            self.ticker_row(native),
            self.valuation(native, "mark_price"),
            self.valuation(&index, "index_price"),
        )?;
        Ok(Ticker {
            mark: mark.map(|mark| mark.value),
            index: index.map(|index| index.value),
            ..row.ticker(&instrument)
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument.native).await?;
        Ok(row.ticker(&instrument))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let depth = depth.clamp(1, DEPTH);
        let query = format!(
            "instrument_name={}&depth={depth}",
            percent_encode(&instrument.native)
        );
        let rows: Rows<Depth> = self.api.public("public/get-book", &query).await?;
        let book = first(rows, "books")?;
        Ok(book.book(instrument.symbol.clone(), depth as usize))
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
        let query = format!(
            "instrument_name={}&count={}",
            percent_encode(&instrument.native),
            limit.min(TRADES)
        );
        let rows: Rows<TradeRow> = self.api.public("public/get-trades", &query).await?;
        let trades = rows.data.into_iter().rev();
        trades
            .map(|row| row.trade(instrument.symbol.clone()))
            .collect()
    }

    /// The rate of the running hour. It is paid at the next full hour.
    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let row = self.valuation(&instrument.native, "funding_rate").await?;
        let row = row.ok_or_else(|| {
            ExchangeError::invalid_response(NAME, "an empty list of funding rates")
        })?;
        Ok(FundingRate {
            symbol: instrument.symbol.clone(),
            rate: row.value,
            funding_us: (row.ts_us.div_euclid(HOUR_US) + 1) * HOUR_US,
            interval_us: Some(HOUR_US),
        })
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
        let row = self.ticker_row(&instrument.native).await?;
        row.open_interest(instrument.symbol.clone())
    }

    async fn open_interest_history(
        &self,
        _symbol: &str,
        _interval: Interval,
        _since_us: Option<i64>,
        _limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        Err(self.unsupported("open interest history"))
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let rows: Rows<Wallet> = self.api.read("private/user-balance", &json!({})).await?;
        Ok(first(rows, "balances")?.into())
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let native = self.native(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        let mut params = Map::new();
        if let Some(native) = &native {
            params.insert("instrument_name".into(), json!(native));
        }
        let method = "private/get-positions";
        let rows: Rows<PositionRow> = self.api.read(method, &Value::Object(params)).await?;
        Ok(rows
            .data
            .into_iter()
            .filter(|row| names.has(&row.instrument_name))
            .filter(|row| {
                native
                    .as_deref()
                    .is_none_or(|one| one == row.instrument_name)
            })
            .filter_map(|row| row.position(names))
            .collect())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err(self.unsupported("leverage of one instrument"))
    }

    async fn set_margin_mode(&self, _symbol: &str, _mode: MarginMode) -> ExchangeResult<()> {
        Err(self.unsupported("margin mode"))
    }

    async fn position_mode(&self, _symbol: &str) -> ExchangeResult<PositionMode> {
        Err(self.unsupported("position mode"))
    }

    async fn set_position_mode(&self, _symbol: &str, _mode: PositionMode) -> ExchangeResult<()> {
        Err(self.unsupported("position mode"))
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let (method, params) = new_order(order)?;
        let created: Created = self.api.command(method, &params).await?;
        if order.trigger_price.is_some() {
            self.remember(&created.order_id, order.client_order_id.as_deref());
        }
        Ok(OrderAck::new(order, created.order_id))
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
        if [quantity, price]
            .into_iter()
            .flatten()
            .any(|value| value <= Decimal::ZERO)
        {
            let message = format!("the new value is too small for {}", instrument.symbol);
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        // Both values have to be sent, and the calls differ by kind of order.
        let row = self.find(&instrument, id).await?;
        let trigger = row.is_trigger();
        let current = row.order(self.names(&*self.instruments().await?))?;
        let market = matches!(
            current.order_type,
            Some(OrderType::Market | OrderType::StopMarket | OrderType::TakeProfitMarket)
        );
        if market && price.is_some() {
            let message = "a market order has no price to change";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let unknown = |field: &str| {
            let message = format!("the order does not say its {field}");
            ExchangeError::invalid_response(NAME, message)
        };
        let quantity = quantity
            .or(current.quantity)
            .ok_or_else(|| unknown("size"))?;
        let price = match (market, trigger) {
            // Zero keeps an order with a trigger a market order.
            (true, true) => Decimal::ZERO,
            _ => price.or(current.price).ok_or_else(|| unknown("price"))?,
        };
        let (method, client_field) = match trigger {
            true => ("private/advanced/amend-order", "client_oid"),
            false => ("private/amend-order", "orig_client_oid"),
        };
        let mut params = named(id, client_field);
        params.insert("new_quantity".into(), json!(plain(quantity)));
        params.insert("new_price".into(), json!(plain(price)));
        let changed: Created = self.api.command(method, &Value::Object(params)).await?;
        if trigger {
            self.remember(&changed.order_id, changed.client_oid.as_deref());
        }
        EditAck::kept(NAME, id, Some(changed.order_id), changed.client_oid)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        if self.is_trigger(id) {
            return self.cancel_with("private/advanced/cancel-order", id).await;
        }
        let refused = match self.cancel_with("private/cancel-order", id).await {
            Err(error) if error.kind() == ErrorKind::OrderNotFound => error,
            answer => return answer,
        };
        // It may be an order with a trigger that was made elsewhere.
        match self.detail("private/advanced/get-order-detail", id).await {
            Ok(row) if row.instrument_name == instrument.native && !row.status().is_final() => {
                self.cancel_with("private/advanced/cancel-order", id).await
            }
            _ => Err(refused),
        }
    }

    /// Without a symbol, the instruments of the open orders of this market are
    /// cancelled one by one: the exchange's own call for everything would also
    /// cancel the other market.
    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        if let Some(native) = self.native(symbol).await? {
            return self.cancel_of(&native).await;
        }
        let market = self.market_type();
        let mut instruments: Vec<String> = self
            .open_rows(None)
            .await?
            .into_iter()
            .map(|row| row.instrument_name)
            .filter(|name| crate::wire::belongs(market, name))
            .collect();
        instruments.sort();
        instruments.dedup();
        let mut outcome = Ok(());
        for instrument in instruments {
            let done = self.cancel_of(&instrument).await;
            outcome = outcome.and(done);
        }
        outcome
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        let row = self.find(&instrument, id).await?;
        row.order(self.names(&book))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let native = self.native(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        self.open_rows(native.as_deref())
            .await?
            .into_iter()
            .filter(|row| names.has(&row.instrument_name))
            .map(|row| row.order(names))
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
