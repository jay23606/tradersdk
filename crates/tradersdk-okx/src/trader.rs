//! The exchange interface over the HTTP API.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{Access, Api, Outcome};
use crate::config::NAME;
use crate::history::{Listing, ALGO_KINDS};
use crate::wire::{
    Accepted, AccountConfig, AlgoRow, Depth, FundingRow, IndexRow, InterestRow, Listed, MarkRow,
    OrderRow, PositionRow, ServerTime, TickerRow, TradeRow, Wallet, ALGO,
};

/// Most entries of one request that cancels orders, and algo orders.
const CANCELLED_AT_ONCE: usize = 20;
const ALGOS_CANCELLED_AT_ONCE: usize = 10;

const SPOT: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::Balances,
    Capability::PlaceOrder,
    Capability::EditOrder,
    Capability::CancelOrder,
    Capability::CancelAllOrders,
    Capability::ConnectOrders,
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
    Capability::OpenInterestHistory,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
]);

/// OKX: spot pairs, or linear and inverse perpetuals. With `testnet` it trades
/// on the demo environment, which takes keys of its own.
///
/// Clones share the connections, the request limit, the instrument list and the
/// margin modes.
///
/// What is special about OKX:
///
/// - Orders, changes and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders). Orders with a trigger, their
///   changes and cancellations, orders with a take profit or a stop loss and
///   [`cancel_all_orders`](Exchange::cancel_all_orders) go over HTTP.
/// - The API key has a passphrase, and private calls need it.
/// - The margin mode is chosen by each order.
///   [`set_margin_mode`](Exchange::set_margin_mode) sends nothing: it is what
///   the next orders and leverage changes of this trader use, cross until then.
///   An order that reduces a position uses the margin mode of that position.
///   While the order connection is open and that is also the mode of the next
///   orders, the order leaves at once. Otherwise the positions are read first,
///   so set the mode at the start if the positions are isolated.
/// - [`set_position_mode`](Exchange::set_position_mode) changes the whole
///   account, not one instrument.
/// - Orders with a trigger are algo orders with ids of their own, written as
///   `algo-123`. Trailing stops are not offered, and the account stream does not
///   tell about algo orders, only about the orders they make.
/// - Spot market buys with exits have to be sized in the quote currency, market
///   sells in the base coin.
/// - Inverse contracts do not say the value of the open interest or what was
///   paid in trades, linear ones only the former.
#[derive(Clone)]
pub struct OkxTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    /// Margin modes set for instruments, by their OKX names.
    margins: Arc<Mutex<HashMap<String, MarginMode>>>,
    /// The margin mode that spot orders take, which the account decides.
    spot_mode: Arc<Mutex<Option<&'static str>>>,
}

/// Where an order with an id can be.
#[derive(Clone, Copy)]
enum Place {
    Ordinary,
    Algo,
}

impl OkxTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
            margins: Arc::default(),
            spot_mode: Arc::default(),
        })
    }

    /// Connect with an API key. An empty key or secret leaves the public calls.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`OkxTrader::with_config`] returns
    /// that as an error.
    #[must_use]
    pub fn new(
        api_key: &str,
        api_secret: &str,
        passphrase: Option<&str>,
        testnet: bool,
        market_type: MarketType,
    ) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            let mut credentials = Credentials::new(api_key, api_secret);
            if let Some(passphrase) = passphrase {
                credentials = credentials.with_passphrase(passphrase);
            }
            config = config.credentials(credentials);
        }
        Self::with_config(config).expect("the HTTP client starts")
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    /// The name of the market in requests.
    pub(crate) fn kind(&self) -> &'static str {
        match self.market_type() {
            MarketType::Spot => "SPOT",
            MarketType::Swap => "SWAP",
        }
    }

    /// The query for an instrument or for the whole market.
    pub(crate) async fn scope(&self, symbol: Option<&str>) -> ExchangeResult<String> {
        let kind = format!("instType={}", self.kind());
        Ok(match symbol {
            Some(symbol) => {
                let instrument = self.instrument(symbol).await?;
                format!("{kind}&instId={}", instrument.native)
            }
            None => kind,
        })
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    async fn account_config(&self) -> ExchangeResult<AccountConfig> {
        let path = "/api/v5/account/config";
        self.api.one(Access::Signed, path, "").await
    }

    fn margin_mode(&self, native: &str) -> Option<MarginMode> {
        let margins = self.margins.lock().unwrap_or_else(PoisonError::into_inner);
        margins.get(native).copied()
    }

    async fn position_rows(&self, scope: &str) -> ExchangeResult<Vec<PositionRow>> {
        let path = "/api/v5/account/positions";
        self.api.get(Access::Signed, path, scope).await
    }

    /// The `tdMode` of a new order.
    async fn trade_mode(&self, order: &PreparedOrder) -> ExchangeResult<&'static str> {
        if order.instrument.market_type == MarketType::Spot {
            let known = *self
                .spot_mode
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(mode) = known {
                return Ok(mode);
            }
            // Accounts that share margin between currencies take no cash orders.
            let level = self.account_config().await?.acct_lv;
            let mode = match level.as_deref() {
                Some("3" | "4") => "cross",
                _ => "cash",
            };
            *self
                .spot_mode
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(mode);
            return Ok(mode);
        }
        let native = &order.instrument.native;
        let chosen = self.margin_mode(native);
        let mode = if order.closes_position() {
            // The order has to name the margin mode of what it closes.
            let side = closed_side(order);
            let scope = format!("instType=SWAP&instId={native}");
            let mut held = Vec::new();
            for row in self.position_rows(&scope).await? {
                if row.side()? == Some(side) {
                    held.extend(row.margin_mode());
                }
            }
            held.dedup();
            match held.as_slice() {
                [one] => Some(*one),
                [] => chosen,
                _ if chosen.is_some() => chosen,
                _ => {
                    let message = "both a cross and an isolated position are open; \
                                   set_margin_mode says which one to reduce";
                    return Err(ExchangeError::invalid_order(NAME, message));
                }
            }
        } else {
            chosen
        };
        Ok(mode_name(mode.unwrap_or(MarginMode::Cross)))
    }

    /// Close a position without reading the positions first. `None` when its
    /// margin mode is not certain or the order connection is not open: nothing
    /// was sent then.
    async fn close_at_once(&self, order: &PreparedOrder) -> Option<ExchangeResult<Accepted>> {
        if order.trigger_price.is_some() || !order.closes_position() {
            return None;
        }
        let native = &order.instrument.native;
        // The connection tells about a fill a moment late. A position that this
        // trader has just opened is in the mode of its next orders, so any other
        // mode may be that of a position closed since.
        let mode = self.margin_mode(native).unwrap_or(MarginMode::Cross);
        if self.api.held().mode(native, closed_side(order)) != Some(mode) {
            return None;
        }
        let body = new_order(mode_name(mode), order);
        self.api
            .order_over_socket("order", &order.instrument, &body)
            .await
    }

    async fn algo_row(&self, native: &str, id: &OrderId) -> ExchangeResult<AlgoRow> {
        let query = match id {
            OrderId::Exchange(id) => format!("algoId={}", percent_encode(algo_id(id))),
            OrderId::Client(id) => format!("algoClOrdId={}", percent_encode(id)),
        };
        let path = "/api/v5/trade/order-algo";
        let rows: Vec<AlgoRow> = self.api.get(Access::Signed, path, &query).await?;
        rows.into_iter()
            .find(|row| row.inst_id == native)
            .ok_or_else(|| not_found(native, id))
    }

    async fn order_row(&self, native: &str, id: &OrderId) -> ExchangeResult<OrderRow> {
        let (field, value) = named(id);
        let query = format!("instId={native}&{field}={}", percent_encode(value));
        let path = "/api/v5/trade/order";
        let rows: Vec<OrderRow> = self.api.get(Access::Signed, path, &query).await?;
        rows.into_iter().next().ok_or_else(|| not_found(native, id))
    }

    /// An algo order. One that has fired is told about by the order it made.
    async fn algo_order(&self, native: &str, id: &OrderId) -> ExchangeResult<Order> {
        let row = self.algo_row(native, id).await?;
        let book = self.instruments().await?;
        let mut order = row.order(&book)?;
        if let Some(made) = &row.ord_id {
            let made = OrderId::Exchange(made.clone());
            let made = self.order_row(native, &made).await?.order(&book)?;
            order.status = made.status;
            order.raw_status = made.raw_status;
            order.filled = made.filled;
            order.avg_price = made.avg_price;
            order.fee = made.fee;
            order.updated_us = made.updated_us;
        }
        Ok(order)
    }

    async fn open_rows(&self, scope: &str) -> ExchangeResult<Vec<OrderRow>> {
        let path = "/api/v5/trade/orders-pending";
        let cursor: fn(&OrderRow) -> &str = |row| &row.ord_id;
        let found: Listing<OrderRow> = self.pages(path, scope, cursor, usize::MAX).await?;
        Ok(found.rows)
    }

    async fn open_algo_rows(&self, scope: &str) -> ExchangeResult<Vec<AlgoRow>> {
        let path = "/api/v5/trade/orders-algo-pending";
        let cursor: fn(&AlgoRow) -> &str = |row| &row.algo_id;
        let mut rows = Vec::new();
        for kind in ALGO_KINDS {
            let query = format!("{scope}&ordType={kind}");
            rows.extend(self.pages(path, &query, cursor, usize::MAX).await?.rows);
        }
        Ok(rows)
    }

    /// Cancel a list of orders. One that is gone already does not matter.
    async fn cancel_these(
        &self,
        path: &str,
        entries: &[Value],
        at_once: usize,
    ) -> ExchangeResult<()> {
        let mut failed = None;
        for batch in entries.chunks(at_once) {
            let rows = self.api.post_batch(path, &json!(batch)).await?;
            for row in rows {
                let error = Outcome::refusal(&row, path);
                let error = error.filter(|error| error.kind() != ErrorKind::OrderNotFound);
                failed = failed.or(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }
}

/// The side of the position that a closing order closes.
fn closed_side(order: &PreparedOrder) -> PositionSide {
    order.position_side.unwrap_or(match order.side {
        OrderSide::Buy => PositionSide::Short,
        OrderSide::Sell => PositionSide::Long,
    })
}

fn mode_name(mode: MarginMode) -> &'static str {
    match mode {
        MarginMode::Cross => "cross",
        MarginMode::Isolated => "isolated",
    }
}

/// The number of an algo order.
fn algo_id(id: &str) -> &str {
    id.strip_prefix(ALGO).unwrap_or(id)
}

/// The field that names an ordinary order, and its value.
fn named(id: &OrderId) -> (&'static str, &str) {
    let field = match id {
        OrderId::Exchange(_) => "ordId",
        OrderId::Client(_) => "clOrdId",
    };
    (field, id.as_str())
}

/// The same for an algo order.
fn named_algo(id: &OrderId) -> (&'static str, &str) {
    match id {
        OrderId::Exchange(id) => ("algoId", algo_id(id)),
        OrderId::Client(id) => ("algoClOrdId", id),
    }
}

/// An id of the exchange says where its order is, an own id can be in either.
fn places(id: &OrderId) -> &'static [Place] {
    match id {
        OrderId::Exchange(id) if id.starts_with(ALGO) => &[Place::Algo],
        OrderId::Exchange(_) => &[Place::Ordinary],
        OrderId::Client(_) => &[Place::Ordinary, Place::Algo],
    }
}

fn not_found(native: &str, id: &OrderId) -> ExchangeError {
    let message = format!("no order {} on {native}", id.as_str());
    ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
}

fn trigger_name(trigger: TriggerBy) -> &'static str {
    match trigger {
        TriggerBy::Last => "last",
        TriggerBy::Mark => "mark",
        TriggerBy::Index => "index",
    }
}

/// Write one trigger into a request, `tp` or `sl`.
fn trigger_fields(
    body: &mut Value,
    short: &str,
    trigger: Decimal,
    price: Option<Decimal>,
    by: TriggerBy,
) {
    body[format!("{short}TriggerPx")] = json!(plain(trigger));
    // -1 is an order at the market.
    body[format!("{short}OrdPx")] = json!(price.map_or_else(|| "-1".to_owned(), plain));
    body[format!("{short}TriggerPxType")] = json!(trigger_name(by));
}

/// Why OKX cannot take an order as it is, if it cannot.
fn refuse(order: &PreparedOrder) -> ExchangeResult<()> {
    let spot = order.instrument.market_type == MarketType::Spot;
    let market = order.price.is_none();
    let triggered = order.trigger_price.is_some();
    let exits = order.take_profit.is_some() || order.stop_loss.is_some();
    let quote = matches!(order.amount, Amount::Quote(_));
    // What the core fills in for an order that named no time in force.
    let lifetime = match market {
        true => TimeInForce::IOC,
        false => TimeInForce::GTC,
    };
    let reason = if quote && !spot {
        "a contract order is not sized in the quote currency"
    } else if exits && triggered {
        "an order with a trigger takes no take profit or stop loss"
    } else if exits && spot && market && order.side == OrderSide::Buy && !quote {
        "a spot market buy with exits has to be sized in the quote currency"
    } else if exits && spot && market && order.side == OrderSide::Sell && quote {
        "a spot market sell with exits has to be sized in the base coin"
    } else if triggered && quote && !(market && order.side == OrderSide::Buy) {
        "of orders with a trigger only a market buy is sized in the quote currency"
    } else if market && order.time_in_force != lifetime {
        "a market order takes no time in force"
    } else if triggered && order.time_in_force != lifetime {
        "an order with a trigger takes no time in force"
    } else {
        return Ok(());
    };
    Err(ExchangeError::invalid_order(NAME, reason))
}

/// The body of a new order, in `trade/order` or, with a trigger, in
/// `trade/order-algo`.
fn new_order(mode: &str, order: &PreparedOrder) -> Value {
    let instrument = &order.instrument;
    let spot = instrument.market_type == MarketType::Spot;
    let size = match order.amount {
        Amount::Base(size) if spot => size,
        Amount::Base(size) => instrument.to_contracts(size),
        Amount::Quote(size) => size,
    };
    let mut body = json!({
        "instId": instrument.native,
        "tdMode": mode,
        "side": match order.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        },
        "sz": plain(size.normalize()),
    });
    if let Some(side) = order.position_side {
        body["posSide"] = json!(match side {
            PositionSide::Long => "long",
            PositionSide::Short => "short",
        });
    }
    if order.reduce_only {
        body["reduceOnly"] = json!(true);
    }
    let unit = match order.amount {
        Amount::Base(_) => "base_ccy",
        Amount::Quote(_) => "quote_ccy",
    };
    if let Some(trigger) = order.trigger_price {
        body["ordType"] = json!("conditional");
        body["algoClOrdId"] = json!(order.client_order_id);
        let short = match order.order_type {
            OrderType::TakeProfitMarket | OrderType::TakeProfitLimit => "tp",
            _ => "sl",
        };
        trigger_fields(&mut body, short, trigger, order.price, order.trigger_by);
        if spot && order.price.is_none() && order.side == OrderSide::Buy {
            body["tgtCcy"] = json!(unit);
        }
        return body;
    }
    body["clOrdId"] = json!(order.client_order_id);
    match order.price {
        Some(price) => {
            body["px"] = json!(plain(price));
            body["ordType"] = json!(match order.time_in_force {
                TimeInForce::GTC => "limit",
                TimeInForce::IOC => "ioc",
                TimeInForce::FOK => "fok",
                TimeInForce::GTX | TimeInForce::PostOnly => "post_only",
            });
        }
        None => {
            body["ordType"] = json!("market");
            if spot {
                body["tgtCcy"] = json!(unit);
                // Refused, not made smaller, when the funds do not cover it.
                body["banAmend"] = json!(true);
            }
        }
    }
    let mut exits = json!({});
    for (exit, short) in [(&order.take_profit, "tp"), (&order.stop_loss, "sl")] {
        if let Some(exit) = exit {
            trigger_fields(
                &mut exits,
                short,
                exit.trigger_price,
                exit.order_price,
                exit.trigger_by,
            );
            body["attachAlgoOrds"] = json!([exits]);
        }
    }
    body
}

// What an order, its change and its cancel say is built apart from the call
// that sends it: the order socket takes the same fields.

/// The body of a change in `trade/amend-order`.
fn changed_order(
    native: &str,
    id: &OrderId,
    size: Option<Decimal>,
    price: Option<Decimal>,
) -> Value {
    let mut body = cancelled_order(native, id);
    if let Some(size) = size {
        body["newSz"] = json!(plain(size.normalize()));
    }
    if let Some(price) = price {
        body["newPx"] = json!(plain(price));
    }
    body
}

/// The body of a cancel in `trade/cancel-order`: which order it is.
fn cancelled_order(native: &str, id: &OrderId) -> Value {
    let (field, value) = named(id);
    json!({ "instId": native, field: value })
}

#[async_trait]
impl Exchange for OkxTrader {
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
            spot_market_buy: MarketUnit::Either,
            spot_market_sell: MarketUnit::Either,
            reduce_only: swap,
            position_side: swap,
            attached_exits: true,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Alphanumeric, 32)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let query = format!("instType={}", self.kind());
        let path = "/api/v5/public/instruments";
        let rows: Vec<Value> = self.api.get(Access::Public, path, &query).await?;
        let mut instruments = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row["instId"].as_str().unwrap_or("?").to_owned();
            // One listing in a new shape must not take the others away.
            let read = serde_json::from_value::<Listed>(row)
                .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                .and_then(|row| row.instrument(self.market_type()));
            match read {
                Ok(instrument) => instruments.push(instrument),
                Err(error) => tracing::warn!("okx: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let path = "/api/v5/public/time";
        let time: ServerTime = self.api.one(Access::Public, path, "").await?;
        Ok(time.ts)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        if instrument.market_type == MarketType::Spot {
            return self.best_prices(symbol).await;
        }
        let native = &instrument.native;
        // The index of BTC-USDT-SWAP is BTC-USDT.
        let pair = native.strip_suffix("-SWAP").unwrap_or(native);
        let mark = format!("instType=SWAP&instId={native}");
        let index = format!("instId={pair}");
        let public = Access::Public;
        let (ticker, mark, index) = tokio::try_join!(
            self.best_prices(symbol),
            self.api
                .get::<MarkRow>(public, "/api/v5/public/mark-price", &mark),
            self.api
                .get::<IndexRow>(public, "/api/v5/market/index-tickers", &index),
        )?;
        Ok(Ticker {
            mark: MarkRow::mark(&mark),
            index: IndexRow::index(&index),
            ..ticker
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let query = format!("instId={}", instrument.native);
        let path = "/api/v5/market/ticker";
        let row: TickerRow = self.api.one(Access::Public, path, &query).await?;
        Ok(row.ticker(&instrument))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let depth = depth.clamp(1, 400);
        let query = format!("instId={}&sz={depth}", instrument.native);
        let path = "/api/v5/market/books";
        let book: Depth = self.api.one(Access::Public, path, &query).await?;
        book.book(&instrument)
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
        let limit = limit.min(500);
        let query = format!("instId={}&limit={limit}", instrument.native);
        let path = "/api/v5/market/trades";
        let rows: Vec<TradeRow> = self.api.get(Access::Public, path, &query).await?;
        let trades = rows.into_iter().rev();
        trades.map(|row| row.trade(&instrument)).collect()
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let query = format!("instId={}", instrument.native);
        let path = "/api/v5/public/funding-rate";
        let row: FundingRow = self.api.one(Access::Public, path, &query).await?;
        row.rate(instrument.symbol.clone())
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
        let query = format!("instType=SWAP&instId={}", instrument.native);
        let path = "/api/v5/public/open-interest";
        let row: InterestRow = self.api.one(Access::Public, path, &query).await?;
        Ok(row.interest(&instrument))
    }

    async fn open_interest_history(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        self.contracts_only("open interest history")?;
        let instrument = self.instrument(symbol).await?;
        self.read_open_interest(&instrument, interval, since_us, limit)
            .await
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let path = "/api/v5/account/balance";
        let wallet: Wallet = self.api.one(Access::Signed, path, "").await?;
        wallet.balances()
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let mut positions = Vec::new();
        for row in self.position_rows(&scope).await? {
            positions.extend(row.position(&book)?);
        }
        Ok(positions)
    }

    /// Sets the leverage of the margin mode that
    /// [`set_margin_mode`](Exchange::set_margin_mode) chose.
    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        let mode = self
            .margin_mode(&instrument.native)
            .unwrap_or(MarginMode::Cross);
        let mut body = json!({
            "instId": instrument.native,
            "lever": leverage.to_string(),
            "mgnMode": mode_name(mode),
        });
        let path = "/api/v5/account/set-leverage";
        // Isolated positions of a hedged account have a leverage for each side.
        let hedged = mode == MarginMode::Isolated
            && self.account_config().await?.pos_mode.as_deref() == Some("long_short_mode");
        if !hedged {
            self.api.post::<Value>(path, &body).await?;
            return Ok(());
        }
        for side in ["long", "short"] {
            body["posSide"] = json!(side);
            self.api.post::<Value>(path, &body).await?;
        }
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let mut margins = self.margins.lock().unwrap_or_else(PoisonError::into_inner);
        margins.insert(instrument.native.clone(), mode);
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        match self.account_config().await?.pos_mode.as_deref() {
            Some("long_short_mode") => Ok(PositionMode::Hedge),
            Some("net_mode") => Ok(PositionMode::OneWay),
            other => Err(ExchangeError::invalid_response(
                NAME,
                format!("unknown position mode {other:?}"),
            )),
        }
    }

    /// Changes the position mode of the whole account.
    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        let body = json!({
            "posMode": match mode {
                PositionMode::OneWay => "net_mode",
                PositionMode::Hedge => "long_short_mode",
            },
        });
        let path = "/api/v5/account/set-position-mode";
        self.api.post::<Value>(path, &body).await?;
        Ok(())
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        refuse(order)?;
        let algo = order.trigger_price.is_some();
        let accepted = match self.close_at_once(order).await {
            Some(answer) => answer?,
            None => {
                let body = new_order(self.trade_mode(order).await?, order);
                match algo {
                    true => self.api.post("/api/v5/trade/order-algo", &body).await?,
                    false => self.api.order("order", &order.instrument, &body).await?,
                }
            }
        };
        let id = match algo {
            true => accepted.algo_id.map(|id| format!("{ALGO}{id}")),
            false => accepted.ord_id,
        };
        let Some(id) = id else {
            let message = "the answer to a new order has no id";
            return Err(ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, message));
        };
        let mut ack = OrderAck::new(order, id);
        ack.ts_us = accepted.ts;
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
        let too_small = |field: &str| {
            let message = format!("the new {field} is too small for {}", instrument.symbol);
            ExchangeError::invalid_order(NAME, message)
        };
        let size = match quantity.map(|size| instrument.round_qty(size)) {
            Some(size) if size <= Decimal::ZERO => return Err(too_small("size")),
            Some(size) if instrument.kind != InstrumentKind::Spot => {
                Some(instrument.to_contracts(size))
            }
            size => size,
        };
        let price = match price.map(|price| instrument.nearest_price(price)) {
            Some(price) if price <= Decimal::ZERO => return Err(too_small("price")),
            price => price,
        };
        if size.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let mut answer = Err(not_found(&instrument.native, id));
        for place in places(id) {
            let algo = matches!(place, Place::Algo);
            let sent: ExchangeResult<Accepted> = match place {
                Place::Ordinary => {
                    let body = changed_order(&instrument.native, id, size, price);
                    self.api.order("amend-order", &instrument, &body).await
                }
                Place::Algo => {
                    let (field, value) = named_algo(id);
                    let mut body = json!({ "instId": instrument.native, field: value });
                    if let Some(size) = size {
                        body["newSz"] = json!(plain(size.normalize()));
                    }
                    if let Some(price) = price {
                        // Which price to change depends on what the order is.
                        let row = self.algo_row(&instrument.native, id).await?;
                        let limit = |value: Option<Decimal>| {
                            value.is_some_and(|price| price > Decimal::ZERO)
                        };
                        let field = match () {
                            () if limit(row.sl_ord_px) => "newSlOrdPx",
                            () if limit(row.tp_ord_px) => "newTpOrdPx",
                            () => {
                                let message = "a market order has no price to change";
                                return Err(ExchangeError::invalid_order(NAME, message));
                            }
                        };
                        body[field] = json!(plain(price));
                    }
                    self.api.post("/api/v5/trade/amend-algos", &body).await
                }
            };
            answer = sent.and_then(|accepted| accepted.edited(id, algo));
            match &answer {
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                _ => break,
            }
        }
        answer
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let mut answer = Err(not_found(&instrument.native, id));
        for place in places(id) {
            let sent = match place {
                Place::Ordinary => {
                    let body = cancelled_order(&instrument.native, id);
                    self.api
                        .order::<Value>("cancel-order", &instrument, &body)
                        .await
                }
                Place::Algo => {
                    let (field, value) = named_algo(id);
                    let body = json!([{ "instId": instrument.native, field: value }]);
                    self.api
                        .post::<Value>("/api/v5/trade/cancel-algos", &body)
                        .await
                }
            };
            answer = sent.map(|_| ());
            match &answer {
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                _ => break,
            }
        }
        answer
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let native = |order: ExchangeResult<Order>| -> ExchangeResult<String> {
            Ok(book.find(NAME, &order?.symbol)?.native.clone())
        };
        let mut orders = Vec::new();
        for row in self.open_rows(&scope).await? {
            let inst = native(row.order(&book))?;
            orders.push(json!({ "instId": inst, "ordId": row.ord_id }));
        }
        let mut algos = Vec::new();
        for row in self.open_algo_rows(&scope).await? {
            algos.push(json!({ "instId": row.inst_id, "algoId": row.algo_id }));
        }
        let path = "/api/v5/trade/cancel-batch-orders";
        let first = self.cancel_these(path, &orders, CANCELLED_AT_ONCE).await;
        let path = "/api/v5/trade/cancel-algos";
        let second = self
            .cancel_these(path, &algos, ALGOS_CANCELLED_AT_ONCE)
            .await;
        first.and(second)
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let native = &instrument.native;
        for place in places(id) {
            let found = match place {
                Place::Ordinary => match self.order_row(native, id).await {
                    Ok(row) => row.order(&*self.instruments().await?),
                    Err(error) => Err(error),
                },
                Place::Algo => self.algo_order(native, id).await,
            };
            match found {
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                found => return found,
            }
        }
        Err(not_found(native, id))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let (rows, algos) = tokio::try_join!(self.open_rows(&scope), self.open_algo_rows(&scope))?;
        let mut orders = Vec::with_capacity(rows.len() + algos.len());
        for row in rows {
            orders.push(row.order(&book)?);
        }
        for row in algos {
            orders.push(row.order(&book)?);
        }
        orders.sort_by_key(|order| order.created_us);
        Ok(orders)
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
