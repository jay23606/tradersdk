//! Gate as an [`Exchange`].

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::api::{refusal, Api, Call};
use crate::config::{NAME, SETTLES};
use crate::history::Turn;
use crate::wire::{
    Changed, Contract, ContractAccount, ContractOrder, Depth, Done, Holding, Names, Pair,
    ServerTime, SpotAccount, SpotOrder, TickerRow, Traded,
};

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
    Capability::GetOrder,
    Capability::OpenOrders,
    Capability::OrderHistory,
    Capability::Fills,
    Capability::AccountEvents,
    Capability::ConnectOrders,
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

/// Rows of one page of open orders, positions and contracts.
const PAGE: usize = 100;

/// The part of the account that a list is asked of.
pub(crate) struct Scope {
    /// The settlement coin of contracts. `None` on the spot market.
    pub settle: Option<String>,
    /// One instrument, when the caller named it.
    pub native: Option<String>,
}

impl Scope {
    /// The call, narrowed to the instrument.
    pub fn of(&self, name: &'static str, call: Call) -> Call {
        match &self.native {
            Some(native) => call.query(name, native),
            None => call,
        }
    }

    /// Whether a list over all settlement coins goes on without this one: there
    /// is no account in a coin that was never used.
    pub fn may_skip(&self, error: &ExchangeError) -> bool {
        self.native.is_none() && self.settle.is_some() && no_such_account(error)
    }
}

fn no_such_account(error: &ExchangeError) -> bool {
    matches!(error.code(), Some("USER_NOT_FOUND" | "NOT_FOUND"))
}

/// The settlement coin of a contract as paths name it.
pub(crate) fn settle_of(instrument: &Instrument) -> String {
    let settle = instrument.settle.as_deref().unwrap_or("USDT");
    settle.to_ascii_lowercase()
}

#[derive(Deserialize)]
struct Placed {
    #[serde(with = "tradersdk_core::num::text")]
    id: String,
}

#[derive(Deserialize)]
struct OpenPair {
    #[serde(default)]
    total: usize,
    orders: Vec<SpotOrder>,
}

/// Gate, spot or perpetual contracts.
///
/// Where it differs from the common behaviour:
///
/// - No stop and take profit orders: Gate keeps them apart from orders and takes
///   no client order id for them, so a lost answer could not be looked up.
///   `open_orders` and `cancel_all_orders` do not see the ones made elsewhere.
/// - A market buy on the spot market is sized in the quote currency.
/// - A spot order can change its size or its price, not both at once.
/// - Sizes of inverse contracts are US dollars.
/// - The margin mode and leverage belong to a contract, the position mode to all
///   contracts of a settlement coin.
/// - Orders are placed, changed and cancelled by id over the order WebSocket
///   when it is open, and over HTTP when it is not. `connect_orders` opens that
///   of the spot market or of the USDT contracts. Contracts of another coin have
///   their own, which opens with their first order: that order goes over HTTP.
///   `cancel_all_orders`, leverage and all reading stay on HTTP.
#[derive(Clone)]
pub struct GateTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl GateTrader {
    /// Connect with the settings given.
    ///
    /// # Errors
    ///
    /// When the HTTP client cannot start.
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
    /// When the TLS library cannot start. [`GateTrader::with_config`] returns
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

    fn swap(&self) -> bool {
        self.market_type() == MarketType::Swap
    }

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names {
            book,
            market: self.market_type(),
        }
    }

    /// The lists of one instrument, or of the whole market.
    pub(crate) async fn scopes(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Scope>> {
        if let Some(symbol) = symbol {
            let instrument = self.instrument(symbol).await?;
            return Ok(vec![Scope {
                settle: self.swap().then(|| settle_of(&instrument)),
                native: Some(instrument.native.clone()),
            }]);
        }
        let settles: Vec<Option<String>> = match self.market_type() {
            MarketType::Spot => vec![None],
            MarketType::Swap => SETTLES.iter().map(|s| Some((*s).to_owned())).collect(),
        };
        Ok(settles
            .into_iter()
            .map(|settle| Scope {
                settle,
                native: None,
            })
            .collect())
    }

    /// Rows of contract orders. One that cannot be sized or sided is left out of
    /// the list with a warning.
    pub(crate) fn contract_orders(
        &self,
        rows: Vec<ContractOrder>,
        names: Names<'_>,
    ) -> ExchangeResult<Vec<Order>> {
        rows.into_iter()
            .filter(|row| {
                let sided = row.has_side();
                if !sided {
                    tracing::warn!(exchange = NAME, "an order that says no side");
                }
                sided && names.knows(row.native())
            })
            .map(|row| row.order(names))
            .collect()
    }

    async fn ticker_row(&self, instrument: &Instrument) -> ExchangeResult<TickerRow> {
        let call = match self.market_type() {
            MarketType::Spot => {
                Call::public("/spot/tickers").query("currency_pair", &instrument.native)
            }
            MarketType::Swap => {
                let path = format!("/futures/{}/tickers", settle_of(instrument));
                Call::public(path).query("contract", &instrument.native)
            }
        };
        let rows: Vec<TickerRow> = self.api.send(&call).await?;
        rows.into_iter()
            .next()
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
    }

    async fn contract_account(&self, settle: &str) -> ExchangeResult<ContractAccount> {
        let call = Call::get(format!("/futures/{settle}/accounts"));
        self.api.send(&call).await
    }

    /// The id of the user, which private subscriptions of contracts name.
    pub(crate) async fn user_id(&self, settle: &str) -> ExchangeResult<String> {
        if let Some(user) = self.contract_account(settle).await?.user {
            return Ok(user);
        }
        let detail: Value = self.api.send(&Call::get("/account/detail")).await?;
        match &detail["user_id"] {
            Value::Number(id) => Ok(id.to_string()),
            Value::String(id) => Ok(id.clone()),
            _ => Err(ExchangeError::invalid_response(NAME, "no user id")),
        }
    }

    /// The one holding of a contract, or both of a hedged account, and whether
    /// the account is hedged.
    async fn holdings(&self, instrument: &Instrument) -> ExchangeResult<(Vec<Holding>, bool)> {
        let settle = settle_of(instrument);
        let dual = self.contract_account(&settle).await?.is_dual();
        let native = &instrument.native;
        let holdings = match dual {
            true => {
                let path = format!("/futures/{settle}/dual_comp/positions/{native}");
                self.api.send(&Call::get(path)).await?
            }
            false => {
                let path = format!("/futures/{settle}/positions/{native}");
                vec![self.api.send(&Call::get(path)).await?]
            }
        };
        Ok((holdings, dual))
    }

    /// The path of a setting of a position.
    fn position_path(instrument: &Instrument, dual: bool, what: &str) -> String {
        let settle = settle_of(instrument);
        match dual {
            true => format!("/futures/{settle}/dual_comp/positions/{what}"),
            false => format!("/futures/{settle}/positions/{what}"),
        }
    }

    async fn read_one<T: DeserializeOwned>(
        &self,
        instrument: &Instrument,
        id: &str,
    ) -> ExchangeResult<T> {
        let id = percent_encode(id);
        let call = match self.market_type() {
            MarketType::Spot => {
                Call::get(format!("/spot/orders/{id}")).query("currency_pair", &instrument.native)
            }
            MarketType::Swap => {
                Call::get(format!("/futures/{}/orders/{id}", settle_of(instrument)))
            }
        };
        self.api.send(&call).await
    }

    /// One order by its id. Gate forgets the client id of an ended order, so
    /// the latest ended orders are searched for it too.
    async fn find_order(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<Order> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        let value = sent_id(id);
        let found = match self.market_type() {
            MarketType::Spot => self
                .read_one::<SpotOrder>(instrument, &value)
                .await
                .and_then(|row| row.order(names)),
            MarketType::Swap => self
                .read_one::<ContractOrder>(instrument, &value)
                .await
                .and_then(|row| row.order(names)),
        };
        let lost = match (&found, id) {
            (Err(error), OrderId::Client(_)) => error.kind() == ErrorKind::OrderNotFound,
            _ => false,
        };
        if !lost {
            return found;
        }
        let ended: Vec<Order> = match self.market_type() {
            MarketType::Spot => {
                let call = Call::get("/spot/orders")
                    .query("currency_pair", &instrument.native)
                    .query("status", "finished")
                    .query("limit", PAGE);
                let rows: Vec<SpotOrder> = self.api.send(&call).await?;
                rows.into_iter()
                    .map(|row| row.order(names))
                    .collect::<ExchangeResult<_>>()?
            }
            MarketType::Swap => {
                let path = format!("/futures/{}/orders", settle_of(instrument));
                let call = Call::get(path)
                    .query("contract", &instrument.native)
                    .query("status", "finished")
                    .query("limit", PAGE);
                let rows: Vec<ContractOrder> = self.api.send(&call).await?;
                self.contract_orders(rows, names)?
            }
        };
        let mine = |order: &Order| order.client_order_id.as_deref() == Some(value.as_str());
        match ended.into_iter().find(mine) {
            Some(order) => Ok(order),
            None => found,
        }
    }

    /// Cancel one order through the request that takes the id in its body.
    async fn cancel_listed(&self, instrument: &Instrument, id: &str) -> ExchangeResult<()> {
        let call = match self.market_type() {
            MarketType::Spot => {
                Call::post("/spot/cancel_batch_orders").body(json!([spot_cancel(instrument, id)]))
            }
            MarketType::Swap => Call::post(format!(
                "/futures/{}/batch_cancel_orders",
                settle_of(instrument)
            ))
            .body(json!([id])),
        };
        one_done(self.api.send(&call).await?).map(drop)
    }

    /// The settlement coin whose order WebSocket takes orders of the instrument:
    /// `None` on the spot market.
    fn socket_settle(&self, instrument: &Instrument) -> Option<String> {
        self.swap().then(|| settle_of(instrument))
    }

    async fn delete_one(&self, instrument: &Instrument, id: &str) -> ExchangeResult<()> {
        let id = percent_encode(id);
        let call = match self.market_type() {
            MarketType::Spot => Call::delete(format!("/spot/orders/{id}"))
                .query("currency_pair", &instrument.native),
            MarketType::Swap => {
                Call::delete(format!("/futures/{}/orders/{id}", settle_of(instrument)))
            }
        };
        self.api.send::<Value>(&call).await?;
        Ok(())
    }

    async fn open_spot(
        &self,
        symbol: Option<&str>,
        names: Names<'_>,
    ) -> ExchangeResult<Vec<Order>> {
        let mut rows: Vec<SpotOrder> = Vec::new();
        match symbol {
            Some(symbol) => {
                let native = self.instrument(symbol).await?.native.clone();
                let call = || {
                    Call::get("/spot/orders")
                        .query("currency_pair", &native)
                        .query("status", "open")
                };
                rows = self.pages(call, Turn::Page, PAGE, usize::MAX).await?.0;
            }
            // Every pair at once, each with its own page.
            None => {
                for page in 1_usize.. {
                    let call = Call::get("/spot/open_orders")
                        .query("page", page)
                        .query("limit", PAGE);
                    let pairs: Vec<OpenPair> = self.api.send(&call).await?;
                    let more = pairs
                        .iter()
                        .any(|pair| !pair.orders.is_empty() && pair.total > page * PAGE);
                    rows.extend(pairs.into_iter().flat_map(|pair| pair.orders));
                    if !more {
                        break;
                    }
                }
            }
        }
        rows.into_iter()
            .filter(|row| names.knows(row.native()))
            .map(|row| row.order(names))
            .collect()
    }

    async fn open_contract(&self, scope: &Scope) -> ExchangeResult<Vec<ContractOrder>> {
        let settle = scope.settle.as_deref().unwrap_or("usdt");
        let call = || {
            let call = Call::get(format!("/futures/{settle}/orders")).query("status", "open");
            scope.of("contract", call)
        };
        Ok(self.pages(call, Turn::Offset, PAGE, usize::MAX).await?.0)
    }

    /// The contracts of one settlement coin. A row that cannot be read is left
    /// out with a warning.
    async fn contracts(&self, settle: &str) -> ExchangeResult<Vec<Instrument>> {
        let call = Call::public(format!("/futures/{settle}/contracts"));
        let rows: Vec<Value> = self.api.send(&call).await?;
        let read = |row: Value| {
            serde_json::from_value::<Contract>(row)
                .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                .and_then(|row| row.instrument(settle))
        };
        Ok(readable(rows, "name", read))
    }
}

/// The rows of a list of instruments that can be read. One listing in a new
/// shape must not take the others away.
fn readable(
    rows: Vec<Value>,
    name: &str,
    read: impl Fn(Value) -> ExchangeResult<Instrument>,
) -> Vec<Instrument> {
    let mut instruments = Vec::with_capacity(rows.len());
    for row in rows {
        let label = row[name].as_str().unwrap_or("?").to_owned();
        match read(row) {
            Ok(instrument) => instruments.push(instrument),
            Err(error) => tracing::warn!("gate: {label} is left out: {error}"),
        }
    }
    instruments
}

/// The id as Gate knows it: the client ids it takes start with `t-`.
fn sent_id(id: &OrderId) -> String {
    match id {
        OrderId::Client(id) if !id.starts_with("t-") => format!("t-{id}"),
        id => id.as_str().to_owned(),
    }
}

/// The answer to a list of one order.
fn one_done(answers: Vec<Done>) -> ExchangeResult<Changed> {
    let Some(done) = answers.into_iter().next() else {
        return Err(ExchangeError::new(
            ErrorKind::OutcomeUnknown,
            NAME,
            "the answer says nothing of the order",
        ));
    };
    if done.succeeded {
        return Ok(done.order);
    }
    let label = done.label.unwrap_or_default();
    Err(refusal(&label, &done.message.unwrap_or_default()))
}

/// The size of a contract order: the sign is the side.
fn signed(side: OrderSide, contracts: Decimal) -> Value {
    let size = match side {
        OrderSide::Buy => contracts,
        OrderSide::Sell => -contracts,
    };
    // Whole contracts are a number, parts of one are text.
    match size.fract().is_zero().then(|| size.to_i64()).flatten() {
        Some(whole) => json!(whole),
        None => json!(plain(size)),
    }
}

fn tif(time_in_force: TimeInForce) -> &'static str {
    match time_in_force {
        TimeInForce::GTC => "gtc",
        TimeInForce::IOC => "ioc",
        TimeInForce::FOK => "fok",
        TimeInForce::GTX | TimeInForce::PostOnly => "poc",
    }
}

/// The body of a new spot order.
fn spot_order(order: &PreparedOrder) -> Value {
    let (Amount::Base(amount) | Amount::Quote(amount)) = order.amount;
    let mut body = json!({
        "text": order.client_order_id,
        "currency_pair": order.instrument.native,
        "account": "spot",
        "side": match order.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        },
        "amount": plain(amount),
    });
    match order.price {
        Some(price) => {
            body["type"] = json!("limit");
            body["price"] = json!(plain(price));
            body["time_in_force"] = json!(tif(order.time_in_force));
        }
        None => {
            body["type"] = json!("market");
            // A market order does not rest.
            body["time_in_force"] = json!(match order.time_in_force {
                TimeInForce::FOK => "fok",
                _ => "ioc",
            });
        }
    }
    body
}

/// The body of a new contract order.
fn contract_order(order: &PreparedOrder) -> ExchangeResult<Value> {
    let contracts = order
        .contracts()
        .ok_or_else(|| ExchangeError::invalid_order(NAME, "a contract order is sized in coins"))?;
    let (price, time_in_force) = match order.price {
        Some(price) => (plain(price), tif(order.time_in_force)),
        // A market order has the price zero and cannot rest.
        None => (
            "0".to_owned(),
            match order.time_in_force {
                TimeInForce::FOK => "fok",
                _ => "ioc",
            },
        ),
    };
    Ok(json!({
        "contract": order.instrument.native,
        "size": signed(order.side, contracts),
        "price": price,
        "tif": time_in_force,
        // Without it, selling the long of a hedged account would open a short.
        "reduce_only": order.closes_position(),
        "text": order.client_order_id,
    }))
}

// What an order request says is built apart from how it is sent: the trade
// socket of Gate takes the same fields.

/// A change of a spot order.
fn spot_change(
    instrument: &Instrument,
    id: &str,
    amount: Option<Decimal>,
    price: Option<Decimal>,
) -> Value {
    let mut change = json!({ "order_id": id, "currency_pair": instrument.native });
    if let Some(amount) = amount {
        change["amount"] = json!(plain(amount));
    }
    if let Some(price) = price {
        change["price"] = json!(plain(price));
    }
    change
}

/// A change of a contract order, which is named next to these fields.
fn contract_change(size: Option<Value>, price: Option<Decimal>) -> Value {
    let mut change = json!({});
    if let Some(size) = size {
        change["size"] = size;
    }
    if let Some(price) = price {
        change["price"] = json!(plain(price));
    }
    change
}

/// What the order WebSocket is asked about one order: it names the order in the
/// request, where the HTTP API has it in the path or calls it `id`.
fn by_order_id(mut param: Value, id: &str) -> Value {
    param["order_id"] = json!(id);
    param
}

/// A spot order to cancel. A contract order is named by its id alone.
fn spot_cancel(instrument: &Instrument, id: &str) -> Value {
    json!({ "currency_pair": instrument.native, "id": id })
}

#[async_trait]
impl Exchange for GateTrader {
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
        let swap = self.swap();
        OrderRules {
            order_types: &[OrderType::Market, OrderType::Limit],
            trigger_by: &[],
            spot_market_buy: MarketUnit::Quote,
            spot_market_sell: MarketUnit::Base,
            reduce_only: swap,
            position_side: swap,
            attached_exits: false,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 30).with_prefix("t-")),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        if !self.swap() {
            let call = Call::public("/spot/currency_pairs");
            let rows: Vec<Value> = self.api.send(&call).await?;
            let read = |row: Value| {
                serde_json::from_value::<Pair>(row)
                    .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                    .and_then(Pair::instrument)
            };
            return Ok(readable(rows, "id", read));
        }
        let mut instruments = Vec::new();
        for settle in SETTLES {
            match self.contracts(settle).await {
                Ok(found) => instruments.extend(found),
                // The test network does not have every settlement coin.
                Err(error) if settle != "usdt" && no_such_account(&error) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let time: ServerTime = self.api.send(&Call::public("/spot/time")).await?;
        Ok(time.server_time * 1_000)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
        row.ticker(&instrument, None)
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let call = match self.market_type() {
            MarketType::Spot => Call::public("/spot/order_book")
                .query("currency_pair", &instrument.native)
                .query("limit", depth.clamp(1, 1_000)),
            MarketType::Swap => {
                let path = format!("/futures/{}/order_book", settle_of(&instrument));
                Call::public(path)
                    .query("contract", &instrument.native)
                    .query("limit", depth.clamp(1, 300))
            }
        };
        let depth: Depth = self.api.send(&call.query("with_id", true)).await?;
        Ok(depth.book(&instrument))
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
        let call = match self.market_type() {
            MarketType::Spot => {
                Call::public("/spot/trades").query("currency_pair", &instrument.native)
            }
            MarketType::Swap => {
                let path = format!("/futures/{}/trades", settle_of(&instrument));
                Call::public(path).query("contract", &instrument.native)
            }
        };
        let call = call.query("limit", limit.min(1_000));
        let rows: Vec<Traded> = self.api.send(&call).await?;
        let trades = rows.into_iter().rev().map(|row| row.trade(&instrument));
        let mut trades: Vec<PublicTrade> = trades.collect::<ExchangeResult<_>>()?;
        trades.sort_by_key(|trade| trade.ts_us);
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        if !self.swap() {
            return Err(self.unsupported("funding rate"));
        }
        let instrument = self.instrument(symbol).await?;
        let path = format!(
            "/futures/{}/contracts/{}",
            settle_of(&instrument),
            instrument.native
        );
        let contract: Contract = self.api.send(&Call::public(path)).await?;
        contract.funding(&instrument)
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        if !self.swap() {
            return Err(self.unsupported("funding history"));
        }
        let instrument = self.instrument(symbol).await?;
        self.read_funding(&instrument, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        if !self.swap() {
            return Err(self.unsupported("open interest"));
        }
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
        row.open_interest(&instrument, None)
    }

    async fn open_interest_history(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        if !self.swap() {
            return Err(self.unsupported("open interest history"));
        }
        let instrument = self.instrument(symbol).await?;
        self.read_open_interest(&instrument, interval, since_us, limit)
            .await
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let mut balances = Balances::default();
        if !self.swap() {
            let accounts: Vec<SpotAccount> = self.api.send(&Call::get("/spot/accounts")).await?;
            balances.assets = accounts
                .into_iter()
                .map(|account| AssetBalance {
                    total: account.available + account.locked,
                    available: account.available,
                    asset: account.currency,
                })
                .filter(|balance| !balance.total.is_zero())
                .collect();
            return Ok(balances);
        }
        for settle in SETTLES {
            let account = match self.contract_account(settle).await {
                Ok(account) => account,
                Err(error) if no_such_account(&error) => continue,
                Err(error) => return Err(error),
            };
            if settle == "usdt" {
                let profit = account.unrealised_pnl.unwrap_or_default();
                balances.equity = Some(account.total + profit);
                balances.available = Some(account.available);
                balances.currency = Some("USDT".to_owned());
            }
            if !account.total.is_zero() || !account.available.is_zero() {
                balances.assets.push(AssetBalance {
                    asset: settle.to_ascii_uppercase(),
                    total: account.total,
                    available: account.available,
                });
            }
        }
        Ok(balances)
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        if !self.swap() {
            return Err(self.unsupported("positions"));
        }
        let book = self.instruments().await?;
        let names = self.names(&book);
        let mut positions = Vec::new();
        for scope in self.scopes(symbol).await? {
            let settle = scope.settle.as_deref().unwrap_or("usdt");
            let call = || Call::get(format!("/futures/{settle}/positions")).query("holding", true);
            let rows = match self
                .pages::<Holding>(call, Turn::Offset, PAGE, usize::MAX)
                .await
            {
                Err(error) if scope.may_skip(&error) => continue,
                found => found?.0,
            };
            for row in rows {
                let wanted = scope.native.as_ref().is_none_or(|n| *n == row.contract);
                if wanted && names.knows(&row.contract) {
                    positions.extend(row.position(names)?);
                }
            }
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        if !self.swap() {
            return Err(self.unsupported("leverage"));
        }
        let instrument = self.instrument(symbol).await?;
        if leverage == 0 {
            // Zero would switch the position to cross margin.
            return Err(ExchangeError::invalid_order(
                NAME,
                "a leverage is 1 or more",
            ));
        }
        let (holdings, dual) = self.holdings(&instrument).await?;
        let cross = holdings.first().is_some_and(Holding::is_cross);
        let what = format!("{}/leverage", instrument.native);
        let call = Call::post(Self::position_path(&instrument, dual, &what));
        // A leverage of zero keeps the position on cross margin.
        let call = match cross {
            true => call
                .query("leverage", 0)
                .query("cross_leverage_limit", leverage),
            false => call.query("leverage", leverage),
        };
        self.api.send::<Value>(&call).await?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        if !self.swap() {
            return Err(self.unsupported("margin mode"));
        }
        let instrument = self.instrument(symbol).await?;
        let (holdings, dual) = self.holdings(&instrument).await?;
        let cross = mode == MarginMode::Cross;
        if !holdings.is_empty() && holdings.iter().all(|h| h.is_cross() == cross) {
            return Ok(());
        }
        let body = json!({
            "contract": instrument.native,
            "mode": if cross { "CROSS" } else { "ISOLATED" },
        });
        let path = Self::position_path(&instrument, dual, "cross_mode");
        self.api.send::<Value>(&Call::post(path).body(body)).await?;
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        if !self.swap() {
            return Err(self.unsupported("position mode"));
        }
        let instrument = self.instrument(symbol).await?;
        let account = self.contract_account(&settle_of(&instrument)).await?;
        Ok(match account.is_dual() {
            true => PositionMode::Hedge,
            false => PositionMode::OneWay,
        })
    }

    /// Changes the mode of all contracts of the settlement coin.
    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        if !self.swap() {
            return Err(self.unsupported("position mode"));
        }
        if self.position_mode(symbol).await? == mode {
            return Ok(());
        }
        let instrument = self.instrument(symbol).await?;
        let path = format!("/futures/{}/dual_mode", settle_of(&instrument));
        let call = Call::post(path).query("dual_mode", mode == PositionMode::Hedge);
        self.api.send::<Value>(&call).await?;
        Ok(())
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        // The answer to a write that cannot be read says nothing of its fate.
        let unreadable = |error: ExchangeError| {
            ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, error.to_string())
        };
        let settle = self.socket_settle(&order.instrument);
        let (body, path) = match &settle {
            None => (spot_order(order), "/spot/orders".to_owned()),
            Some(settle) => (contract_order(order)?, format!("/futures/{settle}/orders")),
        };
        let over_socket = self
            .api
            .over_socket(settle.as_deref(), "order_place", &body)
            .await;
        let row: Value = match over_socket {
            Some(answer) => answer?,
            None => self.api.send(&Call::post(path).body(body)).await?,
        };
        let placed =
            Placed::deserialize(&row).map_err(|error| unreadable(invalid_answer(error)))?;
        let mut ack = OrderAck::new(order, placed.id);
        let answer = match self.market_type() {
            MarketType::Spot => SpotOrder::deserialize(row)
                .ok()
                .and_then(|row| row.order(names).ok()),
            MarketType::Swap => ContractOrder::deserialize(row)
                .ok()
                .and_then(|row| row.order(names).ok()),
        };
        if let Some(answer) = answer {
            ack.status = answer.status;
            ack.filled = Some(answer.filled);
            ack.avg_price = answer.avg_price;
            ack.ts_us = answer.updated_us.or(answer.created_us);
        }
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
        let refuse = |message: String| Err(ExchangeError::invalid_order(NAME, message));
        let size = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        for (what, value) in [("size", size), ("price", price)] {
            if value.is_some_and(|value| value <= Decimal::ZERO) {
                return refuse(format!(
                    "the new {what} is too small for {}",
                    instrument.symbol
                ));
            }
        }
        if size.is_none() && price.is_none() {
            return refuse("a change needs a new size or a new price".to_owned());
        }
        let value = sent_id(id);
        let asked = match id {
            OrderId::Exchange(_) => OrderId::Exchange(value.clone()),
            OrderId::Client(_) => OrderId::Client(value.clone()),
        };
        if !self.swap() {
            if size.is_some() && price.is_some() {
                return refuse("Gate changes the size or the price of a spot order".to_owned());
            }
            let change = spot_change(&instrument, &value, size, price);
            let over_socket = self.api.over_socket(None, "order_amend", &change).await;
            let changed: Changed = match over_socket {
                Some(answer) => answer?,
                None => {
                    let call = Call::post("/spot/amend_batch_orders").body(json!([change]));
                    one_done(self.api.send(&call).await?)?
                }
            };
            return changed.ack(&asked);
        }
        let size = match size {
            // The new size needs the sign of the order.
            Some(size) => {
                let row: ContractOrder = self.read_one(&instrument, &value).await?;
                let side = match row.size.is_sign_negative() {
                    true => OrderSide::Sell,
                    false => OrderSide::Buy,
                };
                Some(signed(side, instrument.to_contracts(size)))
            }
            None => None,
        };
        let body = contract_change(size, price);
        let settle = settle_of(&instrument);
        let named = by_order_id(body.clone(), &value);
        let over_socket = self
            .api
            .over_socket(Some(&settle), "order_amend", &named)
            .await;
        let changed: Changed = match over_socket {
            Some(answer) => answer?,
            None => {
                let id = percent_encode(&value);
                let path = format!("/futures/{settle}/orders/{id}");
                self.api.send(&Call::put(path).body(body)).await?
            }
        };
        changed.ack(&asked)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let value = sent_id(id);
        let settle = self.socket_settle(&instrument);
        let param = match &settle {
            None => json!({ "currency_pair": instrument.native }),
            Some(_) => json!({}),
        };
        let param = by_order_id(param, &value);
        // The single cancel of the socket takes your id as well as that of Gate.
        let over_socket = self
            .api
            .over_socket::<Value>(settle.as_deref(), "order_cancel", &param)
            .await;
        if let Some(answer) = over_socket {
            return answer.map(drop);
        }
        let listed = self.cancel_listed(&instrument, &value).await;
        let refused = match (&listed, id) {
            (Err(error), OrderId::Client(_)) => {
                matches!(error.kind(), ErrorKind::OrderNotFound | ErrorKind::Exchange)
            }
            _ => false,
        };
        if !refused {
            return listed;
        }
        // The list does not know every client id that a single request does.
        match self.delete_one(&instrument, &value).await {
            Err(error)
                if !matches!(
                    error.kind(),
                    ErrorKind::OutcomeUnknown | ErrorKind::RateLimited
                ) =>
            {
                listed
            }
            other => other,
        }
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.connect_orders().await
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        if !self.swap() {
            let mut call = Call::delete("/spot/orders").query("account", "spot");
            if let Some(symbol) = symbol {
                let instrument = self.instrument(symbol).await?;
                call = call.query("currency_pair", &instrument.native);
            }
            self.api.send::<Value>(&call).await?;
            return Ok(());
        }
        for scope in self.scopes(symbol).await? {
            let settle = scope.settle.as_deref().unwrap_or("usdt");
            // Gate cancels one contract at a time.
            let contracts: BTreeSet<String> = match &scope.native {
                Some(native) => BTreeSet::from([native.clone()]),
                None => match self.open_contract(&scope).await {
                    Err(error) if scope.may_skip(&error) => continue,
                    rows => rows?.iter().map(|row| row.native().to_owned()).collect(),
                },
            };
            for contract in contracts {
                let path = format!("/futures/{settle}/orders");
                let call = Call::delete(path).query("contract", contract);
                self.api.send::<Value>(&call).await?;
            }
        }
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        self.find_order(&instrument, id).await
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        if !self.swap() {
            return self.open_spot(symbol, names).await;
        }
        let mut orders = Vec::new();
        for scope in self.scopes(symbol).await? {
            let rows = match self.open_contract(&scope).await {
                Err(error) if scope.may_skip(&error) => continue,
                rows => rows?,
            };
            orders.extend(self.contract_orders(rows, names)?);
        }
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
        crate::account::account_events(self, buffer).await
    }
}

fn invalid_answer(error: serde_json::Error) -> ExchangeError {
    ExchangeError::invalid_response(NAME, error.to_string())
}
