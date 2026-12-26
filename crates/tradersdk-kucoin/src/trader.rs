//! The `Exchange` implementation: spot on one host, perpetual futures on another.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{Access, Api, Host};
use crate::config::NAME;
use crate::wire::{
    coin, margin_mode, one_side, Cancelled, Changed, Contract, ContractStats, Created, DepthRow,
    FundingNow, FuturesAccount, FuturesOrder, FuturesTicker, Names, Paged, PositionRow,
    SpotAccount, SpotLevel, SpotOrder, SpotStats, SpotStop, SpotSymbol, TradeRow,
};

// The settle coins with a futures account of their own.
const ACCOUNTS: [&str; 3] = ["USDT", "USDC", "XBT"];

// The exchange's refusal of an order whose margin mode is not the symbol's.
const WRONG_MARGIN_MODE: &str = "330005";

const PAGE: usize = 1_000;
const STOP_PAGE: usize = 500;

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

// Futures orders cannot be changed, so no `EditOrder`.
const SWAP: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::OpenInterestHistory,
    Capability::Balances,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
    Capability::PlaceOrder,
    Capability::CancelOrder,
    Capability::CancelAllOrders,
    Capability::GetOrder,
    Capability::OpenOrders,
    Capability::OrderHistory,
    Capability::Fills,
    Capability::AccountEvents,
    Capability::ConnectOrders,
]);

const CLIENT_ID: ClientIdRule = ClientIdRule::new(ClientIdFormat::Dashed, 40);

const SPOT_RULES: OrderRules = OrderRules {
    order_types: &[
        OrderType::Market,
        OrderType::Limit,
        OrderType::StopMarket,
        OrderType::StopLimit,
        OrderType::TakeProfitMarket,
        OrderType::TakeProfitLimit,
    ],
    trigger_by: &[TriggerBy::Last],
    spot_market_buy: MarketUnit::Either,
    spot_market_sell: MarketUnit::Either,
    reduce_only: false,
    position_side: false,
    client_id: Some(CLIENT_ID),
    ..OrderRules::BASIC
};

const SWAP_RULES: OrderRules = OrderRules {
    order_types: SPOT_RULES.order_types,
    trigger_by: &[TriggerBy::Last, TriggerBy::Mark, TriggerBy::Index],
    reduce_only: true,
    position_side: true,
    attached_exits: true,
    client_id: Some(CLIENT_ID),
    leverage: &[InstrumentKind::Linear, InstrumentKind::Inverse],
    ..OrderRules::BASIC
};

/// What the account was last seen to use, by native symbol.
#[derive(Default)]
struct Margin {
    modes: HashMap<String, MarginMode>,
    // Isolated margin takes its leverage from each order.
    leverage: HashMap<String, u32>,
}

/// Spot pairs and perpetual futures of KuCoin.
///
/// - There is no test environment: with `testnet` every call is refused.
/// - On isolated margin KuCoin takes the leverage from each order:
///   [`OrderRequest::leverage`], else the one that was set through this client,
///   and 1 when none was. After a restart nothing is set. On cross margin the
///   leverage is a setting of the account, and an order that names one is
///   refused.
/// - With [`ExchangeConfig::partner`] every signed request and the order
///   WebSocket carry the broker. KuCoin does not document the signature of the
///   WebSocket, so the one of the HTTP API is sent there.
/// - A change of a spot order makes a new order at KuCoin: its exchange id is
///   another one, its client id stays. Futures orders cannot be changed.
/// - Orders and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders). These stay on REST: trigger
///   orders, entries with a take profit or a stop loss, changes of an order,
///   cancelling all, and the cancel of an order that the WebSocket does not
///   find, which may be a trigger order.
#[derive(Clone)]
pub struct KucoinTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    margin: Arc<Mutex<Margin>>,
}

impl KucoinTrader {
    /// There is no test environment: a test config is refused.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        config.choose(NAME, crate::config::SPOT_HTTP, None)?;
        Self::unchecked(config)
    }

    fn unchecked(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
            margin: Arc::default(),
        })
    }

    /// With `testnet` every call fails with `Unsupported` and nothing is sent.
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
            let mut keys = Credentials::new(api_key, api_secret);
            if let Some(passphrase) = passphrase {
                keys = keys.with_passphrase(passphrase);
            }
            config = config.credentials(keys);
        }
        Self::unchecked(config).expect("the HTTP client starts")
    }

    /// Keys made before version 3 are signed with `"2"`.
    #[must_use]
    pub fn with_key_version(mut self, version: &'static str) -> Self {
        self.api.key_version = version;
        self
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    pub(crate) fn host(&self) -> Host {
        match self.market_type() {
            MarketType::Spot => Host::Spot,
            MarketType::Swap => Host::Futures,
        }
    }

    /// The last price and the best bid and ask.
    async fn best(&self, instrument: &Instrument) -> ExchangeResult<Ticker> {
        let native = &instrument.native;
        let no_price = || ExchangeError::invalid_response(NAME, format!("no price for {native}"));
        let (last, bid, ask, ts_us) = if self.market_type() == MarketType::Spot {
            let path = format!("/api/v1/market/orderbook/level1?symbol={native}");
            let level: Option<SpotLevel> = self.public(&path).await?;
            let level = level.ok_or_else(no_price)?;
            (level.price, level.best_bid, level.best_ask, level.time)
        } else {
            let path = format!("/api/v1/ticker?symbol={native}");
            let row: Option<FuturesTicker> = self.public(&path).await?;
            let row = row.ok_or_else(no_price)?;
            let ts_us = row.ts.map(|ns| ns / 1_000);
            (row.price, row.best_bid_price, row.best_ask_price, ts_us)
        };
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            last: Some(last.ok_or_else(no_price)?),
            bid,
            ask,
            ts_us,
            ..Ticker::default()
        })
    }

    pub(crate) async fn public<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
    ) -> ExchangeResult<T> {
        self.api.get(Access::Public, self.host(), path).await
    }

    pub(crate) async fn private<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
    ) -> ExchangeResult<T> {
        self.api.get(Access::Private, self.host(), path).await
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    // A coin alone means its USDT market.
    fn pair_of(&self, symbol: &str) -> Option<String> {
        let symbol = symbol.trim();
        if symbol.is_empty() || !symbol.chars().all(|c| c.is_ascii_alphanumeric()) {
            return None;
        }
        let base = coin(&symbol.to_ascii_uppercase());
        Some(match self.market_type() {
            MarketType::Spot => format!("{base}/USDT"),
            MarketType::Swap => format!("{base}/USDT:USDT"),
        })
    }

    fn known_margin(&self) -> std::sync::MutexGuard<'_, Margin> {
        self.margin.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn read_margin_mode(&self, native: &str) -> ExchangeResult<MarginMode> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Row {
            margin_mode: String,
        }
        let path = format!("/api/v2/position/getMarginMode?symbol={native}");
        let row: Row = self.private(&path).await?;
        let mode = margin_mode(&row.margin_mode)?;
        self.known_margin().modes.insert(native.to_owned(), mode);
        Ok(mode)
    }

    async fn margin_mode_of(&self, native: &str) -> ExchangeResult<MarginMode> {
        let known = self.known_margin().modes.get(native).copied();
        match known {
            Some(mode) => Ok(mode),
            None => self.read_margin_mode(native).await,
        }
    }

    async fn read_position_mode(&self) -> ExchangeResult<PositionMode> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Row {
            position_mode: i64,
        }
        let row: Row = self.private("/api/v2/position/getPositionMode").await?;
        match row.position_mode {
            0 => Ok(PositionMode::OneWay),
            1 => Ok(PositionMode::Hedge),
            other => Err(ExchangeError::invalid_response(
                NAME,
                format!("unknown position mode {other}"),
            )),
        }
    }

    // Exits travel with the order, but only as a pair of market orders
    // watching one price.
    fn exits(&self, order: &PreparedOrder) -> ExchangeResult<Option<Value>> {
        let exits = [&order.take_profit, &order.stop_loss];
        if exits.iter().all(|exit| exit.is_none()) {
            return Ok(None);
        }
        let refuse = |why: &str| {
            Err(ExchangeError::unsupported(
                NAME,
                format!("{why}; nothing was sent"),
            ))
        };
        if order.trigger_price.is_some() {
            return refuse("a trigger order cannot carry a take profit or a stop loss");
        }
        if exits
            .iter()
            .any(|exit| exit.is_some_and(|exit| exit.order_price.is_some()))
        {
            return refuse("an attached take profit or stop loss cannot be a limit order");
        }
        let mut watched = exits
            .iter()
            .filter_map(|exit| exit.map(|exit| exit.trigger_by));
        let first = watched.next().unwrap_or_default();
        if watched.any(|other| other != first) {
            return refuse("take profit and stop loss must watch the same price");
        }
        // The prices are named by direction: for a short the stop is above.
        let (up, down) = match order.side {
            OrderSide::Buy => (order.take_profit, order.stop_loss),
            OrderSide::Sell => (order.stop_loss, order.take_profit),
        };
        let mut fields = json!({ "stopPriceType": price_type(first) });
        if let Some(up) = up {
            fields["triggerStopUpPrice"] = json!(plain(up.trigger_price));
        }
        if let Some(down) = down {
            fields["triggerStopDownPrice"] = json!(plain(down.trigger_price));
        }
        Ok(Some(fields))
    }

    // What is sent is built apart from the sending: the same parameters go over
    // HTTP and over the order WebSocket. The margin fields are added by
    // `set_margin_fields`.
    fn futures_params(&self, order: &PreparedOrder) -> ExchangeResult<(&'static str, Value)> {
        let exits = self.exits(order)?;
        let contracts = order
            .contracts()
            .filter(|contracts| contracts.is_integer() && *contracts > Decimal::ZERO)
            .and_then(|contracts| contracts.to_i64())
            .ok_or_else(|| {
                ExchangeError::invalid_order(
                    NAME,
                    format!(
                        "the size is not a whole number of {} contracts",
                        order.instrument.symbol
                    ),
                )
            })?;
        let mut body = common_fields(order);
        body["size"] = json!(contracts);
        if order.reduce_only {
            body["reduceOnly"] = json!(true);
        }
        if let Some(side) = order.position_side {
            body["positionSide"] = json!(match side {
                PositionSide::Long => "LONG",
                PositionSide::Short => "SHORT",
            });
        }
        if let (Some(price), Some(rises)) = (order.trigger_price, order.trigger_rises()) {
            body["stop"] = json!(if rises { "up" } else { "down" });
            body["stopPrice"] = json!(plain(price));
            body["stopPriceType"] = json!(price_type(order.trigger_by));
        }
        let path = match exits {
            Some(Value::Object(fields)) => {
                for (field, value) in fields {
                    body[field.as_str()] = value;
                }
                "/api/v1/st-orders"
            }
            _ => "/api/v1/orders",
        };
        Ok((path, body))
    }

    async fn submit_futures(&self, order: &PreparedOrder) -> ExchangeResult<Created> {
        let (path, mut body) = self.futures_params(order)?;
        let native = order.instrument.native.clone();
        let mut mode = self.margin_mode_of(&native).await?;
        let mut checked = false;
        // The WebSocket has no trigger orders and no attached exits.
        let plain_order = path == "/api/v1/orders" && order.trigger_price.is_none();
        loop {
            self.set_margin_fields(&mut body, order, mode)?;
            let answer = match plain_order {
                true => self.api.over_socket("futures.order", &body).await,
                false => None,
            };
            let sent = match answer {
                Some(sent) => sent,
                None => self.api.post(Host::Futures, path, &body).await,
            };
            match sent {
                // Refused, so nothing was placed: the mode was changed elsewhere.
                Err(error) if error.code() == Some(WRONG_MARGIN_MODE) && !checked => {
                    checked = true;
                    mode = self.read_margin_mode(&native).await?;
                }
                sent => return sent,
            }
        }
    }

    fn set_margin_fields(
        &self,
        body: &mut Value,
        order: &PreparedOrder,
        mode: MarginMode,
    ) -> ExchangeResult<()> {
        body["marginMode"] = json!(mode_name(mode));
        if let Some(fields) = body.as_object_mut() {
            fields.remove("leverage");
        }
        // An order that closes a position has no use for a leverage.
        if order.reduce_only {
            return Ok(());
        }
        let instrument = &order.instrument;
        match (mode, order.leverage) {
            (MarginMode::Isolated, named) => {
                let kept = || {
                    self.known_margin()
                        .leverage
                        .get(&instrument.native)
                        .copied()
                };
                body["leverage"] = json!(named.or_else(kept).unwrap_or(1));
            }
            (MarginMode::Cross, Some(_)) => {
                let message = format!(
                    "{} is on cross margin, where the leverage is a setting: call set_leverage",
                    instrument.symbol
                );
                return Err(ExchangeError::invalid_order(NAME, message));
            }
            (MarginMode::Cross, None) => {}
        }
        Ok(())
    }

    fn spot_params(order: &PreparedOrder) -> (&'static str, Value) {
        let mut body = common_fields(order);
        match order.amount {
            Amount::Base(size) => body["size"] = json!(plain(size)),
            Amount::Quote(funds) => body["funds"] = json!(plain(funds)),
        }
        let path = match (order.trigger_price, order.trigger_rises()) {
            (Some(price), Some(rises)) => {
                body["stop"] = json!(if rises { "entry" } else { "loss" });
                body["stopPrice"] = json!(plain(price));
                body["tradeType"] = json!("TRADE");
                "/api/v1/stop-order"
            }
            _ => "/api/v1/hf/orders",
        };
        (path, body)
    }

    async fn submit_spot(&self, order: &PreparedOrder) -> ExchangeResult<Created> {
        let (path, body) = Self::spot_params(order);
        if order.trigger_price.is_none() {
            if let Some(sent) = self.api.over_socket("spot.order", &body).await {
                return sent;
            }
        }
        self.api.post(Host::Spot, path, &body).await
    }

    async fn spot_order(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<Order> {
        let book = self.instruments().await?;
        let native = &instrument.native;
        let value = percent_encode(id.as_str());
        let path = match id {
            OrderId::Exchange(_) => format!("/api/v1/hf/orders/{value}?symbol={native}"),
            OrderId::Client(_) => {
                format!("/api/v1/hf/orders/client-order/{value}?symbol={native}")
            }
        };
        match self.private::<Option<SpotOrder>>(&path).await {
            Ok(Some(row)) => return row.order(Names(&book)),
            Ok(None) => {}
            Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
            Err(error) => return Err(error),
        }
        // A stop order that has not triggered lives elsewhere.
        let stop: Option<SpotStop> = match id {
            OrderId::Exchange(_) => self.private(&format!("/api/v1/stop-order/{value}")).await?,
            OrderId::Client(_) => {
                let path = format!(
                    "/api/v1/stop-order/queryOrderByClientOid?clientOid={value}&symbol={native}"
                );
                let rows: Option<Vec<SpotStop>> = self.private(&path).await?;
                rows.and_then(|rows| rows.into_iter().next())
            }
        };
        match stop {
            Some(row) => row.order(Names(&book)),
            None => Err(no_order(id)),
        }
    }

    async fn futures_order(&self, id: &OrderId) -> ExchangeResult<Order> {
        let book = self.instruments().await?;
        let value = percent_encode(id.as_str());
        let path = match id {
            OrderId::Exchange(_) => format!("/api/v1/orders/{value}"),
            OrderId::Client(_) => format!("/api/v1/orders/byClientOid?clientOid={value}"),
        };
        match self.private::<Option<FuturesOrder>>(&path).await? {
            Some(row) => row.order(Names(&book)),
            None => Err(no_order(id)),
        }
    }

    /// Every page of a numbered list.
    pub(crate) async fn all_pages<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        size: usize,
    ) -> ExchangeResult<Vec<T>> {
        let joint = if path.contains('?') { '&' } else { '?' };
        let mut rows = Vec::new();
        for page in 1.. {
            let path = format!("{path}{joint}currentPage={page}&pageSize={size}");
            let found: Paged<T> = self.private(&path).await?;
            let last = found.items.is_empty() || page >= found.total_page;
            rows.extend(found.items);
            if last {
                break;
            }
        }
        Ok(rows)
    }

    async fn cancel_at(&self, path: &str) -> ExchangeResult<()> {
        cancelled(&self.api.delete(self.host(), path).await?)
    }

    // `path` is where the same cancel goes over HTTP.
    async fn cancel_first(&self, native: &str, id: &OrderId, path: &str) -> ExchangeResult<()> {
        let futures = self.market_type() == MarketType::Swap;
        let op = match futures {
            true => "futures.cancel",
            false => "spot.cancel",
        };
        let args = json!({ "symbol": native, id_field(id): id.as_str() });
        let Some(answer) = self.api.over_socket::<Value>(op, &args).await else {
            return self.cancel_at(path).await;
        };
        match answer.and_then(|answer| cancelled(&answer)) {
            // It may be an untriggered stop order. HTTP cancels those too, and
            // KuCoin does not say that the WebSocket does.
            Err(error) if futures && error.kind() == ErrorKind::OrderNotFound => {
                self.cancel_at(path).await
            }
            answer => answer,
        }
    }
}

// What a cancel answers, over HTTP and over the WebSocket.
fn cancelled(answer: &Value) -> ExchangeResult<()> {
    // Some cancels answer with a list, empty when there was nothing.
    let listed = Cancelled::deserialize(answer).map(|list| list.cancelled_order_ids);
    let nothing = match listed {
        Ok(ids) if answer.get("cancelledOrderIds").is_some() => ids.is_empty(),
        _ => answer.is_null(),
    };
    if nothing {
        return Err(ExchangeError::new(
            ErrorKind::OrderNotFound,
            NAME,
            "nothing was cancelled",
        ));
    }
    Ok(())
}

// The field that names an order.
fn id_field(id: &OrderId) -> &'static str {
    match id {
        OrderId::Exchange(_) => "orderId",
        OrderId::Client(_) => "clientOid",
    }
}

fn no_order(id: &OrderId) -> ExchangeError {
    let message = format!("no order {}", id.as_str());
    ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
}

fn mode_name(mode: MarginMode) -> &'static str {
    match mode {
        MarginMode::Cross => "CROSS",
        MarginMode::Isolated => "ISOLATED",
    }
}

fn price_type(trigger: TriggerBy) -> &'static str {
    match trigger {
        TriggerBy::Last => "TP",
        TriggerBy::Mark => "MP",
        TriggerBy::Index => "IP",
    }
}

// The parameters of a change.
fn edit_params(
    instrument: &Instrument,
    id: &OrderId,
    quantity: Option<Decimal>,
    price: Option<Decimal>,
) -> ExchangeResult<Value> {
    let mut body = json!({ "symbol": instrument.native, id_field(id): id.as_str() });
    for (field, value) in [
        ("newSize", quantity.map(|size| instrument.round_qty(size))),
        (
            "newPrice",
            price.map(|price| instrument.nearest_price(price)),
        ),
    ] {
        let Some(value) = value else { continue };
        if value <= Decimal::ZERO {
            let message = format!("{field} is too small for {}", instrument.symbol);
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        body[field] = json!(plain(value));
    }
    Ok(body)
}

// Which order a cancel names, as REST addresses. A contract address also
// cancels an untriggered stop order; spot has a second one for those.
fn cancel_paths(market: MarketType, native: &str, id: &OrderId) -> (String, Option<String>) {
    let value = percent_encode(id.as_str());
    match (market, id) {
        (MarketType::Swap, OrderId::Exchange(_)) => (format!("/api/v1/orders/{value}"), None),
        (MarketType::Swap, OrderId::Client(_)) => (
            format!("/api/v1/orders/client-order/{value}?symbol={native}"),
            None,
        ),
        (_, OrderId::Exchange(_)) => (
            format!("/api/v1/hf/orders/{value}?symbol={native}"),
            Some(format!("/api/v1/stop-order/{value}")),
        ),
        (_, OrderId::Client(_)) => (
            format!("/api/v1/hf/orders/client-order/{value}?symbol={native}"),
            Some(format!(
                "/api/v1/stop-order/cancelOrderByClientOid?clientOid={value}&symbol={native}"
            )),
        ),
    }
}

// The fields spot and futures orders share.
fn common_fields(order: &PreparedOrder) -> Value {
    let limit = order.price.is_some();
    let mut body = json!({
        "clientOid": order.client_order_id,
        "side": match order.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        },
        "symbol": order.instrument.native,
        "type": if limit { "limit" } else { "market" },
    });
    if let Some(price) = order.price {
        body["price"] = json!(plain(price));
        let time_in_force = match order.time_in_force {
            TimeInForce::IOC => "IOC",
            TimeInForce::FOK => "FOK",
            _ => "GTC",
        };
        body["timeInForce"] = json!(time_in_force);
        if order.time_in_force == TimeInForce::PostOnly {
            body["postOnly"] = json!(true);
        }
    }
    body
}

#[async_trait]
impl Exchange for KucoinTrader {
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
        match self.market_type() {
            MarketType::Spot => SPOT_RULES,
            MarketType::Swap => SWAP_RULES,
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let path = match self.market_type() {
            MarketType::Spot => "/api/v2/symbols",
            MarketType::Swap => "/api/v1/contracts/active",
        };
        let rows: Vec<Value> = self.public(path).await?;
        let mut instruments = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row["symbol"].as_str().unwrap_or("?").to_owned();
            let read = match self.market_type() {
                MarketType::Spot => {
                    serde_json::from_value::<SpotSymbol>(row).map(|row| Some(row.instrument()))
                }
                MarketType::Swap => {
                    serde_json::from_value::<Contract>(row).map(Contract::instrument)
                }
            };
            match read {
                Ok(instrument) => instruments.extend(instrument),
                Err(error) => tracing::warn!("kucoin: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    // As the default, with a coin alone read as its USDT market.
    async fn instrument(&self, symbol: &str) -> ExchangeResult<Arc<Instrument>> {
        let load = || self.load_instruments();
        let find = |book: &InstrumentBook| {
            book.find(NAME, symbol).or_else(|error| {
                self.pair_of(symbol)
                    .and_then(|pair| book.find(NAME, &pair).ok())
                    .ok_or(error)
            })
        };
        let cache = self.instrument_cache();
        let book = cache.get(NAME, InstrumentCache::USABLE, load).await?;
        match find(&book) {
            Ok(found) => Ok(found),
            Err(_) => find(&*cache.get(NAME, InstrumentCache::RETRY, load).await?),
        }
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let millis: i64 = self.public("/api/v1/timestamp").await?;
        Ok(millis * 1_000)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let native = &instrument.native;
        let open = |last: Option<Decimal>, change: Option<Decimal>| {
            last.zip(change).map(|(last, change)| last - change)
        };
        if self.market_type() == MarketType::Spot {
            let path = format!("/api/v1/market/stats?symbol={native}");
            let stats = self.public::<SpotStats>(&path);
            let (best, stats) = tokio::try_join!(self.best(&instrument), stats)?;
            return Ok(Ticker {
                high_24h: stats.high,
                low_24h: stats.low,
                open_24h: open(best.last, stats.change_price),
                volume_24h: stats.vol.map(one_side),
                turnover_24h: stats.vol_value.map(one_side),
                ..best
            });
        }
        let path = format!("/api/v1/contracts/{native}");
        let stats = self.public::<ContractStats>(&path);
        let (best, stats) = tokio::try_join!(self.best(&instrument), stats)?;
        let volume = stats.volume.map(one_side);
        Ok(Ticker {
            mark: stats.mark_price,
            index: stats.index_price,
            high_24h: stats.high_price,
            low_24h: stats.low_price,
            open_24h: open(best.last, stats.price_chg),
            volume_24h: volume,
            // An inverse contract is one unit of the quote currency, so the
            // size is the value. KuCoin's turnover is in the coin.
            turnover_24h: match instrument.kind {
                InstrumentKind::Inverse => volume,
                _ => stats.turnover.map(one_side),
            },
            ..best
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        self.best(&instrument).await
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let native = &instrument.native;
        let depth = depth.max(1);
        let path = match self.market_type() {
            // Without a key spot shows no more than 100 levels.
            MarketType::Spot => {
                let levels = if depth <= 20 { 20 } else { 100 };
                format!("/api/v1/market/orderbook/level2_{levels}?symbol={native}")
            }
            MarketType::Swap if depth <= 20 => format!("/api/v1/level2/depth20?symbol={native}"),
            MarketType::Swap if depth <= 100 => format!("/api/v1/level2/depth100?symbol={native}"),
            MarketType::Swap => format!("/api/v1/level2/snapshot?symbol={native}"),
        };
        let book: DepthRow = self.public(&path).await?;
        Ok(book.book(&instrument, depth))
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
        let native = &instrument.native;
        let path = match self.market_type() {
            MarketType::Spot => format!("/api/v1/market/histories?symbol={native}"),
            MarketType::Swap => format!("/api/v1/trade/history?symbol={native}"),
        };
        let rows: Vec<TradeRow> = self.public(&path).await?;
        let mut trades = rows
            .into_iter()
            .map(|row| row.trade(&instrument))
            .collect::<ExchangeResult<Vec<_>>>()?;
        trades.sort_by_key(|trade| trade.ts_us);
        let extra = trades.len().saturating_sub(limit as usize);
        trades.drain(..extra);
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let path = format!("/api/v1/funding-rate/{}/current", instrument.native);
        let row: Option<FundingNow> = self.public(&path).await?;
        match row {
            Some(row) => Ok(row.rate(&instrument)),
            None => Err(ExchangeError::invalid_response(NAME, "no funding rate")),
        }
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
        let path = format!("/api/v1/contracts/{}", instrument.native);
        let stats: ContractStats = self.public(&path).await?;
        stats.open_interest(&instrument)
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
        if self.market_type() == MarketType::Spot {
            let rows: Vec<SpotAccount> = self.private("/api/v1/accounts?type=trade").await?;
            return Ok(Balances {
                assets: rows.into_iter().map(SpotAccount::asset).collect(),
                equity: None,
                available: None,
                currency: None,
            });
        }
        let mut balances = Balances {
            assets: Vec::new(),
            equity: None,
            available: None,
            currency: None,
        };
        for currency in ACCOUNTS {
            let path = format!("/api/v1/account-overview?currency={currency}");
            let account: FuturesAccount = self.private(&path).await?;
            if account.currency == "USDT" {
                balances.equity = Some(account.account_equity);
                balances.available = Some(account.available_balance);
                balances.currency = Some(account.currency.clone());
            }
            balances.assets.push(account.asset());
        }
        Ok(balances)
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let rows: Vec<PositionRow> = self.private("/api/v1/positions").await?;
        let mut positions = Vec::new();
        for row in rows {
            positions.extend(row.position(Names(&book))?);
        }
        if let Some(wanted) = wanted {
            positions.retain(|position| position.symbol == wanted.symbol);
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        let most = instrument.max_leverage.unwrap_or(u32::MAX);
        if leverage == 0 || leverage > most {
            return Err(ExchangeError::invalid_order(
                NAME,
                format!(
                    "leverage {leverage} is outside 1..={most} of {}",
                    instrument.symbol
                ),
            ));
        }
        let native = &instrument.native;
        if self.read_margin_mode(native).await? == MarginMode::Cross {
            let body = json!({ "symbol": native, "leverage": leverage.to_string() });
            let path = "/api/v2/changeCrossUserLeverage";
            self.api.post::<Value>(Host::Futures, path, &body).await?;
        }
        self.known_margin()
            .leverage
            .insert(native.clone(), leverage);
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let native = &instrument.native;
        if self.read_margin_mode(native).await? == mode {
            return Ok(());
        }
        let body = json!({ "symbol": native, "marginMode": mode_name(mode) });
        let path = "/api/v2/position/changeMarginMode";
        // Unknown until the exchange has answered.
        self.known_margin().modes.remove(native);
        self.api.post::<Value>(Host::Futures, path, &body).await?;
        self.known_margin().modes.insert(native.clone(), mode);
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        self.read_position_mode().await
    }

    /// The setting is one for the whole futures account.
    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        if self.read_position_mode().await? == mode {
            return Ok(());
        }
        let body = json!({
            "positionMode": match mode {
                PositionMode::OneWay => "0",
                PositionMode::Hedge => "1",
            },
        });
        let path = "/api/v2/position/switchPositionMode";
        self.api.post::<Value>(Host::Futures, path, &body).await?;
        Ok(())
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let created = match self.market_type() {
            MarketType::Spot => self.submit_spot(order).await?,
            MarketType::Swap => self.submit_futures(order).await?,
        };
        Ok(OrderAck::new(order, created.order_id))
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        if self.market_type() == MarketType::Swap {
            return Err(self.unsupported("edit_order"));
        }
        let instrument = self.instrument(symbol).await?;
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let body = edit_params(&instrument, id, quantity, price)?;
        let path = "/api/v1/hf/orders/alter";
        let changed: Changed = self.api.post(Host::Spot, path, &body).await?;
        let client_id = changed.client_oid.or_else(|| match id {
            OrderId::Client(id) => Some(id.clone()),
            OrderId::Exchange(_) => None,
        });
        EditAck::replaced(NAME, changed.new_order_id, client_id)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let (path, stop_path) = cancel_paths(self.market_type(), &instrument.native, id);
        let native = &instrument.native;
        let Some(stop_path) = stop_path else {
            return self.cancel_first(native, id, &path).await;
        };
        // Trigger orders are a list of their own, and HTTP alone cancels them.
        match self.cancel_first(native, id, &path).await {
            Err(error) if error.kind() == ErrorKind::OrderNotFound => {
                self.cancel_at(&stop_path).await
            }
            answer => answer,
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let native = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        if self.market_type() == MarketType::Swap {
            // Open orders are cancelled one contract at a time.
            let symbols: BTreeSet<String> = match &native {
                Some(native) => BTreeSet::from([native.clone()]),
                None => {
                    let path = "/api/v1/orders?status=active";
                    let open: Vec<Value> = self.all_pages(path, PAGE).await?;
                    open.iter()
                        .filter_map(|row| row["symbol"].as_str().map(str::to_owned))
                        .collect()
                }
            };
            for symbol in symbols {
                let path = format!("/api/v3/orders?symbol={symbol}");
                self.api.delete::<Value>(Host::Futures, &path).await?;
            }
            let path = match &native {
                Some(native) => format!("/api/v1/stopOrders?symbol={native}"),
                None => "/api/v1/stopOrders".to_owned(),
            };
            self.api.delete::<Value>(Host::Futures, &path).await?;
            return Ok(());
        }
        let stops = match &native {
            Some(native) => {
                let path = format!("/api/v1/hf/orders?symbol={native}");
                self.api.delete::<Value>(Host::Spot, &path).await?;
                format!("/api/v1/stop-order/cancel?symbol={native}&tradeType=TRADE")
            }
            None => {
                let path = "/api/v1/hf/orders/cancelAll";
                let answer: Value = self.api.delete(Host::Spot, path).await?;
                let failed = answer["failedSymbols"]
                    .as_array()
                    .map_or(0, std::vec::Vec::len);
                if failed > 0 {
                    return Err(ExchangeError::new(
                        ErrorKind::Exchange,
                        NAME,
                        format!(
                            "orders stayed open on {failed} symbols: {}",
                            answer["failedSymbols"]
                        ),
                    ));
                }
                "/api/v1/stop-order/cancel?tradeType=TRADE".to_owned()
            }
        };
        self.api.delete::<Value>(Host::Spot, &stops).await?;
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        match self.market_type() {
            MarketType::Spot => self.spot_order(&instrument, id).await,
            MarketType::Swap => self.futures_order(id).await,
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let native = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        let filter = native
            .as_ref()
            .map(|native| format!("symbol={native}"))
            .unwrap_or_default();
        let mut orders = Vec::new();
        if self.market_type() == MarketType::Swap {
            for path in [
                format!("/api/v1/orders?status=active&{filter}"),
                format!("/api/v1/stopOrders?{filter}"),
            ] {
                let path = path.trim_end_matches(['?', '&']);
                for row in self.all_pages::<FuturesOrder>(path, PAGE).await? {
                    orders.push(row.order(Names(&book))?);
                }
            }
            return Ok(orders);
        }
        let symbols = match native {
            Some(native) => vec![native],
            None => {
                #[derive(serde::Deserialize)]
                struct Symbols {
                    symbols: Vec<String>,
                }
                let path = "/api/v1/hf/orders/active/symbols";
                self.private::<Symbols>(path).await?.symbols
            }
        };
        for symbol in symbols {
            let path = format!("/api/v1/hf/orders/active?symbol={symbol}");
            for row in self.private::<Vec<SpotOrder>>(&path).await? {
                orders.push(row.order(Names(&book))?);
            }
        }
        let path = "/api/v1/stop-order?tradeType=TRADE";
        let path = match filter.is_empty() {
            true => path.to_owned(),
            false => format!("{path}&{filter}"),
        };
        for row in self.all_pages::<SpotStop>(&path, STOP_PAGE).await? {
            orders.push(row.order(Names(&book))?);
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
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}
