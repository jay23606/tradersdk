//! The WhiteBIT client.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::Mode;
use tradersdk_core::num::{self, plain};
use tradersdk_core::utils::timestamp_us;

use crate::account::Feed;
use crate::api::Api;
use crate::config::NAME;
use crate::history::keyed;
use crate::orders::refused;
use crate::wire::{
    collateral_balances, is_of, spot_balances, CollateralRow, CollateralSummary, Depth, FutureRow,
    Listing, MarketRow, Names, OrderRow, PositionRow, ServerTime, SpotBalance, TickerRow, TradeRow,
};

const OPEN_PAGE: usize = 100;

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
    Capability::PositionMode,
]);

/// A client for WhiteBIT spot or USDT-margined perpetuals.
///
/// What is special about the exchange:
///
/// - There is no test network.
/// - Leverage is one value for the whole account and margin is always cross,
///   so neither can be set per symbol. The position mode is account-wide too:
///   setting it for one symbol sets it for all.
/// - A stop order names no direction. The engine takes it from the side of the
///   market the trigger is on, so a trigger on the unexpected side waits for
///   the price to come back to it and is not refused.
/// - A changed order gets a new order id and keeps its client id.
/// - A client id is unique only among the open orders of a market.
/// - A spot stop-market buy sized in the base coin exists only on the order
///   connection, and fails while that is down.
#[derive(Clone)]
pub struct WhitebitTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

/// One order request, for both ways of sending it.
struct Command {
    method: &'static str,
    /// `None` when only the order connection takes it.
    path: Option<&'static str>,
    /// Parameters with the names the order connection uses.
    params: Map<String, Value>,
}

impl Command {
    /// REST spells some names in camel case.
    fn rest_params(&self) -> Map<String, Value> {
        self.params
            .iter()
            .map(|(name, value)| {
                let name = match name.as_str() {
                    "client_order_id" => "clientOrderId",
                    "order_id" => "orderId",
                    "post_only" => "postOnly",
                    "reduce_only" => "reduceOnly",
                    "position_side" => "positionSide",
                    other => other,
                };
                (name.to_string(), value.clone())
            })
            .collect()
    }
}

fn params(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        _ => Map::new(),
    }
}

fn new_order(order: &PreparedOrder) -> ExchangeResult<Command> {
    let swap = order.instrument.market_type == MarketType::Swap;
    let buy = order.side == OrderSide::Buy;
    let (size, in_money) = match order.amount {
        Amount::Base(size) => (size, false),
        Amount::Quote(size) => (size, true),
    };
    let limit = order.price.is_some();
    let stop = order.trigger_price.is_some();
    let (method, path) = match (swap, limit, stop) {
        (true, true, false) => (
            "collateral_order_limit_place",
            Some("/api/v4/order/collateral/limit"),
        ),
        (true, false, false) => (
            "collateral_order_market_place",
            Some("/api/v4/order/collateral/market"),
        ),
        (true, true, true) => (
            "collateral_order_stop_limit_place",
            Some("/api/v4/order/collateral/stop-limit"),
        ),
        (true, false, true) => (
            "collateral_order_stop_market_place",
            Some("/api/v4/order/collateral/trigger-market"),
        ),
        (false, true, false) => ("order_limit_place", Some("/api/v4/order/new")),
        (false, true, true) => ("order_stop_limit_place", Some("/api/v4/order/stop_limit")),
        // A buy is sized in money by the plain market methods.
        (false, false, false) if buy && !in_money => (
            "order_market_stock_place",
            Some("/api/v4/order/stock_market"),
        ),
        (false, false, false) => ("order_market_place", Some("/api/v4/order/market")),
        (false, false, true) if buy && !in_money => ("order_stop_market_stock_place", None),
        (false, false, true) => ("order_stop_market_place", Some("/api/v4/order/stop_market")),
    };
    let mut params = params(json!({
        "market": order.instrument.native,
        "side": match order.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        },
        "amount": plain(size),
    }));
    let mut set = |name: &str, value: Value| {
        params.insert(name.to_string(), value);
    };
    if let Some(id) = &order.client_order_id {
        set("client_order_id", json!(id));
    }
    if let Some(price) = order.price {
        set("price", json!(plain(price)));
        match order.time_in_force {
            TimeInForce::GTC => {}
            TimeInForce::IOC if !stop => set("ioc", json!(true)),
            TimeInForce::PostOnly | TimeInForce::GTX if !stop => set("post_only", json!(true)),
            other => {
                let message = format!("{other:?} is not offered for this order");
                return Err(ExchangeError::invalid_order(NAME, message));
            }
        }
    }
    if let Some(price) = order.trigger_price {
        set("activation_price", json!(plain(price)));
    }
    if swap {
        if order.reduce_only {
            set("reduce_only", json!(true));
        }
        if let Some(side) = order.position_side {
            set(
                "position_side",
                json!(match side {
                    PositionSide::Long => "LONG",
                    PositionSide::Short => "SHORT",
                }),
            );
        }
    }
    Ok(Command {
        method,
        path,
        params,
    })
}

/// The market and the id that name an existing order.
fn named(market: &str, id: &OrderId) -> ExchangeResult<Map<String, Value>> {
    let (name, value) = match id {
        OrderId::Exchange(id) => {
            let number: u64 = id.parse().map_err(|_| {
                let message = format!("no order {id}: WhiteBIT order ids are numbers");
                ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
            })?;
            ("order_id", json!(number))
        }
        OrderId::Client(id) => ("client_order_id", json!(id)),
    };
    Ok(params(json!({ "market": market, name: value })))
}

fn answer<T: DeserializeOwned>(text: &str) -> ExchangeResult<T> {
    let invalid =
        |error: serde_json::Error| ExchangeError::invalid_response(NAME, error.to_string());
    let mut message: Value = serde_json::from_str(text).map_err(invalid)?;
    if let Some(error) = refused(&message) {
        return Err(error);
    }
    serde_json::from_value(message["result"].take()).map_err(invalid)
}

/// The id of the order in an answer to a placement or a change.
fn answered_id(order: &Value) -> ExchangeResult<String> {
    let id = order.get("id").or_else(|| order.get("orderId"));
    match id {
        Some(Value::Number(id)) => Ok(id.to_string()),
        Some(Value::String(id)) if !id.is_empty() => Ok(id.clone()),
        _ => Err(ExchangeError::new(
            ErrorKind::OutcomeUnknown,
            NAME,
            "the answer names no order",
        )),
    }
}

impl WhitebitTrader {
    /// Make a client. Credentials are needed only for private calls.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names { book }
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    /// What the order connection lets an order be cancelled with here.
    fn cancel_type(&self) -> &'static str {
        match self.market_type() {
            MarketType::Spot => "spot",
            MarketType::Swap => "futures",
        }
    }

    /// Send over the order connection. `None` when it is not open.
    async fn over_socket<T: DeserializeOwned + Send>(
        &self,
        method: &'static str,
        params: &Map<String, Value>,
    ) -> Option<ExchangeResult<T>> {
        let session = self.api.session();
        let params = Value::Object(params.clone());
        self.api
            .orders()
            .call(
                move |id| {
                    let request = json!({
                        "id": session.number(id),
                        "method": method,
                        "params": [params],
                    });
                    Ok(request.to_string())
                },
                answer::<T>,
            )
            .await
    }

    async fn send(&self, command: Command) -> ExchangeResult<Value> {
        if let Some(answer) = self.over_socket(command.method, &command.params).await {
            return answer;
        }
        match command.path {
            Some(path) => {
                let params = command.rest_params();
                self.api.rest().private(Mode::Write, path, &params).await
            }
            None => Err(ExchangeError::new(
                ErrorKind::Unavailable,
                NAME,
                "this order is taken only over the order connection, which is not open",
            )),
        }
    }

    async fn ticker_row(&self, instrument: &Instrument) -> ExchangeResult<TickerRow> {
        let path = format!("/api/v1/public/ticker?market={}", instrument.native);
        self.api.rest().public(&path, 10).await
    }

    async fn future_row(&self, instrument: &Instrument) -> ExchangeResult<FutureRow> {
        let rows: Vec<FutureRow> = self.api.rest().public("/api/v4/public/futures", 10).await?;
        rows.into_iter()
            .find(|row| row.ticker_id == instrument.native)
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
    }

    /// Open orders that match the filter, all pages of them.
    async fn open_rows(&self, filter: Map<String, Value>) -> ExchangeResult<Vec<OrderRow>> {
        let mut params = filter;
        let mut found = Vec::new();
        let mut seen = HashSet::new();
        let mut offset = 0;
        loop {
            params.insert("offset".into(), offset.into());
            params.insert("limit".into(), OPEN_PAGE.into());
            let answer: Value = self
                .api
                .rest()
                .private(Mode::Read, "/api/v4/orders", &params)
                .await?;
            let rows = keyed::<OrderRow>(answer)?;
            let full = rows.len() >= OPEN_PAGE;
            let before = found.len();
            for (_, row) in rows {
                if seen.insert(row.id.clone()) {
                    found.push(row);
                }
            }
            if !full || found.len() == before {
                return Ok(found);
            }
            offset += OPEN_PAGE;
        }
    }

    async fn hedge_mode(&self) -> ExchangeResult<bool> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct HedgeMode {
            hedge_mode: bool,
        }
        let answer: HedgeMode = self
            .api
            .rest()
            .private(
                Mode::Read,
                "/api/v4/collateral-account/hedge-mode",
                &Map::new(),
            )
            .await?;
        Ok(answer.hedge_mode)
    }
}

#[async_trait]
impl Exchange for WhitebitTrader {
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
            ],
            time_in_force: &[TimeInForce::GTC, TimeInForce::IOC, TimeInForce::PostOnly],
            // WhiteBIT documents no choice of the price that triggers.
            trigger_by: &[TriggerBy::Last],
            spot_market_buy: MarketUnit::Either,
            spot_market_sell: MarketUnit::Base,
            reduce_only: swap,
            position_side: swap,
            attached_exits: false,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 32)),
            leverage: &[],
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let rows: Vec<Value> = self.api.rest().public("/api/v4/public/markets", 10).await?;
        let now = timestamp_us();
        let mut instruments = Vec::new();
        for row in rows {
            let name = row["name"].as_str().unwrap_or("?").to_owned();
            match serde_json::from_value::<MarketRow>(row) {
                Ok(row) => instruments.extend(row.instrument(self.market_type(), now)),
                Err(error) => tracing::warn!("whitebit: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let time: ServerTime = self.api.rest().public("/api/v4/public/time", 1).await?;
        Ok(time.time)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
        let contract = match self.market_type() {
            MarketType::Swap => Some(self.future_row(&instrument).await?),
            MarketType::Spot => None,
        };
        Ok(row.ticker(instrument.symbol.clone(), contract.as_ref()))
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
        Ok(row.ticker(instrument.symbol.clone(), None))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let path = format!(
            "/api/v4/public/orderbook/{}?limit={}",
            instrument.native,
            depth.clamp(1, 100)
        );
        let book: Depth = self.api.rest().public(&path, 17).await?;
        Ok(book.book(instrument.symbol.clone()))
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
        let path = format!("/api/v4/public/trades/{}", instrument.native);
        let mut rows: Vec<TradeRow> = self.api.rest().public(&path, 5).await?;
        // Newest first in the answer.
        rows.truncate(limit as usize);
        rows.into_iter()
            .rev()
            .map(|row| row.trade(instrument.symbol.clone()))
            .collect()
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let row = self.future_row(&instrument).await?;
        row.funding(instrument.symbol.clone())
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
        let row = self.future_row(&instrument).await?;
        row.open_interest(instrument.symbol.clone())
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let none = Map::new();
        let rest = self.api.rest();
        match self.market_type() {
            MarketType::Spot => {
                let rows: BTreeMap<String, SpotBalance> = rest
                    .private(Mode::Read, "/api/v4/trade-account/balance", &none)
                    .await?;
                Ok(spot_balances(rows))
            }
            MarketType::Swap => {
                let rows: Vec<CollateralRow> = rest
                    .private(
                        Mode::Read,
                        "/api/v4/collateral-account/balance-summary",
                        &none,
                    )
                    .await?;
                let summary: CollateralSummary = rest
                    .private(Mode::Read, "/api/v4/collateral-account/summary", &none)
                    .await?;
                Ok(collateral_balances(rows, summary))
            }
        }
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        let mut filter = Map::new();
        if let Some(symbol) = symbol {
            let native = self.instrument(symbol).await?.native.clone();
            filter.insert("market".into(), native.into());
        }
        let rows: Vec<PositionRow> = self
            .api
            .rest()
            .private(
                Mode::Read,
                "/api/v4/collateral-account/positions/open",
                &filter,
            )
            .await?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        // Positions carry no leverage: there is one for the account.
        #[derive(serde::Deserialize)]
        struct Leverage {
            #[serde(default, with = "num::dec_opt")]
            leverage: Option<Decimal>,
        }
        let account: Leverage = self
            .api
            .rest()
            .private(
                Mode::Read,
                "/api/v4/collateral-account/summary",
                &Map::new(),
            )
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.position(self.names(&book), account.leverage))
            .collect())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        Ok(match self.hedge_mode().await? {
            true => PositionMode::Hedge,
            false => PositionMode::OneWay,
        })
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        let hedged = mode == PositionMode::Hedge;
        if self.hedge_mode().await? == hedged {
            return Ok(());
        }
        let body = params(json!({ "hedgeMode": hedged }));
        self.api
            .rest()
            .private::<Value>(
                Mode::Write,
                "/api/v4/collateral-account/hedge-mode/update",
                &body,
            )
            .await?;
        Ok(())
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let book = self.instruments().await?;
        let answer = self.send(new_order(order)?).await?;
        let mut ack = OrderAck::new(order, answered_id(&answer)?);
        // The rest of the answer is welcome, but the order is taken without it.
        let shown = serde_json::from_value::<OrderRow>(answer)
            .ok()
            .and_then(|row| {
                row.order(
                    self.names(&book),
                    Some(&order.instrument.native),
                    Listing::Open,
                )
                .ok()
            });
        if let Some(shown) = shown {
            ack.status = shown.status;
            ack.filled = Some(shown.filled);
            ack.avg_price = shown.avg_price;
            ack.ts_us = shown.updated_us;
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
        let mut params = named(&instrument.native, id)?;
        for (field, value) in [
            ("amount", quantity.map(|size| instrument.round_qty(size))),
            ("price", price.map(|price| instrument.nearest_price(price))),
        ] {
            let Some(value) = value else { continue };
            if value <= Decimal::ZERO {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                return Err(ExchangeError::invalid_order(NAME, message));
            }
            params.insert(field.to_string(), plain(value).into());
        }
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let answer = self
            .send(Command {
                method: "order_modify",
                path: Some("/api/v4/order/modify"),
                params,
            })
            .await?;
        let client = answer
            .get("client_order_id")
            .or_else(|| answer.get("clientOrderId"))
            .and_then(Value::as_str)
            .filter(|client| !client.is_empty())
            .map(str::to_string)
            .or_else(|| match id {
                OrderId::Client(client) => Some(client.clone()),
                OrderId::Exchange(_) => None,
            });
        let ack = EditAck::replaced(NAME, Some(answered_id(&answer)?), client)?;
        let changed = answer
            .get("mtime")
            .and_then(Value::as_f64)
            .map(|seconds| (seconds * 1_000_000.0) as i64);
        Ok(ack.at(changed))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let command = Command {
            method: "order_cancel",
            path: Some("/api/v4/order/cancel"),
            params: named(&instrument.native, id)?,
        };
        match self
            .over_socket::<Value>(command.method, &command.params)
            .await
        {
            Some(Ok(_)) => return Ok(()),
            // The connection may answer this for an order it cannot see.
            Some(Err(error)) if error.kind() != ErrorKind::OrderNotFound => return Err(error),
            _ => {}
        }
        self.api
            .rest()
            .private::<Value>(Mode::Write, "/api/v4/order/cancel", &command.rest_params())
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let mut body = params(json!({ "type": [self.cancel_type()] }));
        if let Some(symbol) = symbol {
            let native = self.instrument(symbol).await?.native.clone();
            body.insert("market".into(), native.into());
            // The order connection clears one market at a time.
            if let Some(answer) = self.over_socket::<Value>("order_cancel_all", &body).await {
                return answer.map(|_| ());
            }
        }
        self.api
            .rest()
            .private::<Value>(Mode::Write, "/api/v4/order/cancel/all", &body)
            .await?;
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let native = instrument.native.clone();
        let book = self.instruments().await?;
        let command = Command {
            method: "",
            path: None,
            params: named(&native, id)?,
        };
        let filter = command.rest_params();
        let wanted = |row: &OrderRow| match id {
            OrderId::Exchange(id) => row.id == *id,
            OrderId::Client(client) => row.client_order_id.as_ref() == Some(client),
        };
        let none_of_them = |error: &ExchangeError| error.kind() == ErrorKind::OrderNotFound;
        match self.open_rows(filter.clone()).await {
            Ok(rows) => {
                if let Some(row) = rows.into_iter().find(|row| wanted(row)) {
                    return row.order(self.names(&book), Some(&native), Listing::Open);
                }
            }
            Err(error) if none_of_them(&error) => {}
            Err(error) => return Err(error),
        }
        let answer = self
            .api
            .rest()
            .private::<Value>(Mode::Read, "/api/v4/trade-account/order/history", &filter)
            .await;
        match answer {
            Ok(answer) => {
                // A client id may have been used before: the newest one.
                let found = keyed::<OrderRow>(answer)?
                    .into_iter()
                    .map(|(_, row)| row)
                    .filter(|row| wanted(row))
                    .max_by_key(OrderRow::created_us);
                if let Some(row) = found {
                    return row.order(self.names(&book), Some(&native), Listing::Done);
                }
            }
            Err(error) if none_of_them(&error) => {}
            Err(error) => return Err(error),
        }
        let message = format!("no order {} on {symbol}", id.as_str());
        Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let mut filter = Map::new();
        let mut asked = None;
        if let Some(symbol) = symbol {
            let native = self.instrument(symbol).await?.native.clone();
            filter.insert("market".into(), native.clone().into());
            asked = Some(native);
        }
        let mut orders = Vec::new();
        for row in self.open_rows(filter).await? {
            let market = row.market.clone().or_else(|| asked.clone());
            if market
                .as_deref()
                .is_some_and(|market| !is_of(market, self.market_type()))
            {
                continue;
            }
            orders.push(row.order(self.names(&book), market.as_deref(), Listing::Open)?);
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
