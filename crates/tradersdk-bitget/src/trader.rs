//! The exchange interface over the HTTP API and the order WebSocket.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{Access, Api, Cursor, List};
use crate::config::{coin, product, NAME, PRODUCTS};
use crate::wire::{
    Cancelled, Changed, Contract, CurrentFunding, Depth, Ids, Interest, MarginAsset, Names,
    OrderRow, Pair, PositionRow, ServerTime, Settings, SpotAsset, TickerRow, TradeRow,
};

/// Kinds of trigger orders of contracts, as their lists name them.
pub(crate) const PLAN_LISTS: [&str; 3] = ["normal_plan", "track_plan", "profit_loss"];

/// Kinds of regular orders of spot: plain ones and take profits and stops.
pub(crate) const SPOT_LISTS: [&str; 2] = ["normal", "tpsl"];

/// Codes that say the leverage has the wanted value already.
const LEVERAGE_IS_SET: [&str; 2] = ["40814", "45054"];

/// Codes that say there was nothing to cancel.
const NOTHING_TO_CANCEL: [&str; 2] = ["43004", "22001"];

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
]);

const SWAP: Capabilities = SPOT.with(&[
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
]);

/// Bitget: a classic account on spot, or on USDT and USDC perpetuals.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about Bitget:
///
/// - It talks to version 2 of the API, which serves classic accounts. A unified
///   trading account needs version 3, which this adapter does not speak.
/// - A key has a passphrase. Demo trading needs a key of its own.
/// - [`edit_order`](Exchange::edit_order) gives the order a new client id, and on
///   spot and for some orders a new exchange id too.
/// - An order with a trigger has no direction: Bitget takes it from the price at
///   the time. The adapter reads that price first and refuses a trigger on the
///   wrong side of it. What kind such an order is, it does not say later: its
///   `order_type` is `None`.
/// - Take profit and stop loss that are part of a regular order watch the last
///   price. A spot order with a trigger cannot carry them.
/// - [`set_position_mode`](Exchange::set_position_mode) changes all contracts
///   settled in the same coin.
/// - There is no history of open interest.
/// - Regular orders of spot and of USDT perpetuals are placed and cancelled over
///   a WebSocket once it is open, see
///   [`connect_orders`](Exchange::connect_orders). Over HTTP stay, also then:
///   orders with a trigger, [`edit_order`](Exchange::edit_order),
///   [`cancel_all_orders`](Exchange::cancel_all_orders), everything of USDC
///   perpetuals, a spot order with a take profit or a stop loss, and an order
///   whose exit has a price of its own. Demo trading has no such socket.
#[derive(Clone)]
pub struct BitgetTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl BitgetTrader {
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
    /// When the TLS library cannot start. [`BitgetTrader::with_config`] returns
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

    pub(crate) fn swap(&self) -> bool {
        self.market_type() == MarketType::Swap
    }

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names {
            book,
            market: self.market_type(),
        }
    }

    /// The fields that name a contract or a pair in a query.
    pub(crate) fn of(&self, instrument: &Instrument) -> String {
        match &instrument.settle {
            Some(settle) => format!(
                "productType={}&symbol={}",
                product(settle),
                instrument.native
            ),
            None => format!("symbol={}", instrument.native),
        }
    }

    /// The queries that cover an instrument, or the whole market.
    pub(crate) async fn scopes(&self, symbol: Option<&str>) -> ExchangeResult<Vec<String>> {
        Ok(match symbol {
            Some(symbol) => vec![self.of(&*self.instrument(symbol).await?)],
            None if self.swap() => PRODUCTS
                .iter()
                .map(|product| format!("productType={product}"))
                .collect(),
            None => vec![String::new()],
        })
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.swap() {
            true => Ok(()),
            false => Err(self.unsupported(call)),
        }
    }

    /// Read rows of a public endpoint.
    async fn public<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &str,
    ) -> ExchangeResult<T> {
        Ok(self.api.get(Access::Public, path, query).await?.data)
    }

    async fn ticker_row(&self, instrument: &Instrument) -> ExchangeResult<TickerRow> {
        let path = match self.swap() {
            true => "/api/v2/mix/market/ticker",
            false => "/api/v2/spot/market/tickers",
        };
        let rows: Vec<TickerRow> = self.public(path, &self.of(instrument)).await?;
        rows.into_iter()
            .next()
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
    }

    /// Margin mode and position mode of the account for a contract.
    async fn settings(&self, instrument: &Instrument) -> ExchangeResult<Settings> {
        let query = format!(
            "{}&marginCoin={}",
            self.of(instrument),
            margin_coin(instrument)
        );
        let path = "/api/v2/mix/account/account";
        Ok(self.api.get(Access::Signed, path, &query).await?.data)
    }

    pub(crate) async fn list(&self, list: &List) -> ExchangeResult<Vec<OrderRow>> {
        Ok(self.api.rows(list, usize::MAX).await?.rows)
    }

    /// Open regular orders that a scope and a filter name.
    async fn regular_rows(&self, query: String) -> ExchangeResult<Vec<OrderRow>> {
        if self.swap() {
            return self
                .list(&contract_list("/api/v2/mix/order/orders-pending", query))
                .await;
        }
        let mut rows = Vec::new();
        for kind in SPOT_LISTS {
            let joint = if query.is_empty() { "" } else { "&" };
            let list = List {
                path: "/api/v2/spot/trade/unfilled-orders",
                query: format!("{query}{joint}tpslType={kind}"),
                rows: "",
                cursor: Cursor::OfLastRow("orderId"),
                page: 100,
            };
            rows.extend(self.list(&list).await?);
        }
        Ok(rows)
    }

    /// Open trigger orders of a scope.
    async fn trigger_rows(&self, scope: &str) -> ExchangeResult<Vec<OrderRow>> {
        if !self.swap() {
            let list = List {
                path: "/api/v2/spot/trade/current-plan-order",
                query: scope.to_owned(),
                rows: "orderList",
                cursor: Cursor::Named("idLessThan"),
                page: 100,
            };
            return self.list(&list).await;
        }
        let mut rows = Vec::new();
        for kind in PLAN_LISTS {
            let query = format!("planType={kind}&{scope}");
            let list = contract_list("/api/v2/mix/order/orders-plan-pending", query);
            rows.extend(self.list(&list).await?);
        }
        Ok(rows)
    }

    /// The regular order with this id, if there is one.
    async fn regular_order(
        &self,
        instrument: &Instrument,
        id: &OrderId,
    ) -> ExchangeResult<Option<OrderRow>> {
        let (field, value) = named(id);
        let value = percent_encode(value);
        let (path, query) = match self.swap() {
            true => (
                "/api/v2/mix/order/detail",
                format!("{}&{field}={value}", self.of(instrument)),
            ),
            false => ("/api/v2/spot/trade/orderInfo", format!("{field}={value}")),
        };
        let answer = self.api.get::<Value>(Access::Signed, path, &query).await;
        let data = match answer {
            Ok(answer) => answer.data,
            Err(error) if error.kind() == ErrorKind::OrderNotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        // Spot answers with a list, contracts with the order itself.
        let row = match data {
            Value::Array(rows) => rows.into_iter().next(),
            Value::Null => None,
            row => Some(row),
        };
        row.map(|row| {
            serde_json::from_value(row)
                .map_err(|error| ExchangeError::invalid_response(NAME, format!("{path}: {error}")))
        })
        .transpose()
    }

    /// The open trigger order with this id, if there is one.
    async fn open_trigger_order(
        &self,
        instrument: &Instrument,
        id: &OrderId,
    ) -> ExchangeResult<Option<OrderRow>> {
        let (field, value) = named(id);
        let scope = self.of(instrument);
        // Contracts can be asked for one order, spot cannot.
        let scope = match self.swap() {
            true => format!("{scope}&{field}={}", percent_encode(value)),
            false => scope,
        };
        let rows = self.trigger_rows(&scope).await?;
        Ok(rows.into_iter().find(|row| row.is(id)))
    }

    /// A trigger order that is over.
    async fn ended_trigger_order(
        &self,
        instrument: &Instrument,
        id: &OrderId,
    ) -> ExchangeResult<Option<OrderRow>> {
        for list in self.trigger_history_lists(&self.of(instrument)) {
            let rows = self.list(&list).await?;
            if let Some(row) = rows.into_iter().find(|row| row.is(id)) {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    /// The trigger of an order has to be on the side of the price that Bitget
    /// will wait for, since it takes the direction from the price.
    async fn trigger_is_ahead(&self, order: &PreparedOrder) -> ExchangeResult<()> {
        let (Some(trigger), Some(rises)) = (order.trigger_price, order.trigger_rises()) else {
            return Ok(());
        };
        let row = self.ticker_row(&order.instrument).await?;
        let watched = match order.trigger_by {
            TriggerBy::Mark => row.mark(),
            _ => row.last(),
        };
        let Some(now) = watched else {
            let message = format!("no price of {} to compare with", order.instrument.symbol);
            return Err(ExchangeError::invalid_response(NAME, message));
        };
        let ahead = if rises { trigger > now } else { trigger < now };
        if ahead {
            return Ok(());
        }
        let side = if rises { "above" } else { "below" };
        let message = format!("the trigger {trigger} has to be {side} the price {now}");
        Err(ExchangeError::invalid_order(NAME, message))
    }

    async fn submit_spot(&self, order: &PreparedOrder) -> ExchangeResult<(&'static str, Value)> {
        let trigger = order.trigger_price;
        let market = order.price.is_none();
        let (size, by_value) = match order.amount {
            Amount::Base(size) => (size, false),
            Amount::Quote(size) => (size, true),
        };
        let mut body = json!({
            "symbol": order.instrument.native,
            "side": side_name(order.side),
            "orderType": if market { "market" } else { "limit" },
            "size": plain(size),
            "clientOid": order.client_order_id,
        });
        if let Some(trigger) = trigger {
            if order.take_profit.is_some() || order.stop_loss.is_some() {
                return Err(refused("a spot order with a trigger cannot carry exits"));
            }
            body["triggerPrice"] = json!(plain(trigger));
            body["triggerType"] = json!("fill_price");
            body["planType"] = json!(if by_value { "total" } else { "amount" });
            if let Some(price) = order.price {
                body["executePrice"] = json!(plain(price));
            }
            return Ok(("/api/v2/spot/trade/place-plan-order", body));
        }
        // The field of a market buy holds a value, of all others coins.
        if by_value != (market && order.side == OrderSide::Buy) {
            return Err(refused(
                "a spot market buy is sized by value, other orders in coins",
            ));
        }
        body["force"] = json!(force(order));
        if let Some(price) = order.price {
            body["price"] = json!(plain(price));
        }
        for (exit, price_field, execute_field) in [
            (
                &order.take_profit,
                "presetTakeProfitPrice",
                "executeTakeProfitPrice",
            ),
            (
                &order.stop_loss,
                "presetStopLossPrice",
                "executeStopLossPrice",
            ),
        ] {
            let Some(exit) = exit else { continue };
            body[price_field] = json!(plain(exit.trigger_price));
            if let Some(price) = exit.order_price {
                body[execute_field] = json!(plain(price));
            }
        }
        Ok(("/api/v2/spot/trade/place-order", body))
    }

    async fn submit_contract(
        &self,
        order: &PreparedOrder,
    ) -> ExchangeResult<(&'static str, Value)> {
        let instrument = &order.instrument;
        let Amount::Base(size) = order.amount else {
            return Err(refused("contracts are sized in coins"));
        };
        // The order has to name the margin mode of the account.
        let settings = self.settings(instrument).await?;
        let hedged = settings.position_mode()? == PositionMode::Hedge;
        if hedged && order.position_side.is_none() {
            return Err(refused(
                "the account holds a long and a short: name the position side",
            ));
        }
        let margin_coin = margin_coin(instrument);
        let mut body = json!({
            "symbol": instrument.native,
            "productType": product(margin_coin),
            "marginMode": settings.margin_mode()?,
            "marginCoin": margin_coin,
            "size": plain(size),
            "orderType": if order.price.is_none() { "market" } else { "limit" },
            "clientOid": order.client_order_id,
        });
        if let Some(price) = order.price {
            body["price"] = json!(plain(price));
        }
        let trigger = order.trigger_price;
        let closes = order.position_side.is_some() && order.closes_position();
        if order.position_side.is_some() {
            body["tradeSide"] = json!(if closes { "close" } else { "open" });
        }
        match order.position_side {
            // With a long and a short, the side is the side of the position and
            // the trade side says whether it is opened or closed.
            Some(position) if hedged => {
                body["side"] = json!(match position {
                    PositionSide::Long => "buy",
                    PositionSide::Short => "sell",
                });
            }
            // With one position the side is that of the order, the trade side is
            // ignored, and only reduce only keeps a close from opening.
            _ => {
                body["side"] = json!(side_name(order.side));
                body["reduceOnly"] =
                    json!(match (order.reduce_only || closes, trigger.is_some()) {
                        (true, false) => "YES",
                        (false, false) => "NO",
                        (true, true) => "yes",
                        (false, true) => "no",
                    });
            }
        }
        if let Some(trigger) = trigger {
            body["planType"] = json!("normal_plan");
            body["triggerPrice"] = json!(plain(trigger));
            body["triggerType"] = json!(trigger_name(order.trigger_by));
        } else {
            body["force"] = json!(force(order));
        }
        for (exit, attached, planned) in [
            (&order.take_profit, "presetStopSurplus", "stopSurplus"),
            (&order.stop_loss, "presetStopLoss", "stopLoss"),
        ] {
            let Some(exit) = exit else { continue };
            let (price_field, execute_field) = match trigger {
                Some(_) => {
                    body[format!("{planned}TriggerType")] = json!(trigger_name(exit.trigger_by));
                    (
                        format!("{planned}TriggerPrice"),
                        format!("{planned}ExecutePrice"),
                    )
                }
                None => (
                    format!("{attached}Price"),
                    format!("{attached}ExecutePrice"),
                ),
            };
            body[price_field] = json!(plain(exit.trigger_price));
            if let Some(price) = exit.order_price {
                body[execute_field] = json!(plain(price));
            }
        }
        let path = match trigger {
            Some(_) => "/api/v2/mix/order/place-plan-order",
            None => "/api/v2/mix/order/place-order",
        };
        Ok((path, body))
    }

    /// Send a request that cancels several orders.
    async fn cancel_these(&self, path: &str, body: &Value) -> ExchangeResult<()> {
        let answer = self.api.post::<Option<Cancelled>>(path, body).await;
        let cancelled = match answer {
            Ok(answer) => answer.data.unwrap_or_default(),
            Err(error) if nothing_to_cancel(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        match cancelled.failure_list.unwrap_or_default().first() {
            None => Ok(()),
            Some(failure) => {
                let code = failure.error_code.as_deref().unwrap_or_default();
                Err(crate::api::refusal(code, &failure.error_msg))
            }
        }
    }

    async fn cancel_all_contract(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        for scope in self.scopes(symbol).await? {
            let (product, native) = read_scope(&scope);
            let mut body = json!({ "productType": product, "marginCoin": coin(product) });
            let path = match native {
                Some(native) => {
                    body["symbol"] = json!(native);
                    "/api/v2/mix/order/batch-cancel-orders"
                }
                None => "/api/v2/mix/order/cancel-all-orders",
            };
            self.cancel_these(path, &body).await?;
            // Trigger orders are cancelled a kind at a time.
            let mut kinds: Vec<String> = Vec::new();
            for row in self.trigger_rows(&scope).await? {
                let kind = row.plan_type.clone().unwrap_or("normal_plan".to_owned());
                if !kinds.contains(&kind) {
                    kinds.push(kind);
                }
            }
            for kind in kinds {
                body["planType"] = json!(kind);
                self.cancel_these("/api/v2/mix/order/cancel-plan-order", &body)
                    .await?;
            }
        }
        Ok(())
    }

    async fn cancel_all_spot(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let scope = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        let query = scope
            .as_ref()
            .map_or_else(String::new, |native| format!("symbol={native}"));
        let open = self.regular_rows(query).await?;
        // A take profit or a stop is cancelled by its id, the others by pair.
        let (exits, plain_orders): (Vec<_>, Vec<_>) = open
            .into_iter()
            .partition(|row| row.plan_type.is_some() || row.is_exit());
        let mut pairs: Vec<String> = scope.clone().into_iter().collect();
        for row in plain_orders {
            if !pairs.contains(&row.symbol) {
                pairs.push(row.symbol);
            }
        }
        for pair in pairs {
            let body = json!({ "symbol": pair });
            let path = "/api/v2/spot/trade/cancel-symbol-order";
            match self.api.post::<Value>(path, &body).await {
                Err(error) if !nothing_to_cancel(&error) => return Err(error),
                _ => {}
            }
        }
        for row in exits {
            let body = json!({ "tpslType": "tpsl", "symbol": row.symbol, "orderId": row.order_id });
            self.api
                .post::<Value>("/api/v2/spot/trade/cancel-order", &body)
                .await?;
        }
        let mut body = json!({});
        if let Some(native) = scope {
            body["symbolList"] = json!([native]);
        }
        self.cancel_these("/api/v2/spot/trade/batch-cancel-plan-order", &body)
            .await
    }
}

/// A list of orders of contracts.
pub(crate) fn contract_list(path: &'static str, query: String) -> List {
    List {
        path,
        query,
        rows: "entrustedList",
        cursor: Cursor::Named("endId"),
        page: 100,
    }
}

/// The product type and the symbol in a scope of contracts.
fn read_scope(scope: &str) -> (&str, Option<&str>) {
    let mut product = "";
    let mut symbol = None;
    for (name, value) in scope.split('&').filter_map(|part| part.split_once('=')) {
        match name {
            "productType" => product = value,
            "symbol" => symbol = Some(value),
            _ => {}
        }
    }
    (product, symbol)
}

/// The coin that margin of a contract is held in.
fn margin_coin(instrument: &Instrument) -> &str {
    instrument.settle.as_deref().unwrap_or(&instrument.quote)
}

fn side_name(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    }
}

fn force(order: &PreparedOrder) -> &'static str {
    match order.time_in_force {
        _ if order.price.is_none() => "gtc",
        TimeInForce::GTC => "gtc",
        TimeInForce::IOC => "ioc",
        TimeInForce::FOK => "fok",
        TimeInForce::GTX | TimeInForce::PostOnly => "post_only",
    }
}

fn trigger_name(trigger: TriggerBy) -> &'static str {
    match trigger {
        TriggerBy::Mark => "mark_price",
        TriggerBy::Last | TriggerBy::Index => "fill_price",
    }
}

fn refused(message: &str) -> ExchangeError {
    ExchangeError::invalid_order(NAME, message)
}

fn nothing_to_cancel(error: &ExchangeError) -> bool {
    error
        .code()
        .is_some_and(|code| NOTHING_TO_CANCEL.contains(&code))
}

/// The field that names an order, and its value.
pub(crate) fn named(id: &OrderId) -> (&'static str, &str) {
    let field = match id {
        OrderId::Exchange(_) => "orderId",
        OrderId::Client(_) => "clientOid",
    };
    (field, id.as_str())
}

/// What the adapter cannot send, it refuses before anything is sent.
fn check(order: &PreparedOrder, swap: bool) -> ExchangeResult<()> {
    if order.order_type == OrderType::TrailingStop {
        return Err(refused("trailing stops are not supported"));
    }
    if order.trigger_price.is_some() {
        if order.price.is_some() && order.time_in_force != TimeInForce::GTC {
            return Err(refused("an order with a trigger lives until cancelled"));
        }
        if order.trigger_by == TriggerBy::Index || (!swap && order.trigger_by != TriggerBy::Last) {
            return Err(refused("this trigger cannot watch that price"));
        }
    }
    for exit in [&order.take_profit, &order.stop_loss].into_iter().flatten() {
        // A regular order has no field for the price its exits watch.
        let watched = match order.trigger_price {
            Some(_) if swap => exit.trigger_by != TriggerBy::Index,
            _ => exit.trigger_by == TriggerBy::Last,
        };
        if !watched {
            return Err(refused("the exits of this order watch the last price only"));
        }
    }
    Ok(())
}

#[async_trait]
impl Exchange for BitgetTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.config().market_type
    }

    fn capabilities(&self) -> Capabilities {
        let listed = match self.market_type() {
            MarketType::Spot => SPOT,
            MarketType::Swap => SWAP,
        };
        // Demo trading has no order WebSocket.
        match self.api.config().testnet {
            true => listed,
            false => listed.with(&[Capability::ConnectOrders]),
        }
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        match self.api.config().testnet {
            true => Err(self.unsupported("connect_orders")),
            false => self.api.orders().open().await,
        }
    }

    fn order_rules(&self) -> OrderRules {
        let swap = self.swap();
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
                true => &[TriggerBy::Last, TriggerBy::Mark],
                false => &[TriggerBy::Last],
            },
            spot_market_buy: MarketUnit::Quote,
            spot_market_sell: MarketUnit::Base,
            reduce_only: swap,
            position_side: swap,
            attached_exits: true,
            // Bitget names no shape, only that 50 characters are too many for
            // some endpoints.
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 36)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let mut lists: Vec<(Option<&str>, Vec<Value>)> = Vec::new();
        if self.swap() {
            for product in PRODUCTS {
                let query = format!("productType={product}");
                let rows = self.public("/api/v2/mix/market/contracts", &query).await?;
                lists.push((Some(product), rows));
            }
        } else {
            let rows = self.public("/api/v2/spot/public/symbols", "").await?;
            lists.push((None, rows));
        }
        let mut instruments = Vec::new();
        for (product, rows) in lists {
            for row in rows {
                let name = row["symbol"].as_str().unwrap_or("?").to_owned();
                let unreadable = |error: serde_json::Error| {
                    ExchangeError::invalid_response(NAME, error.to_string())
                };
                // One listing in a new shape must not take the others away.
                let read = match product {
                    Some(product) => serde_json::from_value::<Contract>(row)
                        .map_err(unreadable)
                        .and_then(|row| {
                            row.is_covered()
                                .then(|| row.instrument(product))
                                .transpose()
                        }),
                    None => serde_json::from_value::<Pair>(row)
                        .map_err(unreadable)
                        .and_then(|row| row.instrument().map(Some)),
                };
                match read {
                    Ok(instrument) => instruments.extend(instrument),
                    Err(error) => tracing::warn!("bitget: {name} is left out: {error}"),
                }
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let time: ServerTime = self.public("/api/v2/public/time", "").await?;
        Ok(time.server_time)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
        Ok(row.ticker(instrument.symbol.clone()))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let scope = self.of(&instrument);
        let depth = depth.max(1);
        let (path, query) = if self.swap() {
            // Only these depths exist.
            let limit = match depth {
                1 => "1",
                2..=5 => "5",
                6..=15 => "15",
                16..=50 => "50",
                _ => "max",
            };
            let query = format!("{scope}&precision=scale0&limit={limit}");
            ("/api/v2/mix/market/merge-depth", query)
        } else {
            let query = format!("{scope}&type=step0&limit={}", depth.min(150));
            ("/api/v2/spot/market/orderbook", query)
        };
        let book: Depth = self.public(path, &query).await?;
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
        let (path, most) = match self.swap() {
            true => ("/api/v2/mix/market/fills", 100),
            false => ("/api/v2/spot/market/fills", 500),
        };
        let query = format!("{}&limit={}", self.of(&instrument), limit.min(most));
        let rows: Vec<TradeRow> = self.public(path, &query).await?;
        let mut trades = rows
            .into_iter()
            .rev()
            .map(|row| row.trade(instrument.symbol.clone()))
            .collect::<ExchangeResult<Vec<_>>>()?;
        trades.sort_by_key(|trade| trade.ts_us);
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let path = "/api/v2/mix/market/current-fund-rate";
        let rows: Vec<CurrentFunding> = self.public(path, &self.of(&instrument)).await?;
        match rows.into_iter().next() {
            Some(row) => Ok(row.rate(instrument.symbol.clone())),
            None => Err(ExchangeError::invalid_response(
                NAME,
                format!("no funding rate for {symbol}"),
            )),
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
        let path = "/api/v2/mix/market/open-interest";
        let interest: Interest = self.public(path, &self.of(&instrument)).await?;
        interest.open_interest(instrument.symbol.clone())
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let assets = if self.swap() {
            let path = "/api/v2/mix/account/accounts";
            let mut assets: Vec<AssetBalance> = Vec::new();
            for product in PRODUCTS {
                let query = format!("productType={product}");
                let answer = self.api.get(Access::Signed, path, &query).await?;
                let rows: Vec<MarginAsset> = answer.data;
                for asset in rows.into_iter().map(AssetBalance::from) {
                    if !assets.iter().any(|known| known.asset == asset.asset) {
                        assets.push(asset);
                    }
                }
            }
            assets
        } else {
            let path = "/api/v2/spot/account/assets";
            let answer = self.api.get(Access::Signed, path, "").await?;
            let rows: Vec<SpotAsset> = answer.data;
            rows.into_iter().map(AssetBalance::from).collect()
        };
        Ok(Balances {
            assets,
            equity: None,
            available: None,
            currency: None,
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        let (path, scopes) = match symbol {
            Some(symbol) => {
                let instrument = self.instrument(symbol).await?;
                let query = format!(
                    "{}&marginCoin={}",
                    self.of(&instrument),
                    margin_coin(&instrument)
                );
                ("/api/v2/mix/position/single-position", vec![query])
            }
            None => {
                let queries = PRODUCTS
                    .iter()
                    .map(|product| format!("productType={product}&marginCoin={}", coin(product)))
                    .collect();
                ("/api/v2/mix/position/all-position", queries)
            }
        };
        let mut positions = Vec::new();
        for query in scopes {
            let answer = self.api.get(Access::Signed, path, &query).await?;
            let rows: Vec<PositionRow> = answer.data;
            for row in rows {
                positions.extend(row.position(self.names(&book))?);
            }
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        let settings = self.settings(&instrument).await?;
        let margin_coin = margin_coin(&instrument);
        let body = json!({
            "symbol": instrument.native,
            "productType": product(margin_coin),
            "marginCoin": margin_coin,
            "leverage": leverage.to_string(),
        });
        // With isolated margin the long and the short of a hedged account have a
        // leverage each.
        let each_side = settings.margin_mode()? == "isolated"
            && settings.position_mode()? == PositionMode::Hedge;
        let sides: &[Option<&str>] = match each_side {
            true => &[Some("long"), Some("short")],
            false => &[None],
        };
        for side in sides {
            let mut body = body.clone();
            if let Some(side) = side {
                body["holdSide"] = json!(side);
            }
            let path = "/api/v2/mix/account/set-leverage";
            match self.api.post::<Value>(path, &body).await {
                Err(error)
                    if !error
                        .code()
                        .is_some_and(|code| LEVERAGE_IS_SET.contains(&code)) =>
                {
                    return Err(error)
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let wanted = match mode {
            MarginMode::Cross => "crossed",
            MarginMode::Isolated => "isolated",
        };
        if self.settings(&instrument).await?.margin_mode()? == wanted {
            return Ok(());
        }
        let margin_coin = margin_coin(&instrument);
        let body = json!({
            "symbol": instrument.native,
            "productType": product(margin_coin),
            "marginCoin": margin_coin,
            "marginMode": wanted,
        });
        let path = "/api/v2/mix/account/set-margin-mode";
        self.api.post::<Value>(path, &body).await?;
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        let instrument = self.instrument(symbol).await?;
        self.settings(&instrument).await?.position_mode()
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        let instrument = self.instrument(symbol).await?;
        if self.settings(&instrument).await?.position_mode()? == mode {
            return Ok(());
        }
        let body = json!({
            "productType": product(margin_coin(&instrument)),
            "posMode": match mode {
                PositionMode::OneWay => "one_way_mode",
                PositionMode::Hedge => "hedge_mode",
            },
        });
        let path = "/api/v2/mix/account/set-position-mode";
        self.api.post::<Value>(path, &body).await?;
        Ok(())
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        check(order, self.swap())?;
        self.trigger_is_ahead(order).await?;
        let (path, body) = match self.swap() {
            true => self.submit_contract(order).await?,
            false => self.submit_spot(order).await?,
        };
        let answer = self.api.order::<Ids>(path, &body).await?;
        // A one-way order that only reduces can be taken without an id.
        let mut ack = OrderAck::new(order, answer.data.order_id.unwrap_or_default());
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
        let quantity = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        if quantity.is_none() && price.is_none() {
            return Err(refused("a change needs a new size or a new price"));
        }
        if [quantity, price]
            .into_iter()
            .flatten()
            .any(|value| value <= Decimal::ZERO)
        {
            return Err(refused("the new size or price is too small"));
        }
        let book = self.instruments().await?;
        let (field, value) = named(id);
        let (row, triggered) = match self.regular_order(&instrument, id).await? {
            Some(row) => (row, false),
            None => match self.open_trigger_order(&instrument, id).await? {
                Some(row) => (row, true),
                None => return Err(no_order(symbol, id)),
            },
        };
        let current = row.order(self.names(&book))?;
        if current.status.is_final() {
            return Err(refused("the order is over"));
        }
        if price.is_some() && current.price.is_none() {
            return Err(refused("a market order has no price to change"));
        }
        let size = quantity.or(current.quantity);
        let limit = price.or(current.price);
        let mut body = json!({ field: value });
        let new_id = uuid::Uuid::new_v4().simple().to_string();
        let path = match (self.swap(), triggered) {
            (true, false) => {
                let (Some(size), Some(limit)) = (size, limit) else {
                    return Err(refused("only a limit order can be changed"));
                };
                body["symbol"] = json!(instrument.native);
                body["productType"] = json!(product(margin_coin(&instrument)));
                body["newClientOid"] = json!(new_id);
                body["newSize"] = json!(plain(size));
                body["newPrice"] = json!(plain(limit));
                "/api/v2/mix/order/modify-order"
            }
            (true, true) => {
                body["productType"] = json!(product(margin_coin(&instrument)));
                if let Some(size) = quantity {
                    body["newSize"] = json!(plain(size));
                }
                if let Some(price) = price {
                    body["newPrice"] = json!(plain(price));
                }
                "/api/v2/mix/order/modify-plan-order"
            }
            (false, false) => {
                let (Some(size), Some(limit)) = (size, limit) else {
                    return Err(refused("only a limit order can be changed"));
                };
                body["symbol"] = json!(instrument.native);
                body["newClientOid"] = json!(new_id);
                // What is left of the order is replaced.
                let size = quantity.unwrap_or(size - current.filled);
                body["size"] = json!(plain(size));
                body["price"] = json!(plain(limit));
                "/api/v2/spot/trade/cancel-replace-order"
            }
            (false, true) => {
                let (Some(size), Some(trigger)) = (
                    quantity.or(current.quantity).or(current.quote_quantity),
                    current.trigger_price,
                ) else {
                    return Err(ExchangeError::invalid_response(
                        NAME,
                        "the order has no size or trigger",
                    ));
                };
                body["triggerPrice"] = json!(plain(trigger));
                body["size"] = json!(plain(size));
                body["orderType"] = json!(if limit.is_some() { "limit" } else { "market" });
                if let Some(limit) = limit {
                    body["executePrice"] = json!(plain(limit));
                }
                "/api/v2/spot/trade/modify-plan-order"
            }
        };
        let answer = self.api.post::<Changed>(path, &body).await?;
        let changed = answer.data;
        if path.ends_with("cancel-replace-order") && changed.success != "success" {
            let message = changed.msg.unwrap_or_else(|| "not replaced".to_owned());
            return Err(ExchangeError::new(ErrorKind::Exchange, NAME, message));
        }
        let (order_id, client_id) = (changed.order_id, changed.client_oid);
        let ack = match triggered {
            true => EditAck::kept(NAME, id, order_id, client_id),
            false => EditAck::replaced(NAME, order_id, client_id.or(Some(new_id))),
        };
        Ok(ack?.at(answer.time_us))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let (field, value) = named(id);
        let mut body = json!({ "symbol": instrument.native, field: value });
        let path = if self.swap() {
            body["productType"] = json!(product(margin_coin(&instrument)));
            body["marginCoin"] = json!(margin_coin(&instrument));
            "/api/v2/mix/order/cancel-order"
        } else {
            "/api/v2/spot/trade/cancel-order"
        };
        let missed = match self.api.order::<Value>(path, &body).await {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == ErrorKind::OrderNotFound => error,
            Err(error) => return Err(error),
        };
        // It may be an order with a trigger, which is cancelled elsewhere.
        let Some(row) = self.open_trigger_order(&instrument, id).await? else {
            return Err(missed);
        };
        if !self.swap() {
            let body = json!({ field: value });
            let path = "/api/v2/spot/trade/cancel-plan-order";
            self.api.post::<Value>(path, &body).await?;
            return Ok(());
        }
        let body = json!({
            "symbol": instrument.native,
            "productType": product(margin_coin(&instrument)),
            "marginCoin": margin_coin(&instrument),
            "planType": row.plan_type.as_deref().unwrap_or("normal_plan"),
            "orderIdList": [{ field: value }],
        });
        self.cancel_these("/api/v2/mix/order/cancel-plan-order", &body)
            .await
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        match self.swap() {
            true => self.cancel_all_contract(symbol).await,
            false => self.cancel_all_spot(symbol).await,
        }
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        let mut row = self.regular_order(&instrument, id).await?;
        if row.is_none() {
            row = self.open_trigger_order(&instrument, id).await?;
        }
        if row.is_none() {
            row = self.ended_trigger_order(&instrument, id).await?;
        }
        match row {
            Some(row) => row.order(self.names(&book)),
            None => Err(no_order(symbol, id)),
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let mut orders = Vec::new();
        for scope in self.scopes(symbol).await? {
            let mut rows = self.regular_rows(scope.clone()).await?;
            rows.extend(self.trigger_rows(&scope).await?);
            for row in rows {
                if !row.status().is_final() {
                    orders.push(row.order(self.names(&book))?);
                }
            }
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

fn no_order(symbol: &str, id: &OrderId) -> ExchangeError {
    let message = format!("no order {} on {symbol}", id.as_str());
    ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
}
