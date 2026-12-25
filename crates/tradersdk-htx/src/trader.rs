//! The exchange interface over the APIs of HTX.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, OnceCell};
use tradersdk_core::exchange::*;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{refusal, Access, Api, Params};
use crate::config::NAME;
use crate::history::List;
use crate::orders::Venue;
use crate::wire::{
    ContractOrder, ContractRow, Data, DepthRow, FundingRow, IndexRow, InverseAccount,
    InversePosition, LinearAccount, LinearPosition, MarkRow, Names, OpenInterestRow, SpotAccount,
    SpotOrder, SpotSymbol, SpotWallet, Tick, TickerRow, TradeBatch,
};

/// The margin account of a coin does not exist until it is opened on the site.
const NO_COIN_ACCOUNT: [&str; 2] = ["1010", "1220"];

/// The code of a cancel of all orders that found none.
const NOTHING_TO_CANCEL: &str = "1051";

/// The code of a margin or position mode that is set already.
const ALREADY_SET: &str = "6010";

/// Most spot orders one request cancels, and most such requests in a call.
const CANCELLED_AT_ONCE: u32 = 100;
const CANCEL_ROUNDS: usize = 100;

const SPOT: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::Balances,
    Capability::ConnectOrders,
    Capability::PlaceOrder,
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
    Capability::OpenInterestHistory,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
]);

/// What the trader has to remember, because HTX asks for it with every order.
#[derive(Default)]
struct Settings {
    /// Margin mode of USDT margined contracts, cross when not named here.
    margin_modes: Mutex<HashMap<String, MarginMode>>,
    /// Leverage of coin margined contracts.
    leverage: Mutex<HashMap<String, i64>>,
    spot_account: OnceCell<String>,
}

/// HTX (Huobi): spot, or perpetual contracts margined in USDT or in the coin.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about HTX:
///
/// - There is no test network.
/// - Orders and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders).
/// - The margin mode of a USDT margined contract travels with each order:
///   [`set_margin_mode`](Exchange::set_margin_mode) is remembered by this
///   trader and its clones, not by HTX. It is cross until changed. Coin
///   margined contracts are isolated only.
/// - Coin margined contracts are always hedged: name the side of the position.
/// - Each order of a coin margined contract carries its leverage:
///   [`OrderRequest::leverage`], else the one of the account. For a USDT
///   margined contract it is a setting, and an order that names one is refused.
/// - Fills and the order history are listed for one symbol at a time.
/// - Spot orders cannot carry a take profit or a stop loss. On contracts both
///   are set off by the last price.
#[derive(Clone)]
pub struct HtxTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    settings: Arc<Settings>,
}

#[derive(Deserialize)]
struct PositionModeRow {
    position_mode: String,
}

/// An answer to a cancel: the orders it could not cancel are listed, not
/// refused as a whole.
#[derive(Deserialize)]
struct Cancelled {
    #[serde(default)]
    data: Value,
}

impl HtxTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
            settings: Arc::default(),
        })
    }

    /// Connect with an API key. An empty key or secret leaves the public calls.
    /// HTX has no test network: with `testnet` the calls fail.
    ///
    /// # Panics
    ///
    /// When the HTTP client cannot start. [`HtxTrader::with_config`] returns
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

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names { book }
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    async fn contract(&self, call: &str, symbol: &str) -> ExchangeResult<Arc<Instrument>> {
        self.contracts_only(call)?;
        self.instrument(symbol).await
    }

    fn margin_mode(&self, instrument: &Instrument) -> MarginMode {
        let modes = &self.settings.margin_modes;
        let modes = modes.lock().unwrap_or_else(PoisonError::into_inner);
        let found = modes.get(&instrument.native).copied();
        found.unwrap_or(MarginMode::Cross)
    }

    fn kept_leverage(&self, native: &str) -> Option<i64> {
        let leverage = &self.settings.leverage;
        let leverage = leverage.lock().unwrap_or_else(PoisonError::into_inner);
        leverage.get(native).copied()
    }

    fn keep_leverage(&self, native: &str, value: Option<i64>) {
        let leverage = &self.settings.leverage;
        let mut leverage = leverage.lock().unwrap_or_else(PoisonError::into_inner);
        match value {
            Some(value) => leverage.insert(native.to_owned(), value),
            None => leverage.remove(native),
        };
    }

    /// An order of a coin margined contract has to name its leverage.
    async fn inverse_leverage(&self, instrument: &Instrument) -> ExchangeResult<i64> {
        if let Some(value) = self.kept_leverage(&instrument.native) {
            return Ok(value);
        }
        let body = json!({ "contract_code": instrument.native });
        let path = "/swap-api/v1/swap_account_info";
        let answer: Data<Vec<InverseAccount>> = self.api.post_read(path, &body).await?;
        let found = answer.data.into_iter().find_map(|row| row.lever_rate);
        let Some(value) = found else {
            let message = format!(
                "no leverage of {}: name one in the order or call set_leverage",
                instrument.symbol
            );
            return Err(ExchangeError::invalid_order(NAME, message));
        };
        self.keep_leverage(&instrument.native, Some(value));
        Ok(value)
    }

    async fn spot_account(&self) -> ExchangeResult<&str> {
        let read = || async {
            let path = "/v1/account/accounts";
            let answer: Data<Vec<SpotAccount>> = self.api.get(Access::Signed, path, &[]).await?;
            let spot = answer.data.into_iter().find(|row| row.kind == "spot");
            spot.map(|row| row.id)
                .ok_or_else(|| ExchangeError::invalid_response(NAME, "no spot account"))
        };
        let id = self.settings.spot_account.get_or_try_init(read).await?;
        Ok(id)
    }

    /// Send over the order connection, or over HTTP when it is not open.
    async fn send<T: DeserializeOwned>(
        &self,
        venue: Venue,
        action: &str,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<T> {
        match self.api.socket(venue, action, body).await {
            Some(answer) => answer,
            None => self.api.post(path, body).await,
        }
    }

    async fn ticker_row(
        &self,
        instrument: &Instrument,
    ) -> ExchangeResult<(TickerRow, Option<i64>)> {
        let (path, field) = match Venue::of(instrument) {
            Venue::Spot => ("/market/detail/merged", "symbol"),
            Venue::Linear => ("/linear-swap-ex/market/detail/merged", "contract_code"),
            Venue::Inverse => ("/swap-ex/market/detail/merged", "contract_code"),
        };
        let params = [(field, instrument.native.clone())];
        let answer: Tick<TickerRow> = self.api.get(Access::Public, path, &params).await?;
        Ok((answer.tick, answer.ts))
    }

    /// The mark price of a contract, which HTX has as candles only.
    async fn mark_price(&self, instrument: &Instrument) -> ExchangeResult<Option<Decimal>> {
        let path = match Venue::of(instrument) {
            Venue::Inverse => "/index/market/history/swap_mark_price_kline",
            _ => "/index/market/history/linear_swap_mark_price_kline",
        };
        let params = [
            ("contract_code", instrument.native.clone()),
            ("period", "1min".to_owned()),
            ("size", "1".to_owned()),
        ];
        let answer: Data<Vec<MarkRow>> = self.api.get(Access::Public, path, &params).await?;
        Ok(answer.data.last().map(|row| row.close))
    }

    async fn index_price(&self, instrument: &Instrument) -> ExchangeResult<Option<Decimal>> {
        let path = match Venue::of(instrument) {
            Venue::Inverse => "/swap-api/v1/swap_index",
            _ => "/linear-swap-api/v1/swap_index",
        };
        let params = [("contract_code", instrument.native.clone())];
        let answer: Data<Vec<IndexRow>> = self.api.get(Access::Public, path, &params).await?;
        Ok(answer.data.first().map(|row| row.index_price))
    }

    async fn linear_position_mode(&self) -> ExchangeResult<PositionMode> {
        let path = "/v5/position/mode";
        let answer: Data<PositionModeRow> = self.api.get(Access::Signed, path, &[]).await?;
        match answer.data.position_mode.as_str() {
            "single_side" => Ok(PositionMode::OneWay),
            "dual_side" => Ok(PositionMode::Hedge),
            other => Err(ExchangeError::invalid_response(
                NAME,
                format!("position mode {other:?}"),
            )),
        }
    }

    async fn linear_positions(
        &self,
        native: Option<&str>,
        book: &InstrumentBook,
    ) -> ExchangeResult<Vec<Position>> {
        let params: Params = native
            .map(|native| ("contract_code", native.to_owned()))
            .into_iter()
            .collect();
        let path = "/v5/trade/position/opens";
        let answer: Data<Option<Vec<LinearPosition>>> =
            self.api.get(Access::Signed, path, &params).await?;
        let mut positions = Vec::new();
        for row in answer.data.unwrap_or_default() {
            positions.extend(row.position(self.names(book))?);
        }
        Ok(positions)
    }

    async fn inverse_positions(
        &self,
        native: Option<&str>,
        book: &InstrumentBook,
    ) -> ExchangeResult<Vec<Position>> {
        let body = match native {
            Some(native) => json!({ "contract_code": native }),
            None => json!({}),
        };
        let path = "/swap-api/v1/swap_position_info";
        let answer: Data<Vec<InversePosition>> = self.api.post_read(path, &body).await?;
        let mut positions = Vec::new();
        for row in answer.data {
            positions.extend(row.position(self.names(book))?);
        }
        Ok(positions)
    }

    async fn linear_order(
        &self,
        instrument: &Instrument,
        id: &OrderId,
    ) -> ExchangeResult<Option<ContractOrder>> {
        // An order is found under the margin mode it was placed with only.
        let first = self.margin_mode(instrument);
        let second = match first {
            MarginMode::Cross => MarginMode::Isolated,
            MarginMode::Isolated => MarginMode::Cross,
        };
        for mode in [first, second] {
            let params = [
                ("contract_code", instrument.native.clone()),
                ("margin_mode", margin_name(mode).to_owned()),
                (contract_field(id), id.as_str().to_owned()),
            ];
            let path = "/v5/trade/order";
            let answer: ExchangeResult<Data<Option<ContractOrder>>> =
                self.api.get(Access::Signed, path, &params).await;
            match answer {
                Ok(Data {
                    data: Some(row), ..
                }) => return Ok(Some(row)),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    /// The open orders of contracts of one venue.
    async fn contract_open_orders(
        &self,
        venue: Venue,
        native: Option<&str>,
        book: &InstrumentBook,
    ) -> ExchangeResult<Vec<Order>> {
        let rows = match venue {
            Venue::Inverse => self.inverse_open_rows(native).await?,
            _ => {
                let mut params: Params =
                    vec![("limit", "100".to_owned()), ("direct", "prev".to_owned())];
                params.extend(native.map(|native| ("contract_code", native.to_owned())));
                let list = List {
                    path: "/v5/trade/order/opens",
                    params,
                    body: None,
                    cursor: "id",
                    from: "from",
                };
                self.rows(list).await?
            }
        };
        let mut orders = Vec::with_capacity(rows.len());
        for row in rows {
            let row: ContractOrder = read_row(row)?;
            orders.push(row.order(self.names(book))?);
        }
        Ok(orders)
    }

    async fn inverse_open_rows(&self, native: Option<&str>) -> ExchangeResult<Vec<Value>> {
        #[derive(Deserialize)]
        struct OpenPage {
            orders: Vec<Value>,
            total_page: u32,
        }
        let mut found = Vec::new();
        let mut index = 1;
        loop {
            let mut body = json!({ "page_index": index, "page_size": 50 });
            if let Some(native) = native {
                body["contract_code"] = json!(native);
            }
            let path = "/swap-api/v1/swap_openorders";
            let answer: Data<OpenPage> = self.api.post_read(path, &body).await?;
            found.extend(answer.data.orders);
            if index >= answer.data.total_page {
                return Ok(found);
            }
            index += 1;
        }
    }

    async fn spot_open_orders(
        &self,
        native: Option<&str>,
        book: &InstrumentBook,
    ) -> ExchangeResult<Vec<Order>> {
        let mut params: Params = vec![("size", "500".to_owned()), ("direct", "next".to_owned())];
        if let Some(native) = native {
            params.push(("account-id", self.spot_account().await?.to_owned()));
            params.push(("symbol", native.to_owned()));
        }
        let list = List {
            path: "/v1/order/openOrders",
            params,
            body: None,
            cursor: "id",
            from: "from",
        };
        let mut orders = Vec::new();
        for row in self.rows(list).await? {
            let row: SpotOrder = read_row(row)?;
            orders.push(row.order(self.names(book))?);
        }
        Ok(orders)
    }

    async fn cancel_spot(&self, id: &OrderId) -> ExchangeResult<()> {
        let field = match id {
            OrderId::Exchange(_) => "order-ids",
            OrderId::Client(_) => "client-order-ids",
        };
        let body = json!({ field: [id.as_str()] });
        let path = "/v1/order/orders/batchcancel";
        let answer: Cancelled = self.send(Venue::Spot, "cancel", path, &body).await?;
        first_failure(&answer.data["failed"])
    }

    async fn cancel_contract(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<()> {
        let body = json!({
            "contract_code": instrument.native,
            contract_field(id): id.as_str(),
        });
        if Venue::of(instrument) == Venue::Inverse {
            let path = "/swap-api/v1/swap_cancel";
            let answer: Cancelled = self.send(Venue::Inverse, "cancel", path, &body).await?;
            return first_failure(&answer.data["errors"]);
        }
        let path = "/v5/trade/cancel_order";
        let _: Value = self
            .send(Venue::Linear, "cancel_order", path, &body)
            .await?;
        Ok(())
    }

    async fn cancel_all_spot(&self, native: Option<&str>) -> ExchangeResult<()> {
        let account = self.spot_account().await?.to_owned();
        let mut body = json!({ "account-id": account, "size": CANCELLED_AT_ONCE });
        if let Some(native) = native {
            body["symbol"] = json!(native);
        }
        let path = "/v1/order/orders/batchCancelOpenOrders";
        for _ in 0..CANCEL_ROUNDS {
            let answer: Cancelled = self.send(Venue::Spot, "cancelall", path, &body).await?;
            let count = |name: &str| answer.data[name].as_i64().unwrap_or(0);
            let failed = count("failed-count");
            if failed > 0 {
                let message = format!("{failed} orders were not cancelled");
                return Err(ExchangeError::new(ErrorKind::Exchange, NAME, message));
            }
            let next = &answer.data["next-id"];
            let last = next.is_null() || next.as_i64() == Some(-1);
            if last || count("success-count") == 0 {
                return Ok(());
            }
        }
        let message = "orders are left after many rounds of cancels";
        Err(ExchangeError::new(ErrorKind::Exchange, NAME, message))
    }

    async fn cancel_all_linear(&self, native: Option<&str>) -> ExchangeResult<()> {
        let body = match native {
            Some(native) => json!({ "contract_code": native }),
            None => json!({}),
        };
        let path = "/v5/trade/cancel_all_orders";
        let answer: ExchangeResult<Cancelled> = self
            .send(Venue::Linear, "cancel_all_orders", path, &body)
            .await;
        let answer = match answer {
            Err(error) if error.code() == Some(NOTHING_TO_CANCEL) => return Ok(()),
            answer => answer?,
        };
        for row in answer.data.as_array().into_iter().flatten() {
            let code = text_of(&row["code"]).unwrap_or_default();
            if !matches!(code.as_str(), "" | "0" | "200") {
                let message = row["message"].as_str().unwrap_or("not cancelled");
                return Err(refusal(&code, message));
            }
        }
        Ok(())
    }

    async fn cancel_all_inverse(&self, native: &str) -> ExchangeResult<()> {
        let body = json!({ "contract_code": native });
        let path = "/swap-api/v1/swap_cancelall";
        let answer: ExchangeResult<Cancelled> =
            self.send(Venue::Inverse, "cancelall", path, &body).await;
        match answer {
            Err(error) if error.code() == Some(NOTHING_TO_CANCEL) => Ok(()),
            answer => first_failure(&answer?.data["errors"]),
        }
    }

    async fn new_contract_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let venue = Venue::of(&order.instrument);
        let volume = order.contracts().ok_or_else(|| {
            ExchangeError::invalid_order(NAME, "a contract order is sized in coins")
        })?;
        let answer: ExchangeResult<Data<Value>> = match venue {
            Venue::Inverse => {
                let leverage = match order.leverage {
                    Some(leverage) => leverage.into(),
                    None => self.inverse_leverage(&order.instrument).await?,
                };
                let volume = i64::try_from(volume).map_err(|_| {
                    ExchangeError::invalid_order(NAME, "the order has too many contracts")
                })?;
                let body = inverse_order(order, volume, leverage)?;
                let path = "/swap-api/v1/swap_order";
                let answer = self.send(venue, "create_order", path, &body).await;
                if answer.is_err() || order.leverage.is_some() {
                    // The leverage may have been changed, here or elsewhere.
                    self.keep_leverage(&order.instrument.native, None);
                }
                answer
            }
            _ => {
                let mode = self.margin_mode(&order.instrument);
                let body = linear_order(order, plain(volume), mode);
                let path = "/v5/trade/order";
                self.send(venue, "place_order", path, &body).await
            }
        };
        acknowledged(order, &answer?)
    }

    async fn new_spot_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let kind = spot_type(order)?;
        let (Amount::Base(size) | Amount::Quote(size)) = order.amount;
        let mut body = json!({
            "account-id": self.spot_account().await?,
            "symbol": order.instrument.native,
            "type": kind,
            "amount": plain(size),
            "source": "spot-api",
            "client-order-id": order.client_order_id,
        });
        if let Some(price) = order.price {
            body["price"] = json!(plain(price));
        }
        if let Some(price) = order.trigger_price {
            body["stop-price"] = json!(plain(price));
            let rises = order.trigger_rises().unwrap_or(true);
            body["operator"] = json!(if rises { "gte" } else { "lte" });
        }
        let path = "/v1/order/orders/place";
        let answer: Data<Value> = self.send(Venue::Spot, "create-order", path, &body).await?;
        acknowledged(order, &answer)
    }
}

/// The id of a new order from the answer. Each API names it its own way.
fn acknowledged(order: &PreparedOrder, answer: &Data<Value>) -> ExchangeResult<OrderAck> {
    let data = &answer.data;
    let id = text_of(data).or_else(|| {
        ["order_id_str", "order_id", "order-id", "orderId"]
            .iter()
            .find_map(|name| text_of(&data[*name]))
    });
    let Some(id) = id else {
        let message = "the answer to the order has no id";
        return Err(ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, message));
    };
    let mut ack = OrderAck::new(order, id);
    ack.ts_us = answer.ts;
    Ok(ack)
}

fn text_of(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// The error of the first order that a cancel lists as not cancelled.
fn first_failure(failed: &Value) -> ExchangeResult<()> {
    let Some(row) = failed.as_array().and_then(|rows| rows.first()) else {
        return Ok(());
    };
    let code = text_of(&row["err_code"]).or_else(|| text_of(&row["err-code"]));
    let message = row["err_msg"].as_str().or_else(|| row["err-msg"].as_str());
    Err(refusal(
        code.as_deref().unwrap_or(""),
        message.unwrap_or("not cancelled"),
    ))
}

fn read_row<T: DeserializeOwned>(row: Value) -> ExchangeResult<T> {
    serde_json::from_value(row)
        .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
}

fn contract_field(id: &OrderId) -> &'static str {
    match id {
        OrderId::Exchange(_) => "order_id",
        OrderId::Client(_) => "client_order_id",
    }
}

fn margin_name(mode: MarginMode) -> &'static str {
    match mode {
        MarginMode::Cross => "cross",
        MarginMode::Isolated => "isolated",
    }
}

fn side_name(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    }
}

fn not_found(symbol: &str, id: &OrderId) -> ExchangeError {
    let message = format!("no order {} on {symbol}", id.as_str());
    ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
}

/// The body of a new order of a USDT margined contract.
fn linear_order(order: &PreparedOrder, volume: String, mode: MarginMode) -> Value {
    let (kind, lifetime) = match (order.price, order.time_in_force) {
        (None, _) => ("market", "ioc"),
        (Some(_), TimeInForce::GTC) => ("limit", "gtc"),
        (Some(_), TimeInForce::IOC) => ("limit", "ioc"),
        (Some(_), TimeInForce::FOK) => ("limit", "fok"),
        (Some(_), TimeInForce::GTX | TimeInForce::PostOnly) => ("post_only", "gtc"),
    };
    let mut body = json!({
        "contract_code": order.instrument.native,
        "margin_mode": margin_name(mode),
        "side": side_name(order.side),
        "type": kind,
        "time_in_force": lifetime,
        "volume": volume,
        "client_order_id": order.client_order_id,
        "reduce_only": u8::from(order.reduce_only),
    });
    if let Some(side) = order.position_side {
        body["position_side"] = json!(match side {
            PositionSide::Long => "long",
            PositionSide::Short => "short",
        });
    }
    if let Some(price) = order.price {
        body["price"] = json!(plain(price));
    }
    for (exit, prefix) in [(&order.take_profit, "tp"), (&order.stop_loss, "sl")] {
        let Some(exit) = exit else { continue };
        body[format!("{prefix}_trigger_price")] = json!(plain(exit.trigger_price));
        body[format!("{prefix}_trigger_price_type")] = json!("last");
        body[format!("{prefix}_type")] = json!("market");
        if let Some(price) = exit.order_price {
            body[format!("{prefix}_type")] = json!("limit");
            body[format!("{prefix}_order_price")] = json!(plain(price));
        }
    }
    body
}

/// The body of a new order of a coin margined contract.
fn inverse_order(order: &PreparedOrder, volume: i64, leverage: i64) -> ExchangeResult<Value> {
    let kind = match (order.price, order.time_in_force) {
        // At the best 20 prices of the book, what does not fill is cancelled.
        (None, _) => "optimal_20_ioc",
        (Some(_), TimeInForce::GTC) => "limit",
        (Some(_), TimeInForce::IOC) => "ioc",
        (Some(_), TimeInForce::FOK) => "fok",
        (Some(_), TimeInForce::GTX | TimeInForce::PostOnly) => "post_only",
    };
    let id: i64 = order.client_id().parse().map_err(|_| {
        ExchangeError::invalid_order(NAME, "the client order id of a contract is a number")
    })?;
    let mut body = json!({
        "contract_code": order.instrument.native,
        "client_order_id": id,
        "volume": volume,
        "direction": side_name(order.side),
        "offset": if order.closes_position() { "close" } else { "open" },
        "lever_rate": leverage,
        "order_price_type": kind,
    });
    if let Some(price) = order.price {
        body["price"] = json!(plain(price));
    }
    for (exit, prefix) in [(&order.take_profit, "tp"), (&order.stop_loss, "sl")] {
        let Some(exit) = exit else { continue };
        body[format!("{prefix}_trigger_price")] = json!(plain(exit.trigger_price));
        body[format!("{prefix}_order_price_type")] = json!("optimal_20");
        if let Some(price) = exit.order_price {
            body[format!("{prefix}_order_price_type")] = json!("limit");
            body[format!("{prefix}_order_price")] = json!(plain(price));
        }
    }
    Ok(body)
}

/// The `type` of a spot order: the side, the kind and the lifetime in one.
fn spot_type(order: &PreparedOrder) -> ExchangeResult<String> {
    let side = side_name(order.side);
    let lifetime = order.time_in_force;
    let kind = match (order.price, order.trigger_price) {
        (None, None) => "market",
        (Some(_), None) => match lifetime {
            TimeInForce::GTC => "limit",
            TimeInForce::IOC => "ioc",
            TimeInForce::FOK => "limit-fok",
            TimeInForce::GTX | TimeInForce::PostOnly => "limit-maker",
        },
        (Some(_), Some(_)) => match lifetime {
            TimeInForce::GTC => "stop-limit",
            TimeInForce::FOK => "stop-limit-fok",
            _ => {
                let message = "a spot order with a trigger lives until cancelled, or fills whole";
                return Err(ExchangeError::invalid_order(NAME, message));
            }
        },
        (None, Some(_)) => {
            let message = "a spot order with a trigger needs a price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
    };
    Ok(format!("{side}-{kind}"))
}

#[async_trait]
impl Exchange for HtxTrader {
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
            order_types: match swap {
                true => &[OrderType::Market, OrderType::Limit],
                false => &[
                    OrderType::Market,
                    OrderType::Limit,
                    OrderType::StopLimit,
                    OrderType::TakeProfitLimit,
                ],
            },
            // The documentation of HTX calls the mark price "market" for new
            // orders and "mark" elsewhere. A wrong word could set the exit off
            // by another price, so the mark price is not offered.
            trigger_by: &[TriggerBy::Last],
            spot_market_buy: MarketUnit::Quote,
            spot_market_sell: MarketUnit::Base,
            reduce_only: swap,
            position_side: swap,
            attached_exits: swap,
            // The leverage of a USDT margined contract is a setting.
            leverage: match swap {
                true => &[InstrumentKind::Inverse],
                false => &[],
            },
            client_id: Some(match swap {
                true => ClientIdRule::new(ClientIdFormat::Digits, 18),
                false => ClientIdRule::new(ClientIdFormat::Dashed, 64),
            }),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let mut instruments = Vec::new();
        if self.market_type() == MarketType::Spot {
            let path = "/v1/common/symbols";
            let answer: Data<Vec<Value>> = self.api.get(Access::Public, path, &[]).await?;
            for row in answer.data {
                let name = row["symbol"].as_str().unwrap_or("?").to_owned();
                // One listing in a new shape must not take the others away.
                match read_row::<SpotSymbol>(row) {
                    Ok(row) if row.state == "offline" => {}
                    Ok(row) => instruments.push(row.instrument()),
                    Err(error) => tracing::warn!("htx: {name} is left out: {error}"),
                }
            }
            return Ok(instruments);
        }
        for path in [
            "/linear-swap-api/v1/swap_contract_info",
            "/swap-api/v1/swap_contract_info",
        ] {
            let answer: Data<Vec<Value>> = self.api.get(Access::Public, path, &[]).await?;
            for row in answer.data {
                let name = row["contract_code"].as_str().unwrap_or("?").to_owned();
                // Dated futures, `BTC-USDT-261225`, are not covered.
                if name.matches('-').count() != 1 {
                    continue;
                }
                match read_row::<ContractRow>(row).and_then(ContractRow::instrument) {
                    Ok(instrument) => instruments.push(instrument),
                    Err(error) => tracing::warn!("htx: {name} is left out: {error}"),
                }
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let time = if self.market_type() == MarketType::Spot {
            let path = "/v1/common/timestamp";
            let answer: Value = self.api.get(Access::Public, path, &[]).await?;
            answer["data"].as_i64()
        } else {
            let path = "/api/v1/timestamp";
            let answer: Value = self.api.get(Access::Public, path, &[]).await?;
            answer["ts"].as_i64()
        };
        time.map(|ms| ms * 1_000)
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no server time"))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        if Venue::of(&instrument) == Venue::Spot {
            return self.best_prices(symbol).await;
        }
        let ((row, ts_us), mark, index, day) = tokio::try_join!(
            self.ticker_row(&instrument),
            self.mark_price(&instrument),
            self.index_price(&instrument),
            self.last_day(&instrument),
        )?;
        Ok(Ticker {
            mark,
            index,
            high_24h: day.map(|day| day.high),
            low_24h: day.map(|day| day.low),
            open_24h: day.map(|day| day.open),
            ..row.ticker(&instrument, ts_us)
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let (row, ts_us) = self.ticker_row(&instrument).await?;
        Ok(row.ticker(&instrument, ts_us))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let (path, field) = match Venue::of(&instrument) {
            Venue::Spot => ("/market/depth", "symbol"),
            Venue::Linear => ("/linear-swap-ex/market/depth", "contract_code"),
            Venue::Inverse => ("/swap-ex/market/depth", "contract_code"),
        };
        let mut params: Params = vec![
            (field, instrument.native.clone()),
            ("type", "step0".to_owned()),
        ];
        // Spot can cut the book itself, at these depths only.
        if Venue::of(&instrument) == Venue::Spot && matches!(depth, 5 | 10 | 20) {
            params.push(("depth", depth.to_string()));
        }
        let answer: Tick<DepthRow> = self.api.get(Access::Public, path, &params).await?;
        let depth = usize::try_from(depth).unwrap_or(usize::MAX);
        Ok(answer.tick.book(&instrument, depth))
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
        let (path, field) = match Venue::of(&instrument) {
            Venue::Spot => ("/market/history/trade", "symbol"),
            Venue::Linear => ("/linear-swap-ex/market/history/trade", "contract_code"),
            Venue::Inverse => ("/swap-ex/market/history/trade", "contract_code"),
        };
        let params = [
            (field, instrument.native.clone()),
            ("size", limit.min(2_000).to_string()),
        ];
        let answer: Data<Vec<TradeBatch>> = self.api.get(Access::Public, path, &params).await?;
        let mut trades = Vec::new();
        for row in answer.data.iter().flat_map(|batch| &batch.data) {
            if !row.has_no_side() {
                trades.push(row.trade(&instrument)?);
            }
        }
        // The newest come first.
        trades.reverse();
        trades.sort_by_key(|trade| trade.ts_us);
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        trades.drain(..trades.len().saturating_sub(limit));
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        let instrument = self.contract("funding rate", symbol).await?;
        let params = [("contract_code", instrument.native.clone())];
        let row = if Venue::of(&instrument) == Venue::Inverse {
            let path = "/swap-api/v1/swap_funding_rate";
            let answer: Data<FundingRow> = self.api.get(Access::Public, path, &params).await?;
            Some(answer.data)
        } else {
            let path = "/v5/market/funding_rate";
            let answer: Data<Vec<FundingRow>> = self.api.get(Access::Public, path, &params).await?;
            answer.data.into_iter().next()
        };
        let found = row.and_then(|row| {
            Some(FundingRate {
                symbol: instrument.symbol.clone(),
                rate: row.funding_rate?,
                funding_us: row.funding_time,
                interval_us: row.next_funding_time.map(|next| next - row.funding_time),
            })
        });
        found.ok_or_else(|| ExchangeError::invalid_response(NAME, "no funding rate"))
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let instrument = self.contract("funding history", symbol).await?;
        self.read_funding(&instrument, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        let instrument = self.contract("open interest", symbol).await?;
        let params = [("contract_code", instrument.native.clone())];
        let inverse = Venue::of(&instrument) == Venue::Inverse;
        let path = match inverse {
            true => "/swap-api/v1/swap_open_interest",
            false => "/v5/market/open_interest",
        };
        let answer: Value = self.api.get(Access::Public, path, &params).await?;
        let row = match &answer["data"] {
            Value::Array(rows) => rows.first().cloned().unwrap_or_default(),
            row => row.clone(),
        };
        let row: OpenInterestRow = read_row(row)?;
        let quantity = match inverse {
            true => row
                .volume
                .map(|volume| crate::wire::size(&instrument, volume)),
            false => row.amount,
        };
        let Some(quantity) = quantity else {
            return Err(ExchangeError::invalid_response(NAME, "no open interest"));
        };
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            value: row.value,
            ts_us: answer["ts"].as_i64().map(|ms| ms * 1_000),
        })
    }

    async fn open_interest_history(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OpenInterest>> {
        let instrument = self.contract("open interest history", symbol).await?;
        self.read_open_interest(&instrument, interval, since_us, limit)
            .await
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        if self.market_type() == MarketType::Spot {
            let account = self.spot_account().await?;
            let path = format!("/v1/account/accounts/{account}/balance");
            let answer: Data<SpotWallet> = self.api.get(Access::Signed, &path, &[]).await?;
            return Ok(answer.data.balances());
        }
        let path = "/v5/account/balance";
        let answer: Data<LinearAccount> = self.api.get(Access::Signed, path, &[]).await?;
        let account = answer.data;
        let mut balances = Balances {
            assets: account
                .details
                .into_iter()
                .filter_map(|f| f.balance())
                .collect(),
            equity: account.equity,
            available: account.available_margin,
            currency: Some("USDT".to_owned()),
        };
        // Coin margined contracts keep their money apart, one account a coin.
        let path = "/swap-api/v1/swap_account_info";
        let coins: ExchangeResult<Data<Vec<InverseAccount>>> =
            self.api.post_read(path, &json!({})).await;
        match coins {
            Ok(coins) => {
                let coins = coins.data.into_iter().filter_map(InverseAccount::balance);
                balances.assets.extend(coins);
            }
            Err(error) if no_coin_account(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(balances)
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        if let Some(symbol) = symbol {
            let instrument = self.instrument(symbol).await?;
            let native = Some(instrument.native.as_str());
            return match Venue::of(&instrument) {
                Venue::Inverse => self.inverse_positions(native, &book).await,
                _ => self.linear_positions(native, &book).await,
            };
        }
        let mut positions = self.linear_positions(None, &book).await?;
        match self.inverse_positions(None, &book).await {
            Ok(found) => positions.extend(found),
            Err(error) if no_coin_account(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let instrument = self.contract("leverage", symbol).await?;
        if Venue::of(&instrument) == Venue::Inverse {
            let body = json!({ "contract_code": instrument.native, "lever_rate": leverage });
            let path = "/swap-api/v1/swap_switch_lever_rate";
            self.keep_leverage(&instrument.native, None);
            let _: Value = self.api.post(path, &body).await?;
            self.keep_leverage(&instrument.native, Some(leverage.into()));
            return Ok(());
        }
        let mode = self.margin_mode(&instrument);
        let body = json!({
            "contract_code": instrument.native,
            "margin_mode": margin_name(mode),
            "lever_rate": leverage.to_string(),
        });
        let path = "/v5/position/lever";
        // Each side of a hedged isolated position has a leverage of its own.
        let hedged = mode == MarginMode::Isolated
            && self.linear_position_mode().await? == PositionMode::Hedge;
        if !hedged {
            let _: Value = self.api.post(path, &body).await?;
            return Ok(());
        }
        for side in ["long", "short"] {
            let mut body = body.clone();
            body["position_side"] = json!(side);
            let _: Value = self.api.post(path, &body).await?;
        }
        Ok(())
    }

    /// Remembered for the orders of this trader: HTX has no setting for it.
    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        let instrument = self.contract("margin mode", symbol).await?;
        if Venue::of(&instrument) == Venue::Inverse {
            return match mode {
                MarginMode::Isolated => Ok(()),
                MarginMode::Cross => Err(self.unsupported("cross margin on a coin contract")),
            };
        }
        let modes = &self.settings.margin_modes;
        let mut modes = modes.lock().unwrap_or_else(PoisonError::into_inner);
        modes.insert(instrument.native.clone(), mode);
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        let instrument = self.contract("position mode", symbol).await?;
        match Venue::of(&instrument) {
            Venue::Inverse => Ok(PositionMode::Hedge),
            _ => self.linear_position_mode().await,
        }
    }

    /// Changes the mode of all USDT margined contracts.
    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        let instrument = self.contract("position mode", symbol).await?;
        if Venue::of(&instrument) == Venue::Inverse {
            return match mode {
                PositionMode::Hedge => Ok(()),
                PositionMode::OneWay => Err(self.unsupported("one-way mode on a coin contract")),
            };
        }
        let wanted = match mode {
            PositionMode::OneWay => "single_side",
            PositionMode::Hedge => "dual_side",
        };
        let body = json!({ "position_mode": wanted });
        match self.api.post::<Value>("/v5/position/mode", &body).await {
            Err(error) if error.code() != Some(ALREADY_SET) => Err(error),
            _ => Ok(()),
        }
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        let venue = match self.market_type() {
            MarketType::Spot => return self.api.orders(Venue::Spot).open().await,
            MarketType::Swap => Venue::Linear,
        };
        self.api.orders(venue).open().await?;
        match self.api.orders(Venue::Inverse).open().await {
            // Orders of coin contracts then go over HTTP, which names the reason.
            Err(error) if no_coin_account(&error) => Ok(()),
            answer => answer,
        }
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        match Venue::of(&order.instrument) {
            Venue::Spot => self.new_spot_order(order).await,
            _ => self.new_contract_order(order).await,
        }
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let venue = Venue::of(&instrument);
        let answer = match venue {
            Venue::Spot => self.cancel_spot(id).await,
            _ => self.cancel_contract(&instrument, id).await,
        };
        match answer {
            // The order connection may not know yet of an order that HTTP does.
            // The request was taken, so it is not sent a second time here.
            Err(error) if error.kind() == ErrorKind::OrderNotFound => {
                match self.order(symbol, id).await {
                    Ok(order) if !order.status.is_final() => {
                        let message = format!(
                            "the cancel did not find {}, but it is open: cancel it again",
                            id.as_str()
                        );
                        Err(ExchangeError::new(ErrorKind::Unavailable, NAME, message))
                    }
                    _ => Err(error),
                }
            }
            answer => answer,
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let native = instrument.as_deref().map(|found| found.native.as_str());
        if self.market_type() == MarketType::Spot {
            return self.cancel_all_spot(native).await;
        }
        if let Some(instrument) = &instrument {
            return match Venue::of(instrument) {
                Venue::Inverse => self.cancel_all_inverse(&instrument.native).await,
                _ => self.cancel_all_linear(native).await,
            };
        }
        self.cancel_all_linear(None).await?;
        // Coin contracts are cancelled one at a time.
        let rows = match self.inverse_open_rows(None).await {
            Ok(rows) => rows,
            Err(error) if no_coin_account(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        let contracts: BTreeSet<String> = rows
            .iter()
            .filter_map(|row| row["contract_code"].as_str().map(str::to_owned))
            .collect();
        for contract in contracts {
            self.cancel_all_inverse(&contract).await?;
        }
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        match Venue::of(&instrument) {
            Venue::Spot => {
                let answer: ExchangeResult<Data<Option<SpotOrder>>> = match id {
                    OrderId::Exchange(id) => {
                        let id = tradersdk_core::http::percent_encode(id);
                        let path = format!("/v1/order/orders/{id}");
                        self.api.get(Access::Signed, &path, &[]).await
                    }
                    OrderId::Client(id) => {
                        let params = [("clientOrderId", id.clone())];
                        let path = "/v1/order/orders/getClientOrder";
                        self.api.get(Access::Signed, path, &params).await
                    }
                };
                match answer?.data {
                    Some(row) => row.order(self.names(&book)),
                    None => Err(not_found(symbol, id)),
                }
            }
            Venue::Linear => match self.linear_order(&instrument, id).await? {
                Some(row) => row.order(self.names(&book)),
                None => Err(not_found(symbol, id)),
            },
            Venue::Inverse => {
                let body = json!({
                    "contract_code": instrument.native,
                    contract_field(id): id.as_str(),
                });
                let path = "/swap-api/v1/swap_order_info";
                let answer: Data<Vec<ContractOrder>> = self.api.post_read(path, &body).await?;
                match answer.data.first() {
                    Some(row) => row.order(self.names(&book)),
                    None => Err(not_found(symbol, id)),
                }
            }
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let native = instrument.as_deref().map(|found| found.native.as_str());
        let mut orders = if self.market_type() == MarketType::Spot {
            self.spot_open_orders(native, &book).await?
        } else if let Some(instrument) = &instrument {
            let venue = Venue::of(instrument);
            self.contract_open_orders(venue, native, &book).await?
        } else {
            let mut orders = self
                .contract_open_orders(Venue::Linear, None, &book)
                .await?;
            match self.contract_open_orders(Venue::Inverse, None, &book).await {
                Ok(found) => orders.extend(found),
                Err(error) if no_coin_account(&error) => {}
                Err(error) => return Err(error),
            }
            orders
        };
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
        if self.market_type() == MarketType::Spot {
            return run_account_feed(Feed::new(self.clone(), Venue::Spot), buffer).await;
        }
        let linear = run_account_feed(Feed::new(self.clone(), Venue::Linear), buffer).await?;
        match run_account_feed(Feed::new(self.clone(), Venue::Inverse), buffer).await {
            Ok(inverse) => Ok(merged(linear, inverse, buffer)),
            Err(error) if no_coin_account(&error) => {
                tracing::warn!("htx: no events of coin contracts: {error}");
                Ok(linear)
            }
            Err(error) => Err(error),
        }
    }
}

/// Whether the error says that the account has no coin margined contracts.
fn no_coin_account(error: &ExchangeError) -> bool {
    error.kind() == ErrorKind::PermissionDenied
        || error
            .code()
            .is_some_and(|code| NO_COIN_ACCOUNT.contains(&code))
}

/// One stream of two. It ends when either ends.
fn merged(mut first: AccountStream, mut second: AccountStream, buffer: usize) -> AccountStream {
    let (events, receiver) = mpsc::channel(buffer.max(16));
    tokio::spawn(async move {
        loop {
            let event = tokio::select! {
                () = events.closed() => return,
                event = first.recv() => event,
                event = second.recv() => event,
            };
            let Some(event) = event else { return };
            let last = matches!(event, AccountEvent::Closed { .. });
            if events.send(event).await.is_err() || last {
                return;
            }
        }
    });
    AccountStream::new(receiver)
}
