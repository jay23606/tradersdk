//! BingX behind the `Exchange` trait: spot, or perpetuals of both margins.

use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::IgnoredAny;
use serde_json::Value;
use tradersdk_core::exchange::{
    AccountStream, Amount, AssetBalance, Balances, Candle, Capabilities, Capability,
    ClientIdFormat, ClientIdRule, EditAck, Exchange, ExchangeConfig, ExchangeError, ExchangeResult,
    Fill, FundingRate, Instrument, InstrumentBook, InstrumentCache, InstrumentKind, Interval,
    MarginMode, MarketType, MarketUnit, OpenInterest, Order, OrderAck, OrderBook, OrderId,
    OrderRules, OrderSide, OrderType, Position, PositionMode, PositionSide, PreparedExit,
    PreparedOrder, PublicTrade, Ticker, TimeInForce, TriggerBy,
};
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account;
use crate::api::{about_position_mode, Api, Params};
use crate::config::NAME;
use crate::wire::{
    unreadable, CoinListed, Depth, Interest, Names, OrderRow, PositionRow, Premium, ServerTime,
    SpotListed, SpotSymbols, SpotWallet, SwapListed, TickerRow, TradeRow, WalletRow,
};

const SWAP_ORDER: &str = "/openApi/swap/v2/trade/order";
const COIN_ORDER: &str = "/openApi/cswap/v1/trade/order";
const SPOT_ORDER: &str = "/openApi/spot/v1/trade/order";

/// The sizes of book the contract calls accept.
const BOOK_SIZES: [u32; 7] = [5, 10, 20, 50, 100, 500, 1000];

const SPOT: &[Capability] = &[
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
];

const SWAP: &[Capability] = &[
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
];

const SPOT_RULES: OrderRules = OrderRules {
    order_types: &[
        OrderType::Market,
        OrderType::Limit,
        OrderType::StopMarket,
        OrderType::StopLimit,
        OrderType::TakeProfitMarket,
        OrderType::TakeProfitLimit,
    ],
    time_in_force: &[
        TimeInForce::GTC,
        TimeInForce::IOC,
        TimeInForce::FOK,
        TimeInForce::PostOnly,
    ],
    trigger_by: &[TriggerBy::Last],
    spot_market_buy: MarketUnit::Either,
    spot_market_sell: MarketUnit::Either,
    reduce_only: false,
    position_side: false,
    attached_exits: false,
    client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 40)),
    leverage: &[],
};

const SWAP_RULES: OrderRules = OrderRules {
    trigger_by: &[TriggerBy::Last, TriggerBy::Mark, TriggerBy::Index],
    reduce_only: true,
    position_side: true,
    attached_exits: true,
    ..SPOT_RULES
};

/// BingX. It has no WebSocket to place orders over, so they go over HTTP.
#[derive(Clone)]
pub struct BingxTrader {
    pub(crate) api: Api,
    cache: Arc<InstrumentCache>,
    /// The account's position mode, once read.
    mode: Arc<Mutex<Option<PositionMode>>>,
}

impl BingxTrader {
    /// A trader for the market the configuration names.
    ///
    /// # Errors
    /// There is no test environment for spot, or the HTTP client does not start.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        if config.market_type == MarketType::Spot {
            config.choose(NAME, (), None)?;
        }
        Self::build(config)
    }

    fn build(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
            mode: Arc::default(),
        })
    }

    /// A trader with a key and secret; both empty for public data only. Every
    /// call of a spot trader asked for a test environment fails.
    ///
    /// # Panics
    /// The HTTP client does not start: the system has no TLS.
    pub fn new(api_key: &str, api_secret: &str, testnet: bool, market_type: MarketType) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            config = config.credentials(Credentials::new(api_key, api_secret));
        }
        Self::build(config).expect("the HTTP client starts")
    }

    pub(crate) fn spot(&self) -> bool {
        self.api.config().market_type == MarketType::Spot
    }

    /// Which contract families a call is about: `true` for coin margined.
    pub(crate) fn contract_families(&self, instrument: Option<&Instrument>) -> Vec<bool> {
        match instrument {
            Some(instrument) => vec![instrument.kind == InstrumentKind::Inverse],
            // The demo environment has no coin margined contracts.
            None if self.api.config().testnet => vec![false],
            None => vec![false, true],
        }
    }

    pub(crate) async fn book(&self) -> ExchangeResult<Arc<InstrumentBook>> {
        self.instruments().await
    }

    async fn contract(&self, symbol: &str) -> ExchangeResult<Arc<Instrument>> {
        let instrument = self.instrument(symbol).await?;
        if instrument.market_type == MarketType::Spot {
            return Err(self.unsupported("a contract call on a spot market"));
        }
        Ok(instrument)
    }

    async fn linear(&self, symbol: &str, call: &str) -> ExchangeResult<Arc<Instrument>> {
        let instrument = self.contract(symbol).await?;
        if instrument.kind == InstrumentKind::Inverse {
            return Err(self.unsupported(call));
        }
        Ok(instrument)
    }

    async fn read_mode(&self) -> ExchangeResult<PositionMode> {
        if let Some(mode) = *self.mode.lock().unwrap_or_else(PoisonError::into_inner) {
            return Ok(mode);
        }
        let data: Value = self
            .api
            .get("/openApi/swap/v1/positionSide/dual", Vec::new())
            .await?;
        let dual = &data["dualSidePosition"];
        let mode = if *dual == true || dual == "true" {
            PositionMode::Hedge
        } else if *dual == false || dual == "false" {
            PositionMode::OneWay
        } else {
            return Err(unreadable("no position mode in the answer"));
        };
        self.keep_mode(Some(mode));
        Ok(mode)
    }

    fn keep_mode(&self, mode: Option<PositionMode>) {
        *self.mode.lock().unwrap_or_else(PoisonError::into_inner) = mode;
    }

    /// Forgets the position mode when a refusal shows it is not what we had.
    fn check_mode<T>(&self, result: ExchangeResult<T>) -> ExchangeResult<T> {
        if result.as_ref().is_err_and(about_position_mode) {
            self.keep_mode(None);
        }
        result
    }

    async fn premium(&self, instrument: &Instrument) -> ExchangeResult<Premium> {
        let path = match instrument.kind {
            InstrumentKind::Inverse => "/openApi/cswap/v1/market/premiumIndex",
            _ => "/openApi/swap/v2/quote/premiumIndex",
        };
        let params = vec![("symbol", instrument.native.clone())];
        let data: Value = self.api.public(path, params).await?.data;
        only(data)
    }

    async fn order_params(&self, order: &PreparedOrder) -> ExchangeResult<Params> {
        let instrument = &order.instrument;
        let spot = instrument.market_type == MarketType::Spot;
        let invalid = |message: &str| ExchangeError::invalid_order(NAME, message);
        let client_id = order.client_id();
        if spot && client_id.contains('-') {
            return Err(invalid("spot client order ids take letters, digits and _"));
        }
        let buy = order.side == OrderSide::Buy;
        let kind = match (order.order_type, spot) {
            (OrderType::Market, _) => "MARKET",
            (OrderType::Limit, _) => "LIMIT",
            (OrderType::StopMarket | OrderType::TakeProfitMarket, true) => "TAKE_STOP_MARKET",
            (OrderType::StopLimit | OrderType::TakeProfitLimit, true) => "TAKE_STOP_LIMIT",
            (OrderType::StopMarket, false) => "STOP_MARKET",
            (OrderType::StopLimit, false) => "STOP",
            (OrderType::TakeProfitMarket, false) => "TAKE_PROFIT_MARKET",
            (OrderType::TakeProfitLimit, false) => "TAKE_PROFIT",
            (OrderType::TrailingStop, _) => return Err(invalid("no trailing stop orders")),
        };
        let mut params: Params = vec![
            ("symbol", instrument.native.clone()),
            ("side", if buy { "BUY" } else { "SELL" }.to_owned()),
            ("type", kind.to_owned()),
        ];
        match order.amount {
            Amount::Base(quantity) => {
                params.push(("quantity", plain(instrument.to_contracts(quantity))));
            }
            Amount::Quote(amount) => {
                if order.order_type != OrderType::Market
                    || instrument.kind == InstrumentKind::Inverse
                {
                    return Err(invalid("a quote amount is for market orders"));
                }
                params.push(("quoteOrderQty", plain(amount)));
            }
        }
        if let Some(price) = order.price {
            params.push(("price", plain(price)));
        }
        if let Some(price) = order.trigger_price {
            params.push(("stopPrice", plain(price)));
        }
        if matches!(
            order.order_type,
            OrderType::Limit | OrderType::StopLimit | OrderType::TakeProfitLimit
        ) {
            let name = match order.time_in_force {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                // Core turns GTX into PostOnly.
                TimeInForce::PostOnly | TimeInForce::GTX => "PostOnly",
            };
            params.push(("timeInForce", name.to_owned()));
        }
        if spot {
            if order.reduce_only || order.position_side.is_some() {
                return Err(invalid("spot orders have no position to reduce"));
            }
            if order.take_profit.is_some() || order.stop_loss.is_some() {
                return Err(invalid("spot orders cannot carry exits"));
            }
            params.push(("newClientOrderId", client_id.to_owned()));
            return Ok(params);
        }
        params.push(("clientOrderId", contract_client_id(client_id)));
        if order.trigger_price.is_some() {
            params.push(("workingType", working_type(order.trigger_by).to_owned()));
        }
        match self.read_mode().await? {
            PositionMode::OneWay => {
                if order.position_side.is_some() {
                    return Err(invalid("the account is in one way mode: no position side"));
                }
                params.push(("positionSide", "BOTH".to_owned()));
                if order.reduce_only {
                    params.push(("reduceOnly", "true".to_owned()));
                }
            }
            PositionMode::Hedge => {
                // The position side says what a hedge mode order does.
                let side = order
                    .position_side
                    .unwrap_or(match buy == order.reduce_only {
                        true => PositionSide::Short,
                        false => PositionSide::Long,
                    });
                let opens = buy == (side == PositionSide::Long);
                if order.reduce_only && opens {
                    return Err(invalid("this side of this position does not reduce it"));
                }
                let name = match side {
                    PositionSide::Long => "LONG",
                    PositionSide::Short => "SHORT",
                };
                params.push(("positionSide", name.to_owned()));
            }
        }
        if let Some(exit) = &order.take_profit {
            params.push(("takeProfit", exit_json("TAKE_PROFIT", exit)));
        }
        if let Some(exit) = &order.stop_loss {
            params.push(("stopLoss", exit_json("STOP", exit)));
        }
        Ok(params)
    }

    fn order_path(&self, instrument: &Instrument) -> &'static str {
        match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => SPOT_ORDER,
            (_, InstrumentKind::Inverse) => COIN_ORDER,
            _ => SWAP_ORDER,
        }
    }

    async fn read_order(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<OrderRow> {
        let path = match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => "/openApi/spot/v1/trade/query",
            (_, InstrumentKind::Inverse) => "/openApi/cswap/v1/trade/orderDetail",
            _ => SWAP_ORDER,
        };
        let data: Value = self.api.get(path, named(instrument, id)).await?;
        single(data)
    }

    async fn edit_spot(
        &self,
        instrument: &Instrument,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        let old = self.read_order(instrument, id).await?;
        let book = self.book().await?;
        let old = old.order(Names { book: &book }, Some(instrument))?;
        self.replace(instrument, id, &old, quantity, price).await
    }

    /// Cancels an order and places another in one request.
    async fn replace(
        &self,
        instrument: &Instrument,
        id: &OrderId,
        old: &Order,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        let invalid = |message: &str| ExchangeError::invalid_order(NAME, message);
        if old.order_type != Some(OrderType::Limit) {
            return Err(invalid("only a resting limit order can be replaced"));
        }
        let total = quantity
            .or(old.quantity)
            .ok_or_else(|| unreadable("an order without a quantity"))?;
        let left = instrument.round_qty(total - old.filled);
        if left <= Decimal::ZERO {
            return Err(invalid("that quantity is already filled"));
        }
        let price = price
            .or(old.price)
            .ok_or_else(|| unreadable("a limit order without a price"))?;
        let spot = instrument.market_type == MarketType::Spot;
        let client_id = uuid::Uuid::new_v4().simple().to_string();
        let mut params = named(instrument, id);
        for (name, _) in &mut params {
            match *name {
                "orderId" => *name = "cancelOrderId",
                "clientOrderId" => *name = "cancelClientOrderId",
                _ => {}
            }
        }
        let side = match old.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        };
        params.extend([
            ("cancelReplaceMode", "STOP_ON_FAILURE".to_owned()),
            ("side", side.to_owned()),
            ("type", "LIMIT".to_owned()),
            ("price", plain(price)),
            ("quantity", plain(instrument.to_contracts(left))),
        ]);
        if let Some(TimeInForce::PostOnly) = old.time_in_force {
            params.push(("timeInForce", "PostOnly".to_owned()));
        }
        let path = if spot {
            params.push(("newClientOrderId", client_id.clone()));
            "/openApi/spot/v1/trade/order/cancelReplace"
        } else {
            params.push(("clientOrderId", client_id.clone()));
            match self.read_mode().await? {
                PositionMode::OneWay => {
                    params.push(("positionSide", "BOTH".to_owned()));
                    if old.reduce_only {
                        params.push(("reduceOnly", "true".to_owned()));
                    }
                }
                PositionMode::Hedge => {
                    return Err(invalid(
                        "in hedge mode cancel the order and place a new one: \
                         its position side is not known here",
                    ));
                }
            }
            "/openApi/swap/v1/trade/cancelReplace"
        };
        let result = self.api.post::<Value>(path, params).await;
        // An order whose answer was lost is found by this id.
        let data = self
            .check_mode(result)
            .map_err(|error| error.with_client_order_id(&client_id))?;
        let failed = |field: &str| {
            data[field]
                .as_str()
                .is_some_and(|result| !result.eq_ignore_ascii_case("SUCCESS"))
        };
        if failed("cancelResult") {
            return Err(refused("the order was not cancelled", &data));
        }
        if failed("newOrderResult") {
            return Err(refused(
                "the order was cancelled and its replacement was refused",
                &data,
            ));
        }
        let new_id = [&data["newOrderId"], &data["newOrderResponse"]["orderId"]]
            .into_iter()
            .find_map(text);
        EditAck::replaced(NAME, new_id, Some(client_id))
    }
}

fn refused(what: &str, data: &Value) -> ExchangeError {
    ExchangeError::new(
        tradersdk_core::exchange::ErrorKind::OrderRejected,
        NAME,
        format!("{what}: {data}"),
    )
}

fn text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn working_type(trigger_by: TriggerBy) -> &'static str {
    match trigger_by {
        TriggerBy::Last => "CONTRACT_PRICE",
        TriggerBy::Mark => "MARK_PRICE",
        TriggerBy::Index => "INDEX_PRICE",
    }
}

/// The exit BingX takes as JSON text, with prices as numbers.
fn exit_json(kind: &str, exit: &PreparedExit) -> String {
    let (suffix, price) = match exit.order_price {
        Some(price) => ("", format!(r#","price":{}"#, plain(price))),
        None => ("_MARKET", String::new()),
    };
    format!(
        r#"{{"type":"{kind}{suffix}","stopPrice":{}{price},"workingType":"{}"}}"#,
        plain(exit.trigger_price),
        working_type(exit.trigger_by),
    )
}

/// BingX turns the client order ids of contracts into lowercase, and that is how
/// they come back in reads and events.
fn contract_client_id(id: &str) -> String {
    id.to_ascii_lowercase()
}

fn named(instrument: &Instrument, id: &OrderId) -> Params {
    let id = match id {
        OrderId::Exchange(id) => ("orderId", id.clone()),
        OrderId::Client(id) => {
            let id = match instrument.market_type {
                MarketType::Spot => id.clone(),
                MarketType::Swap => contract_client_id(id),
            };
            ("clientOrderId", id)
        }
    };
    vec![("symbol", instrument.native.clone()), id]
}

/// An order answer: in `data.order`, or `data` itself.
fn single(mut data: Value) -> ExchangeResult<OrderRow> {
    if data.get("order").is_some() {
        data = data["order"].take();
    }
    serde_json::from_value(data).map_err(unreadable)
}

/// A list answer: `data` itself, or a list under `key`.
pub(crate) fn rows(mut data: Value, key: &str) -> ExchangeResult<Vec<Value>> {
    if data.get(key).is_some() {
        data = data[key].take();
    }
    match data {
        Value::Array(rows) => Ok(rows),
        Value::Null => Ok(Vec::new()),
        _ => Err(unreadable(format!("no list of {key} in the answer"))),
    }
}

/// The one row asked for, which some calls wrap in a list.
fn only<T: serde::de::DeserializeOwned>(mut data: Value) -> ExchangeResult<T> {
    if let Value::Array(rows) = &mut data {
        data = rows.pop().ok_or_else(|| unreadable("an empty answer"))?;
    }
    serde_json::from_value(data).map_err(unreadable)
}

/// Listing rows this crate cannot read are left out, not the whole listing.
fn listed<T: serde::de::DeserializeOwned>(
    rows: Vec<Value>,
    instrument: impl Fn(T) -> ExchangeResult<Instrument>,
) -> Vec<Instrument> {
    rows.into_iter()
        .filter_map(|row| {
            serde_json::from_value::<T>(row)
                .map_err(unreadable)
                .and_then(&instrument)
                .map_err(|error| tracing::warn!("left a listing out: {error}"))
                .ok()
        })
        .collect()
}

#[async_trait]
impl Exchange for BingxTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.config().market_type
    }

    fn capabilities(&self) -> Capabilities {
        match self.spot() {
            true => Capabilities::of(SPOT),
            false => Capabilities::of(SPOT).with(SWAP),
        }
    }

    fn order_rules(&self) -> OrderRules {
        match self.spot() {
            true => SPOT_RULES,
            false => SWAP_RULES,
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        if self.spot() {
            let found: SpotSymbols = self
                .api
                .public("/openApi/spot/v1/common/symbols", Vec::new())
                .await?
                .data;
            return Ok(listed(found.symbols, SpotListed::instrument));
        }
        let data: Value = self
            .api
            .public("/openApi/swap/v2/quote/contracts", Vec::new())
            .await?
            .data;
        let mut instruments = listed(rows(data, "contracts")?, SwapListed::instrument);
        if !self.api.config().testnet {
            let data: Value = self
                .api
                .public("/openApi/cswap/v1/market/contracts", Vec::new())
                .await?
                .data;
            instruments.extend(listed(rows(data, "contracts")?, CoinListed::instrument));
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let time: ServerTime = self
            .api
            .public("/openApi/swap/v2/server/time", Vec::new())
            .await?
            .data;
        Ok(time.server_time)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        if self.market_type() == MarketType::Spot {
            return self.best_prices(symbol).await;
        }
        let instrument = self.instrument(symbol).await?;
        let (ticker, premium) =
            tokio::try_join!(self.best_prices(symbol), self.premium(&instrument))?;
        Ok(Ticker {
            mark: premium.mark_price,
            index: premium.index_price,
            ..ticker
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let path = match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => "/openApi/spot/v1/ticker/24hr",
            (_, InstrumentKind::Inverse) => "/openApi/cswap/v1/market/ticker",
            _ => "/openApi/swap/v2/quote/ticker",
        };
        let params = vec![("symbol", instrument.native.clone())];
        let answer = self.api.public::<Value>(path, params).await?;
        let row: TickerRow = only(answer.data)?;
        Ok(row.ticker(&instrument, answer.time_us))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let (path, limit) = match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => ("/openApi/spot/v1/market/depth", depth.clamp(1, 1000)),
            (_, kind) => (
                match kind {
                    InstrumentKind::Inverse => "/openApi/cswap/v1/market/depth",
                    _ => "/openApi/swap/v2/quote/depth",
                },
                BOOK_SIZES
                    .into_iter()
                    .find(|size| *size >= depth)
                    .unwrap_or(1000),
            ),
        };
        let params = vec![
            ("symbol", instrument.native.clone()),
            ("limit", limit.to_string()),
        ];
        let book: Depth = self.api.public(path, params).await?.data;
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
        let (path, most) = match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => ("/openApi/spot/v1/market/trades", 500),
            (_, InstrumentKind::Inverse) => {
                return Err(self.unsupported("public trades of coin margined contracts"))
            }
            _ => ("/openApi/swap/v2/quote/trades", 1000),
        };
        let params = vec![
            ("symbol", instrument.native.clone()),
            ("limit", limit.clamp(1, most).to_string()),
        ];
        let found: Vec<TradeRow> = self.api.public(path, params).await?.data;
        let mut trades: Vec<PublicTrade> = found
            .into_iter()
            .map(|row| row.trade(&instrument))
            .collect();
        trades.sort_by_key(|trade| trade.ts_us);
        let extra = trades.len().saturating_sub(limit as usize);
        trades.drain(..extra);
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        let instrument = self.contract(symbol).await?;
        self.premium(&instrument).await?.funding(&instrument.symbol)
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        let instrument = self
            .linear(symbol, "funding history of coin margined contracts")
            .await?;
        self.read_funding(&instrument, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        let instrument = self.contract(symbol).await?;
        let inverse = instrument.kind == InstrumentKind::Inverse;
        let path = match inverse {
            true => "/openApi/cswap/v1/market/openInterest",
            false => "/openApi/swap/v2/quote/openInterest",
        };
        let params = vec![("symbol", instrument.native.clone())];
        let row: Interest = only(self.api.public::<Value>(path, params).await?.data)?;
        // BingX counts money (linear) or coins (coin margined), so the size
        // needs the mark price.
        let mark = self
            .premium(&instrument)
            .await?
            .mark_price
            .filter(|mark| !mark.is_zero())
            .ok_or_else(|| unreadable(format!("no mark price for {}", instrument.symbol)))?;
        let (quantity, value) = match inverse {
            true => (row.open_interest * mark, None),
            false => (row.open_interest / mark, Some(row.open_interest)),
        };
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity: instrument.round_qty(quantity),
            value,
            // The coin margined call gives the next funding moment here.
            ts_us: row.ts_us.filter(|_| !inverse),
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        if self.spot() {
            let wallet: SpotWallet = self
                .api
                .get("/openApi/spot/v1/account/balance", Vec::new())
                .await?;
            return Ok(Balances {
                assets: wallet
                    .balances
                    .into_iter()
                    .map(AssetBalance::from)
                    .collect(),
                ..Balances::default()
            });
        }
        let mut balances = Balances::default();
        for coin in self.contract_families(None) {
            let path = match coin {
                true => "/openApi/cswap/v1/user/balance",
                false => "/openApi/swap/v3/user/balance",
            };
            let data: Value = self.api.get(path, Vec::new()).await?;
            for value in rows(data, "balance")? {
                let row: WalletRow = serde_json::from_value(value).map_err(unreadable)?;
                if !coin && (row.asset == "USDT" || row.asset == "VST") {
                    balances.currency = Some(row.asset.clone());
                    balances.equity = row.equity;
                    balances.available = row.available_margin;
                }
                balances.assets.push(AssetBalance::from(&row));
            }
        }
        Ok(balances)
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        if self.spot() {
            return Err(self.unsupported("positions on spot"));
        }
        let book = self.book().await?;
        let names = Names { book: &book };
        let instrument = symbol.map(|symbol| names.find(symbol)).transpose()?;
        let mode = self.read_mode().await?;
        let mut positions = Vec::new();
        for coin in self.contract_families(instrument.as_deref()) {
            let path = match coin {
                true => "/openApi/cswap/v1/user/positions",
                false => "/openApi/swap/v2/user/positions",
            };
            let params: Params = instrument
                .iter()
                .map(|instrument| ("symbol", instrument.native.clone()))
                .collect();
            let data: Value = self.api.get(path, params).await?;
            for value in rows(data, "positions")? {
                let row: PositionRow = serde_json::from_value(value).map_err(unreadable)?;
                if instrument.as_ref().is_some_and(|i| i.native != row.symbol) {
                    continue;
                }
                positions.extend(row.position(names, mode)?);
            }
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let instrument = self.contract(symbol).await?;
        let path = match instrument.kind {
            InstrumentKind::Inverse => "/openApi/cswap/v1/trade/leverage",
            _ => "/openApi/swap/v2/trade/leverage",
        };
        let sides: &[&str] = match self.read_mode().await? {
            PositionMode::Hedge => &["LONG", "SHORT"],
            PositionMode::OneWay => &["BOTH"],
        };
        for side in sides {
            let params = vec![
                ("symbol", instrument.native.clone()),
                ("side", (*side).to_owned()),
                ("leverage", leverage.to_string()),
            ];
            let result = self.api.post::<IgnoredAny>(path, params).await;
            self.check_mode(result)?;
        }
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        let instrument = self.contract(symbol).await?;
        let path = match instrument.kind {
            InstrumentKind::Inverse => "/openApi/cswap/v1/trade/marginType",
            _ => "/openApi/swap/v2/trade/marginType",
        };
        let mode = match mode {
            MarginMode::Cross => "CROSSED",
            MarginMode::Isolated => "ISOLATED",
        };
        let params = vec![
            ("symbol", instrument.native.clone()),
            ("marginType", mode.to_owned()),
        ];
        self.api.post::<IgnoredAny>(path, params).await?;
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contract(symbol).await?;
        self.keep_mode(None);
        self.read_mode().await
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contract(symbol).await?;
        self.keep_mode(None);
        let dual = (mode == PositionMode::Hedge).to_string();
        let params = vec![("dualSidePosition", dual)];
        self.api
            .post::<IgnoredAny>("/openApi/swap/v1/positionSide/dual", params)
            .await?;
        Ok(())
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let instrument = &order.instrument;
        let params = self.order_params(order).await?;
        let result = self
            .api
            .post::<Value>(self.order_path(instrument), params)
            .await;
        // Whatever cannot be read after sending leaves the order in doubt.
        let unknown = |message: String| {
            ExchangeError::new(
                tradersdk_core::exchange::ErrorKind::OutcomeUnknown,
                NAME,
                message,
            )
            .with_client_order_id(order.client_id())
        };
        let data = match self.check_mode(result) {
            Ok(data) => data,
            Err(error) if error.kind() == tradersdk_core::exchange::ErrorKind::InvalidResponse => {
                return Err(unknown(error.to_string()))
            }
            Err(error) => return Err(error),
        };
        let row = single(data).map_err(|error| unknown(error.to_string()))?;
        let id = row
            .id()
            .ok_or_else(|| unknown("the answer has no order id".to_owned()))?;
        let mut ack = OrderAck::new(order, id);
        if instrument.market_type != MarketType::Spot {
            ack.client_order_id = Some(contract_client_id(order.client_id()));
        }
        let (status, raw) = row.status();
        if !raw.is_empty() {
            ack.status = status;
        }
        ack.filled = row.filled(instrument);
        ack.avg_price = row.average();
        ack.ts_us = row.time_us();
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
            return Err(ExchangeError::invalid_order(NAME, "nothing to change"));
        }
        let price = price.map(|price| instrument.nearest_price(price));
        let quantity = quantity.map(|quantity| instrument.round_qty(quantity));
        match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => self.edit_spot(&instrument, id, quantity, price).await,
            (_, InstrumentKind::Inverse) => Err(self.unsupported("changing a coin margined order")),
            _ => {
                let row = self.read_order(&instrument, id).await?;
                let book = self.book().await?;
                let old = row.order(Names { book: &book }, Some(&instrument))?;
                // Only a smaller size keeps the order and its place in the queue.
                let smaller = quantity
                    .zip(old.quantity)
                    .is_some_and(|(new, old)| new < old);
                if price.is_some_and(|price| old.price != Some(price)) || !smaller {
                    return self.replace(&instrument, id, &old, quantity, price).await;
                }
                let mut params = named(&instrument, id);
                if let Some(quantity) = quantity {
                    params.push(("quantity", plain(quantity)));
                }
                let data: Value = self
                    .api
                    .post("/openApi/swap/v1/trade/amend", params)
                    .await?;
                EditAck::kept(
                    NAME,
                    id,
                    text(&data["orderId"]),
                    text(&data["clientOrderId"]),
                )
            }
        }
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let params = named(&instrument, id);
        match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => {
                self.api
                    .post::<IgnoredAny>("/openApi/spot/v1/trade/cancel", params)
                    .await?;
            }
            (_, InstrumentKind::Inverse) => {
                self.api
                    .delete::<IgnoredAny>("/openApi/cswap/v1/trade/cancelOrder", params)
                    .await?;
            }
            _ => {
                self.api.delete::<IgnoredAny>(SWAP_ORDER, params).await?;
            }
        }
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let params: Params = instrument
            .iter()
            .map(|instrument| ("symbol", instrument.native.clone()))
            .collect();
        if self.spot() {
            let path = "/openApi/spot/v1/trade/cancelOpenOrders";
            self.api.post::<IgnoredAny>(path, params).await?;
            return Ok(());
        }
        for coin in self.contract_families(instrument.as_deref()) {
            if !coin {
                let data: Value = self
                    .api
                    .delete("/openApi/swap/v2/trade/allOpenOrders", params.clone())
                    .await?;
                if let Some(failed) = data["failed"].as_array().filter(|f| !f.is_empty()) {
                    return Err(refused(
                        "some orders were not cancelled",
                        &failed.len().into(),
                    ));
                }
                continue;
            }
            // The coin margined call takes one symbol at a time.
            let natives: Vec<String> = match &instrument {
                Some(instrument) => vec![instrument.native.clone()],
                None => {
                    let data: Value = self
                        .api
                        .get("/openApi/cswap/v1/trade/openOrders", Vec::new())
                        .await?;
                    let mut natives = rows(data, "orders")?
                        .iter()
                        .map(|row| {
                            text(&row["symbol"])
                                .ok_or_else(|| unreadable("an order without a symbol"))
                        })
                        .collect::<ExchangeResult<Vec<_>>>()?;
                    natives.sort();
                    natives.dedup();
                    natives
                }
            };
            for native in natives {
                let path = "/openApi/cswap/v1/trade/allOpenOrders";
                self.api
                    .post::<IgnoredAny>(path, vec![("symbol", native)])
                    .await?;
            }
        }
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let row = self.read_order(&instrument, id).await?;
        let book = self.book().await?;
        row.order(Names { book: &book }, Some(&instrument))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.book().await?;
        let names = Names { book: &book };
        let instrument = symbol.map(|symbol| names.find(symbol)).transpose()?;
        let params: Params = instrument
            .iter()
            .map(|instrument| ("symbol", instrument.native.clone()))
            .collect();
        let paths: Vec<&str> = match self.spot() {
            true => vec!["/openApi/spot/v1/trade/openOrders"],
            false => self
                .contract_families(instrument.as_deref())
                .into_iter()
                .map(|coin| match coin {
                    true => "/openApi/cswap/v1/trade/openOrders",
                    false => "/openApi/swap/v2/trade/openOrders",
                })
                .collect(),
        };
        let mut orders = Vec::new();
        for path in paths {
            let data: Value = self.api.get(path, params.clone()).await?;
            for value in rows(data, "orders")? {
                let row: OrderRow = serde_json::from_value(value).map_err(unreadable)?;
                orders.push(row.order(names, instrument.as_deref())?);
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
        self.read_order_history(symbol, since_us, limit).await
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
        account::events(self.clone(), buffer).await
    }
}
