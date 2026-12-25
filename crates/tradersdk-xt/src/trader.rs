//! The [`Exchange`] of XT.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::{percent_encode, Method, Mode};
use tradersdk_core::models::{MarginMode, OrderSide, OrderType, PositionSide, TimeInForce};
use tradersdk_core::{num, Credentials};

use crate::api::{Access, Api, Params};
use crate::config::{NAME, SPOT_HTTP};
use crate::wire::*;
use crate::{account, history};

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
]);

/// XT takes a letter, a digit or `_`, from 4 to 22 of them.
const CLIENT_ID: ClientIdRule = ClientIdRule::new(ClientIdFormat::Alphanumeric, 22);
const CLIENT_ID_MIN: usize = 4;

/// A market buy on spot is ordered in money, a market sell in coins.
const SPOT_RULES: OrderRules = OrderRules {
    spot_market_buy: MarketUnit::Quote,
    reduce_only: false,
    position_side: false,
    client_id: Some(CLIENT_ID),
    ..OrderRules::BASIC
};

/// The contracts API has no `reduceOnly`: an order names the position it acts
/// on. The page that places an order does not let it choose the price an
/// attached exit watches, so only the last price is offered.
const SWAP_RULES: OrderRules = OrderRules {
    trigger_by: &[TriggerBy::Last],
    attached_exits: true,
    client_id: Some(CLIENT_ID),
    ..OrderRules::BASIC
};

/// The most levels asked of a contract book. The reference page names 50, the
/// guide to the book stream 500, and XT serves 500.
const FUTURES_DEPTH: u32 = 500;

/// Rows of one page when an order is looked up by its client id.
const LOOKUP_PAGE: usize = 100;

/// XT: the spot market, or the USDT margined perpetual contracts.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about XT:
///
/// - Orders go over HTTP: the exchange has no WebSocket method for them. Their
///   statuses and fills come from the private stream.
/// - Longs and shorts of a contract are always held apart. A sell without
///   `reduce_only` and without a position side opens a short position, a buy a
///   long one. An order that only reduces names the position it closes.
/// - A take profit and a stop loss go with a contract order. They leave at the
///   market price and watch the last price. Spot orders cannot have them.
/// - A market buy on spot is ordered in quote money, a market sell in coins.
/// - A client id has 4 to 22 letters, digits or `_`. Contracts are cancelled and
///   changed by the id of the exchange only, so a client id costs one more read.
/// - [`edit_order`](Exchange::edit_order) of a contract order sends its take
///   profit and stop loss again, so that they stay.
/// - Cancelling all orders covers plain orders. The documentation does not say
///   whether it covers trigger orders, which have cancel calls of their own.
/// - The private stream may leave out the id of a contract fill. Such a fill
///   gets an id made of its order, time, price and size, which differs from the
///   id in [`fills`](Exchange::fills). Fills of the spot stream have no fee.
/// - There is no test network and no history of open interest.
#[derive(Clone)]
pub struct XtTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl XtTrader {
    /// XT has no test environment: a config that asks for one is refused.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        config.choose(NAME, SPOT_HTTP, None)?;
        Self::build(config)
    }

    /// A trader with API keys. Empty keys leave it public only. With
    /// `testnet` every call fails, because XT has no test environment.
    ///
    /// # Panics
    ///
    /// When the HTTP client cannot start.
    pub fn new(api_key: &str, api_secret: &str, testnet: bool, market_type: MarketType) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            config = config.credentials(Credentials::new(api_key, api_secret));
        }
        Self::build(config).expect("the HTTP client starts")
    }

    fn build(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    pub(crate) fn is_spot(&self) -> bool {
        self.api.config().market_type == MarketType::Spot
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.is_spot() {
            true => Err(self.unsupported(call)),
            false => Ok(()),
        }
    }

    /// The instrument of `symbol`, when a call takes one.
    pub(crate) async fn scope(
        &self,
        symbol: Option<&str>,
    ) -> ExchangeResult<Option<Arc<Instrument>>> {
        match symbol {
            Some(symbol) => Ok(Some(self.instrument(symbol).await?)),
            None => Ok(None),
        }
    }

    pub(crate) async fn public<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> ExchangeResult<T> {
        self.get(Access::Public, path, query).await
    }

    /// A read of the API of this market.
    pub(crate) async fn get<T: serde::de::DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        query: &[(&str, String)],
    ) -> ExchangeResult<T> {
        let params = Params::query(query);
        match self.is_spot() {
            true => {
                self.api
                    .spot(Method::Get, Mode::Read, access, path, params)
                    .await
            }
            false => {
                self.api
                    .futures(Method::Get, Mode::Read, access, path, params)
                    .await
            }
        }
    }

    /// A signed POST of the contracts API with a JSON body.
    async fn contract_post(&self, mode: Mode, path: &str, body: &Value) -> ExchangeResult<Value> {
        self.api
            .futures(Method::Post, mode, Access::Signed, path, Params::body(body))
            .await
    }

    /// The order as XT has it, of this instrument.
    async fn spot_order(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<SpotOrder> {
        let order: Option<SpotOrder> = match id {
            OrderId::Exchange(id) => {
                let path = format!("/v4/order/{}", percent_encode(id));
                self.get(Access::Signed, &path, &[]).await?
            }
            OrderId::Client(id) => {
                let query = [("clientOrderId", id.clone())];
                self.get(Access::Signed, "/v4/order", &query).await?
            }
        };
        order
            .filter(|order| order.symbol == instrument.native)
            .ok_or_else(|| not_found(instrument, id))
    }

    async fn contract_order(
        &self,
        instrument: &Instrument,
        id: &OrderId,
    ) -> ExchangeResult<ContractOrder> {
        if let OrderId::Exchange(order_id) = id {
            let query = [("orderId", order_id.clone())];
            let order: Option<ContractOrder> = self
                .get(Access::Signed, "/future/trade/v1/order/detail", &query)
                .await?;
            return order
                .filter(|order| order.symbol == instrument.native)
                .ok_or_else(|| not_found(instrument, id));
        }
        // The list shows one group of states at a time, and only new orders
        // unless told otherwise.
        for state in ["UNFINISHED", "HISTORY"] {
            for page in 1.. {
                let query = [
                    ("clientOrderId", id.as_str().to_owned()),
                    ("symbol", instrument.native.clone()),
                    ("state", state.to_owned()),
                    ("page", page.to_string()),
                    ("size", LOOKUP_PAGE.to_string()),
                ];
                let rows: Page<ContractOrder> = self
                    .get(Access::Signed, "/future/trade/v1/order/list", &query)
                    .await?;
                let seen = page * LOOKUP_PAGE;
                let more = rows.items.len() == LOOKUP_PAGE
                    && rows.total.is_none_or(|total| (seen as i64) < total);
                let found = rows.items.into_iter().find(|order| {
                    order.symbol == instrument.native
                        && order.client_order_id.as_deref() == Some(id.as_str())
                });
                if let Some(order) = found {
                    return Ok(order);
                }
                if !more {
                    break;
                }
            }
        }
        Err(not_found(instrument, id))
    }

    /// The id XT knows an order by.
    async fn exchange_id(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<String> {
        Ok(match id {
            OrderId::Exchange(id) => id.clone(),
            OrderId::Client(_) if self.is_spot() => self.spot_order(instrument, id).await?.order_id,
            OrderId::Client(_) => self.contract_order(instrument, id).await?.order_id,
        })
    }

    async fn submit_spot(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        if order.take_profit.is_some() || order.stop_loss.is_some() {
            return Err(self.unsupported("a take profit or stop loss on spot"));
        }
        if order.reduce_only || order.position_side.is_some() {
            return Err(self.unsupported("positions on spot"));
        }
        let mut body = Map::new();
        body.insert("symbol".into(), json!(order.instrument.native));
        body.insert("clientOrderId".into(), json!(order.client_order_id));
        body.insert("side".into(), json!(side_word(order.side)));
        body.insert("bizType".into(), json!("SPOT"));
        let time_in_force = match order.order_type {
            OrderType::Limit => tif_word(order.time_in_force),
            // A market order takes what the book has. The symbols that say what
            // they accept name GTC and IOC, so all or nothing is sent only when
            // the caller asks for it.
            OrderType::Market => match order.time_in_force {
                TimeInForce::FOK => "FOK",
                _ => "IOC",
            },
            _ => return Err(self.unsupported("this order type")),
        };
        body.insert("type".into(), json!(type_word(order.order_type)));
        body.insert("timeInForce".into(), json!(time_in_force));
        match order.amount {
            Amount::Base(quantity) => body.insert("quantity".into(), json!(num::plain(quantity))),
            Amount::Quote(amount) => body.insert("quoteQty".into(), json!(num::plain(amount))),
        };
        if let Some(price) = order.price {
            body.insert("price".into(), json!(num::plain(price)));
        }
        let body = Value::Object(body);
        let created: Created = self
            .api
            .spot(
                Method::Post,
                Mode::Write,
                Access::Signed,
                "/v4/order",
                Params::body(&body),
            )
            .await
            .map_err(|error| error.with_client_order_id(order.client_id()))?;
        Ok(OrderAck::new(order, created.order_id))
    }

    async fn submit_contract(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let Some(contracts) = order.contracts() else {
            return Err(ExchangeError::invalid_order(
                NAME,
                "a contract order needs a size in coins",
            ));
        };
        let position = match order.position_side {
            Some(position) => position,
            None => match (order.side, order.reduce_only) {
                (OrderSide::Buy, false) | (OrderSide::Sell, true) => PositionSide::Long,
                (OrderSide::Sell, false) | (OrderSide::Buy, true) => PositionSide::Short,
            },
        };
        if order.reduce_only && !closes(order.side, position) {
            return Err(ExchangeError::invalid_order(
                NAME,
                "this order would open the position it was told only to reduce",
            ));
        }
        if !matches!(order.order_type, OrderType::Market | OrderType::Limit) {
            return Err(self.unsupported("this order type"));
        }
        let mut body = Map::new();
        body.insert("symbol".into(), json!(order.instrument.native));
        body.insert("clientOrderId".into(), json!(order.client_order_id));
        body.insert("orderSide".into(), json!(side_word(order.side)));
        body.insert("positionSide".into(), json!(position_word(position)));
        body.insert("orderType".into(), json!(type_word(order.order_type)));
        body.insert("origQty".into(), json!(num::plain(contracts)));
        if order.order_type == OrderType::Limit
            || matches!(order.time_in_force, TimeInForce::IOC | TimeInForce::FOK)
        {
            body.insert("timeInForce".into(), json!(tif_word(order.time_in_force)));
        }
        if let Some(price) = order.price {
            body.insert("price".into(), json!(num::plain(price)));
        }
        for (exit, field) in [
            (&order.take_profit, "triggerProfitPrice"),
            (&order.stop_loss, "triggerStopPrice"),
        ] {
            let Some(exit) = exit else { continue };
            // An exit that travels with the order leaves at the market price
            // and watches the last one.
            if exit.order_price.is_some() {
                return Err(ExchangeError::invalid_order(
                    NAME,
                    "a take profit or stop loss of an order cannot have a limit price",
                ));
            }
            if exit.trigger_by != TriggerBy::Last {
                return Err(self.unsupported("an exit that watches the mark or index price"));
            }
            body.insert(field.into(), json!(num::plain(exit.trigger_price)));
        }
        let created = self
            .contract_post(
                Mode::Write,
                "/future/trade/v1/order/create",
                &Value::Object(body),
            )
            .await
            .map_err(|error| error.with_client_order_id(order.client_id()))?;
        match id_of(&created) {
            Some(id) => Ok(OrderAck::new(order, id)),
            // The order was taken, but nothing names it.
            None => Err(ExchangeError::new(
                ErrorKind::OutcomeUnknown,
                NAME,
                "the order was accepted without an id",
            )
            .with_client_order_id(order.client_id())),
        }
    }

    async fn depth(&self, instrument: &Instrument, depth: u32) -> ExchangeResult<OrderBook> {
        let levels = |rows: Vec<Level>| -> Vec<BookLevel> {
            rows.into_iter()
                .take(depth.max(1) as usize)
                .map(|Level(price, size)| BookLevel {
                    price,
                    quantity: match instrument.market_type == MarketType::Spot {
                        true => size,
                        false => instrument.from_contracts(size),
                    },
                })
                .collect()
        };
        let symbol = ("symbol", instrument.native.clone());
        let (bids, asks, sequence, ts_us) = if self.is_spot() {
            let query = [symbol, ("limit", depth.clamp(1, 500).to_string())];
            let book: SpotBook = self.public("/v4/public/depth", &query).await?;
            (book.bids, book.asks, book.last_update_id, book.timestamp)
        } else {
            let level = depth.clamp(1, FUTURES_DEPTH).to_string();
            let query = [symbol, ("level", level)];
            let book: ContractBook = self
                .public("/future/market/v1/public/q/depth", &query)
                .await?;
            (book.b, book.a, book.u, book.t)
        };
        Ok(OrderBook {
            symbol: instrument.symbol.clone(),
            bids: levels(bids),
            asks: levels(asks),
            sequence: u64::try_from(sequence).ok(),
            ts_us,
        })
    }
}

/// The answer to a spot order.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Created {
    #[serde(with = "num::text")]
    order_id: String,
}

/// An order id that stands alone, as a string or a number.
fn id_of(result: &Value) -> Option<String> {
    match result {
        Value::String(id) if !id.is_empty() => Some(id.clone()),
        Value::Number(id) => Some(id.to_string()),
        _ => None,
    }
}

fn not_found(instrument: &Instrument, id: &OrderId) -> ExchangeError {
    ExchangeError::new(
        ErrorKind::OrderNotFound,
        NAME,
        format!("no order {} on {}", id.as_str(), instrument.symbol),
    )
}

fn side_word(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    }
}

fn position_word(position: PositionSide) -> &'static str {
    match position {
        PositionSide::Long => "LONG",
        PositionSide::Short => "SHORT",
    }
}

fn type_word(order_type: OrderType) -> &'static str {
    match order_type {
        OrderType::Market => "MARKET",
        _ => "LIMIT",
    }
}

fn tif_word(time_in_force: TimeInForce) -> &'static str {
    match time_in_force {
        TimeInForce::GTC => "GTC",
        TimeInForce::IOC => "IOC",
        TimeInForce::FOK => "FOK",
        TimeInForce::PostOnly | TimeInForce::GTX => "GTX",
    }
}

#[async_trait]
impl Exchange for XtTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.config().market_type
    }

    fn capabilities(&self) -> Capabilities {
        match self.is_spot() {
            true => SPOT,
            false => SWAP,
        }
    }

    fn order_rules(&self) -> OrderRules {
        match self.is_spot() {
            true => SPOT_RULES,
            false => SWAP_RULES,
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let mut instruments = Vec::new();
        if self.is_spot() {
            let list: SpotSymbols = self.public("/v4/public/symbol", &[]).await?;
            for row in list.symbols {
                let name = row["symbol"].as_str().unwrap_or("?").to_owned();
                let read = serde_json::from_value::<SpotSymbol>(row)
                    .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                    .and_then(SpotSymbol::instrument);
                match read {
                    Ok(instrument) => instruments.push(instrument),
                    Err(error) => tracing::warn!("xt: {name} is left out: {error}"),
                }
            }
        } else {
            let rows: Vec<Value> = self
                .public("/future/market/v1/public/symbol/list", &[])
                .await?;
            for row in rows {
                let name = row["symbol"].as_str().unwrap_or("?").to_owned();
                match serde_json::from_value::<Contract>(row) {
                    Ok(contract) if contract.is_linear_perpetual() => {
                        instruments.push(contract.instrument());
                    }
                    Ok(_) => {}
                    Err(error) => tracing::warn!("xt: {name} is left out: {error}"),
                }
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        if self.is_spot() {
            let time: SpotTime = self.public("/v4/public/time", &[]).await?;
            return Ok(time.server_time);
        }
        #[derive(Deserialize)]
        struct Time(#[serde(with = "num::ms")] i64);
        let time: Time = self.public("/future/market/v1/public/time", &[]).await?;
        Ok(time.0)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let query = [("symbol", instrument.native.clone())];
        if !self.is_spot() {
            let ticker: ContractTicker = self
                .public("/future/market/v1/public/q/agg-ticker", &query)
                .await?;
            return Ok(ticker.ticker(&instrument));
        }
        // The day's numbers and the best prices are two lists.
        let (day, best) = tokio::try_join!(
            self.public::<Vec<SpotTicker>>("/v4/public/ticker", &query),
            self.public::<Vec<SpotBest>>("/v4/public/ticker/book", &query),
        )?;
        let mut ticker = day
            .into_iter()
            .next()
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, symbol))?
            .ticker(&instrument.symbol);
        if let Some(best) = best.into_iter().next() {
            best.add_to(&mut ticker);
        }
        Ok(ticker)
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        if !self.is_spot() {
            return self.ticker(symbol).await;
        }
        let instrument = self.instrument(symbol).await?;
        let query = [("symbol", instrument.native.clone())];
        let best: Vec<SpotBest> = self.public("/v4/public/ticker/book", &query).await?;
        let mut ticker = Ticker {
            symbol: instrument.symbol.clone(),
            ..Ticker::default()
        };
        best.into_iter()
            .next()
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, symbol))?
            .add_to(&mut ticker);
        Ok(ticker)
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        self.depth(&instrument, depth).await
    }

    async fn candles(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let instrument = self.instrument(symbol).await?;
        history::candles(self, &instrument, interval, since_us, limit).await
    }

    async fn public_trades(&self, symbol: &str, limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        let instrument = self.instrument(symbol).await?;
        let symbol = ("symbol", instrument.native.clone());
        let count = limit.clamp(1, 1000).to_string();
        let mut trades: Vec<PublicTrade> = if self.is_spot() {
            let query = [symbol, ("limit", count)];
            let rows: Vec<SpotTrade> = self.public("/v4/public/trade/recent", &query).await?;
            rows.into_iter()
                .map(|row| row.trade(&instrument.symbol))
                .collect()
        } else {
            let query = [symbol, ("num", count)];
            let rows: Vec<ContractTrade> = self
                .public("/future/market/v1/public/q/deal", &query)
                .await?;
            rows.into_iter()
                .map(|row| row.trade(&instrument))
                .collect::<ExchangeResult<_>>()?
        };
        // XT lists the newest first.
        trades.reverse();
        trades.sort_by_key(|trade| trade.ts_us);
        history::newest(&mut trades, limit);
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding_rate")?;
        let instrument = self.instrument(symbol).await?;
        let query = [("symbol", instrument.native.clone())];
        let funding: Funding = self
            .public("/future/market/v1/public/q/funding-rate", &query)
            .await?;
        Ok(funding.rate(&instrument.symbol))
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        self.contracts_only("funding_history")?;
        let instrument = self.instrument(symbol).await?;
        history::funding(self, &instrument, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        self.contracts_only("open_interest")?;
        let instrument = self.instrument(symbol).await?;
        let query = [("symbol", instrument.native.clone())];
        let interest: Interest = self
            .public("/future/market/v1/public/contract/open-interest", &query)
            .await?;
        Ok(interest.interest(&instrument.symbol))
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        if self.is_spot() {
            let account: SpotBalances = self.get(Access::Signed, "/v4/balances", &[]).await?;
            let assets = account
                .assets
                .into_iter()
                .map(SpotBalance::balance)
                .filter(|asset| !asset.total.is_zero())
                .collect();
            return Ok(Balances {
                assets,
                ..Balances::default()
            });
        }
        let rows: Vec<ContractBalance> = self
            .get(Access::Signed, "/future/user/v1/balance/list", &[])
            .await?;
        let assets: Vec<AssetBalance> = rows
            .into_iter()
            .map(ContractBalance::balance)
            .filter(|asset| !asset.total.is_zero() || !asset.available.is_zero())
            .collect();
        let usdt = assets.iter().find(|asset| asset.asset == "USDT");
        Ok(Balances {
            available: usdt.map(|asset| asset.available),
            currency: usdt.map(|asset| asset.asset.clone()),
            equity: None,
            assets,
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let instrument = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let names = Names(&book);
        let query: Vec<(&str, String)> = instrument
            .iter()
            .map(|instrument| ("symbol", instrument.native.clone()))
            .collect();
        let rows: Vec<ContractPosition> = self
            .get(Access::Signed, "/future/user/v1/position", &query)
            .await?;
        let mut positions = Vec::new();
        for row in rows {
            let wanted = instrument
                .as_ref()
                .is_none_or(|instrument| row.symbol == instrument.native);
            if wanted {
                positions.extend(row.position(&names)?);
            }
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("set_leverage")?;
        let instrument = self.instrument(symbol).await?;
        // Longs and shorts have a leverage each.
        for position in ["LONG", "SHORT"] {
            let body = json!({
                "symbol": instrument.native,
                "positionSide": position,
                "leverage": leverage,
            });
            self.contract_post(
                Mode::Write,
                "/future/user/v1/position/adjust-leverage",
                &body,
            )
            .await?;
        }
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("set_margin_mode")?;
        let instrument = self.instrument(symbol).await?;
        let margin = match mode {
            MarginMode::Cross => "CROSSED",
            MarginMode::Isolated => "ISOLATED",
        };
        for position in ["LONG", "SHORT"] {
            let body = json!({
                "symbol": instrument.native,
                "positionSide": position,
                "positionType": margin,
            });
            self.contract_post(Mode::Write, "/future/user/v1/position/change-type", &body)
                .await?;
        }
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position_mode")?;
        self.instrument(symbol).await?;
        Ok(PositionMode::Hedge)
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("set_position_mode")?;
        self.instrument(symbol).await?;
        match mode {
            PositionMode::Hedge => Ok(()),
            PositionMode::OneWay => Err(self.unsupported("one position per contract")),
        }
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        if order.client_id().len() < CLIENT_ID_MIN {
            return Err(ExchangeError::invalid_order(
                NAME,
                "a client order id has at least 4 characters",
            ));
        }
        match self.is_spot() {
            true => self.submit_spot(order).await,
            false => self.submit_contract(order).await,
        }
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let instrument = self.instrument(symbol).await?;
        let quantity = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        for (field, value) in [("size", quantity), ("price", price)] {
            if value.is_some_and(|value| value <= Decimal::ZERO) {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                return Err(ExchangeError::invalid_order(NAME, message));
            }
        }
        let missing = || ExchangeError::invalid_response(NAME, "an order without size or price");
        // XT wants the size and the price every time: what was not given is
        // read from the order.
        if self.is_spot() {
            let (order_id, size, limit) = match (id, quantity, price) {
                (OrderId::Exchange(id), Some(size), Some(limit)) => (id.clone(), size, limit),
                _ => {
                    let order = self.spot_order(&instrument, id).await?;
                    let size = quantity.or(order.orig_qty).ok_or_else(missing)?;
                    let limit = price.or(order.price).ok_or_else(missing)?;
                    (order.order_id, size, limit)
                }
            };
            let path = format!("/v4/order/{}", percent_encode(&order_id));
            let body = json!({
                "orderId": order_id,
                "price": num::plain(limit),
                "quantity": num::plain(size),
            });
            let answer: Value = self
                .api
                .spot(
                    Method::Put,
                    Mode::Write,
                    Access::Signed,
                    &path,
                    Params::body(&body),
                )
                .await?;
            let new_id = id_of(&answer["orderId"]);
            return EditAck::kept(NAME, id, new_id.or(Some(order_id)), None);
        }
        // The order is always read: its exits are sent again, so that a change
        // of size or price does not remove them.
        let order = self.contract_order(&instrument, id).await?;
        let contracts = quantity
            .map(|size| instrument.to_contracts(size))
            .or(order.orig_qty)
            .ok_or_else(missing)?;
        let limit = price.or(order.price).ok_or_else(missing)?;
        let mut body = json!({
            "orderId": order.order_id,
            "price": num::plain(limit),
            "origQty": num::plain(contracts),
        });
        for (field, value) in [
            ("triggerProfitPrice", order.trigger_profit_price),
            ("triggerStopPrice", order.trigger_stop_price),
        ] {
            if let Some(value) = value.filter(|value| *value > Decimal::ZERO) {
                body[field] = json!(num::plain(value));
            }
        }
        self.contract_post(Mode::Write, "/future/trade/v1/order/update", &body)
            .await?;
        EditAck::kept(NAME, id, Some(order.order_id), order.client_order_id)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let order_id = self.exchange_id(&instrument, id).await?;
        if self.is_spot() {
            let path = format!("/v4/order/{}", percent_encode(&order_id));
            let _: Value = self
                .api
                .spot(
                    Method::Delete,
                    Mode::Write,
                    Access::Signed,
                    &path,
                    Params::default(),
                )
                .await?;
            return Ok(());
        }
        let body = json!({"orderId": order_id});
        self.contract_post(Mode::Write, "/future/trade/v1/order/cancel", &body)
            .await
            .map_err(|error| match error.code() {
                // XT answers this for an order that is not there.
                Some("invalid_params") => error.with_kind(ErrorKind::OrderNotFound),
                _ => error,
            })?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let instrument = self.scope(symbol).await?;
        if !self.is_spot() {
            // An empty symbol means every contract.
            let native = instrument.as_ref().map_or("", |found| &found.native);
            let body = json!({"symbol": native});
            self.contract_post(Mode::Write, "/future/trade/v1/order/cancel-all", &body)
                .await?;
            return Ok(());
        }
        let mut body = json!({"bizType": "SPOT"});
        if let Some(instrument) = &instrument {
            body["symbol"] = json!(instrument.native);
        }
        let _: Value = self
            .api
            .spot(
                Method::Delete,
                Mode::Write,
                Access::Signed,
                "/v4/open-order",
                Params::body(&body),
            )
            .await?;
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        match self.is_spot() {
            true => self.spot_order(&instrument, id).await?.order(&Names(&book)),
            false => self
                .contract_order(&instrument, id)
                .await?
                .order(&Names(&book)),
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let instrument = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let names = Names(&book);
        let native = instrument.as_ref().map(|found| found.native.clone());
        let mut orders = Vec::new();
        if self.is_spot() {
            let mut query = vec![("bizType", "SPOT".to_owned())];
            query.extend(native.clone().map(|native| ("symbol", native)));
            let rows: Vec<SpotOrder> = self.get(Access::Signed, "/v4/open-order", &query).await?;
            for row in rows {
                orders.push(row.order(&names)?);
            }
        } else {
            let body = match &native {
                Some(native) => json!({"symbol": native}),
                None => json!({}),
            };
            let answer = self
                .contract_post(Mode::Read, "/future/trade/v1/order/list-open-order", &body)
                .await?;
            for row in rows_of(answer) {
                let row: ContractOrder = serde_json::from_value(row)
                    .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))?;
                if native.as_ref().is_none_or(|native| row.symbol == *native) {
                    orders.push(row.order(&names)?);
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
        let instrument = self.scope(symbol).await?;
        history::orders(self, instrument.as_deref(), since_us, limit).await
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let instrument = self.scope(symbol).await?;
        history::fills(self, instrument.as_deref(), since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(account::Feed::new(self.clone()), buffer).await
    }
}

/// The documentation shows one order where a list is expected, so both shapes
/// are read, and a page as well.
fn rows_of(answer: Value) -> Vec<Value> {
    match answer {
        Value::Array(rows) => rows,
        Value::Object(mut fields) => match fields.remove("items") {
            Some(Value::Array(rows)) => rows,
            _ if fields.contains_key("orderId") => vec![Value::Object(fields)],
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}
