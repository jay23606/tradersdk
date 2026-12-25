//! The exchange interface over the HTTP API.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::IgnoredAny;
use tokio::sync::Mutex;
use tradersdk_core::exchange::*;
use tradersdk_core::http::Method;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{Access, Api, Params};
use crate::config::NAME;
use crate::wire::{
    AlgoRow, DayRow, FundingInfo, HedgeMode, InterestNow, Listed, Listing, Margin, MarkRow, Names,
    OrderRow, PositionRow, ServerTime, Settings, TopRow, TradeRow, Wallet, ALGO,
};

/// Path of the conditional orders on contracts.
const ALGO_ORDER: &str = "/fapi/v1/algoOrder";

/// How often a contract pays funding unless the list says otherwise.
const FUNDING_HOURS: i64 = 8;
const HOUR_US: i64 = 3_600_000_000;

/// How long the list of funding intervals is used.
const INTERVALS_FRESH: Duration = Duration::from_secs(3_600);

/// Codes that say a setting has the wanted value already.
const MARGIN_MODE_IS_SET: &str = "-4046";
const POSITION_MODE_IS_SET: &str = "-4059";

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
    Capability::EditOrder,
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::OpenInterestHistory,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
]);

/// When the intervals were read, and the hours between payments by contract.
type Intervals = Option<(Instant, HashMap<String, i64>)>;

/// Binance: a spot account, or a futures account with USD-margined perpetuals.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about Binance:
///
/// - Orders, changes and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders). The request that cancels all
///   orders goes over HTTP.
/// - Conditional orders on contracts live apart from the others and have their
///   own numbers. Their ids start with `algo-`. A client id is looked for among
///   the ordinary orders first.
/// - [`edit_order`](Exchange::edit_order) changes limit orders on contracts.
///   A conditional order and a spot order have to be cancelled and placed anew.
/// - [`order_history`](Exchange::order_history) and [`fills`](Exchange::fills)
///   need a symbol, and so they are not supported for the whole account.
/// - Contracts keep orders that ended without a fill for three days, the others
///   for ninety. Without a start the history goes back a week. On the spot
///   market it gives at most the 1000 newest entries then.
/// - In the hedge mode every order on a contract has to name its position side.
/// - Fees are on the fills. An order does not have the sum of them.
#[derive(Clone)]
pub struct BinanceTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    intervals: Arc<Mutex<Intervals>>,
}

/// A place where an order can be, and its name there.
struct Place<'a> {
    path: &'static str,
    field: &'static str,
    id: &'a str,
}

impl Place<'_> {
    fn is_algo(&self) -> bool {
        self.path == ALGO_ORDER
    }

    fn params(&self, instrument: &Instrument) -> Params {
        let params = match self.is_algo() {
            true => Params::default(),
            false => Params::of(&instrument.native),
        };
        params.set(self.field, self.id)
    }
}

impl BinanceTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
            intervals: Arc::default(),
        })
    }

    /// Connect with an API key. An empty key or secret leaves the public calls.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`BinanceTrader::with_config`] returns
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

    pub(crate) fn is_spot(&self) -> bool {
        self.market_type() == MarketType::Spot
    }

    /// The path of a request that both markets have.
    pub(crate) fn path(&self, name: &str) -> String {
        match self.market_type() {
            MarketType::Spot => format!("/api/v3/{name}"),
            MarketType::Swap => format!("/fapi/v1/{name}"),
        }
    }

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names {
            book,
            market: self.market_type(),
        }
    }

    /// The instrument of a list that Binance has by instrument only.
    async fn only_of(&self, symbol: Option<&str>, call: &str) -> ExchangeResult<Arc<Instrument>> {
        match symbol {
            Some(symbol) => self.instrument(symbol).await,
            None => Err(self.unsupported(&format!("{call} without a symbol"))),
        }
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    /// The places to look for an order in, one after another.
    fn places<'a>(&self, id: &'a OrderId) -> Vec<Place<'a>> {
        let orders = match self.market_type() {
            MarketType::Spot => "/api/v3/order",
            MarketType::Swap => "/fapi/v1/order",
        };
        let place = |path, field, id| Place { path, field, id };
        match id {
            OrderId::Exchange(id) => match id.strip_prefix(ALGO) {
                Some(id) if !self.is_spot() => vec![place(ALGO_ORDER, "algoId", id)],
                _ => vec![place(orders, "orderId", id)],
            },
            OrderId::Client(id) => {
                let mut places = vec![place(orders, "origClientOrderId", id.as_str())];
                if !self.is_spot() {
                    places.push(place(ALGO_ORDER, "clientAlgoId", id));
                }
                places
            }
        }
    }

    /// The open orders, and the open conditional orders of contracts.
    async fn open_rows(
        &self,
        native: Option<&str>,
    ) -> ExchangeResult<(Vec<OrderRow>, Vec<AlgoRow>)> {
        let params = native.map(Params::of).unwrap_or_default();
        let path = self.path("openOrders");
        let read = |weight| {
            self.api
                .get::<Vec<OrderRow>>(Access::Signed, &path, weight, &params)
        };
        if self.is_spot() {
            let weight = if native.is_some() { 6 } else { 80 };
            return Ok((read(weight).await?, Vec::new()));
        }
        let weight = if native.is_some() { 1 } else { 40 };
        let algos = self
            .api
            .get(Access::Signed, "/fapi/v1/openAlgoOrders", weight, &params);
        tokio::try_join!(read(weight), algos)
    }

    /// Time between two funding payments of a contract.
    async fn funding_interval(&self, native: &str) -> ExchangeResult<i64> {
        let mut intervals = self.intervals.lock().await;
        let fresh = intervals
            .as_ref()
            .is_some_and(|(read, _)| read.elapsed() < INTERVALS_FRESH);
        if !fresh {
            let path = "/fapi/v1/fundingInfo";
            let params = Params::default();
            let rows: Vec<FundingInfo> = self.api.get(Access::Public, path, 1, &params).await?;
            let hours = rows
                .into_iter()
                .map(|row| (row.symbol, row.funding_interval_hours));
            *intervals = Some((Instant::now(), hours.collect()));
        }
        let listed = intervals.as_ref().and_then(|(_, hours)| hours.get(native));
        Ok(listed.copied().unwrap_or(FUNDING_HOURS) * HOUR_US)
    }

    /// The best bid and ask of a contract.
    async fn top_row(&self, instrument: &Instrument) -> ExchangeResult<TopRow> {
        let params = Params::of(&instrument.native);
        let path = "/fapi/v1/ticker/bookTicker";
        self.api.get(Access::Public, path, 2, &params).await
    }

    async fn mark_row(&self, instrument: &Instrument) -> ExchangeResult<MarkRow> {
        let params = Params::of(&instrument.native);
        let path = "/fapi/v1/premiumIndex";
        self.api.get(Access::Public, path, 1, &params).await
    }

    /// The path and the parameters of a new order.
    fn new_order(&self, order: &PreparedOrder) -> ExchangeResult<(String, Params)> {
        let spot = self.is_spot();
        let post_only = order.time_in_force == TimeInForce::PostOnly;
        let kind = match (order.order_type, spot) {
            (OrderType::Market, _) => "MARKET",
            (OrderType::Limit, true) if post_only => "LIMIT_MAKER",
            (OrderType::Limit, _) => "LIMIT",
            (OrderType::StopLimit | OrderType::TakeProfitLimit, true) if post_only => {
                return Err(self.unsupported("a post-only order with a trigger"));
            }
            (OrderType::StopMarket, true) => "STOP_LOSS",
            (OrderType::StopLimit, true) => "STOP_LOSS_LIMIT",
            (OrderType::TakeProfitMarket, true) => "TAKE_PROFIT",
            (OrderType::TakeProfitLimit, true) => "TAKE_PROFIT_LIMIT",
            (OrderType::StopMarket, false) => "STOP_MARKET",
            (OrderType::StopLimit, false) => "STOP",
            (OrderType::TakeProfitMarket, false) => "TAKE_PROFIT_MARKET",
            (OrderType::TakeProfitLimit, false) => "TAKE_PROFIT",
            (OrderType::TrailingStop, _) => return Err(self.unsupported("a trailing stop")),
        };
        let algo = !spot && order.trigger_price.is_some();
        let mut params = Params::of(&order.instrument.native)
            .set("side", side_name(order.side))
            .set("type", kind);
        params = match order.amount {
            Amount::Base(size) => params.number("quantity", size),
            Amount::Quote(value) => params.number("quoteOrderQty", value),
        };
        if let Some(price) = order.price {
            params = params.number("price", price);
            if kind != "LIMIT_MAKER" {
                params = params.set("timeInForce", time_name(order.time_in_force));
            }
        }
        if let Some(price) = order.trigger_price {
            params = match algo {
                false => params.number("stopPrice", price),
                true => params
                    .number("triggerPrice", price)
                    .set("workingType", trigger_name(order.trigger_by)?),
            };
        }
        // In the hedge mode the side of the position says what an order closes,
        // and Binance refuses the other mark next to it.
        match order.position_side {
            Some(PositionSide::Long) => params = params.set("positionSide", "LONG"),
            Some(PositionSide::Short) => params = params.set("positionSide", "SHORT"),
            None if order.reduce_only => params = params.set("reduceOnly", true),
            None => {}
        }
        let id = order.client_id();
        Ok(match (algo, spot) {
            (true, _) => (
                ALGO_ORDER.to_owned(),
                params
                    .set("algoType", "CONDITIONAL")
                    .set("clientAlgoId", id),
            ),
            (false, spot) => (
                self.path("order"),
                params
                    .set("newClientOrderId", id)
                    .set("newOrderRespType", if spot { "FULL" } else { "RESULT" }),
            ),
        })
    }
}

#[async_trait]
impl Exchange for BinanceTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.market()
    }

    fn capabilities(&self) -> Capabilities {
        match self.market_type() {
            MarketType::Spot => SPOT,
            MarketType::Swap => SWAP,
        }
    }

    fn order_rules(&self) -> OrderRules {
        let swap = !self.is_spot();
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
            spot_market_buy: MarketUnit::Either,
            spot_market_sell: MarketUnit::Either,
            reduce_only: swap,
            position_side: swap,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 36)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let (weight, params) = match self.market_type() {
            // A third of the whole list of pairs, and all that trade.
            MarketType::Spot => (
                20,
                Params::default()
                    .set("showPermissionSets", false)
                    .set("symbolStatus", "TRADING"),
            ),
            MarketType::Swap => (1, Params::default()),
        };
        let path = self.path("exchangeInfo");
        let found: Listing = self.api.get(Access::Public, &path, weight, &params).await?;
        let mut instruments = Vec::with_capacity(found.symbols.len());
        for row in found.symbols {
            let name = row["symbol"].as_str().unwrap_or("?").to_owned();
            // One listing in a new shape must not take the others away.
            let read = serde_json::from_value::<Listed>(row)
                .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                .and_then(|row| {
                    row.is_covered()
                        .then(|| row.instrument(self.market_type()))
                        .transpose()
                });
            match read {
                Ok(instrument) => instruments.extend(instrument),
                Err(error) => tracing::warn!("binance: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let path = self.path("time");
        let params = Params::default();
        let time: ServerTime = self.api.get(Access::Public, &path, 1, &params).await?;
        Ok(time.server_time)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let params = Params::of(&instrument.native);
        let path = self.path("ticker/24hr");
        let day = self.api.get::<DayRow>(Access::Public, &path, 2, &params);
        let (day, contract) = match self.market_type() {
            MarketType::Spot => (day.await?, None),
            MarketType::Swap => {
                let top = self.top_row(&instrument);
                let (day, top, mark) = tokio::try_join!(day, top, self.mark_row(&instrument))?;
                (day, Some((top, mark)))
            }
        };
        Ok(day.ticker(instrument.symbol.clone(), contract))
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        // The day of a spot pair has them.
        if self.market_type() == MarketType::Spot {
            return self.ticker(symbol).await;
        }
        let instrument = self.instrument(symbol).await?;
        let top = self.top_row(&instrument).await?;
        Ok(top.ticker(instrument.symbol.clone()))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let book = self.api.depth(&instrument.native, depth).await?;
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
        let params = Params::of(&instrument.native).set("limit", limit.min(1_000));
        let weight = if self.is_spot() { 25 } else { 5 };
        let path = self.path("trades");
        let rows: Vec<TradeRow> = self.api.get(Access::Public, &path, weight, &params).await?;
        let trades = rows.into_iter().map(|row| row.trade(&instrument.symbol));
        Ok(trades.collect())
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let (row, interval_us) = tokio::try_join!(
            self.mark_row(&instrument),
            self.funding_interval(&instrument.native)
        )?;
        row.funding(instrument.symbol.clone(), interval_us)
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
        let params = Params::of(&instrument.native);
        let path = "/fapi/v1/openInterest";
        let row: InterestNow = self.api.get(Access::Public, path, 1, &params).await?;
        Ok(row.interest(instrument.symbol.clone()))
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
        if self.is_spot() {
            let params = Params::default().set("omitZeroBalances", true);
            let path = "/api/v3/account";
            let wallet: Wallet = self.api.get(Access::Signed, path, 20, &params).await?;
            return Ok(wallet.into());
        }
        let params = Params::default();
        let path = "/fapi/v3/account";
        let account: Margin = self.api.get(Access::Signed, path, 5, &params).await?;
        Ok(account.into())
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        let params = match symbol {
            Some(symbol) => Params::of(&self.instrument(symbol).await?.native),
            None => Params::default(),
        };
        let path = "/fapi/v3/positionRisk";
        let mut rows: Vec<PositionRow> = self.api.get(Access::Signed, path, 5, &params).await?;
        rows.retain(PositionRow::is_open);
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let path = "/fapi/v1/symbolConfig";
        let settings: Vec<Settings> = self.api.get(Access::Signed, path, 5, &params).await?;
        let names = self.names(&book);
        rows.into_iter()
            .map(|row| {
                let settings = settings.iter().find(|it| it.symbol == row.symbol);
                row.position(names, settings)
            })
            .collect()
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        let params = Params::of(&instrument.native).set("leverage", leverage);
        let path = "/fapi/v1/leverage";
        let answer = self
            .api
            .change::<IgnoredAny>(Method::Post, path, &params)
            .await;
        answer.map(drop)
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let mode = match mode {
            MarginMode::Cross => "CROSSED",
            MarginMode::Isolated => "ISOLATED",
        };
        let params = Params::of(&instrument.native).set("marginType", mode);
        let path = "/fapi/v1/marginType";
        let answer = self
            .api
            .change::<IgnoredAny>(Method::Post, path, &params)
            .await;
        unless_set(answer, MARGIN_MODE_IS_SET)
    }

    async fn position_mode(&self, _symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        let path = "/fapi/v1/positionSide/dual";
        let params = Params::default();
        let mode: HedgeMode = self.api.get(Access::Signed, path, 30, &params).await?;
        Ok(match mode.dual_side_position {
            true => PositionMode::Hedge,
            false => PositionMode::OneWay,
        })
    }

    async fn set_position_mode(&self, _symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        let params = Params::default().set("dualSidePosition", mode == PositionMode::Hedge);
        let path = "/fapi/v1/positionSide/dual";
        let answer = self
            .api
            .change::<IgnoredAny>(Method::Post, path, &params)
            .await;
        unless_set(answer, POSITION_MODE_IS_SET)
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let (path, params) = self.new_order(order)?;
        if path == ALGO_ORDER {
            let row: AlgoRow = self.api.change(Method::Post, &path, &params).await?;
            return Ok(row.ack(OrderAck::new(order, row.id())));
        }
        let row: OrderRow = self.api.change(Method::Post, &path, &params).await?;
        Ok(row.ack(OrderAck::new(order, row.order_id.to_string())))
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        self.contracts_only("a change of an order")?;
        let instrument = self.instrument(symbol).await?;
        let checked = |field: &str, value: Option<Decimal>| match value {
            Some(value) if value <= Decimal::ZERO => {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                Err(ExchangeError::invalid_order(NAME, message))
            }
            value => Ok(value),
        };
        let quantity = checked("size", quantity.map(|size| instrument.round_qty(size)))?;
        let price = checked("price", price.map(|price| instrument.nearest_price(price)))?;
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        // Binance wants all of them, also what stays as it is.
        let now = self.order(symbol, id).await?;
        let limit = now.order_type == Some(OrderType::Limit);
        let (Some(old_quantity), Some(old_price), true) = (now.quantity, now.price, limit) else {
            return Err(self.unsupported("a change of an order that is not a limit order"));
        };
        let mut params = Params::of(&instrument.native)
            .set("orderId", &now.order_id)
            .set("side", side_name(now.side))
            .number("quantity", quantity.unwrap_or(old_quantity))
            .number("price", price.unwrap_or(old_price));
        if now.reduce_only {
            params = params.set("reduceOnly", true);
        }
        let path = self.path("order");
        let row: OrderRow = self.api.change(Method::Put, &path, &params).await?;
        row.edited(id)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let mut answer = Ok(());
        for place in self.places(id) {
            let params = place.params(&instrument);
            let sent = self
                .api
                .change::<IgnoredAny>(Method::Delete, place.path, &params)
                .await;
            answer = sent.map(drop);
            match &answer {
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                _ => break,
            }
        }
        answer
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        // Binance cancels by instrument.
        let natives = match symbol {
            Some(symbol) => BTreeSet::from([self.instrument(symbol).await?.native.clone()]),
            None => {
                let (orders, algos) = self.open_rows(None).await?;
                let algos = algos.into_iter().map(|row| row.symbol);
                orders
                    .into_iter()
                    .map(|row| row.symbol)
                    .chain(algos)
                    .collect()
            }
        };
        let paths: &[&str] = match self.market_type() {
            MarketType::Spot => &["/api/v3/openOrders"],
            MarketType::Swap => &["/fapi/v1/allOpenOrders", "/fapi/v1/algoOpenOrders"],
        };
        // A refusal for one instrument does not leave the others open.
        let mut result = Ok(());
        for native in natives {
            let params = Params::of(&native);
            for path in paths {
                let sent = self
                    .api
                    .change::<IgnoredAny>(Method::Delete, path, &params)
                    .await;
                match sent {
                    // A pair without open orders.
                    Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                    sent => result = result.and(sent.map(drop)),
                }
            }
        }
        result
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        for place in self.places(id) {
            let params = place.params(&instrument);
            let weight = if self.is_spot() { 4 } else { 1 };
            let found = match place.is_algo() {
                true => {
                    let row = self.api.get(Access::Signed, place.path, weight, &params);
                    row.await.and_then(|row: AlgoRow| row.order(names))
                }
                false => {
                    let row = self.api.get(Access::Signed, place.path, weight, &params);
                    row.await.and_then(|row: OrderRow| row.order(names))
                }
            };
            match found {
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                found => return found,
            }
        }
        Err(ExchangeError::new(
            ErrorKind::OrderNotFound,
            NAME,
            format!("no order {} on {}", id.as_str(), instrument.symbol),
        ))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let names = self.names(&book);
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let native = instrument.as_ref().map(|it| it.native.as_str());
        let (orders, algos) = self.open_rows(native).await?;
        let orders = orders.iter().map(|row| row.order(names));
        let algos = algos.iter().map(|row| row.order(names));
        let mut open = orders
            .chain(algos)
            .collect::<ExchangeResult<Vec<Order>>>()?;
        open.sort_by_key(|order| order.created_us);
        Ok(open)
    }

    async fn order_history(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let instrument = self.only_of(symbol, "order history").await?;
        self.read_orders(&instrument, since_us, limit).await
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let instrument = self.only_of(symbol, "fills").await?;
        self.read_fills(&instrument, since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}

fn side_name(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    }
}

fn time_name(time: TimeInForce) -> &'static str {
    match time {
        TimeInForce::GTC => "GTC",
        TimeInForce::IOC => "IOC",
        TimeInForce::FOK => "FOK",
        TimeInForce::PostOnly | TimeInForce::GTX => "GTX",
    }
}

fn trigger_name(trigger: TriggerBy) -> ExchangeResult<&'static str> {
    match trigger {
        TriggerBy::Last => Ok("CONTRACT_PRICE"),
        TriggerBy::Mark => Ok("MARK_PRICE"),
        TriggerBy::Index => Err(ExchangeError::unsupported(
            NAME,
            "a trigger by the index price",
        )),
    }
}

/// Take the code that says a setting has the wanted value already as success.
fn unless_set<T>(answer: ExchangeResult<T>, code: &str) -> ExchangeResult<()> {
    match answer {
        Err(error) if error.code() != Some(code) => Err(error),
        _ => Ok(()),
    }
}
