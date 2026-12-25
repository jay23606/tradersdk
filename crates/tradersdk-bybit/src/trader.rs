//! The exchange interface over the HTTP API.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{Access, Api, List};
use crate::config::NAME;
use crate::wire::{
    AccountInfo, Cancelled, Created, Depth, Listed, MarginChange, Names, OrderRow, Page,
    PositionRow, ServerTime, TickerRow, TradeRow, Wallet,
};

/// Coins that perpetuals are settled in. Lists for the whole account are asked
/// for one of them at a time.
const SETTLED_IN: [&str; 2] = ["USDT", "USDC"];

/// Most orders that one request cancels.
const CANCELLED_AT_ONCE: usize = 500;

/// Bybit takes one request a second to cancel all orders on contracts.
const CANCEL_PAUSE: Duration = Duration::from_secs(1);

/// Orders of a spot account by kind. A request that cancels names one of them.
const SPOT_KINDS: [&str; 5] = [
    "Order",
    "StopOrder",
    "tpslOrder",
    "OcoOrder",
    "BidirectionalTpslOrder",
];

/// Codes that say a setting has the wanted value already.
const POSITION_MODE_IS_SET: &str = "110025";
const LEVERAGE_IS_SET: &str = "110043";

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
    Capability::OpenInterestHistory,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
]);

/// Bybit: a unified account on spot, or on USDT and USDC perpetuals.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about Bybit:
///
/// - Orders, changes and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders). The request that cancels all
///   orders goes over HTTP.
/// - The margin mode belongs to the account:
///   [`set_margin_mode`](Exchange::set_margin_mode) changes it for every
///   instrument, and positions do not name it.
/// - The history keeps orders that ended without a fill for a day, the others
///   for two years.
/// - Whether a spot order with a trigger takes a profit or stops a loss is not
///   said: its `order_type` is `None`.
#[derive(Clone)]
pub struct BybitTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl BybitTrader {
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
    /// When the TLS library cannot start. [`BybitTrader::with_config`] returns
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

    /// The name of the market in requests.
    pub(crate) fn category(&self) -> &'static str {
        match self.market_type() {
            MarketType::Spot => "spot",
            MarketType::Swap => "linear",
        }
    }

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names {
            book,
            market: self.market_type(),
        }
    }

    /// The query for an instrument.
    pub(crate) fn of(&self, instrument: &Instrument) -> String {
        format!("category={}&symbol={}", self.category(), instrument.native)
    }

    /// The query for an instrument or for the whole market.
    pub(crate) async fn scope(&self, symbol: Option<&str>) -> ExchangeResult<String> {
        Ok(match symbol {
            Some(symbol) => self.of(&*self.instrument(symbol).await?),
            None => format!("category={}", self.category()),
        })
    }

    /// The same for the lists that contracts have by settlement coin only.
    async fn scopes(&self, symbol: Option<&str>) -> ExchangeResult<Vec<String>> {
        let scope = self.scope(symbol).await?;
        Ok(match (symbol, self.market_type()) {
            (None, MarketType::Swap) => SETTLED_IN
                .iter()
                .map(|coin| format!("{scope}&settleCoin={coin}"))
                .collect(),
            _ => vec![scope],
        })
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    async fn ticker_row(
        &self,
        instrument: &Instrument,
    ) -> ExchangeResult<(TickerRow, Option<i64>)> {
        let query = self.of(instrument);
        let path = "/v5/market/tickers";
        let answer = self.api.get(Access::Public, path, &query).await?;
        let page: Page<TickerRow> = answer.result;
        match page.list.into_iter().next() {
            Some(row) => Ok((row, answer.time_us)),
            None => Err(ExchangeError::symbol_not_found(NAME, &instrument.symbol)),
        }
    }

    async fn position_rows(&self, scope: String) -> ExchangeResult<Vec<PositionRow>> {
        let list = List {
            access: Access::Signed,
            path: "/v5/position/list",
            query: scope,
            page: 200,
        };
        Ok(self.api.rows(&list, usize::MAX, |_| true).await?.rows)
    }

    async fn open_rows(&self, scope: String) -> ExchangeResult<Vec<OrderRow>> {
        let list = List {
            access: Access::Signed,
            path: "/v5/order/realtime",
            query: scope,
            page: 50,
        };
        let open = |row: &OrderRow| !row.status().is_final();
        Ok(self.api.rows(&list, usize::MAX, open).await?.rows)
    }

    /// Cancel all orders that a request names, however many there are.
    async fn cancel_these(&self, request: &Value) -> ExchangeResult<()> {
        loop {
            let answer = self.api.post("/v5/order/cancel-all", request).await?;
            let cancelled: Cancelled = answer.result;
            if cancelled.list.len() < CANCELLED_AT_ONCE {
                return Ok(());
            }
            tokio::time::sleep(CANCEL_PAUSE).await;
        }
    }
}

/// The field that names an order, and its value.
fn named(id: &OrderId) -> (&'static str, &str) {
    let field = match id {
        OrderId::Exchange(_) => "orderId",
        OrderId::Client(_) => "orderLinkId",
    };
    (field, id.as_str())
}

/// An answer that says the setting has this value already is a success.
fn unless_set<T>(answer: ExchangeResult<T>, code: &str) -> ExchangeResult<()> {
    match answer {
        Err(error) if error.code() != Some(code) => Err(error),
        _ => Ok(()),
    }
}

fn trigger_name(trigger: TriggerBy) -> &'static str {
    match trigger {
        TriggerBy::Last => "LastPrice",
        TriggerBy::Mark => "MarkPrice",
        TriggerBy::Index => "IndexPrice",
    }
}

/// The body of a new order.
fn new_order(category: &str, order: &PreparedOrder) -> Value {
    let swap = order.instrument.market_type == MarketType::Swap;
    let (size, unit) = match order.amount {
        Amount::Base(size) => (size, "baseCoin"),
        Amount::Quote(size) => (size, "quoteCoin"),
    };
    let mut body = json!({
        "category": category,
        "symbol": order.instrument.native,
        "side": match order.side {
            OrderSide::Buy => "Buy",
            OrderSide::Sell => "Sell",
        },
        "qty": plain(size),
        "orderLinkId": order.client_order_id,
    });
    match order.price {
        Some(price) => {
            body["orderType"] = json!("Limit");
            body["price"] = json!(plain(price));
            body["timeInForce"] = json!(match order.time_in_force {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                TimeInForce::GTX | TimeInForce::PostOnly => "PostOnly",
            });
        }
        None => {
            body["orderType"] = json!("Market");
            if !swap {
                body["marketUnit"] = json!(unit);
            }
        }
    }
    if swap {
        body["positionIdx"] = json!(match order.position_side {
            None => 0,
            Some(PositionSide::Long) => 1,
            Some(PositionSide::Short) => 2,
        });
        body["reduceOnly"] = json!(order.reduce_only);
    }
    if let Some(price) = order.trigger_price {
        body["triggerPrice"] = json!(plain(price));
        if swap {
            let rises = order.trigger_rises().unwrap_or(true);
            body["triggerDirection"] = json!(if rises { 1 } else { 2 });
            body["triggerBy"] = json!(trigger_name(order.trigger_by));
        } else {
            body["orderFilter"] = json!("StopOrder");
        }
    }
    for (exit, name, short) in [
        (&order.take_profit, "takeProfit", "tp"),
        (&order.stop_loss, "stopLoss", "sl"),
    ] {
        let Some(exit) = exit else { continue };
        // Only for the size of this order, not for the whole position.
        body["tpslMode"] = json!("Partial");
        body[name] = json!(plain(exit.trigger_price));
        body[format!("{short}TriggerBy")] = json!(trigger_name(exit.trigger_by));
        body[format!("{short}OrderType")] = json!("Market");
        if let Some(price) = exit.order_price {
            body[format!("{short}OrderType")] = json!("Limit");
            body[format!("{short}LimitPrice")] = json!(plain(price));
        }
    }
    body
}

#[async_trait]
impl Exchange for BybitTrader {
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
            attached_exits: swap,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 36)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let list = List {
            access: Access::Public,
            path: "/v5/market/instruments-info",
            query: format!("category={}", self.category()),
            page: 1_000,
        };
        let found = self.api.rows::<Value>(&list, usize::MAX, |_| true).await?;
        let mut instruments = Vec::with_capacity(found.rows.len());
        for row in found.rows {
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
                Err(error) => tracing::warn!("bybit: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let answer = self.api.get(Access::Public, "/v5/market/time", "").await?;
        let time: ServerTime = answer.result;
        Ok(time.time_nano / 1_000)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let (row, ts_us) = self.ticker_row(&instrument).await?;
        Ok(row.ticker(instrument.symbol.clone(), ts_us))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let query = format!("{}&limit={}", self.of(&instrument), depth.clamp(1, 1_000));
        let path = "/v5/market/orderbook";
        let answer = self.api.get(Access::Public, path, &query).await?;
        let book: Depth = answer.result;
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
        let most = match self.market_type() {
            MarketType::Spot => 60,
            MarketType::Swap => 1_000,
        };
        if limit == 0 {
            return Ok(Vec::new());
        }
        let query = format!("{}&limit={}", self.of(&instrument), limit.min(most));
        let path = "/v5/market/recent-trade";
        let answer = self.api.get(Access::Public, path, &query).await?;
        let page: Page<TradeRow> = answer.result;
        let trades = page.list.into_iter().rev();
        trades
            .map(|row| row.trade(instrument.symbol.clone()))
            .collect()
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let (row, _) = self.ticker_row(&instrument).await?;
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
        let (row, ts_us) = self.ticker_row(&instrument).await?;
        row.open_interest(instrument.symbol.clone(), ts_us)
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
        let path = "/v5/account/wallet-balance";
        let query = "accountType=UNIFIED";
        let answer = self.api.get(Access::Signed, path, query).await?;
        let page: Page<Wallet> = answer.result;
        match page.list.into_iter().next() {
            Some(wallet) => Ok(wallet.into()),
            None => Err(ExchangeError::invalid_response(NAME, "no unified account")),
        }
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        let mut positions = Vec::new();
        for scope in self.scopes(symbol).await? {
            for row in self.position_rows(scope).await? {
                positions.extend(row.position(self.names(&book))?);
            }
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        let body = json!({
            "category": self.category(),
            "symbol": instrument.native,
            "buyLeverage": leverage.to_string(),
            "sellLeverage": leverage.to_string(),
        });
        let path = "/v5/position/set-leverage";
        unless_set(self.api.post::<Value>(path, &body).await, LEVERAGE_IS_SET)
    }

    /// Changes the margin mode of the whole account.
    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        self.instrument(symbol).await?;
        let wanted = match mode {
            MarginMode::Cross => "REGULAR_MARGIN",
            MarginMode::Isolated => "ISOLATED_MARGIN",
        };
        let path = "/v5/account/info";
        let info: AccountInfo = self.api.get(Access::Signed, path, "").await?.result;
        if info.margin_mode == wanted {
            return Ok(());
        }
        let path = "/v5/account/set-margin-mode";
        let body = json!({ "setMarginMode": wanted });
        let change: MarginChange = self.api.post(path, &body).await?.result;
        match change.reasons.into_iter().next() {
            None => Ok(()),
            Some(reason) => Err(
                ExchangeError::new(ErrorKind::Exchange, NAME, reason.reason_msg)
                    .with_code(reason.reason_code),
            ),
        }
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        let scope = self.scope(Some(symbol)).await?;
        // An instrument without a position has empty rows, one for each side of
        // a hedged account.
        let rows = self.position_rows(scope).await?;
        if rows.is_empty() {
            return Err(ExchangeError::invalid_response(
                NAME,
                format!("no position rows for {symbol}"),
            ));
        }
        Ok(match rows.iter().any(|row| row.position_idx != 0) {
            true => PositionMode::Hedge,
            false => PositionMode::OneWay,
        })
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        let instrument = self.instrument(symbol).await?;
        let body = json!({
            "category": self.category(),
            "symbol": instrument.native,
            "mode": match mode {
                PositionMode::OneWay => 0,
                PositionMode::Hedge => 3,
            },
        });
        let path = "/v5/position/switch-mode";
        let answer = self.api.post::<Value>(path, &body).await;
        unless_set(answer, POSITION_MODE_IS_SET)
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let body = new_order(self.category(), order);
        let answer = self.api.order("create", &body).await?;
        let created: Created = answer.result;
        let mut ack = OrderAck::new(order, created.order_id);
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
        let (field, value) = named(id);
        let mut body = json!({
            "category": self.category(),
            "symbol": instrument.native,
            field: value,
        });
        for (field, value) in [
            ("qty", quantity.map(|size| instrument.round_qty(size))),
            ("price", price.map(|price| instrument.nearest_price(price))),
        ] {
            let Some(value) = value else { continue };
            if value <= Decimal::ZERO {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                return Err(ExchangeError::invalid_order(NAME, message));
            }
            body[field] = json!(plain(value));
        }
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let answer = self.api.order("amend", &body).await?;
        let changed: Created = answer.result;
        let ack = EditAck::kept(NAME, id, Some(changed.order_id), changed.order_link_id)?;
        Ok(ack.at(answer.time_us))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let (field, id) = named(id);
        let mut body = json!({
            "category": self.category(),
            "symbol": instrument.native,
            field: id,
        });
        // A spot order is looked for among one kind of orders at a time.
        let kinds: &[&str] = match self.market_type() {
            MarketType::Swap => &["Order"],
            MarketType::Spot => &["Order", "StopOrder", "tpslOrder"],
        };
        let mut answer = Ok(());
        for kind in kinds {
            if self.market_type() == MarketType::Spot {
                body["orderFilter"] = json!(kind);
            }
            let sent = self.api.order::<Value>("cancel", &body).await;
            answer = sent.map(|_| ());
            match &answer {
                Err(error) if error.kind() == ErrorKind::OrderNotFound => {}
                _ => break,
            }
        }
        answer
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let mut body = json!({ "category": self.category() });
        if let Some(symbol) = symbol {
            body["symbol"] = json!(self.instrument(symbol).await?.native);
        }
        if self.market_type() == MarketType::Spot {
            for kind in SPOT_KINDS {
                body["orderFilter"] = json!(kind);
                self.cancel_these(&body).await?;
            }
            return Ok(());
        }
        if symbol.is_some() {
            return self.cancel_these(&body).await;
        }
        let [first, second] = SETTLED_IN;
        body["settleCoin"] = json!(first);
        self.cancel_these(&body).await?;
        // The second request has to wait, so it is sent only when it is needed.
        let query = format!("category=linear&settleCoin={second}&limit=1");
        let path = "/v5/order/realtime";
        let open: Page<Value> = self.api.get(Access::Signed, path, &query).await?.result;
        if open.list.is_empty() {
            return Ok(());
        }
        tokio::time::sleep(CANCEL_PAUSE).await;
        body["settleCoin"] = json!(second);
        self.cancel_these(&body).await
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let scope = self.scope(Some(symbol)).await?;
        let book = self.instruments().await?;
        let (field, value) = named(id);
        let query = format!("{scope}&{field}={}", percent_encode(value));
        // The first list has the open orders and the last ones that ended.
        for path in ["/v5/order/realtime", "/v5/order/history"] {
            let answer = self.api.get(Access::Signed, path, &query).await;
            let page: Page<OrderRow> = match answer {
                Ok(answer) => answer.result,
                Err(error) if error.kind() == ErrorKind::OrderNotFound => continue,
                Err(error) => return Err(error),
            };
            if let Some(row) = page.list.first() {
                return row.order(self.names(&book));
            }
        }
        let message = format!("no order {value} on {symbol}");
        Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let mut orders = Vec::new();
        for scope in self.scopes(symbol).await? {
            for row in self.open_rows(scope).await? {
                orders.push(row.order(self.names(&book))?);
            }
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
