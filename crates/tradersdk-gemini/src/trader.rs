//! The exchange interface over the HTTP API and the order connection.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::Mode;
use tradersdk_core::num::plain;
use tradersdk_core::utils::timestamp_us;
use tradersdk_core::ws::{Frame, WsConfig, WsConnection};

use crate::account::Feed;
use crate::api::Api;
use crate::config::NAME;
use crate::orders;
use crate::wire::{
    self, BalanceRow, DayTicker, Depth, Names, OrderRow, PositionRow, PubTicker, RiskStats,
    SymbolRow,
};

/// How long the answer about the time may take.
const ANSWER: Duration = Duration::from_secs(10);
/// How long a market order waits for the connection before it is given up.
const CONNECT_WAIT: Duration = Duration::from_secs(5);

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

const SWAP: Capabilities = SPOT.with(&[Capability::OpenInterest, Capability::Positions]);

/// Gemini: spot, or the linear perpetuals.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about Gemini:
///
/// - An API key has to use a **time-based nonce**: the nonce sent is the time in
///   seconds. A key with an incremental nonce does not work, and a key of a
///   master account does not work either. The option "requires heartbeat" of a
///   key cancels all orders after 30 seconds without a signed request.
/// - Gemini has left the UK, the EU and Australia (closed on 2026-04-06).
/// - Orders and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders). While it is not, limit and
///   stop-limit orders go over HTTP. A market order needs the WebSocket: it
///   waits up to 5 seconds for the connection and is then refused, not sent.
/// - An order cannot be changed, limited to reducing a position, or carry a take
///   profit or a stop loss. So [`close_position`](Exchange::close_position) is
///   refused: close a position with an opposite order of its size.
/// - A spot market order is sized in base coins.
/// - Cancelling all orders cancels them one by one: the request of Gemini that
///   does it covers spot and contracts together.
/// - The candles are one fixed stretch of the newest ones, a day of one-minute
///   candles for example. There are none older.
/// - The history calls without a start return at most 500 entries.
/// - Funding rates are not published: there is no funding rate, and no history
///   of funding or of open interest.
#[derive(Clone)]
pub struct GeminiTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl GeminiTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    /// The instruments to read rows with.
    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names {
            book,
            market: self.market_type(),
        }
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    async fn risk_stats(&self, instrument: &Instrument) -> ExchangeResult<RiskStats> {
        let path = format!("/v1/riskstats/{}", instrument.native.to_lowercase());
        self.api.get(&path).await
    }

    /// The open orders of this market.
    async fn open_rows(&self) -> ExchangeResult<Vec<OrderRow>> {
        self.api.private(Mode::Read, "/v1/orders", &json!({})).await
    }

    /// The order with this id, as `/v1/order/status` knows it.
    async fn status_row(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<OrderRow> {
        let missing = || {
            let message = format!("no order {} on {}", id.as_str(), instrument.symbol);
            ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
        };
        let params = match id {
            OrderId::Exchange(id) => json!({ "order_id": number(id).ok_or_else(missing)? }),
            OrderId::Client(id) => json!({ "client_order_id": id }),
        };
        let path = "/v1/order/status";
        let answer: Value = self.api.private(Mode::Read, path, &params).await?;
        // By a client id there can be a list.
        let rows = match answer {
            Value::Array(rows) => rows,
            row => vec![row],
        };
        let mut found = Vec::with_capacity(rows.len());
        for row in rows {
            let row: OrderRow =
                serde_json::from_value(row).map_err(|error| wire::invalid(error.to_string()))?;
            if row.symbol.eq_ignore_ascii_case(&instrument.native) {
                found.push(row);
            }
        }
        // A client id can be used again: the order that is open, else the
        // newest one.
        found.sort_by_key(|row| (row.is_live, row.time_ms));
        found.pop().ok_or_else(missing)
    }

    /// Cancel one order by the id of the exchange.
    async fn cancel_number(&self, instrument: &Instrument, order_id: u64) -> ExchangeResult<()> {
        let params = json!({ "orderId": order_id });
        let request = |id: &str| Ok(orders::request(id, "order.cancel", &params));
        let decode = |text: &str| orders::decode(text).map(|_| ());
        let Some(answer) = self.api.orders().call(request, decode).await else {
            return self.cancel_over_http(order_id).await;
        };
        let Err(error) = answer else {
            return Ok(());
        };
        // A refusal does not say whether the order is known: look it up.
        if !matches!(
            error.kind(),
            ErrorKind::InvalidOrder | ErrorKind::Exchange | ErrorKind::OrderNotFound
        ) {
            return Err(error);
        }
        let id = OrderId::Exchange(order_id.to_string());
        match self.status_row(instrument, &id).await {
            Ok(row) if row.is_live => Err(error),
            Ok(_) => Err(ExchangeError::new(
                ErrorKind::OrderNotFound,
                NAME,
                format!("order {order_id} is not open"),
            )),
            Err(looked) if looked.kind() == ErrorKind::OrderNotFound => Err(looked),
            Err(_) => Err(error),
        }
    }

    async fn cancel_over_http(&self, order_id: u64) -> ExchangeResult<()> {
        let params = json!({ "order_id": order_id });
        let row: OrderRow = self
            .api
            .private(Mode::Write, "/v1/order/cancel", &params)
            .await?;
        match row.is_cancelled {
            true => Ok(()),
            false => Err(ExchangeError::new(
                ErrorKind::Exchange,
                NAME,
                format!("order {order_id} was not cancelled"),
            )),
        }
    }
}

/// An order id of Gemini is a number above what a float holds exactly.
fn number(id: &str) -> Option<u64> {
    id.parse().ok()
}

/// The parameters of `order.place`.
fn socket_order(order: &PreparedOrder) -> Value {
    let size = match order.amount {
        Amount::Base(size) | Amount::Quote(size) => size,
    };
    let time_in_force = match (order.price, order.time_in_force) {
        // The field is required. A market order never rests.
        (None, _) => "IOC",
        (_, TimeInForce::GTC) => "GTC",
        (_, TimeInForce::IOC) => "IOC",
        (_, TimeInForce::FOK) => "FOK",
        // "Maker or cancel".
        (_, TimeInForce::GTX | TimeInForce::PostOnly) => "MOC",
    };
    let mut params = json!({
        "symbol": order.instrument.native,
        "side": match order.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        },
        "type": if order.price.is_some() { "LIMIT" } else { "MARKET" },
        "timeInForce": time_in_force,
        "quantity": plain(size),
    });
    if let Some(price) = order.price {
        params["price"] = json!(plain(price));
    }
    if let Some(price) = order.trigger_price {
        params["stopPrice"] = json!(plain(price));
    }
    if let Some(id) = &order.client_order_id {
        params["clientOrderId"] = json!(id);
    }
    params
}

fn not_open() -> ExchangeError {
    let message = "the order connection is not open and Gemini takes a market order no other \
                   way: nothing was sent";
    ExchangeError::new(ErrorKind::WebSocket, NAME, message)
}

/// The parameters of `/v1/order/new`. `None` for a market order, which HTTP
/// does not take.
fn http_order(order: &PreparedOrder) -> Option<Value> {
    let size = match order.amount {
        Amount::Base(size) | Amount::Quote(size) => size,
    };
    let price = order.price?;
    let mut params = json!({
        "symbol": order.instrument.native.to_lowercase(),
        "amount": plain(size),
        "price": plain(price),
        "side": match order.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        },
        "type": "exchange limit",
    });
    if let Some(trigger) = order.trigger_price {
        params["type"] = json!("exchange stop limit");
        params["stop_price"] = json!(plain(trigger));
    }
    let option = match order.time_in_force {
        TimeInForce::GTC => None,
        TimeInForce::IOC => Some("immediate-or-cancel"),
        TimeInForce::FOK => Some("fill-or-kill"),
        TimeInForce::GTX | TimeInForce::PostOnly => Some("maker-or-cancel"),
    };
    if let Some(option) = option {
        params["options"] = json!([option]);
    }
    if let Some(id) = &order.client_order_id {
        params["client_order_id"] = json!(id);
    }
    Some(params)
}

#[async_trait]
impl Exchange for GeminiTrader {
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
        OrderRules {
            order_types: &[OrderType::Market, OrderType::Limit, OrderType::StopLimit],
            trigger_by: &[TriggerBy::Last],
            spot_market_buy: MarketUnit::Base,
            spot_market_sell: MarketUnit::Base,
            reduce_only: false,
            position_side: false,
            attached_exits: false,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 36)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let rows: Vec<Value> = self.api.get("/v1/symbols/details/all").await?;
        let mut instruments = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row["symbol"].as_str().unwrap_or("?").to_owned();
            // One listing in a new shape must not take the others away.
            match serde_json::from_value::<SymbolRow>(row) {
                Ok(row) => instruments.extend(row.instrument(self.market_type())),
                Err(error) => tracing::warn!("gemini: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    /// Without the time: it comes over a WebSocket, and a ping has to keep the
    /// HTTP connection open.
    async fn ping(&self) -> ExchangeResult<Option<i64>> {
        let _names: Vec<String> = self.api.get("/v1/symbols").await?;
        Ok(None)
    }

    /// Asked over a WebSocket: Gemini has no HTTP request for the time.
    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let settings = WsConfig::new(NAME, self.api.ws_url());
        let asked = async {
            let mut connection = WsConnection::connect(settings).await?;
            connection
                .send(json!({"id": "1", "method": "time"}).to_string())
                .await?;
            loop {
                let Frame::Text(text) = connection.next().await? else {
                    continue;
                };
                let answer: Value = serde_json::from_str(&text)
                    .map_err(|error| wire::invalid(error.to_string()))?;
                if let Some(time) = answer["result"]["serverTime"].as_i64() {
                    return Ok(time * 1_000);
                }
                return Err(wire::invalid("no time in the answer"));
            }
        };
        tokio::time::timeout(ANSWER, asked)
            .await
            .unwrap_or_else(|_| {
                let message = "no answer about the time";
                Err(ExchangeError::new(ErrorKind::Timeout, NAME, message))
            })
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let native = instrument.native.to_lowercase();
        let now: PubTicker = self.api.get(&format!("/v1/pubticker/{native}")).await?;
        let day: DayTicker = self.api.get(&format!("/v2/ticker/{native}")).await?;
        let stats = match self.market_type() {
            MarketType::Swap => Some(self.risk_stats(&instrument).await?),
            MarketType::Spot => None,
        };
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            last: now.last,
            bid: now.bid,
            ask: now.ask,
            mark: stats.as_ref().and_then(|stats| stats.mark_price),
            index: stats.as_ref().and_then(|stats| stats.index_price),
            high_24h: day.high,
            low_24h: day.low,
            open_24h: day.open,
            volume_24h: now.volume_of(&instrument.base),
            turnover_24h: now.volume_of(&instrument.quote),
            ts_us: now.time_us(),
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let path = format!("/v1/pubticker/{}", instrument.native.to_lowercase());
        let now: PubTicker = self.api.get(&path).await?;
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            last: now.last,
            bid: now.bid,
            ask: now.ask,
            ts_us: now.time_us(),
            ..Ticker::default()
        })
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        // Zero asks Gemini for the whole book.
        let depth = depth.max(1);
        let path = format!(
            "/v1/book/{}?limit_bids={depth}&limit_asks={depth}",
            instrument.native.to_lowercase()
        );
        let book: Depth = self.api.get(&path).await?;
        Ok(OrderBook {
            symbol: instrument.symbol.clone(),
            bids: wire::levels(book.bids, depth as usize),
            asks: wire::levels(book.asks, depth as usize),
            sequence: None,
            ts_us: Some(timestamp_us()),
        })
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
        self.read_trades(&instrument, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        self.contracts_only("open interest")?;
        let instrument = self.instrument(symbol).await?;
        let stats = self.risk_stats(&instrument).await?;
        let quantity = stats
            .open_interest
            .ok_or_else(|| wire::invalid("no open interest"))?;
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            value: stats.open_interest_notional,
            ts_us: None,
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let rows: Vec<BalanceRow> = self
            .api
            .private(Mode::Read, "/v1/balances", &json!({}))
            .await?;
        let assets = rows
            .into_iter()
            .filter(|row| row.amount != Decimal::ZERO)
            .map(|row| AssetBalance {
                asset: row.currency,
                total: row.amount,
                available: row.available,
            })
            .collect();
        Ok(Balances {
            assets,
            equity: None,
            available: None,
            currency: None,
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.symbol.clone()),
            None => None,
        };
        let book = self.instruments().await?;
        let answer: Value = self
            .api
            .private(Mode::Read, "/v1/positions", &json!({}))
            .await?;
        // The documentation shows both a list and an object that holds it.
        let rows = match answer {
            Value::Object(mut object) => object.remove("openPositions").unwrap_or_default(),
            rows => rows,
        };
        let rows: Vec<PositionRow> =
            serde_json::from_value(rows).map_err(|error| wire::invalid(error.to_string()))?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.position(self.names(&book)))
            .filter(|position| wanted.as_ref().is_none_or(|w| *w == position.symbol))
            .collect())
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        if order.trigger_price.is_some() && order.time_in_force != TimeInForce::GTC {
            return Err(ExchangeError::invalid_order(
                NAME,
                "a stop-limit order of Gemini rests until it is cancelled",
            ));
        }
        self.api.config().require_credentials(NAME)?;
        let over_http = http_order(order);
        if over_http.is_none() {
            let opened = tokio::time::timeout(CONNECT_WAIT, self.api.orders().open()).await;
            opened.unwrap_or_else(|_| Err(not_open()))?;
        }
        let params = socket_order(order);
        let request = |id: &str| Ok(orders::request(id, "order.place", &params));
        if let Some(answer) = self.api.orders().call(request, orders::placed).await {
            let placed = answer?;
            let mut ack = OrderAck::new(order, placed.order_id);
            ack.status = placed.status;
            return Ok(ack);
        }
        let params = over_http.ok_or_else(not_open)?;
        let row: OrderRow = self
            .api
            .private(Mode::Write, "/v1/order/new", &params)
            .await?;
        let (status, _) = row.state();
        let mut ack = OrderAck::new(order, row.order_id.clone());
        ack.status = status;
        ack.filled = row.executed_amount;
        ack.avg_price = wire::price(row.avg_execution_price);
        ack.ts_us = row.time_ms.map(|ms| ms * 1_000);
        Ok(ack)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let order_id = match id {
            OrderId::Exchange(id) => number(id),
            // Gemini cancels by its own id only.
            OrderId::Client(_) => {
                let row = self.status_row(&instrument, id).await?;
                number(&row.order_id).filter(|_| row.is_live)
            }
        };
        let order_id = order_id.ok_or_else(|| {
            let message = format!("no open order {} on {}", id.as_str(), instrument.symbol);
            ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
        })?;
        self.cancel_number(&instrument, order_id).await
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let mut failed = None;
        for row in self.open_rows().await? {
            let Some(instrument) = self.names(&book).instrument(&row.symbol) else {
                continue;
            };
            if wanted
                .as_ref()
                .is_some_and(|wanted| wanted.native != instrument.native)
            {
                continue;
            }
            let cancelled = match number(&row.order_id) {
                Some(order_id) => self.cancel_number(&instrument, order_id).await,
                None => Err(wire::invalid(format!("order id {}", row.order_id))),
            };
            // One order that stays does not keep the others.
            if let Err(error) = cancelled {
                if error.kind() != ErrorKind::OrderNotFound {
                    failed.get_or_insert(error);
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        let row = self.status_row(&instrument, id).await?;
        row.order(self.names(&book))?.ok_or_else(|| {
            let message = format!("no order {} on {}", id.as_str(), instrument.symbol);
            ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
        })
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.symbol.clone()),
            None => None,
        };
        let book = self.instruments().await?;
        let mut orders = Vec::new();
        for row in self.open_rows().await? {
            let order = row.order(self.names(&book))?;
            orders.extend(order.filter(|o| wanted.as_ref().is_none_or(|w| *w == o.symbol)));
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
