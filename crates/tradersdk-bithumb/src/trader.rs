//! The exchange interface over the HTTP API.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::num::plain;

use crate::account::Feed;
use crate::api::{Access, Api, Field, Params};
use crate::config::NAME;
use crate::wire::{AccountRow, BookRow, Created, MarketRow, OrderRow, TickerRow, TradeRow};

/// Most trades of one answer.
const TRADES_AT_ONCE: u32 = 500;

/// Most orders that one request cancels.
const CANCELLED_AT_ONCE: usize = 30;

const CAPABILITIES: Capabilities = Capabilities::of(&[
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::Balances,
    Capability::PlaceOrder,
    Capability::CancelOrder,
    Capability::CancelAllOrders,
    Capability::GetOrder,
    Capability::OpenOrders,
    Capability::OrderHistory,
    Capability::Fills,
    Capability::AccountEvents,
]);

/// Bithumb: spot markets for won and for bitcoin.
///
/// Clones share the request limit and the instrument list.
///
/// What is special about Bithumb:
///
/// - There are no contracts and there is no test network.
/// - Bithumb has no WebSocket for orders: they are placed and cancelled over
///   HTTP. Their changes come with [`account_events`](Exchange::account_events).
/// - An API key works only from the addresses registered with it.
/// - A market buy names the sum of won or bitcoin that it spends, a market
///   sell the coins that it sells. A time in force is only for limit orders,
///   and only in the won markets.
/// - No call changes an order, sets a trigger or gives the time of the server.
/// - There is no list of executions: [`fills`](Exchange::fills) reads every
///   order that was filled, one request each, and they carry no fee. The fee of
///   an order is in [`order`](Exchange::order), the fee of an execution in the
///   private stream.
/// - The order history is asked a week at a time. Without a start it covers
///   the last week.
/// - The book shows sizes with four decimals, so smaller orders are not in it.
/// - Candles of a minute without trades are left out. A day begins at midnight
///   in Korea.
#[derive(Clone)]
pub struct BithumbTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl BithumbTrader {
    /// Connect with these settings. Public calls need no credentials. Refuses
    /// contracts and the test network, Bithumb has neither.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::unsupported(NAME, "contracts"));
        }
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    /// The first row of a list that is asked about one market.
    async fn one<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        instrument: &Instrument,
    ) -> ExchangeResult<T> {
        let params = vec![("markets", instrument.native.clone())];
        let rows: Vec<T> = self.api.get(Access::Public, path, &params).await?;
        rows.into_iter()
            .next()
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
    }

    /// The unified name of a market, or its own name when it is not listed.
    pub(crate) fn symbol_of(book: &InstrumentBook, market: &str) -> String {
        match book.find(NAME, market) {
            Ok(instrument) => instrument.symbol.clone(),
            Err(_) => market.to_owned(),
        }
    }

    /// The market a list is asked for, or none for all of them.
    pub(crate) async fn market_of(&self, symbol: Option<&str>) -> ExchangeResult<Option<String>> {
        Ok(match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        })
    }

    pub(crate) async fn order_row(&self, id: &OrderId) -> ExchangeResult<OrderRow> {
        let params = named(id, "uuid");
        self.api.get(Access::Signed, "/v1/order", &params).await
    }
}

/// The parameter that names an order.
fn named(id: &OrderId, exchange_id: &'static str) -> Params {
    let field = match id {
        OrderId::Exchange(_) => exchange_id,
        OrderId::Client(_) => "client_order_id",
    };
    vec![(field, id.as_str().to_owned())]
}

/// The fields of a new order.
fn new_order(order: &PreparedOrder) -> ExchangeResult<Vec<(&'static str, Field)>> {
    let refuse = |message: &str| Err(ExchangeError::invalid_order(NAME, message));
    let side = match order.side {
        OrderSide::Buy => "bid",
        OrderSide::Sell => "ask",
    };
    let (order_type, price, volume) = match (order.order_type, order.side, order.amount) {
        (OrderType::Limit, _, Amount::Base(size)) => ("limit", order.price, Some(size)),
        (OrderType::Market, OrderSide::Buy, Amount::Quote(sum)) => ("price", Some(sum), None),
        (OrderType::Market, OrderSide::Sell, Amount::Base(size)) => ("market", None, Some(size)),
        _ => return refuse("a market buy takes a sum of money, other orders a size in coins"),
    };
    let time_in_force = match (order.order_type, order.time_in_force) {
        // What the core names for a market order without one.
        (OrderType::Market, TimeInForce::IOC) | (OrderType::Limit, TimeInForce::GTC) => None,
        (OrderType::Market, _) => return refuse("a market order takes no time in force"),
        _ if order.instrument.quote != "KRW" => {
            return refuse("a time in force is only for the won markets")
        }
        (_, TimeInForce::IOC) => Some("ioc"),
        (_, TimeInForce::FOK) => Some("fok"),
        (_, TimeInForce::GTX | TimeInForce::PostOnly) => Some("post_only"),
        (_, TimeInForce::GTC) => None,
    };
    let mut fields = vec![
        ("market", Field::Text(order.instrument.native.clone())),
        ("side", Field::Text(side.to_owned())),
        ("order_type", Field::Text(order_type.to_owned())),
    ];
    let mut add = |name, value: Option<String>| {
        if let Some(value) = value {
            fields.push((name, Field::Text(value)));
        }
    };
    add("price", price.map(plain));
    add("volume", volume.map(plain));
    add("time_in_force", time_in_force.map(str::to_owned));
    add("client_order_id", order.client_order_id.clone());
    Ok(fields)
}

#[async_trait]
impl Exchange for BithumbTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }

    fn capabilities(&self) -> Capabilities {
        CAPABILITIES
    }

    fn order_rules(&self) -> OrderRules {
        OrderRules {
            order_types: &[OrderType::Market, OrderType::Limit],
            time_in_force: &[
                TimeInForce::GTC,
                TimeInForce::IOC,
                TimeInForce::FOK,
                TimeInForce::PostOnly,
            ],
            trigger_by: &[],
            spot_market_buy: MarketUnit::Quote,
            spot_market_sell: MarketUnit::Base,
            reduce_only: false,
            position_side: false,
            attached_exits: false,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 36)),
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let params = vec![("isDetails", "false".to_owned())];
        let rows: Vec<Value> = self
            .api
            .get(Access::Public, "/v1/market/all", &params)
            .await?;
        let mut instruments = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row["market"].as_str().unwrap_or("?").to_owned();
            // One listing in a new shape must not take the others away.
            let read = serde_json::from_value::<MarketRow>(row)
                .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                .and_then(|row| row.instrument());
            match read {
                Ok(instrument) => instruments.push(instrument),
                Err(error) => tracing::warn!("bithumb: {name} is left out: {error}"),
            }
        }
        if instruments.is_empty() {
            return Err(ExchangeError::invalid_response(NAME, "no markets"));
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        Err(self.unsupported("server_time_us"))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row: TickerRow = self.one("/v1/ticker", &instrument).await?;
        // The ticker has no best bid and ask.
        let book: BookRow = self.one("/v1/orderbook", &instrument).await?;
        let (bids, asks) = book.sides();
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            last: Some(row.trade_price),
            bid: bids.first().map(|level| level.price),
            ask: asks.first().map(|level| level.price),
            volume_24h: row.acc_trade_volume_24h,
            turnover_24h: row.acc_trade_price_24h,
            ts_us: row.timestamp.map(|ms| ms * 1_000),
            ..Ticker::default()
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let book: BookRow = self.one("/v1/orderbook", &instrument).await?;
        let (bids, asks) = book.sides();
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            bid: bids.first().map(|level| level.price),
            ask: asks.first().map(|level| level.price),
            ts_us: Some(book.timestamp * 1_000),
            ..Ticker::default()
        })
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let row: BookRow = self.one("/v1/orderbook", &instrument).await?;
        let (mut bids, mut asks) = row.sides();
        bids.truncate(depth as usize);
        asks.truncate(depth as usize);
        Ok(OrderBook {
            symbol: instrument.symbol.clone(),
            bids,
            asks,
            sequence: None,
            ts_us: Some(row.timestamp * 1_000),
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
        let wanted = limit as usize;
        let mut rows: Vec<TradeRow> = Vec::new();
        while rows.len() < wanted {
            let count = (limit - rows.len() as u32).min(TRADES_AT_ONCE);
            let mut params = vec![
                ("market", instrument.native.clone()),
                ("count", count.to_string()),
            ];
            // Older than the oldest one read so far.
            if let Some(oldest) = rows.last() {
                params.push(("cursor", oldest.id()));
            }
            let path = "/v1/trades/ticks";
            let page: Vec<TradeRow> = self.api.get(Access::Public, path, &params).await?;
            let short = page.len() < count as usize;
            rows.extend(page);
            if short {
                break;
            }
        }
        rows.truncate(wanted);
        rows.iter()
            .rev()
            .map(|row| row.trade(instrument.symbol.clone()))
            .collect()
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let params = Params::new();
        let rows: Vec<AccountRow> = self
            .api
            .get(Access::Signed, "/v1/accounts", &params)
            .await?;
        Ok(Balances {
            assets: rows.into_iter().map(AccountRow::balance).collect(),
            ..Balances::default()
        })
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let fields = new_order(order)?;
        let created: Created = self.api.post("/v2/orders", &fields).await?;
        Ok(OrderAck::new(order, created.order_id))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        self.instrument(symbol).await?;
        let params = named(id, "order_id");
        let _: Created = self.api.delete("/v2/order", &params).await?;
        Ok(())
    }

    /// Cancels the orders that are open when the call is made, 30 a request.
    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let market = self.market_of(symbol).await?;
        let open = self.open_rows(market.as_deref()).await?;
        let ids: Vec<String> = open.into_iter().map(|row| row.order_id).collect();
        // A refused order must not leave the ones after it open.
        let mut first_error = Ok(());
        for some in ids.chunks(CANCELLED_AT_ONCE) {
            let done = self.cancel_these(some).await;
            first_error = first_error.and(done);
        }
        first_error
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let row = self.order_row(id).await?;
        if row.market != instrument.native {
            let message = format!("the order is of {}, not of {symbol}", row.market);
            return Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message));
        }
        row.order(instrument.symbol.clone())
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let market = self.market_of(symbol).await?;
        let book = self.instruments().await?;
        let rows = self.open_rows(market.as_deref()).await?;
        rows.iter()
            .map(|row| row.order(Self::symbol_of(&book, &row.market)))
            .collect()
    }

    async fn order_history(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let market = self.market_of(symbol).await?;
        let book = self.instruments().await?;
        let rows = self.closed_rows(market.as_deref(), since_us, limit).await?;
        rows.iter()
            .map(|row| row.order(Self::symbol_of(&book, &row.market)))
            .collect()
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let market = self.market_of(symbol).await?;
        self.read_fills(market.as_deref(), since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}

impl BithumbTrader {
    /// Cancel up to 30 orders. An order that is gone already is no failure.
    async fn cancel_these(&self, ids: &[String]) -> ExchangeResult<()> {
        let fields = [("order_ids", Field::List(ids.to_vec()))];
        let path = "/v2/orders/cancel";
        let answer: Value = self.api.post(path, &fields).await?;
        let lost = |what: String| Err(ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, what));
        let (Some(done), Some(failed)) = (answer["success"].as_array(), answer["fail"].as_array())
        else {
            return lost("the answer to a cancellation names no orders".to_owned());
        };
        for row in failed {
            let error = crate::api::refusal(&row["error"], path);
            if error.kind() != ErrorKind::OrderNotFound {
                return Err(error);
            }
        }
        for id in ids {
            let named = |row: &Value| row["order_id"].as_str() == Some(id.as_str());
            if !done.iter().chain(failed).any(named) {
                return lost(format!("the answer to a cancellation leaves out {id}"));
            }
        }
        Ok(())
    }
}
