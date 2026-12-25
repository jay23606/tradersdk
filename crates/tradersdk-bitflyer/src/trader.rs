//! The exchange interface over the HTTP API.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num::plain;
use tradersdk_core::utils::timestamp_us;

use crate::account::{Feed, Known, Orders};
use crate::api::{changed, Api};
use crate::config::{NAME, ORDER_WEIGHT};
use crate::history::{self, Edge, PAGE};
use crate::time;
use crate::wire::*;

const SPOT: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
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

const SWAP: Capabilities = SPOT.with(&[
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::Positions,
]);

/// bitFlyer (Japan): spot pairs, or the Crypto CFD `FX_BTC_JPY` as the swap
/// `BTC/JPY:JPY`. There is no test environment.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about bitFlyer:
///
/// - Orders have no client id. When the answer to a new order is lost
///   ([`ErrorKind::OutcomeUnknown`]), compare the open orders and the fills with
///   what was sent before sending again. Calls by [`OrderId::Client`] are
///   [`ErrorKind::Unsupported`].
/// - The order id is the acceptance id (`JRF...`). [`cancel_order`] also takes a
///   `child_order_id` (`JOR...`).
/// - A new order and a cancellation are only accepted by the answer, and can
///   still fail: [`account_events`] reports that for a new order, and only logs
///   it for a cancellation.
/// - The exchange keeps no order that was cancelled, rejected or that expired
///   without a fill. [`order`] therefore cannot tell such an order from one that
///   never existed or is not listed yet, and fails with
///   [`ErrorKind::Exchange`], not with [`ErrorKind::OrderNotFound`].
/// - There are no reduce-only and post-only orders, so
///   [`close_position`](Exchange::close_position) is not possible. A market
///   order of the opposite side reduces a position.
/// - Stops and exits exist as parent orders only, which this adapter does not
///   place. [`cancel_all_orders`] cancels by product.
/// - Fills have no fee: bitFlyer does not say in which coin its commission is.
///
/// [`cancel_order`]: Exchange::cancel_order
/// [`cancel_all_orders`]: Exchange::cancel_all_orders
/// [`order`]: Exchange::order
/// [`account_events`]: Exchange::account_events
#[derive(Clone)]
pub struct BitflyerTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    orders: Arc<Orders>,
}

impl BitflyerTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
            orders: Arc::default(),
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    pub(crate) fn orders(&self) -> &Arc<Orders> {
        &self.orders
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    /// The instrument of `symbol`, or all of this market.
    async fn wanted(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Arc<Instrument>>> {
        match symbol {
            Some(symbol) => Ok(vec![self.instrument(symbol).await?]),
            None => Ok(self.instruments().await?.all().to_vec()),
        }
    }

    async fn of_product<T: DeserializeOwned>(
        &self,
        path: &str,
        product: &str,
    ) -> ExchangeResult<T> {
        self.api.public(path, &[("product_code", product)]).await
    }

    async fn order_rows(
        &self,
        product: &str,
        extra: &[(&str, &str)],
    ) -> ExchangeResult<Vec<OrderRow>> {
        let mut params = vec![("product_code", product)];
        params.extend_from_slice(extra);
        self.api.private("/v1/me/getchildorders", &params).await
    }

    async fn open_rows(&self, product: &str) -> ExchangeResult<Vec<OrderRow>> {
        let count = PAGE.to_string();
        let params = [("child_order_state", "ACTIVE"), ("count", &count)];
        let rows = self.order_rows(product, &params).await?;
        // Open orders have no id to continue from.
        match rows.len() < PAGE {
            true => Ok(rows),
            false => Err(history::too_long()),
        }
    }

    /// For the private stream: what its events will not say.
    pub(crate) async fn remember_open_orders(&self) -> ExchangeResult<()> {
        for instrument in self.wanted(None).await? {
            for row in self.open_rows(&instrument.native).await? {
                let book = self.instruments().await?;
                let order = row.order(&book)?;
                let known = Known {
                    side: order.side,
                    order_type: order.order_type,
                    price: order.price,
                    quantity: row.size,
                    filled: row.executed_size,
                };
                self.orders.remember(&row.child_order_acceptance_id, known);
            }
        }
        Ok(())
    }

    /// Finished orders of one product, newest pages first.
    async fn finished(
        &self,
        product: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<OrderRow>> {
        let mut finished = 0;
        let fetch = |before: Option<i64>| async move {
            let count = PAGE.to_string();
            let before = before.map(|id| id.to_string());
            let mut params = vec![("count", count.as_str())];
            params.extend(before.as_deref().map(|id| ("before", id)));
            self.order_rows(product, &params).await
        };
        let enough = |page: &[OrderRow]| {
            finished += page
                .iter()
                .filter(|row| row.child_order_state != "ACTIVE")
                .count();
            match since_us {
                Some(since) => older_than(page.iter().map(OrderRow::created_us), since),
                None => Ok(finished >= limit as usize),
            }
        };
        let mut rows = history::by_id(fetch, |row: &OrderRow| row.id, enough).await?;
        rows.retain(|row| row.child_order_state != "ACTIVE");
        Ok(rows)
    }

    async fn executions(
        &self,
        product: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FillRow>> {
        let mut read = 0;
        let fetch = |before: Option<i64>| async move {
            let count = PAGE.to_string();
            let before = before.map(|id| id.to_string());
            let mut params = vec![("product_code", product), ("count", count.as_str())];
            params.extend(before.as_deref().map(|id| ("before", id)));
            self.api.private("/v1/me/getexecutions", &params).await
        };
        let enough = |page: &[FillRow]| {
            read += page.len();
            match since_us {
                Some(since) => older_than(page.iter().map(FillRow::time_us), since),
                None => Ok(read >= limit as usize),
            }
        };
        history::by_id(fetch, |row: &FillRow| row.id, enough).await
    }
}

fn older_than(
    mut times: impl Iterator<Item = ExchangeResult<i64>>,
    since_us: i64,
) -> ExchangeResult<bool> {
    times.try_fold(false, |older, time| Ok(older || time? < since_us))
}

/// The body of a new order. Numbers are written from their decimal digits.
fn order_body(order: &PreparedOrder) -> ExchangeResult<String> {
    let refuse = |what: &str| Err(ExchangeError::unsupported(NAME, what));
    if order.client_order_id.is_some() {
        return refuse("a client order id");
    }
    if order.reduce_only {
        return refuse("reduce-only orders");
    }
    if order.position_side.is_some() {
        return refuse("hedged positions");
    }
    if order.take_profit.is_some() || order.stop_loss.is_some() {
        return refuse("a take profit or a stop loss with an order");
    }
    if order.trigger_price.is_some() {
        return refuse("trigger orders");
    }
    let Some(size) = order.quantity() else {
        return refuse("an amount in the quote currency");
    };
    let time_in_force = match order.time_in_force {
        TimeInForce::GTC => "GTC",
        TimeInForce::IOC => "IOC",
        TimeInForce::FOK => "FOK",
        TimeInForce::PostOnly | TimeInForce::GTX => return refuse("post-only orders"),
    };
    let (kind, price): (&str, Option<Decimal>) = match (order.order_type, order.price) {
        (OrderType::Market, _) => ("MARKET", None),
        (OrderType::Limit, Some(price)) => ("LIMIT", Some(price)),
        (OrderType::Limit, None) => {
            return Err(ExchangeError::new(
                ErrorKind::InvalidOrder,
                NAME,
                "a limit order without a price",
            ))
        }
        _ => return refuse("this order type"),
    };
    let side = match order.side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    };
    let product = json!(order.instrument.native);
    let price = price.map_or(String::new(), |price| {
        format!(r#","price":{}"#, plain(price))
    });
    Ok(format!(
        r#"{{"product_code":{product},"child_order_type":"{kind}","side":"{side}"{price},"size":{},"time_in_force":"{time_in_force}"}}"#,
        plain(size)
    ))
}

#[async_trait]
impl Exchange for BitflyerTrader {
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
            time_in_force: &[TimeInForce::GTC, TimeInForce::IOC, TimeInForce::FOK],
            reduce_only: false,
            position_side: false,
            client_id: None,
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let rows: Vec<Value> = self.api.public("/v1/getmarkets", &[]).await?;
        let mut instruments = Vec::new();
        for row in rows {
            match serde_json::from_value::<Market>(row) {
                Ok(market) => instruments.extend(market.instrument(self.market_type())),
                Err(error) => tracing::warn!("bitflyer: a market is left out: {error}"),
            }
        }
        if instruments.is_empty() {
            return Err(invalid("no market in the list"));
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        self.api.server_time_us().await
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row: TickerRow = self.of_product("/v1/getticker", &instrument.native).await?;
        row.ticker(instrument.symbol.clone())
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let board: Board = self.of_product("/v1/getboard", &instrument.native).await?;
        Ok(board.book(instrument.symbol.clone(), depth))
    }

    async fn public_trades(&self, symbol: &str, limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        let instrument = self.instrument(symbol).await?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let count = limit.min(PAGE as u32).to_string();
        let params = [
            ("product_code", instrument.native.as_str()),
            ("count", &count),
        ];
        let rows: Vec<TradeRow> = self.api.public("/v1/getexecutions", &params).await?;
        let mut trades = Vec::with_capacity(rows.len());
        for row in rows.iter().rev() {
            trades.extend(row.trade(instrument.symbol.clone())?);
        }
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding_rate")?;
        let instrument = self.instrument(symbol).await?;
        let row: FundingNow = self
            .of_product("/v1/getfundingrate", &instrument.native)
            .await?;
        row.rate(instrument.symbol.clone())
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        self.contracts_only("funding_history")?;
        let instrument = self.instrument(symbol).await?;
        let product = instrument.native.as_str();
        let fetch = |edge: Edge| async move {
            let count = PAGE.to_string();
            let edge = match edge {
                Edge::From(us) => Some(("from", time::format(us))),
                Edge::To(us) => us.map(|us| ("to", time::format(us))),
            };
            let mut params = vec![("product_code", product), ("count", count.as_str())];
            params.extend(edge.as_ref().map(|(name, at)| (*name, at.as_str())));
            self.api.public("/v1/getfundingratehistory", &params).await
        };
        let now = timestamp_us();
        history::funding(&instrument.symbol, since_us, limit, now, fetch).await
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        if self.market_type() == MarketType::Swap {
            let row: Collateral = self.api.private("/v1/me/getcollateral", &[]).await?;
            return Ok(row.into());
        }
        let rows: Vec<BalanceRow> = self.api.private("/v1/me/getbalance", &[]).await?;
        let assets = rows
            .into_iter()
            .filter(|row| !row.amount.is_zero())
            .map(|row| AssetBalance {
                asset: row.currency_code,
                total: row.amount,
                available: row.available,
            })
            .collect();
        Ok(Balances {
            assets,
            ..Balances::default()
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let mut positions = Vec::new();
        for instrument in self.wanted(symbol).await? {
            let params = [("product_code", instrument.native.as_str())];
            let lots: Vec<PositionRow> = self.api.private("/v1/me/getpositions", &params).await?;
            positions.extend(position(instrument.symbol.clone(), &lots)?);
        }
        Ok(positions)
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let body = order_body(order)?;
        let decode = |reply: &tradersdk_core::http::Reply| {
            let created: Created = changed(reply)?;
            match created.child_order_acceptance_id.is_empty() {
                true => Err(invalid("an accepted order without an id")),
                false => Ok(created.child_order_acceptance_id),
            }
        };
        let id = self
            .api
            .order("/v1/me/sendchildorder", body, decode)
            .await?;
        let known = Known {
            side: order.side,
            order_type: Some(order.order_type),
            price: order.price,
            quantity: order.quantity().unwrap_or_default(),
            filled: Decimal::ZERO,
        };
        self.orders.placed(&id, known);
        Ok(OrderAck::new(order, id))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let OrderId::Exchange(id) = id else {
            return Err(self.unsupported("cancel_order by client id"));
        };
        let instrument = self.instrument(symbol).await?;
        let field = match id.starts_with("JOR") {
            true => "child_order_id",
            false => "child_order_acceptance_id",
        };
        let mut body = json!({ "product_code": instrument.native });
        body[field] = json!(id);
        let path = "/v1/me/cancelchildorder";
        self.api.cancel(path, body.to_string(), 1).await
    }

    /// One request for each product. When some fail, the others are still sent
    /// and the first error is returned.
    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let mut result = Ok(());
        for instrument in self.wanted(symbol).await? {
            let body = json!({ "product_code": instrument.native }).to_string();
            let path = "/v1/me/cancelallchildorders";
            let sent = self.api.cancel(path, body, ORDER_WEIGHT).await;
            result = result.and(sent);
        }
        result
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let OrderId::Exchange(id) = id else {
            return Err(self.unsupported("order by client id"));
        };
        let instrument = self.instrument(symbol).await?;
        let field = match id.starts_with("JOR") {
            true => "child_order_id",
            false => "child_order_acceptance_id",
        };
        let rows = self.order_rows(&instrument.native, &[(field, id)]).await?;
        let found = rows
            .iter()
            .find(|row| row.child_order_acceptance_id == *id || row.child_order_id == *id);
        match found {
            Some(row) => row.order(&*self.instruments().await?),
            None => Err(ExchangeError::new(
                ErrorKind::Exchange,
                NAME,
                format!(
                    "order {id} is not listed: bitFlyer drops orders that ended without a \
                     fill and lists new ones with a delay, so this does not say that \
                     there is no such order"
                ),
            )),
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let book = self.instruments().await?;
        let mut orders = Vec::new();
        for instrument in self.wanted(symbol).await? {
            for row in self.open_rows(&instrument.native).await? {
                orders.push(row.order(&book)?);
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
        let book = self.instruments().await?;
        let mut orders = Vec::new();
        if limit == 0 {
            return Ok(orders);
        }
        for instrument in self.wanted(symbol).await? {
            for row in self.finished(&instrument.native, since_us, limit).await? {
                orders.push(row.order(&book)?);
            }
        }
        Ok(history::window(orders, since_us, limit, |order| {
            order.created_us.unwrap_or_default()
        }))
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let mut fills = Vec::new();
        if limit == 0 {
            return Ok(fills);
        }
        for instrument in self.wanted(symbol).await? {
            for row in self.executions(&instrument.native, since_us, limit).await? {
                fills.push(row.fill(instrument.symbol.clone())?);
            }
        }
        Ok(history::window(fills, since_us, limit, |fill| fill.ts_us))
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}
