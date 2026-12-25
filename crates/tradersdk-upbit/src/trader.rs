//! The [`Exchange`] of Upbit.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use tradersdk_core::exchange::*;
use tradersdk_core::http::Method;
use tradersdk_core::num;
use uuid::Uuid;

use crate::account;
use crate::api::{Api, Params, CANCEL_ALL_WEIGHT, ORDER_WEIGHT, READ_WEIGHT};
use crate::config::{HTTP, NAME};
use crate::wire::*;

const CAPABILITIES: Capabilities = Capabilities::of(&[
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
    Capability::AccountEvents,
]);

const RULES: OrderRules = OrderRules {
    spot_market_buy: MarketUnit::Quote,
    spot_market_sell: MarketUnit::Base,
    reduce_only: false,
    position_side: false,
    attached_exits: false,
    client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 64)),
    ..OrderRules::BASIC
};

/// Levels of an order book request.
const DEPTH: u32 = 30;
/// Orders of one page of open orders.
const OPEN_PAGE: usize = 100;
/// Pages of open orders read before giving up.
const OPEN_PAGES: u32 = 100;
/// Orders one cancel-all request takes.
const CANCEL_PAGE: usize = 300;
/// Cancel-all is taken once in two seconds.
const CANCEL_PAUSE: Duration = Duration::from_secs(2);

/// Upbit spot.
///
/// What is particular to it:
/// - Spot only, and no test network.
/// - A market buy takes an amount of the quote currency, a market sell an
///   amount of coins.
/// - There are no stop or take profit orders.
/// - Orders are sent without `smp_type`, so the default of the region decides
///   what happens when an order would fill one's own: in Korea the resting
///   order is cancelled.
/// - There is no list of the account's trades, so `fills` is unsupported:
///   fills come from `account_events`, and `order` gives the filled size and
///   average price.
/// - `order_history` finds orders by the time they were created, and without
///   a start it covers the last seven days.
/// - `edit_order` cancels the order and places a new one with a new id. When
///   the old order fills before it is cancelled, no new order appears.
/// - `cancel_all_orders` leaves reserved (`watch`) orders, which Upbit does
///   not cancel in bulk.
/// - The ticker has no bid and ask, and no 24 hour high, low and open.
/// - Candles of periods without trades do not exist.
#[derive(Clone)]
pub struct UpbitTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

/// The parameter that names one order.
fn named(id: &OrderId) -> (&'static str, String) {
    match id {
        OrderId::Exchange(id) => ("uuid", id.clone()),
        OrderId::Client(id) => ("identifier", id.clone()),
    }
}

impl UpbitTrader {
    /// A trader of the region that the hosts of the config belong to, Korea by
    /// default. Spot only, and there is no test network.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        config.choose(NAME, HTTP, None)?;
        if config.market_type != MarketType::Spot {
            return Err(ExchangeError::unsupported(
                NAME,
                "Upbit has spot markets only",
            ));
        }
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    async fn order_row(&self, id: &OrderId) -> ExchangeResult<OrderRow> {
        self.api
            .private(Method::Get, READ_WEIGHT, "/v1/order", &vec![named(id)])
            .await
    }

    /// The order, when it is one of this market.
    async fn order_of(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<OrderRow> {
        let row = self.order_row(id).await?;
        if row.market != instrument.native {
            return Err(ExchangeError::new(
                ErrorKind::OrderNotFound,
                NAME,
                format!("no order {} on {}", id.as_str(), instrument.symbol),
            ));
        }
        Ok(row)
    }
}

#[async_trait]
impl Exchange for UpbitTrader {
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
        RULES
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let rows: Vec<MarketRow> = self.api.public("/v1/market/all", &Vec::new()).await?;
        let mut instruments = Vec::with_capacity(rows.len());
        for row in rows {
            match row.instrument() {
                Ok(instrument) => instruments.push(instrument),
                Err(error) => tracing::warn!("upbit: {} is left out: {error}", row.name()),
            }
        }
        Ok(instruments)
    }

    /// Upbit has no time endpoint. This is the time of the newest order book
    /// of a busy market, which changes many times a second.
    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let book = self.instruments().await?;
        let market = ["KRW-BTC", "SGD-BTC", "IDR-BTC", "THB-BTC", "USDT-BTC"]
            .into_iter()
            .find(|market| book.all().iter().any(|known| known.native == *market))
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no bitcoin market is listed"))?;
        let rows: Vec<BookRow> = self
            .api
            .public("/v1/orderbook", &vec![("markets", market.to_owned())])
            .await?;
        rows.first()
            .map(|row| row.timestamp * 1_000)
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no order book"))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let rows: Vec<TickerRow> = self
            .api
            .public("/v1/ticker", &vec![("markets", instrument.native.clone())])
            .await?;
        rows.into_iter()
            .next()
            .map(|row| row.ticker(&instrument.symbol))
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no ticker"))
    }

    /// At most 30 levels a side, which is all Upbit has.
    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let count = match depth {
            0 => DEPTH,
            depth => depth.min(DEPTH),
        };
        let params = vec![
            ("markets", instrument.native.clone()),
            ("count", count.to_string()),
        ];
        let rows: Vec<BookRow> = self.api.public("/v1/orderbook", &params).await?;
        rows.into_iter()
            .next()
            .map(|row| row.book(&instrument.symbol))
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no order book"))
    }

    async fn candles(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let instrument = self.instrument(symbol).await?;
        self.read_candles(&instrument.native, interval, since_us, limit)
            .await
    }

    /// Trades of today and the seven days before.
    async fn public_trades(&self, symbol: &str, limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        let instrument = self.instrument(symbol).await?;
        self.read_trades(&instrument, limit).await
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let rows: Vec<AccountRow> = self
            .api
            .private(Method::Get, READ_WEIGHT, "/v1/accounts", &Vec::new())
            .await?;
        Ok(Balances {
            assets: rows.into_iter().map(AccountRow::balance).collect(),
            equity: None,
            available: None,
            currency: None,
        })
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let instrument = &order.instrument;
        let buy = order.side == OrderSide::Buy;
        let mut params: Params = vec![
            ("market", instrument.native.clone()),
            ("side", if buy { "bid" } else { "ask" }.to_owned()),
        ];
        match (order.order_type, buy, order.amount) {
            (OrderType::Limit, _, Amount::Base(quantity)) => {
                let Some(price) = order.price else {
                    return Err(ExchangeError::invalid_order(
                        NAME,
                        "a limit order needs a price",
                    ));
                };
                params.push(("volume", num::plain(quantity)));
                params.push(("price", num::plain(price)));
                params.push(("ord_type", "limit".to_owned()));
                let lifetime = match order.time_in_force {
                    TimeInForce::GTC => None,
                    TimeInForce::IOC => Some("ioc"),
                    TimeInForce::FOK => Some("fok"),
                    TimeInForce::PostOnly | TimeInForce::GTX => Some("post_only"),
                };
                if let Some(lifetime) = lifetime {
                    params.push(("time_in_force", lifetime.to_owned()));
                }
            }
            (OrderType::Market, true, Amount::Quote(amount)) => {
                params.push(("price", num::plain(amount)));
                params.push(("ord_type", "price".to_owned()));
            }
            (OrderType::Market, false, Amount::Base(quantity)) => {
                params.push(("volume", num::plain(quantity)));
                params.push(("ord_type", "market".to_owned()));
            }
            (OrderType::Market, true, Amount::Base(_)) => {
                return Err(ExchangeError::invalid_order(
                    NAME,
                    "a market buy takes an amount of the quote currency",
                ))
            }
            (OrderType::Market, false, Amount::Quote(_)) => {
                return Err(ExchangeError::invalid_order(
                    NAME,
                    "a market sell takes an amount of coins",
                ))
            }
            _ => return Err(self.unsupported("this order type")),
        }
        // A market order of Upbit fills what it can, and cannot be told to
        // fill all or nothing.
        if order.order_type == OrderType::Market && order.time_in_force == TimeInForce::FOK {
            return Err(self.unsupported("a fill-or-kill market order"));
        }
        params.push(("identifier", order.client_id().to_owned()));
        let row: OrderRow = self
            .api
            .private(Method::Post, ORDER_WEIGHT, "/v1/orders", &params)
            .await?;
        let mut ack = OrderAck::new(order, row.uuid.clone());
        ack.ts_us = row.created_us();
        Ok(ack)
    }

    /// Cancel a limit order and place it again, in one request. `quantity` is
    /// the new total with what has filled. The new order has a new id and a new
    /// client id. A fill that comes between the reading of the order and its
    /// cancel is not taken off the new size.
    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        if quantity.is_none() && price.is_none() {
            return Err(ExchangeError::invalid_order(NAME, "nothing to change"));
        }
        let instrument = self.instrument(symbol).await?;
        let old = self.order_of(&instrument, id).await?;
        let current = old.order()?;
        if old.ord_type != "limit" {
            return Err(ExchangeError::invalid_order(
                NAME,
                "only a limit order can be changed",
            ));
        }
        let price = match price {
            Some(price) => instrument.round_price(price, current.side),
            None => current
                .price
                .ok_or_else(|| ExchangeError::invalid_response(NAME, "an order without price"))?,
        };
        let volume = match quantity {
            Some(total) => {
                let rest = instrument.round_qty(total - current.filled);
                if rest <= Decimal::ZERO {
                    return Err(ExchangeError::invalid_order(
                        NAME,
                        "the new size is not above what has filled",
                    ));
                }
                num::plain(rest)
            }
            None => "remain_only".to_owned(),
        };
        let client = Uuid::new_v4().to_string();
        let (name, value) = named(id);
        let previous = match name {
            "uuid" => "prev_order_uuid",
            _ => "prev_order_identifier",
        };
        let mut params: Params = vec![
            (previous, value),
            ("new_ord_type", "limit".to_owned()),
            ("new_volume", volume),
            ("new_price", num::plain(price)),
        ];
        // Left out, these would fall back to their defaults.
        if let Some(lifetime) = old.time_in_force.clone().filter(|text| !text.is_empty()) {
            params.push(("new_time_in_force", lifetime));
        }
        if let Some(smp) = old.smp_type.clone().filter(|text| !text.is_empty()) {
            params.push(("new_smp_type", smp));
        }
        params.push(("new_identifier", client.clone()));
        let answer: ExchangeResult<Replaced> = self
            .api
            .private(
                Method::Post,
                ORDER_WEIGHT,
                "/v1/orders/cancel_and_new",
                &params,
            )
            .await;
        answer
            .and_then(|answer| EditAck::replaced(NAME, answer.new_order_uuid, Some(client.clone())))
            .map_err(|error| match error.kind() {
                ErrorKind::OutcomeUnknown => error.with_client_order_id(client),
                _ => error,
            })
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        self.instrument(symbol).await?;
        // Upbit names an order without its market.
        let _: OrderRow = self
            .api
            .private(Method::Delete, ORDER_WEIGHT, "/v1/order", &vec![named(id)])
            .await?;
        Ok(())
    }

    /// Without a symbol, the orders of every market.
    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let mut params: Params = Vec::new();
        if let Some(symbol) = symbol {
            params.push(("pairs", self.instrument(symbol).await?.native.clone()));
        }
        params.push(("count", CANCEL_PAGE.to_string()));
        loop {
            let answer: CancelledAll = self
                .api
                .private(
                    Method::Delete,
                    CANCEL_ALL_WEIGHT,
                    "/v1/orders/open",
                    &params,
                )
                .await?;
            if answer.failed.count > 0 {
                return Err(ExchangeError::new(
                    ErrorKind::Exchange,
                    NAME,
                    format!("{} orders were not cancelled", answer.failed.count),
                ));
            }
            if answer.success.count < CANCEL_PAGE {
                return Ok(());
            }
            tokio::time::sleep(CANCEL_PAUSE).await;
        }
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        self.order_of(&instrument, id).await?.order()
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let mut filter: Params = Vec::new();
        if let Some(symbol) = symbol {
            filter.push(("market", self.instrument(symbol).await?.native.clone()));
        }
        filter.push(("states[]", "wait".to_owned()));
        filter.push(("states[]", "watch".to_owned()));
        let mut orders: Vec<Order> = Vec::new();
        for page in 1..=OPEN_PAGES {
            let mut params = filter.clone();
            params.push(("page", page.to_string()));
            params.push(("limit", OPEN_PAGE.to_string()));
            // Oldest first, so that a new order does not move the pages.
            params.push(("order_by", "asc".to_owned()));
            let rows: Vec<OrderRow> = self
                .api
                .private(Method::Get, READ_WEIGHT, "/v1/orders/open", &params)
                .await?;
            let last = rows.len() < OPEN_PAGE;
            for row in rows {
                let order = row.order()?;
                if !orders.iter().any(|known| known.order_id == order.order_id) {
                    orders.push(order);
                }
            }
            if last {
                return Ok(orders);
            }
        }
        Err(ExchangeError::new(
            ErrorKind::Exchange,
            NAME,
            "more open orders than the adapter reads",
        ))
    }

    async fn order_history(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let market = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?.native.clone()),
            None => None,
        };
        self.closed_orders(market.as_deref(), since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(account::Feed::new(self.clone()), buffer).await
    }
}
