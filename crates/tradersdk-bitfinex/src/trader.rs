//! The exchange interface over the HTTP API.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::json;
use tradersdk_core::exchange::*;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::Api;
use crate::config::NAME;
use crate::history::FUNDING_EVERY_US;
use crate::orders::Named;
use crate::wire::{self, Currencies, Names};

/// The most leverage that any contract takes.
const MOST_LEVERAGE: u32 = 100;

/// The leverage, if the contract takes that much.
pub(crate) fn checked_leverage(instrument: &Instrument, leverage: u32) -> ExchangeResult<u32> {
    let most = instrument.max_leverage.unwrap_or(MOST_LEVERAGE);
    if leverage == 0 || leverage > most {
        let message = format!("{} takes a leverage of 1 to {most}", instrument.symbol);
        return Err(ExchangeError::invalid_order(NAME, message));
    }
    Ok(leverage)
}

/// The perpetual whose status gives the time of the exchange.
const CLOCK: &str = "status/deriv?keys=tBTCF0:USTF0";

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
    Capability::Positions,
    Capability::SetLeverage,
]);

/// Bitfinex: the exchange wallet on spot, or the perpetuals settled in USDt
/// and in Bitcoin with the margin wallet.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about Bitfinex:
///
/// - Orders, changes and cancellations go over a WebSocket when it is open, see
///   [`connect_orders`](Exchange::connect_orders).
/// - Leverage is a field of each order, not a setting. An order that names none
///   ([`OrderRequest::leverage`]) carries what
///   [`set_leverage`](Exchange::set_leverage) has kept in this trader and its
///   clones. That is not known after a restart: then the order gets the 10 of
///   Bitfinex. A changed order keeps its own.
/// - [`cancel_all_orders`](Exchange::cancel_all_orders) reads the open orders
///   of the market and cancels them by id.
/// - Margin trading on spot pairs is not covered: its orders, fills and
///   positions are left out.
/// - There is no time request, so [`server_time_us`](Exchange::server_time_us)
///   is the time of the last perpetual status, up to a few seconds old.
/// - A client order id is a number, unique for a UTC day.
/// - There are no take-profit orders. A stop loss is an order of its own: that
///   of an entry is sent right after it.
/// - Closed orders are kept for two weeks. There are no four hour candles, and
///   the history of the open interest is not offered here.
/// - Funding rates come from records of every minute. One request holds about
///   ten rates, so a year of them takes a hundred requests.
/// - Paper trading has the `TEST` pairs only: with `testnet`, only those are
///   listed, and they need the key of a paper sub-account.
#[derive(Clone)]
pub struct BitfinexTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    leverage: Arc<Mutex<HashMap<String, u32>>>,
    currencies: Arc<RwLock<Currencies>>,
}

impl BitfinexTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let cache = config.instrument_cache(NAME);
        Ok(Self {
            currencies: cache.beside(),
            cache,
            api: Api::new(config)?,
            leverage: Arc::default(),
        })
    }

    /// Connect with an API key. An empty key or secret leaves the public calls.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`BitfinexTrader::with_config`]
    /// returns that as an error.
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
        Names {
            book,
            market: self.market_type(),
        }
    }

    /// The currency names, as read with the instruments.
    pub(crate) fn currencies(&self) -> Currencies {
        self.currencies
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn leverage_of(&self, native: &str) -> Option<u32> {
        let leverage = self.leverage.lock();
        let leverage = leverage.unwrap_or_else(PoisonError::into_inner);
        leverage.get(native).copied()
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    /// The status row of a perpetual.
    async fn status(&self, instrument: &Instrument) -> ExchangeResult<serde_json::Value> {
        let path = format!("status/deriv?keys={}", instrument.native);
        let mut answer = self.api.get(&path, 1).await?;
        match answer[0].is_array() {
            true => Ok(answer[0].take()),
            false => Err(ExchangeError::symbol_not_found(NAME, &instrument.symbol)),
        }
    }

    /// The open orders of this market.
    pub(crate) async fn open_of(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let names = self.names(&book);
        let rows = self.open_rows(instrument.as_deref(), json!({})).await?;
        let orders = rows
            .iter()
            .filter_map(|row| names.order(row, true).transpose());
        let mut orders = orders.collect::<ExchangeResult<Vec<_>>>()?;
        orders.sort_by_key(|order| (order.created_us, order.order_id.clone()));
        Ok(orders)
    }
}

#[async_trait]
impl Exchange for BitfinexTrader {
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
            // Bitfinex has no take-profit order that is safe to stand alone.
            order_types: &[
                OrderType::Market,
                OrderType::Limit,
                OrderType::StopMarket,
                OrderType::StopLimit,
            ],
            trigger_by: &[TriggerBy::Last],
            reduce_only: self.market_type() == MarketType::Swap,
            position_side: false,
            leverage: match self.market_type() {
                MarketType::Spot => &[],
                MarketType::Swap => &[InstrumentKind::Linear],
            },
            // At most 13 digits fit into the 45 bits of a client order id.
            client_id: Some(ClientIdRule::new(ClientIdFormat::Digits, 13)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let (pairs, limits) = match self.market_type() {
            MarketType::Spot => ("pub:list:pair:exchange", "pub:info:pair"),
            MarketType::Swap => ("pub:list:pair:futures", "pub:info:pair:futures"),
        };
        let path = format!("conf/{pairs},{limits},pub:map:currency:sym");
        let answer = self.api.get(&path, 1).await?;
        let testnet = self.api.config().testnet;
        let (instruments, currencies) = wire::instruments(&answer, self.market_type(), testnet)?;
        *self
            .currencies
            .write()
            .unwrap_or_else(PoisonError::into_inner) = currencies;
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let answer = self.api.get(CLOCK, 1).await?;
        wire::need_time(&answer[0][1], "status time")
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        if self.market_type() == MarketType::Spot {
            return self.best_prices(symbol).await;
        }
        let instrument = self.instrument(symbol).await?;
        let (ticker, status) =
            tokio::try_join!(self.best_prices(symbol), self.status(&instrument))?;
        Ok(Ticker {
            mark: wire::mark_price(&status),
            ..ticker
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let path = format!("ticker/{}", instrument.native);
        let answer = self.api.get(&path, 1).await?;
        wire::ticker(&answer, instrument.symbol.clone())
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let length = match depth {
            0..=1 => 1,
            2..=25 => 25,
            _ => 100,
        };
        let path = format!("book/{}/P0?len={length}", instrument.native);
        let answer = self.api.get(&path, 1).await?;
        wire::book(&answer, instrument.symbol.clone(), depth.max(1) as usize)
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
        let limit = limit.min(10_000);
        let path = format!("trades/{}/hist?limit={limit}&sort=-1", instrument.native);
        let answer = self.api.get(&path, 6).await?;
        wire::rows(&answer, "trades")?
            .iter()
            .rev()
            .map(|row| wire::public_trade(row, &instrument.symbol))
            .collect()
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let row = self.status(&instrument).await?;
        Ok(FundingRate {
            symbol: instrument.symbol.clone(),
            rate: wire::need(&row[12], "funding rate")?,
            funding_us: wire::need_time(&row[8], "funding time")?,
            interval_us: Some(FUNDING_EVERY_US),
        })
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
        let row = self.status(&instrument).await?;
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity: wire::need(&row[18], "open interest")?,
            value: None,
            ts_us: wire::time_us(&row[1]),
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        // For the names of the currencies.
        self.instruments().await?;
        let answer = self.api.read("auth/r/wallets", &json!({})).await?;
        wire::balances(&answer, self.market_type(), &self.currencies())
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let names = self.names(&book);
        let answer = self.api.read("auth/r/positions", &json!({})).await?;
        let mut positions = Vec::new();
        for row in wire::rows(&answer, "positions")? {
            let of_wanted = wanted
                .as_ref()
                .is_none_or(|instrument| row[0] == instrument.native.as_str());
            if of_wanted {
                positions.extend(names.position(row)?);
            }
        }
        Ok(positions)
    }

    /// Kept by this trader and sent with each contract order.
    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        checked_leverage(&instrument, leverage)?;
        let kept = self.leverage.lock();
        let mut kept = kept.unwrap_or_else(PoisonError::into_inner);
        kept.insert(instrument.native.clone(), leverage);
        Ok(())
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        self.send_order(order).await
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        self.change_order(symbol, id, quantity, price).await
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        self.cancel_one(symbol, id).await
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        self.cancel_many(symbol).await
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let named = Named::read(id)?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        let body = match named {
            Named::Id(id) => json!({ "id": [id] }),
            Named::Client(_) => json!({}),
        };
        // An open order, then the history of the ones that ended.
        let open = self.open_rows(Some(&instrument), body.clone()).await?;
        let newest = |rows: &[serde_json::Value]| {
            rows.iter()
                .filter(|row| named.is(row))
                .max_by_key(|row| wire::int(&row[4]))
                .cloned()
        };
        let mut found = newest(&open).map(|row| (row, true));
        if found.is_none() {
            let path = format!("auth/r/orders/{}/hist", instrument.native);
            let mut body = body;
            body["limit"] = json!(2_500);
            let answer = self.api.read(&path, &body).await?;
            found = newest(wire::rows(&answer, "order history")?).map(|row| (row, false));
        }
        let order = match found {
            Some((row, live)) => names.order(&row, live)?,
            None => None,
        };
        order.ok_or_else(|| {
            let message = format!("no order {} on {symbol}", id.as_str());
            ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
        })
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        self.open_of(symbol).await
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
        self.instruments().await?;
        self.read_fills(symbol, since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}
