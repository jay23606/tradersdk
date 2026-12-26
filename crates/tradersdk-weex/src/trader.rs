//! The exchange interface over the HTTP API.

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::percent_encode;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{Access, Api};
use crate::config::NAME;
use crate::wire::{
    self, AccountConfig, Answered, BookRow, BookTickerRow, ExchangeInfo, FuturesBalance,
    FuturesSymbol, Level, Names, OpenInterestRow, OrderRow, PositionRow, PremiumRow, ServerTime,
    SpotAccount, SpotSymbol, SymbolConfig, TickerRow, TradeRow, ALGO,
};

/// Open orders that one page holds.
const OPEN_PAGE: usize = 100;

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

/// The test network of the futures market has no streams.
const SIM: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::Balances,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PlaceOrder,
    Capability::CancelOrder,
    Capability::CancelAllOrders,
    Capability::GetOrder,
    Capability::OpenOrders,
    Capability::OrderHistory,
    Capability::Fills,
]);

const SWAP: Capabilities = SIM.with(&[Capability::AccountEvents]);

/// WEEX: the spot market, or the perpetual contracts.
///
/// Clones share the connections, the request limit and the instrument list.
///
/// What is special about WEEX:
///
/// - Orders go over HTTP: the exchange has no WebSocket method for them.
///   Their statuses and fills come from the private stream.
/// - The id of a futures order with a trigger starts with `algo-`.
/// - A sell without `reduce_only` and without a position side opens a short
///   position, a buy a long one.
/// - [`edit_order`](Exchange::edit_order) exists on spot only, for plain limit
///   orders. It puts a new order in the place of the old one, with the same time
///   in force. The exchange refuses it for an order with a take profit or a stop
///   loss. The error of a lost answer has the client id of the new order.
/// - Cancelling all orders covers trigger orders on the futures market. For spot
///   the documentation does not say whether they are cancelled too.
/// - Whether positions are held apart for both sides cannot be changed through
///   the API.
/// - The test network is the futures market only, without streams.
#[derive(Clone)]
pub struct WeexTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl WeexTrader {
    /// Connect with these settings. Public calls need no credentials.
    ///
    /// The credentials need the passphrase of the API key. The spot market has
    /// no test network.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    /// Connect with an API key. An empty key or secret leaves the public calls.
    /// Every call of the spot test network fails, as there is none.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`WeexTrader::with_config`] returns
    /// that as an error.
    #[must_use]
    pub fn new(
        api_key: &str,
        api_secret: &str,
        passphrase: Option<&str>,
        testnet: bool,
        market_type: MarketType,
    ) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            let credentials = Credentials::new(api_key, api_secret)
                .with_passphrase(passphrase.unwrap_or_default());
            config = config.credentials(credentials);
        }
        Self {
            cache: config.instrument_cache(NAME),
            api: Api::unchecked(config).expect("the HTTP client starts"),
        }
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

    fn swap(&self) -> bool {
        self.market_type() == MarketType::Swap
    }

    /// The path of a public market call.
    pub(crate) fn market_path(&self, name: &str) -> String {
        match self.swap() {
            true => format!("/capi/v3/market/{name}"),
            false => format!("/api/v3/market/{name}"),
        }
    }

    /// The last prices of an instrument and what was traded in a day.
    async fn day_row(&self, instrument: &Instrument) -> ExchangeResult<TickerRow> {
        let query = format!("symbol={}", instrument.native);
        let path = self.market_path("ticker/24hr");
        let rows = if self.swap() {
            let rows: Vec<Value> = self.api.get(Access::Public, &path, &query, 40).await?;
            wire::rows::<TickerRow>(rows, &path)?
        } else {
            vec![self.api.get(Access::Public, &path, &query, 2).await?]
        };
        rows.into_iter()
            .find(|row| row.symbol == instrument.native)
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
    }

    /// The best bid and ask of a perpetual.
    async fn best_row(&self, instrument: &Instrument) -> ExchangeResult<Option<BookTickerRow>> {
        let query = format!("symbol={}", instrument.native);
        let path = self.market_path("ticker/bookTicker");
        let rows: Vec<Value> = self.api.get(Access::Public, &path, &query, 1).await?;
        let rows = wire::rows::<BookTickerRow>(rows, &path)?;
        Ok(rows.into_iter().find(|row| row.symbol == instrument.native))
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.swap() {
            true => Ok(()),
            false => Err(self.unsupported(call)),
        }
    }

    /// `symbol=..` for an instrument, empty for the whole market.
    pub(crate) async fn scope(&self, symbol: Option<&str>) -> ExchangeResult<String> {
        Ok(match symbol {
            Some(symbol) => format!("symbol={}", self.instrument(symbol).await?.native),
            None => String::new(),
        })
    }

    /// The trigger orders that are still waiting.
    pub(crate) async fn open_algo_rows(&self, scope: &str) -> ExchangeResult<Vec<OrderRow>> {
        let mut found = Vec::new();
        for page in 1.. {
            let query = joined(scope, &format!("page={page}&limit={OPEN_PAGE}"));
            let path = "/capi/v3/openAlgoOrders";
            let rows: Vec<Value> = self.api.get(Access::Signed, path, &query, 3).await?;
            let more = rows.len() >= OPEN_PAGE;
            found.extend(wire::rows::<OrderRow>(rows, path)?);
            if !more {
                break;
            }
        }
        Ok(found)
    }

    /// The plain orders that are still open.
    async fn open_rows(&self, scope: &str) -> ExchangeResult<Vec<OrderRow>> {
        if !self.swap() {
            let path = "/api/v3/openOrders";
            let rows: Vec<Value> = self.api.get(Access::Signed, path, scope, 3).await?;
            return wire::rows(rows, path);
        }
        let mut found = Vec::new();
        for page in 0.. {
            let query = joined(scope, &format!("page={page}&limit={OPEN_PAGE}"));
            let path = "/capi/v3/openOrders";
            let rows: Vec<Value> = self.api.get(Access::Signed, path, &query, 2).await?;
            let more = rows.len() >= OPEN_PAGE;
            found.extend(wire::rows::<OrderRow>(rows, path)?);
            if !more {
                break;
            }
        }
        Ok(found)
    }

    async fn symbol_config(&self, instrument: &Instrument) -> ExchangeResult<SymbolConfig> {
        let path = "/capi/v3/account/symbolConfig";
        let query = format!("symbol={}", instrument.native);
        let rows: Vec<Value> = self.api.get(Access::Signed, path, &query, 5).await?;
        let rows = wire::rows::<SymbolConfig>(rows, path)?;
        let found = rows.into_iter().find(|row| row.symbol == instrument.native);
        found.ok_or_else(|| {
            let message = format!("no settings of {}", instrument.symbol);
            ExchangeError::invalid_response(NAME, message)
        })
    }

    /// Cancel a trigger order of the futures market.
    async fn cancel_algo(&self, id: &str) -> ExchangeResult<()> {
        let path = "/capi/v3/algoOrder";
        let query = format!("orderId={}", percent_encode(id));
        let answer: Answered = self.api.delete(path, &query, 1).await?;
        answer.accepted(path).map(drop)
    }

    /// The futures order with this client id: the exchange finds one by its own
    /// id only, so the lists are searched.
    async fn contract_order(
        &self,
        scope: &str,
        id: &str,
    ) -> ExchangeResult<Option<(OrderRow, bool)>> {
        let named = |row: &OrderRow| row.client_order_id() == Some(id);
        if let Some(row) = self.open_rows(scope).await?.into_iter().find(named) {
            return Ok(Some((row, false)));
        }
        if let Some(row) = self.open_algo_rows(scope).await?.into_iter().find(named) {
            return Ok(Some((row, true)));
        }
        let path = "/capi/v3/order/history";
        let query = joined(scope, &format!("limit={OPEN_PAGE}"));
        let rows: Vec<Value> = self.api.get(Access::Signed, path, &query, 10).await?;
        let rows = wire::rows::<OrderRow>(rows, path)?;
        if let Some(row) = rows.into_iter().find(named) {
            return Ok(Some((row, false)));
        }
        let ended = self.past_algo_rows(scope).await?;
        Ok(ended.into_iter().find(named).map(|row| (row, true)))
    }

    /// Cancel every order a list of contracts names, and fail if one stays.
    /// Cancel all orders of a scope. An error names the ones that stay.
    async fn cancel_scope(&self, path: &str, scope: &str) -> ExchangeResult<()> {
        let rows: Vec<Value> = self.api.delete(path, scope, 5).await?;
        let mut failed = Vec::new();
        let mut first = None;
        for row in wire::rows::<Answered>(rows, path)? {
            let id = row.order_id.clone().unwrap_or_default();
            if let Err(error) = row.accepted(path) {
                failed.push(id);
                first.get_or_insert(error);
            }
        }
        match first {
            None => Ok(()),
            Some(error) => {
                let message = format!("orders {} are not cancelled: {error}", failed.join(", "));
                Err(ExchangeError::new(error.kind(), NAME, message))
            }
        }
    }

    fn not_found(&self, symbol: &str, id: &str) -> ExchangeError {
        let message = format!("no order {id} on {symbol}");
        ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
    }
}

/// Two parts of a query. The first may be empty.
pub(crate) fn joined(scope: &str, more: &str) -> String {
    match scope {
        "" => more.to_owned(),
        _ => format!("{scope}&{more}"),
    }
}

/// The query that names an order of the spot market.
fn spot_named(id: &OrderId) -> String {
    let field = match id {
        OrderId::Exchange(_) => "orderId",
        OrderId::Client(_) => "origClientOrderId",
    };
    format!("{field}={}", percent_encode(id.as_str()))
}

fn side_name(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    }
}

fn time_in_force(value: TimeInForce) -> &'static str {
    match value {
        TimeInForce::GTC => "GTC",
        TimeInForce::IOC => "IOC",
        TimeInForce::FOK => "FOK",
        TimeInForce::GTX | TimeInForce::PostOnly => "POST_ONLY",
    }
}

fn working_type(trigger: TriggerBy) -> ExchangeResult<&'static str> {
    match trigger {
        TriggerBy::Last => Ok("CONTRACT_PRICE"),
        TriggerBy::Mark => Ok("MARK_PRICE"),
        TriggerBy::Index => Err(cannot("a trigger by the index price")),
    }
}

/// Something in an order that the exchange has no field for.
fn cannot(what: &str) -> ExchangeError {
    ExchangeError::invalid_order(NAME, format!("WEEX does not take {what}"))
}

/// The side of the position an order belongs to. The exchange wants it on every
/// futures order.
fn position_side(order: &PreparedOrder) -> &'static str {
    let side = order.position_side.unwrap_or({
        // An order that only reduces is on the side it closes.
        match (order.side, order.reduce_only) {
            (OrderSide::Buy, false) | (OrderSide::Sell, true) => PositionSide::Long,
            (OrderSide::Sell, false) | (OrderSide::Buy, true) => PositionSide::Short,
        }
    });
    match side {
        PositionSide::Long => "LONG",
        PositionSide::Short => "SHORT",
    }
}

/// The path and the body of a new futures order.
fn contract_body(order: &PreparedOrder) -> ExchangeResult<(&'static str, Value)> {
    let Amount::Base(size) = order.amount else {
        return Err(cannot("a size in the quote coin for a contract"));
    };
    for exit in [&order.take_profit, &order.stop_loss].into_iter().flatten() {
        if exit.order_price.is_some() {
            return Err(cannot("a limit price of an exit"));
        }
    }
    let conditional = match order.order_type {
        OrderType::Market | OrderType::Limit => None,
        OrderType::StopMarket => Some("STOP_MARKET"),
        OrderType::StopLimit => Some("STOP"),
        OrderType::TakeProfitMarket => Some("TAKE_PROFIT_MARKET"),
        OrderType::TakeProfitLimit => Some("TAKE_PROFIT"),
        OrderType::TrailingStop => return Err(cannot("a trailing stop without a callback rate")),
    };
    let mut body = json!({
        "symbol": order.instrument.native,
        "side": side_name(order.side),
        "positionSide": position_side(order),
        "quantity": plain(size),
    });
    if let Some(price) = order.price {
        body["price"] = json!(plain(price));
    }
    if order.reduce_only {
        body["reduceOnly"] = json!(true);
    }
    let (path, take_profit, stop_loss) = match conditional {
        None => {
            body["type"] = json!(if order.price.is_some() {
                "LIMIT"
            } else {
                "MARKET"
            });
            body["newClientOrderId"] = json!(order.client_order_id);
            match (order.price, order.time_in_force) {
                (Some(_), value) => body["timeInForce"] = json!(time_in_force(value)),
                (None, TimeInForce::GTC | TimeInForce::IOC) => {}
                (None, _) => return Err(cannot("this time in force for a market order")),
            }
            ("/capi/v3/order", "tpTriggerPrice", "slTriggerPrice")
        }
        Some(kind) => {
            if order.trigger_by != TriggerBy::Last {
                return Err(cannot("a price to trigger by for an order with a trigger"));
            }
            // A market order has no lifetime to choose: the core gives it IOC.
            let asked = order.time_in_force;
            let kept = match order.price {
                Some(_) => asked == TimeInForce::GTC,
                None => matches!(asked, TimeInForce::GTC | TimeInForce::IOC),
            };
            if !kept {
                return Err(cannot("a time in force for an order with a trigger"));
            }
            let trigger = order
                .trigger_price
                .ok_or_else(|| cannot("no trigger price"))?;
            body["type"] = json!(kind);
            body["clientAlgoId"] = json!(order.client_order_id);
            body["triggerPrice"] = json!(plain(trigger));
            (
                "/capi/v3/algoOrder",
                "presetTakeProfitPrice",
                "presetStopLossPrice",
            )
        }
    };
    for (exit, price, working) in [
        (&order.take_profit, take_profit, "TpWorkingType"),
        (&order.stop_loss, stop_loss, "SlWorkingType"),
    ] {
        let Some(exit) = exit else { continue };
        body[price] = json!(plain(exit.trigger_price));
        body[working] = json!(working_type(exit.trigger_by)?);
    }
    Ok((path, body))
}

/// The body of a new spot order.
fn spot_body(order: &PreparedOrder) -> ExchangeResult<Value> {
    let kind = match order.order_type {
        OrderType::Market => "MARKET",
        OrderType::Limit => "LIMIT",
        OrderType::StopMarket => "STOP_LOSS",
        OrderType::StopLimit => "STOP_LOSS_LIMIT",
        OrderType::TakeProfitMarket => "TAKE_PROFIT",
        OrderType::TakeProfitLimit => "TAKE_PROFIT_LIMIT",
        OrderType::TrailingStop => return Err(cannot("a trailing stop on spot")),
    };
    let mut body = json!({
        "symbol": order.instrument.native,
        "side": side_name(order.side),
        "type": kind,
        "newClientOrderId": order.client_order_id,
    });
    match order.amount {
        Amount::Base(size) => body["quantity"] = json!(plain(size)),
        Amount::Quote(size) if order.order_type == OrderType::Market => {
            body["quoteOrderQty"] = json!(plain(size));
        }
        Amount::Quote(_) => return Err(cannot("a size in the quote coin here")),
    }
    if let Some(price) = order.price {
        body["price"] = json!(plain(price));
        body["timeInForce"] = json!(time_in_force(order.time_in_force));
    } else if !matches!(order.time_in_force, TimeInForce::GTC | TimeInForce::IOC) {
        return Err(cannot("this time in force for a market order"));
    }
    if let Some(price) = order.trigger_price {
        if order.trigger_by != TriggerBy::Last {
            return Err(cannot("a trigger by another price than the last one"));
        }
        body["stopPrice"] = json!(plain(price));
    }
    for (exit, field) in [
        (&order.take_profit, "takeProfitPrice"),
        (&order.stop_loss, "stopLossPrice"),
    ] {
        let Some(exit) = exit else { continue };
        let plain_parent = matches!(order.order_type, OrderType::Market | OrderType::Limit)
            && matches!(order.amount, Amount::Base(_));
        if !plain_parent {
            return Err(cannot(
                "exits on an order with a trigger or a size in the quote coin",
            ));
        }
        if exit.order_price.is_some() || exit.trigger_by != TriggerBy::Last {
            return Err(cannot(
                "an exit other than a market order by the last price",
            ));
        }
        body[field] = json!(plain(exit.trigger_price));
    }
    Ok(body)
}

fn levels(levels: Vec<Level>, depth: u32) -> Vec<BookLevel> {
    levels
        .into_iter()
        .take(depth as usize)
        .map(|Level(price, quantity)| BookLevel { price, quantity })
        .collect()
}

#[async_trait]
impl Exchange for WeexTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.config().market_type
    }

    fn capabilities(&self) -> Capabilities {
        match self.market_type() {
            MarketType::Spot => SPOT,
            MarketType::Swap if self.api.config().testnet => SIM,
            MarketType::Swap => SWAP,
        }
    }

    fn order_rules(&self) -> OrderRules {
        let swap = self.swap();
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
            attached_exits: true,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 36)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        // The symbols the API may trade. The others are listed as not active.
        let path = match self.swap() {
            true => "/capi/v3/market/apiTradingSymbols",
            false => "/api/v3/apiTradingSymbols",
        };
        let listed: BTreeSet<String> = self.api.get(Access::Public, path, "", 5).await?;
        let path = match self.swap() {
            true => "/capi/v3/market/exchangeInfo",
            false => "/api/v3/exchangeInfo",
        };
        let info: ExchangeInfo = self.api.get(Access::Public, path, "", 20).await?;
        let mut instruments = Vec::with_capacity(info.symbols.len());
        for row in info.symbols {
            let name = row["symbol"].as_str().unwrap_or("?").to_owned();
            let listed = listed.contains(&name);
            // One listing in a new shape must not take the others away.
            let read = match self.swap() {
                true => {
                    wire::row::<FuturesSymbol>(row, path).and_then(|row| row.instrument(listed))
                }
                false => wire::row::<SpotSymbol>(row, path).map(|row| row.instrument(listed)),
            };
            match read {
                Ok(instrument) => instruments.push(instrument),
                Err(error) => tracing::warn!("weex: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let path = match self.swap() {
            true => "/capi/v3/market/time",
            false => "/api/v3/time",
        };
        let time: ServerTime = self.api.get(Access::Public, path, "", 1).await?;
        Ok(time.server_time)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let mut row = if self.swap() {
            // The day has no best prices, they come from a second request.
            let (mut row, best) =
                tokio::try_join!(self.day_row(&instrument), self.best_row(&instrument))?;
            if let Some(best) = best {
                row.bid_price = best.bid_price;
                row.ask_price = best.ask_price;
            }
            row
        } else {
            self.day_row(&instrument).await?
        };
        if let Some(end_us) = row.wrong_day() {
            let day = self.day_of_candles(&instrument, end_us).await?;
            row.open_price = day.map(|day| day.open);
            row.high_price = day.map(|day| day.high);
            row.low_price = day.map(|day| day.low);
            row.volume = day.map(|day| day.volume);
            row.quote_volume = day.and_then(|day| day.turnover);
        }
        Ok(row.ticker(instrument.symbol.clone()))
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let symbol = instrument.symbol.clone();
        if !self.swap() {
            return Ok(self.day_row(&instrument).await?.ticker(symbol));
        }
        let best = self.best_row(&instrument).await?;
        let best = best.ok_or_else(|| ExchangeError::symbol_not_found(NAME, &symbol))?;
        Ok(Ticker {
            symbol,
            bid: best.bid_price,
            ask: best.ask_price,
            ..Ticker::default()
        })
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        // The exchange has two depths.
        let limit = if depth <= 15 { 15 } else { 200 };
        let query = format!("symbol={}&limit={limit}", instrument.native);
        let path = self.market_path("depth");
        let book: BookRow = self.api.get(Access::Public, &path, &query, 5).await?;
        Ok(OrderBook {
            symbol: instrument.symbol.clone(),
            bids: levels(book.bids, depth),
            asks: levels(book.asks, depth),
            sequence: book.last_update_id.and_then(|id| u64::try_from(id).ok()),
            ts_us: None,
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
        if limit == 0 {
            return Ok(Vec::new());
        }
        let query = format!("symbol={}&limit={}", instrument.native, limit.min(1_000));
        let path = self.market_path("trades");
        let weight = if self.swap() { 5 } else { 25 };
        let rows: Vec<Value> = self.api.get(Access::Public, &path, &query, weight).await?;
        let mut rows = wire::rows::<TradeRow>(rows, &path)?;
        rows.sort_by_key(|row| row.time);
        Ok(rows
            .into_iter()
            .map(|row| PublicTrade {
                id: Some(row.id),
                symbol: instrument.symbol.clone(),
                price: row.price,
                quantity: row.qty,
                side: match row.is_buyer_maker {
                    true => OrderSide::Sell,
                    false => OrderSide::Buy,
                },
                ts_us: row.time,
            })
            .collect())
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let query = format!("symbol={}", instrument.native);
        let path = self.market_path("premiumIndex");
        let rows: Vec<Value> = self.api.get(Access::Public, &path, &query, 1).await?;
        let rows = wire::rows::<PremiumRow>(rows, &path)?;
        let row = rows.into_iter().find(|row| row.symbol == instrument.native);
        row.map(|row| row.funding(&instrument.symbol))
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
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
        let query = format!("symbol={}", instrument.native);
        let path = self.market_path("openInterest");
        let row: OpenInterestRow = self.api.get(Access::Public, &path, &query, 1).await?;
        if row.symbol != instrument.native {
            return Err(ExchangeError::symbol_not_found(NAME, &instrument.symbol));
        }
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity: row.open_interest,
            value: None,
            ts_us: row.time,
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        if !self.swap() {
            let path = "/api/v3/account";
            let account: SpotAccount = self.api.get(Access::Signed, path, "", 5).await?;
            let assets = account.balances.into_iter();
            return Ok(Balances {
                assets: assets.map(|row| row.balance()).collect(),
                equity: None,
                available: None,
                currency: None,
            });
        }
        let path = "/capi/v3/account/balance";
        let rows: Vec<Value> = self.api.get(Access::Signed, path, "", 5).await?;
        let assets: Vec<AssetBalance> = wire::rows::<FuturesBalance>(rows, path)?
            .into_iter()
            .map(FuturesBalance::balance)
            .collect();
        let usdt = assets.iter().find(|row| row.asset == "USDT");
        Ok(Balances {
            available: usdt.map(|row| row.available),
            currency: usdt.map(|row| row.asset.clone()),
            equity: None,
            assets,
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let path = "/capi/v3/account/accountConfig";
        let account: AccountConfig = self.api.get(Access::Signed, path, "", 5).await?;
        let (path, weight) = match symbol {
            Some(_) => ("/capi/v3/account/position/singlePosition", 2),
            None => ("/capi/v3/account/position/allPosition", 10),
        };
        let rows: Vec<Value> = self.api.get(Access::Signed, path, &scope, weight).await?;
        let mut positions = Vec::new();
        for row in wire::rows::<PositionRow>(rows, path)? {
            positions.extend(row.position(self.names(&book), account.dual_side_position)?);
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        let config = self.symbol_config(&instrument).await?;
        let mut body = json!({
            "symbol": instrument.native,
            "marginType": config.margin_type,
        });
        let leverage = json!(leverage.to_string());
        match wire::margin_mode(&config.margin_type) {
            Some(MarginMode::Cross) => body["crossLeverage"] = leverage,
            Some(MarginMode::Isolated) => {
                body["isolatedLongLeverage"] = leverage.clone();
                body["isolatedShortLeverage"] = leverage;
            }
            None => {
                let message = format!("unknown margin type {:?}", config.margin_type);
                return Err(ExchangeError::invalid_response(NAME, message));
            }
        }
        let path = "/capi/v3/account/leverage";
        let _: Value = self.api.post(path, &body, 10).await?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let config = self.symbol_config(&instrument).await?;
        if wire::margin_mode(&config.margin_type) == Some(mode) {
            return Ok(());
        }
        let body = json!({
            "symbol": instrument.native,
            "marginType": match mode {
                MarginMode::Cross => "CROSSED",
                MarginMode::Isolated => "ISOLATED",
            },
        });
        let path = "/capi/v3/account/marginType";
        let _: Value = self.api.post(path, &body, 20).await?;
        Ok(())
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let (path, body) = match self.swap() {
            true => contract_body(order)?,
            false => ("/api/v3/order", spot_body(order)?),
        };
        let answer: Answered = self.api.post(path, &body, 1).await?;
        let answer = answer.accepted(path)?;
        let id = match answer.order_id {
            Some(id) if path.ends_with("algoOrder") && !id.is_empty() => format!("{ALGO}{id}"),
            id => id.unwrap_or_default(),
        };
        let mut ack = OrderAck::new(order, id);
        ack.ts_us = answer.transact_time;
        Ok(ack)
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        if self.swap() {
            return Err(self.unsupported("a change of an order"));
        }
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
        // The new order takes the whole of the old one, so what stays the same
        // is read first.
        let now = self.order(symbol, id).await?;
        let limit = now.order_type == Some(OrderType::Limit) && now.trigger_price.is_none();
        let (Some(old_quantity), Some(old_price), true) = (now.quantity, now.price, limit) else {
            return Err(self.unsupported("a change of an order that is not a limit order"));
        };
        // The new size is the total, the new order is for what is not filled.
        let rest = quantity.unwrap_or(old_quantity) - now.filled;
        let rest = checked("size", Some(rest))?.unwrap_or_default();
        let client_order_id = uuid::Uuid::new_v4().simple().to_string();
        let body = json!({
            "cancelOrderId": now.order_id,
            "price": plain(price.unwrap_or(old_price)),
            "quantity": plain(rest),
            "newClientOrderId": client_order_id,
        });
        let path = "/api/v3/order/cancelReplace";
        let sent: ExchangeResult<Answered> = self.api.post(path, &body, 1).await;
        // After a lost answer the new order can be looked up by its id.
        let answer = sent
            .and_then(|answer| answer.accepted(path))
            .map_err(|error| error.with_client_order_id(&client_order_id))?;
        EditAck::replaced(NAME, answer.order_id, Some(client_order_id))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        if !self.swap() {
            let path = "/api/v3/order";
            let answer: Answered = self.api.delete(path, &spot_named(id), 1).await?;
            return answer.accepted(path).map(drop);
        }
        let path = "/capi/v3/order";
        let query = match id {
            OrderId::Exchange(id) => match id.strip_prefix(ALGO) {
                Some(id) => return self.cancel_algo(id).await,
                None => format!("orderId={}", percent_encode(id)),
            },
            OrderId::Client(id) => format!("origClientOrderId={}", percent_encode(id)),
        };
        let sent: ExchangeResult<Answered> = self.api.delete(path, &query, 1).await;
        let error = match sent.and_then(|answer| answer.accepted(path)) {
            Ok(_) => return Ok(()),
            Err(error) => error,
        };
        // A client id may name a trigger order, which this path does not know.
        let unknown = error.kind() == ErrorKind::OrderNotFound || error.code() == Some("-1054");
        let (OrderId::Client(id), true) = (id, unknown) else {
            return Err(error);
        };
        let scope = format!("symbol={}", instrument.native);
        let waiting = self.open_algo_rows(&scope).await?;
        let found = waiting
            .into_iter()
            .find(|row| row.client_order_id() == Some(id.as_str()));
        match found {
            Some(row) => self.cancel_algo(row.id()).await,
            None => Err(error),
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let scope = self.scope(symbol).await?;
        if self.swap() {
            // Both are asked, so that a failure of one leaves no orders of the
            // other in the market.
            let plain = self.cancel_scope("/capi/v3/allOpenOrders", &scope).await;
            let waiting = self.cancel_scope("/capi/v3/algoOpenOrders", &scope).await;
            return plain.and(waiting);
        }
        // Spot cancels one symbol at a time.
        let scopes: BTreeSet<String> = match symbol {
            Some(_) => BTreeSet::from([scope]),
            None => {
                let open = self.open_rows("").await?;
                let symbols = open.iter().map(|row| format!("symbol={}", row.native()));
                symbols.collect()
            }
        };
        let mut outcome = Ok(());
        for scope in scopes {
            let cancelled = self.cancel_scope("/api/v3/openOrders", &scope).await;
            outcome = outcome.and(cancelled);
        }
        outcome
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        let scope = format!("symbol={}", instrument.native);
        if !self.swap() {
            let path = "/api/v3/order";
            let row: OrderRow = self
                .api
                .get(Access::Signed, path, &spot_named(id), 2)
                .await?;
            return row.order(names, false);
        }
        let found = match id {
            OrderId::Exchange(id) => match id.strip_prefix(ALGO) {
                Some(id) => {
                    let named = |row: &OrderRow| row.id() == id;
                    let waiting = self.open_algo_rows(&scope).await?.into_iter().find(named);
                    let row = match waiting {
                        Some(row) => Some(row),
                        None => self.past_algo_rows(&scope).await?.into_iter().find(named),
                    };
                    row.map(|row| (row, true))
                }
                None => {
                    let path = "/capi/v3/order";
                    let query = format!("orderId={}", percent_encode(id));
                    let row: OrderRow = self.api.get(Access::Signed, path, &query, 2).await?;
                    Some((row, false))
                }
            },
            OrderId::Client(id) => self.contract_order(&scope, id).await?,
        };
        match found {
            Some((row, algo)) => row.order(names, algo),
            None => Err(self.not_found(&instrument.symbol, id.as_str())),
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let scope = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let names = self.names(&book);
        let mut orders = Vec::new();
        for row in self.open_rows(&scope).await? {
            orders.push(row.order(names, false)?);
        }
        if self.swap() {
            for row in self.open_algo_rows(&scope).await? {
                orders.push(row.order(names, true)?);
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
