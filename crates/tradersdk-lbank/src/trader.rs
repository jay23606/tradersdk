//! [`Exchange`] for LBank: what each call asks for.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::IgnoredAny;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{Api, UNCHANGED};
use crate::config::{HTTP, NAME};
use crate::history;
use crate::wire::{
    Depth, Done, List, Listed, Names, Orders, PositionRow, Positions, PublicTradeRow, ServerTime,
    TickerRow, Wallets,
};

/// The only settle currency of the contracts.
const SETTLED_IN: &str = "USDT";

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
    Capability::PositionMode,
]);

/// LBank spot or USDT perpetual contracts.
///
/// Orders go over HTTP: LBank takes none over a WebSocket. A market buy on
/// spot is sized in the quote currency, every other order in the base coin.
/// Take profit and stop loss can be sent with an order on contracts only; they
/// belong to the whole position and close it at market. Setting one of them
/// cancels the other, so an order with one of them on a position that has the
/// other sends both. Fills are listed for one symbol at a time.
///
/// LBank does not say whether cancelling all orders takes away the ones that
/// wait for a trigger price: read the open orders afterwards.
///
/// Day and week candles of spot open at 16:00 UTC, those of contracts at 00:00.
#[derive(Clone)]
pub struct LbankTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl LbankTrader {
    /// An adapter for the market of `config`. A test network is refused.
    ///
    /// # Errors
    /// The configuration asks for a test network, or the HTTP client does not
    /// start.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        config.choose(NAME, HTTP, None)?;
        Self::build(config)
    }

    fn build(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    /// An adapter with these keys, or a public one when they are empty. With
    /// `testnet` every call is refused, as LBank has no test network.
    ///
    /// # Panics
    /// The HTTP client does not start.
    #[must_use]
    pub fn new(api_key: &str, api_secret: &str, testnet: bool, market_type: MarketType) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            config = config.credentials(Credentials::new(api_key, api_secret));
        }
        Self::build(config).expect("the HTTP client starts")
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    pub(crate) fn category(&self) -> &'static str {
        match self.market_type() {
            MarketType::Spot => "spot",
            MarketType::Swap => "linear",
        }
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    /// The body that names the market and the instrument.
    fn named(&self, instrument: &Instrument) -> Value {
        json!({ "category": self.category(), "symbol": instrument.native })
    }

    async fn ticker_row(&self, instrument: &Instrument) -> ExchangeResult<TickerRow> {
        let body = json!({ "category": self.category(), "symbols": [instrument.native] });
        let page: List<TickerRow> = self.api.public("/api/v3/market/tickers", &body).await?;
        page.list
            .into_iter()
            .find(|row| row.symbol == instrument.native)
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
    }

    /// All position rows, also the empty one that is listed for a symbol.
    async fn position_rows(&self, native: Option<&str>) -> ExchangeResult<Vec<PositionRow>> {
        let mut rows = Vec::new();
        let mut cursor = String::new();
        loop {
            let mut params = vec![("category", self.category()), ("limit", "100")];
            if let Some(native) = native {
                params.push(("symbol", native));
            }
            if !cursor.is_empty() {
                params.push(("cursor", &cursor));
            }
            let page: Positions = self.api.get("/api/v3/position/list", &params).await?;
            let empty = page.perpetual_positions.is_empty();
            rows.extend(page.perpetual_positions);
            let next = page.cursor.unwrap_or_default();
            if empty || next.is_empty() || next == cursor {
                return Ok(rows);
            }
            cursor = next;
        }
    }

    /// The take profit and stop loss to send with an order. LBank cancels the
    /// one that is left out, so what the position already has is sent again.
    async fn exits(&self, order: &PreparedOrder, body: &mut Value) -> ExchangeResult<()> {
        let take_profit = order.take_profit.as_ref();
        let stop_loss = order.stop_loss.as_ref();
        if take_profit.is_none() && stop_loss.is_none() {
            return Ok(());
        }
        if order.instrument.market_type == MarketType::Spot {
            return Err(self.unsupported("take profit and stop loss with a spot order"));
        }
        for (exit, name, trigger) in [
            (take_profit, "takeProfit", "tpTriggerBy"),
            (stop_loss, "stopLoss", "slTriggerBy"),
        ] {
            let Some(exit) = exit else { continue };
            if exit.order_price.is_some() {
                let message = "take profit and stop loss close at market: no price can be given";
                return Err(ExchangeError::invalid_order(NAME, message));
            }
            body[name] = json!(plain(exit.trigger_price));
            body[trigger] = json!(trigger_name(exit.trigger_by)?);
        }
        if take_profit.is_some() && stop_loss.is_some() {
            return Ok(());
        }
        let wanted = order.position_side.unwrap_or(match order.side {
            OrderSide::Buy => PositionSide::Long,
            OrderSide::Sell => PositionSide::Short,
        });
        for row in self.position_rows(Some(&order.instrument.native)).await? {
            // The empty row of a symbol has no side to read.
            if row.qty.is_zero() {
                continue;
            }
            let same = row.position_side()? == wanted;
            if row.position_mode == 3 && !same {
                continue;
            }
            let (kept, set_by, name, trigger) = match take_profit {
                Some(_) => (row.stop_loss, row.sl_trigger_by, "stopLoss", "slTriggerBy"),
                None => (
                    row.take_profit,
                    row.tp_trigger_by,
                    "takeProfit",
                    "tpTriggerBy",
                ),
            };
            let Some(kept) = kept.filter(|price| !price.is_zero()) else {
                continue;
            };
            if !same {
                let message = format!(
                    "the order would cancel the {name} of the position: give both \
                     take profit and stop loss"
                );
                return Err(ExchangeError::invalid_order(NAME, message));
            }
            body[name] = json!(plain(kept));
            body[trigger] = json!(match set_by.as_deref() {
                Some("MARK_PRICE" | "MarkPrice") => "MarkPrice",
                Some("INDEX_PRICE" | "IndexPrice") => "IndexPrice",
                _ => "LastPrice",
            });
        }
        Ok(())
    }
}

/// The field and the value that name an order.
pub(crate) fn id_field(id: &OrderId) -> (&'static str, &str) {
    let field = match id {
        OrderId::Exchange(_) => "orderId",
        OrderId::Client(_) => "orderLinkId",
    };
    (field, id.as_str())
}

fn unchanged(answer: ExchangeResult<IgnoredAny>) -> ExchangeResult<()> {
    match answer {
        Err(error) if !error.code().is_some_and(|code| UNCHANGED.contains(&code)) => Err(error),
        _ => Ok(()),
    }
}

fn trigger_name(trigger: TriggerBy) -> ExchangeResult<&'static str> {
    match trigger {
        TriggerBy::Last => Ok("LastPrice"),
        TriggerBy::Mark => Ok("MarkPrice"),
        TriggerBy::Index => Err(ExchangeError::invalid_order(
            NAME,
            "no trigger by the index price",
        )),
    }
}

/// The body of a new order, without take profit and stop loss.
fn new_order(category: &str, order: &PreparedOrder) -> ExchangeResult<Value> {
    let swap = order.instrument.market_type == MarketType::Swap;
    let limit = order.price.is_some();
    let spends = !swap && !limit && order.side == OrderSide::Buy;
    let size = match order.amount {
        Amount::Quote(size) if spends => size,
        Amount::Base(size) if !spends => size,
        _ => {
            let message = "a market buy on spot is sized in the quote currency, \
                           every other order in the base coin";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
    };
    let mut body = json!({
        "category": category,
        "symbol": order.instrument.native,
        "side": match order.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        },
        "orderType": if limit { "Limit" } else { "Market" },
        "qty": plain(size),
        "orderLinkId": order.client_order_id,
    });
    if let Some(price) = order.price {
        body["price"] = json!(plain(price));
        body["timeInForce"] = json!(match order.time_in_force {
            TimeInForce::GTC => "GTC",
            TimeInForce::IOC => "IOC",
            TimeInForce::FOK => "FOK",
            TimeInForce::GTX | TimeInForce::PostOnly => "PostOnly",
        });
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
        let Some(rises) = order.trigger_rises().filter(|_| swap) else {
            let message = "conditional orders are for contracts only";
            return Err(ExchangeError::invalid_order(NAME, message));
        };
        body["triggerPrice"] = json!(plain(price));
        body["triggerDirection"] = json!(if rises { 1 } else { 2 });
        body["triggerBy"] = json!(trigger_name(order.trigger_by)?);
    }
    Ok(body)
}

#[async_trait]
impl Exchange for LbankTrader {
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
            order_types: match swap {
                true => &[
                    OrderType::Market,
                    OrderType::Limit,
                    OrderType::StopMarket,
                    OrderType::StopLimit,
                    OrderType::TakeProfitMarket,
                    OrderType::TakeProfitLimit,
                ],
                false => &[OrderType::Market, OrderType::Limit],
            },
            trigger_by: match swap {
                true => &[TriggerBy::Last, TriggerBy::Mark],
                false => &[],
            },
            spot_market_buy: MarketUnit::Quote,
            spot_market_sell: MarketUnit::Base,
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
        let body = json!({ "category": self.category() });
        let page: List<Value> = self.api.public("/api/v3/market/symbols", &body).await?;
        let mut instruments = Vec::with_capacity(page.list.len());
        for row in page.list {
            let name = row["symbol"].as_str().unwrap_or("?").to_owned();
            let read = serde_json::from_value::<Listed>(row)
                .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                .and_then(|row| row.instrument(self.market_type()));
            match read {
                Ok(instrument) => instruments.push(instrument),
                Err(error) => tracing::warn!("lbank: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let time: ServerTime = self.api.public("/api/v3/market/time", &json!({})).await?;
        Ok(time.server_time)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
        Ok(row.ticker(instrument.symbol.clone()))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let mut body = self.named(&instrument);
        body["depth"] = json!(depth.clamp(1, 200));
        let book: Depth = self.api.public("/api/v3/market/depth", &body).await?;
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
        history::candles(self, &instrument, interval, since_us, limit).await
    }

    async fn public_trades(&self, symbol: &str, limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        let instrument = self.instrument(symbol).await?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut body = self.named(&instrument);
        body["limit"] = json!(limit.min(100));
        let page: List<PublicTradeRow> = self.api.public("/api/v3/market/trades", &body).await?;
        let newest_first = page.list.into_iter().rev();
        newest_first
            .map(|row| row.trade(instrument.symbol.clone()))
            .collect()
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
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
        history::funding(self, &instrument, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        self.contracts_only("open interest")?;
        let instrument = self.instrument(symbol).await?;
        let row = self.ticker_row(&instrument).await?;
        row.open_interest(instrument.symbol.clone())
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let params = [("category", self.category())];
        let path = "/api/v3/account/wallet-balance";
        let wallets: Wallets = self.api.get(path, &params).await?;
        Ok(wallets.into())
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let native = instrument
            .as_ref()
            .map(|instrument| instrument.native.as_str());
        let mut positions = Vec::new();
        for row in self.position_rows(native).await? {
            positions.extend(row.position(Names(&book))?);
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        let mut body = self.named(&instrument);
        body["buyLeverage"] = json!(leverage.to_string());
        body["sellLeverage"] = json!(leverage.to_string());
        unchanged(self.api.write("/api/v3/position/set-leverage", &body).await)
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let mut body = self.named(&instrument);
        body["newIsolated"] = json!(mode == MarginMode::Isolated);
        unchanged(
            self.api
                .write("/api/v3/position/switch-isolated", &body)
                .await,
        )
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        let instrument = self.instrument(symbol).await?;
        let rows = self.position_rows(Some(&instrument.native)).await?;
        if rows.is_empty() {
            let message = format!("no position rows for {symbol}");
            return Err(ExchangeError::invalid_response(NAME, message));
        }
        Ok(match rows.iter().any(|row| row.position_mode == 3) {
            true => PositionMode::Hedge,
            false => PositionMode::OneWay,
        })
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        let instrument = self.instrument(symbol).await?;
        let mut body = self.named(&instrument);
        body["mode"] = json!(match mode {
            PositionMode::OneWay => 0,
            PositionMode::Hedge => 3,
        });
        unchanged(self.api.write("/api/v3/position/switch-mode", &body).await)
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let mut body = new_order(self.category(), order)?;
        self.exits(order, &mut body).await?;
        let done: Done = self.api.write("/api/v3/order/create", &body).await?;
        let Some(order_id) = done.order_id else {
            let message = "the answer to the order has no order id";
            return Err(ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, message));
        };
        Ok(OrderAck::new(order, order_id))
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
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let mut body = self.named(&instrument);
        let (field, value) = id_field(id);
        body[field] = json!(value);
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
        let done: Done = self.api.write("/api/v3/order/amend", &body).await?;
        EditAck::kept(NAME, id, done.order_id, done.order_link_id)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let mut body = self.named(&instrument);
        let (field, value) = id_field(id);
        body[field] = json!(value);
        let path = "/api/v3/order/cancel";
        match self.api.write::<IgnoredAny>(path, &body).await {
            // Orders that wait for a price are kept apart from the others.
            Err(error) if error.kind() == ErrorKind::OrderNotFound => {
                body["orderFilter"] = json!(match self.market_type() {
                    MarketType::Swap => "StopOrder",
                    MarketType::Spot => "tpslOrder",
                });
                self.api.write::<IgnoredAny>(path, &body).await.map(drop)
            }
            answer => answer.map(drop),
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let mut body = json!({ "category": self.category() });
        match symbol {
            Some(symbol) => body["symbol"] = json!(self.instrument(symbol).await?.native),
            // Contracts need a symbol or the currency they settle in.
            None if self.market_type() == MarketType::Swap => {
                body["settleCoin"] = json!(SETTLED_IN);
            }
            None => {}
        }
        let answer: Value = self.api.write("/api/v3/order/cancel-all", &body).await?;
        match &answer["success"] {
            Value::Null => Ok(()),
            flag if flag == "1" || flag == 1 || flag == true => Ok(()),
            flag => {
                let message = format!("not every order was cancelled: success is {flag}");
                Err(ExchangeError::new(ErrorKind::Exchange, NAME, message))
            }
        }
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        let mut body = self.named(&instrument);
        let (field, value) = id_field(id);
        body[field] = json!(value);
        let path = "/api/v3/order/user/his/detail";
        let found: Orders = self.api.read(path, &body).await?;
        let Some(row) = found.item.or_else(|| found.item_list.into_iter().next()) else {
            let message = format!("no order {value} on {symbol}");
            return Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message));
        };
        let mut order = row.order(Names(&book), self.market_type())?;
        if let OrderId::Client(id) = id {
            order.client_order_id.get_or_insert_with(|| id.clone());
        }
        Ok(order)
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let native = instrument
            .as_ref()
            .map(|instrument| instrument.native.as_str());
        history::open_orders(self, native).await
    }

    async fn order_history(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let instrument = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let native = instrument
            .as_ref()
            .map(|instrument| instrument.native.as_str());
        history::orders(self, native, since_us, limit).await
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let Some(symbol) = symbol else {
            return Err(self.unsupported("fills of all symbols at once"));
        };
        let instrument = self.instrument(symbol).await?;
        history::fills(self, &instrument, since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}
