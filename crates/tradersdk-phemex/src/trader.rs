//! The exchange interface over the HTTP API. Phemex takes orders over HTTP
//! only.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::{percent_encode, Method};
use tradersdk_core::num::plain;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{refusal, Api};
use crate::config::NAME;
use crate::wire::{self, kind_of, rows, Kind, Listing, Meta, Row};

/// Coins that USDT and USDC perpetuals are settled in.
const LINEAR_COINS: [&str; 2] = ["USDT", "USDC"];

/// Deepest book that the plain book request answers with.
const SHALLOW: u32 = 30;

/// Orders whose position side is remembered, newest last.
const REMEMBERED: usize = 2_000;

const ONE_SYMBOL: &str = "Phemex lists them for one symbol only";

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

/// Phemex: spot, or perpetuals. The perpetual market has both the USDT and
/// USDC contracts and the inverse ones.
///
/// Clones share the request limit and the instrument list.
///
/// What is special about Phemex:
///
/// - Orders, changes and cancellations go over HTTP: Phemex has no WebSocket
///   call for them.
/// - Open orders, order history and fills are listed for one symbol at a time,
///   and so is cancelling all orders.
/// - A take profit or a stop loss of an order has a trigger price only.
/// - Inverse perpetuals have one position for each contract, and triggers
///   there watch the last or the mark price.
#[derive(Clone)]
pub struct PhemexTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
    listing: Arc<RwLock<Arc<Listing>>>,
    /// Which position each order belongs to, by both of its ids. A request
    /// that changes an order on a USDT or USDC contract has to name it.
    sides: Arc<Mutex<Sides>>,
}

#[derive(Default)]
struct Sides {
    by_id: HashMap<String, String>,
    order: VecDeque<String>,
}

impl PhemexTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let cache = config.instrument_cache(NAME);
        Ok(Self {
            listing: cache.beside(),
            cache,
            api: Api::new(config)?,
            sides: Arc::default(),
        })
    }

    /// Connect with an API key. An empty key or secret leaves the public calls.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`PhemexTrader::with_config`] returns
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

    pub(crate) fn listing(&self) -> Arc<Listing> {
        let listing = self.listing.read();
        listing.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// What the list of instruments says about one of them.
    pub(crate) fn meta(&self, instrument: &Instrument) -> ExchangeResult<Meta> {
        let meta = self.listing().meta.get(&instrument.native).cloned();
        meta.ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))
    }

    pub(crate) async fn found(&self, symbol: &str) -> ExchangeResult<(Arc<Instrument>, Meta)> {
        let instrument = self.instrument(symbol).await?;
        let meta = self.meta(&instrument)?;
        Ok((instrument, meta))
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    /// The symbol of a list that cannot be asked for without one.
    pub(crate) fn one_symbol<'a>(
        &self,
        call: &str,
        symbol: Option<&'a str>,
    ) -> ExchangeResult<&'a str> {
        symbol.ok_or_else(|| {
            let message = format!("{call} without a symbol: {ONE_SYMBOL}");
            ExchangeError::new(ErrorKind::Unsupported, NAME, message)
        })
    }

    pub(crate) fn remember(&self, row: Row<'_>) {
        let Some(side) = row.text(&["posSide"]) else {
            return;
        };
        for id in [wire::order_id(row), wire::client_id(row)]
            .into_iter()
            .flatten()
        {
            self.remember_side(id, side);
        }
    }

    fn remember_side(&self, id: &str, side: &str) {
        let mut sides = self.sides.lock().unwrap_or_else(PoisonError::into_inner);
        if sides.by_id.insert(id.to_owned(), side.to_owned()).is_none() {
            sides.order.push_back(id.to_owned());
        }
        while sides.order.len() > REMEMBERED {
            if let Some(old) = sides.order.pop_front() {
                sides.by_id.remove(&old);
            }
        }
    }

    /// The position of an order: as remembered, or as the open orders say.
    async fn side_of(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<String> {
        let known = {
            let sides = self.sides.lock().unwrap_or_else(PoisonError::into_inner);
            sides.by_id.get(id.as_str()).cloned()
        };
        if let Some(side) = known {
            return Ok(side);
        }
        for row in self.open_rows(instrument).await? {
            self.remember(Row(&row));
            if is_named(Row(&row), id) {
                if let Some(side) = Row(&row).text(&["posSide"]) {
                    return Ok(side.to_owned());
                }
            }
        }
        // An order that is not among the open ones: let Phemex say so.
        Ok("Merged".to_owned())
    }

    /// The rows of the open orders of an instrument.
    pub(crate) async fn open_rows(&self, instrument: &Instrument) -> ExchangeResult<Vec<Value>> {
        let path = match kind_of(instrument) {
            Kind::Linear => "/g-orders/activeList",
            Kind::Inverse => "/orders/activeList",
            Kind::Spot => "/spot/orders",
        };
        let query = format!("symbol={}", instrument.native);
        listed(self.api.private(path, &query).await)
    }

    /// The order of this id from a list of rows.
    fn read_named(
        &self,
        answer: &[Value],
        id: &OrderId,
        instrument: &Instrument,
        meta: &Meta,
    ) -> ExchangeResult<Option<Order>> {
        let row = answer.iter().find(|row| is_named(Row(row), id));
        let Some(row) = row else { return Ok(None) };
        self.remember(Row(row));
        wire::order(Row(row), instrument, meta).map(Some)
    }

    async fn ticker_row(&self, instrument: &Instrument) -> ExchangeResult<Value> {
        let path = match kind_of(instrument) {
            Kind::Spot => "/md/spot/ticker/24hr",
            Kind::Linear => "/md/v3/ticker/24hr",
            Kind::Inverse => "/md/v1/ticker/24hr",
        };
        let query = format!("symbol={}", instrument.native);
        let row = self.api.public(path, &query).await?;
        match row["symbol"].as_str() {
            Some(symbol) if symbol == instrument.native => Ok(row),
            _ => Err(wire::unreadable(format!(
                "no ticker of {}",
                instrument.native
            ))),
        }
    }

    /// The account of one settlement coin, with its positions.
    async fn account(
        &self,
        coin: &str,
        linear: bool,
        symbol: Option<&str>,
    ) -> ExchangeResult<Value> {
        let path = match linear {
            true => "/g-accounts/accountPositions",
            false => "/accounts/accountPositions",
        };
        let mut query = format!("currency={coin}");
        if let (true, Some(symbol)) = (linear, symbol) {
            query = format!("{query}&symbol={symbol}");
        }
        self.api.private(path, &query).await
    }

    /// The rows that describe the positions of one contract.
    async fn position_rows(&self, instrument: &Instrument) -> ExchangeResult<Vec<Value>> {
        let coin = instrument.settle.as_deref().unwrap_or_default();
        let linear = kind_of(instrument) == Kind::Linear;
        let account = self.account(coin, linear, Some(&instrument.native)).await?;
        let all = account["positions"]
            .as_array()
            .ok_or_else(|| wire::unreadable("an account without positions"))?;
        let found: Vec<Value> = all
            .iter()
            .filter(|row| row["symbol"] == instrument.native.as_str())
            .cloned()
            .collect();
        match found.is_empty() {
            true => Err(wire::unreadable(format!(
                "no position row of {}",
                instrument.symbol
            ))),
            false => Ok(found),
        }
    }

    fn position(&self, row: Row<'_>, instrument: &Instrument) -> ExchangeResult<Option<Position>> {
        let meta = self.meta(instrument)?;
        let size = row.need_dec(&["sizeRq", "size"])?.abs();
        if size.is_zero() {
            return Ok(None);
        }
        let side = match (row.text(&["side"]), row.text(&["posSide"])) {
            (Some("Buy"), _) | (Some("None") | None, Some("Long")) => PositionSide::Long,
            (Some("Sell"), _) | (Some("None") | None, Some("Short")) => PositionSide::Short,
            _ => return Err(wire::unreadable("a position without a side")),
        };
        let linear = kind_of(instrument) == Kind::Linear;
        let price = |real: &str, scaled: &str| -> ExchangeResult<Option<Decimal>> {
            let price = match linear {
                true => row.dec(&[real])?,
                false => row.scaled(&[scaled], meta.price_scale)?,
            };
            Ok(price.filter(|price| *price > Decimal::ZERO))
        };
        let leverage = self.leverage(row, linear)?;
        let margin = match linear {
            true => row.set(&["positionMarginRv"])?,
            false => row
                .scaled(&["positionMarginEv"], meta.settle_scale)?
                .filter(|margin| !margin.is_zero()),
        };
        Ok(Some(Position {
            symbol: instrument.symbol.clone(),
            side,
            quantity: match linear {
                true => size,
                false => instrument.from_contracts(size),
            },
            entry_price: price("avgEntryPriceRp", "avgEntryPriceEp")?,
            mark_price: price("markPriceRp", "markPriceEp")?,
            liquidation_price: price("liquidationPriceRp", "liquidationPriceEp")?,
            leverage: leverage
                .map(|leverage| leverage.abs())
                .filter(|leverage| !leverage.is_zero()),
            margin_mode: leverage.map(mode_of),
            margin,
            unrealized_pnl: None,
            hedged: row.text(&["posMode"]) == Some("Hedged"),
            updated_us: row.nanos(&["transactTimeNs"]),
        }))
    }

    /// The leverage of a row. Zero and less stand for cross margin.
    fn leverage(&self, row: Row<'_>, linear: bool) -> ExchangeResult<Option<Decimal>> {
        match linear {
            true => row.dec(&["leverageRr"]),
            false => wire::ratio(row, &["leverageEr"]),
        }
    }

    /// Set the leverage of each position of a contract. A negative number is
    /// cross margin.
    async fn send_leverage(
        &self,
        instrument: &Instrument,
        rows: &[Value],
        wanted: impl Fn(Decimal) -> ExchangeResult<Decimal>,
    ) -> ExchangeResult<()> {
        let linear = kind_of(instrument) == Kind::Linear;
        let now = |side: &str| -> ExchangeResult<Decimal> {
            let row = rows
                .iter()
                .find(|row| side.is_empty() || row["posSide"] == side)
                .ok_or_else(|| wire::unreadable(format!("no {side} position row")))?;
            self.leverage(Row(row), linear)?
                .ok_or_else(|| wire::unreadable("a position row without a leverage"))
        };
        let hedged = rows.iter().any(|row| row["posMode"] == "Hedged");
        let symbol = &instrument.native;
        let (path, query) = if !linear {
            let value = plain(wanted(now("")?)?);
            (
                "/positions/leverage",
                format!("symbol={symbol}&leverage={value}"),
            )
        } else if hedged {
            let long = plain(wanted(now("Long")?)?);
            let short = plain(wanted(now("Short")?)?);
            (
                "/g-positions/leverage",
                format!("symbol={symbol}&longLeverageRr={long}&shortLeverageRr={short}"),
            )
        } else {
            let value = plain(wanted(now("")?)?);
            (
                "/g-positions/leverage",
                format!("symbol={symbol}&leverageRr={value}"),
            )
        };
        self.api.change(Method::Put, path, &query, None).await?;
        Ok(())
    }

    /// The body of a new order and where it goes.
    fn new_order(
        &self,
        order: &PreparedOrder,
        meta: &Meta,
    ) -> ExchangeResult<(&'static str, Value)> {
        let instrument = &order.instrument;
        let invalid = |message: &str| ExchangeError::invalid_order(NAME, message);
        for exit in [&order.take_profit, &order.stop_loss].into_iter().flatten() {
            if exit.order_price.is_some() {
                return Err(invalid("an exit of an order has a trigger price only"));
            }
        }
        let trigger = |by: TriggerBy| match (by, kind_of(instrument)) {
            (TriggerBy::Last, _) => Ok("ByLastPrice"),
            (TriggerBy::Mark, _) => Ok("ByMarkPrice"),
            (TriggerBy::Index, Kind::Linear) => Ok("ByIndexPrice"),
            (TriggerBy::Index, _) => Err(invalid("triggers here watch the last or the mark price")),
        };
        let mut body = json!({
            "symbol": instrument.native,
            "clOrdID": order.client_order_id,
            "side": match order.side {
                OrderSide::Buy => "Buy",
                OrderSide::Sell => "Sell",
            },
            "ordType": match order.order_type {
                OrderType::Market => "Market",
                OrderType::Limit => "Limit",
                OrderType::StopMarket => "Stop",
                OrderType::StopLimit => "StopLimit",
                OrderType::TakeProfitMarket => "MarketIfTouched",
                OrderType::TakeProfitLimit => "LimitIfTouched",
                OrderType::TrailingStop => return Err(self.unsupported("a trailing stop")),
            },
        });
        if order.price.is_some() {
            body["timeInForce"] = json!(match order.time_in_force {
                TimeInForce::GTC => "GoodTillCancel",
                TimeInForce::IOC => "ImmediateOrCancel",
                TimeInForce::FOK => "FillOrKill",
                TimeInForce::GTX | TimeInForce::PostOnly => "PostOnly",
            });
        }
        let path = match kind_of(instrument) {
            Kind::Linear => {
                body["orderQtyRq"] =
                    json!(plain(order.quantity().ok_or_else(|| {
                        invalid("the size of a contract is in coins")
                    })?));
                body["posSide"] = json!(match order.position_side {
                    None => "Merged",
                    Some(PositionSide::Long) => "Long",
                    Some(PositionSide::Short) => "Short",
                });
                body["reduceOnly"] = json!(order.reduce_only);
                if let Some(price) = order.price {
                    body["priceRp"] = json!(plain(price));
                }
                if let Some(price) = order.trigger_price {
                    body["stopPxRp"] = json!(plain(price));
                    body["triggerType"] = json!(trigger(order.trigger_by)?);
                }
                for (exit, price, by) in [
                    (&order.take_profit, "takeProfitRp", "tpTrigger"),
                    (&order.stop_loss, "stopLossRp", "slTrigger"),
                ] {
                    if let Some(exit) = exit {
                        body[price] = json!(plain(exit.trigger_price));
                        body[by] = json!(trigger(exit.trigger_by)?);
                    }
                }
                "/g-orders"
            }
            Kind::Inverse => {
                if order.position_side.is_some() {
                    return Err(invalid("an inverse contract has one position"));
                }
                let contracts = order
                    .contracts()
                    .filter(|count| count.fract().is_zero())
                    .ok_or_else(|| invalid("the size is no whole number of contracts"))?;
                let price = |price: Decimal| wire::scale_up(price, meta.price_scale);
                body["orderQty"] = json!(wire::scale_up(contracts, 0)?);
                body["reduceOnly"] = json!(order.reduce_only);
                body["actionBy"] = json!("FromOrderPlacement");
                if let Some(limit) = order.price {
                    body["priceEp"] = json!(price(limit)?);
                }
                if let Some(at) = order.trigger_price {
                    body["stopPxEp"] = json!(price(at)?);
                    body["triggerType"] = json!(trigger(order.trigger_by)?);
                }
                for (exit, name, by) in [
                    (&order.take_profit, "takeProfitEp", "tpTrigger"),
                    (&order.stop_loss, "stopLossEp", "slTrigger"),
                ] {
                    if let Some(exit) = exit {
                        body[name] = json!(price(exit.trigger_price)?);
                        body[by] = json!(trigger(exit.trigger_by)?);
                    }
                }
                "/orders"
            }
            Kind::Spot => {
                let (kind, base, quote) = match order.amount {
                    Amount::Base(size) => ("ByBase", wire::scale_up(size, meta.base_scale)?, 0),
                    Amount::Quote(size) => ("ByQuote", 0, wire::scale_up(size, meta.quote_scale)?),
                };
                body["qtyType"] = json!(kind);
                body["baseQtyEv"] = json!(base);
                body["quoteQtyEv"] = json!(quote);
                if let Some(price) = order.price {
                    body["priceEp"] = json!(wire::scale_up(price, meta.price_scale)?);
                }
                if let Some(price) = order.trigger_price {
                    body["stopPxEp"] = json!(wire::scale_up(price, meta.price_scale)?);
                    body["trigger"] = json!(trigger(order.trigger_by)?);
                }
                "/spot/orders"
            }
        };
        Ok((path, body))
    }
}

/// Cross margin is a leverage of zero or less.
fn mode_of(leverage: Decimal) -> MarginMode {
    match leverage > Decimal::ZERO {
        true => MarginMode::Isolated,
        false => MarginMode::Cross,
    }
}

fn is_named(row: Row<'_>, id: &OrderId) -> bool {
    match id {
        OrderId::Exchange(value) => wire::order_id(row) == Some(value),
        OrderId::Client(value) => wire::client_id(row) == Some(value),
    }
}

/// The rows of a list. Phemex answers an empty one with "order not found".
fn listed(answer: ExchangeResult<Value>) -> ExchangeResult<Vec<Value>> {
    match answer {
        Ok(answer) => Ok(rows(&answer)?.into_iter().cloned().collect()),
        Err(error) if error.kind() == ErrorKind::OrderNotFound => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

/// An order request can be accepted by the envelope and refused in its data.
fn taken(data: &Value) -> ExchangeResult<()> {
    match data["bizError"].as_i64() {
        None | Some(0) => Ok(()),
        Some(code) => {
            let status = data["ordStatus"].as_str().unwrap_or("refused");
            let text = format!("the order was {status}");
            let error = refusal(code, &text);
            Err(match error.kind() {
                // Here the code is about this order, also one that no list names.
                ErrorKind::Exchange | ErrorKind::Unavailable => {
                    ExchangeError::new(ErrorKind::OrderRejected, NAME, text).with_code(code)
                }
                _ => error,
            })
        }
    }
}

#[async_trait]
impl Exchange for PhemexTrader {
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
            spot_market_sell: MarketUnit::Base,
            reduce_only: swap,
            position_side: swap,
            attached_exits: swap,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Dashed, 40)),
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let answer = self.api.public("/public/products", "").await?;
        let (instruments, listing) = wire::instruments(&answer, self.market_type())?;
        let mut kept = self.listing.write().unwrap_or_else(PoisonError::into_inner);
        *kept = Arc::new(listing);
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let answer = self.api.public("/public/time", "").await?;
        let ms = Row(&answer).int(&["serverTime"]);
        ms.map(|ms| ms * 1_000)
            .ok_or_else(|| wire::unreadable("no server time"))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let (instrument, meta) = self.found(symbol).await?;
        let answer = self.ticker_row(&instrument).await?;
        let row = Row(&answer);
        let kind = kind_of(&instrument);
        let price = |real: &str, scaled: &str| -> ExchangeResult<Option<Decimal>> {
            let price = match kind {
                Kind::Linear => row.dec(&[real])?,
                _ => row.scaled(&[scaled], meta.price_scale)?,
            };
            Ok(price.filter(|price| *price > Decimal::ZERO))
        };
        let (volume_24h, turnover_24h) = match kind {
            Kind::Linear => (row.dec(&["volumeRq"])?, row.dec(&["turnoverRv"])?),
            // A contract is worth a fixed sum of the quote currency, which is
            // the unit of sizes on these.
            Kind::Inverse => {
                let value = row
                    .dec(&["volume"])?
                    .map(|count| instrument.from_contracts(count));
                (value, value)
            }
            Kind::Spot => (
                row.scaled(&["volumeEv"], meta.base_scale)?,
                row.scaled(&["turnoverEv"], meta.quote_scale)?,
            ),
        };
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            last: price("lastRp", "lastEp")?,
            bid: price("bidRp", "bidEp")?,
            ask: price("askRp", "askEp")?,
            mark: price("markRp", "markEp")?,
            index: price("indexRp", "indexEp")?,
            high_24h: price("highRp", "highEp")?,
            low_24h: price("lowRp", "lowEp")?,
            open_24h: price("openRp", "openEp")?,
            volume_24h,
            turnover_24h,
            ts_us: row.nanos(&["timestamp"]),
        })
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let (instrument, meta) = self.found(symbol).await?;
        let kind = kind_of(&instrument);
        let path = match (kind, depth > SHALLOW) {
            (Kind::Linear, false) => "/md/v2/orderbook",
            (Kind::Linear, true) => "/md/v2/fullbook",
            (_, false) => "/md/orderbook",
            (_, true) => "/md/fullbook",
        };
        let query = format!("symbol={}", instrument.native);
        let answer = self.api.public(path, &query).await?;
        let book = match kind {
            Kind::Linear => &answer["orderbook_p"],
            _ => &answer["book"],
        };
        let side = |name: &str| -> ExchangeResult<Vec<BookLevel>> {
            let levels = book[name]
                .as_array()
                .ok_or_else(|| wire::unreadable(format!("a book without {name}")))?;
            levels
                .iter()
                .take(depth.max(1) as usize)
                .map(|level| {
                    let number = |index: usize| {
                        wire::decimal(&level[index])
                            .ok_or_else(|| wire::unreadable("a level without a number"))
                    };
                    let (price, size) = (number(0)?, number(1)?);
                    Ok(match kind {
                        Kind::Linear => BookLevel {
                            price,
                            quantity: size,
                        },
                        Kind::Inverse => BookLevel {
                            price: wire::unscale(price, meta.price_scale),
                            quantity: instrument.from_contracts(size),
                        },
                        Kind::Spot => BookLevel {
                            price: wire::unscale(price, meta.price_scale),
                            quantity: wire::unscale(size, meta.base_scale),
                        },
                    })
                })
                .collect()
        };
        Ok(OrderBook {
            symbol: instrument.symbol.clone(),
            bids: side("bids")?,
            asks: side("asks")?,
            sequence: answer["sequence"].as_u64(),
            ts_us: Row(&answer).nanos(&["timestamp"]),
        })
    }

    async fn candles(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let (instrument, meta) = self.found(symbol).await?;
        self.read_candles(&instrument, &meta, interval, since_us, limit)
            .await
    }

    async fn public_trades(&self, symbol: &str, limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        let (instrument, meta) = self.found(symbol).await?;
        let kind = kind_of(&instrument);
        let (path, list) = match kind {
            Kind::Linear => ("/md/v2/trade", "trades_p"),
            _ => ("/md/trade", "trades"),
        };
        let query = format!("symbol={}", instrument.native);
        let answer = self.api.public(path, &query).await?;
        let trades = answer[list]
            .as_array()
            .ok_or_else(|| wire::unreadable(format!("an answer without {list}")))?;
        let trade = |row: &Value| -> ExchangeResult<PublicTrade> {
            let number = |index: usize| {
                wire::decimal(&row[index])
                    .ok_or_else(|| wire::unreadable("a trade without a number"))
            };
            let (price, size) = (number(2)?, number(3)?);
            let (price, quantity) = match kind {
                Kind::Linear => (price, size),
                Kind::Inverse => (
                    wire::unscale(price, meta.price_scale),
                    instrument.from_contracts(size),
                ),
                Kind::Spot => (
                    wire::unscale(price, meta.price_scale),
                    wire::unscale(size, meta.base_scale),
                ),
            };
            Ok(PublicTrade {
                id: None,
                symbol: instrument.symbol.clone(),
                price,
                quantity,
                side: match row[1].as_str() {
                    Some("Buy") => OrderSide::Buy,
                    Some("Sell") => OrderSide::Sell,
                    _ => return Err(wire::unreadable("a trade without a side")),
                },
                ts_us: row[0]
                    .as_i64()
                    .map(|at| at / 1_000)
                    .ok_or_else(|| wire::unreadable("a trade without a time"))?,
            })
        };
        // Phemex lists them newest first.
        let mut found = trades
            .iter()
            .take(limit as usize)
            .map(trade)
            .collect::<ExchangeResult<Vec<_>>>()?;
        found.reverse();
        Ok(found)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        self.read_funding_rate(&instrument).await
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        self.contracts_only("funding history")?;
        let (instrument, meta) = self.found(symbol).await?;
        self.read_funding(&instrument, &meta, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        self.contracts_only("open interest")?;
        let instrument = self.instrument(symbol).await?;
        let answer = self.ticker_row(&instrument).await?;
        let row = Row(&answer);
        let quantity = match kind_of(&instrument) {
            Kind::Inverse => instrument.from_contracts(row.need_dec(&["openInterest"])?),
            _ => row.need_dec(&["openInterestRv"])?,
        };
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            value: None,
            ts_us: row.nanos(&["timestamp"]),
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        self.instruments().await?;
        let listing = self.listing();
        let scale = |coin: &str| {
            let scale = listing.scales.get(coin).copied();
            scale.ok_or_else(|| wire::unreadable(format!("no scale for {coin}")))
        };
        let mut assets = Vec::new();
        let mut add = |asset: &str, total: Decimal, available: Decimal| {
            if !total.is_zero() || !available.is_zero() {
                assets.push(AssetBalance {
                    asset: asset.to_owned(),
                    total,
                    available,
                });
            }
        };
        match self.market_type() {
            MarketType::Spot => {
                let answer = self.api.private("/spot/wallets", "").await?;
                let wallets = answer
                    .as_array()
                    .ok_or_else(|| wire::unreadable("no list of wallets"))?;
                for wallet in wallets {
                    let row = Row(wallet);
                    let coin = row.need_text(&["currency"])?;
                    let places = scale(coin)?;
                    let total = row.need_scaled(&["balanceEv"], places)?;
                    let mut available = total;
                    for held in ["lockedTradingBalanceEv", "lockedWithdrawEv"] {
                        available -= row.scaled(&[held], places)?.unwrap_or_default();
                    }
                    add(coin, total, available.max(Decimal::ZERO));
                }
            }
            MarketType::Swap => {
                for coin in LINEAR_COINS {
                    let account = self.account(coin, true, None).await?;
                    let row = Row(&account["account"]);
                    let total = row.need_dec(&["accountBalanceRv"])?;
                    let used = row.need_dec(&["totalUsedBalanceRv"])?;
                    add(coin, total, (total - used).max(Decimal::ZERO));
                }
                for coin in &listing.inverse_coins {
                    let places = scale(coin)?;
                    let account = self.account(coin, false, None).await?;
                    let row = Row(&account["account"]);
                    let total = row.need_scaled(&["accountBalanceEv"], places)?;
                    let used = row.need_scaled(&["totalUsedBalanceEv"], places)?;
                    add(coin, total, (total - used).max(Decimal::ZERO));
                }
            }
        }
        Ok(Balances {
            assets,
            ..Balances::default()
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let book = self.instruments().await?;
        let mut accounts = Vec::new();
        let mut wanted = None;
        match symbol {
            Some(symbol) => {
                let instrument = self.instrument(symbol).await?;
                let coin = instrument.settle.clone().unwrap_or_default();
                let linear = kind_of(&instrument) == Kind::Linear;
                accounts.push(
                    self.account(&coin, linear, Some(&instrument.native))
                        .await?,
                );
                wanted = Some(instrument.native.clone());
            }
            None => {
                for coin in LINEAR_COINS {
                    accounts.push(self.account(coin, true, None).await?);
                }
                for coin in &self.listing().inverse_coins {
                    accounts.push(self.account(coin, false, None).await?);
                }
            }
        }
        let mut positions = Vec::new();
        for account in accounts {
            let rows = account["positions"]
                .as_array()
                .ok_or_else(|| wire::unreadable("an account without positions"))?;
            for row in rows {
                let native = Row(row).need_text(&["symbol"])?;
                if wanted.as_deref().is_some_and(|wanted| wanted != native) {
                    continue;
                }
                match book.find(NAME, native) {
                    Ok(instrument) => positions.extend(self.position(Row(row), &instrument)?),
                    // A position that cannot be shown must not look closed.
                    Err(error) => {
                        if !Row(row).need_dec(&["sizeRq", "size"])?.is_zero() {
                            return Err(error);
                        }
                    }
                }
            }
        }
        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        if leverage == 0 {
            let message = "the leverage is at least 1";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let rows = self.position_rows(&instrument).await?;
        let leverage = Decimal::from(leverage);
        // The sign is the margin mode, which stays as it is.
        self.send_leverage(&instrument, &rows, |now| {
            Ok(match mode_of(now) {
                MarginMode::Cross => -leverage,
                MarginMode::Isolated => leverage,
            })
        })
        .await
    }

    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let rows = self.position_rows(&instrument).await?;
        self.send_leverage(&instrument, &rows, |now| match mode {
            MarginMode::Cross => Ok(-now.abs()),
            MarginMode::Isolated if now.is_zero() => Err(ExchangeError::invalid_order(
                NAME,
                "set a leverage before isolated margin",
            )),
            MarginMode::Isolated => Ok(now.abs()),
        })
        .await
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        let instrument = self.instrument(symbol).await?;
        if kind_of(&instrument) == Kind::Inverse {
            return Ok(PositionMode::OneWay);
        }
        let rows = self.position_rows(&instrument).await?;
        match rows.iter().find_map(|row| row["posMode"].as_str()) {
            Some("Hedged") => Ok(PositionMode::Hedge),
            Some("OneWay") => Ok(PositionMode::OneWay),
            _ => Err(wire::unreadable("no position mode")),
        }
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        let instrument = self.instrument(symbol).await?;
        if kind_of(&instrument) == Kind::Inverse {
            return match mode {
                PositionMode::OneWay => Ok(()),
                PositionMode::Hedge => Err(self.unsupported("hedge mode on an inverse contract")),
            };
        }
        let target = match mode {
            PositionMode::OneWay => "OneWay",
            PositionMode::Hedge => "Hedged",
        };
        let query = format!("symbol={}&targetPosMode={target}", instrument.native);
        let path = "/g-positions/switch-pos-mode-sync";
        self.api.change(Method::Put, path, &query, None).await?;
        Ok(())
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let meta = self.meta(&order.instrument)?;
        let (path, body) = self.new_order(order, &meta)?;
        if let Some(side) = body["posSide"].as_str() {
            self.remember_side(order.client_id(), side);
        }
        let data = self.api.change(Method::Post, path, "", Some(&body)).await?;
        taken(&data)?;
        let row = Row(&data);
        let Some(id) = wire::order_id(row) else {
            let message = "the answer to an order has no id";
            return Err(ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, message));
        };
        if let Some(side) = body["posSide"].as_str() {
            self.remember_side(id, side);
        }
        let mut ack = OrderAck::new(order, id);
        if let Some(status) = row.text(&["ordStatus"]).map(wire::status) {
            if status != OrderStatus::Unknown {
                ack.status = status;
            }
        }
        ack.ts_us = row.nanos(&["transactTimeNs", "actionTimeNs", "createTimeNs"]);
        Ok(ack)
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        let (instrument, meta) = self.found(symbol).await?;
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let size = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        for (field, value) in [("size", size), ("price", price)] {
            if value.is_some_and(|value| value <= Decimal::ZERO) {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                return Err(ExchangeError::invalid_order(NAME, message));
            }
        }
        let named = match id {
            OrderId::Exchange(_) => "orderID",
            OrderId::Client(_) => "origClOrdID",
        };
        let mut query = format!(
            "symbol={}&{named}={}",
            instrument.native,
            percent_encode(id.as_str())
        );
        let path = match kind_of(&instrument) {
            Kind::Linear => {
                if let Some(price) = price {
                    query = format!("{query}&priceRp={}", plain(price));
                }
                if let Some(size) = size {
                    query = format!("{query}&orderQtyRq={}", plain(size));
                }
                let side = self.side_of(&instrument, id).await?;
                query = format!("{query}&posSide={side}");
                "/g-orders/replace"
            }
            Kind::Inverse => {
                if let Some(price) = price {
                    let price = wire::scale_up(price, meta.price_scale)?;
                    query = format!("{query}&priceEp={price}");
                }
                if let Some(size) = size {
                    let count = wire::scale_up(instrument.to_contracts(size), 0)?;
                    query = format!("{query}&orderQty={count}");
                }
                "/orders/replace"
            }
            Kind::Spot => {
                if let Some(price) = price {
                    let price = wire::scale_up(price, meta.price_scale)?;
                    query = format!("{query}&priceEp={price}");
                }
                if let Some(size) = size {
                    let size = wire::scale_up(size, meta.base_scale)?;
                    query = format!("{query}&baseQtyEV={size}");
                }
                "/spot/orders"
            }
        };
        let data = self.api.change(Method::Put, path, &query, None).await?;
        taken(&data)?;
        let row = Row(&data);
        let ack = EditAck::kept(
            NAME,
            id,
            wire::order_id(row).map(str::to_owned),
            wire::client_id(row).map(str::to_owned),
        )?;
        Ok(ack.at(row.nanos(&["transactTimeNs", "actionTimeNs"])))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let named = match id {
            OrderId::Exchange(_) => "orderID",
            OrderId::Client(_) => "clOrdID",
        };
        let mut query = format!(
            "symbol={}&{named}={}",
            instrument.native,
            percent_encode(id.as_str())
        );
        let path = match kind_of(&instrument) {
            Kind::Linear => {
                let side = self.side_of(&instrument, id).await?;
                query = format!("{query}&posSide={side}");
                "/g-orders/cancel"
            }
            Kind::Inverse => "/orders/cancel",
            Kind::Spot => "/spot/orders",
        };
        let data = self.api.change(Method::Delete, path, &query, None).await?;
        taken(&data)
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let symbol = self.one_symbol("cancel_all_orders", symbol)?;
        let instrument = self.instrument(symbol).await?;
        let path = match kind_of(&instrument) {
            Kind::Linear => "/g-orders/all",
            Kind::Inverse => "/orders/all",
            Kind::Spot => "/spot/orders/all",
        };
        // Waiting orders with a trigger are cancelled by a request of their own.
        for untriggered in [false, true] {
            let query = format!("symbol={}&untriggered={untriggered}", instrument.native);
            match self.api.change(Method::Delete, path, &query, None).await {
                Err(error) if error.kind() != ErrorKind::OrderNotFound => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let (instrument, meta) = self.found(symbol).await?;
        let named = match id {
            OrderId::Exchange(_) => "orderID",
            OrderId::Client(_) => "clOrdID",
        };
        let query = format!(
            "symbol={}&{named}={}",
            instrument.native,
            percent_encode(id.as_str())
        );
        // An open order first, then the history, which also has those that ended.
        let open = match kind_of(&instrument) {
            Kind::Spot => listed(self.api.private("/spot/orders/active", &query).await)?,
            _ => self.open_rows(&instrument).await?,
        };
        if let Some(order) = self.read_named(&open, id, &instrument, &meta)? {
            return Ok(order);
        }
        let path = match kind_of(&instrument) {
            Kind::Linear => "/api-data/g-futures/orders/by-order-id",
            Kind::Inverse => "/api-data/futures/orders/by-order-id",
            Kind::Spot => "/api-data/spots/orders/by-order-id",
        };
        let ended = listed(self.api.private(path, &query).await)?;
        if let Some(order) = self.read_named(&ended, id, &instrument, &meta)? {
            return Ok(order);
        }
        let message = format!("no order {} on {symbol}", id.as_str());
        Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let symbol = self.one_symbol("open_orders", symbol)?;
        let (instrument, meta) = self.found(symbol).await?;
        let mut orders = Vec::new();
        for row in self.open_rows(&instrument).await? {
            self.remember(Row(&row));
            let order = wire::order(Row(&row), &instrument, &meta)?;
            if !order.status.is_final() {
                orders.push(order);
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
        let symbol = self.one_symbol("order_history", symbol)?;
        let (instrument, meta) = self.found(symbol).await?;
        self.read_orders(&instrument, &meta, since_us, limit).await
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let symbol = self.one_symbol("fills", symbol)?;
        let (instrument, meta) = self.found(symbol).await?;
        self.read_fills(&instrument, &meta, since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}
