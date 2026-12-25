//! The exchange interface.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num::plain;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::{refusal, Api, HEAVY, LIGHT};
use crate::config::NAME;
use crate::signing::{Action, CancelWire, CloidWire, ModifyWire, OrderWire, TypeWire};
use crate::wire::{
    asset, us, Clearinghouse, Ctx, Depth, FillRow, Lookup, Meta, Names, OrderRow, SpotMeta,
    SpotState, StatusRow, TradeRow,
};

/// How far from the mid price a market order may fill: the exchange has none,
/// so it is an immediate limit order with this bound.
const SLIPPAGE: Decimal = Decimal::from_parts(5, 0, 0, false, 2);

/// Most levels of a side of the book.
const BOOK_DEPTH: u32 = 20;

const HOUR_US: i64 = 3_600_000_000;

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
    Capability::SetMarginMode,
]);

/// Hyperliquid: spot, or the perpetuals of the main exchange, which are settled
/// in USDC.
///
/// Clones share the connections, the request limit, the nonces and the
/// instrument list. Two traders built apart for one key can pick the same nonce.
///
/// What is special about Hyperliquid:
///
/// - `api_key` is the address of the account and `api_secret` the private key of
///   the account or of an API wallet. Public calls need neither.
/// - There are no market orders. One is sent as an immediate limit order that
///   fills at most 5 % away from the mid price.
/// - Triggers follow the mark price. [`TriggerBy::Last`] is refused.
/// - An account holds one position of a coin, long or short.
/// - A changed order gets a new id. A trigger order cannot be changed.
/// - `ticker().last` is the mid price; the exchange names no last trade there.
/// - The exchange keeps the latest 2000 fills and orders, and 5000 candles.
#[derive(Clone)]
pub struct HyperliquidTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

/// What the exchange said about one order of an action.
enum Outcome {
    Resting {
        oid: u64,
    },
    Filled {
        oid: u64,
        size: Decimal,
        price: Decimal,
    },
    /// Taken, and waiting for its parent or its trigger.
    Waiting,
    Refused(ExchangeError),
}

fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, what.to_string())
}

/// The statuses of an accepted action, one for each order.
fn statuses(response: &Value) -> ExchangeResult<&Vec<Value>> {
    response["data"]["statuses"]
        .as_array()
        .filter(|statuses| !statuses.is_empty())
        .ok_or_else(|| unreadable("an accepted action without statuses"))
}

fn outcome(status: &Value) -> ExchangeResult<Outcome> {
    let number = |value: &Value| -> ExchangeResult<Decimal> {
        value
            .as_str()
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| unreadable("a fill without its size or price"))
    };
    let oid = |value: &Value| {
        value["oid"]
            .as_u64()
            .ok_or_else(|| unreadable("an order without an id"))
    };
    if let Some(message) = status["error"].as_str() {
        return Ok(Outcome::Refused(refusal(message, "error")));
    }
    if let Some(resting) = status.get("resting") {
        return Ok(Outcome::Resting { oid: oid(resting)? });
    }
    if let Some(filled) = status.get("filled") {
        return Ok(Outcome::Filled {
            oid: oid(filled)?,
            size: number(&filled["totalSz"])?,
            price: number(&filled["avgPx"])?,
        });
    }
    match status.as_str() {
        Some("waitingForFill" | "waitingForTrigger") => Ok(Outcome::Waiting),
        _ => Err(unreadable("an order status of an unknown shape")),
    }
}

/// `success` or why not.
fn cancelled(status: &Value) -> ExchangeResult<()> {
    match (status.as_str(), status["error"].as_str()) {
        (Some("success"), _) => Ok(()),
        (_, Some(message)) => Err(refusal(message, "error")),
        _ => Err(unreadable("a cancel status of an unknown shape")),
    }
}

/// The price that bounds an order without one.
fn bounded(instrument: &Instrument, side: OrderSide, price: Decimal) -> ExchangeResult<Decimal> {
    let factor = match side {
        OrderSide::Buy => Decimal::ONE + SLIPPAGE,
        OrderSide::Sell => Decimal::ONE - SLIPPAGE,
    };
    let bound = instrument.nearest_price(price * factor);
    if bound > Decimal::ZERO {
        Ok(bound)
    } else {
        let message = format!("no price to bound an order of {}", instrument.symbol);
        Err(ExchangeError::invalid_response(NAME, message))
    }
}

fn tif(time_in_force: TimeInForce) -> Option<&'static str> {
    match time_in_force {
        TimeInForce::GTC => Some("Gtc"),
        TimeInForce::IOC => Some("Ioc"),
        TimeInForce::PostOnly | TimeInForce::GTX => Some("Alo"),
        TimeInForce::FOK => None,
    }
}

/// The exchange takes a number as an id of its own, and text as that of the client.
fn number(id: &str) -> ExchangeResult<u64> {
    id.parse().map_err(|_| {
        let message = format!("an order id of hyperliquid is a number, got {id:?}");
        ExchangeError::invalid_order(NAME, message)
    })
}

impl HyperliquidTrader {
    /// Connect with these settings. Public calls need no credentials.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    /// Connect with the address of an account and a private key. An empty one
    /// leaves the public calls.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`HyperliquidTrader::with_config`]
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

    pub(crate) fn names<'a>(&self, book: &'a InstrumentBook) -> Names<'a> {
        Names::new(book, self.market_type())
    }

    /// Refuse a call that only contracts have.
    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.market_type() {
            MarketType::Swap => Ok(()),
            MarketType::Spot => Err(self.unsupported(call)),
        }
    }

    /// The figures of the day of an instrument.
    async fn context(&self, instrument: &Instrument) -> ExchangeResult<Ctx> {
        let spot = instrument.market_type == MarketType::Spot;
        let kind = if spot {
            "spotMetaAndAssetCtxs"
        } else {
            "metaAndAssetCtxs"
        };
        let (_, rows): (Value, Vec<Value>) = self.api.read(json!({ "type": kind }), HEAVY).await?;
        // The list of spot has coins that no market of the list of instruments
        // has, so it is searched by name.
        let row = if spot {
            rows.into_iter()
                .find(|row| row["coin"].as_str() == Some(instrument.native.as_str()))
        } else {
            rows.into_iter().nth(asset(instrument)? as usize)
        };
        let row = row.ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))?;
        serde_json::from_value(row)
            .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
    }

    async fn depth(&self, instrument: &Instrument) -> ExchangeResult<Depth> {
        let body = json!({ "type": "l2Book", "coin": instrument.native });
        self.api.read(body, LIGHT).await
    }

    async fn mid(&self, instrument: &Instrument) -> ExchangeResult<Decimal> {
        let body = json!({ "type": "allMids" });
        let mids: std::collections::HashMap<String, Decimal> = self.api.read(body, LIGHT).await?;
        mids.get(&instrument.native).copied().ok_or_else(|| {
            let message = format!("no price of {}", instrument.symbol);
            ExchangeError::invalid_response(NAME, message)
        })
    }

    /// Ask for an order by either id. `None` when the exchange knows none.
    pub(crate) async fn lookup(&self, id: &OrderId) -> ExchangeResult<Option<StatusRow>> {
        let user = self.api.user()?;
        let oid = match id {
            OrderId::Exchange(id) => json!(number(id)?),
            OrderId::Client(id) => json!(id),
        };
        let body = json!({ "type": "orderStatus", "user": user, "oid": oid });
        let answer: Lookup = self.api.read(body, LIGHT).await?;
        match (answer.status.as_str(), answer.order) {
            ("order", Some(row)) => Ok(Some(row)),
            ("unknownOid", _) => Ok(None),
            (other, _) => Err(ExchangeError::invalid_response(
                NAME,
                format!("unknown answer to orderStatus: {other:?}"),
            )),
        }
    }

    async fn found(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<StatusRow> {
        match self.lookup(id).await? {
            Some(row) if row.order.coin == instrument.native => Ok(row),
            _ => Err(ExchangeError::new(
                ErrorKind::OrderNotFound,
                NAME,
                format!("no order {} on {}", id.as_str(), instrument.symbol),
            )),
        }
    }

    async fn open_rows(&self) -> ExchangeResult<Vec<OrderRow>> {
        let body = json!({ "type": "frontendOpenOrders", "user": self.api.user()? });
        self.api.read(body, HEAVY).await
    }

    /// The order of an action, and after it the ones of its exits.
    async fn wires(&self, order: &PreparedOrder) -> ExchangeResult<Vec<OrderWire>> {
        let instrument = &order.instrument;
        let asset = asset(instrument)?;
        let Amount::Base(size) = order.amount else {
            return Err(self.unsupported("an order sized in the quote coin"));
        };
        let buy = order.side == OrderSide::Buy;
        let trigger = order.trigger_price.map(|price| {
            let tpsl = match order.order_type {
                OrderType::TakeProfitMarket | OrderType::TakeProfitLimit => "tp",
                _ => "sl",
            };
            (price, tpsl)
        });
        let price = match (order.price, trigger) {
            (Some(price), _) => price,
            (None, Some((trigger, _))) => bounded(instrument, order.side, trigger)?,
            (None, None) => bounded(instrument, order.side, self.mid(instrument).await?)?,
        };
        let kind = match trigger {
            Some((trigger_price, tpsl)) => {
                // A trigger order has no time in force here: its limit order rests.
                if order.price.is_some() && order.time_in_force != TimeInForce::GTC {
                    return Err(self.unsupported("a time in force of a trigger order"));
                }
                TypeWire::Trigger {
                    is_market: order.price.is_none(),
                    trigger_px: plain(trigger_price),
                    tpsl,
                }
            }
            None => TypeWire::Limit {
                tif: match order.price {
                    Some(_) => tif(order.time_in_force)
                        .ok_or_else(|| self.unsupported("this time in force"))?,
                    None => "Ioc",
                },
            },
        };
        let mut wires = vec![OrderWire {
            a: asset,
            b: buy,
            p: plain(price),
            s: plain(size),
            r: order.reduce_only,
            t: kind,
            c: order.client_order_id.clone(),
        }];
        if trigger.is_some() && (order.take_profit.is_some() || order.stop_loss.is_some()) {
            return Err(self.unsupported("a take profit or a stop loss on a trigger order"));
        }
        let ids = ClientIdRule::new(ClientIdFormat::Hex128, 34);
        for (exit, tpsl) in [(&order.take_profit, "tp"), (&order.stop_loss, "sl")] {
            let Some(exit) = exit else { continue };
            let price = match exit.order_price {
                Some(price) => price,
                None => bounded(instrument, order.side.opposite(), exit.trigger_price)?,
            };
            wires.push(OrderWire {
                a: asset,
                b: !buy,
                p: plain(price),
                s: plain(size),
                r: true,
                t: TypeWire::Trigger {
                    is_market: exit.order_price.is_none(),
                    trigger_px: plain(exit.trigger_price),
                    tpsl,
                },
                c: Some(ids.generate()),
            });
        }
        Ok(wires)
    }

    /// Cancel orders named by the exchange, as one action.
    async fn cancel_these(&self, cancels: Vec<CancelWire>) -> ExchangeResult<()> {
        let response = self.api.order(&Action::Cancel { cancels }).await?;
        for status in statuses(&response)? {
            match cancelled(status) {
                // Filled or cancelled since the list was read.
                Err(error) if error.kind() != ErrorKind::OrderNotFound => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }

    async fn leverage(&self, instrument: &Instrument) -> ExchangeResult<crate::wire::Leverage> {
        #[derive(serde::Deserialize)]
        struct Active {
            leverage: crate::wire::Leverage,
        }
        let body = json!({
            "type": "activeAssetData",
            "user": self.api.user()?,
            "coin": instrument.native,
        });
        let active: Active = self.api.read(body, HEAVY).await?;
        Ok(active.leverage)
    }

    async fn update_leverage(
        &self,
        instrument: &Instrument,
        is_cross: bool,
        leverage: u32,
    ) -> ExchangeResult<()> {
        let action = Action::UpdateLeverage {
            asset: asset(instrument)?,
            is_cross,
            leverage,
        };
        self.api.change(&action).await.map(|_| ())
    }

    /// Whether spot and perpetuals share one balance, which is then that of spot.
    async fn is_unified(&self, user: &str) -> ExchangeResult<bool> {
        let body = json!({ "type": "userAbstraction", "user": user });
        let mode: String = self.api.info(body, HEAVY).await?;
        Ok(matches!(
            mode.as_str(),
            "unifiedAccount" | "portfolioMargin"
        ))
    }

    async fn clearinghouse(&self, user: &str) -> ExchangeResult<Clearinghouse> {
        let body = json!({ "type": "clearinghouseState", "user": user });
        self.api.info(body, LIGHT).await
    }
}

#[async_trait]
impl Exchange for HyperliquidTrader {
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
            time_in_force: &[TimeInForce::GTC, TimeInForce::IOC, TimeInForce::PostOnly],
            trigger_by: &[TriggerBy::Mark],
            spot_market_buy: MarketUnit::Base,
            spot_market_sell: MarketUnit::Base,
            reduce_only: swap,
            position_side: false,
            attached_exits: swap,
            client_id: Some(ClientIdRule::new(ClientIdFormat::Hex128, 34)),
            leverage: &[],
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        Ok(match self.market_type() {
            MarketType::Spot => {
                let body = json!({ "type": "spotMeta" });
                self.api.info::<SpotMeta>(body, HEAVY).await?.instruments()
            }
            MarketType::Swap => {
                let body = json!({ "type": "meta" });
                self.api.info::<Meta>(body, HEAVY).await?.instruments()
            }
        })
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        #[derive(serde::Deserialize)]
        struct Status {
            time: i64,
        }
        let body = json!({ "type": "exchangeStatus" });
        let status: Status = self.api.info(body, LIGHT).await?;
        Ok(us(status.time))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let context = self.context(&instrument).await?;
        let book = self.depth(&instrument).await?;
        let [bids, asks] = book.levels;
        let swap = self.market_type() == MarketType::Swap;
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            // A market without orders on one side has no mid price.
            last: Some(context.mid_px.unwrap_or(context.mark_px)),
            bid: bids.first().map(|level| level.px),
            ask: asks.first().map(|level| level.px),
            mark: Some(context.mark_px),
            index: context.oracle_px.filter(|_| swap),
            open_24h: Some(context.prev_day_px),
            volume_24h: Some(context.day_base_vlm),
            turnover_24h: Some(context.day_ntl_vlm),
            ts_us: Some(us(book.time)),
            ..Ticker::default()
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        let book = self.depth(&instrument).await?;
        let [bids, asks] = book.levels;
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            bid: bids.first().map(|level| level.px),
            ask: asks.first().map(|level| level.px),
            ts_us: Some(us(book.time)),
            ..Ticker::default()
        })
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        let book = self.depth(&instrument).await?;
        let depth = depth.clamp(1, BOOK_DEPTH) as usize;
        let [bids, asks] = book.levels;
        Ok(OrderBook {
            symbol: instrument.symbol.clone(),
            bids: bids.into_iter().take(depth).map(Into::into).collect(),
            asks: asks.into_iter().take(depth).map(Into::into).collect(),
            sequence: None,
            ts_us: Some(us(book.time)),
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
        let body = json!({ "type": "recentTrades", "coin": instrument.native });
        let mut rows: Vec<TradeRow> = self.api.info(body, HEAVY).await?;
        rows.sort_by_key(|row| row.time);
        let newest = rows.len().saturating_sub(limit as usize);
        rows.into_iter()
            .skip(newest)
            .map(|row| {
                Ok(PublicTrade {
                    id: Some(row.tid.to_string()),
                    symbol: instrument.symbol.clone(),
                    price: row.px,
                    quantity: row.sz,
                    side: crate::wire::side(&row.side)?,
                    ts_us: us(row.time),
                })
            })
            .collect()
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let context = self.context(&instrument).await?;
        let rate = context
            .funding
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no funding rate"))?;
        // Funding is paid at every full hour.
        let now_us = us(timestamp_ms());
        Ok(FundingRate {
            symbol: instrument.symbol.clone(),
            rate,
            funding_us: (now_us.div_euclid(HOUR_US) + 1) * HOUR_US,
            interval_us: Some(HOUR_US),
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
        let context = self.context(&instrument).await?;
        // The exchange adds up the long and the short positions.
        let both = context
            .open_interest
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no open interest"))?;
        let quantity = (both / Decimal::TWO).normalize();
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            value: quantity.checked_mul(context.mark_px),
            ts_us: None,
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let user = self.api.user()?;
        let swap = self.market_type() == MarketType::Swap;
        // A unified account keeps the money of its perpetuals with that of spot.
        let unified = swap && self.is_unified(&user).await?;
        if swap && !unified {
            let state = self.clearinghouse(&user).await?;
            let total = state.margin_summary.account_value;
            return Ok(Balances {
                assets: vec![AssetBalance {
                    asset: "USDC".into(),
                    total,
                    available: state.withdrawable,
                }],
                equity: Some(total),
                available: Some(state.withdrawable),
                currency: Some("USDC".into()),
            });
        }
        let body = json!({ "type": "spotClearinghouseState", "user": user });
        let state: SpotState = self.api.info(body, LIGHT).await?;
        let mut assets: Vec<AssetBalance> = state.balances.into_iter().map(Into::into).collect();
        if !unified {
            return Ok(Balances {
                assets,
                ..Balances::default()
            });
        }
        assets.retain(|balance| balance.asset == "USDC");
        Ok(Balances {
            available: assets.first().map(|balance| balance.available),
            equity: None,
            currency: Some("USDC".into()),
            assets,
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let user = self.api.user()?;
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let names = self.names(&book);
        let state = self.clearinghouse(&user).await?;
        let mut positions = Vec::new();
        for row in state.asset_positions {
            let row = row.position;
            if row.szi.is_zero() || wanted.as_ref().is_some_and(|w| w.native != row.coin) {
                continue;
            }
            if let Some(symbol) = names.symbol(&row.coin)? {
                positions.push(row.position(symbol, state.time));
            }
        }
        Ok(positions)
    }

    /// Keeps the margin mode that the instrument has.
    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        let instrument = self.instrument(symbol).await?;
        if leverage == 0 || instrument.max_leverage.is_some_and(|most| leverage > most) {
            let message = format!("no leverage of {leverage} for {}", instrument.symbol);
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let cross = self.leverage(&instrument).await?.mode() != Some(MarginMode::Isolated);
        self.update_leverage(&instrument, cross, leverage).await
    }

    /// Keeps the leverage that the instrument has.
    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        let instrument = self.instrument(symbol).await?;
        let now = self.leverage(&instrument).await?;
        if now.mode() == Some(mode) {
            return Ok(());
        }
        self.update_leverage(&instrument, mode == MarginMode::Cross, now.value)
            .await
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.api.orders().open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let wires = self.wires(order).await?;
        let action = Action::Order {
            grouping: if wires.len() > 1 { "normalTpsl" } else { "na" },
            orders: wires,
        };
        let response = self.api.order(&action).await?;
        let mut answers = statuses(&response)?.iter();
        let first = answers.next().ok_or_else(|| unreadable("no status"))?;
        let mut ack = match outcome(first)? {
            Outcome::Refused(error) => return Err(error),
            Outcome::Resting { oid } => {
                let mut ack = OrderAck::new(order, oid.to_string());
                ack.status = OrderStatus::New;
                ack
            }
            Outcome::Filled { oid, size, price } => {
                let mut ack = OrderAck::new(order, oid.to_string());
                ack.status = match order.amount {
                    Amount::Base(asked) if size >= asked => OrderStatus::Filled,
                    // What an immediate order did not fill is gone.
                    _ if order.time_in_force == TimeInForce::IOC => OrderStatus::Cancelled,
                    _ => OrderStatus::PartiallyFilled,
                };
                ack.filled = Some(size);
                ack.avg_price = Some(price);
                ack
            }
            Outcome::Waiting => {
                // The order is taken; its id has to be asked for.
                let id = OrderId::Client(order.client_id().to_owned());
                let row = self.lookup(&id).await.ok().flatten();
                let row = row.ok_or_else(|| unreadable("the order was taken without an id"))?;
                OrderAck::new(order, row.order.oid.to_string())
            }
        };
        // The exits follow in the order they were sent.
        for leg in [&mut ack.take_profit, &mut ack.stop_loss] {
            if *leg == ExitLeg::NotRequested {
                continue;
            }
            let Some(status) = answers.next() else {
                continue;
            };
            *leg = match outcome(status) {
                Ok(Outcome::Resting { oid } | Outcome::Filled { oid, .. }) => ExitLeg::Placed {
                    order_id: oid.to_string(),
                },
                Ok(Outcome::Waiting) => ExitLeg::Attached,
                Ok(Outcome::Refused(error)) | Err(error) => ExitLeg::Failed { error },
            };
        }
        Ok(ack)
    }

    /// The changed order has a new id. The exchange makes a changed `Gtc`
    /// order post-only.
    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let instrument = self.instrument(symbol).await?;
        let row = self.found(&instrument, id).await?;
        let order = row.order;
        if order.is_trigger {
            // The exchange changes a trigger order only in a way that can leave
            // two orders.
            return Err(self.unsupported("a change of a trigger order"));
        }
        if row.status != "open" {
            let message = format!("order {} is {}", id.as_str(), row.status);
            return Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message));
        }
        let size = match quantity {
            // The new size is that of the whole order: what has filled is taken off.
            Some(size) => instrument.round_qty(size) - (order.orig_sz - order.sz),
            None => order.sz,
        };
        let price = price.map_or(order.limit_px, |price| instrument.nearest_price(price));
        if size <= Decimal::ZERO || price <= Decimal::ZERO {
            let message = format!("the new order is too small for {}", instrument.symbol);
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let action = Action::BatchModify {
            modifies: vec![ModifyWire {
                oid: order.oid,
                order: OrderWire {
                    a: asset(&instrument)?,
                    b: crate::wire::side(&order.side)? == OrderSide::Buy,
                    p: plain(price),
                    s: plain(size),
                    r: order.reduce_only,
                    t: TypeWire::Limit {
                        tif: match order.tif.as_deref() {
                            Some("Alo") => "Alo",
                            Some("Gtc") => "Gtc",
                            _ => return Err(self.unsupported("a change of this order")),
                        },
                    },
                    c: order.cloid.clone(),
                },
            }],
        };
        let response = self.api.order(&action).await?;
        match outcome(&statuses(&response)?[0])? {
            Outcome::Refused(error) => Err(error),
            Outcome::Resting { oid } | Outcome::Filled { oid, .. } => {
                EditAck::replaced(NAME, Some(oid.to_string()), order.cloid)
            }
            Outcome::Waiting => Err(unreadable("a change without the new id")),
        }
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let asset = asset(&instrument)?;
        let action = match id {
            OrderId::Exchange(id) => Action::Cancel {
                cancels: vec![CancelWire {
                    a: asset,
                    o: number(id)?,
                }],
            },
            OrderId::Client(id) => Action::CancelByCloid {
                cancels: vec![CloidWire {
                    asset,
                    cloid: id.clone(),
                }],
            },
        };
        let response = self.api.order(&action).await?;
        let answer = cancelled(&statuses(&response)?[0]);
        let Err(error) = answer else { return Ok(()) };
        if error.kind() == ErrorKind::OrderNotFound {
            // Ask before saying so: an order that is open must not be taken
            // for gone.
            if let Ok(Some(row)) = self.lookup(id).await {
                if row.status == "open" {
                    let message = format!(
                        "the cancel was answered with {:?} but the order is open",
                        error.message()
                    );
                    return Err(ExchangeError::new(ErrorKind::Exchange, NAME, message));
                }
            }
        }
        Err(error)
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let numbers: std::collections::HashMap<&str, u32> = book
            .all()
            .iter()
            .filter_map(|item| Some((item.native.as_str(), asset(item).ok()?)))
            .collect();
        let cancels: Vec<CancelWire> = self
            .open_rows()
            .await?
            .into_iter()
            .filter(|row| wanted.as_ref().is_none_or(|w| w.native == row.coin))
            .filter_map(|row| {
                let a = *numbers.get(row.coin.as_str())?;
                Some(CancelWire { a, o: row.oid })
            })
            .collect();
        if cancels.is_empty() {
            return Ok(());
        }
        self.cancel_these(cancels).await
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let row = self.found(&instrument, id).await?;
        let mut order =
            row.order
                .order(instrument.symbol.clone(), &row.status, row.status_timestamp)?;
        // The lookup names no average price and no fee; the fills do.
        if order.status == OrderStatus::New && row.order.sz >= row.order.orig_sz {
            return Ok(order);
        }
        let body = json!({ "type": "userFills", "user": self.api.user()? });
        let fills: Vec<FillRow> = self.api.info(body, HEAVY).await?;
        add_fills(&mut order, fills.iter().filter(|f| f.oid == row.order.oid));
        Ok(order)
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let wanted = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let names = self.names(&book);
        let mut orders = Vec::new();
        for row in self.open_rows().await? {
            if wanted.as_ref().is_some_and(|w| w.native != row.coin) {
                continue;
            }
            if let Some(symbol) = names.symbol(&row.coin)? {
                orders.push(row.order(symbol, "open", row.timestamp)?);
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

/// Fill in what the fills of an order say about it. The exchange keeps only the
/// latest ones, so they can cover less than was filled.
fn add_fills<'a>(order: &mut Order, fills: impl Iterator<Item = &'a FillRow>) {
    let mut size = Decimal::ZERO;
    let mut value = Decimal::ZERO;
    let mut fee: Option<Fee> = None;
    let mut one_coin = true;
    for fill in fills {
        size += fill.sz;
        value += fill.px * fill.sz;
        match &mut fee {
            None => {
                fee = Some(Fee {
                    amount: fill.fee,
                    asset: fill.fee_token.clone(),
                });
            }
            Some(fee) if fee.asset == fill.fee_token => fee.amount += fill.fee,
            Some(_) => one_coin = false,
        }
    }
    if size.is_zero() || size < order.filled {
        return;
    }
    order.filled = size;
    order.avg_price = value.checked_div(size).map(|price| price.normalize());
    order.fee = fee.filter(|_| one_coin);
    if order.status == OrderStatus::New {
        order.status = OrderStatus::PartiallyFilled;
    }
}
