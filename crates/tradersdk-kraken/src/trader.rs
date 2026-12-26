//! Kraken behind the calls every exchange of the SDK answers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;
use tradersdk_core::http::{percent_encode, Mode};
use tradersdk_core::Credentials;

use crate::account::Feed;
use crate::api::Api;
use crate::config::NAME;
use crate::num::dec_opt;
use crate::orders::{Orders, Sender};
use crate::private::{self, Ask, Execution};
use crate::wire::{
    self, asset_name, contract_instrument, invalid, pair_instrument, pair_of, pair_rows,
    spot_trade, BalanceRow, ByPair, ContractDepth, ContractTickerAnswer, ContractTrades, Contracts,
    OrderRow, SpotDepth, SpotTicker,
};

const HOUR_US: i64 = 3_600_000_000;
/// The contract that answers for the time of the contract API.
const CLOCK: &str = "PF_XBTUSD";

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

/// The contract API that takes an ordinary key has no history of orders.
const SWAP: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::OpenInterestHistory,
    Capability::Balances,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::SetMarginMode,
    Capability::PositionMode,
    Capability::ConnectOrders,
    Capability::PlaceOrder,
    Capability::EditOrder,
    Capability::CancelOrder,
    Capability::CancelAllOrders,
    Capability::GetOrder,
    Capability::OpenOrders,
    Capability::Fills,
    Capability::AccountEvents,
]);

/// Kraken spot or perpetual contracts.
///
/// Orders go over the private WebSocket. Spot falls back to REST while it is
/// not open; a contract order is then not sent at all, so call
/// `connect_orders` before the first one. Kraken has no test network.
#[derive(Clone)]
pub struct KrakenTrader {
    api: Api,
    orders: Orders,
    cache: Arc<InstrumentCache>,
    ids: Arc<Mutex<Ids>>,
}

/// The exchange id of a client id, where an order or a change told it. `None`
/// where a change answered with the client id alone and handed it back as the
/// exchange id.
type Ids = HashMap<String, Option<String>>;

/// How many of those are kept.
const REMEMBERED: usize = 1_024;

#[derive(Deserialize)]
struct ServerTime {
    unixtime: i64,
}

#[derive(Deserialize)]
struct Open {
    open: std::collections::HashMap<String, Box<RawValue>>,
}

#[derive(Deserialize)]
struct Closed {
    closed: std::collections::HashMap<String, Box<RawValue>>,
}

#[derive(Deserialize)]
struct Wallets {
    asset: String,
    #[serde(default)]
    wallets: Vec<Wallet>,
}

#[derive(Deserialize)]
struct Wallet {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default, deserialize_with = "dec_opt")]
    balance: Option<Decimal>,
}

#[derive(Deserialize)]
struct Margin {
    #[serde(default, deserialize_with = "dec_opt")]
    portfolio_value: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    available_margin: Option<Decimal>,
}

#[derive(Deserialize)]
struct Holdings {
    #[serde(default)]
    time: String,
    #[serde(default)]
    futures: Vec<Holding>,
}

#[derive(Deserialize)]
struct Holding {
    tradeable: String,
    #[serde(default, deserialize_with = "dec_opt")]
    size: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    entry_price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    liquidation_threshold: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    effective_leverage: Option<Decimal>,
    /// Set for isolated margin only.
    #[serde(default, deserialize_with = "dec_opt")]
    max_fixed_leverage: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    initial_margin: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    pnl: Option<Decimal>,
}

fn derivatives(channel: &'static str) -> Ask {
    Ask {
        channel,
        params: json!({ "asset_class": "derivatives" }),
        optional: false,
    }
}

impl KrakenTrader {
    /// Build from a configuration. A test network is refused, as Kraken has none.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let cache = config.instrument_cache(NAME);
        let api = Api::new(config)?;
        Ok(Self {
            orders: Orders::new(&api),
            api,
            cache,
            ids: Arc::default(),
        })
    }

    /// # Panics
    ///
    /// With `testnet`, which Kraken does not have, or if the HTTP client does
    /// not start. `with_config` returns the error instead.
    #[must_use]
    pub fn new(api_key: &str, api_secret: &str, testnet: bool, market_type: MarketType) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            config = config.credentials(Credentials::new(api_key, api_secret));
        }
        Self::with_config(config).expect("a Kraken client without a test network")
    }

    fn ids(&self) -> std::sync::MutexGuard<'_, Ids> {
        self.ids.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn remember(&self, client: String, order: Option<String>) {
        let mut ids = self.ids();
        if ids.len() >= REMEMBERED {
            ids.clear();
        }
        ids.insert(client, order);
    }

    /// A client id that was handed out as an exchange id, named for what it is.
    fn resolved(&self, id: &OrderId) -> OrderId {
        match id {
            OrderId::Exchange(text) if self.ids().get(text) == Some(&None) => {
                OrderId::Client(text.clone())
            }
            _ => id.clone(),
        }
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    fn sender(&self) -> Sender<'_> {
        Sender {
            api: &self.api,
            orders: &self.orders,
        }
    }

    fn swap(&self) -> bool {
        self.market_type() == MarketType::Swap
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.swap() {
            true => Ok(()),
            false => Err(self.unsupported(call)),
        }
    }

    fn keyed(&self) -> ExchangeResult<()> {
        self.api.config().require_credentials(NAME).map(drop)
    }

    async fn contract_ticker(&self, native: &str) -> ExchangeResult<ContractTickerAnswer> {
        let path = format!("/derivatives/api/v3/tickers/{native}");
        self.api.futures(&path, "").await
    }

    /// The open orders of contracts, and with `trades` the last fills too.
    async fn contract_executions(&self, trades: bool) -> ExchangeResult<Vec<Execution>> {
        let ask = Ask {
            channel: "executions",
            params: json!({
                "asset_class": "derivatives",
                "snap_orders": true,
                "snap_trades": trades,
            }),
            optional: false,
        };
        let found = private::snapshot(&self.api, vec![ask]).await?;
        private::data(&found, "executions")
    }

    /// The exchange id of an open order. The order was changed by now, so a
    /// failed look-up is no error: the client id then stands for the exchange
    /// id and is understood as such by the calls that take an order id.
    async fn exchange_id(&self, client: &str) -> String {
        if let Some(known) = self.ids().get(client).cloned().flatten() {
            return known;
        }
        let found = match self.swap() {
            true => self.contract_executions(false).await.map(|rows| {
                let row = rows
                    .into_iter()
                    .find(|row| row.cl_ord_id.as_deref() == Some(client));
                row.map(|row| row.order_id)
            }),
            false => {
                let params = [("cl_ord_id", client.to_string())];
                self.api
                    .spot_private::<Open>(Mode::Read, "OpenOrders", &params)
                    .await
                    .map(|open| open.open.into_keys().next())
            }
        };
        let found = found.ok().flatten();
        self.remember(client.to_string(), found.clone());
        found.unwrap_or_else(|| client.to_string())
    }

    async fn contract_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        let mut rows = self.contract_executions(true).await?;
        rows.retain(|row| match id {
            OrderId::Exchange(id) => row.order_id == *id,
            OrderId::Client(id) => row.cl_ord_id.as_deref() == Some(id),
        });
        let open = rows.iter().any(|row| !row.is_trade());
        let filled: Decimal = rows.iter().filter_map(Execution::traded).sum();
        let mut whole = Execution::default();
        for row in rows {
            whole.merge(row);
        }
        if whole.order_id.is_empty() {
            let message = format!("an order that is not open: {}", id.as_str());
            return Err(self.unsupported(&message));
        }
        let mut order = whole.order(&book)?;
        if order.symbol != instrument.symbol {
            let message = format!("no order {} on {symbol}", id.as_str());
            return Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message));
        }
        // Only trades are left of it: how it ended is not told.
        if !open {
            order.filled = filled;
            if order.status != OrderStatus::Filled {
                order.status = OrderStatus::Unknown;
                order.raw_status = "not open; fills only".to_string();
            }
        }
        Ok(order)
    }

    async fn spot_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        self.keyed()?;
        let found = match id {
            OrderId::Exchange(txid) => {
                let params = [("txid", txid.clone())];
                let rows: std::collections::HashMap<String, Box<RawValue>> = self
                    .api
                    .spot_private(Mode::Read, "QueryOrders", &params)
                    .await?;
                rows.into_iter().next()
            }
            OrderId::Client(client) => {
                let params = [("cl_ord_id", client.clone())];
                let open: Open = self
                    .api
                    .spot_private(Mode::Read, "OpenOrders", &params)
                    .await?;
                match open.open.into_iter().next() {
                    Some(found) => Some(found),
                    None => {
                        let closed: Closed = self
                            .api
                            .spot_private(Mode::Read, "ClosedOrders", &params)
                            .await?;
                        closed.closed.into_iter().next()
                    }
                }
            }
        };
        let book = self.instruments().await?;
        if let Some((order_id, raw)) = found {
            let row: OrderRow = wire::row(&raw)?;
            let of = pair_of(&book, &row.descr.pair);
            if of.is_some_and(|of| of.symbol == instrument.symbol) {
                return row.order(&order_id, &instrument);
            }
        }
        let message = format!("no order {} on {symbol}", id.as_str());
        Err(ExchangeError::new(ErrorKind::OrderNotFound, NAME, message))
    }

    /// The socket knows no such order: it may have ended just before.
    async fn confirm_unknown(
        &self,
        symbol: &str,
        id: &OrderId,
        unknown: ExchangeError,
    ) -> ExchangeResult<()> {
        match self.order(symbol, id).await {
            Ok(order) if order.status == OrderStatus::Cancelled => Ok(()),
            Ok(order) if !order.status.is_final() && order.status != OrderStatus::Unknown => {
                let message = format!("order {} is still open", id.as_str());
                Err(ExchangeError::new(ErrorKind::OrderRejected, NAME, message))
            }
            _ => Err(unknown),
        }
    }

    async fn contract_balances(&self) -> ExchangeResult<Balances> {
        let balances = Ask {
            channel: "balances",
            params: json!({}),
            optional: false,
        };
        let margin = Ask {
            optional: true,
            ..derivatives("margin")
        };
        let found = private::snapshot(&self.api, vec![balances, margin]).await?;
        let rows: Vec<Wallets> = private::data(&found, "balances")?;
        let mut assets = Vec::new();
        for row in rows {
            let held: Vec<Decimal> = row
                .wallets
                .iter()
                .filter(|wallet| wallet.kind.starts_with("derivatives"))
                .filter_map(|wallet| wallet.balance)
                .collect();
            if held.is_empty() {
                continue;
            }
            let total = held.into_iter().sum();
            assets.push(AssetBalance {
                asset: asset_name(&row.asset),
                total,
                // What is free of one asset is not told: margin is shared.
                available: total,
            });
        }
        let mut balances = Balances {
            assets,
            ..Balances::default()
        };
        if found.contains_key("margin") {
            let margin: Margin = private::data(&found, "margin")?;
            balances.equity = margin.portfolio_value;
            balances.available = margin.available_margin;
            balances.currency = Some("USD".to_string());
        }
        Ok(balances)
    }

    async fn contract_positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        let only = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        let ask = Ask {
            channel: "positions",
            params: json!({ "asset_class": "derivatives", "with_margin": true }),
            optional: false,
        };
        let found = private::snapshot(&self.api, vec![ask]).await?;
        let holdings: Holdings = private::data(&found, "positions")?;
        let updated_us = crate::num::rfc3339_us(&holdings.time);
        let mut positions = Vec::new();
        for row in holdings.futures {
            let size = row
                .size
                .ok_or_else(|| invalid("a position without a size"))?;
            if size.is_zero() {
                continue;
            }
            let instrument = pair_of(&book, &row.tradeable)
                .ok_or_else(|| invalid(format!("a position in an unknown {}", row.tradeable)))?;
            if only
                .as_ref()
                .is_some_and(|only| only.symbol != instrument.symbol)
            {
                continue;
            }
            positions.push(Position {
                symbol: instrument.symbol.clone(),
                side: match size.is_sign_negative() {
                    true => PositionSide::Short,
                    false => PositionSide::Long,
                },
                quantity: size.abs(),
                entry_price: row.entry_price,
                mark_price: row.mark_price,
                liquidation_price: wire::set(row.liquidation_threshold),
                leverage: row.max_fixed_leverage.or(row.effective_leverage),
                margin_mode: Some(match row.max_fixed_leverage {
                    Some(_) => MarginMode::Isolated,
                    None => MarginMode::Cross,
                }),
                margin: row.initial_margin,
                unrealized_pnl: row.pnl,
                hedged: false,
                updated_us,
            });
        }
        Ok(positions)
    }

    /// Leverage is a setting of the private connection. No number means cross.
    async fn set_preference(&self, symbol: &str, leverage: Option<u32>) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        self.keyed()?;
        self.orders.ready().await?;
        let params = |token: String| {
            json!({
                "asset_class": "derivatives",
                "leverage_mode": {
                    "symbol": instrument.native,
                    "max_leverage": leverage,
                },
                "token": token,
            })
        };
        match self
            .orders
            .call::<_, serde_json::Value>("set_preference", params)
            .await
        {
            Some(answer) => answer.map(drop),
            None => Err(crate::orders::not_open()),
        }
    }
}

#[async_trait]
impl Exchange for KrakenTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.config().market_type
    }

    fn capabilities(&self) -> Capabilities {
        match self.swap() {
            true => SWAP,
            false => SPOT,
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
            time_in_force: match swap {
                true => &[TimeInForce::GTC, TimeInForce::IOC, TimeInForce::PostOnly],
                false => &[
                    TimeInForce::GTC,
                    TimeInForce::IOC,
                    TimeInForce::FOK,
                    TimeInForce::PostOnly,
                ],
            },
            trigger_by: &[TriggerBy::Last, TriggerBy::Index],
            spot_market_buy: MarketUnit::Either,
            spot_market_sell: MarketUnit::Base,
            // On spot the flag belongs to margin positions only.
            reduce_only: swap,
            position_side: false,
            attached_exits: false,
            client_id: Some(match swap {
                true => ClientIdRule::new(ClientIdFormat::Uuid, 36),
                false => ClientIdRule::new(ClientIdFormat::Dashed, 36),
            }),
            leverage: &[],
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let rows: Vec<(String, Box<RawValue>)> = match self.swap() {
            false => {
                let rows: ByPair = self.api.spot_public("AssetPairs", "assetVersion=1").await?;
                rows.into_iter().collect()
            }
            true => {
                let path = "/derivatives/api/v3/instruments";
                let found: Contracts = self.api.futures(path, "").await?;
                let rows = found.instruments.into_iter();
                rows.map(|row| (String::new(), row)).collect()
            }
        };
        let mut instruments = Vec::with_capacity(rows.len());
        for (name, row) in rows {
            let read = match self.swap() {
                false => pair_instrument(&name, &row),
                true => contract_instrument(&row),
            };
            match read {
                Ok(instrument) => instruments.extend(instrument),
                Err(error) => tracing::warn!("kraken: {name} is left out: {error}"),
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        let time = match self.swap() {
            false => {
                let time: ServerTime = self.api.spot_public("Time", "").await?;
                time.unixtime.checked_mul(1_000_000)
            }
            true => self.contract_ticker(CLOCK).await?.ts_us(),
        };
        time.ok_or_else(|| invalid("an answer without the time"))
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        if self.swap() {
            let answer = self.contract_ticker(&instrument.native).await?;
            return Ok(answer.ticker(instrument.symbol.clone()));
        }
        let query = format!("pair={}&assetVersion=1", percent_encode(&instrument.native));
        let answer: ByPair = self.api.spot_public("Ticker", &query).await?;
        let row = answer
            .values()
            .next()
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))?;
        let row: SpotTicker = wire::row(row)?;
        Ok(row.ticker(instrument.symbol.clone()))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        if self.swap() {
            let query = format!("symbol={}", instrument.native);
            let path = "/derivatives/api/v3/orderbook";
            let answer: ContractDepth = self.api.futures(path, &query).await?;
            return answer.book(instrument.symbol.clone(), depth);
        }
        let query = format!(
            "pair={}&count={}&assetVersion=1",
            percent_encode(&instrument.native),
            depth.clamp(1, 500)
        );
        let answer: ByPair = self.api.spot_public("Depth", &query).await?;
        let book = answer
            .values()
            .next()
            .ok_or_else(|| ExchangeError::symbol_not_found(NAME, &instrument.symbol))?;
        let book: SpotDepth = wire::row(book)?;
        book.book(instrument.symbol.clone(), depth)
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
        let mut trades = if self.swap() {
            let query = format!("symbol={}", instrument.native);
            let path = "/derivatives/api/v3/history";
            let answer: ContractTrades = self.api.futures(path, &query).await?;
            let rows = answer.history.iter();
            rows.map(|row| row.trade(&instrument.symbol))
                .collect::<ExchangeResult<Vec<_>>>()?
        } else {
            let query = format!(
                "pair={}&count={}&assetVersion=1",
                percent_encode(&instrument.native),
                limit.min(1_000)
            );
            let answer: ByPair = self.api.spot_public("Trades", &query).await?;
            let rows = pair_rows(&answer)?;
            rows.iter()
                .map(|row| spot_trade(&instrument.symbol, row))
                .collect::<ExchangeResult<Vec<_>>>()?
        };
        trades.sort_by_key(|trade| trade.ts_us);
        trades.drain(..trades.len().saturating_sub(limit as usize));
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding rate")?;
        let instrument = self.instrument(symbol).await?;
        let answer = self.contract_ticker(&instrument.native).await?;
        let rate = answer
            .ticker
            .relative_funding_rate
            .ok_or_else(|| invalid("a ticker without a funding rate"))?;
        let now = answer
            .ts_us()
            .ok_or_else(|| invalid("an answer without the time"))?;
        Ok(FundingRate {
            symbol: instrument.symbol.clone(),
            rate,
            // Funding is paid on the hour.
            funding_us: (now / HOUR_US + 1) * HOUR_US,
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
        let answer = self.contract_ticker(&instrument.native).await?;
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity: answer
                .ticker
                .open_interest
                .ok_or_else(|| invalid("a ticker without open interest"))?,
            value: None,
            ts_us: answer.ts_us(),
        })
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
        self.keyed()?;
        if self.swap() {
            return self.contract_balances().await;
        }
        let rows: std::collections::BTreeMap<String, BalanceRow> =
            self.api.spot_private(Mode::Read, "BalanceEx", &[]).await?;
        let assets = rows.into_iter().map(|(asset, row)| AssetBalance {
            asset: asset_name(&asset),
            total: row.balance,
            available: row.balance - row.hold_trade.unwrap_or_default(),
        });
        Ok(Balances {
            assets: assets.collect(),
            ..Balances::default()
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        self.keyed()?;
        self.contract_positions(symbol).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("leverage")?;
        if leverage == 0 {
            let message = "leverage starts at 1; cross margin is set_margin_mode";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        self.set_preference(symbol, Some(leverage)).await
    }

    /// Cross only: isolated margin is a fixed leverage, so `set_leverage` sets it.
    async fn set_margin_mode(&self, symbol: &str, mode: MarginMode) -> ExchangeResult<()> {
        self.contracts_only("margin mode")?;
        match mode {
            MarginMode::Cross => self.set_preference(symbol, None).await,
            // Not `Unsupported`: the call is there and takes cross margin.
            MarginMode::Isolated => Err(ExchangeError::invalid_order(
                NAME,
                "isolated margin is a fixed leverage: set_leverage isolates the market",
            )),
        }
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        Ok(PositionMode::OneWay)
    }

    /// Kraken has one-way positions only, so there is nothing to change.
    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("position mode")?;
        self.instrument(symbol).await?;
        match mode {
            PositionMode::OneWay => Ok(()),
            _ => Err(self.unsupported("hedge mode")),
        }
    }

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.keyed()?;
        self.orders.open().await
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let ack = self.sender().submit(order).await?;
        self.remember(order.client_id().to_owned(), Some(ack.order_id.clone()));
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
        let size = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        for (field, value) in [("size", size), ("price", price)] {
            if value.is_some_and(|value| value <= Decimal::ZERO) {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                return Err(ExchangeError::invalid_order(NAME, message));
            }
        }
        if size.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let id = &self.resolved(id);
        let changed = self.sender().amend(id, size, price).await?;
        // A change asked for by client id is answered with that id alone.
        let order_id = match (changed.result.order_id, id) {
            (None, OrderId::Client(client)) => Some(self.exchange_id(client).await),
            (order_id, _) => order_id,
        };
        let ack = EditAck::kept(NAME, id, order_id, changed.result.cl_ord_id)?;
        Ok(ack.at(changed.time_us))
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        self.instrument(symbol).await?;
        let id = &self.resolved(id);
        match self.sender().cancel(id).await {
            Err(error) if error.kind() == ErrorKind::OrderNotFound => {
                self.confirm_unknown(symbol, id, error).await
            }
            answer => answer,
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let Some(symbol) = symbol else {
            return self.sender().cancel_all().await;
        };
        // Kraken cancels all of an account or one order, so one by one.
        let mut failed = None;
        for order in self.open_orders(Some(symbol)).await? {
            let id = OrderId::Exchange(order.order_id);
            match self.sender().cancel(&id).await {
                Err(error) if error.kind() != ErrorKind::OrderNotFound => {
                    failed.get_or_insert(error);
                }
                _ => {}
            }
        }
        failed.map_or(Ok(()), Err)
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let id = &self.resolved(id);
        match self.swap() {
            true => self.contract_order(symbol, id).await,
            false => self.spot_order(symbol, id).await,
        }
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let only = match symbol {
            Some(symbol) => Some(self.instrument(symbol).await?),
            None => None,
        };
        let book = self.instruments().await?;
        self.keyed()?;
        let wanted = |order: &Order| only.as_ref().is_none_or(|only| only.symbol == order.symbol);
        let mut orders = Vec::new();
        if self.swap() {
            for row in self.contract_executions(false).await? {
                let order = row.order(&book)?;
                if wanted(&order) {
                    orders.push(order);
                }
            }
        } else {
            let open: Open = self.api.spot_private(Mode::Read, "OpenOrders", &[]).await?;
            for (id, raw) in open.open {
                let row: OrderRow = wire::row(&raw)?;
                let instrument = pair_of(&book, &row.descr.pair).ok_or_else(|| {
                    invalid(format!("an open order of an unknown {}", row.descr.pair))
                })?;
                let order = row.order(&id, instrument)?;
                if wanted(&order) {
                    orders.push(order);
                }
            }
        }
        orders.sort_by(|a, b| (a.created_us, &a.order_id).cmp(&(b.created_us, &b.order_id)));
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
        self.keyed()?;
        run_account_feed(Feed::new(self.clone()), buffer).await
    }
}
