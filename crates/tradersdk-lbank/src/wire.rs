//! What LBank sends and what it means. Numbers arrive as JSON strings, times
//! in milliseconds, and an absent value as `""` or `"0"`.

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

use crate::config::NAME;

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
pub(crate) struct List<T> {
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    pub list: Vec<T>,
}

/// `null` where a list is empty.
fn or_empty<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Vec<T>, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// `0` means there is no price.
fn set(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

/// Finds the unified symbol of a native one.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a>(pub &'a InstrumentBook);

impl Names<'_> {
    /// An instrument that is not listed keeps the name of the exchange.
    pub fn unified(&self, native: &str) -> String {
        match self.0.find(NAME, native) {
            Ok(instrument) => instrument.symbol.clone(),
            Err(_) => native.to_owned(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Listed {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    #[serde(default, with = "num::dec_opt")]
    min_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_order_amount: Option<Decimal>,
    /// The step of the price, despite the name.
    #[serde(with = "num::dec")]
    price_precision: Decimal,
    /// The step of the size.
    #[serde(with = "num::dec")]
    quantity_precision: Decimal,
    status: String,
    #[serde(default, with = "num::int_opt")]
    state: Option<i64>,
}

impl Listed {
    pub fn instrument(self, market: MarketType) -> ExchangeResult<Instrument> {
        if self.price_precision <= Decimal::ZERO || self.quantity_precision <= Decimal::ZERO {
            let message = format!("{}: a step of zero", self.symbol);
            return Err(ExchangeError::invalid_response(NAME, message));
        }
        let base = self.base_coin.to_uppercase();
        let quote = self.quote_coin.to_uppercase();
        let instrument = match market {
            MarketType::Spot => Instrument::spot(&self.symbol, &base, &quote),
            MarketType::Swap => Instrument::perp(&self.symbol, &base, &quote, &quote),
        };
        let mut instrument = instrument
            .with_sizes(
                self.quantity_precision,
                self.min_order_qty,
                self.max_order_qty,
            )
            .with_tick(self.price_precision);
        instrument.min_notional = set(self.min_order_amount);
        if market == MarketType::Spot {
            // A market buy is sized in the quote currency.
            instrument.quote_step = self.price_precision.max(Decimal::new(1, 8));
        }
        // A delisting contract stays "online" with a state of 0.
        instrument.active = self.status == "online" && self.state != Some(0);
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TickerRow {
    pub symbol: String,
    #[serde(default, with = "num::dec_opt")]
    last_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bid1_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask1_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    index_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    highest_price24: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    lowest_price24: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    open_price24: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume24: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    turnover24: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    funding_rate: Option<Decimal>,
    #[serde(default, with = "num::int_opt")]
    funding_rate_interval: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    next_funding_rate_time: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    open_interest: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

impl TickerRow {
    pub fn ticker(self, symbol: String) -> Ticker {
        Ticker {
            symbol,
            last: set(self.last_price),
            bid: set(self.bid1_price),
            ask: set(self.ask1_price),
            mark: set(self.mark_price),
            index: set(self.index_price),
            high_24h: set(self.highest_price24),
            low_24h: set(self.lowest_price24),
            open_24h: set(self.open_price24),
            volume_24h: self.volume24,
            turnover_24h: self.turnover24,
            ts_us: self.ts,
        }
    }

    pub fn funding(&self, symbol: String) -> ExchangeResult<FundingRate> {
        let (Some(rate), Some(funding_us)) = (self.funding_rate, self.next_funding_rate_time)
        else {
            let message = format!("no funding rate for {symbol}");
            return Err(ExchangeError::invalid_response(NAME, message));
        };
        Ok(FundingRate {
            symbol,
            rate,
            funding_us,
            interval_us: self
                .funding_rate_interval
                .filter(|hours| *hours > 0)
                .map(|hours| hours * 3_600_000_000),
        })
    }

    /// The size is in base coins.
    pub fn open_interest(&self, symbol: String) -> ExchangeResult<OpenInterest> {
        let Some(quantity) = self.open_interest else {
            let message = format!("no open interest for {symbol}");
            return Err(ExchangeError::invalid_response(NAME, message));
        };
        Ok(OpenInterest {
            symbol,
            quantity,
            value: None,
            ts_us: self.ts,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct Level {
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    quantity: Decimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Depth {
    #[serde(with = "num::ms")]
    snapshot_time: i64,
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    bids: Vec<Level>,
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    asks: Vec<Level>,
}

impl Depth {
    pub fn book(self, symbol: String) -> OrderBook {
        let levels = |side: Vec<Level>| {
            side.into_iter()
                .map(|level| BookLevel {
                    price: level.price,
                    quantity: level.quantity,
                })
                .collect()
        };
        OrderBook {
            symbol,
            bids: levels(self.bids),
            asks: levels(self.asks),
            sequence: None,
            ts_us: Some(self.snapshot_time),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct KlineRow {
    #[serde(with = "num::ms")]
    timestamp: i64,
    #[serde(with = "num::dec")]
    open: Decimal,
    #[serde(with = "num::dec")]
    high: Decimal,
    #[serde(with = "num::dec")]
    low: Decimal,
    #[serde(with = "num::dec")]
    close: Decimal,
    #[serde(with = "num::dec")]
    qty: Decimal,
    #[serde(default, with = "num::dec_opt")]
    amount: Option<Decimal>,
}

impl From<KlineRow> for Candle {
    fn from(row: KlineRow) -> Self {
        Candle {
            open_us: row.timestamp,
            open: row.open,
            high: row.high,
            low: row.low,
            close: row.close,
            volume: row.qty,
            turnover: row.amount,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PublicTradeRow {
    /// Empty on spot.
    #[serde(default, with = "num::text_opt")]
    exec_id: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    size: Decimal,
    side: String,
    #[serde(with = "num::ms")]
    ts: i64,
}

impl PublicTradeRow {
    pub fn trade(self, symbol: String) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            side: side(&self.side)?,
            id: self.exec_id.filter(|id| !id.is_empty()),
            symbol,
            price: self.price,
            quantity: self.size,
            ts_us: self.ts,
        })
    }
}

pub(crate) fn side(word: &str) -> ExchangeResult<OrderSide> {
    match word.to_ascii_uppercase().as_str() {
        "BUY" => Ok(OrderSide::Buy),
        "SELL" => Ok(OrderSide::Sell),
        _ => {
            let message = format!("unknown side {word:?}");
            Err(ExchangeError::invalid_response(NAME, message))
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    #[serde(with = "num::dec")]
    capital_rate: Decimal,
    #[serde(with = "num::ms")]
    pub fd_rt_time: i64,
}

impl FundingRow {
    pub fn funding(self, symbol: String) -> FundingRate {
        FundingRate {
            symbol,
            rate: self.capital_rate,
            funding_us: self.fd_rt_time,
            interval_us: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Funding {
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    pub list: Vec<FundingRow>,
    #[serde(default, with = "num::int_opt")]
    pub total: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    #[serde(with = "num::ms")]
    pub server_time: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Wallets {
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    currency_wallet_list: Vec<CoinRow>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CoinRow {
    currency: String,
    #[serde(with = "num::dec")]
    wallet_balance: Decimal,
    #[serde(with = "num::dec")]
    available_balance: Decimal,
}

impl From<Wallets> for Balances {
    fn from(wallets: Wallets) -> Self {
        let assets = wallets.currency_wallet_list.into_iter();
        Balances {
            assets: assets
                .map(|coin| AssetBalance {
                    asset: coin.currency.to_uppercase(),
                    total: coin.wallet_balance,
                    available: coin.available_balance,
                })
                .collect(),
            equity: None,
            available: None,
            currency: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Positions {
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    pub perpetual_positions: Vec<PositionRow>,
    #[serde(default, with = "num::text_opt")]
    pub cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    pub symbol: String,
    pub side: String,
    #[serde(with = "num::dec")]
    pub qty: Decimal,
    /// 0 for one-way, 3 for hedge.
    #[serde(with = "num::int")]
    pub position_mode: i64,
    #[serde(default)]
    account_mode: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub take_profit: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub stop_loss: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    pub tp_trigger_by: Option<String>,
    #[serde(default, with = "num::text_opt")]
    pub sl_trigger_by: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    entry_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidation_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    position_im: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    position_upl: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

impl PositionRow {
    pub fn position_side(&self) -> ExchangeResult<PositionSide> {
        match self.side.to_ascii_uppercase().as_str() {
            "LONG" | "BUY" => Ok(PositionSide::Long),
            "SHORT" | "SELL" => Ok(PositionSide::Short),
            _ => {
                let message = format!("unknown position side {:?}", self.side);
                Err(ExchangeError::invalid_response(NAME, message))
            }
        }
    }

    /// `None` for the empty position that is listed to tell leverage and mode.
    pub fn position(self, names: Names) -> ExchangeResult<Option<Position>> {
        if self.qty.is_zero() {
            return Ok(None);
        }
        let side = self.position_side()?;
        let margin_mode = match self.account_mode.as_deref() {
            Some("CROSS") => Some(MarginMode::Cross),
            Some("ISOLATED") => Some(MarginMode::Isolated),
            _ => None,
        };
        Ok(Some(Position {
            symbol: names.unified(&self.symbol),
            side,
            quantity: self.qty.abs(),
            entry_price: set(self.entry_price),
            mark_price: set(self.mark_price),
            liquidation_price: set(self.liquidation_price),
            leverage: set(self.leverage),
            margin_mode,
            margin: self.position_im,
            unrealized_pnl: self.position_upl,
            hedged: self.position_mode == 3,
            updated_us: self.updated_time,
        }))
    }
}

/// An order, as the lists of open and past orders, the lookup of one order and
/// the private stream describe it. They differ in the names of some fields.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    order_link_id: Option<String>,
    symbol: String,
    side: String,
    #[serde(default, with = "num::text_opt")]
    order_type: Option<String>,
    #[serde(default, with = "num::text_opt")]
    business_order_type: Option<String>,
    #[serde(default)]
    stop_order_type: Value,
    order_status: Value,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    order_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trigger_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cum_exec_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    leaves_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    average_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    order_avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cum_exec_fee: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    settle_coin: Option<String>,
    #[serde(default, with = "num::text_opt")]
    time_in_force: Option<String>,
    #[serde(default)]
    reduce_only: Value,
    #[serde(default, with = "num::ms_opt")]
    created_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

/// The words of the lookup and the open orders and the numbers of the history.
fn status(word: &str) -> OrderStatus {
    match word {
        "NEW" | "UNTRIGGERED" | "TRIGGERED" => OrderStatus::New,
        "PARTIALLYFILLED" | "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" | "9" => OrderStatus::Filled,
        "CANCELED"
        | "CANCELLED"
        | "PARTIALLYFILLEDCANCELED"
        | "DEACTIVATED"
        | "7"
        | "10"
        | "11" => OrderStatus::Cancelled,
        "REJECTED" | "5" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

impl OrderRow {
    pub fn id(&self) -> &str {
        &self.order_id
    }

    pub fn created_us(&self) -> i64 {
        self.created_time.unwrap_or_default()
    }

    pub fn updated_us(&self) -> i64 {
        self.updated_time.unwrap_or_else(|| self.created_us())
    }

    fn order_type(&self) -> Option<OrderType> {
        let kind = self
            .order_type
            .as_deref()
            .unwrap_or_default()
            .to_uppercase();
        let business = self.business_order_type.as_deref().unwrap_or_default();
        let business = business.to_uppercase();
        let stop = match &self.stop_order_type {
            Value::Number(number) => number.to_string(),
            Value::String(text) => text.clone(),
            _ => String::new(),
        };
        let either = format!("{kind} {business}");
        let stop = stop.to_uppercase();
        let market = either.contains("MARKET");
        if !market && !either.contains("LIMIT") {
            return None;
        }
        let takes_profit = either.contains("TAKE_PROFIT")
            || stop.contains("TAKE_PROFIT")
            || matches!(stop.as_str(), "2" | "6");
        let stops = either.contains("STOP")
            || either.contains("PLAN")
            || stop.contains("STOP")
            || matches!(stop.as_str(), "1" | "3" | "7" | "8")
            || set(self.trigger_price).is_some();
        Some(match (takes_profit, stops, market) {
            (true, _, true) => OrderType::TakeProfitMarket,
            (true, _, false) => OrderType::TakeProfitLimit,
            (false, true, true) => OrderType::StopMarket,
            (false, true, false) => OrderType::StopLimit,
            (false, false, true) => OrderType::Market,
            (false, false, false) => OrderType::Limit,
        })
    }

    pub fn order(&self, names: Names, market: MarketType) -> ExchangeResult<Order> {
        let side = side(&self.side)?;
        let raw = match &self.order_status {
            Value::String(word) => word.clone(),
            other => other.to_string(),
        };
        let symbol = names.unified(&self.symbol);
        let mut order = Order::new(&self.order_id, symbol, side, status(&raw), &raw);
        order.client_order_id = self.order_link_id.clone().filter(|id| !id.is_empty());
        order.order_type = self.order_type();
        let limited = !matches!(
            order.order_type,
            Some(OrderType::Market | OrderType::StopMarket | OrderType::TakeProfitMarket)
        );
        order.price = set(self.price.or(self.order_price)).filter(|_| limited);
        order.trigger_price = set(self.trigger_price);
        // The size of a market buy on spot is the amount to spend.
        let spends = market == MarketType::Spot
            && side == OrderSide::Buy
            && order.order_type == Some(OrderType::Market);
        match spends {
            true => order.quote_quantity = set(self.order_qty),
            false => order.quantity = set(self.order_qty),
        }
        order.filled = match (self.cum_exec_qty, self.order_qty, self.leaves_qty) {
            (Some(filled), _, _) => filled,
            (None, Some(size), Some(left)) if !spends => (size - left).max(Decimal::ZERO),
            _ => Decimal::ZERO,
        };
        order.avg_price = set(self
            .avg_price
            .or(self.average_price)
            .or(self.order_avg_price));
        order.fee = match (set(self.cum_exec_fee), &self.settle_coin) {
            (Some(amount), Some(asset)) if !asset.is_empty() => Some(Fee {
                amount,
                asset: asset.to_uppercase(),
            }),
            _ => None,
        };
        order.time_in_force = match self.time_in_force.as_deref() {
            Some("GTC") => Some(TimeInForce::GTC),
            Some("IOC") => Some(TimeInForce::IOC),
            Some("FOK") => Some(TimeInForce::FOK),
            Some("GTX" | "PostOnly") => Some(TimeInForce::PostOnly),
            _ => None,
        };
        order.reduce_only = match &self.reduce_only {
            Value::Bool(flag) => *flag,
            Value::Number(number) => number.as_i64() == Some(1),
            Value::String(text) => text == "1" || text == "true",
            _ => false,
        };
        order.created_us = self.created_time;
        order.updated_us = self.updated_time;
        Ok(order)
    }
}

/// A page of orders. A lookup of one order answers with `item`, open orders
/// with `orders`, the history with `itemList`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Orders {
    #[serde(default)]
    pub item: Option<OrderRow>,
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    pub item_list: Vec<OrderRow>,
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    pub orders: Vec<OrderRow>,
    #[serde(default, with = "num::text_opt")]
    pub cursor: Option<String>,
}

/// One execution, from the trade history or the private stream. The stream
/// gives it no id.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExecutionRow {
    #[serde(default, with = "num::text_opt")]
    exec_id: Option<String>,
    order_id: String,
    symbol: String,
    side: String,
    #[serde(with = "num::dec")]
    exec_price: Decimal,
    #[serde(with = "num::dec")]
    exec_qty: Decimal,
    #[serde(default, with = "num::dec_opt")]
    exec_fee: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    settle_coin: Option<String>,
    #[serde(default, with = "num::text_opt")]
    liquidity_role: Option<String>,
    #[serde(with = "num::ms")]
    exec_time: i64,
}

impl ExecutionRow {
    /// The id LBank gave the execution, if it gave one.
    pub fn exec_id(&self) -> Option<String> {
        self.exec_id.clone().filter(|id| !id.is_empty())
    }

    pub fn time_us(&self) -> i64 {
        self.exec_time
    }

    /// The id of an execution that came without one: its order, time, price and
    /// size. The stream numbers equal ones.
    pub fn made_id(&self) -> Option<String> {
        match self.exec_id.as_deref() {
            Some(id) if !id.is_empty() => None,
            _ => Some(format!(
                "{}:{}:{}:{}",
                self.order_id,
                self.exec_time / 1_000,
                num::plain(self.exec_price),
                num::plain(self.exec_qty),
            )),
        }
    }

    pub fn fill(self, names: Names) -> ExchangeResult<Fill> {
        let fill_id = match self.made_id() {
            Some(id) => id,
            None => self.exec_id.clone().unwrap_or_default(),
        };
        Ok(Fill {
            fill_id,
            side: side(&self.side)?,
            symbol: names.unified(&self.symbol),
            order_id: self.order_id,
            client_order_id: None,
            price: self.exec_price,
            quantity: self.exec_qty,
            fee: match (self.exec_fee, self.settle_coin) {
                (Some(amount), Some(asset)) if !asset.is_empty() => Some(Fee {
                    amount,
                    asset: asset.to_uppercase(),
                }),
                _ => None,
            },
            is_maker: match self.liquidity_role.as_deref() {
                Some("maker") => Some(true),
                Some("taker") => Some(false),
                _ => None,
            },
            ts_us: self.exec_time,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Executions {
    #[serde(default = "Vec::new", deserialize_with = "or_empty")]
    pub list: Vec<ExecutionRow>,
    #[serde(default, with = "num::text_opt")]
    pub cursor: Option<String>,
}

/// The ids of an order that was placed, changed or cancelled.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Done {
    #[serde(default, with = "num::text_opt")]
    pub order_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    pub order_link_id: Option<String>,
}
