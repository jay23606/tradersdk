//! What HTX sends, and the crate types read from it.

use std::collections::HashMap;
use std::sync::Arc;

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

use crate::config::NAME;

/// An answer with its content under `data`.
#[derive(Deserialize)]
pub(crate) struct Data<T> {
    pub data: T,
    #[serde(default, with = "num::ms_opt")]
    pub ts: Option<i64>,
}

/// An answer of the market data with its content under `tick`.
#[derive(Deserialize)]
pub(crate) struct Tick<T> {
    pub tick: T,
    #[serde(default, with = "num::ms_opt")]
    pub ts: Option<i64>,
}

/// A number that may come as a number or a string.
#[derive(Deserialize, Clone, Copy)]
pub(crate) struct Dec(#[serde(with = "num::dec")] pub Decimal);

/// The instruments a row is read with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
}

impl Names<'_> {
    pub fn find(&self, native: &str) -> Option<Arc<Instrument>> {
        self.book.find(NAME, native).ok()
    }

    /// The unified symbol. An instrument outside the list keeps the name HTX
    /// gives it.
    pub fn unified(&self, native: &str) -> String {
        self.find(native)
            .map_or_else(|| native.to_owned(), |found| found.symbol.clone())
    }

    /// A size HTX gives in contracts or, on spot, in coins.
    pub fn size(&self, native: &str, amount: Decimal) -> ExchangeResult<Decimal> {
        match self.find(native) {
            Some(found) => Ok(size(&found, amount)),
            // The size of a contract that is not listed is not known.
            None => Err(ExchangeError::invalid_response(
                NAME,
                format!("a row names {native}, which is not listed"),
            )),
        }
    }
}

/// Coins, or the quote currency on inverse contracts, from what HTX counts in.
pub(crate) fn size(instrument: &Instrument, amount: Decimal) -> Decimal {
    match instrument.market_type {
        MarketType::Spot => amount,
        MarketType::Swap => instrument.from_contracts(amount),
    }
}

/// HTX counts the buyer and the seller of every trade of a contract. Open
/// interest and the sizes of a book are counted once.
fn one_side(both: Decimal) -> Decimal {
    (both / Decimal::TWO).normalize()
}

fn step(places: u32) -> Decimal {
    Decimal::new(1, places.min(28))
}

/// A price or an amount that is not there is zero or nothing.
fn set(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SpotSymbol {
    #[serde(default)]
    pub state: String,
    symbol: String,
    base_currency: String,
    quote_currency: String,
    price_precision: u32,
    amount_precision: u32,
    value_precision: u32,
    #[serde(default, rename = "api-trading")]
    api_trading: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    min_order_amt: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    limit_order_min_order_amt: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    limit_order_max_order_amt: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    sell_market_max_order_amt: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_order_value: Option<Decimal>,
}

impl SpotSymbol {
    pub fn instrument(self) -> Instrument {
        let mut instrument =
            Instrument::spot(self.symbol, &self.base_currency, &self.quote_currency)
                .with_tick(step(self.price_precision))
                .with_sizes(
                    step(self.amount_precision),
                    self.limit_order_min_order_amt.or(self.min_order_amt),
                    self.limit_order_max_order_amt,
                );
        instrument.max_market_qty = set(self.sell_market_max_order_amt);
        instrument.quote_step = step(self.value_precision);
        instrument.min_notional = set(self.min_order_value);
        instrument.active =
            self.state == "online" && self.api_trading.as_deref() != Some("disabled");
        instrument
    }
}

/// A perpetual contract, USDT or coin margined.
#[derive(Deserialize)]
pub(crate) struct ContractRow {
    symbol: String,
    contract_code: String,
    #[serde(with = "num::dec")]
    contract_size: Decimal,
    #[serde(with = "num::dec")]
    price_tick: Decimal,
    #[serde(with = "num::int")]
    contract_status: i64,
    #[serde(default, with = "num::dec_opt")]
    min_order_volume: Option<Decimal>,
}

impl ContractRow {
    /// `quote` is the second part of the code. A contract quoted in USD is
    /// settled in its coin.
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let Some((base, quote)) = self.contract_code.split_once('-') else {
            return Err(ExchangeError::invalid_response(
                NAME,
                format!("contract code {:?}", self.contract_code),
            ));
        };
        debug_assert!(!self.symbol.is_empty());
        let settle = if quote == "USD" { base } else { quote };
        let (base, quote, settle) = (base.to_owned(), quote.to_owned(), settle.to_owned());
        let min = self.min_order_volume.unwrap_or(Decimal::ONE);
        let mut instrument = Instrument::perp(self.contract_code, &base, &quote, &settle)
            .with_contract_size(self.contract_size)
            .with_lots(Decimal::ONE, Some(min), None)
            .with_tick(self.price_tick);
        instrument.active = self.contract_status == 1;
        Ok(instrument)
    }
}

/// The last prices of an instrument and what was traded in 24 hours.
#[derive(Deserialize)]
pub(crate) struct TickerRow {
    #[serde(with = "num::dec")]
    close: Decimal,
    #[serde(default, with = "num::dec_opt")]
    open: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    high: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    low: Option<Decimal>,
    /// Traded coins.
    #[serde(default, with = "num::dec_opt")]
    amount: Option<Decimal>,
    /// Traded value on spot, traded contracts otherwise.
    #[serde(default, with = "num::dec_opt")]
    vol: Option<Decimal>,
    /// Traded value of a USDT margined contract.
    #[serde(default, with = "num::dec_opt")]
    trade_turnover: Option<Decimal>,
    #[serde(default)]
    bid: Option<(Dec, Dec)>,
    #[serde(default)]
    ask: Option<(Dec, Dec)>,
}

impl TickerRow {
    /// The open, high and low of a contract are left out. HTX sends those of the
    /// day that started at 16:00 UTC, not of 24 hours.
    pub fn ticker(self, instrument: &Instrument, ts_us: Option<i64>) -> Ticker {
        let spot = instrument.market_type == MarketType::Spot;
        let (volume_24h, turnover_24h) = match instrument.kind {
            _ if spot => (self.amount, self.vol),
            // Sizes of an inverse contract are in the quote currency.
            InstrumentKind::Inverse => {
                let value = self.vol.map(|vol| instrument.from_contracts(vol));
                (value.map(one_side), value.map(one_side))
            }
            _ => (self.amount.map(one_side), self.trade_turnover.map(one_side)),
        };
        Ticker {
            symbol: instrument.symbol.clone(),
            last: Some(self.close),
            bid: self.bid.map(|level| level.0 .0),
            ask: self.ask.map(|level| level.0 .0),
            high_24h: self.high.filter(|_| spot),
            low_24h: self.low.filter(|_| spot),
            open_24h: self.open.filter(|_| spot),
            volume_24h,
            turnover_24h,
            ts_us,
            ..Ticker::default()
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct DepthRow {
    #[serde(default)]
    bids: Vec<(Dec, Dec)>,
    #[serde(default)]
    asks: Vec<(Dec, Dec)>,
    #[serde(default)]
    version: Option<u64>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

impl DepthRow {
    pub fn book(self, instrument: &Instrument, depth: usize) -> OrderBook {
        let side = |levels: Vec<(Dec, Dec)>| {
            levels
                .into_iter()
                .take(depth)
                .map(|(price, amount)| BookLevel {
                    price: price.0,
                    quantity: size(instrument, amount.0),
                })
                .collect()
        };
        OrderBook {
            symbol: instrument.symbol.clone(),
            bids: side(self.bids),
            asks: side(self.asks),
            sequence: self.version,
            ts_us: self.ts,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct KlineRow {
    /// Open time.
    #[serde(with = "num::secs")]
    id: i64,
    #[serde(with = "num::dec")]
    open: Decimal,
    #[serde(with = "num::dec")]
    high: Decimal,
    #[serde(with = "num::dec")]
    low: Decimal,
    #[serde(with = "num::dec")]
    close: Decimal,
    #[serde(with = "num::dec")]
    amount: Decimal,
    #[serde(with = "num::dec")]
    vol: Decimal,
    #[serde(default, with = "num::dec_opt")]
    trade_turnover: Option<Decimal>,
}

impl KlineRow {
    pub fn candle(&self, instrument: &Instrument) -> Candle {
        let (volume, turnover) = match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => (self.amount, Some(self.vol)),
            (_, InstrumentKind::Inverse) => {
                let value = one_side(instrument.from_contracts(self.vol));
                (value, Some(value))
            }
            _ => (one_side(self.amount), self.trade_turnover.map(one_side)),
        };
        Candle {
            open_us: self.id,
            open: self.open,
            high: self.high,
            low: self.low,
            close: self.close,
            volume,
            turnover,
        }
    }
}

/// The mark price of a contract, as a candle.
#[derive(Deserialize)]
pub(crate) struct MarkRow {
    #[serde(with = "num::dec")]
    pub close: Decimal,
}

/// The index price of a contract.
#[derive(Deserialize)]
pub(crate) struct IndexRow {
    #[serde(with = "num::dec")]
    pub index_price: Decimal,
}

/// Trades of one moment.
#[derive(Deserialize)]
pub(crate) struct TradeBatch {
    pub data: Vec<TradeRow>,
}

#[derive(Deserialize)]
pub(crate) struct TradeRow {
    /// Id of a spot trade.
    #[serde(
        default,
        rename = "trade-id",
        alias = "tradeId",
        with = "num::text_opt"
    )]
    trade_id: Option<String>,
    /// Id of a contract trade. On spot it is too long to be read.
    #[serde(default)]
    id: Value,
    #[serde(with = "num::dec")]
    pub amount: Decimal,
    #[serde(with = "num::dec")]
    pub price: Decimal,
    pub direction: String,
    #[serde(with = "num::ms")]
    pub ts: i64,
}

impl TradeRow {
    pub fn id(&self) -> Option<String> {
        match &self.trade_id {
            Some(id) => Some(id.clone()),
            None => match &self.id {
                Value::Number(number) if number.is_u64() => Some(number.to_string()),
                Value::String(text) => Some(text.clone()),
                _ => None,
            },
        }
    }

    /// HTX sends some trades of contracts with the direction `cancel`, which its
    /// reference does not explain. Nobody can tell who the taker was.
    pub fn has_no_side(&self) -> bool {
        self.direction == "cancel"
    }

    pub fn trade(&self, instrument: &Instrument) -> ExchangeResult<PublicTrade> {
        let amount = match instrument.market_type {
            MarketType::Spot => self.amount,
            MarketType::Swap => one_side(self.amount),
        };
        Ok(PublicTrade {
            id: self.id(),
            symbol: instrument.symbol.clone(),
            price: self.price,
            quantity: size(instrument, amount),
            side: side(&self.direction)?,
            ts_us: self.ts,
        })
    }
}

pub(crate) fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        _ => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown side {text:?}"),
        )),
    }
}

/// The funding of a contract, current or past.
#[derive(Deserialize)]
pub(crate) struct FundingRow {
    #[serde(default, with = "num::dec_opt")]
    pub funding_rate: Option<Decimal>,
    #[serde(with = "num::ms")]
    pub funding_time: i64,
    #[serde(default, with = "num::ms_opt")]
    pub next_funding_time: Option<i64>,
}

#[derive(Deserialize)]
pub(crate) struct OpenInterestRow {
    /// Coins.
    #[serde(default, with = "num::dec_opt")]
    pub amount: Option<Decimal>,
    /// Contracts.
    #[serde(default, with = "num::dec_opt")]
    pub volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub value: Option<Decimal>,
}

#[derive(Deserialize)]
pub(crate) struct OpenInterestHistory {
    pub tick: Vec<OpenInterestPoint>,
}

#[derive(Deserialize)]
pub(crate) struct OpenInterestPoint {
    /// Coins or contracts, as asked.
    #[serde(with = "num::dec")]
    pub volume: Decimal,
    #[serde(default, with = "num::dec_opt")]
    pub value: Option<Decimal>,
    #[serde(with = "num::ms")]
    pub ts: i64,
}

#[derive(Deserialize)]
pub(crate) struct SpotAccount {
    #[serde(with = "num::text")]
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
}

#[derive(Deserialize)]
pub(crate) struct SpotWallet {
    pub list: Vec<SpotFunds>,
}

#[derive(Deserialize)]
pub(crate) struct SpotFunds {
    currency: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(with = "num::dec")]
    balance: Decimal,
}

impl SpotWallet {
    /// HTX lists each coin once for each state of the money. Loans and the
    /// interest on them are debts and are left out.
    pub fn balances(self) -> Balances {
        let mut assets: Vec<AssetBalance> = Vec::new();
        for funds in self.list {
            let free = match funds.kind.as_str() {
                "trade" => funds.balance,
                "frozen" | "lock" => Decimal::ZERO,
                _ => continue,
            };
            let asset = funds.currency.to_uppercase();
            match assets.iter_mut().find(|known| known.asset == asset) {
                Some(known) => {
                    known.total += funds.balance;
                    known.available += free;
                }
                None => assets.push(AssetBalance {
                    asset,
                    total: funds.balance,
                    available: free,
                }),
            }
        }
        assets.retain(|balance| !balance.total.is_zero());
        Balances {
            assets,
            ..Balances::default()
        }
    }
}

/// The unified account that USDT margined contracts share.
#[derive(Deserialize)]
pub(crate) struct LinearAccount {
    #[serde(default, with = "num::dec_opt")]
    pub equity: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub available_margin: Option<Decimal>,
    pub details: Vec<LinearFunds>,
}

#[derive(Deserialize)]
pub(crate) struct LinearFunds {
    currency: String,
    #[serde(with = "num::dec")]
    equity: Decimal,
    #[serde(with = "num::dec")]
    available: Decimal,
}

impl LinearFunds {
    pub fn balance(self) -> Option<AssetBalance> {
        (!self.equity.is_zero()).then(|| AssetBalance {
            asset: self.currency.to_uppercase(),
            total: self.equity,
            available: self.available,
        })
    }
}

/// The margin account of one coin margined contract.
#[derive(Deserialize)]
pub(crate) struct InverseAccount {
    symbol: String,
    #[serde(with = "num::dec")]
    margin_balance: Decimal,
    #[serde(with = "num::dec")]
    margin_available: Decimal,
    #[serde(default, with = "num::int_opt")]
    pub lever_rate: Option<i64>,
}

impl InverseAccount {
    pub fn balance(self) -> Option<AssetBalance> {
        (!self.margin_balance.is_zero()).then(|| AssetBalance {
            asset: self.symbol.to_uppercase(),
            total: self.margin_balance,
            available: self.margin_available,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct LinearPosition {
    contract_code: String,
    position_side: String,
    #[serde(default)]
    direction: String,
    #[serde(with = "num::dec")]
    volume: Decimal,
    #[serde(default, with = "num::dec_opt")]
    open_avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidation_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    lever_rate: Option<Decimal>,
    #[serde(default)]
    margin_mode: String,
    #[serde(default, with = "num::dec_opt")]
    margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    initial_margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    profit_unreal: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

impl LinearPosition {
    /// `None` for a position that is empty.
    pub fn position(self, names: Names) -> ExchangeResult<Option<Position>> {
        if self.volume.is_zero() {
            return Ok(None);
        }
        // With one position per contract HTX names it "both".
        let (side, hedged) = match self.position_side.as_str() {
            "long" => (PositionSide::Long, true),
            "short" => (PositionSide::Short, true),
            _ => match side(&self.direction)? {
                OrderSide::Buy => (PositionSide::Long, false),
                OrderSide::Sell => (PositionSide::Short, false),
            },
        };
        Ok(Some(Position {
            symbol: names.unified(&self.contract_code),
            side,
            quantity: names.size(&self.contract_code, self.volume.abs())?,
            entry_price: set(self.open_avg_price),
            mark_price: set(self.mark_price),
            liquidation_price: set(self.liquidation_price),
            leverage: self.lever_rate,
            margin_mode: margin_mode(&self.margin_mode),
            margin: set(self.margin).or(set(self.initial_margin)),
            unrealized_pnl: self.profit_unreal,
            hedged,
            updated_us: self.updated_time,
        }))
    }
}

fn margin_mode(text: &str) -> Option<MarginMode> {
    match text {
        "cross" => Some(MarginMode::Cross),
        "isolated" => Some(MarginMode::Isolated),
        _ => None,
    }
}

#[derive(Deserialize)]
pub(crate) struct InversePosition {
    contract_code: String,
    direction: String,
    #[serde(with = "num::dec")]
    volume: Decimal,
    #[serde(default, with = "num::dec_opt")]
    cost_open: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liq_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    lever_rate: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    position_margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    profit_unreal: Option<Decimal>,
}

impl InversePosition {
    pub fn position(self, names: Names) -> ExchangeResult<Option<Position>> {
        if self.volume.is_zero() {
            return Ok(None);
        }
        Ok(Some(Position {
            symbol: names.unified(&self.contract_code),
            side: match side(&self.direction)? {
                OrderSide::Buy => PositionSide::Long,
                OrderSide::Sell => PositionSide::Short,
            },
            quantity: names.size(&self.contract_code, self.volume)?,
            entry_price: set(self.cost_open),
            mark_price: None,
            liquidation_price: set(self.liq_px),
            leverage: self.lever_rate,
            // Each coin margined contract has a margin account of its own.
            margin_mode: Some(MarginMode::Isolated),
            margin: set(self.position_margin),
            unrealized_pnl: self.profit_unreal,
            hedged: true,
            updated_us: None,
        }))
    }
}

/// The state of an order, which HTX writes as a number or as a word.
pub(crate) fn status(raw: &str, filled: Decimal) -> OrderStatus {
    match raw {
        "1" | "2" | "3" | "new" | "submitted" | "created" => OrderStatus::New,
        "4" | "partial_filled" | "partially_filled" | "partial-filled" => {
            OrderStatus::PartiallyFilled
        }
        // Cancelled after a part was filled.
        "5" | "7" | "partially_canceled" | "partial-canceled" | "canceled" => {
            OrderStatus::Cancelled
        }
        "6" | "filled" => OrderStatus::Filled,
        "10" | "rejected" => OrderStatus::Rejected,
        // Being cancelled, so still on the book.
        "11" | "canceling" if filled.is_zero() => OrderStatus::New,
        "11" | "canceling" => OrderStatus::PartiallyFilled,
        _ => OrderStatus::Unknown,
    }
}

/// A fee HTX writes as a change of the balance: negative when paid.
fn fee_of(change: Option<Decimal>, asset: Option<String>) -> Option<Fee> {
    let amount = -set(change)?;
    Some(Fee {
        amount,
        asset: asset.filter(|asset| !asset.is_empty())?.to_uppercase(),
    })
}

/// An order of a contract, from either kind, from a list or a WebSocket.
#[derive(Deserialize)]
pub(crate) struct ContractOrder {
    contract_code: String,
    #[serde(default, alias = "order_id_str", with = "num::text_opt")]
    order_id_str: Option<String>,
    #[serde(default, with = "num::text_opt")]
    order_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    /// USDT margined contracts name the side so.
    #[serde(default)]
    side: Option<String>,
    /// Coin margined contracts name it so.
    #[serde(default)]
    direction: Option<String>,
    #[serde(default)]
    offset: Option<String>,
    #[serde(default, rename = "type", with = "num::text_opt")]
    kind: Option<String>,
    #[serde(default, with = "num::text_opt")]
    order_price_type: Option<String>,
    #[serde(default, with = "num::text_opt")]
    state: Option<String>,
    #[serde(default, with = "num::text_opt")]
    status: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trade_volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trade_avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default, alias = "fee_asset", with = "num::text_opt")]
    fee_currency: Option<String>,
    #[serde(default, with = "num::text_opt")]
    time_in_force: Option<String>,
    #[serde(default, with = "num::text_opt")]
    reduce_only: Option<String>,
    #[serde(
        default,
        alias = "created_at",
        alias = "create_date",
        with = "num::ms_opt"
    )]
    created_time: Option<i64>,
    #[serde(
        default,
        alias = "update_time",
        alias = "canceled_at",
        with = "num::ms_opt"
    )]
    updated_time: Option<i64>,
}

impl ContractOrder {
    pub fn order(&self, names: Names) -> ExchangeResult<Order> {
        let code = &self.contract_code;
        let Some(order_id) = self.order_id_str.clone().or_else(|| self.order_id.clone()) else {
            return Err(ExchangeError::invalid_response(NAME, "an order has no id"));
        };
        let side = side(
            self.side
                .as_deref()
                .or(self.direction.as_deref())
                .unwrap_or_default(),
        )?;
        let raw = self
            .state
            .as_deref()
            .or(self.status.as_deref())
            .unwrap_or_default();
        let filled = self.trade_volume.unwrap_or_default();
        let mut order = Order::new(
            order_id,
            names.unified(code),
            side,
            status(raw, filled),
            raw,
        );
        order.client_order_id = self.client_order_id.clone().filter(|id| id != "0");
        // `type` on one kind, `order_price_type` on the other.
        let how = self
            .order_price_type
            .as_deref()
            .or(self.kind.as_deref())
            .unwrap_or_default();
        let (order_type, time_in_force) = match how {
            "market" => (Some(OrderType::Market), None),
            "limit" => (Some(OrderType::Limit), Some(TimeInForce::GTC)),
            "post_only" => (Some(OrderType::Limit), Some(TimeInForce::PostOnly)),
            "ioc" => (Some(OrderType::Limit), Some(TimeInForce::IOC)),
            "fok" => (Some(OrderType::Limit), Some(TimeInForce::FOK)),
            "opponent" | "opponent_ioc" | "lightning" | "lightning_ioc" => {
                (Some(OrderType::Market), None)
            }
            other if other.starts_with("optimal_") => (Some(OrderType::Market), None),
            _ => (None, None),
        };
        order.order_type = order_type;
        order.time_in_force = match self.time_in_force.as_deref() {
            _ if order_type == Some(OrderType::Market) => None,
            _ if time_in_force == Some(TimeInForce::PostOnly) => time_in_force,
            Some("ioc") => Some(TimeInForce::IOC),
            Some("fok") => Some(TimeInForce::FOK),
            Some("gtc") => Some(TimeInForce::GTC),
            _ => time_in_force,
        };
        order.price = set(self.price).filter(|_| order_type != Some(OrderType::Market));
        order.quantity = self
            .volume
            .map(|volume| names.size(code, volume))
            .transpose()?;
        order.filled = names.size(code, filled)?;
        order.avg_price = set(self.trade_avg_price);
        order.fee = fee_of(self.fee, self.fee_currency.clone());
        order.reduce_only = matches!(self.reduce_only.as_deref(), Some("true" | "1"))
            || self.offset.as_deref() == Some("close");
        order.created_us = self.created_time;
        order.updated_us = self.updated_time.or(self.created_time);
        Ok(order)
    }
}

/// An execution of a contract order.
#[derive(Deserialize)]
pub(crate) struct ContractFill {
    #[serde(default)]
    pub contract_code: String,
    #[serde(default, with = "num::text_opt")]
    trade_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    match_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    order_id_str: Option<String>,
    #[serde(default, with = "num::text_opt")]
    order_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    direction: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    trade_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trade_volume: Option<Decimal>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    trade_fee: Option<Decimal>,
    #[serde(default, alias = "fee_asset", with = "num::text_opt")]
    fee_currency: Option<String>,
    #[serde(
        default,
        alias = "created_at",
        alias = "create_date",
        with = "num::ms_opt"
    )]
    created_time: Option<i64>,
}

impl ContractFill {
    fn is_maker(&self) -> Option<bool> {
        self.role
            .as_deref()
            .map(|role| role.eq_ignore_ascii_case("maker"))
    }

    /// Coin margined fills write a paid fee as a negative change. USDT margined
    /// fills write it as a positive amount, unlike their own orders.
    fn fee(&self) -> Option<Fee> {
        let written = self.trade_fee?;
        let change = if self.contract_code.ends_with("-USD") {
            written
        } else if self.is_maker() == Some(false) {
            // A taker is never paid a rebate.
            -written.abs()
        } else {
            -written
        };
        fee_of(Some(change), self.fee_currency.clone())
    }

    pub fn fill(&self, names: Names) -> ExchangeResult<Fill> {
        let missing =
            |what: &str| ExchangeError::invalid_response(NAME, format!("a fill has no {what}"));
        let code = &self.contract_code;
        let side = self.side.as_deref().or(self.direction.as_deref());
        Ok(Fill {
            fill_id: self
                .trade_id
                .clone()
                .or_else(|| self.match_id.clone())
                .ok_or_else(|| missing("id"))?,
            order_id: self
                .order_id_str
                .clone()
                .or_else(|| self.order_id.clone())
                .ok_or_else(|| missing("order id"))?,
            client_order_id: self.client_order_id.clone().filter(|id| id != "0"),
            symbol: names.unified(code),
            side: crate::wire::side(side.unwrap_or_default())?,
            price: self.trade_price.ok_or_else(|| missing("price"))?,
            quantity: names.size(code, self.trade_volume.ok_or_else(|| missing("size"))?)?,
            fee: self.fee(),
            is_maker: self.is_maker(),
            ts_us: self.created_time.ok_or_else(|| missing("time"))?,
        })
    }
}

/// A spot order as the lists give it.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SpotOrder {
    #[serde(with = "num::text")]
    pub id: String,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    symbol: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default, with = "num::dec_opt")]
    amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    stop_price: Option<Decimal>,
    state: String,
    /// The lists of open orders say `filled`, the others `field`.
    #[serde(default, alias = "field-amount", with = "num::dec_opt")]
    filled_amount: Option<Decimal>,
    #[serde(default, alias = "field-cash-amount", with = "num::dec_opt")]
    filled_cash_amount: Option<Decimal>,
    #[serde(default, alias = "field-fees", with = "num::dec_opt")]
    filled_fees: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    created_at: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    finished_at: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    canceled_at: Option<i64>,
}

/// Side, type and time in force from a name such as `buy-limit-maker`.
pub(crate) fn spot_kind(
    name: &str,
) -> ExchangeResult<(OrderSide, Option<OrderType>, Option<TimeInForce>)> {
    let (first, rest) = name.split_once('-').unwrap_or((name, ""));
    let (order_type, time_in_force) = match rest {
        "market" => (Some(OrderType::Market), None),
        "limit" => (Some(OrderType::Limit), Some(TimeInForce::GTC)),
        "ioc" => (Some(OrderType::Limit), Some(TimeInForce::IOC)),
        "limit-maker" => (Some(OrderType::Limit), Some(TimeInForce::PostOnly)),
        "limit-fok" => (Some(OrderType::Limit), Some(TimeInForce::FOK)),
        // The name does not say whether it takes a profit or stops a loss.
        _ => (None, None),
    };
    Ok((side(first)?, order_type, time_in_force))
}

/// The coin a spot fee is paid in: the one that was received.
fn received(instrument: Option<&Instrument>, side: OrderSide) -> Option<String> {
    instrument.map(|instrument| match side {
        OrderSide::Buy => instrument.base.clone(),
        OrderSide::Sell => instrument.quote.clone(),
    })
}

impl SpotOrder {
    pub fn order(&self, names: Names) -> ExchangeResult<Order> {
        let (side, order_type, time_in_force) = spot_kind(&self.kind)?;
        let filled = self.filled_amount.unwrap_or_default();
        let mut order = Order::new(
            &self.id,
            names.unified(&self.symbol),
            side,
            status(&self.state, filled),
            &self.state,
        );
        order.client_order_id = self.client_order_id.clone();
        order.order_type = order_type;
        order.time_in_force = time_in_force;
        let market = order_type == Some(OrderType::Market);
        order.price = set(self.price).filter(|_| !market);
        order.trigger_price = set(self.stop_price);
        // A market buy is sized by the value to spend.
        match market && side == OrderSide::Buy {
            true => order.quote_quantity = self.amount,
            false => order.quantity = self.amount,
        }
        order.filled = filled;
        order.avg_price = set(self.filled_cash_amount)
            .filter(|_| !filled.is_zero())
            .map(|cash| (cash / filled).normalize());
        let found = names.find(&self.symbol);
        order.fee = set(self.filled_fees).and_then(|amount| {
            Some(Fee {
                amount,
                asset: received(found.as_deref(), side)?,
            })
        });
        order.created_us = self.created_at;
        order.updated_us = self.finished_at.or(self.canceled_at).or(self.created_at);
        Ok(order)
    }
}

/// An execution of a spot order.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SpotFill {
    #[serde(with = "num::text")]
    trade_id: String,
    #[serde(with = "num::text")]
    order_id: String,
    symbol: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    filled_amount: Decimal,
    #[serde(default, with = "num::dec_opt")]
    filled_fees: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    fee_currency: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(with = "num::ms")]
    created_at: i64,
}

impl SpotFill {
    pub fn fill(&self, names: Names) -> ExchangeResult<Fill> {
        let (side, _, _) = spot_kind(&self.kind)?;
        Ok(Fill {
            fill_id: self.trade_id.clone(),
            order_id: self.order_id.clone(),
            client_order_id: None,
            symbol: names.unified(&self.symbol),
            side,
            price: self.price,
            quantity: self.filled_amount,
            fee: set(self.filled_fees).and_then(|amount| {
                Some(Fee {
                    amount,
                    asset: self
                        .fee_currency
                        .as_deref()
                        .filter(|coin| !coin.is_empty())?
                        .to_uppercase(),
                })
            }),
            is_maker: self.role.as_deref().map(|role| role == "maker"),
            ts_us: self.created_at,
        })
    }
}

/// An order as the private stream of spot tells it.
pub(crate) fn spot_push(
    data: &Value,
    names: Names,
    bought: &mut HashMap<String, Decimal>,
) -> ExchangeResult<AccountEvent> {
    let push: SpotPush = serde_json::from_value(data.clone())
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("order push: {error}")))?;
    let client_id = push.client_order_id.clone().filter(|id| !id.is_empty());
    // A trigger order that never became an order has no id of HTX.
    let order_id = push
        .order_id
        .clone()
        .or_else(|| client_id.clone())
        .ok_or_else(|| ExchangeError::invalid_response(NAME, "an order push has no id"))?;
    let side = match (&push.kind, &push.order_side) {
        (Some(kind), _) => spot_kind(kind)?.0,
        (None, Some(text)) => side(text)?,
        (None, None) => {
            return Err(ExchangeError::invalid_response(
                NAME,
                "an order push has no side",
            ))
        }
    };
    let (order_type, time_in_force) = match &push.kind {
        Some(kind) => {
            let (_, order_type, time_in_force) = spot_kind(kind)?;
            (order_type, time_in_force)
        }
        None => (None, None),
    };
    let market_buy = order_type == Some(OrderType::Market) && side == OrderSide::Buy;
    let done = push.exec_amt.unwrap_or_default();
    let filled = if market_buy {
        let coins = bought.entry(order_id.clone()).or_default();
        *coins += push.trade_volume.unwrap_or_default();
        *coins
    } else {
        done
    };
    let status = status(&push.order_status, filled);
    if status.is_final() {
        bought.remove(&order_id);
    }
    let mut order = Order::new(
        &order_id,
        names.unified(&push.symbol),
        side,
        status,
        &push.order_status,
    );
    order.client_order_id = client_id;
    order.order_type = order_type;
    order.time_in_force = time_in_force;
    order.price = set(push.order_price).filter(|_| order_type != Some(OrderType::Market));
    if market_buy {
        order.quote_quantity = set(push.order_value);
    } else {
        order.quantity = set(push.order_size);
    }
    order.filled = filled;
    // The money spent over the coins got, when both are of this order whole.
    order.avg_price = (market_buy && !filled.is_zero() && !done.is_zero())
        .then(|| (done / filled).round_dp(12).normalize());
    order.created_us = push.order_create_time;
    order.updated_us = push
        .last_act_time
        .or(push.trade_time)
        .or(push.order_create_time);
    Ok(AccountEvent::Order(order))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpotPush {
    symbol: String,
    order_status: String,
    #[serde(default, with = "num::text_opt")]
    order_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    order_side: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    order_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    order_size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    order_value: Option<Decimal>,
    /// Done since the order was placed. Money on a market buy.
    #[serde(default, with = "num::dec_opt")]
    exec_amt: Option<Decimal>,
    /// Coins of the trade this message is about.
    #[serde(default, with = "num::dec_opt")]
    trade_volume: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    order_create_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    last_act_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    trade_time: Option<i64>,
}

/// An execution as the private stream of spot tells it, fee included.
pub(crate) fn spot_clearing(data: &Value, names: Names) -> ExchangeResult<AccountEvent> {
    let row: Clearing = serde_json::from_value(data.clone())
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("fill push: {error}")))?;
    Ok(AccountEvent::Fill(Fill {
        fill_id: row.trade_id,
        order_id: row.order_id,
        client_order_id: row.client_order_id.filter(|id| !id.is_empty()),
        symbol: names.unified(&row.symbol),
        side: side(&row.order_side)?,
        price: row.trade_price,
        quantity: row.trade_volume,
        fee: set(row.transact_fee).and_then(|amount| {
            Some(Fee {
                amount,
                asset: row
                    .fee_currency
                    .filter(|coin| !coin.is_empty())?
                    .to_uppercase(),
            })
        }),
        is_maker: row.aggressor.map(|aggressor| !aggressor),
        ts_us: row.trade_time,
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Clearing {
    symbol: String,
    order_side: String,
    #[serde(with = "num::text")]
    trade_id: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(with = "num::dec")]
    trade_price: Decimal,
    #[serde(with = "num::dec")]
    trade_volume: Decimal,
    #[serde(default, with = "num::dec_opt")]
    transact_fee: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    fee_currency: Option<String>,
    #[serde(default)]
    aggressor: Option<bool>,
    #[serde(with = "num::ms")]
    trade_time: i64,
}
