//! BingX's JSON and how it becomes the unified types.

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{
    AssetBalance, BookLevel, Candle, ExchangeError, ExchangeResult, Fee, Fill, FundingRate,
    Instrument, InstrumentBook, InstrumentKind, MarginMode, MarketType, Order, OrderBook,
    OrderSide, OrderStatus, OrderType, Position, PositionMode, PositionSide, PublicTrade, Ticker,
    TimeInForce,
};
use tradersdk_core::num;

use crate::config::NAME;

pub(crate) fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, what.to_string())
}

/// What a row's native symbol means.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
}

impl Names<'_> {
    pub fn find(&self, native: &str) -> ExchangeResult<std::sync::Arc<Instrument>> {
        self.book.find(NAME, native)
    }
}

fn nonzero(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

fn sizes(instrument: &Instrument, contracts: Decimal) -> Decimal {
    instrument.from_contracts(contracts)
}

pub(crate) fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text.to_ascii_uppercase().as_str() {
        "BUY" => Ok(OrderSide::Buy),
        "SELL" => Ok(OrderSide::Sell),
        _ => Err(unreadable(format!("unknown side {text:?}"))),
    }
}

/// Every spelling the REST calls and the streams use. Anything else is unknown.
pub(crate) fn status(text: &str) -> OrderStatus {
    match text.to_ascii_uppercase().as_str() {
        "NEW" | "PENDING" => OrderStatus::New,
        "PARTIALLY_FILLED" | "PARTIALLYFILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" | "CANCELLED" => OrderStatus::Cancelled,
        "EXPIRED" => OrderStatus::Expired,
        "FAILED" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

pub(crate) fn order_type(text: &str) -> Option<OrderType> {
    Some(match text.to_ascii_uppercase().as_str() {
        "MARKET" => OrderType::Market,
        "LIMIT" => OrderType::Limit,
        "STOP_MARKET" | "TAKE_STOP_MARKET" | "TRIGGER_MARKET" => OrderType::StopMarket,
        "STOP" | "TAKE_STOP_LIMIT" | "TRIGGER_LIMIT" => OrderType::StopLimit,
        "TAKE_PROFIT_MARKET" => OrderType::TakeProfitMarket,
        "TAKE_PROFIT" => OrderType::TakeProfitLimit,
        "TRAILING_STOP_MARKET" => OrderType::TrailingStop,
        _ => return None,
    })
}

fn time_in_force(text: &str) -> Option<TimeInForce> {
    Some(match text.to_ascii_uppercase().as_str() {
        "GTC" => TimeInForce::GTC,
        "IOC" => TimeInForce::IOC,
        "FOK" => TimeInForce::FOK,
        "POSTONLY" => TimeInForce::PostOnly,
        _ => return None,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    #[serde(with = "num::ms")]
    pub server_time: i64,
}

fn step(precision: u32) -> Decimal {
    Decimal::new(1, precision)
}

/// A USDT or USDC margined perpetual. Its sizes are already in the base asset.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SwapListed {
    pub symbol: String,
    quantity_precision: u32,
    price_precision: u32,
    #[serde(default, with = "num::dec_opt")]
    trade_min_quantity: Option<Decimal>,
    #[serde(default, rename = "tradeMinUSDT", with = "num::dec_opt")]
    trade_min_usdt: Option<Decimal>,
    currency: String,
    #[serde(with = "num::int")]
    status: i64,
    #[serde(default, with = "num::text_opt")]
    api_state_open: Option<String>,
}

impl SwapListed {
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let (base, quote) = pair(&self.symbol)?;
        let mut instrument = Instrument::perp(&self.symbol, base, quote, &self.currency)
            .with_sizes(
                step(self.quantity_precision),
                nonzero(self.trade_min_quantity),
                None,
            )
            .with_tick(step(self.price_precision));
        instrument.min_notional = nonzero(self.trade_min_usdt);
        instrument.active = self.status == 1 && self.api_state_open.as_deref() != Some("false");
        Ok(instrument)
    }
}

fn pair(symbol: &str) -> ExchangeResult<(&str, &str)> {
    symbol
        .split_once('-')
        .filter(|(base, quote)| !base.is_empty() && !quote.is_empty())
        .ok_or_else(|| unreadable(format!("unexpected symbol {symbol:?}")))
}

/// A coin margined perpetual. BingX counts it in contracts of so many dollars.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoinListed {
    pub symbol: String,
    price_precision: u32,
    #[serde(with = "num::dec")]
    min_tick_size: Decimal,
    #[serde(default, with = "num::dec_opt")]
    min_qty: Option<Decimal>,
    #[serde(with = "num::int")]
    status: i64,
}

impl CoinListed {
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let (base, quote) = pair(&self.symbol)?;
        // `minTickSize` is, despite its name, the dollar value of one contract.
        let mut instrument = Instrument::perp(&self.symbol, base, quote, base)
            .with_contract_size(self.min_tick_size)
            .with_lots(Decimal::ONE, nonzero(self.min_qty), None)
            .with_tick(step(self.price_precision));
        instrument.active = self.status == 1;
        Ok(instrument)
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotSymbols {
    pub symbols: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotListed {
    pub symbol: String,
    #[serde(default, with = "num::dec_opt")]
    min_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_notional: Option<Decimal>,
    #[serde(with = "num::int")]
    status: i64,
    #[serde(with = "num::dec")]
    tick_size: Decimal,
    #[serde(with = "num::dec")]
    step_size: Decimal,
    api_state_sell: Option<bool>,
    api_state_buy: Option<bool>,
}

impl SpotListed {
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let (base, quote) = pair(&self.symbol)?;
        let mut instrument = Instrument::spot(&self.symbol, base, quote)
            .with_sizes(self.step_size, nonzero(self.min_qty), None)
            .with_tick(self.tick_size);
        instrument.min_notional = nonzero(self.min_notional);
        instrument.active = self.status == 1
            && self.api_state_buy != Some(false)
            && self.api_state_sell != Some(false);
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TickerRow {
    #[serde(default, with = "num::dec_opt")]
    last_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bid_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    high_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    low_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    open_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quote_volume: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    close_time: Option<i64>,
}

impl TickerRow {
    pub fn ticker(self, instrument: &Instrument, ts_us: Option<i64>) -> Ticker {
        let inverse = instrument.kind == InstrumentKind::Inverse;
        Ticker {
            symbol: instrument.symbol.clone(),
            last: nonzero(self.last_price),
            bid: nonzero(self.bid_price),
            ask: nonzero(self.ask_price),
            mark: None,
            index: None,
            high_24h: nonzero(self.high_price),
            low_24h: nonzero(self.low_price),
            open_24h: nonzero(self.open_price),
            // For coin margined contracts `volume` counts contracts.
            volume_24h: self.volume.map(|volume| match inverse {
                true => sizes(instrument, volume),
                false => volume,
            }),
            // A coin contract states its value in coins. Its size is already
            // dollars, which is the quote currency.
            turnover_24h: match inverse {
                true => self.volume.map(|volume| sizes(instrument, volume)),
                false => self.quote_volume,
            },
            ts_us: self.close_time.or(ts_us),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] pub Decimal,
    #[serde(with = "num::dec")] pub Decimal,
);

#[derive(Deserialize)]
pub(crate) struct Depth {
    bids: Vec<Level>,
    asks: Vec<Level>,
    #[serde(default, rename = "T", with = "num::ms_opt")]
    swap_time: Option<i64>,
    #[serde(default, rename = "ts", with = "num::ms_opt")]
    spot_time: Option<i64>,
    #[serde(default, rename = "lastUpdateId", with = "num::int_opt")]
    last_update_id: Option<i64>,
}

impl Depth {
    /// Best first on both sides: the spot book lists its asks worst first.
    pub fn book(self, instrument: &Instrument, depth: u32) -> OrderBook {
        let levels = |side: Vec<Level>| -> Vec<BookLevel> {
            side.into_iter()
                .map(|Level(price, quantity)| BookLevel {
                    price,
                    quantity: sizes(instrument, quantity),
                })
                .collect()
        };
        let (mut bids, mut asks) = (levels(self.bids), levels(self.asks));
        bids.sort_by_key(|level| std::cmp::Reverse(level.price));
        asks.sort_by_key(|level| level.price);
        bids.truncate(depth as usize);
        asks.truncate(depth as usize);
        OrderBook {
            symbol: instrument.symbol.clone(),
            bids,
            asks,
            sequence: self.last_update_id.and_then(|id| u64::try_from(id).ok()),
            ts_us: self.swap_time.or(self.spot_time),
        }
    }
}

/// Contract candles are objects, spot candles are arrays.
#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum CandleRow {
    Named {
        #[serde(with = "num::ms")]
        time: i64,
        #[serde(with = "num::dec")]
        open: Decimal,
        #[serde(with = "num::dec")]
        high: Decimal,
        #[serde(with = "num::dec")]
        low: Decimal,
        #[serde(with = "num::dec")]
        close: Decimal,
        #[serde(with = "num::dec")]
        volume: Decimal,
    },
    Spot(
        #[serde(with = "num::ms")] i64,
        #[serde(with = "num::dec")] Decimal,
        #[serde(with = "num::dec")] Decimal,
        #[serde(with = "num::dec")] Decimal,
        #[serde(with = "num::dec")] Decimal,
        #[serde(with = "num::dec")] Decimal,
        serde::de::IgnoredAny,
        #[serde(with = "num::dec")] Decimal,
    ),
}

impl CandleRow {
    pub fn candle(self, instrument: &Instrument) -> Candle {
        match self {
            Self::Named {
                time,
                open,
                high,
                low,
                close,
                volume,
            } => Candle {
                open_us: time,
                open,
                high,
                low,
                close,
                volume: sizes(instrument, volume),
                turnover: None,
            },
            Self::Spot(open_us, open, high, low, close, volume, _, turnover) => Candle {
                open_us,
                open,
                high,
                low,
                close,
                volume,
                turnover: Some(turnover),
            },
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TradeRow {
    #[serde(default, with = "num::text_opt")]
    id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    fill_id: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    qty: Decimal,
    #[serde(with = "num::ms")]
    time: i64,
    #[serde(alias = "isBuyerMaker")]
    buyer_maker: bool,
}

impl TradeRow {
    pub fn trade(self, instrument: &Instrument) -> PublicTrade {
        PublicTrade {
            id: self.fill_id.or(self.id),
            symbol: instrument.symbol.clone(),
            price: self.price,
            quantity: self.qty,
            side: match self.buyer_maker {
                true => OrderSide::Sell,
                false => OrderSide::Buy,
            },
            ts_us: self.time,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Premium {
    #[serde(default, with = "num::dec_opt")]
    pub mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    last_funding_rate: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    next_funding_time: Option<i64>,
    #[serde(default, with = "num::int_opt")]
    funding_interval_hours: Option<i64>,
}

impl Premium {
    pub fn funding(self, symbol: &str) -> ExchangeResult<FundingRate> {
        let (Some(rate), Some(funding_us)) = (self.last_funding_rate, self.next_funding_time)
        else {
            return Err(unreadable(format!("no funding rate for {symbol}")));
        };
        Ok(FundingRate {
            symbol: symbol.to_owned(),
            rate,
            funding_us,
            interval_us: self
                .funding_interval_hours
                .map(|hours| hours * 3_600_000_000),
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    #[serde(with = "num::dec")]
    pub funding_rate: Decimal,
    #[serde(with = "num::ms")]
    pub funding_time: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Interest {
    /// USDT for linear contracts, coins for coin margined ones.
    #[serde(with = "num::dec")]
    pub open_interest: Decimal,
    #[serde(default, rename = "time", with = "num::ms_opt")]
    pub ts_us: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WalletRow {
    pub asset: String,
    #[serde(with = "num::dec")]
    pub balance: Decimal,
    #[serde(default, with = "num::dec_opt")]
    pub equity: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub available_margin: Option<Decimal>,
}

impl From<&WalletRow> for AssetBalance {
    fn from(row: &WalletRow) -> Self {
        Self {
            asset: row.asset.clone(),
            total: row.balance,
            available: row.available_margin.unwrap_or(Decimal::ZERO),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotWallet {
    pub balances: Vec<SpotCoin>,
}

#[derive(Deserialize)]
pub(crate) struct SpotCoin {
    asset: String,
    #[serde(with = "num::dec")]
    free: Decimal,
    #[serde(default, with = "num::dec_opt")]
    locked: Option<Decimal>,
}

impl From<SpotCoin> for AssetBalance {
    fn from(coin: SpotCoin) -> Self {
        Self {
            asset: coin.asset,
            total: coin.free + coin.locked.unwrap_or_default(),
            available: coin.free,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    pub symbol: String,
    position_side: String,
    #[serde(with = "num::dec")]
    position_amt: Decimal,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidation_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    isolated: Option<bool>,
    #[serde(default, with = "num::dec_opt")]
    initial_margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    unrealized_profit: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    update_time: Option<i64>,
}

/// The side of a position BingX reports as `LONG`, `SHORT` or `BOTH` with a sign.
pub(crate) fn position_side(text: &str, amount: Decimal) -> ExchangeResult<PositionSide> {
    match text.to_ascii_uppercase().as_str() {
        "LONG" => Ok(PositionSide::Long),
        "SHORT" => Ok(PositionSide::Short),
        "BOTH" if amount.is_sign_negative() => Ok(PositionSide::Short),
        "BOTH" => Ok(PositionSide::Long),
        _ => Err(unreadable(format!("unknown position side {text:?}"))),
    }
}

impl PositionRow {
    pub fn position(self, names: Names, mode: PositionMode) -> ExchangeResult<Option<Position>> {
        if self.position_amt.is_zero() {
            return Ok(None);
        }
        let instrument = names.find(&self.symbol)?;
        Ok(Some(Position {
            symbol: instrument.symbol.clone(),
            side: position_side(&self.position_side, self.position_amt)?,
            quantity: sizes(&instrument, self.position_amt.abs()),
            entry_price: nonzero(self.avg_price),
            mark_price: nonzero(self.mark_price),
            liquidation_price: nonzero(self.liquidation_price),
            leverage: self.leverage,
            margin_mode: self.isolated.map(|isolated| match isolated {
                true => MarginMode::Isolated,
                false => MarginMode::Cross,
            }),
            margin: self.initial_margin.or(self.margin),
            unrealized_pnl: self.unrealized_profit,
            hedged: mode == PositionMode::Hedge,
            updated_us: self.update_time,
        }))
    }
}

/// An order as the contract, coin margined and spot calls write it.
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct OrderRow {
    pub symbol: Option<String>,
    #[serde(with = "num::text_opt")]
    order_id: Option<String>,
    #[serde(rename = "orderID", with = "num::text_opt")]
    order_id_text: Option<String>,
    #[serde(with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(rename = "clientOrderID", with = "num::text_opt")]
    client_order_id_upper: Option<String>,
    pub side: Option<String>,
    #[serde(rename = "type", with = "num::text_opt")]
    kind: Option<String>,
    #[serde(with = "num::text_opt")]
    status: Option<String>,
    #[serde(with = "num::dec_opt")]
    orig_qty: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    quantity: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    executed_qty: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    cummulative_quote_qty: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    orig_quote_order_qty: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    stop_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    commission: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(with = "num::text_opt")]
    fee_asset: Option<String>,
    #[serde(with = "num::ms_opt")]
    time: Option<i64>,
    #[serde(with = "num::ms_opt")]
    update_time: Option<i64>,
    #[serde(with = "num::ms_opt")]
    transact_time: Option<i64>,
    reduce_only: Option<Value>,
    #[serde(with = "num::text_opt")]
    time_in_force: Option<String>,
}

impl OrderRow {
    pub fn id(&self) -> Option<String> {
        // `orderID` is the string form of an id too long for some JSON readers.
        self.order_id_text
            .clone()
            .or_else(|| self.order_id.clone())
            .filter(|id| id != "0")
    }

    pub fn client_id(&self) -> Option<String> {
        self.client_order_id
            .clone()
            .or_else(|| self.client_order_id_upper.clone())
    }

    pub fn status(&self) -> (OrderStatus, String) {
        let raw = self.status.clone().unwrap_or_default();
        (status(&raw), raw)
    }

    pub fn filled(&self, instrument: &Instrument) -> Option<Decimal> {
        self.executed_qty.map(|qty| sizes(instrument, qty))
    }

    pub fn average(&self) -> Option<Decimal> {
        nonzero(self.avg_price).or_else(|| {
            let (paid, filled) = (self.cummulative_quote_qty?, self.executed_qty?);
            nonzero(paid.checked_div(filled)).map(|price| price.round_dp(12).normalize())
        })
    }

    pub fn time_us(&self) -> Option<i64> {
        self.update_time.or(self.transact_time).or(self.time)
    }

    /// `asked` is the symbol of a call whose rows may leave it out.
    pub fn order(self, names: Names, asked: Option<&Instrument>) -> ExchangeResult<Order> {
        let found;
        let instrument = match (self.symbol.as_deref(), asked) {
            (Some(native), _) if !native.is_empty() => {
                found = names.find(native)?;
                &*found
            }
            (_, Some(asked)) => asked,
            _ => return Err(unreadable("an order without a symbol")),
        };
        let id = self
            .id()
            .ok_or_else(|| unreadable("an order without an id"))?;
        let side = side(self.side.as_deref().unwrap_or_default())?;
        let (status, raw) = self.status();
        let filled = self.filled(instrument);
        let average = self.average();
        let spot = instrument.market_type == MarketType::Spot;
        let mut order = Order::new(id, instrument.symbol.clone(), side, status, raw);
        order.client_order_id = self.client_id();
        order.order_type = self.kind.as_deref().and_then(order_type);
        order.price = nonzero(self.price);
        order.trigger_price = nonzero(self.stop_price);
        order.quantity = nonzero(self.orig_qty.or(self.quantity)).map(|q| sizes(instrument, q));
        order.quote_quantity = nonzero(self.orig_quote_order_qty);
        if let Some(filled) = filled {
            order.filled = filled;
        }
        order.avg_price = average;
        // BingX writes a paid fee as a negative number.
        order.fee = match spot {
            true => nonzero(self.fee)
                .zip(self.fee_asset)
                .map(|(fee, asset)| Fee {
                    amount: -fee,
                    asset,
                }),
            false => nonzero(self.commission)
                .zip(instrument.settle.clone())
                .map(|(fee, asset)| Fee {
                    amount: -fee,
                    asset,
                }),
        };
        order.time_in_force = self.time_in_force.as_deref().and_then(time_in_force);
        order.reduce_only = self
            .reduce_only
            .map(|v| v == true || v == "true")
            .unwrap_or(false);
        order.created_us = self.time.or(self.transact_time);
        order.updated_us = self.update_time;
        Ok(order)
    }
}

/// A fill from the contract, coin margined and spot calls.
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct FillRow {
    pub symbol: Option<String>,
    #[serde(with = "num::text_opt")]
    trade_id: Option<String>,
    #[serde(with = "num::text_opt")]
    id: Option<String>,
    #[serde(with = "num::text_opt")]
    order_id: Option<String>,
    #[serde(with = "num::text_opt")]
    client_order_id: Option<String>,
    side: Option<String>,
    is_buyer: Option<bool>,
    #[serde(with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    trade_price: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    volume: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    qty: Option<Decimal>,
    #[serde(with = "num::dec_opt")]
    commission: Option<Decimal>,
    #[serde(with = "num::text_opt")]
    currency: Option<String>,
    #[serde(with = "num::text_opt")]
    commission_asset: Option<String>,
    filled_time: Option<Value>,
    filled_tm: Option<Value>,
    #[serde(with = "num::ms_opt")]
    trade_time: Option<i64>,
    #[serde(with = "num::ms_opt")]
    time: Option<i64>,
    is_maker: Option<bool>,
    maker: Option<bool>,
}

impl FillRow {
    pub fn fill(self, names: Names, asked: Option<&Instrument>) -> ExchangeResult<Fill> {
        let found;
        let instrument = match (self.symbol.as_deref(), asked) {
            (Some(native), _) if !native.is_empty() => {
                found = names.find(native)?;
                &*found
            }
            (_, Some(asked)) => asked,
            _ => return Err(unreadable("a fill without a symbol")),
        };
        let order_id = self
            .order_id
            .ok_or_else(|| unreadable("a fill without an order id"))?;
        let ts_us = self
            .trade_time
            .or(self.time)
            .or_else(|| self.filled_time.as_ref().and_then(moment_us))
            .or_else(|| self.filled_tm.as_ref().and_then(moment_us))
            .ok_or_else(|| unreadable("a fill without a time"))?;
        let price = self
            .price
            .or(self.trade_price)
            .ok_or_else(|| unreadable("a fill without a price"))?;
        let amount = self
            .volume
            .or(self.qty)
            .ok_or_else(|| unreadable("a fill without a size"))?;
        let side = match (self.side.as_deref(), self.is_buyer) {
            (Some(text), _) => side(text)?,
            (None, Some(true)) => OrderSide::Buy,
            (None, Some(false)) => OrderSide::Sell,
            (None, None) => return Err(unreadable("a fill without a side")),
        };
        let asset = self
            .commission_asset
            .or(self.currency)
            .or_else(|| instrument.settle.clone());
        Ok(Fill {
            // Contract fills carry no id of their own.
            fill_id: self
                .trade_id
                .or(self.id)
                .unwrap_or_else(|| format!("{order_id}-{ts_us}-{amount}-{price}")),
            order_id,
            client_order_id: self.client_order_id,
            symbol: instrument.symbol.clone(),
            side,
            price,
            quantity: sizes(instrument, amount),
            fee: self.commission.zip(asset).map(|(fee, asset)| Fee {
                amount: -fee,
                asset,
            }),
            is_maker: self.is_maker.or(self.maker),
            ts_us,
        })
    }
}

/// Milliseconds as a number or text, or an ISO 8601 date such as
/// `2023-07-04T20:56:01.000+0800`.
pub(crate) fn moment_us(value: &Value) -> Option<i64> {
    if let Some(ms) = value.as_i64() {
        return ms.checked_mul(1_000);
    }
    let text = value.as_str()?;
    if let Ok(ms) = text.parse::<i64>() {
        return ms.checked_mul(1_000);
    }
    let (date, rest) = text.split_once('T')?;
    let zone_at = rest.find(['Z', '+', '-'])?;
    let (clock, zone) = rest.split_at(zone_at);
    let mut date = date.split('-').map(str::parse::<i64>);
    let (year, month, day) = (date.next()?.ok()?, date.next()?.ok()?, date.next()?.ok()?);
    let (clock, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    let mut clock = clock.split(':').map(str::parse::<i64>);
    let (hour, minute, second) = (
        clock.next()?.ok()?,
        clock.next()?.ok()?,
        clock.next()?.ok()?,
    );
    let micros: i64 = format!("{fraction:0<6}").get(..6)?.parse().ok()?;
    let offset = match zone {
        "Z" => 0,
        _ => {
            let digits: String = zone[1..].chars().filter(char::is_ascii_digit).collect();
            let hours: i64 = digits.get(..2)?.parse().ok()?;
            let minutes: i64 = digits
                .get(2..)
                .filter(|m| !m.is_empty())
                .unwrap_or("0")
                .parse()
                .ok()?;
            let seconds = hours * 3600 + minutes * 60;
            match zone.starts_with('-') {
                true => -seconds,
                false => seconds,
            }
        }
    };
    // Days since 1970-01-01 in the proleptic Gregorian calendar.
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second - offset;
    Some(seconds * 1_000_000 + micros)
}
