//! What Bybit sends, and how it reads in the common types.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::de::IgnoredAny;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{
    AssetBalance, Balances, BookLevel, Candle, ExchangeError, ExchangeResult, Fee, Fill,
    FundingRate, Instrument, InstrumentBook, MarketType, OpenInterest, Order, OrderBook, OrderSide,
    OrderStatus, OrderType, Position, PositionSide, PublicTrade, Ticker, TimeInForce,
};
use tradersdk_core::num;

use crate::config::NAME;

/// The part of an answer that says whether it is one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Head {
    pub ret_code: i64,
    #[serde(default)]
    pub ret_msg: String,
}

#[derive(Deserialize)]
pub(crate) struct Body<T> {
    pub result: T,
    #[serde(default, with = "num::ms_opt")]
    pub time: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Page<T> {
    pub list: Vec<T>,
    pub next_page_cursor: Option<String>,
}

/// The instruments a row is read with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    /// The unified symbol. An instrument outside the list, such as a dated
    /// future, keeps the name Bybit gives it.
    fn unified(&self, native: &str) -> String {
        self.book
            .find(NAME, native)
            .map_or_else(|_| native.to_owned(), |found| found.symbol.clone())
    }

    /// The coin a contract is settled in.
    fn settle(&self, native: &str) -> Option<String> {
        self.book.find(NAME, native).ok()?.settle.clone()
    }
}

fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "Buy" => Ok(OrderSide::Buy),
        "Sell" => Ok(OrderSide::Sell),
        _ => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown side {text:?}"),
        )),
    }
}

/// Bybit writes a price that is not there as zero.
fn price(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|price| !price.is_zero())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    #[serde(with = "num::int")]
    pub time_nano: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Listed {
    symbol: String,
    contract_type: Option<String>,
    status: String,
    base_coin: String,
    quote_coin: String,
    settle_coin: Option<String>,
    leverage_filter: Option<LeverageFilter>,
    price_filter: PriceFilter,
    lot_size_filter: LotFilter,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LeverageFilter {
    #[serde(default, with = "num::dec_opt")]
    max_leverage: Option<Decimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PriceFilter {
    #[serde(with = "num::dec")]
    tick_size: Decimal,
}

/// The first five are of a contract, the others of a spot pair.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LotFilter {
    #[serde(default, with = "num::dec_opt")]
    qty_step: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_mkt_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_notional_value: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    base_precision: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quote_precision: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_order_amt: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_limit_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_market_order_qty: Option<Decimal>,
}

impl Listed {
    /// Whether this is a spot pair or a perpetual, not a dated future.
    pub fn is_covered(&self) -> bool {
        self.contract_type
            .as_deref()
            .is_none_or(|kind| kind == "LinearPerpetual")
    }

    pub fn instrument(self, market: MarketType) -> ExchangeResult<Instrument> {
        let lots = self.lot_size_filter;
        let missing = |field: &str| {
            ExchangeError::invalid_response(NAME, format!("{} has no {field}", self.symbol))
        };
        let (base, quote) = (&self.base_coin, &self.quote_coin);
        let mut instrument = match market {
            MarketType::Swap => {
                let settle = self.settle_coin.as_deref().unwrap_or(quote);
                let step = lots.qty_step.ok_or_else(|| missing("qtyStep"))?;
                Instrument::perp(&self.symbol, base, quote, settle).with_sizes(
                    step,
                    lots.min_order_qty,
                    lots.max_order_qty,
                )
            }
            // The smallest size of a pair is given by its value only.
            MarketType::Spot => {
                let step = lots
                    .base_precision
                    .ok_or_else(|| missing("basePrecision"))?;
                Instrument::spot(&self.symbol, base, quote).with_sizes(
                    step,
                    None,
                    lots.max_limit_order_qty,
                )
            }
        }
        .with_tick(self.price_filter.tick_size);
        instrument.max_market_qty = lots.max_mkt_order_qty.or(lots.max_market_order_qty);
        instrument.min_notional = lots.min_notional_value.or(lots.min_order_amt);
        if let Some(step) = lots.quote_precision {
            instrument.quote_step = step;
        }
        instrument.max_leverage = self
            .leverage_filter
            .and_then(|filter| filter.max_leverage?.to_u32());
        instrument.active = self.status == "Trading";
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TickerRow {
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
    high_price24h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    low_price24h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    prev_price24h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume24h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    turnover24h: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    funding_rate: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    next_funding_time: Option<i64>,
    #[serde(default, with = "num::int_opt")]
    funding_interval_hour: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    single_open_interest: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    single_open_interest_value: Option<Decimal>,
}

impl TickerRow {
    pub fn ticker(self, symbol: String, ts_us: Option<i64>) -> Ticker {
        Ticker {
            symbol,
            last: price(self.last_price),
            bid: price(self.bid1_price),
            ask: price(self.ask1_price),
            mark: price(self.mark_price),
            index: price(self.index_price),
            high_24h: price(self.high_price24h),
            low_24h: price(self.low_price24h),
            open_24h: price(self.prev_price24h),
            volume_24h: self.volume24h,
            turnover_24h: self.turnover24h,
            ts_us,
        }
    }

    pub fn funding(self, symbol: String) -> ExchangeResult<FundingRate> {
        let (Some(rate), Some(funding_us)) = (self.funding_rate, self.next_funding_time) else {
            return Err(ExchangeError::invalid_response(
                NAME,
                format!("no funding rate for {symbol}"),
            ));
        };
        Ok(FundingRate {
            symbol,
            rate,
            funding_us,
            interval_us: self
                .funding_interval_hour
                .map(|hours| hours * 3_600_000_000),
        })
    }

    pub fn open_interest(self, symbol: String, ts_us: Option<i64>) -> ExchangeResult<OpenInterest> {
        let Some(quantity) = self.single_open_interest else {
            return Err(ExchangeError::invalid_response(
                NAME,
                format!("no open interest for {symbol}"),
            ));
        };
        Ok(OpenInterest {
            symbol,
            quantity,
            value: self.single_open_interest_value,
            ts_us,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
);

#[derive(Deserialize)]
pub(crate) struct Depth {
    b: Vec<Level>,
    a: Vec<Level>,
    u: Option<u64>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

impl Depth {
    pub fn book(self, symbol: String) -> OrderBook {
        let levels = |side: Vec<Level>| {
            side.into_iter()
                .map(|Level(price, quantity)| BookLevel { price, quantity })
                .collect()
        };
        OrderBook {
            symbol,
            bids: levels(self.b),
            asks: levels(self.a),
            sequence: self.u,
            ts_us: self.ts,
        }
    }
}

/// Start, open, high, low, close, volume, turnover.
#[derive(Deserialize)]
pub(crate) struct CandleRow(
    #[serde(with = "num::ms")] i64,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec_opt")] Option<Decimal>,
);

impl From<CandleRow> for Candle {
    fn from(row: CandleRow) -> Self {
        let CandleRow(open_us, open, high, low, close, volume, turnover) = row;
        Self {
            open_us,
            open,
            high,
            low,
            close,
            volume,
            turnover,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TradeRow {
    #[serde(default, with = "num::text_opt")]
    exec_id: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    size: Decimal,
    side: String,
    #[serde(with = "num::ms")]
    time: i64,
}

impl TradeRow {
    pub fn trade(self, symbol: String) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: self.exec_id,
            symbol,
            price: self.price,
            quantity: self.size,
            side: side(&self.side)?,
            ts_us: self.time,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
    #[serde(with = "num::ms")]
    funding_rate_timestamp: i64,
}

impl FundingRow {
    pub fn rate(self, symbol: String) -> FundingRate {
        FundingRate {
            symbol,
            rate: self.funding_rate,
            funding_us: self.funding_rate_timestamp,
            interval_us: None,
        }
    }
}

/// `openInterest` counts the buyer and the seller of a contract, this one
/// counts the contract once, as other exchanges do.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InterestRow {
    #[serde(with = "num::dec")]
    single_open_interest: Decimal,
    #[serde(with = "num::ms")]
    pub timestamp: i64,
}

impl InterestRow {
    pub fn interest(self, symbol: String) -> OpenInterest {
        OpenInterest {
            symbol,
            quantity: self.single_open_interest,
            value: None,
            ts_us: Some(self.timestamp),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Wallet {
    #[serde(default, with = "num::dec_opt")]
    total_equity: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    total_available_balance: Option<Decimal>,
    coin: Vec<Coin>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Coin {
    coin: String,
    #[serde(with = "num::dec")]
    wallet_balance: Decimal,
    #[serde(default, with = "num::dec_opt")]
    locked: Option<Decimal>,
    #[serde(default, rename = "totalOrderIM", with = "num::dec_opt")]
    order_margin: Option<Decimal>,
    #[serde(default, rename = "totalPositionIM", with = "num::dec_opt")]
    position_margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bonus: Option<Decimal>,
}

impl From<Coin> for AssetBalance {
    fn from(coin: Coin) -> Self {
        let taken: Decimal = [
            coin.locked,
            coin.order_margin,
            coin.position_margin,
            coin.bonus,
        ]
        .into_iter()
        .flatten()
        .sum();
        Self {
            asset: coin.coin,
            total: coin.wallet_balance,
            available: (coin.wallet_balance - taken).max(Decimal::ZERO),
        }
    }
}

impl From<Wallet> for Balances {
    /// Bybit counts the whole account in dollars, and does not when the margin
    /// is isolated.
    fn from(wallet: Wallet) -> Self {
        Self {
            currency: wallet.total_equity.map(|_| "USD".to_owned()),
            equity: wallet.total_equity,
            available: wallet.total_available_balance,
            assets: wallet.coin.into_iter().map(AssetBalance::from).collect(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    /// 0 with one position per instrument, 1 the long and 2 the short one of a
    /// hedged account.
    pub position_idx: u8,
    symbol: String,
    side: String,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liq_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    #[serde(default, rename = "positionIM", with = "num::dec_opt")]
    margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    unrealised_pnl: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

impl PositionRow {
    /// `None` when nothing is open.
    pub fn position(self, names: Names) -> ExchangeResult<Option<Position>> {
        let Some(quantity) = self.size.filter(|size| !size.is_zero()) else {
            return Ok(None);
        };
        let side = match side(&self.side)? {
            OrderSide::Buy => PositionSide::Long,
            OrderSide::Sell => PositionSide::Short,
        };
        Ok(Some(Position {
            symbol: names.unified(&self.symbol),
            side,
            quantity,
            entry_price: price(self.avg_price),
            mark_price: price(self.mark_price),
            liquidation_price: price(self.liq_price),
            leverage: self.leverage,
            margin_mode: None,
            margin: self.margin,
            unrealized_pnl: self.unrealised_pnl,
            hedged: self.position_idx != 0,
            updated_us: self.updated_time,
        }))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountInfo {
    pub margin_mode: String,
}

/// The answer to a change of the margin mode.
#[derive(Deserialize)]
pub(crate) struct MarginChange {
    #[serde(default)]
    pub reasons: Vec<Reason>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Reason {
    #[serde(with = "num::text")]
    pub reason_code: String,
    pub reason_msg: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Created {
    pub order_id: String,
    pub order_link_id: Option<String>,
}

/// The orders that a request to cancel all of them was accepted for.
#[derive(Deserialize)]
pub(crate) struct Cancelled {
    #[serde(default)]
    pub list: Vec<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    pub order_id: String,
    #[serde(default, with = "num::text_opt")]
    order_link_id: Option<String>,
    symbol: String,
    side: String,
    order_type: String,
    #[serde(default, with = "num::text_opt")]
    stop_order_type: Option<String>,
    order_status: String,
    #[serde(default, with = "num::text_opt")]
    market_unit: Option<String>,
    #[serde(default, with = "num::text_opt")]
    time_in_force: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trigger_price: Option<Decimal>,
    #[serde(default, with = "num::int_opt")]
    trigger_direction: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cum_exec_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cum_exec_fee: Option<Decimal>,
    /// Fee by coin.
    #[serde(default)]
    cum_fee_detail: Value,
    reduce_only: Option<bool>,
    #[serde(default, with = "num::ms_opt")]
    created_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    updated_time: Option<i64>,
}

impl OrderRow {
    pub fn status(&self) -> OrderStatus {
        match self.order_status.as_str() {
            "New" | "Untriggered" | "Triggered" => OrderStatus::New,
            "PartiallyFilled" => OrderStatus::PartiallyFilled,
            "Filled" => OrderStatus::Filled,
            "Cancelled" | "PartiallyFilledCanceled" | "Deactivated" => OrderStatus::Cancelled,
            "Rejected" => OrderStatus::Rejected,
            _ => OrderStatus::Unknown,
        }
    }

    pub fn created_us(&self) -> Option<i64> {
        self.created_time
    }

    pub fn order(&self, names: Names) -> ExchangeResult<Order> {
        let side = side(&self.side)?;
        let symbol = names.unified(&self.symbol);
        let mut order = Order::new(
            &self.order_id,
            symbol,
            side,
            self.status(),
            &self.order_status,
        );
        let market = self.order_type == "Market";
        // A market buy is sized by value unless it says otherwise.
        let by_value = names.market == MarketType::Spot
            && market
            && match self.market_unit.as_deref() {
                Some(unit) => unit == "quoteCoin",
                None => side == OrderSide::Buy,
            };
        match by_value {
            true => order.quote_quantity = self.qty,
            false => order.quantity = self.qty,
        }
        order.client_order_id = self.order_link_id.clone();
        order.order_type = self.order_type(side);
        order.price = price(self.price).filter(|_| !market);
        order.trigger_price = price(self.trigger_price);
        order.filled = self.cum_exec_qty.unwrap_or_default();
        order.avg_price = price(self.avg_price);
        order.fee = self.fee(names);
        order.time_in_force = match self.time_in_force.as_deref() {
            Some("GTC") => Some(TimeInForce::GTC),
            Some("IOC") => Some(TimeInForce::IOC),
            Some("FOK") => Some(TimeInForce::FOK),
            Some("PostOnly") => Some(TimeInForce::PostOnly),
            _ => None,
        };
        order.reduce_only = self.reduce_only.unwrap_or(false);
        order.created_us = self.created_time;
        order.updated_us = self.updated_time;
        Ok(order)
    }

    /// `None` when Bybit does not say which kind it is.
    fn order_type(&self, side: OrderSide) -> Option<OrderType> {
        let limit = match self.order_type.as_str() {
            "Market" => false,
            "Limit" => true,
            _ => return None,
        };
        let stop = match self.stop_order_type.as_deref() {
            Some("StopLoss" | "PartialStopLoss") => true,
            Some("TakeProfit" | "PartialTakeProfit") => false,
            Some("TrailingStop") => return Some(OrderType::TrailingStop),
            // A stop follows the price: it buys when the price rises.
            Some("Stop") => match self.trigger_direction {
                Some(1) => side == OrderSide::Buy,
                Some(2) => side == OrderSide::Sell,
                _ => return None,
            },
            Some("tpslOrder" | "OcoOrder" | "BidirectionalTpslOrder") => return None,
            _ if limit => return Some(OrderType::Limit),
            _ => return Some(OrderType::Market),
        };
        Some(match (stop, limit) {
            (true, false) => OrderType::StopMarket,
            (true, true) => OrderType::StopLimit,
            (false, false) => OrderType::TakeProfitMarket,
            (false, true) => OrderType::TakeProfitLimit,
        })
    }

    /// `None` before the first fill, and when the fee was taken in several coins.
    fn fee(&self, names: Names) -> Option<Fee> {
        self.cum_exec_qty.filter(|filled| !filled.is_zero())?;
        if let Some(coins) = self.cum_fee_detail.as_object().filter(|it| !it.is_empty()) {
            let mut coins = coins.iter();
            let (asset, amount) = coins.next()?;
            if coins.next().is_some() {
                return None;
            }
            return Some(Fee {
                amount: num::parse_decimal(amount.as_str()?)?,
                asset: asset.clone(),
            });
        }
        Some(Fee {
            amount: self.cum_exec_fee?,
            asset: names.settle(&self.symbol)?,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow {
    exec_id: String,
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    order_link_id: Option<String>,
    symbol: String,
    side: String,
    exec_type: String,
    #[serde(with = "num::dec")]
    exec_price: Decimal,
    #[serde(with = "num::dec")]
    exec_qty: Decimal,
    #[serde(default, with = "num::dec_opt")]
    exec_fee: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    fee_currency: Option<String>,
    is_maker: Option<bool>,
    #[serde(with = "num::ms")]
    exec_time: i64,
}

impl FillRow {
    /// Whether contracts or coins changed hands. The list also has funding
    /// payments and the like.
    pub fn is_trade(&self) -> bool {
        matches!(
            self.exec_type.as_str(),
            "Trade" | "AdlTrade" | "BustTrade" | "BlockTrade" | "Delivery"
        )
    }

    pub fn fill(self, names: Names) -> ExchangeResult<Fill> {
        let asset = self.fee_currency.or_else(|| names.settle(&self.symbol));
        Ok(Fill {
            symbol: names.unified(&self.symbol),
            side: side(&self.side)?,
            fee: self
                .exec_fee
                .zip(asset)
                .map(|(amount, asset)| Fee { amount, asset }),
            fill_id: self.exec_id,
            order_id: self.order_id,
            client_order_id: self.order_link_id,
            price: self.exec_price,
            quantity: self.exec_qty,
            is_maker: self.is_maker,
            ts_us: self.exec_time,
        })
    }
}
