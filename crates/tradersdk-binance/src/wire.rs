//! What Binance sends, and how it reads in the common types.

use rust_decimal::Decimal;
use serde::de::IgnoredAny;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{
    AssetBalance, Balances, BookLevel, Candle, EditAck, ExchangeError, ExchangeResult, Fee, Fill,
    FundingRate, Instrument, InstrumentBook, MarginMode, MarketType, OpenInterest, Order, OrderAck,
    OrderBook, OrderId, OrderSide, OrderStatus, OrderType, Position, PositionSide, PublicTrade,
    Ticker, TimeInForce,
};
use tradersdk_core::num;

use crate::config::NAME;

/// Starts the id of a conditional order on a contract. Binance numbers those
/// apart from the other orders, so a bare number could mean two orders.
pub(crate) const ALGO: &str = "algo-";

/// The instruments a row is read with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    /// The unified symbol. An instrument outside the list, such as a dated
    /// future, keeps the name Binance gives it.
    fn unified(&self, native: &str) -> String {
        self.book
            .find(NAME, native)
            .map_or_else(|_| native.to_owned(), |found| found.symbol.clone())
    }
}

fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "BUY" => Ok(OrderSide::Buy),
        "SELL" => Ok(OrderSide::Sell),
        _ => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown side {text:?}"),
        )),
    }
}

/// Binance writes a price or a size that is not there as zero.
fn positive(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| *value > Decimal::ZERO)
}

fn order_type(market: MarketType, name: &str) -> Option<OrderType> {
    Some(match (name, market) {
        ("MARKET", _) => OrderType::Market,
        ("LIMIT" | "LIMIT_MAKER", _) => OrderType::Limit,
        ("STOP_MARKET" | "STOP_LOSS", _) => OrderType::StopMarket,
        ("STOP" | "STOP_LOSS_LIMIT", _) => OrderType::StopLimit,
        ("TAKE_PROFIT_MARKET", _) | ("TAKE_PROFIT", MarketType::Spot) => {
            OrderType::TakeProfitMarket
        }
        ("TAKE_PROFIT_LIMIT", _) | ("TAKE_PROFIT", MarketType::Swap) => OrderType::TakeProfitLimit,
        ("TRAILING_STOP_MARKET", _) => OrderType::TrailingStop,
        _ => return None,
    })
}

fn time_in_force(name: Option<&str>) -> Option<TimeInForce> {
    match name? {
        "GTC" => Some(TimeInForce::GTC),
        "IOC" => Some(TimeInForce::IOC),
        "FOK" => Some(TimeInForce::FOK),
        "GTX" => Some(TimeInForce::PostOnly),
        _ => None,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    #[serde(with = "num::ms")]
    pub server_time: i64,
}

#[derive(Deserialize)]
pub(crate) struct Listing {
    pub symbols: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Listed {
    symbol: String,
    contract_type: Option<String>,
    status: String,
    base_asset: String,
    quote_asset: String,
    margin_asset: Option<String>,
    /// Digits of an order sized by value. Of a spot pair only.
    quote_asset_precision: Option<u32>,
    filters: Vec<Filter>,
}

#[derive(Deserialize)]
#[serde(tag = "filterType")]
enum Filter {
    #[serde(rename = "PRICE_FILTER", rename_all = "camelCase")]
    Price {
        #[serde(with = "num::dec")]
        tick_size: Decimal,
    },
    #[serde(rename = "LOT_SIZE", rename_all = "camelCase")]
    Lot {
        #[serde(with = "num::dec")]
        step_size: Decimal,
        #[serde(default, with = "num::dec_opt")]
        min_qty: Option<Decimal>,
        #[serde(default, with = "num::dec_opt")]
        max_qty: Option<Decimal>,
    },
    #[serde(rename = "MARKET_LOT_SIZE", rename_all = "camelCase")]
    MarketLot {
        #[serde(default, with = "num::dec_opt")]
        max_qty: Option<Decimal>,
    },
    #[serde(rename = "NOTIONAL", alias = "MIN_NOTIONAL")]
    Notional {
        #[serde(default, alias = "minNotional", with = "num::dec_opt")]
        notional: Option<Decimal>,
    },
    #[serde(other)]
    Other,
}

impl Listed {
    /// Whether this is a spot pair or a perpetual, not a dated future.
    pub fn is_covered(&self) -> bool {
        self.contract_type
            .as_deref()
            .is_none_or(|kind| matches!(kind, "PERPETUAL" | "TRADIFI_PERPETUAL"))
    }

    pub fn instrument(self, market: MarketType) -> ExchangeResult<Instrument> {
        let missing = |field: &str| {
            ExchangeError::invalid_response(NAME, format!("{} has no {field}", self.symbol))
        };
        let (base, quote) = (&self.base_asset, &self.quote_asset);
        let mut instrument = match market {
            MarketType::Spot => Instrument::spot(&self.symbol, base, quote),
            MarketType::Swap => {
                let settle = self.margin_asset.as_deref().unwrap_or(quote);
                Instrument::perp(&self.symbol, base, quote, settle)
            }
        };
        let (mut has_tick, mut has_step) = (false, false);
        for filter in &self.filters {
            match *filter {
                Filter::Price { tick_size } => {
                    instrument = instrument.with_tick(tick_size);
                    has_tick = true;
                }
                Filter::Lot {
                    step_size,
                    min_qty,
                    max_qty,
                } => {
                    instrument =
                        instrument.with_sizes(step_size, positive(min_qty), positive(max_qty));
                    has_step = true;
                }
                Filter::MarketLot { max_qty } => instrument.max_market_qty = positive(max_qty),
                Filter::Notional { notional } => instrument.min_notional = positive(notional),
                Filter::Other => {}
            }
        }
        if !has_tick {
            return Err(missing("PRICE_FILTER"));
        }
        if !has_step {
            return Err(missing("LOT_SIZE"));
        }
        if let Some(digits) = self.quote_asset_precision {
            instrument.quote_step = Decimal::new(1, digits);
        }
        instrument.active = self.status == "TRADING";
        Ok(instrument)
    }
}

/// The last 24 hours.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DayRow {
    #[serde(default, with = "num::dec_opt")]
    last_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    open_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    high_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    low_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quote_volume: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    close_time: Option<i64>,
    /// The best prices, of a spot pair only.
    #[serde(flatten)]
    top: TopRow,
}

/// The best prices of the book.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TopRow {
    #[serde(default, with = "num::dec_opt")]
    bid_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask_price: Option<Decimal>,
}

impl TopRow {
    pub fn ticker(self, symbol: String) -> Ticker {
        Ticker {
            symbol,
            bid: positive(self.bid_price),
            ask: positive(self.ask_price),
            ..Ticker::default()
        }
    }
}

impl DayRow {
    /// `contract` holds what a contract has in other answers.
    pub fn ticker(self, symbol: String, contract: Option<(TopRow, MarkRow)>) -> Ticker {
        let (top, mark, index) = match contract {
            Some((top, mark)) => (top, mark.mark_price, mark.index_price),
            None => (self.top, None, None),
        };
        Ticker {
            symbol,
            last: positive(self.last_price),
            bid: positive(top.bid_price),
            ask: positive(top.ask_price),
            mark: positive(mark),
            index: positive(index),
            high_24h: positive(self.high_price),
            low_24h: positive(self.low_price),
            open_24h: positive(self.open_price),
            volume_24h: self.volume,
            turnover_24h: self.quote_volume,
            ts_us: self.close_time,
        }
    }
}

/// The mark price and the coming funding payment of a contract.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarkRow {
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    index_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    last_funding_rate: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    next_funding_time: Option<i64>,
}

impl MarkRow {
    pub fn funding(self, symbol: String, interval_us: i64) -> ExchangeResult<FundingRate> {
        let (Some(rate), Some(funding_us)) = (self.last_funding_rate, self.next_funding_time)
        else {
            return Err(ExchangeError::invalid_response(
                NAME,
                format!("no funding rate for {symbol}"),
            ));
        };
        Ok(FundingRate {
            symbol,
            rate,
            funding_us,
            interval_us: Some(interval_us),
        })
    }
}

/// How often a contract pays funding.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingInfo {
    pub symbol: String,
    #[serde(with = "num::int")]
    pub funding_interval_hours: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
    #[serde(with = "num::ms")]
    pub funding_time: i64,
}

impl FundingRow {
    pub fn rate(self, symbol: &str) -> FundingRate {
        FundingRate {
            symbol: symbol.to_owned(),
            rate: self.funding_rate,
            funding_us: self.funding_time,
            interval_us: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InterestNow {
    #[serde(with = "num::dec")]
    open_interest: Decimal,
    #[serde(default, with = "num::ms_opt")]
    time: Option<i64>,
}

impl InterestNow {
    pub fn interest(self, symbol: String) -> OpenInterest {
        OpenInterest {
            symbol,
            quantity: self.open_interest,
            value: None,
            ts_us: self.time,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InterestRow {
    #[serde(with = "num::dec")]
    sum_open_interest: Decimal,
    #[serde(default, with = "num::dec_opt")]
    sum_open_interest_value: Option<Decimal>,
    #[serde(with = "num::ms")]
    pub timestamp: i64,
}

impl InterestRow {
    pub fn interest(self, symbol: &str) -> OpenInterest {
        OpenInterest {
            symbol: symbol.to_owned(),
            quantity: self.sum_open_interest,
            value: self.sum_open_interest_value,
            ts_us: Some(self.timestamp),
        }
    }
}

/// Price and size.
#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] pub Decimal,
    #[serde(with = "num::dec")] pub Decimal,
);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Depth {
    pub last_update_id: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    /// Time of the last change. Of a contract only.
    #[serde(default, rename = "T", with = "num::ms_opt")]
    pub time: Option<i64>,
}

impl Depth {
    pub fn book(self, symbol: String, depth: usize) -> OrderBook {
        let levels = |side: Vec<Level>| {
            side.into_iter()
                .take(depth)
                .map(|Level(price, quantity)| BookLevel { price, quantity })
                .collect()
        };
        OrderBook {
            symbol,
            bids: levels(self.bids),
            asks: levels(self.asks),
            sequence: Some(self.last_update_id),
            ts_us: self.time,
        }
    }
}

/// Start, open, high, low, close, volume, end, turnover, and four numbers
/// about the trades.
#[derive(Deserialize)]
pub(crate) struct CandleRow(
    #[serde(with = "num::ms")] i64,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    IgnoredAny,
    #[serde(with = "num::dec_opt")] Option<Decimal>,
    IgnoredAny,
    IgnoredAny,
    IgnoredAny,
    IgnoredAny,
);

impl From<CandleRow> for Candle {
    fn from(row: CandleRow) -> Self {
        let CandleRow(open_us, open, high, low, close, volume, _, turnover, ..) = row;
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
    #[serde(with = "num::text")]
    id: String,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    qty: Decimal,
    #[serde(with = "num::ms")]
    time: i64,
    is_buyer_maker: bool,
}

impl TradeRow {
    pub fn trade(self, symbol: &str) -> PublicTrade {
        PublicTrade {
            id: Some(self.id),
            symbol: symbol.to_owned(),
            price: self.price,
            quantity: self.qty,
            side: match self.is_buyer_maker {
                true => OrderSide::Sell,
                false => OrderSide::Buy,
            },
            ts_us: self.time,
        }
    }
}

/// The account of the spot market.
#[derive(Deserialize)]
pub(crate) struct Wallet {
    balances: Vec<Coin>,
}

#[derive(Deserialize)]
struct Coin {
    asset: String,
    #[serde(with = "num::dec")]
    free: Decimal,
    #[serde(with = "num::dec")]
    locked: Decimal,
}

impl From<Wallet> for Balances {
    fn from(wallet: Wallet) -> Self {
        let assets = wallet.balances.into_iter().map(|coin| AssetBalance {
            asset: coin.asset,
            total: coin.free + coin.locked,
            available: coin.free,
        });
        Self {
            assets: assets.filter(|asset| !asset.total.is_zero()).collect(),
            equity: None,
            available: None,
            currency: None,
        }
    }
}

/// The account of the contracts.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Margin {
    #[serde(with = "num::dec")]
    total_wallet_balance: Decimal,
    #[serde(default, with = "num::dec_opt")]
    total_margin_balance: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    available_balance: Option<Decimal>,
    assets: Vec<MarginCoin>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarginCoin {
    asset: String,
    #[serde(with = "num::dec")]
    wallet_balance: Decimal,
    #[serde(with = "num::dec")]
    available_balance: Decimal,
}

impl From<Margin> for Balances {
    fn from(account: Margin) -> Self {
        // The totals are of USDT alone, or of all coins in dollars when all of
        // them are margin. The answer does not say which.
        let tether = account.assets.iter().find(|coin| coin.asset == "USDT");
        let of_tether =
            tether.is_some_and(|coin| coin.wallet_balance == account.total_wallet_balance);
        let assets = account.assets.into_iter().map(|coin| AssetBalance {
            asset: coin.asset,
            total: coin.wallet_balance,
            available: coin.available_balance,
        });
        Self {
            assets: assets.filter(|asset| !asset.total.is_zero()).collect(),
            equity: account.total_margin_balance,
            available: account.available_balance,
            currency: Some(if of_tether { "USDT" } else { "USD" }.to_owned()),
        }
    }
}

/// What the account has set for a contract.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Settings {
    pub symbol: String,
    margin_type: String,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    pub symbol: String,
    position_side: String,
    #[serde(with = "num::dec")]
    position_amt: Decimal,
    #[serde(default, with = "num::dec_opt")]
    entry_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidation_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    position_initial_margin: Option<Decimal>,
    #[serde(default, rename = "unRealizedProfit", with = "num::dec_opt")]
    unrealized_profit: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    update_time: Option<i64>,
}

impl PositionRow {
    pub fn is_open(&self) -> bool {
        !self.position_amt.is_zero()
    }

    pub fn position(self, names: Names, settings: Option<&Settings>) -> ExchangeResult<Position> {
        let side = match self.position_side.as_str() {
            "LONG" => PositionSide::Long,
            "SHORT" => PositionSide::Short,
            // One position per contract, a short one has a negative size.
            "BOTH" if self.position_amt.is_sign_negative() => PositionSide::Short,
            "BOTH" => PositionSide::Long,
            other => {
                return Err(ExchangeError::invalid_response(
                    NAME,
                    format!("unknown side of a position {other:?}"),
                ))
            }
        };
        Ok(Position {
            symbol: names.unified(&self.symbol),
            side,
            quantity: self.position_amt.abs(),
            entry_price: positive(self.entry_price),
            mark_price: positive(self.mark_price),
            liquidation_price: positive(self.liquidation_price),
            leverage: settings.and_then(|settings| settings.leverage),
            margin_mode: settings.and_then(|settings| match settings.margin_type.as_str() {
                "CROSSED" => Some(MarginMode::Cross),
                "ISOLATED" => Some(MarginMode::Isolated),
                _ => None,
            }),
            margin: self.position_initial_margin,
            unrealized_pnl: self.unrealized_profit,
            hedged: self.position_side != "BOTH",
            updated_us: self.update_time,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HedgeMode {
    pub dual_side_position: bool,
}

/// An order of either market, as a request answers it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    pub symbol: String,
    #[serde(with = "num::int")]
    pub order_id: i64,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    side: String,
    #[serde(rename = "type")]
    kind: String,
    /// What the order was before its trigger. Of a contract only.
    #[serde(default, with = "num::text_opt")]
    orig_type: Option<String>,
    status: String,
    #[serde(default, with = "num::text_opt")]
    time_in_force: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    stop_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    orig_qty: Option<Decimal>,
    /// Size of an order by value.
    #[serde(default, with = "num::dec_opt")]
    orig_quote_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    executed_qty: Option<Decimal>,
    /// Value of the fills. Binance spells it so.
    #[serde(default, with = "num::dec_opt")]
    cummulative_quote_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    reduce_only: Option<bool>,
    #[serde(default, with = "num::ms_opt")]
    pub time: Option<i64>,
    #[serde(default, alias = "transactTime", with = "num::ms_opt")]
    update_time: Option<i64>,
}

impl OrderRow {
    /// What names the order after a change.
    pub fn edited(self, asked: &OrderId) -> ExchangeResult<EditAck> {
        let order_id = Some(self.order_id.to_string());
        let ack = EditAck::kept(NAME, asked, order_id, self.client_order_id)?;
        Ok(ack.at(self.update_time))
    }

    pub fn is_active(&self) -> bool {
        self.status().is_active()
    }

    fn status(&self) -> OrderStatus {
        match self.status.as_str() {
            "NEW" | "PENDING_NEW" | "NEW_INSURANCE" | "NEW_ADL" => OrderStatus::New,
            "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
            "FILLED" => OrderStatus::Filled,
            "CANCELED" | "PENDING_CANCEL" => OrderStatus::Cancelled,
            "REJECTED" => OrderStatus::Rejected,
            "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
            _ => OrderStatus::Unknown,
        }
    }

    fn average(&self) -> Option<Decimal> {
        positive(self.avg_price).or_else(|| {
            let value = positive(self.cummulative_quote_qty)?;
            value.checked_div(positive(self.executed_qty)?)
        })
    }

    pub fn order(&self, names: Names) -> ExchangeResult<Order> {
        let mut order = Order::new(
            self.order_id.to_string(),
            names.unified(&self.symbol),
            side(&self.side)?,
            self.status(),
            &self.status,
        );
        let kind = self.orig_type.as_deref().unwrap_or(&self.kind);
        let kind = order_type(names.market, kind);
        let at_market = matches!(
            kind,
            Some(OrderType::Market | OrderType::StopMarket | OrderType::TakeProfitMarket)
        );
        match positive(self.orig_quote_order_qty) {
            Some(value) => order.quote_quantity = Some(value),
            None => order.quantity = positive(self.orig_qty),
        }
        order.client_order_id = self.client_order_id.clone();
        order.order_type = kind;
        order.price = positive(self.price).filter(|_| !at_market);
        order.trigger_price = positive(self.stop_price);
        order.filled = self.executed_qty.unwrap_or_default();
        order.avg_price = self.average();
        order.time_in_force = match self.kind.as_str() {
            "LIMIT_MAKER" => Some(TimeInForce::PostOnly),
            _ => time_in_force(self.time_in_force.as_deref()),
        };
        order.reduce_only = self.reduce_only.unwrap_or(false);
        order.created_us = self.time;
        order.updated_us = self.update_time;
        Ok(order)
    }

    /// The answer to a new order.
    pub fn ack(&self, mut ack: OrderAck) -> OrderAck {
        ack.status = self.status();
        ack.filled = self.executed_qty;
        ack.avg_price = self.average();
        ack.ts_us = self.update_time;
        ack
    }
}

/// A conditional order on a contract. Once its trigger is reached Binance
/// places another order for it, the actual one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AlgoRow {
    pub symbol: String,
    #[serde(with = "num::int")]
    pub algo_id: i64,
    #[serde(default, with = "num::text_opt")]
    client_algo_id: Option<String>,
    side: String,
    order_type: String,
    algo_status: String,
    #[serde(default, with = "num::text_opt")]
    time_in_force: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trigger_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quantity: Option<Decimal>,
    reduce_only: Option<bool>,
    /// Whether it closes the whole position and has no size of its own.
    close_position: Option<bool>,
    #[serde(default, with = "num::text_opt")]
    actual_order_id: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    actual_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    actual_qty: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    pub create_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    update_time: Option<i64>,
}

impl AlgoRow {
    pub fn id(&self) -> String {
        format!("{ALGO}{}", self.algo_id)
    }

    /// Whether the order it placed is in the list of orders itself.
    pub fn is_placed(&self) -> bool {
        self.actual_order_id.as_deref().is_some_and(|id| id != "0")
    }

    pub fn is_active(&self) -> bool {
        self.status().is_active()
    }

    fn status(&self) -> OrderStatus {
        let filled = self.actual_qty.unwrap_or_default();
        let has_fills = !filled.is_zero();
        match self.algo_status.as_str() {
            "TRIGGERING" | "TRIGGERED" if has_fills => OrderStatus::PartiallyFilled,
            "NEW" | "TRIGGERING" | "TRIGGERED" => OrderStatus::New,
            // The actual order has ended, filled or not.
            "FINISHED" if has_fills && positive(self.quantity).is_none_or(|all| filled >= all) => {
                OrderStatus::Filled
            }
            "FINISHED" | "CANCELED" => OrderStatus::Cancelled,
            "REJECTED" => OrderStatus::Rejected,
            "EXPIRED" => OrderStatus::Expired,
            _ => OrderStatus::Unknown,
        }
    }

    pub fn order(&self, names: Names) -> ExchangeResult<Order> {
        let mut order = Order::new(
            self.id(),
            names.unified(&self.symbol),
            side(&self.side)?,
            self.status(),
            &self.algo_status,
        );
        order.client_order_id = self.client_algo_id.clone();
        order.order_type = order_type(names.market, &self.order_type);
        order.price = positive(self.price);
        order.trigger_price = positive(self.trigger_price);
        order.quantity = positive(self.quantity);
        order.filled = self.actual_qty.unwrap_or_default();
        order.avg_price = positive(self.actual_price);
        order.time_in_force = time_in_force(self.time_in_force.as_deref());
        order.reduce_only =
            self.reduce_only.unwrap_or(false) || self.close_position.unwrap_or(false);
        order.created_us = self.create_time;
        order.updated_us = self.update_time;
        Ok(order)
    }

    /// The answer to a new order.
    pub fn ack(&self, mut ack: OrderAck) -> OrderAck {
        ack.status = self.status();
        ack.ts_us = self.create_time;
        ack
    }
}

/// A trade of the account, of either market.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow {
    symbol: String,
    #[serde(with = "num::int")]
    pub id: i64,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    qty: Decimal,
    #[serde(default, with = "num::dec_opt")]
    commission: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    commission_asset: Option<String>,
    #[serde(with = "num::ms")]
    pub time: i64,
    #[serde(alias = "buyer")]
    is_buyer: bool,
    #[serde(alias = "maker")]
    is_maker: bool,
}

impl FillRow {
    pub fn fill(self, names: Names) -> Fill {
        Fill {
            fill_id: self.id.to_string(),
            order_id: self.order_id,
            client_order_id: None,
            symbol: names.unified(&self.symbol),
            side: match self.is_buyer {
                true => OrderSide::Buy,
                false => OrderSide::Sell,
            },
            price: self.price,
            quantity: self.qty,
            fee: fee(self.commission, self.commission_asset),
            is_maker: Some(self.is_maker),
            ts_us: self.time,
        }
    }
}

fn fee(amount: Option<Decimal>, asset: Option<String>) -> Option<Fee> {
    amount
        .zip(asset)
        .map(|(amount, asset)| Fee { amount, asset })
}

/// An order in the account stream, of either market, with what has just
/// happened to it.
#[derive(Deserialize)]
pub(crate) struct OrderEvent {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "i", with = "num::int")]
    order_id: i64,
    /// Of a spot order that was cancelled: the id of the cancellation.
    #[serde(rename = "c", default, with = "num::text_opt")]
    client_order_id: Option<String>,
    /// Of a spot order that was cancelled: the id it was placed with.
    #[serde(rename = "C", default, with = "num::text_opt")]
    placed_as: Option<String>,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "o")]
    kind: String,
    #[serde(rename = "ot", default, with = "num::text_opt")]
    orig_type: Option<String>,
    #[serde(rename = "x")]
    happened: String,
    #[serde(rename = "X")]
    status: String,
    #[serde(rename = "f", default, with = "num::text_opt")]
    time_in_force: Option<String>,
    #[serde(rename = "p", default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(rename = "P", alias = "sp", default, with = "num::dec_opt")]
    stop_price: Option<Decimal>,
    #[serde(rename = "q", default, with = "num::dec_opt")]
    quantity: Option<Decimal>,
    #[serde(rename = "Q", default, with = "num::dec_opt")]
    quote_quantity: Option<Decimal>,
    #[serde(rename = "z", default, with = "num::dec_opt")]
    filled: Option<Decimal>,
    #[serde(rename = "Z", default, with = "num::dec_opt")]
    filled_value: Option<Decimal>,
    #[serde(rename = "ap", default, with = "num::dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(rename = "R", default)]
    reduce_only: Option<bool>,
    #[serde(rename = "O", default, with = "num::ms_opt")]
    created: Option<i64>,
    #[serde(rename = "T", with = "num::ms")]
    time: i64,
    #[serde(rename = "t", default, with = "num::int_opt")]
    fill_id: Option<i64>,
    #[serde(rename = "L", default, with = "num::dec_opt")]
    fill_price: Option<Decimal>,
    #[serde(rename = "l", default, with = "num::dec_opt")]
    fill_quantity: Option<Decimal>,
    #[serde(rename = "n", default, with = "num::dec_opt")]
    commission: Option<Decimal>,
    #[serde(rename = "N", default, with = "num::text_opt")]
    commission_asset: Option<String>,
    #[serde(rename = "m", default)]
    is_maker: bool,
}

impl OrderEvent {
    /// The fill that this event tells about.
    pub fn fill(&self, names: Names) -> ExchangeResult<Option<Fill>> {
        // A liquidation is reported as calculated.
        if !matches!(self.happened.as_str(), "TRADE" | "CALCULATED") {
            return Ok(None);
        }
        let (Some(price), Some(quantity)) =
            (positive(self.fill_price), positive(self.fill_quantity))
        else {
            return Ok(None);
        };
        Ok(Some(Fill {
            fill_id: self.fill_id.unwrap_or_default().to_string(),
            order_id: self.order_id.to_string(),
            client_order_id: self.client_order_id.clone(),
            symbol: names.unified(&self.symbol),
            side: side(&self.side)?,
            price,
            quantity,
            fee: fee(self.commission, self.commission_asset.clone()),
            is_maker: Some(self.is_maker),
            ts_us: self.time,
        }))
    }
}

impl From<OrderEvent> for OrderRow {
    fn from(event: OrderEvent) -> Self {
        Self {
            symbol: event.symbol,
            order_id: event.order_id,
            client_order_id: event.placed_as.or(event.client_order_id),
            side: event.side,
            kind: event.kind,
            orig_type: event.orig_type,
            status: event.status,
            time_in_force: event.time_in_force,
            price: event.price,
            stop_price: event.stop_price,
            orig_qty: event.quantity,
            orig_quote_order_qty: event.quote_quantity,
            executed_qty: event.filled,
            cummulative_quote_qty: event.filled_value,
            avg_price: event.avg_price,
            reduce_only: event.reduce_only,
            time: event.created,
            update_time: Some(event.time),
        }
    }
}

/// A conditional order in the account stream.
#[derive(Deserialize)]
pub(crate) struct AlgoEvent {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "aid", with = "num::int")]
    algo_id: i64,
    #[serde(rename = "caid", default, with = "num::text_opt")]
    client_algo_id: Option<String>,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "o")]
    order_type: String,
    #[serde(rename = "X")]
    status: String,
    #[serde(rename = "f", default, with = "num::text_opt")]
    time_in_force: Option<String>,
    #[serde(rename = "p", default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(rename = "tp", default, with = "num::dec_opt")]
    trigger_price: Option<Decimal>,
    #[serde(rename = "q", default, with = "num::dec_opt")]
    quantity: Option<Decimal>,
    #[serde(rename = "R", default)]
    reduce_only: Option<bool>,
    #[serde(rename = "cp", default)]
    close_position: Option<bool>,
    #[serde(rename = "ai", default, with = "num::text_opt")]
    actual_order_id: Option<String>,
    #[serde(rename = "ap", default, with = "num::dec_opt")]
    actual_price: Option<Decimal>,
    #[serde(rename = "aq", default, with = "num::dec_opt")]
    actual_qty: Option<Decimal>,
}

impl AlgoEvent {
    /// The order after a change at this moment.
    pub fn row(self, time_us: Option<i64>) -> AlgoRow {
        AlgoRow {
            symbol: self.symbol,
            algo_id: self.algo_id,
            client_algo_id: self.client_algo_id,
            side: self.side,
            order_type: self.order_type,
            algo_status: self.status,
            time_in_force: self.time_in_force,
            price: self.price,
            trigger_price: self.trigger_price,
            quantity: self.quantity,
            reduce_only: self.reduce_only,
            close_position: self.close_position,
            actual_order_id: self.actual_order_id,
            actual_price: self.actual_price,
            actual_qty: self.actual_qty,
            create_time: None,
            update_time: time_us,
        }
    }
}
