//! What Bitget sends, and how it reads in the common types.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{
    AssetBalance, BookLevel, Candle, ExchangeError, ExchangeResult, Fee, Fill, FundingRate,
    Instrument, InstrumentBook, MarginMode, MarketType, OpenInterest, Order, OrderBook, OrderId,
    OrderSide, OrderStatus, OrderType, Position, PositionMode, PositionSide, PublicTrade, Ticker,
    TimeInForce,
};
use tradersdk_core::num;

use crate::config::{coin, NAME};

/// The part of an answer that says whether it is one.
#[derive(Deserialize)]
pub(crate) struct Head {
    #[serde(with = "num::text")]
    pub code: String,
    #[serde(default)]
    pub msg: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Body<T> {
    pub data: T,
    #[serde(default, with = "num::ms_opt")]
    pub request_time: Option<i64>,
}

fn unreadable(message: impl Into<String>) -> ExchangeError {
    ExchangeError::invalid_response(NAME, message)
}

/// The instruments a row is read with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    /// The unified symbol. An instrument outside the list keeps the name Bitget
    /// gives it.
    pub fn unified(&self, native: &str) -> String {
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
    match text.to_ascii_lowercase().as_str() {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        _ => Err(unreadable(format!("unknown side {text:?}"))),
    }
}

fn opposite(side: OrderSide) -> OrderSide {
    match side {
        OrderSide::Buy => OrderSide::Sell,
        OrderSide::Sell => OrderSide::Buy,
    }
}

/// Bitget writes a price that is not there as zero or as nothing.
fn price(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|price| *price > Decimal::ZERO)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    #[serde(with = "num::ms")]
    pub server_time: i64,
}

/// A row of the list of spot pairs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Pair {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    #[serde(default, with = "num::dec_opt")]
    min_trade_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_trade_amount: Option<Decimal>,
    #[serde(default, rename = "minTradeUSDT", with = "num::dec_opt")]
    min_trade_usdt: Option<Decimal>,
    #[serde(with = "num::int")]
    price_precision: i64,
    #[serde(with = "num::int")]
    quantity_precision: i64,
    #[serde(with = "num::int")]
    quote_precision: i64,
    status: String,
}

/// One unit of the last decimal place.
fn step(places: i64) -> ExchangeResult<Decimal> {
    u32::try_from(places)
        .ok()
        .and_then(|places| Decimal::try_new(1, places).ok())
        .ok_or_else(|| unreadable(format!("{places} decimal places")))
}

/// The smallest value is given in USDT, which is only a limit in the quote
/// currency when that is a dollar.
fn in_quote(value: Option<Decimal>, quote: &str) -> Option<Decimal> {
    price(value).filter(|_| matches!(quote, "USDT" | "USDC"))
}

impl Pair {
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let mut instrument = Instrument::spot(&self.symbol, &self.base_coin, &self.quote_coin)
            .with_sizes(
                step(self.quantity_precision)?,
                price(self.min_trade_amount),
                price(self.max_trade_amount),
            )
            .with_tick(step(self.price_precision)?);
        instrument.quote_step = step(self.quote_precision)?;
        instrument.min_notional = in_quote(self.min_trade_usdt, &self.quote_coin);
        instrument.active = self.status == "online";
        Ok(instrument)
    }
}

/// A row of the list of contracts.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Contract {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    #[serde(default)]
    support_margin_coins: Vec<String>,
    #[serde(default, with = "num::dec_opt")]
    min_trade_num: Option<Decimal>,
    #[serde(with = "num::dec")]
    price_end_step: Decimal,
    #[serde(with = "num::int")]
    price_place: i64,
    #[serde(with = "num::dec")]
    size_multiplier: Decimal,
    #[serde(default, rename = "minTradeUSDT", with = "num::dec_opt")]
    min_trade_usdt: Option<Decimal>,
    #[serde(default)]
    symbol_type: String,
    #[serde(default)]
    symbol_status: String,
    #[serde(default, with = "num::dec_opt")]
    max_lever: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_market_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_order_qty: Option<Decimal>,
}

impl Contract {
    /// Whether this is a perpetual, not a dated future.
    pub fn is_covered(&self) -> bool {
        self.symbol_type == "perpetual"
    }

    pub fn instrument(self, product: &str) -> ExchangeResult<Instrument> {
        let settle = coin(product);
        if !self.support_margin_coins.iter().any(|it| it == settle) {
            return Err(unreadable(format!(
                "{} has no {settle} margin",
                self.symbol
            )));
        }
        let tick = self.price_end_step * step(self.price_place)?;
        let mut instrument =
            Instrument::perp(&self.symbol, &self.base_coin, &self.quote_coin, settle)
                .with_sizes(
                    self.size_multiplier,
                    price(self.min_trade_num),
                    price(self.max_order_qty),
                )
                .with_tick(tick);
        instrument.max_market_qty = price(self.max_market_order_qty);
        instrument.min_notional = in_quote(self.min_trade_usdt, &self.quote_coin);
        instrument.max_leverage = self.max_lever.and_then(|lever| lever.to_u32());
        instrument.active = self.symbol_status == "normal";
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TickerRow {
    #[serde(default, with = "num::dec_opt")]
    last_pr: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bid_pr: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask_pr: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    index_price: Option<Decimal>,
    #[serde(default, rename = "high24h", with = "num::dec_opt")]
    high: Option<Decimal>,
    #[serde(default, rename = "low24h", with = "num::dec_opt")]
    low: Option<Decimal>,
    /// The price 24 hours ago on spot.
    #[serde(default, with = "num::dec_opt")]
    open: Option<Decimal>,
    /// The same on contracts.
    #[serde(default, rename = "open24h", with = "num::dec_opt")]
    open_contract: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    base_volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quote_volume: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

impl TickerRow {
    pub fn last(&self) -> Option<Decimal> {
        price(self.last_pr)
    }

    pub fn mark(&self) -> Option<Decimal> {
        price(self.mark_price)
    }

    pub fn ticker(self, symbol: String) -> Ticker {
        Ticker {
            symbol,
            last: price(self.last_pr),
            bid: price(self.bid_pr),
            ask: price(self.ask_pr),
            mark: price(self.mark_price),
            index: price(self.index_price),
            high_24h: price(self.high),
            low_24h: price(self.low),
            open_24h: price(self.open_contract.or(self.open)),
            volume_24h: self.base_volume,
            turnover_24h: self.quote_volume,
            ts_us: self.ts,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
);

#[derive(Deserialize)]
pub(crate) struct Depth {
    bids: Vec<Level>,
    asks: Vec<Level>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

impl Depth {
    /// The REST book has no sequence number.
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
            sequence: None,
            ts_us: self.ts,
        }
    }
}

/// Start, open, high, low, close, size in coins, value in the quote currency,
/// and on spot the value in USDT.
pub(crate) fn candle(row: &[String]) -> ExchangeResult<Candle> {
    let field = |at: usize| {
        row.get(at)
            .and_then(|text| num::parse_decimal(text))
            .ok_or_else(|| unreadable(format!("candle {row:?}")))
    };
    let open_us = field(0)?
        .to_i64()
        .and_then(|ms| ms.checked_mul(1_000))
        .ok_or_else(|| unreadable(format!("candle {row:?}")))?;
    Ok(Candle {
        open_us,
        open: field(1)?,
        high: field(2)?,
        low: field(3)?,
        close: field(4)?,
        volume: field(5)?,
        turnover: field(6).ok(),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TradeRow {
    #[serde(default, with = "num::text_opt")]
    trade_id: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    size: Decimal,
    side: String,
    #[serde(with = "num::ms")]
    ts: i64,
}

impl TradeRow {
    pub fn trade(self, symbol: String) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: self.trade_id,
            symbol,
            price: self.price,
            quantity: self.size,
            side: side(&self.side)?,
            ts_us: self.ts,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CurrentFunding {
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
    #[serde(default, with = "num::int_opt")]
    funding_rate_interval: Option<i64>,
    #[serde(with = "num::ms")]
    next_update: i64,
}

impl CurrentFunding {
    pub fn rate(self, symbol: String) -> FundingRate {
        FundingRate {
            symbol,
            rate: self.funding_rate,
            funding_us: self.next_update,
            interval_us: self
                .funding_rate_interval
                .map(|hours| hours * 3_600_000_000),
        }
    }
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
    pub fn rate(self, symbol: String) -> FundingRate {
        FundingRate {
            symbol,
            rate: self.funding_rate,
            funding_us: self.funding_time,
            interval_us: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Interest {
    open_interest_list: Vec<InterestRow>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

#[derive(Deserialize)]
struct InterestRow {
    /// In base coins.
    #[serde(with = "num::dec")]
    size: Decimal,
}

impl Interest {
    pub fn open_interest(self, symbol: String) -> ExchangeResult<OpenInterest> {
        let Some(row) = self.open_interest_list.first() else {
            return Err(unreadable(format!("no open interest for {symbol}")));
        };
        Ok(OpenInterest {
            symbol,
            quantity: row.size,
            value: None,
            ts_us: self.ts,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotAsset {
    coin: String,
    #[serde(with = "num::dec")]
    available: Decimal,
    #[serde(default, with = "num::dec_opt")]
    frozen: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    locked: Option<Decimal>,
}

impl From<SpotAsset> for AssetBalance {
    fn from(asset: SpotAsset) -> Self {
        let total =
            asset.available + asset.frozen.unwrap_or_default() + asset.locked.unwrap_or_default();
        Self {
            asset: asset.coin,
            total,
            available: asset.available,
        }
    }
}

/// The margin account of one coin.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarginAsset {
    margin_coin: String,
    #[serde(with = "num::dec")]
    available: Decimal,
    #[serde(with = "num::dec")]
    account_equity: Decimal,
    #[serde(default, rename = "unrealizedPL", with = "num::dec_opt")]
    unrealized_pl: Option<Decimal>,
}

impl From<MarginAsset> for AssetBalance {
    fn from(asset: MarginAsset) -> Self {
        // The equity has the open profit in it, the balance does not.
        let total = asset.account_equity - asset.unrealized_pl.unwrap_or_default();
        Self {
            asset: asset.margin_coin,
            total,
            available: asset.available.min(total).max(Decimal::ZERO),
        }
    }
}

/// Settings of a contract account.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Settings {
    margin_mode: String,
    pos_mode: String,
}

impl Settings {
    /// The margin mode as an order names it.
    pub fn margin_mode(&self) -> ExchangeResult<&'static str> {
        match self.margin_mode.as_str() {
            "crossed" | "cross" => Ok("crossed"),
            "isolated" | "fixed" => Ok("isolated"),
            other => Err(unreadable(format!("unknown margin mode {other:?}"))),
        }
    }

    pub fn position_mode(&self) -> ExchangeResult<PositionMode> {
        match self.pos_mode.as_str() {
            "one_way_mode" => Ok(PositionMode::OneWay),
            "hedge_mode" => Ok(PositionMode::Hedge),
            other => Err(unreadable(format!("unknown position mode {other:?}"))),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    symbol: String,
    hold_side: String,
    #[serde(default, with = "num::dec_opt")]
    total: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    open_price_avg: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidation_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    #[serde(default)]
    margin_mode: String,
    #[serde(default, with = "num::dec_opt")]
    margin_size: Option<Decimal>,
    #[serde(default, rename = "unrealizedPL", with = "num::dec_opt")]
    unrealized_pl: Option<Decimal>,
    #[serde(default)]
    pos_mode: String,
    #[serde(default, rename = "uTime", with = "num::ms_opt")]
    updated: Option<i64>,
}

impl PositionRow {
    /// `None` when nothing is open.
    pub fn position(self, names: Names) -> ExchangeResult<Option<Position>> {
        let Some(quantity) = self.total.filter(|size| !size.is_zero()) else {
            return Ok(None);
        };
        let side = match self.hold_side.as_str() {
            "long" => PositionSide::Long,
            "short" => PositionSide::Short,
            other => return Err(unreadable(format!("unknown position side {other:?}"))),
        };
        Ok(Some(Position {
            symbol: names.unified(&self.symbol),
            side,
            quantity,
            entry_price: price(self.open_price_avg),
            mark_price: price(self.mark_price),
            liquidation_price: price(self.liquidation_price),
            leverage: self.leverage,
            margin_mode: match self.margin_mode.as_str() {
                "crossed" => Some(MarginMode::Cross),
                "isolated" => Some(MarginMode::Isolated),
                _ => None,
            },
            margin: self.margin_size,
            unrealized_pnl: self.unrealized_pl,
            hedged: self.pos_mode == "hedge_mode",
            updated_us: self.updated,
        }))
    }
}

/// The ids of an order that was taken or cancelled.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Ids {
    #[serde(default, with = "num::text_opt")]
    pub order_id: Option<String>,
}

/// The answer to a change. Only the replacement of a spot order says whether it
/// was a success.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Changed {
    #[serde(default, with = "num::text_opt")]
    pub order_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    pub client_oid: Option<String>,
    #[serde(default)]
    pub success: String,
    #[serde(default)]
    pub msg: Option<String>,
}

/// The answer to a request that cancels several orders.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Cancelled {
    #[serde(default)]
    pub failure_list: Option<Vec<Failure>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Failure {
    #[serde(default)]
    pub error_msg: String,
    #[serde(default, with = "num::text_opt")]
    pub error_code: Option<String>,
}

/// An order of any list or stream. Trigger orders have the same fields and a
/// few more.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    #[serde(with = "num::text")]
    pub order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_oid: Option<String>,
    #[serde(alias = "instId")]
    pub symbol: String,
    side: String,
    #[serde(default)]
    trade_side: Option<String>,
    #[serde(default)]
    pos_side: Option<String>,
    #[serde(default)]
    pos_mode: Option<String>,
    #[serde(default)]
    order_type: String,
    #[serde(default, with = "num::text_opt")]
    pub plan_type: Option<String>,
    #[serde(default)]
    tpsl_type: Option<String>,
    /// Lists and streams call it `status`, the detail of a contract order
    /// `state`, the lists of trigger orders `planStatus`.
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    plan_status: Option<String>,
    #[serde(default, with = "num::text_opt")]
    force: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    execute_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trigger_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    new_size: Option<Decimal>,
    /// Filled size, but in the stream of contract orders the size of the last
    /// fill.
    #[serde(default, with = "num::dec_opt")]
    base_volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    acc_base_volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    price_avg: Option<Decimal>,
    /// Negative when it was paid.
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    fee_detail: Value,
    #[serde(default, with = "num::text_opt")]
    reduce_only: Option<String>,
    #[serde(default, rename = "cTime", with = "num::ms_opt")]
    pub created: Option<i64>,
    #[serde(default, rename = "uTime", with = "num::ms_opt")]
    updated: Option<i64>,
}

/// The side of the order itself. In a hedged account Bitget writes the side of
/// the position: closing a long is a "buy" that closes.
fn order_side(
    text: &str,
    trade_side: Option<&str>,
    position: Option<&str>,
    mode: Option<&str>,
) -> ExchangeResult<OrderSide> {
    let written = side(text)?;
    Ok(match (trade_side.unwrap_or_default(), position) {
        ("open", Some("long")) => OrderSide::Buy,
        ("open", Some("short")) => OrderSide::Sell,
        ("close", Some("long")) => OrderSide::Sell,
        ("close", Some("short")) => OrderSide::Buy,
        ("close", _) if mode == Some("hedge_mode") => opposite(written),
        // Forced and automatic closes name the position in the trade side.
        (forced, _) if forced.ends_with("close_long") => OrderSide::Sell,
        (forced, _) if forced.ends_with("close_short") => OrderSide::Buy,
        _ => written,
    })
}

impl OrderRow {
    /// Whether this is the order the id names.
    pub fn is(&self, id: &OrderId) -> bool {
        match id {
            OrderId::Exchange(id) => self.order_id == *id,
            OrderId::Client(id) => self.client_oid.as_deref() == Some(id),
        }
    }

    /// Whether this is a take profit or a stop of the spot lists.
    pub fn is_exit(&self) -> bool {
        self.tpsl_type.as_deref() == Some("tpsl")
    }

    pub fn raw_status(&self) -> &str {
        [&self.status, &self.state, &self.plan_status]
            .into_iter()
            .find_map(|status| status.as_deref())
            .unwrap_or_default()
    }

    pub fn status(&self) -> OrderStatus {
        match self.raw_status() {
            "live" | "new" | "not_trigger" | "init" | "executing" => OrderStatus::New,
            "partially_filled" => OrderStatus::PartiallyFilled,
            "filled" => OrderStatus::Filled,
            "canceled" | "cancelled" => OrderStatus::Cancelled,
            "fail_execute" => OrderStatus::Rejected,
            _ => OrderStatus::Unknown,
        }
    }

    pub fn order(&self, names: Names) -> ExchangeResult<Order> {
        let side = order_side(
            &self.side,
            self.trade_side.as_deref(),
            self.pos_side.as_deref(),
            self.pos_mode.as_deref(),
        )?;
        let mut order = Order::new(
            &self.order_id,
            names.unified(&self.symbol),
            side,
            self.status(),
            self.raw_status(),
        );
        let market = self.order_type.eq_ignore_ascii_case("market");
        let spot = names.market == MarketType::Spot;
        // A spot market buy is sized by value, a trigger order says which.
        let by_value = spot
            && match self.plan_type.as_deref() {
                Some("total") => true,
                Some("amount") => false,
                _ => market && side == OrderSide::Buy,
            };
        let size = self.new_size.filter(|size| !size.is_zero()).or(self.size);
        match by_value {
            true => order.quote_quantity = size,
            false => order.quantity = size,
        }
        order.client_order_id = self.client_oid.clone();
        order.order_type = self.order_type(market);
        order.trigger_price = price(self.trigger_price);
        order.filled = self
            .acc_base_volume
            .or(self.base_volume)
            .unwrap_or_default();
        let mut average = price(self.price_avg);
        if !market {
            order.price = price(self.execute_price).or(price(self.price));
            // The list of open spot orders puts the price of the order in
            // `priceAvg`.
            if spot && order.price.is_none() && order.trigger_price.is_none() {
                order.price = average.take();
            }
        }
        order.avg_price = average.filter(|_| !order.filled.is_zero());
        order.fee = self.fee(names);
        order.time_in_force = match self.force.as_deref() {
            Some("gtc") => Some(TimeInForce::GTC),
            Some("ioc") => Some(TimeInForce::IOC),
            Some("fok") => Some(TimeInForce::FOK),
            Some("post_only") => Some(TimeInForce::PostOnly),
            _ => None,
        };
        order.reduce_only = self
            .reduce_only
            .as_deref()
            .is_some_and(|text| text.eq_ignore_ascii_case("yes"))
            || self
                .trade_side
                .as_deref()
                .is_some_and(|text| text.contains("close"));
        order.created_us = self.created;
        order.updated_us = self.updated;
        Ok(order)
    }

    /// `None` for a trigger order whose direction Bitget does not say.
    fn order_type(&self, market: bool) -> Option<OrderType> {
        let limit = match self.order_type.to_ascii_lowercase().as_str() {
            "market" => false,
            "limit" => true,
            _ if market => false,
            _ => return None,
        };
        let stop = match self.plan_type.as_deref() {
            Some("tp" | "ptp" | "profit_plan" | "pos_profit") => false,
            Some("sl" | "psl" | "loss_plan" | "pos_loss") => true,
            Some("track" | "track_plan" | "moving_plan" | "mtpsl") => {
                return Some(OrderType::TrailingStop)
            }
            _ if price(self.trigger_price).is_some() => return None,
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
        self.acc_base_volume
            .or(self.base_volume)
            .filter(|filled| !filled.is_zero())?;
        if let Some(fee) = fee_of(&self.fee_detail) {
            return fee;
        }
        Some(Fee {
            amount: -self.fee?,
            asset: names.settle(&self.symbol)?,
        })
    }
}

/// Read `feeDetail`: an object, a list of them, an object of them by coin, or
/// any of these written as text. `None` when there is nothing to read,
/// `Some(None)` when the fee was taken in several coins.
fn fee_of(detail: &Value) -> Option<Option<Fee>> {
    let mut parts = Vec::new();
    fee_parts(detail, &mut parts);
    let (asset, mut amount) = parts.pop()?;
    for (other, more) in parts {
        if other != asset {
            return Some(None);
        }
        amount += more;
    }
    Some(Some(Fee {
        amount: -amount,
        asset,
    }))
}

fn fee_parts(detail: &Value, parts: &mut Vec<(String, Decimal)>) {
    match detail {
        Value::String(text) => {
            if let Ok(inner @ (Value::Array(_) | Value::Object(_))) = serde_json::from_str(text) {
                fee_parts(&inner, parts);
            }
        }
        Value::Array(entries) => {
            for entry in entries {
                fee_parts(entry, parts);
            }
        }
        Value::Object(fields) => {
            let asset = ["feeCoin", "feeCoinCode"]
                .iter()
                .find_map(|name| fields.get(*name)?.as_str())
                .filter(|asset| !asset.is_empty());
            let Some(asset) = asset else {
                // By coin. "newFees" repeats them in another shape.
                for (name, entry) in fields {
                    if name != "newFees" {
                        fee_parts(entry, parts);
                    }
                }
                return;
            };
            let amount = ["totalFee", "fee"]
                .iter()
                .find_map(|name| match fields.get(*name)? {
                    Value::String(text) => num::parse_decimal(text),
                    Value::Number(number) => num::parse_decimal(&number.to_string()),
                    _ => None,
                });
            if let Some(amount) = amount {
                parts.push((asset.to_owned(), amount));
            }
        }
        _ => {}
    }
}

/// An execution of any list or stream.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow {
    #[serde(with = "num::text")]
    trade_id: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_oid: Option<String>,
    #[serde(alias = "instId")]
    symbol: String,
    side: String,
    #[serde(default)]
    trade_side: Option<String>,
    #[serde(default)]
    pos_mode: Option<String>,
    #[serde(alias = "priceAvg", with = "num::dec")]
    price: Decimal,
    #[serde(alias = "size", with = "num::dec")]
    base_volume: Decimal,
    #[serde(default)]
    trade_scope: Option<String>,
    #[serde(default)]
    fee_detail: Value,
    #[serde(rename = "cTime", with = "num::ms")]
    pub created: i64,
}

impl FillRow {
    /// `streamed`: the stream of fills writes the side of the order, the lists
    /// of a hedged account the side of the position.
    pub fn fill(self, names: Names, streamed: bool) -> ExchangeResult<Fill> {
        let side = match streamed {
            true => side(&self.side)?,
            false => order_side(
                &self.side,
                self.trade_side.as_deref(),
                None,
                self.pos_mode.as_deref(),
            )?,
        };
        Ok(Fill {
            symbol: names.unified(&self.symbol),
            side,
            fee: fee_of(&self.fee_detail).flatten(),
            fill_id: self.trade_id,
            order_id: self.order_id,
            client_order_id: self.client_oid,
            price: self.price,
            quantity: self.base_volume,
            is_maker: match self.trade_scope.as_deref() {
                Some("maker" | "M") => Some(true),
                Some("taker" | "T") => Some(false),
                _ => None,
            },
            ts_us: self.created,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_side_of_a_hedged_order_is_the_side_it_trades() {
        let cases = [
            ("buy", "open", Some("long"), OrderSide::Buy),
            ("sell", "open", Some("short"), OrderSide::Sell),
            ("buy", "close", Some("long"), OrderSide::Sell),
            ("sell", "close", Some("short"), OrderSide::Buy),
            ("buy", "close", None, OrderSide::Sell),
            ("buy", "burst_close_long", Some("long"), OrderSide::Sell),
            ("sell", "sell_single", Some("net"), OrderSide::Sell),
        ];
        for (written, trade_side, position, expected) in cases {
            let found = order_side(written, Some(trade_side), position, Some("hedge_mode"));
            assert_eq!(found.unwrap(), expected, "{written} {trade_side}");
        }
    }

    #[test]
    fn fees_read_in_every_shape() {
        let usdt = |amount: &str| Fee {
            amount: num::parse_decimal(amount).unwrap(),
            asset: "USDT".to_owned(),
        };
        let listed = json!([{ "feeCoin": "USDT", "fee": "-0.2" }]);
        let written =
            json!("{\"newFees\":{\"t\":-9},\"USDT\":{\"feeCoinCode\":\"USDT\",\"totalFee\":-0.1}}");
        assert_eq!(fee_of(&listed), Some(Some(usdt("0.2"))));
        assert_eq!(fee_of(&written), Some(Some(usdt("0.1"))));
        let two = json!([{ "feeCoin": "USDT", "fee": "-1" }, { "feeCoin": "BGB", "fee": "-1" }]);
        assert_eq!(fee_of(&two), Some(None));
        assert_eq!(fee_of(&json!("")), None);
    }
}
