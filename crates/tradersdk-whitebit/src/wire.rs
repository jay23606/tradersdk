//! The shapes WhiteBIT sends, and what they are in the common model.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

use crate::config::NAME;

/// The end of the name of a perpetual market.
pub(crate) const PERP: &str = "_PERP";

/// Turns a market name of WhiteBIT into the unified symbol.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub(crate) book: &'a InstrumentBook,
}

impl Names<'_> {
    pub(crate) fn unified(&self, native: &str) -> String {
        self.book
            .find(NAME, native)
            .map_or_else(|_| native.to_string(), |found| found.symbol.clone())
    }
}

/// Whether a market name belongs to the side a client trades.
pub(crate) fn is_of(market: &str, market_type: MarketType) -> bool {
    market.ends_with(PERP) == (market_type == MarketType::Swap)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarketRow {
    pub(crate) name: String,
    stock: String,
    money: String,
    #[serde(default, with = "num::dec_opt")]
    min_amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    min_total: Option<Decimal>,
    #[serde(with = "num::dec")]
    tick_size: Decimal,
    #[serde(with = "num::dec")]
    step_size: Decimal,
    trades_enabled: bool,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default, with = "num::secs_opt")]
    delisted_at: Option<i64>,
}

impl MarketRow {
    /// The instrument, when this market is one a client of this type trades.
    pub(crate) fn instrument(self, market_type: MarketType, now_us: i64) -> Option<Instrument> {
        let covered = match market_type {
            MarketType::Spot => self.kind == "spot",
            MarketType::Swap => matches!(self.kind.as_str(), "futures" | "tradfiFutures"),
        };
        if !covered {
            return None;
        }
        let active = self.trades_enabled && self.delisted_at.is_none_or(|at| at > now_us);
        let mut instrument = match market_type {
            MarketType::Spot => Instrument::spot(self.name, &self.stock, &self.money),
            MarketType::Swap => Instrument::perp(self.name, &self.stock, &self.money, &self.money),
        }
        .with_sizes(self.step_size, self.min_amount, None)
        .with_tick(self.tick_size);
        instrument.min_notional = self.min_total.filter(|total| !total.is_zero());
        instrument.active = active;
        Some(instrument)
    }
}

#[derive(Deserialize)]
pub(crate) struct ServerTime {
    #[serde(with = "num::secs")]
    pub(crate) time: i64,
}

/// `/api/v1/public/ticker`.
#[derive(Deserialize)]
pub(crate) struct TickerRow {
    #[serde(default, with = "num::dec_opt")]
    open: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bid: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    high: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    low: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    last: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    volume: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    deal: Option<Decimal>,
}

impl TickerRow {
    pub(crate) fn ticker(self, symbol: String, contract: Option<&FutureRow>) -> Ticker {
        Ticker {
            symbol,
            last: self.last,
            bid: self.bid,
            ask: self.ask,
            mark: contract.and_then(|row| row.mark_price),
            index: contract.and_then(|row| row.index_price),
            high_24h: self.high,
            low_24h: self.low,
            open_24h: self.open,
            volume_24h: self.volume,
            turnover_24h: self.deal,
            ts_us: None,
        }
    }
}

/// A row of `/api/v4/public/futures`.
#[derive(Deserialize)]
pub(crate) struct FutureRow {
    pub(crate) ticker_id: String,
    #[serde(default, with = "num::dec_opt")]
    open_interest: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    index_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    funding_rate: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    next_funding_rate_timestamp: Option<i64>,
    #[serde(default, with = "num::int_opt")]
    funding_interval_minutes: Option<i64>,
}

impl FutureRow {
    pub(crate) fn funding(&self, symbol: String) -> ExchangeResult<FundingRate> {
        match (self.funding_rate, self.next_funding_rate_timestamp) {
            (Some(rate), Some(funding_us)) => Ok(FundingRate {
                symbol,
                rate,
                funding_us,
                interval_us: self
                    .funding_interval_minutes
                    .map(|minutes| minutes * 60_000_000),
            }),
            _ => Err(ExchangeError::invalid_response(NAME, "no funding rate")),
        }
    }

    pub(crate) fn open_interest(&self, symbol: String) -> ExchangeResult<OpenInterest> {
        let quantity = self
            .open_interest
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "no open interest"))?;
        Ok(OpenInterest {
            symbol,
            quantity,
            value: self.mark_price.map(|price| price * quantity),
            ts_us: None,
        })
    }
}

/// A price level: price and size.
#[derive(Deserialize)]
pub(crate) struct Level(
    #[serde(with = "num::dec")] pub(crate) Decimal,
    #[serde(with = "num::dec")] pub(crate) Decimal,
);

#[derive(Deserialize)]
pub(crate) struct Depth {
    #[serde(default, with = "num::secs_opt")]
    timestamp: Option<i64>,
    asks: Vec<Level>,
    bids: Vec<Level>,
}

impl Depth {
    pub(crate) fn book(self, symbol: String) -> OrderBook {
        let levels = |side: Vec<Level>| {
            side.into_iter()
                .map(|Level(price, quantity)| BookLevel { price, quantity })
                .collect()
        };
        OrderBook {
            symbol,
            bids: levels(self.bids),
            asks: levels(self.asks),
            sequence: None,
            ts_us: self.timestamp,
        }
    }
}

/// A public trade. WhiteBIT calls the size in coins `quote_volume`.
#[derive(Deserialize)]
pub(crate) struct TradeRow {
    #[serde(rename = "tradeID", with = "num::text")]
    id: String,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(rename = "quote_volume", with = "num::dec")]
    size: Decimal,
    #[serde(with = "num::secs")]
    trade_timestamp: i64,
    #[serde(rename = "type")]
    side: String,
}

impl TradeRow {
    pub(crate) fn trade(self, symbol: String) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: Some(self.id),
            symbol,
            price: self.price,
            quantity: self.size,
            side: side_named(&self.side)?,
            ts_us: self.trade_timestamp,
        })
    }
}

fn side_named(side: &str) -> ExchangeResult<OrderSide> {
    match side {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        other => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown side {other}"),
        )),
    }
}

/// A candle: open time, open, close, high, low, volume, turnover.
#[derive(Deserialize)]
pub(crate) struct KlineRow(
    #[serde(with = "num::secs")] i64,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
);

impl From<KlineRow> for Candle {
    fn from(row: KlineRow) -> Self {
        let KlineRow(open_us, open, close, high, low, volume, turnover) = row;
        Candle {
            open_us,
            open,
            high,
            low,
            close,
            volume,
            turnover: Some(turnover),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    #[serde(with = "num::secs")]
    pub(crate) funding_time: i64,
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
}

impl FundingRow {
    pub(crate) fn rate(&self, symbol: String) -> FundingRate {
        FundingRate {
            symbol,
            rate: self.funding_rate,
            funding_us: self.funding_time,
            interval_us: None,
        }
    }
}

/// Side of an order: a word over REST, a number on the sockets.
#[derive(Deserialize)]
#[serde(untagged)]
enum Side {
    Number(u8),
    Word(String),
}

/// Kind of an order: words over REST, a number on the sockets.
#[derive(Deserialize)]
#[serde(untagged)]
enum Kind {
    Number(u16),
    Word(String),
}

/// What a kind of order says about its price and its size.
#[derive(Clone, Copy)]
struct Shape {
    market: bool,
    stop: bool,
    /// Sized in the quote currency when it buys.
    money: bool,
}

impl Kind {
    fn shape(&self) -> Shape {
        let (market, stop, money) = match self {
            Self::Number(code) => (
                matches!(code, 2 | 4 | 8 | 10 | 202 | 203),
                matches!(code, 3 | 4 | 9 | 10 | 203),
                matches!(code, 2 | 4),
            ),
            Self::Word(word) => {
                let word = word.to_lowercase();
                let market = word.contains("market");
                let collateral = word.contains("margin") || word.contains("collateral");
                (
                    market,
                    word.contains("stop"),
                    market && !collateral && !word.contains("stock"),
                )
            }
        };
        Shape {
            market,
            stop,
            money,
        }
    }
}

/// How a row without a status is to be read.
#[derive(Clone, Copy)]
pub(crate) enum Listing {
    Open,
    Done,
}

/// An order, as REST (camel case) and the sockets (snake case) show it.
#[derive(Deserialize)]
pub(crate) struct OrderRow {
    #[serde(alias = "orderId", with = "num::text")]
    pub(crate) id: String,
    #[serde(default, alias = "clientOrderId", with = "num::text_opt")]
    pub(crate) client_order_id: Option<String>,
    #[serde(default)]
    pub(crate) market: Option<String>,
    side: Side,
    #[serde(rename = "type")]
    kind: Kind,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    amount: Option<Decimal>,
    #[serde(default, alias = "dealStock", with = "num::dec_opt")]
    deal_stock: Option<Decimal>,
    #[serde(default, alias = "dealMoney", with = "num::dec_opt")]
    deal_money: Option<Decimal>,
    #[serde(default, alias = "dealFee", with = "num::dec_opt")]
    deal_fee: Option<Decimal>,
    #[serde(default, rename = "feeAsset")]
    fee_asset: Option<String>,
    #[serde(default, alias = "activationPrice", with = "num::dec_opt")]
    activation_price: Option<Decimal>,
    #[serde(default, alias = "postOnly")]
    post_only: bool,
    #[serde(default)]
    ioc: bool,
    #[serde(default, alias = "reduceOnly")]
    reduce_only: bool,
    #[serde(default)]
    status: Option<String>,
    // Lists name the two times differently. Separate fields, so that a row
    // with both spellings is still read.
    #[serde(default, with = "num::secs_opt")]
    ctime: Option<i64>,
    #[serde(default, with = "num::secs_opt")]
    timestamp: Option<i64>,
    #[serde(default, with = "num::secs_opt")]
    mtime: Option<i64>,
    #[serde(default, with = "num::secs_opt")]
    ftime: Option<i64>,
}

impl OrderRow {
    pub(crate) fn created_us(&self) -> Option<i64> {
        self.ctime.or(self.timestamp)
    }

    pub(crate) fn order(
        self,
        names: Names<'_>,
        market: Option<&str>,
        listing: Listing,
    ) -> ExchangeResult<Order> {
        let native =
            self.market.as_deref().or(market).ok_or_else(|| {
                ExchangeError::invalid_response(NAME, "an order without a market")
            })?;
        let symbol = names.unified(native);
        let side = match self.side {
            Side::Number(1) => OrderSide::Sell,
            Side::Number(2) => OrderSide::Buy,
            Side::Number(other) => {
                return Err(ExchangeError::invalid_response(
                    NAME,
                    format!("unknown side {other}"),
                ))
            }
            Side::Word(word) => side_named(&word)?,
        };
        let shape = self.kind.shape();
        let in_money = shape.money && side == OrderSide::Buy && !native.ends_with(PERP);
        let filled = self.deal_stock.unwrap_or_default();
        let (quantity, quote_quantity) = match in_money {
            true => (None, self.amount),
            false => (self.amount, None),
        };
        let raw = self.status.unwrap_or_default();
        let status = match raw.as_str() {
            "OPEN" if filled.is_zero() => OrderStatus::New,
            "OPEN" | "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
            "FILLED" => OrderStatus::Filled,
            "CANCELED"
            | "CANCELED_STP"
            | "CANCELED_TAKER_BAND"
            | "CANCELED_RPI"
            | "AUTO_CANCELED_REDUCE_ONLY"
            | "AUTO_CANCELED_LIQUIDATION"
            | "DELISTING" => OrderStatus::Cancelled,
            "" => match listing {
                Listing::Open if filled.is_zero() => OrderStatus::New,
                Listing::Open => OrderStatus::PartiallyFilled,
                Listing::Done if quantity.is_some_and(|quantity| filled >= quantity) => {
                    OrderStatus::Filled
                }
                Listing::Done => OrderStatus::Cancelled,
            },
            _ => OrderStatus::Unknown,
        };
        let mut order = Order::new(self.id, symbol, side, status, raw);
        order.client_order_id = self.client_order_id;
        order.order_type = Some(match (shape.stop, shape.market) {
            (false, true) => OrderType::Market,
            (false, false) => OrderType::Limit,
            (true, true) => OrderType::StopMarket,
            (true, false) => OrderType::StopLimit,
        });
        order.price = self.price.filter(|price| !price.is_zero());
        order.trigger_price = self.activation_price.filter(|price| !price.is_zero());
        order.quantity = quantity;
        order.quote_quantity = quote_quantity;
        order.filled = filled;
        order.avg_price = self
            .deal_money
            .filter(|_| !filled.is_zero())
            .and_then(|money| money.checked_div(filled))
            .map(|price| price.normalize());
        // Only contracts have one fee currency for both sides.
        order.fee = self
            .deal_fee
            .filter(|fee| !fee.is_zero())
            .and_then(|amount| {
                let asset = self
                    .fee_asset
                    .filter(|asset| !asset.is_empty())
                    .or_else(|| native.ends_with(PERP).then(|| "USDT".to_string()))?;
                Some(Fee { amount, asset })
            });
        order.time_in_force = Some(match (self.post_only, self.ioc) {
            (true, _) => TimeInForce::PostOnly,
            (false, true) => TimeInForce::IOC,
            (false, false) => TimeInForce::GTC,
        });
        order.reduce_only = self.reduce_only;
        let created = self.ctime.or(self.timestamp);
        order.created_us = created;
        order.updated_us = self.mtime.or(self.ftime).or(created);
        Ok(order)
    }
}

/// An executed trade of the account, over REST.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DealRow {
    #[serde(with = "num::text")]
    id: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(default)]
    market: Option<String>,
    #[serde(with = "num::secs")]
    pub(crate) time: i64,
    side: String,
    #[serde(default)]
    role: Option<u8>,
    #[serde(with = "num::dec")]
    amount: Decimal,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    fee_asset: Option<String>,
}

impl DealRow {
    /// The private stream sends a trade as a list of values.
    pub(crate) fn pushed(values: &[Value]) -> ExchangeResult<Self> {
        let [id, time, market, order_id, price, amount, fee, client, side, role, fee_asset, ..] =
            values
        else {
            let message = format!("a trade of {} values", values.len());
            return Err(ExchangeError::invalid_response(NAME, message));
        };
        let side = match side.as_u64() {
            Some(1) => "sell",
            Some(2) => "buy",
            _ => {
                let message = format!("unknown side {side}");
                return Err(ExchangeError::invalid_response(NAME, message));
            }
        };
        let row = serde_json::json!({
            "id": id, "time": time, "market": market, "orderId": order_id,
            "price": price, "amount": amount, "fee": fee,
            "clientOrderId": client, "side": side, "role": role,
            "feeAsset": fee_asset,
        });
        serde_json::from_value(row)
            .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
    }

    pub(crate) fn id(&self) -> String {
        self.id.clone()
    }

    pub(crate) fn fill(self, names: Names<'_>, market: Option<&str>) -> ExchangeResult<Fill> {
        let native = self
            .market
            .as_deref()
            .or(market)
            .ok_or_else(|| ExchangeError::invalid_response(NAME, "a fill without a market"))?;
        Ok(Fill {
            fill_id: self.id,
            order_id: self.order_id,
            client_order_id: self.client_order_id,
            symbol: names.unified(native),
            side: side_named(&self.side)?,
            price: self.price,
            quantity: self.amount,
            fee: fee(self.fee, self.fee_asset),
            is_maker: self.role.map(|role| role == 1),
            ts_us: self.time,
        })
    }
}

pub(crate) fn fee(amount: Option<Decimal>, asset: Option<String>) -> Option<Fee> {
    Some(Fee {
        amount: amount?,
        asset: asset.filter(|asset| !asset.is_empty())?,
    })
}

#[derive(Deserialize)]
pub(crate) struct SpotBalance {
    #[serde(with = "num::dec")]
    available: Decimal,
    #[serde(with = "num::dec")]
    freeze: Decimal,
}

pub(crate) fn spot_balances(rows: BTreeMap<String, SpotBalance>) -> Balances {
    Balances {
        assets: rows
            .into_iter()
            .map(|(asset, row)| AssetBalance {
                asset,
                total: row.available + row.freeze,
                available: row.available,
            })
            .collect(),
        equity: None,
        available: None,
        currency: None,
    }
}

/// A row of the collateral balance summary.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CollateralRow {
    asset: String,
    #[serde(with = "num::dec")]
    balance: Decimal,
    #[serde(with = "num::dec")]
    available_without_borrow: Decimal,
}

/// The collateral account as a whole.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CollateralSummary {
    #[serde(default, with = "num::dec_opt")]
    equity: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    free_margin: Option<Decimal>,
}

pub(crate) fn collateral_balances(
    rows: Vec<CollateralRow>,
    summary: CollateralSummary,
) -> Balances {
    Balances {
        assets: rows
            .into_iter()
            .map(|row| AssetBalance {
                asset: row.asset,
                total: row.balance,
                available: row.available_without_borrow,
            })
            .collect(),
        equity: summary.equity,
        available: summary.free_margin,
        currency: Some("USDT".to_string()),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    market: String,
    #[serde(with = "num::dec")]
    amount: Decimal,
    #[serde(default, with = "num::dec_opt")]
    base_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    margin: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    unrealized_pnl: Option<Decimal>,
    #[serde(default)]
    position_side: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    liquidation_price: Option<Decimal>,
    #[serde(default, with = "num::secs_opt")]
    modify_date: Option<i64>,
}

impl PositionRow {
    /// `None` for an empty position. `leverage` is the one of the account.
    pub(crate) fn position(self, names: Names<'_>, leverage: Option<Decimal>) -> Option<Position> {
        if self.amount.is_zero() {
            return None;
        }
        let (side, hedged) = match self.position_side.as_deref() {
            Some("LONG") => (PositionSide::Long, true),
            Some("SHORT") => (PositionSide::Short, true),
            // One-way: the sign of the size is the side.
            _ if self.amount.is_sign_negative() => (PositionSide::Short, false),
            _ => (PositionSide::Long, false),
        };
        Some(Position {
            symbol: names.unified(&self.market),
            side,
            quantity: self.amount.abs(),
            entry_price: self.base_price,
            mark_price: None,
            liquidation_price: self
                .liquidation_price
                .filter(|price| *price > Decimal::ZERO),
            leverage,
            margin_mode: Some(MarginMode::Cross),
            margin: self.margin,
            unrealized_pnl: self.unrealized_pnl,
            hedged,
            updated_us: self.modify_date,
        })
    }
}
