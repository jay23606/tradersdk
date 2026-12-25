//! Answers of Bithumb and what they mean.

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;

use crate::config::NAME;
use crate::num::{dec, dec_opt, time_us};

fn unreadable(what: &str, value: &str) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("{what}: {value:?}"))
}

fn time(text: &str) -> ExchangeResult<i64> {
    time_us(text).ok_or_else(|| unreadable("time", text))
}

pub(crate) fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "bid" | "buy" => Ok(OrderSide::Buy),
        "ask" | "sell" => Ok(OrderSide::Sell),
        other => Err(unreadable("side", other)),
    }
}

/// The side of a trade is the side of the taker.
pub(crate) fn taker(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "BID" => Ok(OrderSide::Buy),
        "ASK" => Ok(OrderSide::Sell),
        other => Err(unreadable("side of a trade", other)),
    }
}

#[derive(Deserialize)]
pub(crate) struct MarketRow {
    pub market: String,
}

impl MarketRow {
    /// A market is named quote first: `KRW-BTC` is bitcoin for won.
    pub fn instrument(&self) -> ExchangeResult<Instrument> {
        let (quote, base) = self
            .market
            .split_once('-')
            .filter(|(quote, base)| !quote.is_empty() && !base.is_empty())
            .ok_or_else(|| unreadable("market", &self.market))?;
        let mut instrument = Instrument::spot(self.market.clone(), base, quote);
        let satoshi = Decimal::new(1, 8);
        instrument.qty_step = satoshi;
        match quote {
            "KRW" => {
                instrument.price_rule = PriceRule::Bands(krw_bands());
                instrument.quote_step = Decimal::ONE;
                instrument.min_notional = Some(Decimal::from(5_000));
            }
            "BTC" => {
                instrument.price_rule = PriceRule::Tick(satoshi);
                instrument.quote_step = satoshi;
                instrument.min_notional = Some(Decimal::new(2, 4));
            }
            _ => return Err(unreadable("quote currency", quote)),
        }
        Ok(instrument)
    }
}

/// The price steps of the won market.
fn krw_bands() -> Vec<PriceBand> {
    // From this price on, the tick as a number and its decimals.
    let bands: [(i64, i64, u32); 10] = [
        (0, 1, 4),
        (1, 1, 3),
        (10, 1, 2),
        (100, 1, 0),
        (5_000, 5, 0),
        (10_000, 10, 0),
        (50_000, 50, 0),
        (100_000, 100, 0),
        (500_000, 500, 0),
        (1_000_000, 1_000, 0),
    ];
    bands
        .into_iter()
        .map(|(from, tick, decimals)| PriceBand {
            from: Decimal::from(from),
            tick: Decimal::new(tick, decimals),
        })
        .collect()
}

#[derive(Deserialize)]
pub(crate) struct TickerRow {
    #[serde(deserialize_with = "dec")]
    pub trade_price: Decimal,
    #[serde(default, deserialize_with = "dec_opt")]
    pub acc_trade_volume_24h: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    pub acc_trade_price_24h: Option<Decimal>,
    pub timestamp: Option<i64>,
}

#[derive(Deserialize)]
pub(crate) struct Unit {
    #[serde(deserialize_with = "dec")]
    ask_price: Decimal,
    #[serde(deserialize_with = "dec")]
    bid_price: Decimal,
    #[serde(deserialize_with = "dec")]
    ask_size: Decimal,
    #[serde(deserialize_with = "dec")]
    bid_size: Decimal,
}

/// An order book, of the HTTP API and of the stream.
#[derive(Deserialize)]
pub(crate) struct BookRow {
    pub timestamp: i64,
    pub orderbook_units: Vec<Unit>,
}

impl BookRow {
    /// Bids and asks, best first. Sizes smaller than the four decimals that
    /// the book shows read as zero and are left out.
    pub fn sides(&self) -> (Vec<BookLevel>, Vec<BookLevel>) {
        let level = |price: Decimal, quantity: Decimal| {
            (price > Decimal::ZERO && quantity > Decimal::ZERO)
                .then_some(BookLevel { price, quantity })
        };
        let units = &self.orderbook_units;
        let bids = units.iter().filter_map(|u| level(u.bid_price, u.bid_size));
        let asks = units.iter().filter_map(|u| level(u.ask_price, u.ask_size));
        (bids.collect(), asks.collect())
    }
}

/// A public trade, of the HTTP API and of the stream.
#[derive(Deserialize)]
pub(crate) struct TradeRow {
    /// Milliseconds. The stream names it `trade_timestamp`.
    pub trade_timestamp: Option<i64>,
    pub timestamp: Option<i64>,
    #[serde(deserialize_with = "dec")]
    pub trade_price: Decimal,
    #[serde(deserialize_with = "dec")]
    pub trade_volume: Decimal,
    pub ask_bid: String,
    pub sequential_id: Box<RawValue>,
}

impl TradeRow {
    pub fn id(&self) -> String {
        self.sequential_id.get().trim_matches('"').to_owned()
    }

    pub fn time_ms(&self) -> ExchangeResult<i64> {
        self.trade_timestamp
            .or(self.timestamp)
            .ok_or_else(|| unreadable("trade without a time", &self.id()))
    }

    pub fn trade(&self, symbol: String) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: Some(self.id()),
            symbol,
            price: self.trade_price,
            quantity: self.trade_volume,
            side: taker(&self.ask_bid)?,
            ts_us: self.time_ms()? * 1_000,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct CandleRow {
    candle_date_time_utc: String,
    #[serde(deserialize_with = "dec")]
    opening_price: Decimal,
    #[serde(deserialize_with = "dec")]
    high_price: Decimal,
    #[serde(deserialize_with = "dec")]
    low_price: Decimal,
    #[serde(deserialize_with = "dec")]
    trade_price: Decimal,
    #[serde(deserialize_with = "dec")]
    candle_acc_trade_volume: Decimal,
    #[serde(default, deserialize_with = "dec_opt")]
    candle_acc_trade_price: Option<Decimal>,
}

impl CandleRow {
    pub fn candle(self) -> ExchangeResult<Candle> {
        Ok(Candle {
            open_us: time(&self.candle_date_time_utc)?,
            open: self.opening_price,
            high: self.high_price,
            low: self.low_price,
            close: self.trade_price,
            volume: self.candle_acc_trade_volume,
            turnover: self.candle_acc_trade_price,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct AccountRow {
    currency: String,
    #[serde(deserialize_with = "dec")]
    balance: Decimal,
    #[serde(deserialize_with = "dec")]
    locked: Decimal,
}

impl AccountRow {
    /// `balance` is what is free, the part in open orders comes on top.
    pub fn balance(self) -> AssetBalance {
        AssetBalance {
            total: self.balance + self.locked,
            available: self.balance,
            asset: self.currency,
        }
    }
}

/// The answer that says which order was made or cancelled.
#[derive(Deserialize)]
pub(crate) struct Created {
    pub order_id: String,
}

/// An execution in the answer about one order.
#[derive(Deserialize)]
pub(crate) struct Execution {
    pub uuid: String,
    #[serde(deserialize_with = "dec")]
    price: Decimal,
    #[serde(deserialize_with = "dec")]
    volume: Decimal,
    created_at: String,
}

/// An order. The lists of `/v2` and the single one of `/v1` name two fields
/// differently.
#[derive(Deserialize)]
pub(crate) struct OrderRow {
    #[serde(alias = "uuid")]
    pub order_id: String,
    pub client_order_id: Option<String>,
    pub market: String,
    side: String,
    #[serde(alias = "ord_type")]
    order_type: String,
    state: String,
    #[serde(default, deserialize_with = "dec_opt")]
    price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    volume: Option<Decimal>,
    #[serde(deserialize_with = "dec")]
    pub executed_volume: Decimal,
    #[serde(default, deserialize_with = "dec_opt")]
    executed_funds: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    paid_fee: Option<Decimal>,
    time_in_force: Option<String>,
    created_at: String,
    #[serde(default)]
    pub trades: Vec<Execution>,
}

impl OrderRow {
    pub fn created_us(&self) -> i64 {
        time_us(&self.created_at).unwrap_or_default()
    }

    fn status(&self) -> OrderStatus {
        let filled = self.executed_volume;
        match self.state.as_str() {
            "wait" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
            "wait" => OrderStatus::New,
            "watch" => OrderStatus::Pending,
            // What a time in force or self-trade prevention left open is
            // cancelled, also when the state says done.
            "done" if filled.is_zero() || self.volume.is_some_and(|size| filled < size) => {
                OrderStatus::Cancelled
            }
            "done" => OrderStatus::Filled,
            "cancel" => OrderStatus::Cancelled,
            _ => OrderStatus::Unknown,
        }
    }

    pub fn order(&self, symbol: String) -> ExchangeResult<Order> {
        let mut order = Order::new(
            self.order_id.clone(),
            symbol,
            side(&self.side)?,
            self.status(),
            self.state.clone(),
        );
        order.client_order_id = self.client_order_id.clone();
        order.order_type = match self.order_type.as_str() {
            "limit" => Some(OrderType::Limit),
            "price" | "market" => Some(OrderType::Market),
            _ => None,
        };
        // The `price` of a market buy is the sum that it spends.
        match self.order_type.as_str() {
            "price" => order.quote_quantity = self.price,
            "limit" => order.price = self.price,
            _ => {}
        }
        order.quantity = self.volume.filter(|size| !size.is_zero());
        order.filled = self.executed_volume;
        order.avg_price = self
            .executed_funds
            .filter(|_| self.executed_volume > Decimal::ZERO)
            .and_then(|funds| funds.checked_div(self.executed_volume))
            .filter(|price| !price.is_zero());
        order.fee = self
            .paid_fee
            .filter(|fee| !fee.is_zero())
            .map(|amount| Fee {
                amount,
                asset: quote_of(&self.market),
            });
        order.time_in_force = match self.time_in_force.as_deref() {
            Some("ioc") => Some(TimeInForce::IOC),
            Some("fok") => Some(TimeInForce::FOK),
            Some("post_only") => Some(TimeInForce::PostOnly),
            None if self.order_type == "limit" => Some(TimeInForce::GTC),
            _ => None,
        };
        order.created_us = Some(time(&self.created_at)?);
        Ok(order)
    }

    /// The executions of the order. Bithumb does not say the fee of each.
    pub fn fills(&self, symbol: &str) -> ExchangeResult<Vec<Fill>> {
        self.trades
            .iter()
            .map(|trade| {
                Ok(Fill {
                    fill_id: trade.uuid.clone(),
                    order_id: self.order_id.clone(),
                    client_order_id: self.client_order_id.clone(),
                    symbol: symbol.to_owned(),
                    side: side(&self.side)?,
                    price: trade.price,
                    quantity: trade.volume,
                    fee: None,
                    is_maker: None,
                    ts_us: time(&trade.created_at)?,
                })
            })
            .collect()
    }
}

/// Fees are paid in the quote currency, the first part of the market name.
pub(crate) fn quote_of(market: &str) -> String {
    market.split('-').next().unwrap_or_default().to_owned()
}
