//! What Upbit sends, and how it reads into the common types.
//!
//! Numbers come as JSON numbers or as strings. Both are read from their text,
//! so none goes through a float.

use rust_decimal::Decimal;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;
use tradersdk_core::num::parse_decimal;

use crate::config::NAME;

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Num(pub Decimal);

impl<'de> Deserialize<'de> for Num {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        parse_decimal(raw.get().trim_matches('"'))
            .map(Num)
            .ok_or_else(|| D::Error::custom(format!("{} is not a number", raw.get())))
    }
}

/// The value of a field that may be missing, zero counting as missing.
fn positive(value: Option<Num>) -> Option<Decimal> {
    value
        .map(|Num(value)| value)
        .filter(|value| !value.is_zero())
}

const SECOND: i64 = 1_000_000;

/// Days from 1970-01-01 to a date of the Gregorian calendar.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year.rem_euclid(400);
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days.rem_euclid(146_097);
    let year_of_era = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    (year_of_era + era * 400 + i64::from(month <= 2), month, day)
}

/// Seconds east of UTC of `+09:00` or `Z`.
fn zone_seconds(zone: &str) -> Option<i64> {
    if zone == "Z" {
        return Some(0);
    }
    let (sign, rest) = match zone.split_at_checked(1)? {
        ("+", rest) => (1, rest),
        ("-", rest) => (-1, rest),
        _ => return None,
    };
    let (hours, minutes) = rest.split_once(':')?;
    Some(sign * (hours.parse::<i64>().ok()? * 3600 + minutes.parse::<i64>().ok()? * 60))
}

/// Microseconds of an ISO 8601 time. A time without a zone is read as UTC only
/// when `bare_is_utc`: the candle fields named `_utc` are written that way.
pub(crate) fn iso_us(text: &str, bare_is_utc: bool) -> Option<i64> {
    let (date, rest) = text.split_once('T')?;
    let (time, zone) = match rest.find(['Z', '+', '-']) {
        Some(at) => rest.split_at(at),
        None if bare_is_utc => (rest, "Z"),
        None => return None,
    };
    let mut date = date.split('-').map(|part| part.parse::<i64>().ok());
    let (year, month, day) = (date.next()??, date.next()??, date.next()??);
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut time = time.split(':').map(|part| part.parse::<i64>().ok());
    let (hour, minute, second) = (time.next()??, time.next()??, time.next()??);
    let mut micros = 0;
    let mut scale = 100_000;
    for digit in fraction.chars() {
        micros += i64::from(digit.to_digit(10)?) * scale;
        scale /= 10;
    }
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second
        - zone_seconds(zone)?;
    Some(seconds * SECOND + micros)
}

/// The ISO 8601 text of a time, to the second.
pub(crate) fn iso(us: i64) -> String {
    let seconds = us.div_euclid(SECOND);
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    let of_day = seconds.rem_euclid(86_400);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        of_day / 3600,
        of_day / 60 % 60,
        of_day % 60
    )
}

/// The common symbol of an Upbit market: `KRW-BTC` is `BTC/KRW`.
pub(crate) fn symbol(market: &str) -> ExchangeResult<String> {
    let (base, quote) = assets(market)?;
    Ok(format!("{base}/{quote}"))
}

/// Base and quote of a market.
pub(crate) fn assets(market: &str) -> ExchangeResult<(&str, &str)> {
    market
        .split_once('-')
        .filter(|(quote, base)| !quote.is_empty() && !base.is_empty())
        .map(|(quote, base)| (base, quote))
        .ok_or_else(|| ExchangeError::invalid_response(NAME, format!("market {market:?}")))
}

/// Price steps of a quote currency, as `(price from, step)`. They are the
/// tables of the "KRW market info" and "BTC, USDT market info" pages and of the
/// regional sites; each matched `/v1/orderbook/instruments` for every market.
fn bands(quote: &str) -> Option<&'static str> {
    Some(match quote {
        "KRW" => {
            "1000000:1000 500000:500 100000:100 50000:50 10000:10 5000:5 100:1 10:0.1 \
             1:0.01 0.1:0.001 0.01:0.0001 0.001:0.00001 0.0001:0.000001 0.00001:0.0000001 \
             0:0.00000001"
        }
        "SGD" => {
            "1000:1 100:0.1 10:0.01 1:0.001 0.1:0.0001 0.01:0.00001 0.001:0.000001 \
             0.0001:0.0000001 0:0.00000001"
        }
        "IDR" => {
            "20000000:10000 10000000:5000 5000000:1000 1000000:500 100000:100 10000:50 \
             1000:10 100:1 0:0.1"
        }
        "THB" => {
            "50000:20 25000:10 10000:5 1000:1 100:0.1 10:0.01 1:0.001 0.1:0.0001 \
             0.01:0.00001 0:0.000001"
        }
        "USDT" => {
            "10:0.01 1:0.001 0.1:0.0001 0.01:0.00001 0.001:0.000001 0.0001:0.0000001 \
             0:0.00000001"
        }
        "BTC" => "0:0.00000001",
        _ => return None,
    })
}

fn price_rule(quote: &str) -> Option<PriceRule> {
    let mut steps = bands(quote)?
        .split_whitespace()
        .map(|band| {
            let (from, tick) = band.split_once(':')?;
            Some(PriceBand {
                from: parse_decimal(from)?,
                tick: parse_decimal(tick)?,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    steps.sort_by_key(|band| band.from);
    Some(PriceRule::Bands(steps))
}

/// Smallest value of an order, where Upbit documents one.
fn min_notional(quote: &str) -> Option<Decimal> {
    match quote {
        "KRW" => Some(Decimal::from(5_000)),
        "USDT" => Some(Decimal::new(5, 1)),
        "BTC" => Some(Decimal::new(5, 5)),
        _ => None,
    }
}

#[derive(Deserialize)]
pub(crate) struct MarketRow {
    market: String,
}

impl MarketRow {
    pub fn name(&self) -> &str {
        &self.market
    }

    pub fn instrument(&self) -> ExchangeResult<Instrument> {
        let (base, quote) = assets(&self.market)?;
        let mut instrument = Instrument::spot(self.market.clone(), base, quote);
        instrument.price_rule = price_rule(quote).ok_or_else(|| {
            ExchangeError::invalid_response(NAME, format!("price steps of {quote} are not known"))
        })?;
        instrument.min_notional = min_notional(quote);
        Ok(instrument)
    }
}

#[derive(Deserialize)]
pub(crate) struct TickerRow {
    trade_price: Option<Num>,
    acc_trade_volume_24h: Option<Num>,
    acc_trade_price_24h: Option<Num>,
    timestamp: i64,
}

impl TickerRow {
    pub fn ticker(self, symbol: &str) -> Ticker {
        Ticker {
            symbol: symbol.to_owned(),
            last: positive(self.trade_price),
            volume_24h: self.acc_trade_volume_24h.map(|Num(value)| value),
            turnover_24h: self.acc_trade_price_24h.map(|Num(value)| value),
            ts_us: Some(self.timestamp * 1_000),
            // The high, low and open of the answer are of the day since
            // 00:00 UTC, not of 24 hours, and there is no bid or ask.
            ..Ticker::default()
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Unit {
    pub ask_price: Num,
    pub bid_price: Num,
    pub ask_size: Num,
    pub bid_size: Num,
}

#[derive(Deserialize)]
pub(crate) struct BookRow {
    pub timestamp: i64,
    pub orderbook_units: Vec<Unit>,
}

impl BookRow {
    pub fn book(self, symbol: &str) -> OrderBook {
        let level = |price: Num, quantity: Num| {
            (!quantity.0.is_zero() && !price.0.is_zero()).then_some(BookLevel {
                price: price.0,
                quantity: quantity.0,
            })
        };
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        // One side can be shorter than the other: its rows are filled with zeros.
        for unit in self.orderbook_units {
            bids.extend(level(unit.bid_price, unit.bid_size));
            asks.extend(level(unit.ask_price, unit.ask_size));
        }
        OrderBook {
            symbol: symbol.to_owned(),
            bids,
            asks,
            sequence: None,
            ts_us: Some(self.timestamp * 1_000),
        }
    }
}

/// The side of the taker: `BID` is a buy.
pub(crate) fn taker_side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "BID" | "bid" => Ok(OrderSide::Buy),
        "ASK" | "ask" => Ok(OrderSide::Sell),
        other => Err(ExchangeError::invalid_response(
            NAME,
            format!("side {other:?}"),
        )),
    }
}

#[derive(Deserialize)]
pub(crate) struct TradeRow {
    pub timestamp: i64,
    pub trade_price: Num,
    pub trade_volume: Num,
    pub ask_bid: String,
    /// Larger than 2^53, so it is kept as text.
    pub sequential_id: Box<RawValue>,
}

impl TradeRow {
    pub fn trade(self, symbol: &str) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: Some(self.sequential_id.get().to_owned()),
            symbol: symbol.to_owned(),
            price: self.trade_price.0,
            quantity: self.trade_volume.0,
            side: taker_side(&self.ask_bid)?,
            ts_us: self.timestamp * 1_000,
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct CandleRow {
    candle_date_time_utc: String,
    opening_price: Num,
    high_price: Num,
    low_price: Num,
    trade_price: Num,
    candle_acc_trade_volume: Num,
    candle_acc_trade_price: Option<Num>,
}

impl CandleRow {
    pub fn candle(self) -> ExchangeResult<Candle> {
        let open_us = iso_us(&self.candle_date_time_utc, true).ok_or_else(|| {
            ExchangeError::invalid_response(NAME, "a candle with an unreadable time")
        })?;
        Ok(Candle {
            open_us,
            open: self.opening_price.0,
            high: self.high_price.0,
            low: self.low_price.0,
            close: self.trade_price.0,
            volume: self.candle_acc_trade_volume.0,
            turnover: self.candle_acc_trade_price.map(|Num(value)| value),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct AccountRow {
    currency: String,
    balance: Num,
    locked: Num,
}

impl AccountRow {
    pub fn balance(self) -> AssetBalance {
        AssetBalance {
            asset: self.currency,
            total: self.balance.0 + self.locked.0,
            available: self.balance.0,
        }
    }
}

/// An execution inside the answer about one order.
#[derive(Deserialize)]
struct OrderTrade {
    price: Num,
    volume: Num,
}

#[derive(Deserialize)]
pub(crate) struct OrderRow {
    pub market: String,
    pub uuid: String,
    side: String,
    pub ord_type: String,
    pub price: Option<Num>,
    state: String,
    #[serde(default)]
    created_at: Option<String>,
    pub volume: Option<Num>,
    pub executed_volume: Option<Num>,
    paid_fee: Option<Num>,
    executed_funds: Option<Num>,
    pub identifier: Option<String>,
    pub time_in_force: Option<String>,
    pub smp_type: Option<String>,
    #[serde(default)]
    trades: Vec<OrderTrade>,
}

pub(crate) fn time_in_force(text: Option<&str>) -> Option<TimeInForce> {
    match text {
        Some("ioc") => Some(TimeInForce::IOC),
        Some("fok") => Some(TimeInForce::FOK),
        Some("post_only") => Some(TimeInForce::PostOnly),
        _ => None,
    }
}

pub(crate) fn order_type(text: &str) -> Option<OrderType> {
    match text {
        "limit" => Some(OrderType::Limit),
        // A buy for an amount of the quote currency, a sell of an amount of
        // coins, and the order at the best price of the book.
        "price" | "market" | "best" => Some(OrderType::Market),
        _ => None,
    }
}

impl OrderRow {
    pub fn created_us(&self) -> Option<i64> {
        self.created_at
            .as_deref()
            .and_then(|text| iso_us(text, false))
    }

    fn status(&self, filled: Decimal) -> OrderStatus {
        match self.state.as_str() {
            "wait" if filled.is_zero() => OrderStatus::New,
            "wait" => OrderStatus::PartiallyFilled,
            // A reserved order that waits for its trigger.
            "watch" => OrderStatus::Pending,
            "done" => OrderStatus::Filled,
            // Also a market buy whose rest was too small to fill.
            "cancel" => OrderStatus::Cancelled,
            _ => OrderStatus::Unknown,
        }
    }

    pub fn order(&self) -> ExchangeResult<Order> {
        let filled = self
            .executed_volume
            .map(|Num(value)| value)
            .unwrap_or_default();
        let mut order = Order::new(
            self.uuid.clone(),
            symbol(&self.market)?,
            taker_side(&self.side)?,
            self.status(filled),
            self.state.clone(),
        );
        order.client_order_id = self.identifier.clone().filter(|id| !id.is_empty());
        order.order_type = order_type(&self.ord_type);
        match order.order_type {
            Some(OrderType::Limit) => {
                order.price = positive(self.price);
                order.quantity = positive(self.volume);
                order.time_in_force =
                    Some(time_in_force(self.time_in_force.as_deref()).unwrap_or(TimeInForce::GTC));
            }
            _ => {
                order.quantity = positive(self.volume);
                // The price of a market order is the amount of the quote
                // currency it spends.
                if order.quantity.is_none() {
                    order.quote_quantity = positive(self.price);
                }
                order.time_in_force = time_in_force(self.time_in_force.as_deref());
            }
        }
        order.filled = filled;
        if !filled.is_zero() {
            let funds = positive(self.executed_funds).or_else(|| {
                let funds: Decimal = self.trades.iter().map(|t| t.price.0 * t.volume.0).sum();
                let volume: Decimal = self.trades.iter().map(|t| t.volume.0).sum();
                // Only a list with every execution gives the average.
                (volume == filled).then_some(funds)
            });
            order.avg_price = funds.map(|funds| (funds / filled).normalize());
        }
        order.fee = positive(self.paid_fee).map(|amount| Fee {
            amount,
            asset: assets(&self.market).map_or_else(|_| String::new(), |(_, q)| q.to_owned()),
        });
        order.created_us = self.created_us();
        Ok(order)
    }
}

#[derive(Deserialize)]
pub(crate) struct Replaced {
    pub new_order_uuid: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct CancelCount {
    pub count: usize,
}

#[derive(Deserialize)]
pub(crate) struct CancelledAll {
    pub success: CancelCount,
    pub failed: CancelCount,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_with_a_zone_are_read() {
        // `date -u -d 2025-08-09T07:44:00Z +%s` prints 1754725440.
        let us = 1_754_725_440 * SECOND;
        assert_eq!(iso_us("2025-08-09T16:44:00+09:00", false), Some(us));
        assert_eq!(iso_us("2025-08-09T07:44:00Z", false), Some(us));
        assert_eq!(iso_us("2025-08-09T07:44:00.000001Z", false), Some(us + 1));
        assert_eq!(iso_us("2025-08-09T07:44:00", true), Some(us));
        assert_eq!(iso_us("2025-08-09T07:44:00", false), None);
        assert_eq!(iso(us + 999_999), "2025-08-09T07:44:00Z");
        assert_eq!(iso(0), "1970-01-01T00:00:00Z");
    }

    #[test]
    fn numbers_are_read_from_their_text() {
        let Num(value) = serde_json::from_str("0.1000000000000000000001").unwrap();
        assert_eq!(value.to_string(), "0.1000000000000000000001");
        let Num(value) = serde_json::from_str("\"1.0E-8\"").unwrap();
        assert_eq!(value, Decimal::new(1, 8));
    }
}
