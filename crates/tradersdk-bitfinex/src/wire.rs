//! The arrays that Bitfinex answers with, and what they mean.
//!
//! Rows have no field names, so a value is found by its place in the array.

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::num::{decimal_from_f64, parse_decimal};

use crate::config::{NAME, TEST_PREFIX};

/// The flag of an order that may only reduce a position.
pub(crate) const REDUCE_ONLY: i64 = 1024;
/// The flag of an order that must not take from the book.
pub(crate) const POST_ONLY: i64 = 4096;

/// Spot order types start with this, those of contracts and margin do not.
pub(crate) const SPOT_TYPE: &str = "EXCHANGE ";

pub(crate) fn unreadable(what: &str) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("unreadable {what}"))
}

/// The rows of a list.
pub(crate) fn rows<'a>(value: &'a Value, what: &str) -> ExchangeResult<&'a [Value]> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| unreadable(what))
}

/// The number at a place. `None` when there is none.
pub(crate) fn dec(value: &Value) -> Option<Decimal> {
    match value {
        Value::Number(number) => match number.as_i64() {
            Some(whole) => Some(Decimal::from(whole)),
            None => number.as_f64().and_then(decimal_from_f64),
        },
        Value::String(text) => parse_decimal(text),
        _ => None,
    }
}

/// A number that a row cannot do without.
pub(crate) fn need(value: &Value, what: &str) -> ExchangeResult<Decimal> {
    dec(value).ok_or_else(|| unreadable(what))
}

/// A whole number. Some come as text.
pub(crate) fn int(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

pub(crate) fn text<'a>(value: &'a Value, what: &str) -> ExchangeResult<&'a str> {
    value.as_str().ok_or_else(|| unreadable(what))
}

/// A time in milliseconds, as microseconds.
pub(crate) fn time_us(value: &Value) -> Option<i64> {
    int(value)
        .filter(|ms| *ms > 0)
        .and_then(|ms| ms.checked_mul(1_000))
}

pub(crate) fn need_time(value: &Value, what: &str) -> ExchangeResult<i64> {
    time_us(value).ok_or_else(|| unreadable(what))
}

/// The UTC day of a moment as `YYYY-MM-DD`. A client order id is unique for a
/// day, and requests that use one have to name the day.
pub(crate) fn day(time_us: i64) -> String {
    // The civil calendar from a count of days, after Howard Hinnant.
    let days = time_us.div_euclid(86_400_000_000) + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days.rem_euclid(146_097);
    let year_of_era = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

/// The names that Bitfinex gives to currencies, such as `UST` for USDt.
#[derive(Debug, Default, Clone)]
pub(crate) struct Currencies(HashMap<String, String>);

impl Currencies {
    pub fn read(map: &Value) -> ExchangeResult<Self> {
        let pairs = rows(map, "currency map")?.iter().filter_map(|row| {
            let code = row[0].as_str()?.to_owned();
            Some((code, row[1].as_str()?.to_owned()))
        });
        Ok(Self(pairs.collect()))
    }

    /// The common name of a currency.
    pub fn name(&self, code: &str) -> String {
        if let Some(name) = self.0.get(code) {
            return name.to_uppercase();
        }
        let code = code.strip_prefix(TEST_PREFIX).unwrap_or(code);
        code.strip_suffix("F0").unwrap_or(code).to_uppercase()
    }
}

/// Whether a symbol names a perpetual: both sides are `F0` currencies.
pub(crate) fn is_contract(native: &str) -> bool {
    native.ends_with("F0")
}

/// The two currencies of a pair, `BTCUSD` or `BTCF0:USTF0`.
fn sides(pair: &str) -> Option<(&str, &str)> {
    pair.split_once(':').or_else(|| {
        let six = pair.len() == 6 && pair.is_ascii();
        six.then(|| pair.split_at(3))
    })
}

/// The instruments of a market from the lists of pairs and of their limits.
/// Paper trading has its own pairs, and live trading never gets them.
pub(crate) fn instruments(
    answer: &Value,
    market: MarketType,
    testnet: bool,
) -> ExchangeResult<(Vec<Instrument>, Currencies)> {
    let currencies = Currencies::read(&answer[2])?;
    let limits: HashMap<&str, &Value> = rows(&answer[1], "pair limits")?
        .iter()
        .filter_map(|row| Some((row[0].as_str()?, &row[1])))
        .collect();
    let mut found = Vec::new();
    for name in rows(&answer[0], "pair list")? {
        let Some(pair) = name.as_str() else {
            tracing::warn!("bitfinex: a pair without a name is left out");
            continue;
        };
        if pair.starts_with(TEST_PREFIX) != testnet {
            continue;
        }
        let Some((base, quote)) = sides(pair) else {
            tracing::warn!("bitfinex: {pair} is left out: not two currencies");
            continue;
        };
        let native = format!("t{pair}");
        let (base_name, quote_name) = (currencies.name(base), currencies.name(quote));
        let mut instrument = match market {
            MarketType::Spot => Instrument::spot(native, &base_name, &quote_name),
            // Settled in the quote currency.
            MarketType::Swap => Instrument::perp(native, &base_name, &quote_name, &quote_name),
        };
        instrument.price_rule = PriceRule::SignificantDigits {
            digits: 5,
            max_decimals: 8,
        };
        if let Some(limits) = limits.get(pair) {
            instrument.min_qty = dec(&limits[3]);
            instrument.max_qty = dec(&limits[4]);
            if market == MarketType::Swap {
                // The largest leverage is one over the initial margin.
                instrument.max_leverage = dec(&limits[8])
                    .filter(|margin| *margin > Decimal::ZERO)
                    .and_then(|margin| u32::try_from((Decimal::ONE / margin).floor()).ok());
            }
        }
        found.push(instrument);
    }
    Ok((found, currencies))
}

pub(crate) fn ticker(row: &Value, symbol: String) -> ExchangeResult<Ticker> {
    rows(row, "ticker")?;
    let last = dec(&row[6]);
    let open = last.zip(dec(&row[4])).map(|(last, change)| last - change);
    Ok(Ticker {
        symbol,
        bid: dec(&row[0]),
        ask: dec(&row[2]),
        last,
        volume_24h: dec(&row[7]),
        high_24h: dec(&row[8]),
        low_24h: dec(&row[9]),
        open_24h: open,
        ..Ticker::default()
    })
}

/// The mark price in the status row of a perpetual. The row has no index: the
/// spot price in it is that of a pair of Bitfinex itself.
pub(crate) fn mark_price(status: &Value) -> Option<Decimal> {
    dec(&status[15])
}

/// `[price, count, amount]` rows, a negative amount being an ask.
pub(crate) fn book(value: &Value, symbol: String, depth: usize) -> ExchangeResult<OrderBook> {
    let (mut bids, mut asks) = (Vec::new(), Vec::new());
    for row in rows(value, "order book")? {
        let price = need(&row[0], "book price")?;
        let amount = need(&row[2], "book amount")?;
        let quantity = amount.abs();
        let side = if amount.is_sign_negative() {
            &mut asks
        } else {
            &mut bids
        };
        side.push(BookLevel { price, quantity });
    }
    bids.sort_by_key(|level| std::cmp::Reverse(level.price));
    asks.sort_by_key(|level| level.price);
    bids.truncate(depth);
    asks.truncate(depth);
    Ok(OrderBook {
        symbol,
        bids,
        asks,
        sequence: None,
        ts_us: None,
    })
}

/// `[time, open, close, high, low, volume]`.
pub(crate) fn candle(row: &Value) -> ExchangeResult<Candle> {
    Ok(Candle {
        open_us: need_time(&row[0], "candle time")?,
        open: need(&row[1], "candle open")?,
        close: need(&row[2], "candle close")?,
        high: need(&row[3], "candle high")?,
        low: need(&row[4], "candle low")?,
        volume: need(&row[5], "candle volume")?,
        turnover: None,
    })
}

/// `[id, time, amount, price]`, a negative amount being a sale.
pub(crate) fn public_trade(row: &Value, symbol: &str) -> ExchangeResult<PublicTrade> {
    let amount = need(&row[2], "trade amount")?;
    Ok(PublicTrade {
        id: int(&row[0]).map(|id| id.to_string()),
        symbol: symbol.to_owned(),
        price: need(&row[3], "trade price")?,
        quantity: amount.abs(),
        side: side(amount),
        ts_us: need_time(&row[1], "trade time")?,
    })
}

pub(crate) fn side(amount: Decimal) -> OrderSide {
    if amount.is_sign_negative() {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    }
}

/// Instruments to read the rows of the account with.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    pub book: &'a InstrumentBook,
    pub market: MarketType,
}

impl Names<'_> {
    /// Whether an order or a fill is one of this market. Margin trading on spot
    /// pairs belongs to neither.
    fn covers(&self, symbol: &str, order_type: &str) -> bool {
        match self.market {
            MarketType::Swap => is_contract(symbol),
            MarketType::Spot => !is_contract(symbol) && order_type.starts_with(SPOT_TYPE),
        }
    }

    fn symbol(&self, native: &str) -> ExchangeResult<String> {
        Ok(self.book.find(NAME, native)?.symbol.clone())
    }

    /// An order row, `None` when it is of another market. `live` says that the
    /// row is of an order that is still open.
    pub fn order(&self, row: &Value, live: bool) -> ExchangeResult<Option<Order>> {
        let native = text(&row[3], "order symbol")?;
        let kind = text(&row[8], "order type")?;
        if !self.covers(native, kind) {
            return Ok(None);
        }
        let id = int(&row[0]).ok_or_else(|| unreadable("order id"))?;
        let remaining = need(&row[6], "order amount")?;
        let amount = need(&row[7], "order original amount")?;
        let filled = (amount.abs() - remaining.abs()).max(Decimal::ZERO);
        let raw = text(&row[13], "order status")?;
        let mut order = Order::new(
            id.to_string(),
            self.symbol(native)?,
            side(amount),
            status(raw, filled, live),
            raw,
        );
        let flags = int(&row[12]).unwrap_or_default();
        order.client_order_id = int(&row[2])
            .filter(|cid| *cid > 0)
            .map(|cid| cid.to_string());
        order.order_type = order_type(kind);
        let positive = |value: &Value| dec(value).filter(|number| *number > Decimal::ZERO);
        match order.order_type {
            // The price of a stop order is its trigger.
            Some(OrderType::StopMarket) => order.trigger_price = positive(&row[16]),
            Some(OrderType::StopLimit) => {
                order.trigger_price = positive(&row[16]);
                order.price = positive(&row[19]);
            }
            Some(OrderType::Limit) => order.price = positive(&row[16]),
            _ => {}
        }
        order.quantity = Some(amount.abs());
        order.filled = filled;
        order.avg_price = positive(&row[17]);
        order.time_in_force = time_in_force(kind, flags);
        order.reduce_only = flags & REDUCE_ONLY != 0;
        order.created_us = time_us(&row[4]);
        order.updated_us = time_us(&row[5]);
        Ok(Some(order))
    }

    /// A trade of the account, `None` when it is of another market.
    pub fn fill(&self, row: &Value, currencies: &Currencies) -> ExchangeResult<Option<Fill>> {
        let native = text(&row[1], "fill symbol")?;
        let kind = text(&row[6], "fill order type")?;
        if !self.covers(native, kind) {
            return Ok(None);
        }
        let amount = need(&row[4], "fill amount")?;
        // A fee that was paid is negative.
        let fee = dec(&row[9]).zip(row[10].as_str()).map(|(fee, asset)| Fee {
            amount: -fee,
            asset: currencies.name(asset),
        });
        let id = int(&row[0]).ok_or_else(|| unreadable("fill id"))?;
        let order = int(&row[3]).ok_or_else(|| unreadable("fill order id"))?;
        Ok(Some(Fill {
            fill_id: id.to_string(),
            order_id: order.to_string(),
            client_order_id: int(&row[11])
                .filter(|cid| *cid > 0)
                .map(|cid| cid.to_string()),
            symbol: self.symbol(native)?,
            side: side(amount),
            price: need(&row[5], "fill price")?,
            quantity: amount.abs(),
            fee,
            is_maker: int(&row[8]).map(|maker| maker > 0),
            ts_us: need_time(&row[2], "fill time")?,
        }))
    }

    /// A position row, `None` for a closed one or one that is not a perpetual.
    pub fn position(&self, row: &Value) -> ExchangeResult<Option<Position>> {
        let native = text(&row[0], "position symbol")?;
        let status = text(&row[1], "position status")?;
        if status != "ACTIVE" || !is_contract(native) || int(&row[15]) == Some(0) {
            return Ok(None);
        }
        let amount = need(&row[2], "position amount")?;
        if amount.is_zero() {
            return Ok(None);
        }
        Ok(Some(Position {
            symbol: self.symbol(native)?,
            side: match side(amount) {
                OrderSide::Buy => PositionSide::Long,
                OrderSide::Sell => PositionSide::Short,
            },
            quantity: amount.abs(),
            entry_price: dec(&row[3]),
            mark_price: None,
            liquidation_price: dec(&row[8]).filter(|price| *price > Decimal::ZERO),
            leverage: dec(&row[9]),
            margin_mode: None,
            margin: dec(&row[17]),
            unrealized_pnl: dec(&row[6]),
            hedged: false,
            updated_us: time_us(&row[13]),
        }))
    }
}

/// The wallet of a market: the exchange wallet for spot, the margin wallet for
/// contracts. A free amount that Bitfinex has not worked out counts as nothing.
pub(crate) fn balances(
    value: &Value,
    market: MarketType,
    currencies: &Currencies,
) -> ExchangeResult<Balances> {
    let wanted = match market {
        MarketType::Spot => "exchange",
        MarketType::Swap => "margin",
    };
    let mut assets: Vec<AssetBalance> = Vec::new();
    for row in rows(value, "wallets")? {
        if text(&row[0], "wallet type")? != wanted {
            continue;
        }
        let asset = currencies.name(text(&row[1], "wallet currency")?);
        let total = need(&row[2], "wallet balance")?;
        let available = dec(&row[4]).unwrap_or_default();
        match assets.iter_mut().find(|known| known.asset == asset) {
            Some(known) => {
                known.total += total;
                known.available += available;
            }
            None => assets.push(AssetBalance {
                asset,
                total,
                available,
            }),
        }
    }
    Ok(Balances {
        assets,
        equity: None,
        available: None,
        currency: None,
    })
}

/// The status is a text, such as `EXECUTED @ 107.6(-0.2)` or
/// `CANCELED was: PARTIALLY FILLED @ ..`: its start says what happened last.
pub(crate) fn status(raw: &str, filled: Decimal, live: bool) -> OrderStatus {
    let starts = |head: &str| raw.starts_with(head);
    if starts("ACTIVE") || starts("PARTIALLY FILLED") {
        match (live, filled.is_zero()) {
            (true, true) => OrderStatus::New,
            (true, false) => OrderStatus::PartiallyFilled,
            (false, _) if starts("ACTIVE") => OrderStatus::Unknown,
            (false, _) => OrderStatus::Cancelled,
        }
    } else if starts("EXECUTED") {
        OrderStatus::Filled
    } else if starts("CANCELED")
        || starts("POSTONLY CANCELED")
        || starts("FILLORKILL CANCELED")
        || starts("IOC CANCELED")
        || starts("RSN_")
    {
        OrderStatus::Cancelled
    } else if starts("INSUFFICIENT BALANCE") || starts("INSUFFICIENT MARGIN") {
        if filled.is_zero() {
            OrderStatus::Rejected
        } else {
            OrderStatus::Cancelled
        }
    } else {
        OrderStatus::Unknown
    }
}

fn order_type(kind: &str) -> Option<OrderType> {
    match kind.strip_prefix(SPOT_TYPE).unwrap_or(kind) {
        "MARKET" => Some(OrderType::Market),
        "LIMIT" | "FOK" | "IOC" => Some(OrderType::Limit),
        "STOP" => Some(OrderType::StopMarket),
        "STOP LIMIT" => Some(OrderType::StopLimit),
        "TRAILING STOP" => Some(OrderType::TrailingStop),
        _ => None,
    }
}

fn time_in_force(kind: &str, flags: i64) -> Option<TimeInForce> {
    Some(match kind.strip_prefix(SPOT_TYPE).unwrap_or(kind) {
        "FOK" => TimeInForce::FOK,
        "IOC" => TimeInForce::IOC,
        "LIMIT" | "STOP LIMIT" if flags & POST_ONLY != 0 => TimeInForce::PostOnly,
        "LIMIT" | "STOP LIMIT" => TimeInForce::GTC,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_of_the_calendar() {
        assert_eq!(day(0), "1970-01-01");
        assert_eq!(day(1_700_000_000_000_000), "2023-11-14");
        assert_eq!(day(1_709_164_800_000_000), "2024-02-29");
        assert_eq!(day(1_735_689_599_999_999), "2024-12-31");
        assert_eq!(day(1_735_689_600_000_000), "2025-01-01");
    }
}
