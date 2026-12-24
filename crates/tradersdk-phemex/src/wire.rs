//! What Phemex sends and how it becomes the types of the exchange interface.
//!
//! The three markets name the same things differently and count them in
//! different units. Spot and inverse perpetuals send scaled integers, with
//! names that end in `Ev` or `Ep`. USDT and USDC perpetuals send decimal text,
//! with names that end in `Rv`, `Rq` or `Rp`.

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::num::parse_decimal;

use crate::config::NAME;

pub(crate) fn unreadable(message: impl Into<String>) -> ExchangeError {
    ExchangeError::invalid_response(NAME, message.into())
}

/// The rows of an answer: a list, an object with `rows`, or one row.
pub(crate) fn rows(answer: &Value) -> ExchangeResult<Vec<&Value>> {
    match answer {
        Value::Null => Ok(Vec::new()),
        Value::Array(rows) => Ok(rows.iter().collect()),
        Value::Object(object) => match object.get("rows") {
            Some(Value::Array(rows)) => Ok(rows.iter().collect()),
            Some(Value::Null) => Ok(Vec::new()),
            None if object.contains_key("orderID") || object.contains_key("orderId") => {
                Ok(vec![answer])
            }
            _ => Err(unreadable("an answer without rows")),
        },
        _ => Err(unreadable("an answer that is no list")),
    }
}

/// A row, read field by field. The same field has other names in other answers,
/// so each is asked for by all of them.
#[derive(Clone, Copy)]
pub(crate) struct Row<'a>(pub &'a Value);

impl<'a> Row<'a> {
    fn get(self, names: &[&str]) -> Option<&'a Value> {
        names
            .iter()
            .filter_map(|name| self.0.get(name))
            .find(|value| !value.is_null() && value.as_str() != Some(""))
    }

    pub fn text(self, names: &[&str]) -> Option<&'a str> {
        self.get(names).and_then(Value::as_str)
    }

    pub fn need_text(self, names: &[&str]) -> ExchangeResult<&'a str> {
        self.text(names)
            .ok_or_else(|| unreadable(format!("a row without {}", names[0])))
    }

    pub fn dec(self, names: &[&str]) -> ExchangeResult<Option<Decimal>> {
        let Some(value) = self.get(names) else {
            return Ok(None);
        };
        decimal(value)
            .map(Some)
            .ok_or_else(|| unreadable(format!("{} is no number: {value}", names[0])))
    }

    pub fn need_dec(self, names: &[&str]) -> ExchangeResult<Decimal> {
        self.dec(names)?
            .ok_or_else(|| unreadable(format!("a row without {}", names[0])))
    }

    /// A price or size where zero stands for none.
    pub fn set(self, names: &[&str]) -> ExchangeResult<Option<Decimal>> {
        Ok(self.dec(names)?.filter(|value| !value.is_zero()))
    }

    pub fn int(self, names: &[&str]) -> Option<i64> {
        let value = self.get(names)?;
        value.as_i64().or_else(|| value.as_str()?.parse().ok())
    }

    /// An integer that stands for a number with `scale` decimal places.
    pub fn scaled(self, names: &[&str], scale: u32) -> ExchangeResult<Option<Decimal>> {
        Ok(self.dec(names)?.map(|value| unscale(value, scale)))
    }

    pub fn need_scaled(self, names: &[&str], scale: u32) -> ExchangeResult<Decimal> {
        Ok(unscale(self.need_dec(names)?, scale))
    }

    /// A time in nanoseconds, as microseconds.
    pub fn nanos(self, names: &[&str]) -> Option<i64> {
        self.int(names).filter(|at| *at > 0).map(|at| at / 1_000)
    }
}

pub(crate) fn decimal(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(text) => parse_decimal(text),
        Value::Number(number) => parse_decimal(&number.to_string()),
        _ => None,
    }
}

pub(crate) fn unscale(value: Decimal, scale: u32) -> Decimal {
    let mut places = value;
    for _ in 0..scale {
        places /= Decimal::TEN;
    }
    places.normalize()
}

/// The integer that stands for a number. A number with more places than the
/// scale has cannot be sent.
pub(crate) fn scale_up(value: Decimal, scale: u32) -> ExchangeResult<i64> {
    let scaled = value.checked_mul(Decimal::from(10_u64.pow(scale)));
    scaled
        .filter(|scaled| scaled.fract().is_zero())
        .and_then(|scaled| scaled.trunc().to_string().parse().ok())
        .ok_or_else(|| {
            ExchangeError::invalid_order(
                NAME,
                format!("{value} has more than {scale} decimal places or is too large"),
            )
        })
}

/// Places of the prices of inverse perpetuals and of spot pairs, when the list
/// of instruments is silent about one.
const RATIO_SCALE: u32 = 8;

/// What the list of instruments says about one of them, beyond what an
/// [`Instrument`] holds.
#[derive(Debug, Clone, Default)]
pub(crate) struct Meta {
    pub price_scale: u32,
    /// Places of amounts of the base coin.
    pub base_scale: u32,
    /// Places of amounts of the quote currency.
    pub quote_scale: u32,
    /// Places of amounts of the settlement coin.
    pub settle_scale: u32,
    /// Symbol of the funding rate, eight hourly.
    pub funding_symbol: Option<String>,
    pub listed_ms: Option<i64>,
}

/// What the list of instruments says about a whole market.
#[derive(Debug, Default)]
pub(crate) struct Listing {
    /// Keyed by the name of the exchange.
    pub meta: HashMap<String, Meta>,
    /// Places of the amounts of each coin.
    pub scales: HashMap<String, u32>,
    /// Coins that the listed inverse perpetuals are settled in.
    pub inverse_coins: Vec<String>,
}

/// How an instrument counts.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Kind {
    Spot,
    Linear,
    Inverse,
}

pub(crate) fn kind_of(instrument: &Instrument) -> Kind {
    match instrument.kind {
        InstrumentKind::Spot => Kind::Spot,
        InstrumentKind::Linear => Kind::Linear,
        InstrumentKind::Inverse => Kind::Inverse,
    }
}

/// Ratios, such as rates and leverage of inverse perpetuals.
pub(crate) fn ratio(row: Row<'_>, names: &[&str]) -> ExchangeResult<Option<Decimal>> {
    row.scaled(names, RATIO_SCALE)
}

/// The instruments of one market, and what else is known about each.
pub(crate) fn instruments(
    answer: &Value,
    market: MarketType,
) -> ExchangeResult<(Vec<Instrument>, Listing)> {
    let list = |key: &str| {
        answer[key]
            .as_array()
            .ok_or_else(|| unreadable(format!("no {key} in the list of instruments")))
    };
    let scales: HashMap<&str, u32> = list("currencies")?
        .iter()
        .filter_map(|row| {
            let scale = row["valueScale"].as_u64()?;
            Some((row["currency"].as_str()?, u32::try_from(scale).ok()?))
        })
        .collect();
    let mut found: Vec<(Instrument, Meta)> = Vec::new();
    let mut read = |row: &Value, parse: &dyn Fn(Row<'_>) -> ExchangeResult<Listed>| {
        // One listing in a new shape must not take the others away.
        match parse(Row(row)) {
            Ok(Some(listed)) => found.push(listed),
            Ok(None) => {}
            Err(error) => {
                let name = row["symbol"].as_str().unwrap_or("?");
                tracing::warn!("phemex: {name} is left out: {error}");
            }
        }
    };
    match market {
        MarketType::Spot => {
            for row in list("products")? {
                if row["type"] == "Spot" {
                    read(row, &|row| spot(row, &scales));
                }
            }
        }
        MarketType::Swap => {
            for row in list("perpProductsV2")? {
                read(row, &linear);
            }
            for row in list("products")? {
                if row["type"] == "Perpetual" {
                    read(row, &|row| inverse(row, &scales));
                }
            }
        }
    }
    // A delisted contract stays, unless a listed one has taken its name.
    found.sort_by_key(|(instrument, _)| !instrument.active);
    let mut instruments = Vec::with_capacity(found.len());
    let mut meta = HashMap::with_capacity(found.len());
    let mut taken = std::collections::HashSet::new();
    for (instrument, about) in found {
        if taken.insert(instrument.symbol.clone()) {
            meta.insert(instrument.native.clone(), about);
            instruments.push(instrument);
        }
    }
    let mut inverse_coins: Vec<String> = instruments
        .iter()
        .filter(|one| one.active && one.kind == InstrumentKind::Inverse)
        .filter_map(|one| one.settle.clone())
        .collect();
    inverse_coins.sort();
    inverse_coins.dedup();
    let listing = Listing {
        meta,
        scales: scales
            .into_iter()
            .map(|(coin, scale)| (coin.to_owned(), scale))
            .collect(),
        inverse_coins,
    };
    Ok((instruments, listing))
}

type Listed = Option<(Instrument, Meta)>;

fn scale_of(scales: &HashMap<&str, u32>, coin: &str) -> ExchangeResult<u32> {
    scales
        .get(coin)
        .copied()
        .ok_or_else(|| unreadable(format!("no scale for {coin}")))
}

fn places(row: Row<'_>, name: &str) -> ExchangeResult<u32> {
    row.int(&[name])
        .and_then(|places| u32::try_from(places).ok())
        .ok_or_else(|| unreadable(format!("no {name}")))
}

fn spot(row: Row<'_>, scales: &HashMap<&str, u32>) -> ExchangeResult<Listed> {
    let native = row.need_text(&["symbol"])?;
    let base = row.need_text(&["baseCurrency"])?;
    let quote = row.need_text(&["quoteCurrency"])?;
    let meta = Meta {
        price_scale: places(row, "priceScale")?,
        base_scale: scale_of(scales, base)?,
        quote_scale: scale_of(scales, quote)?,
        settle_scale: scale_of(scales, quote)?,
        funding_symbol: None,
        listed_ms: row.int(&["listTime"]),
    };
    let step = row.need_scaled(&["baseTickSizeEv"], meta.base_scale)?;
    let tick = row.need_scaled(&["quoteTickSizeEv"], meta.quote_scale)?;
    let largest = row.scaled(&["maxBaseOrderSizeEv"], meta.base_scale)?;
    let mut instrument = Instrument::spot(native, base, quote)
        .with_sizes(step, Some(step), largest)
        .with_tick(tick);
    instrument.min_notional = row.scaled(&["minOrderValueEv"], meta.quote_scale)?;
    if let Some(precision) = row.int(&["quoteQtyPrecision"]) {
        let precision = u32::try_from(precision).unwrap_or(meta.quote_scale);
        instrument.quote_step = Decimal::new(1, precision.min(28));
    }
    instrument.active = row.text(&["status"]) == Some("Listed");
    Ok(Some((instrument, meta)))
}

fn linear(row: Row<'_>) -> ExchangeResult<Listed> {
    let native = row.need_text(&["symbol"])?;
    // "1000 PEPE" is written without the space.
    let base = row.need_text(&["baseCurrency"])?.replace(' ', "");
    let quote = row.need_text(&["quoteCurrency"])?;
    let settle = row.need_text(&["settleCurrency"])?;
    let step = row.need_dec(&["qtyStepSize"])?;
    let mut instrument = Instrument::perp(native, &base, quote, settle)
        .with_sizes(step, Some(step), row.set(&["maxOrderQtyRq"])?)
        .with_tick(row.need_dec(&["tickSize"])?);
    instrument.min_notional = row.set(&["minOrderValueRv"])?;
    instrument.max_leverage = row
        .int(&["maxLeverage"])
        .and_then(|most| u32::try_from(most).ok());
    instrument.active = row.text(&["status"]) == Some("Listed");
    let meta = Meta {
        funding_symbol: row.text(&["fundingRate8hSymbol"]).map(str::to_owned),
        listed_ms: row.int(&["listTime"]),
        ..Meta::default()
    };
    Ok(Some((instrument, meta)))
}

fn inverse(row: Row<'_>, scales: &HashMap<&str, u32>) -> ExchangeResult<Listed> {
    let native = row.need_text(&["symbol"])?;
    let settle = row.need_text(&["settleCurrency"])?;
    let quote = row.need_text(&["quoteCurrency"])?;
    // `cETHUSD` and `BTCUSD` are both "base against USD"; the display symbol
    // names the base.
    let base = match row.text(&["displaySymbol"]) {
        Some(display) => display.split('/').next().unwrap_or_default().trim(),
        None => return Err(unreadable("no displaySymbol")),
    };
    // Contracts settled in a third coin are no longer traded, and their size
    // has no meaning here.
    if settle != base {
        return Ok(None);
    }
    let meta = Meta {
        price_scale: places(row, "priceScale")?,
        settle_scale: scale_of(scales, settle)?,
        funding_symbol: row.text(&["fundingRate8hSymbol"]).map(str::to_owned),
        listed_ms: row.int(&["listTime"]),
        ..Meta::default()
    };
    let lot = row.dec(&["lotSize"])?.unwrap_or(Decimal::ONE);
    let mut instrument = Instrument::perp(native, base, quote, settle)
        .with_contract_size(row.need_dec(&["contractSize"])?)
        .with_lots(lot, Some(lot), row.set(&["maxOrderQty"])?)
        .with_tick(row.need_dec(&["tickSize"])?);
    instrument.max_leverage = row
        .int(&["maxLeverage"])
        .and_then(|most| u32::try_from(most).ok());
    instrument.active = row.text(&["status"]) == Some("Listed");
    Ok(Some((instrument, meta)))
}

pub(crate) fn side(row: Row<'_>) -> ExchangeResult<OrderSide> {
    match row.need_text(&["side"])? {
        "Buy" => Ok(OrderSide::Buy),
        "Sell" => Ok(OrderSide::Sell),
        other => Err(unreadable(format!("unknown side {other}"))),
    }
}

pub(crate) fn status(raw: &str) -> OrderStatus {
    match raw {
        "Created" | "Init" => OrderStatus::Pending,
        "New" | "Untriggered" | "Triggered" => OrderStatus::New,
        "PartiallyFilled" => OrderStatus::PartiallyFilled,
        "Filled" => OrderStatus::Filled,
        "Canceled" | "Deactivated" => OrderStatus::Cancelled,
        "Rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

fn order_type(raw: &str) -> Option<OrderType> {
    match raw {
        "Market" => Some(OrderType::Market),
        "Limit" => Some(OrderType::Limit),
        "Stop" => Some(OrderType::StopMarket),
        "StopLimit" => Some(OrderType::StopLimit),
        "MarketIfTouched" => Some(OrderType::TakeProfitMarket),
        "LimitIfTouched" => Some(OrderType::TakeProfitLimit),
        _ => None,
    }
}

fn time_in_force(raw: &str) -> Option<TimeInForce> {
    match raw {
        "GoodTillCancel" => Some(TimeInForce::GTC),
        "ImmediateOrCancel" => Some(TimeInForce::IOC),
        "FillOrKill" => Some(TimeInForce::FOK),
        "PostOnly" => Some(TimeInForce::PostOnly),
        _ => None,
    }
}

const ORDER_ID: [&str; 3] = ["orderID", "orderId", "orderid"];
const CLIENT_ID: [&str; 3] = ["clOrdID", "clOrdId", "clOrderID"];

pub(crate) fn order_id(row: Row<'_>) -> Option<&str> {
    row.text(&ORDER_ID)
}

pub(crate) fn client_id(row: Row<'_>) -> Option<&str> {
    row.text(&CLIENT_ID)
}

/// An order of any market, from any list.
pub(crate) fn order(
    row: Row<'_>,
    instrument: &Instrument,
    meta: &Meta,
) -> ExchangeResult<Order> {
    let raw = row.need_text(&["ordStatus"])?;
    let mut order = Order::new(
        row.need_text(&ORDER_ID)?,
        instrument.symbol.clone(),
        side(row)?,
        status(raw),
        raw,
    );
    order.client_order_id = client_id(row).map(str::to_owned);
    order.order_type = row.text(&["ordType", "orderType"]).and_then(order_type);
    order.time_in_force = row.text(&["timeInForce"]).and_then(time_in_force);
    order.reduce_only = row.0["reduceOnly"].as_bool().unwrap_or(false);
    order.created_us = row.nanos(&["actionTimeNs", "createTimeNs"]);
    order.updated_us = row.nanos(&["transactTimeNs"]).or(order.created_us);
    let positive = |value: Option<Decimal>| value.filter(|value| !value.is_zero());
    match kind_of(instrument) {
        Kind::Linear => {
            order.price = row.set(&["priceRp"])?;
            order.trigger_price = row.set(&["stopPxRp"])?;
            order.quantity = row.set(&["orderQtyRq", "orderQty"])?;
            order.filled = row.dec(&["cumQtyRq", "cumQty"])?.unwrap_or_default();
            let value = row.dec(&["cumValueRv"])?;
            order.avg_price = match value {
                Some(value) if !order.filled.is_zero() => positive(value.checked_div(order.filled)),
                _ => None,
            };
        }
        Kind::Inverse => {
            order.price = positive(row.scaled(&["priceEp"], meta.price_scale)?);
            order.trigger_price = positive(row.scaled(&["stopPxEp"], meta.price_scale)?);
            let coins = |names: &[&str]| -> ExchangeResult<Option<Decimal>> {
                Ok(row.dec(names)?.map(|count| instrument.from_contracts(count)))
            };
            order.quantity = positive(coins(&["orderQty"])?);
            order.filled = coins(&["cumQty"])?.unwrap_or_default();
            // The value of a fill is in the coin: the price is what was bought
            // in the quote currency over that.
            let value = row.scaled(&["cumValueEv"], meta.settle_scale)?;
            order.avg_price = match positive(value) {
                Some(value) if !order.filled.is_zero() => positive(order.filled.checked_div(value)),
                _ => None,
            };
        }
        Kind::Spot => {
            order.price = positive(row.scaled(&["priceEp"], meta.price_scale)?);
            order.trigger_price = positive(row.scaled(&["stopPxEp"], meta.price_scale)?);
            let base = positive(row.scaled(&["baseQtyEv"], meta.base_scale)?);
            let quote = positive(row.scaled(&["quoteQtyEv"], meta.quote_scale)?);
            match row.text(&["qtyType"]) {
                Some("ByQuote") => order.quote_quantity = quote,
                _ => order.quantity = base,
            }
            order.filled = row
                .scaled(&["cumBaseQtyEv", "cumBaseValueEv"], meta.base_scale)?
                .unwrap_or_default();
            order.avg_price = positive(row.scaled(&["avgPriceEp"], meta.price_scale)?);
            if order.avg_price.is_none() && !order.filled.is_zero() {
                let value = row.scaled(
                    &["cumQuoteQtyEv", "cumQuoteValueEv"],
                    meta.quote_scale,
                )?;
                order.avg_price = positive(value.and_then(|value| value.checked_div(order.filled)));
            }
            if let (Some(amount), Some(asset)) = (
                positive(row.scaled(&["cumFeeEv"], meta.quote_scale)?),
                row.text(&["feeCurrency"]),
            ) {
                // Fees are counted with the places of the coin they are paid in.
                let amount = if asset == instrument.base {
                    positive(row.scaled(&["cumFeeEv"], meta.base_scale)?).unwrap_or(amount)
                } else {
                    amount
                };
                order.fee = Some(Fee {
                    amount,
                    asset: asset.to_owned(),
                });
            }
        }
    }
    Ok(order)
}

/// Whether a row of trades is a trade of the account, not a payment of funding.
pub(crate) fn is_trade(row: Row<'_>) -> bool {
    !matches!(row.text(&["tradeType"]), Some("Funding"))
}

/// A trade of the account.
pub(crate) fn fill(row: Row<'_>, instrument: &Instrument, meta: &Meta) -> ExchangeResult<Fill> {
    let at = row
        .nanos(&["transactTimeNs"])
        .ok_or_else(|| unreadable("a fill without a time"))?;
    let (price, quantity) = match kind_of(instrument) {
        Kind::Linear => (
            row.need_dec(&["execPriceRp"])?,
            row.need_dec(&["execQtyRq", "execQty"])?,
        ),
        Kind::Inverse => (
            row.need_scaled(&["execPriceEp"], meta.price_scale)?,
            instrument.from_contracts(row.need_dec(&["execQty"])?),
        ),
        Kind::Spot => (
            row.need_scaled(&["execPriceEp"], meta.price_scale)?,
            row.need_scaled(&["execBaseQtyEv"], meta.base_scale)?,
        ),
    };
    let fee = match kind_of(instrument) {
        Kind::Linear => row.dec(&["execFeeRv"])?.map(|amount| Fee {
            amount,
            asset: row
                .text(&["currency"])
                .map_or_else(|| instrument.settle.clone(), |coin| Some(coin.to_owned()))
                .unwrap_or_default(),
        }),
        Kind::Inverse => row
            .scaled(&["execFeeEv"], meta.settle_scale)?
            .map(|amount| Fee {
                amount,
                asset: instrument.settle.clone().unwrap_or_default(),
            }),
        Kind::Spot => {
            let asset = row.text(&["feeCurrency"]);
            let scale = match asset {
                Some(asset) if asset == instrument.base => meta.base_scale,
                _ => meta.quote_scale,
            };
            match (row.scaled(&["execFeeEv"], scale)?, asset) {
                (Some(amount), Some(asset)) => Some(Fee {
                    amount,
                    asset: asset.to_owned(),
                }),
                _ => None,
            }
        }
    };
    Ok(Fill {
        fill_id: row.need_text(&["execID", "execId"])?.to_owned(),
        order_id: row.need_text(&ORDER_ID)?.to_owned(),
        client_order_id: client_id(row).map(str::to_owned),
        symbol: instrument.symbol.clone(),
        side: side(row)?,
        price,
        quantity,
        fee,
        // The spot stream says it in a field of its own.
        is_maker: match row.text(&["execStatus", "lastLiquidityInd"]) {
            Some("MakerFill" | "AddedLiquidity") => Some(true),
            Some("TakerFill" | "RemovedLiquidity") => Some(false),
            _ => None,
        },
        ts_us: at,
    })
}
