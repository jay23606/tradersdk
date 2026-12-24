//! Answers of `/info` and of the streams, and what they are in the common types.

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::*;

use crate::config::NAME;

/// Smallest value of an order, in USDC or in the quote coin.
const MIN_NOTIONAL: u32 = 10;

/// Spot assets are numbered from here; perpetuals from zero.
const SPOT_ASSETS: u32 = 10_000;

/// Milliseconds of the exchange as microseconds.
pub(crate) fn us(ms: i64) -> i64 {
    ms.saturating_mul(1_000)
}

fn above_zero(value: Decimal) -> Option<Decimal> {
    (value > Decimal::ZERO).then_some(value)
}

/// Whether a coin name is that of a spot market: `PURR/USDC` or `@107`.
fn is_spot_coin(coin: &str) -> bool {
    coin.starts_with('@') || coin.contains('/')
}

// --- instruments ---

#[derive(Deserialize)]
pub(crate) struct Meta {
    pub universe: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PerpRow {
    name: String,
    sz_decimals: u32,
    max_leverage: u32,
    #[serde(default)]
    is_delisted: bool,
}

#[derive(Deserialize)]
pub(crate) struct SpotMeta {
    pub tokens: Vec<SpotToken>,
    pub universe: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotToken {
    name: String,
    index: u32,
    sz_decimals: u32,
}

#[derive(Deserialize)]
struct SpotRow {
    name: String,
    index: u32,
    tokens: [u32; 2],
}

fn sized(
    mut instrument: Instrument,
    asset: u32,
    size_decimals: u32,
    price_decimals: u32,
) -> ExchangeResult<Instrument> {
    if size_decimals > price_decimals {
        return Err(ExchangeError::invalid_response(
            NAME,
            format!("{size_decimals} decimals of size"),
        ));
    }
    let step = Decimal::new(1, size_decimals);
    instrument = instrument.with_sizes(step, Some(step), None);
    instrument.native_id = Some(asset.to_string());
    instrument.price_rule = PriceRule::SignificantDigits {
        digits: 5,
        max_decimals: price_decimals - size_decimals,
    };
    instrument.min_notional = Some(Decimal::from(MIN_NOTIONAL));
    Ok(instrument)
}

/// Keep the instruments that can be read: one listing in a new shape must not
/// take the others away.
fn readable(found: ExchangeResult<Instrument>, into: &mut Vec<Instrument>) {
    match found {
        Ok(instrument) => into.push(instrument),
        Err(error) => tracing::warn!("hyperliquid: an instrument is left out: {error}"),
    }
}

fn row<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> ExchangeResult<T> {
    serde_json::from_value(value)
        .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
}

impl Meta {
    pub fn instruments(self) -> Vec<Instrument> {
        let mut instruments = Vec::with_capacity(self.universe.len());
        for (asset, value) in (0u32..).zip(self.universe) {
            let read = row::<PerpRow>(value).and_then(|perp| {
                let mut instrument = sized(
                    Instrument::perp(&perp.name, &perp.name, "USDC", "USDC"),
                    asset,
                    perp.sz_decimals,
                    6,
                )?;
                instrument.max_leverage = Some(perp.max_leverage);
                instrument.active = !perp.is_delisted;
                Ok(instrument)
            });
            readable(read, &mut instruments);
        }
        instruments
    }
}

impl SpotMeta {
    pub fn instruments(self) -> Vec<Instrument> {
        let tokens: HashMap<u32, &SpotToken> = self
            .tokens
            .iter()
            .map(|token| (token.index, token))
            .collect();
        let mut instruments = Vec::with_capacity(self.universe.len());
        for value in self.universe {
            let read = row::<SpotRow>(value).and_then(|pair| {
                let token = |index: u32| {
                    tokens.get(&index).copied().ok_or_else(|| {
                        ExchangeError::invalid_response(NAME, format!("no token {index}"))
                    })
                };
                let (base, quote) = (token(pair.tokens[0])?, token(pair.tokens[1])?);
                sized(
                    Instrument::spot(&pair.name, &base.name, &quote.name),
                    SPOT_ASSETS + pair.index,
                    base.sz_decimals,
                    8,
                )
            });
            readable(read, &mut instruments);
        }
        instruments
    }
}

/// The number of an instrument in actions.
pub(crate) fn asset(instrument: &Instrument) -> ExchangeResult<u32> {
    instrument
        .native_id
        .as_deref()
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| {
            let message = format!("no asset number for {}", instrument.symbol);
            ExchangeError::invalid_response(NAME, message)
        })
}

/// The coins of one market, to read rows with.
pub(crate) struct Names<'a> {
    pub symbols: HashMap<&'a str, &'a str>,
    pub market: MarketType,
}

impl<'a> Names<'a> {
    pub fn new(book: &'a InstrumentBook, market: MarketType) -> Self {
        let symbols = book
            .all()
            .iter()
            .map(|item| (item.native.as_str(), item.symbol.as_str()))
            .collect();
        Self { symbols, market }
    }

    /// The symbol of a coin. `None` for a coin of another market, which a row
    /// of an account can name.
    pub fn symbol(&self, coin: &str) -> ExchangeResult<Option<String>> {
        let spot = self.market == MarketType::Spot;
        // A colon marks a builder deployed perpetual, which is not covered.
        if coin.contains(':') || is_spot_coin(coin) != spot {
            return Ok(None);
        }
        match self.symbols.get(coin) {
            Some(symbol) => Ok(Some((*symbol).to_owned())),
            None => Err(ExchangeError::invalid_response(
                NAME,
                format!("a row of the unknown coin {coin}"),
            )),
        }
    }
}

// --- market data ---

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Ctx {
    pub mark_px: Decimal,
    #[serde(default)]
    pub mid_px: Option<Decimal>,
    pub prev_day_px: Decimal,
    pub day_ntl_vlm: Decimal,
    pub day_base_vlm: Decimal,
    #[serde(default)]
    pub oracle_px: Option<Decimal>,
    #[serde(default)]
    pub funding: Option<Decimal>,
    #[serde(default)]
    pub open_interest: Option<Decimal>,
}

#[derive(Deserialize)]
pub(crate) struct Level {
    pub px: Decimal,
    pub sz: Decimal,
}

impl From<Level> for BookLevel {
    fn from(level: Level) -> Self {
        Self {
            price: level.px,
            quantity: level.sz,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Depth {
    pub time: i64,
    pub levels: [Vec<Level>; 2],
}

#[derive(Deserialize)]
pub(crate) struct CandleRow {
    pub t: i64,
    pub o: Decimal,
    pub h: Decimal,
    pub l: Decimal,
    pub c: Decimal,
    pub v: Decimal,
}

impl From<CandleRow> for Candle {
    fn from(row: CandleRow) -> Self {
        Self {
            open_us: us(row.t),
            open: row.o,
            high: row.h,
            low: row.l,
            close: row.c,
            volume: row.v,
            turnover: None,
        }
    }
}

/// `B` is a buy and `A` a sell, of the order or of the taker.
pub(crate) fn side(letter: &str) -> ExchangeResult<OrderSide> {
    match letter {
        "B" => Ok(OrderSide::Buy),
        "A" => Ok(OrderSide::Sell),
        other => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown side {other:?}"),
        )),
    }
}

#[derive(Deserialize)]
pub(crate) struct TradeRow {
    pub side: String,
    pub px: Decimal,
    pub sz: Decimal,
    pub time: i64,
    pub tid: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    pub funding_rate: Decimal,
    pub time: i64,
}

// --- account ---

/// An order as lists, the lookup and the stream give it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    pub coin: String,
    pub side: String,
    pub limit_px: Decimal,
    /// What is left of `orig_sz`.
    pub sz: Decimal,
    pub orig_sz: Decimal,
    pub oid: u64,
    pub timestamp: i64,
    #[serde(default)]
    pub cloid: Option<String>,
    // The stream leaves out what follows.
    #[serde(default)]
    pub is_trigger: bool,
    #[serde(default)]
    pub trigger_px: Option<Decimal>,
    #[serde(default)]
    pub order_type: Option<String>,
    #[serde(default)]
    pub tif: Option<String>,
    #[serde(default)]
    pub reduce_only: bool,
}

/// An order with its status.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StatusRow {
    pub order: OrderRow,
    pub status: String,
    pub status_timestamp: i64,
}

#[derive(Deserialize)]
pub(crate) struct Lookup {
    pub status: String,
    #[serde(default)]
    pub order: Option<StatusRow>,
}

/// What a status of the exchange means. It has many names for the two ends an
/// order can have without being filled.
pub(crate) fn order_status(raw: &str) -> OrderStatus {
    match raw {
        "open" | "triggered" => OrderStatus::New,
        "filled" => OrderStatus::Filled,
        "scheduledCancel" => OrderStatus::Cancelled,
        _ if raw == "canceled" || raw.ends_with("Canceled") => OrderStatus::Cancelled,
        _ if raw == "rejected" || raw.ends_with("Rejected") => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

fn order_type(name: &str) -> Option<OrderType> {
    Some(match name {
        "Market" => OrderType::Market,
        "Limit" => OrderType::Limit,
        "Stop Market" => OrderType::StopMarket,
        "Stop Limit" => OrderType::StopLimit,
        "Take Profit Market" => OrderType::TakeProfitMarket,
        "Take Profit Limit" => OrderType::TakeProfitLimit,
        _ => return None,
    })
}

impl OrderRow {
    /// The order in the common type. `filled` comes from what is left, which the
    /// fills of the account correct where they are known.
    pub fn order(&self, symbol: String, raw: &str, updated_ms: i64) -> ExchangeResult<Order> {
        let mut status = order_status(raw);
        let filled = match status {
            OrderStatus::Filled => self.orig_sz,
            OrderStatus::Rejected => Decimal::ZERO,
            OrderStatus::New => (self.orig_sz - self.sz).max(Decimal::ZERO),
            // Nothing left on an order that was not filled says nothing.
            _ if self.sz > Decimal::ZERO => (self.orig_sz - self.sz).max(Decimal::ZERO),
            _ => Decimal::ZERO,
        };
        if status == OrderStatus::New && filled > Decimal::ZERO {
            status = OrderStatus::PartiallyFilled;
        }
        let mut order = Order::new(self.oid.to_string(), symbol, side(&self.side)?, status, raw);
        order.client_order_id = self.cloid.clone();
        order.order_type = self.order_type.as_deref().and_then(order_type);
        order.time_in_force = match self.tif.as_deref() {
            Some("Alo") => Some(TimeInForce::PostOnly),
            Some("Gtc") => Some(TimeInForce::GTC),
            Some("Ioc") => Some(TimeInForce::IOC),
            // How the website sends a market order.
            Some("FrontendMarket") => {
                order.order_type = Some(OrderType::Market);
                Some(TimeInForce::IOC)
            }
            _ => None,
        };
        // The limit price of a market order only bounds its slippage.
        order.price = match order.order_type {
            Some(OrderType::Market | OrderType::StopMarket | OrderType::TakeProfitMarket) => None,
            _ => above_zero(self.limit_px),
        };
        order.trigger_price = self
            .is_trigger
            .then_some(self.trigger_px)
            .flatten()
            .and_then(above_zero);
        // Zero is an exit for the whole position, whatever its size.
        order.quantity = above_zero(self.orig_sz);
        order.filled = filled;
        order.reduce_only = self.reduce_only;
        order.created_us = Some(us(self.timestamp));
        order.updated_us = Some(us(updated_ms));
        Ok(order)
    }
}

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow {
    pub coin: String,
    pub px: Decimal,
    pub sz: Decimal,
    pub side: String,
    pub time: i64,
    pub oid: u64,
    pub tid: u64,
    pub crossed: bool,
    pub fee: Decimal,
    pub fee_token: String,
    #[serde(default)]
    pub cloid: Option<String>,
}

impl FillRow {
    pub fn fill(self, symbol: String) -> ExchangeResult<Fill> {
        Ok(Fill {
            fill_id: self.tid.to_string(),
            order_id: self.oid.to_string(),
            client_order_id: self.cloid,
            symbol,
            side: side(&self.side)?,
            price: self.px,
            quantity: self.sz,
            fee: Some(Fee {
                amount: self.fee,
                asset: self.fee_token,
            }),
            is_maker: Some(!self.crossed),
            ts_us: us(self.time),
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Summary {
    pub account_value: Decimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Clearinghouse {
    pub margin_summary: Summary,
    pub withdrawable: Decimal,
    pub asset_positions: Vec<AssetPosition>,
    #[serde(default)]
    pub time: Option<i64>,
}

#[derive(Deserialize)]
pub(crate) struct AssetPosition {
    pub position: PositionRow,
}

#[derive(Deserialize)]
pub(crate) struct Leverage {
    #[serde(rename = "type")]
    pub kind: String,
    pub value: u32,
}

impl Leverage {
    pub fn mode(&self) -> Option<MarginMode> {
        match self.kind.as_str() {
            "cross" => Some(MarginMode::Cross),
            "isolated" => Some(MarginMode::Isolated),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    pub coin: String,
    /// Below zero for a short position.
    pub szi: Decimal,
    pub leverage: Leverage,
    #[serde(default)]
    pub entry_px: Option<Decimal>,
    pub position_value: Decimal,
    pub unrealized_pnl: Decimal,
    #[serde(default)]
    pub liquidation_px: Option<Decimal>,
    pub margin_used: Decimal,
}

impl PositionRow {
    pub fn position(self, symbol: String, time_ms: Option<i64>) -> Position {
        let quantity = self.szi.abs();
        Position {
            symbol,
            side: if self.szi.is_sign_negative() {
                PositionSide::Short
            } else {
                PositionSide::Long
            },
            quantity,
            entry_price: self.entry_px,
            mark_price: self
                .position_value
                .checked_div(quantity)
                .map(|p| p.normalize()),
            liquidation_price: self.liquidation_px.and_then(above_zero),
            leverage: Some(Decimal::from(self.leverage.value)),
            margin_mode: self.leverage.mode(),
            margin: Some(self.margin_used),
            unrealized_pnl: Some(self.unrealized_pnl),
            hedged: false,
            updated_us: time_ms.map(us),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct SpotState {
    pub balances: Vec<SpotBalance>,
}

#[derive(Deserialize)]
pub(crate) struct SpotBalance {
    pub coin: String,
    pub total: Decimal,
    pub hold: Decimal,
}

impl From<SpotBalance> for AssetBalance {
    fn from(row: SpotBalance) -> Self {
        Self {
            asset: row.coin,
            total: row.total,
            available: (row.total - row.hold).max(Decimal::ZERO),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every status of the "order status" table of the info endpoint.
    #[test]
    fn every_documented_status_has_a_meaning() {
        let new = ["open", "triggered"];
        let cancelled = [
            "canceled",
            "marginCanceled",
            "vaultWithdrawalCanceled",
            "openInterestCapCanceled",
            "selfTradeCanceled",
            "reduceOnlyCanceled",
            "siblingFilledCanceled",
            "delistedCanceled",
            "liquidatedCanceled",
            "scheduledCancel",
        ];
        let rejected = [
            "rejected",
            "tickRejected",
            "minTradeNtlRejected",
            "perpMarginRejected",
            "reduceOnlyRejected",
            "badAloPxRejected",
            "iocCancelRejected",
            "badTriggerPxRejected",
            "marketOrderNoLiquidityRejected",
            "positionIncreaseAtOpenInterestCapRejected",
            "positionFlipAtOpenInterestCapRejected",
            "tooAggressiveAtOpenInterestCapRejected",
            "openInterestIncreaseRejected",
            "insufficientSpotBalanceRejected",
            "oracleRejected",
            "perpMaxPositionRejected",
        ];
        for (names, status) in [
            (&new[..], OrderStatus::New),
            (&cancelled[..], OrderStatus::Cancelled),
            (&rejected[..], OrderStatus::Rejected),
            (&["filled"][..], OrderStatus::Filled),
            (&["somethingNew"][..], OrderStatus::Unknown),
        ] {
            for name in names {
                assert_eq!(order_status(name), status, "{name}");
            }
        }
    }
}
