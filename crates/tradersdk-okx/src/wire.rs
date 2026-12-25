//! What OKX sends, and how it reads in the common types.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

use crate::config::NAME;

/// What OKX writes before the id of an algo order, a namespace of its own, so
/// that the id says where the order is.
pub(crate) const ALGO: &str = "algo-";

fn invalid(message: impl Into<String>) -> ExchangeError {
    ExchangeError::invalid_response(NAME, message.into())
}

fn side(text: &str) -> ExchangeResult<OrderSide> {
    match text {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        _ => Err(invalid(format!("unknown side {text:?}"))),
    }
}

/// A price that is not there is empty or zero, and -1 means "at the market".
fn price(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|price| price.is_sign_positive() && !price.is_zero())
}

fn text_number(text: &str) -> ExchangeResult<Decimal> {
    num::parse_decimal(text).ok_or_else(|| invalid(format!("not a number: {text:?}")))
}

/// A size as OKX counts it, in coins or in the quote currency. Contracts are
/// what derivatives are counted in.
pub(crate) fn coins(instrument: &Instrument, size: Decimal) -> Decimal {
    match instrument.kind {
        InstrumentKind::Spot => size,
        _ => instrument.from_contracts(size).normalize(),
    }
}

/// The instrument a row of the account is about. Without it the sizes cannot be
/// converted.
pub(crate) fn known(
    book: &InstrumentBook,
    native: &str,
) -> ExchangeResult<std::sync::Arc<Instrument>> {
    book.find(NAME, native)
        .map_err(|_| invalid(format!("{native} is not in the list of instruments")))
}

#[derive(Deserialize)]
pub(crate) struct ServerTime {
    #[serde(with = "num::ms")]
    pub ts: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Listed {
    inst_id: String,
    /// The number the trade socket wants instead of the name.
    #[serde(default)]
    inst_id_code: Option<u64>,
    #[serde(default, with = "num::text_opt")]
    base_ccy: Option<String>,
    #[serde(default, with = "num::text_opt")]
    quote_ccy: Option<String>,
    #[serde(default, with = "num::text_opt")]
    inst_family: Option<String>,
    #[serde(default, with = "num::text_opt")]
    settle_ccy: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    ct_val: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ct_mult: Option<Decimal>,
    #[serde(with = "num::dec")]
    tick_sz: Decimal,
    #[serde(with = "num::dec")]
    lot_sz: Decimal,
    #[serde(default, with = "num::dec_opt")]
    min_sz: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    max_lmt_sz: Option<Decimal>,
    /// In contracts on derivatives, in dollars on spot.
    #[serde(default, with = "num::dec_opt")]
    max_mkt_sz: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    lever: Option<Decimal>,
    state: String,
}

impl Listed {
    pub fn instrument(self, market: MarketType) -> ExchangeResult<Instrument> {
        let missing = |field: &str| invalid(format!("{} has no {field}", self.inst_id));
        let mut instrument = match market {
            MarketType::Spot => {
                let base = self.base_ccy.as_deref().ok_or_else(|| missing("baseCcy"))?;
                let quote = self
                    .quote_ccy
                    .as_deref()
                    .ok_or_else(|| missing("quoteCcy"))?;
                Instrument::spot(&self.inst_id, base, quote).with_sizes(
                    self.lot_sz,
                    self.min_sz,
                    self.max_lmt_sz,
                )
            }
            // Contracts do not name their coins, the family does.
            MarketType::Swap => {
                let family = self.inst_family.as_deref().unwrap_or_default();
                let (base, quote) = family
                    .split_once('-')
                    .ok_or_else(|| missing("instFamily"))?;
                let settle = self
                    .settle_ccy
                    .as_deref()
                    .ok_or_else(|| missing("settleCcy"))?;
                let value = self.ct_val.ok_or_else(|| missing("ctVal"))?;
                let size = value * self.ct_mult.unwrap_or(Decimal::ONE);
                let mut instrument = Instrument::perp(&self.inst_id, base, quote, settle)
                    .with_contract_size(size)
                    .with_lots(self.lot_sz, self.min_sz, self.max_lmt_sz);
                instrument.max_market_qty =
                    self.max_mkt_sz.map(|size| instrument.from_contracts(size));
                instrument
            }
        }
        .with_tick(self.tick_sz);
        instrument.max_leverage = self.lever.and_then(|lever| lever.to_u32());
        instrument.active = self.state == "live";
        instrument.native_id = self.inst_id_code.map(|code| code.to_string());
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TickerRow {
    #[serde(default, with = "num::dec_opt")]
    last: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bid_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask_px: Option<Decimal>,
    #[serde(default, rename = "high24h", with = "num::dec_opt")]
    high: Option<Decimal>,
    #[serde(default, rename = "low24h", with = "num::dec_opt")]
    low: Option<Decimal>,
    #[serde(default, rename = "open24h", with = "num::dec_opt")]
    open: Option<Decimal>,
    /// Coins on spot, contracts on derivatives.
    #[serde(default, rename = "vol24h", with = "num::dec_opt")]
    volume: Option<Decimal>,
    /// Quote currency on spot, coins on derivatives.
    #[serde(default, rename = "volCcy24h", with = "num::dec_opt")]
    volume_ccy: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

impl TickerRow {
    pub fn ticker(self, instrument: &Instrument) -> Ticker {
        Ticker {
            symbol: instrument.symbol.clone(),
            last: price(self.last),
            bid: price(self.bid_px),
            ask: price(self.ask_px),
            mark: None,
            index: None,
            high_24h: price(self.high),
            low_24h: price(self.low),
            open_24h: price(self.open),
            volume_24h: self.volume.map(|size| coins(instrument, size)),
            // Derivatives do not say what was paid.
            turnover_24h: self
                .volume_ccy
                .filter(|_| instrument.kind == InstrumentKind::Spot),
            ts_us: self.ts,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MarkRow {
    #[serde(default, with = "num::dec_opt")]
    mark_px: Option<Decimal>,
}

impl MarkRow {
    pub fn mark(rows: &[Self]) -> Option<Decimal> {
        price(rows.first()?.mark_px)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct IndexRow {
    #[serde(default, with = "num::dec_opt")]
    idx_px: Option<Decimal>,
}

impl IndexRow {
    pub fn index(rows: &[Self]) -> Option<Decimal> {
        price(rows.first()?.idx_px)
    }
}

#[derive(Deserialize)]
pub(crate) struct Depth {
    asks: Vec<Vec<String>>,
    bids: Vec<Vec<String>>,
    #[serde(default, rename = "seqId")]
    sequence: Option<u64>,
    #[serde(default, with = "num::ms_opt")]
    ts: Option<i64>,
}

impl Depth {
    pub fn book(self, instrument: &Instrument) -> ExchangeResult<OrderBook> {
        let levels = |side: Vec<Vec<String>>| {
            side.into_iter()
                .map(|level| match level.as_slice() {
                    [price, size, ..] => Ok(BookLevel {
                        price: text_number(price)?,
                        quantity: coins(instrument, text_number(size)?),
                    }),
                    _ => Err(invalid("a level of the order book is short")),
                })
                .collect::<ExchangeResult<Vec<_>>>()
        };
        Ok(OrderBook {
            symbol: instrument.symbol.clone(),
            bids: levels(self.bids)?,
            asks: levels(self.asks)?,
            sequence: self.sequence,
            ts_us: self.ts,
        })
    }
}

/// Start, open, high, low, close, volume, volume in coins, volume in the quote
/// currency, whether it is over.
#[derive(Deserialize)]
pub(crate) struct CandleRow(Vec<String>);

impl CandleRow {
    pub fn candle(self, instrument: &Instrument) -> ExchangeResult<Candle> {
        let [start, open, high, low, close, volume, _, turnover, ..] = self.0.as_slice() else {
            return Err(invalid("a candle is short"));
        };
        let start: i64 = start
            .parse()
            .map_err(|_| invalid("a candle has no start"))?;
        Ok(Candle {
            open_us: start * 1_000,
            open: text_number(open)?,
            high: text_number(high)?,
            low: text_number(low)?,
            close: text_number(close)?,
            volume: coins(instrument, text_number(volume)?),
            turnover: num::parse_decimal(turnover),
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TradeRow {
    #[serde(default, with = "num::text_opt")]
    trade_id: Option<String>,
    #[serde(with = "num::dec")]
    px: Decimal,
    #[serde(with = "num::dec")]
    sz: Decimal,
    side: String,
    #[serde(with = "num::ms")]
    ts: i64,
}

impl TradeRow {
    pub fn trade(self, instrument: &Instrument) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: self.trade_id,
            symbol: instrument.symbol.clone(),
            price: self.px,
            quantity: coins(instrument, self.sz),
            side: side(&self.side)?,
            ts_us: self.ts,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FundingRow {
    #[serde(default, with = "num::dec_opt")]
    funding_rate: Option<Decimal>,
    /// What was paid, in the history.
    #[serde(default, with = "num::dec_opt")]
    realized_rate: Option<Decimal>,
    /// The payment this rate is for.
    #[serde(with = "num::ms")]
    funding_time: i64,
    /// The one after it.
    #[serde(default, with = "num::ms_opt")]
    next_funding_time: Option<i64>,
}

impl FundingRow {
    pub fn rate(self, symbol: String) -> ExchangeResult<FundingRate> {
        let rate = self.realized_rate.or(self.funding_rate);
        Ok(FundingRate {
            rate: rate.ok_or_else(|| invalid(format!("no funding rate for {symbol}")))?,
            symbol,
            funding_us: self.funding_time,
            interval_us: self
                .next_funding_time
                .map(|next| next - self.funding_time)
                .filter(|interval| *interval > 0),
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InterestRow {
    /// Contracts.
    #[serde(with = "num::dec")]
    oi: Decimal,
    #[serde(default, with = "num::dec_opt")]
    oi_usd: Option<Decimal>,
    #[serde(with = "num::ms")]
    ts: i64,
}

/// What the open contracts are worth in the settlement currency. On inverse
/// contracts the dollar figure is the size already.
fn worth(instrument: &Instrument, usd: Option<Decimal>) -> Option<Decimal> {
    usd.filter(|_| instrument.kind == InstrumentKind::Linear)
}

impl InterestRow {
    pub fn interest(self, instrument: &Instrument) -> OpenInterest {
        OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity: coins(instrument, self.oi),
            value: worth(instrument, self.oi_usd),
            ts_us: Some(self.ts),
        }
    }
}

/// Moment, contracts, coins, dollars.
#[derive(Deserialize)]
pub(crate) struct InterestPoint(Vec<String>);

impl InterestPoint {
    pub fn interest(self, instrument: &Instrument) -> ExchangeResult<OpenInterest> {
        let [ts, contracts, _, usd, ..] = self.0.as_slice() else {
            return Err(invalid("an open interest row is short"));
        };
        let row = InterestRow {
            oi: text_number(contracts)?,
            oi_usd: num::parse_decimal(usd),
            ts: ts.parse::<i64>().map_err(|_| invalid("no moment"))? * 1_000,
        };
        Ok(row.interest(instrument))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Wallet {
    #[serde(default, with = "num::dec_opt")]
    total_eq: Option<Decimal>,
    /// Given when the margin is shared by all currencies.
    #[serde(default, with = "num::dec_opt")]
    avail_eq: Option<Decimal>,
    #[serde(default)]
    details: Vec<Coin>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Coin {
    ccy: String,
    #[serde(default, with = "num::dec_opt")]
    eq: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cash_bal: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avail_eq: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avail_bal: Option<Decimal>,
}

impl Wallet {
    pub fn balances(self) -> ExchangeResult<Balances> {
        let assets = self
            .details
            .into_iter()
            .map(|coin| {
                let total = coin.eq.or(coin.cash_bal);
                let total = total.ok_or_else(|| invalid(format!("{} has no balance", coin.ccy)))?;
                Ok(AssetBalance {
                    available: coin.avail_eq.or(coin.avail_bal).unwrap_or_default(),
                    asset: coin.ccy,
                    total,
                })
            })
            .collect::<ExchangeResult<_>>()?;
        Ok(Balances {
            currency: self.total_eq.map(|_| "USD".to_owned()),
            equity: self.total_eq,
            available: self.avail_eq,
            assets,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    pub inst_id: String,
    /// `net`, `long` or `short`.
    pub pos_side: String,
    /// Contracts, negative for a short position of a `net` account.
    #[serde(default, with = "num::dec_opt")]
    pos: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    mgn_mode: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    avg_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    mark_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liq_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    lever: Option<Decimal>,
    /// Of an isolated position.
    #[serde(default, with = "num::dec_opt")]
    margin: Option<Decimal>,
    /// Of a cross position.
    #[serde(default, with = "num::dec_opt")]
    imr: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    upl: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    u_time: Option<i64>,
}

impl PositionRow {
    pub fn margin_mode(&self) -> Option<MarginMode> {
        match self.mgn_mode.as_deref()? {
            "cross" => Some(MarginMode::Cross),
            "isolated" => Some(MarginMode::Isolated),
            _ => None,
        }
    }

    /// The side of an open position, `None` when nothing is open.
    pub fn side(&self) -> ExchangeResult<Option<PositionSide>> {
        let Some(size) = self.pos.filter(|size| !size.is_zero()) else {
            return Ok(None);
        };
        Ok(Some(match self.pos_side.as_str() {
            "long" => PositionSide::Long,
            "short" => PositionSide::Short,
            "net" if size.is_sign_negative() => PositionSide::Short,
            "net" => PositionSide::Long,
            other => return Err(invalid(format!("unknown position side {other:?}"))),
        }))
    }

    /// `None` when nothing is open.
    pub fn position(self, book: &InstrumentBook) -> ExchangeResult<Option<Position>> {
        let Some(side) = self.side()? else {
            return Ok(None);
        };
        let instrument = known(book, &self.inst_id)?;
        Ok(Some(Position {
            symbol: instrument.symbol.clone(),
            side,
            quantity: coins(&instrument, self.pos.unwrap_or_default().abs()),
            entry_price: price(self.avg_px),
            mark_price: price(self.mark_px),
            liquidation_price: price(self.liq_px),
            leverage: self.lever,
            margin_mode: self.margin_mode(),
            margin: self.margin.or(self.imr),
            unrealized_pnl: self.upl,
            hedged: self.pos_side != "net",
            updated_us: self.u_time,
        }))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountConfig {
    /// 1 spot, 2 futures, 3 multi-currency margin, 4 portfolio margin.
    #[serde(default, with = "num::text_opt")]
    pub acct_lv: Option<String>,
    #[serde(default, with = "num::text_opt")]
    pub pos_mode: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Accepted {
    #[serde(default, with = "num::text_opt")]
    pub ord_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    pub algo_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    cl_ord_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    algo_cl_ord_id: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    pub ts: Option<i64>,
}

impl Accepted {
    /// What names the order after a change.
    pub fn edited(self, asked: &OrderId, algo: bool) -> ExchangeResult<EditAck> {
        let (id, client_id) = match algo {
            true => (
                self.algo_id.map(|id| format!("{ALGO}{id}")),
                self.algo_cl_ord_id,
            ),
            false => (self.ord_id, self.cl_ord_id),
        };
        Ok(EditAck::kept(NAME, asked, id, client_id)?.at(self.ts))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow {
    inst_id: String,
    pub ord_id: String,
    #[serde(default, with = "num::text_opt")]
    cl_ord_id: Option<String>,
    side: String,
    ord_type: String,
    state: String,
    #[serde(default, with = "num::text_opt")]
    tgt_ccy: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    sz: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    acc_fill_sz: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    avg_px: Option<Decimal>,
    /// Negative is paid.
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    fee_ccy: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    rebate: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    rebate_ccy: Option<String>,
    #[serde(default, with = "num::text_opt")]
    reduce_only: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    c_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    u_time: Option<i64>,
    // The last fill, in the account stream.
    #[serde(default, with = "num::text_opt")]
    trade_id: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    fill_sz: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fill_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fill_fee: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    fill_fee_ccy: Option<String>,
    #[serde(default, with = "num::text_opt")]
    exec_type: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    fill_time: Option<i64>,
}

fn order_status(state: &str) -> OrderStatus {
    match state {
        "live" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "mmp_canceled" => OrderStatus::Cancelled,
        _ => OrderStatus::Unknown,
    }
}

/// A fee is paid when positive here.
fn fee(amount: Option<Decimal>, asset: Option<String>) -> Option<Fee> {
    let amount = amount.filter(|amount| !amount.is_zero())?;
    Some(Fee {
        amount: -amount,
        asset: asset?,
    })
}

impl OrderRow {
    pub fn order(&self, book: &InstrumentBook) -> ExchangeResult<Order> {
        let instrument = known(book, &self.inst_id)?;
        let side = side(&self.side)?;
        let mut order = Order::new(
            &self.ord_id,
            instrument.symbol.clone(),
            side,
            order_status(&self.state),
            &self.state,
        );
        let (order_type, time_in_force) = match self.ord_type.as_str() {
            "market" | "optimal_limit_ioc" => (Some(OrderType::Market), None),
            "limit" => (Some(OrderType::Limit), Some(TimeInForce::GTC)),
            "post_only" => (Some(OrderType::Limit), Some(TimeInForce::PostOnly)),
            "fok" => (Some(OrderType::Limit), Some(TimeInForce::FOK)),
            "ioc" => (Some(OrderType::Limit), Some(TimeInForce::IOC)),
            _ => (None, None),
        };
        // A spot market order can be sized in the quote currency, and a buy is
        // unless it says otherwise.
        let by_value = instrument.kind == InstrumentKind::Spot
            && order_type == Some(OrderType::Market)
            && match self.tgt_ccy.as_deref() {
                Some(unit) => unit == "quote_ccy",
                None => side == OrderSide::Buy,
            };
        match by_value {
            true => order.quote_quantity = self.sz,
            false => order.quantity = self.sz.map(|size| coins(&instrument, size)),
        }
        order.client_order_id = self.cl_ord_id.clone();
        order.order_type = order_type;
        order.time_in_force = time_in_force;
        order.price = price(self.px);
        order.filled = coins(&instrument, self.acc_fill_sz.unwrap_or_default());
        order.avg_price = price(self.avg_px);
        order.fee = fee(self.fee, self.fee_ccy.clone())
            .or_else(|| fee(self.rebate, self.rebate_ccy.clone()));
        order.reduce_only = self.reduce_only.as_deref() == Some("true");
        order.created_us = self.c_time;
        order.updated_us = self.u_time;
        Ok(order)
    }

    /// The fill that this message of the account stream is about.
    pub fn last_fill(&self, book: &InstrumentBook) -> ExchangeResult<Option<Fill>> {
        let Some(size) = self.fill_sz.filter(|size| !size.is_zero()) else {
            return Ok(None);
        };
        let Some(fill_id) = self.trade_id.clone() else {
            return Ok(None);
        };
        let instrument = known(book, &self.inst_id)?;
        let at = self.fill_time.or(self.u_time);
        Ok(Some(Fill {
            fill_id,
            order_id: self.ord_id.clone(),
            client_order_id: self.cl_ord_id.clone(),
            symbol: instrument.symbol.clone(),
            side: side(&self.side)?,
            price: self.fill_px.ok_or_else(|| invalid("a fill has no price"))?,
            quantity: coins(&instrument, size),
            fee: fee(self.fill_fee, self.fill_fee_ccy.clone()),
            is_maker: self.exec_type.as_deref().map(|kind| kind == "M"),
            ts_us: at.ok_or_else(|| invalid("a fill has no time"))?,
        }))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AlgoRow {
    pub inst_id: String,
    pub algo_id: String,
    #[serde(default, with = "num::text_opt")]
    algo_cl_ord_id: Option<String>,
    side: String,
    pub state: String,
    /// The order that the trigger made.
    #[serde(default, with = "num::text_opt")]
    pub ord_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    tgt_ccy: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    sz: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub sl_trigger_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub sl_ord_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub tp_trigger_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub tp_ord_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    trigger_px: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ord_px: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    reduce_only: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    c_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    u_time: Option<i64>,
}

impl AlgoRow {
    pub fn created_us(&self) -> i64 {
        self.c_time.unwrap_or_default()
    }

    pub fn order(&self, book: &InstrumentBook) -> ExchangeResult<Order> {
        let instrument = known(book, &self.inst_id)?;
        let side = side(&self.side)?;
        let status = match self.state.as_str() {
            "live" | "pause" => OrderStatus::New,
            "canceled" => OrderStatus::Cancelled,
            "order_failed" => OrderStatus::Rejected,
            // An order was made, what became of it is said by that order.
            _ => OrderStatus::Unknown,
        };
        let mut order = Order::new(
            format!("{ALGO}{}", self.algo_id),
            instrument.symbol.clone(),
            side,
            status,
            &self.state,
        );
        let stop = price(self.sl_trigger_px);
        let profit = price(self.tp_trigger_px);
        // -1 is an order at the market.
        let (trigger, limit, kinds) = match (stop, profit) {
            (Some(at), None) => (
                Some(at),
                price(self.sl_ord_px),
                Some((OrderType::StopMarket, OrderType::StopLimit)),
            ),
            (None, Some(at)) => (
                Some(at),
                price(self.tp_ord_px),
                Some((OrderType::TakeProfitMarket, OrderType::TakeProfitLimit)),
            ),
            // Two triggers, or a trigger whose direction is not said.
            _ => (price(self.trigger_px).or(stop), price(self.ord_px), None),
        };
        order.order_type = kinds.map(|(market, limited)| match limit {
            Some(_) => limited,
            None => market,
        });
        order.trigger_price = trigger;
        order.price = limit;
        match self.tgt_ccy.as_deref() {
            Some("quote_ccy") => order.quote_quantity = self.sz,
            _ => order.quantity = self.sz.map(|size| coins(&instrument, size)),
        }
        order.client_order_id = self.algo_cl_ord_id.clone();
        order.reduce_only = self.reduce_only.as_deref() == Some("true");
        order.created_us = self.c_time;
        order.updated_us = self.u_time;
        Ok(order)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow {
    inst_id: String,
    trade_id: String,
    ord_id: String,
    #[serde(default, with = "num::text_opt")]
    cl_ord_id: Option<String>,
    /// Orders the rows of a list.
    pub bill_id: String,
    side: String,
    #[serde(with = "num::dec")]
    fill_px: Decimal,
    #[serde(with = "num::dec")]
    fill_sz: Decimal,
    #[serde(default, with = "num::text_opt")]
    exec_type: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default, with = "num::text_opt")]
    fee_ccy: Option<String>,
    #[serde(with = "num::ms")]
    ts: i64,
}

impl FillRow {
    pub fn fill(&self, book: &InstrumentBook) -> ExchangeResult<Fill> {
        let instrument = known(book, &self.inst_id)?;
        Ok(Fill {
            fill_id: self.trade_id.clone(),
            order_id: self.ord_id.clone(),
            client_order_id: self.cl_ord_id.clone(),
            symbol: instrument.symbol.clone(),
            side: side(&self.side)?,
            price: self.fill_px,
            quantity: coins(&instrument, self.fill_sz),
            fee: fee(self.fee, self.fee_ccy.clone()),
            is_maker: self.exec_type.as_deref().map(|kind| kind == "M"),
            ts_us: self.ts,
        })
    }
}
