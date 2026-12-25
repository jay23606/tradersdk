//! Rows MEXC sends, and what they become.

use std::time::Duration;

use rust_decimal::Decimal;
use serde::Deserialize;
use tradersdk_core::exchange::*;
use tradersdk_core::num;

/// Unified names of the instruments, to translate rows with.
pub(crate) struct Names<'a>(pub &'a InstrumentBook);

impl Names<'_> {
    /// The instrument of a native name. Lists of the account can name one that
    /// is delisted or not offered.
    pub fn find(&self, native: &str) -> Option<&Instrument> {
        self.0
            .all()
            .iter()
            .find(|instrument| instrument.native == native)
            .map(|instrument| &**instrument)
    }

    pub fn symbol(&self, native: &str) -> String {
        match self.find(native) {
            Some(instrument) => instrument.symbol.clone(),
            None => native.to_owned(),
        }
    }

    /// A size sent in contracts, in coins. A contract of unknown size cannot
    /// be converted.
    pub fn coins(&self, native: &str, contracts: Decimal) -> ExchangeResult<Decimal> {
        match self.find(native) {
            Some(instrument) => Ok(instrument.from_contracts(contracts)),
            None => Err(ExchangeError::invalid_response(
                crate::config::NAME,
                format!("no contract size for {native}"),
            )),
        }
    }
}

/// MEXC writes zero for a price or a size it does not have.
fn positive(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| *value > Decimal::ZERO)
}

// Instruments.

#[derive(Deserialize)]
pub(crate) struct SpotInfo {
    #[serde(default)]
    pub symbols: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotSymbol {
    symbol: String,
    #[serde(with = "num::text")]
    status: String,
    base_asset: String,
    quote_asset: String,
    #[serde(with = "num::int")]
    base_asset_precision: i64,
    #[serde(with = "num::int")]
    quote_precision: i64,
    #[serde(with = "num::int")]
    quote_asset_precision: i64,
    #[serde(default, with = "num::dec_opt")]
    base_size_precision: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    quote_amount_precision: Option<Decimal>,
    #[serde(default)]
    is_spot_trading_allowed: bool,
    #[serde(default, with = "num::int_opt")]
    trade_side_type: Option<i64>,
}

/// One step of a number with this many decimals.
fn step(decimals: i64) -> ExchangeResult<Decimal> {
    u32::try_from(decimals)
        .ok()
        .and_then(|scale| Decimal::try_new(1, scale).ok())
        .ok_or_else(|| {
            ExchangeError::invalid_response(crate::config::NAME, format!("{decimals} decimals"))
        })
}

impl SpotSymbol {
    pub fn instrument(self) -> ExchangeResult<Instrument> {
        let qty_step = step(self.base_asset_precision)?;
        // `baseSizePrecision` is the smallest size, and zero when there is none.
        let min_qty = positive(self.base_size_precision).map_or(qty_step, |min| min.max(qty_step));
        let mut instrument = Instrument::spot(&self.symbol, &self.base_asset, &self.quote_asset)
            .with_tick(step(self.quote_precision)?)
            .with_sizes(qty_step, Some(min_qty), None);
        instrument.quote_step = step(self.quote_asset_precision)?;
        instrument.min_notional = positive(self.quote_amount_precision);
        // Buy only, sell only and close only pairs are not open for orders.
        instrument.active = self.status == "1"
            && self.is_spot_trading_allowed
            && self.trade_side_type.unwrap_or(1) == 1;
        Ok(instrument)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Contract {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    settle_coin: String,
    #[serde(default, with = "num::int_opt")]
    future_type: Option<i64>,
    #[serde(with = "num::dec")]
    contract_size: Decimal,
    #[serde(with = "num::dec")]
    price_unit: Decimal,
    #[serde(with = "num::dec")]
    vol_unit: Decimal,
    #[serde(with = "num::dec")]
    min_vol: Decimal,
    #[serde(default, with = "num::dec_opt")]
    max_vol: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    limit_max_vol: Option<Decimal>,
    #[serde(default, with = "num::int_opt")]
    max_leverage: Option<i64>,
    #[serde(with = "num::int")]
    state: i64,
    #[serde(default)]
    api_allowed: Option<bool>,
}

impl Contract {
    /// Whether it is a perpetual, and not a dated future.
    pub fn is_perpetual(&self) -> bool {
        self.future_type.unwrap_or(1) == 1
    }

    pub fn instrument(self) -> Instrument {
        let mut instrument = Instrument::perp(
            &self.symbol,
            &self.base_coin,
            &self.quote_coin,
            &self.settle_coin,
        )
        .with_contract_size(self.contract_size)
        .with_tick(self.price_unit)
        .with_lots(
            self.vol_unit,
            Some(self.min_vol),
            positive(self.limit_max_vol).or(positive(self.max_vol)),
        );
        instrument.max_market_qty =
            positive(self.max_vol).map(|vol| instrument.from_contracts(vol));
        instrument.max_leverage = self.max_leverage.and_then(|most| u32::try_from(most).ok());
        instrument.active = self.state == 0 && self.api_allowed.unwrap_or(true);
        instrument
    }
}

// Market data.

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    #[serde(with = "num::ms")]
    pub server_time: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotTicker {
    #[serde(default, with = "num::dec_opt")]
    last_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bid_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask_price: Option<Decimal>,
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
}

impl SpotTicker {
    pub fn ticker(self, symbol: &str) -> Ticker {
        Ticker {
            symbol: symbol.to_owned(),
            last: positive(self.last_price),
            bid: positive(self.bid_price),
            ask: positive(self.ask_price),
            mark: None,
            index: None,
            high_24h: positive(self.high_price),
            low_24h: positive(self.low_price),
            open_24h: positive(self.open_price),
            volume_24h: self.volume,
            turnover_24h: self.quote_volume,
            ts_us: self.close_time,
        }
    }
}

#[derive(Deserialize)]
struct Share(#[serde(with = "num::dec_opt")] Option<Decimal>);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesTicker {
    #[serde(default, with = "num::dec_opt")]
    last_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    bid1: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ask1: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    fair_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    index_price: Option<Decimal>,
    #[serde(default, rename = "high24Price", with = "num::dec_opt")]
    high_24h: Option<Decimal>,
    #[serde(default, rename = "lower24Price", with = "num::dec_opt")]
    low_24h: Option<Decimal>,
    /// Changes since three moments, as shares. The first one is 24 hours ago.
    #[serde(default)]
    rise_fall_rates_of_timezone: Option<Vec<Share>>,
    #[serde(default, rename = "volume24", with = "num::dec_opt")]
    volume: Option<Decimal>,
    #[serde(default, rename = "amount24", with = "num::dec_opt")]
    amount: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    hold_vol: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    timestamp: Option<i64>,
}

impl FuturesTicker {
    pub fn ticker(self, instrument: &Instrument) -> Ticker {
        let volume = self.volume.map(|vol| instrument.from_contracts(vol));
        let last = positive(self.last_price);
        let changes = self.rise_fall_rates_of_timezone.unwrap_or_default();
        let open = last
            .zip(changes.first().and_then(|change| change.0))
            .and_then(|(last, change)| instrument.price_before(last, change));
        Ticker {
            symbol: instrument.symbol.clone(),
            last,
            bid: positive(self.bid1),
            ask: positive(self.ask1),
            mark: positive(self.fair_price),
            index: positive(self.index_price),
            high_24h: positive(self.high_24h),
            low_24h: positive(self.low_24h),
            open_24h: open,
            volume_24h: volume,
            // An inverse contract is counted in the quote currency already,
            // and `amount24` is in the base coin there.
            turnover_24h: match instrument.kind == InstrumentKind::Inverse {
                true => volume,
                false => self.amount,
            },
            ts_us: self.timestamp,
        }
    }

    pub fn open_interest(self, instrument: &Instrument) -> ExchangeResult<OpenInterest> {
        let Some(contracts) = self.hold_vol else {
            return Err(ExchangeError::invalid_response(
                crate::config::NAME,
                "a ticker without open interest",
            ));
        };
        let quantity = instrument.from_contracts(contracts);
        let value = match instrument.kind == InstrumentKind::Inverse {
            true => Some(quantity),
            false => positive(self.fair_price).map(|price| quantity * price),
        };
        Ok(OpenInterest {
            symbol: instrument.symbol.clone(),
            quantity,
            value,
            ts_us: self.timestamp,
        })
    }
}

type Level = (Decimal, Decimal);

fn levels(rows: Vec<Level>, quantity: impl Fn(Decimal) -> Decimal) -> Vec<BookLevel> {
    rows.into_iter()
        .map(|(price, size)| BookLevel {
            price,
            quantity: quantity(size),
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotDepth {
    #[serde(with = "num::int")]
    pub last_update_id: i64,
    #[serde(default)]
    pub bids: Vec<Level>,
    #[serde(default)]
    pub asks: Vec<Level>,
    #[serde(default, with = "num::ms_opt")]
    pub timestamp: Option<i64>,
}

impl SpotDepth {
    pub fn book(self, symbol: &str) -> OrderBook {
        OrderBook {
            symbol: symbol.to_owned(),
            bids: levels(self.bids, |size| size),
            asks: levels(self.asks, |size| size),
            sequence: u64::try_from(self.last_update_id).ok(),
            ts_us: self.timestamp,
        }
    }
}

/// Price, contracts and number of orders.
#[derive(Deserialize)]
pub(crate) struct ContractLevel(
    pub Decimal,
    pub Decimal,
    #[serde(default)] pub serde::de::IgnoredAny,
);

#[derive(Deserialize)]
pub(crate) struct FuturesDepth {
    #[serde(with = "num::int")]
    pub version: i64,
    #[serde(default)]
    pub bids: Vec<ContractLevel>,
    #[serde(default)]
    pub asks: Vec<ContractLevel>,
    #[serde(default, with = "num::ms_opt")]
    pub timestamp: Option<i64>,
}

impl FuturesDepth {
    pub fn book(self, instrument: &Instrument, depth: usize) -> OrderBook {
        let side = |rows: Vec<ContractLevel>| {
            let rows = rows.into_iter().take(depth).map(|row| (row.0, row.1));
            levels(rows.collect(), |vol| instrument.from_contracts(vol))
        };
        OrderBook {
            symbol: instrument.symbol.clone(),
            bids: side(self.bids),
            asks: side(self.asks),
            sequence: u64::try_from(self.version).ok(),
            ts_us: self.timestamp,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotTrade {
    #[serde(default, with = "num::text_opt")]
    id: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    qty: Decimal,
    #[serde(with = "num::ms")]
    time: i64,
    is_buyer_maker: bool,
}

impl SpotTrade {
    pub fn trade(self, symbol: &str) -> PublicTrade {
        PublicTrade {
            id: self.id,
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

#[derive(Deserialize)]
pub(crate) struct FuturesDeal {
    #[serde(default, with = "num::text_opt")]
    pub i: Option<String>,
    #[serde(with = "num::dec")]
    pub p: Decimal,
    /// Contracts.
    #[serde(with = "num::dec")]
    pub v: Decimal,
    /// Side of the taker: 1 buy, 2 sell.
    #[serde(rename = "T", with = "num::int")]
    pub side: i64,
    #[serde(with = "num::ms")]
    pub t: i64,
}

impl FuturesDeal {
    pub fn trade(self, instrument: &Instrument) -> ExchangeResult<PublicTrade> {
        Ok(PublicTrade {
            id: self.i,
            symbol: instrument.symbol.clone(),
            price: self.p,
            quantity: instrument.from_contracts(self.v),
            side: match self.side {
                1 => OrderSide::Buy,
                2 => OrderSide::Sell,
                other => {
                    return Err(ExchangeError::invalid_response(
                        crate::config::NAME,
                        format!("trade side {other} of {}", instrument.native),
                    ));
                }
            },
            ts_us: self.t,
        })
    }
}

/// Open time, open, high, low, close, volume, close time, quote volume.
#[derive(Deserialize)]
pub(crate) struct SpotCandle(
    #[serde(with = "num::ms")] i64,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    #[serde(with = "num::dec")] Decimal,
    serde::de::IgnoredAny,
    #[serde(with = "num::dec_opt")] Option<Decimal>,
);

impl SpotCandle {
    pub fn candle(self) -> Candle {
        Candle {
            open_us: self.0,
            open: self.1,
            high: self.2,
            low: self.3,
            close: self.4,
            volume: self.5,
            turnover: self.7,
        }
    }
}

/// Futures candles come as one list per column.
#[derive(Deserialize)]
pub(crate) struct FuturesCandles {
    #[serde(default)]
    time: Vec<i64>,
    #[serde(default)]
    open: Vec<Decimal>,
    #[serde(default)]
    high: Vec<Decimal>,
    #[serde(default)]
    low: Vec<Decimal>,
    #[serde(default)]
    close: Vec<Decimal>,
    #[serde(default)]
    vol: Vec<Decimal>,
    #[serde(default)]
    amount: Vec<Decimal>,
}

impl FuturesCandles {
    pub fn candles(self, instrument: &Instrument) -> ExchangeResult<Vec<Candle>> {
        let rows = self.time.len();
        let columns = [
            &self.open,
            &self.high,
            &self.low,
            &self.close,
            &self.vol,
            &self.amount,
        ];
        if columns.iter().any(|column| column.len() != rows) {
            return Err(ExchangeError::invalid_response(
                crate::config::NAME,
                "candle columns of different lengths",
            ));
        }
        Ok((0..rows)
            .map(|at| {
                let volume = instrument.from_contracts(self.vol[at]);
                Candle {
                    open_us: self.time[at] * 1_000_000,
                    open: self.open[at],
                    high: self.high[at],
                    low: self.low[at],
                    close: self.close[at],
                    volume,
                    turnover: Some(match instrument.kind == InstrumentKind::Inverse {
                        true => volume,
                        false => self.amount[at],
                    }),
                }
            })
            .collect())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Funding {
    #[serde(with = "num::dec")]
    funding_rate: Decimal,
    #[serde(default, with = "num::int_opt")]
    collect_cycle: Option<i64>,
    #[serde(default, alias = "settleTime", with = "num::ms_opt")]
    next_settle_time: Option<i64>,
}

impl Funding {
    pub fn rate(self, symbol: &str) -> ExchangeResult<FundingRate> {
        let Some(funding_us) = self.next_settle_time else {
            return Err(ExchangeError::invalid_response(
                crate::config::NAME,
                "a funding rate without its time",
            ));
        };
        Ok(FundingRate {
            symbol: symbol.to_owned(),
            rate: self.funding_rate,
            funding_us,
            interval_us: self.collect_cycle.map(|hours| {
                let hours = u64::try_from(hours).unwrap_or(0);
                Duration::from_secs(hours * 3600).as_micros() as i64
            }),
        })
    }
}

/// A page of a futures list. Some calls send the rows as `data` itself.
#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum Page<T> {
    Rows(Vec<T>),
    Paged {
        #[serde(rename = "resultList")]
        rows: Vec<T>,
    },
}

impl<T> Page<T> {
    pub fn rows(self) -> Vec<T> {
        match self {
            Self::Rows(rows) | Self::Paged { rows } => rows,
        }
    }
}

// Account.

#[derive(Deserialize)]
pub(crate) struct SpotAccount {
    #[serde(default)]
    pub balances: Vec<SpotBalance>,
}

#[derive(Deserialize)]
pub(crate) struct SpotBalance {
    pub asset: String,
    #[serde(default, with = "num::dec_opt")]
    pub free: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    pub locked: Option<Decimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesAsset {
    pub currency: String,
    #[serde(with = "num::dec")]
    pub equity: Decimal,
    #[serde(with = "num::dec")]
    pub available_balance: Decimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PositionRow {
    #[serde(with = "num::text")]
    pub position_id: String,
    pub symbol: String,
    /// Contracts.
    #[serde(with = "num::dec")]
    pub hold_vol: Decimal,
    /// 1 long, 2 short.
    #[serde(with = "num::int")]
    pub position_type: i64,
    /// 1 isolated, 2 cross.
    #[serde(with = "num::int")]
    pub open_type: i64,
    #[serde(default, with = "num::dec_opt")]
    hold_avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    liquidate_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    leverage: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    im: Option<Decimal>,
    #[serde(
        default,
        rename = "unRealizedPnl",
        alias = "unrealizedPnl",
        with = "num::dec_opt"
    )]
    unrealized_pnl: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    update_time: Option<i64>,
}

impl PositionRow {
    fn side(&self) -> ExchangeResult<PositionSide> {
        match self.position_type {
            1 => Ok(PositionSide::Long),
            2 => Ok(PositionSide::Short),
            other => Err(ExchangeError::invalid_response(
                crate::config::NAME,
                format!("position type {other} of {}", self.symbol),
            )),
        }
    }

    pub fn position(self, names: &Names, hedged: bool) -> ExchangeResult<Position> {
        Ok(Position {
            symbol: names.symbol(&self.symbol),
            side: self.side()?,
            quantity: names.coins(&self.symbol, self.hold_vol)?,
            entry_price: positive(self.hold_avg_price),
            mark_price: None,
            liquidation_price: positive(self.liquidate_price),
            leverage: positive(self.leverage),
            margin_mode: match self.open_type {
                1 => Some(MarginMode::Isolated),
                2 => Some(MarginMode::Cross),
                _ => None,
            },
            margin: self.im,
            unrealized_pnl: self.unrealized_pnl,
            hedged,
            updated_us: self.update_time,
        })
    }
}

/// Leverage of one side of a contract.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LeverageRow {
    #[serde(with = "num::int")]
    pub position_type: i64,
    #[serde(with = "num::int")]
    pub open_type: i64,
    #[serde(with = "num::int")]
    pub leverage: i64,
}

// Orders.

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotOrder {
    symbol: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    orig_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    orig_quote_order_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    executed_qty: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cummulative_quote_qty: Option<Decimal>,
    #[serde(default, alias = "cumulativeQuoteQty", with = "num::dec_opt")]
    cumulative_quote_qty: Option<Decimal>,
    #[serde(default)]
    status: String,
    #[serde(rename = "type", default)]
    order_type: String,
    #[serde(default)]
    side: String,
    #[serde(default, with = "num::dec_opt")]
    stop_price: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    update_time: Option<i64>,
}

pub(crate) fn spot_status(status: &str) -> OrderStatus {
    match status {
        "NEW" => OrderStatus::New,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" | "PARTIALLY_CANCELED" => OrderStatus::Cancelled,
        _ => OrderStatus::Unknown,
    }
}

impl SpotOrder {
    pub fn order(self, names: &Names) -> ExchangeResult<Order> {
        let side = match self.side.as_str() {
            "BUY" => OrderSide::Buy,
            "SELL" => OrderSide::Sell,
            other => {
                return Err(ExchangeError::invalid_response(
                    crate::config::NAME,
                    format!("an order with side \"{other}\""),
                ))
            }
        };
        let mut order = Order::new(
            self.order_id,
            names.symbol(&self.symbol),
            side,
            spot_status(&self.status),
            self.status,
        );
        let (order_type, time_in_force) = match self.order_type.as_str() {
            "LIMIT" => (Some(OrderType::Limit), Some(TimeInForce::GTC)),
            "LIMIT_MAKER" => (Some(OrderType::Limit), Some(TimeInForce::PostOnly)),
            "IMMEDIATE_OR_CANCEL" => (Some(OrderType::Limit), Some(TimeInForce::IOC)),
            "FILL_OR_KILL" => (Some(OrderType::Limit), Some(TimeInForce::FOK)),
            "MARKET" => (Some(OrderType::Market), None),
            _ => (None, None),
        };
        order.order_type = order_type;
        order.time_in_force = time_in_force;
        order.client_order_id = self.client_order_id;
        if order_type != Some(OrderType::Market) {
            order.price = positive(self.price);
        }
        order.trigger_price = positive(self.stop_price);
        order.quantity = positive(self.orig_qty);
        if order.quantity.is_none() {
            order.quote_quantity = positive(self.orig_quote_order_qty);
        }
        order.filled = self.executed_qty.unwrap_or_default();
        let spent = self.cummulative_quote_qty.or(self.cumulative_quote_qty);
        order.avg_price = spent
            .filter(|_| order.filled > Decimal::ZERO)
            .and_then(|spent| positive(spent.checked_div(order.filled)));
        order.created_us = self.time;
        order.updated_us = self.update_time;
        Ok(order)
    }
}

/// An order of futures, of HTTP and of the private stream.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesOrder {
    #[serde(with = "num::text")]
    pub order_id: String,
    pub symbol: String,
    #[serde(with = "num::int")]
    side: i64,
    #[serde(with = "num::int")]
    state: i64,
    #[serde(default, with = "num::text_opt")]
    external_oid: Option<String>,
    #[serde(default, with = "num::int_opt")]
    order_type: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    /// Contracts.
    #[serde(default, with = "num::dec_opt")]
    vol: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    deal_vol: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    deal_avg_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    taker_fee: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    maker_fee: Option<Decimal>,
    #[serde(default)]
    fee_currency: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    create_time: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    update_time: Option<i64>,
}

/// Sides 1 and 2 buy, 3 and 4 sell. 2 and 4 close a position.
fn futures_side(side: i64) -> ExchangeResult<(OrderSide, bool)> {
    Ok(match side {
        1 => (OrderSide::Buy, false),
        2 => (OrderSide::Buy, true),
        3 => (OrderSide::Sell, false),
        4 => (OrderSide::Sell, true),
        other => {
            return Err(ExchangeError::invalid_response(
                crate::config::NAME,
                format!("an order with side {other}"),
            ))
        }
    })
}

impl FuturesOrder {
    pub fn vol(&self) -> Option<Decimal> {
        self.vol
    }

    pub fn price(&self) -> Option<Decimal> {
        positive(self.price)
    }

    pub fn order(self, names: &Names) -> ExchangeResult<Order> {
        let (side, reduce_only) = futures_side(self.side)?;
        let coins = |contracts| names.coins(&self.symbol, contracts);
        let filled = coins(self.deal_vol.unwrap_or_default())?;
        // 1 pending, 2 in the book, 3 filled, 4 cancelled, 5 invalid.
        let status = match self.state {
            1 => OrderStatus::Pending,
            2 if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
            2 => OrderStatus::New,
            3 => OrderStatus::Filled,
            4 => OrderStatus::Cancelled,
            5 => OrderStatus::Rejected,
            _ => OrderStatus::Unknown,
        };
        let mut order = Order::new(
            self.order_id,
            names.symbol(&self.symbol),
            side,
            status,
            self.state.to_string(),
        );
        let (order_type, time_in_force) = match self.order_type {
            Some(1) => (Some(OrderType::Limit), Some(TimeInForce::GTC)),
            Some(2) => (Some(OrderType::Limit), Some(TimeInForce::PostOnly)),
            Some(3) => (Some(OrderType::Limit), Some(TimeInForce::IOC)),
            Some(4) => (Some(OrderType::Limit), Some(TimeInForce::FOK)),
            Some(5 | 6) => (Some(OrderType::Market), None),
            _ => (None, None),
        };
        order.order_type = order_type;
        order.time_in_force = time_in_force;
        order.client_order_id = self.external_oid;
        // A market order carries the worst price it may get.
        if order_type != Some(OrderType::Market) {
            order.price = positive(self.price);
        }
        order.quantity = positive(self.vol).map(coins).transpose()?;
        order.filled = filled;
        order.avg_price = positive(self.deal_avg_price);
        let fee = self.taker_fee.unwrap_or_default() + self.maker_fee.unwrap_or_default();
        order.fee = self
            .fee_currency
            .filter(|asset| !asset.is_empty() && !fee.is_zero())
            .map(|asset| Fee { amount: fee, asset });
        order.reduce_only = reduce_only;
        order.created_us = self.create_time;
        order.updated_us = self.update_time;
        Ok(order)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotFill {
    symbol: String,
    #[serde(with = "num::text")]
    id: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    qty: Decimal,
    #[serde(default, with = "num::dec_opt")]
    commission: Option<Decimal>,
    #[serde(default)]
    commission_asset: Option<String>,
    #[serde(with = "num::ms")]
    time: i64,
    is_buyer: bool,
    #[serde(default)]
    is_maker: Option<bool>,
}

fn fee(amount: Option<Decimal>, asset: Option<String>) -> Option<Fee> {
    let asset = asset.filter(|asset| !asset.is_empty())?;
    Some(Fee {
        amount: amount?,
        asset,
    })
}

impl SpotFill {
    pub fn fill(self, names: &Names) -> Fill {
        Fill {
            fill_id: self.id,
            order_id: self.order_id,
            client_order_id: self.client_order_id,
            symbol: names.symbol(&self.symbol),
            side: match self.is_buyer {
                true => OrderSide::Buy,
                false => OrderSide::Sell,
            },
            price: self.price,
            quantity: self.qty,
            fee: fee(self.commission, self.commission_asset),
            is_maker: self.is_maker,
            ts_us: self.time,
        }
    }
}

/// A fill of futures, of HTTP and of the private stream.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FuturesFill {
    #[serde(with = "num::text")]
    id: String,
    pub symbol: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    external_oid: Option<String>,
    #[serde(with = "num::int")]
    side: i64,
    /// Contracts.
    #[serde(with = "num::dec")]
    vol: Decimal,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    fee_currency: Option<String>,
    #[serde(with = "num::ms")]
    pub timestamp: i64,
    #[serde(default, alias = "isTaker")]
    taker: Option<bool>,
}

impl FuturesFill {
    pub fn fill(self, names: &Names) -> ExchangeResult<Fill> {
        Ok(Fill {
            quantity: names.coins(&self.symbol, self.vol)?,
            fill_id: self.id,
            order_id: self.order_id,
            client_order_id: self.external_oid,
            symbol: names.symbol(&self.symbol),
            side: futures_side(self.side)?.0,
            price: self.price,
            fee: fee(self.fee, self.fee_currency),
            is_maker: self.taker.map(|taker| !taker),
            ts_us: self.timestamp,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_page_without_rows_is_not_an_empty_list() {
        let page = |value| serde_json::from_value::<Page<i64>>(value).map(Page::rows);
        assert_eq!(page(json!([1, 2])).unwrap(), [1, 2]);
        assert_eq!(page(json!({"resultList": [3]})).unwrap(), [3]);
        assert!(page(json!({"totalCount": 0})).is_err());
    }

    #[test]
    fn an_unknown_position_type_is_an_error() {
        let side = |kind: i64| {
            let row = json!({
                "positionId": 1, "symbol": "BTC_USDT", "holdVol": 5,
                "positionType": kind, "openType": 1
            });
            serde_json::from_value::<PositionRow>(row).unwrap().side()
        };
        assert_eq!(side(1).unwrap(), PositionSide::Long);
        assert_eq!(side(2).unwrap(), PositionSide::Short);
        assert!(side(3).is_err());
    }
}
