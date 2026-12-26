//! What an exchange lists and the rules its orders must follow.

use crate::error::{ErrorKind, ExchangeError, ExchangeResult};
use crate::models::{MarketType, OrderSide};
use crate::symbol::unified;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

/// How the size and the profit of an instrument are counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstrumentKind {
    /// Coins change hands.
    Spot,
    /// A perpetual settled in the quote currency. Sizes are in base coins.
    Linear,
    /// A perpetual settled in the base coin. Sizes are in the quote currency.
    Inverse,
}

/// Which prices an instrument accepts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceRule {
    /// Multiples of one tick.
    Tick(Decimal),
    /// A number of significant digits. Whole numbers are always accepted.
    SignificantDigits {
        /// Significant digits.
        digits: u32,
        /// Most digits after the point.
        max_decimals: u32,
    },
    /// The tick depends on the price. Bands are sorted by `from`.
    Bands(Vec<PriceBand>),
}

/// The tick of prices from `from` up to the next band.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceBand {
    /// Lowest price of the band.
    pub from: Decimal,
    /// Tick inside the band.
    pub tick: Decimal,
}

/// Where a price between two ticks goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rounding {
    /// To the lower tick.
    Down,
    /// To the upper tick.
    Up,
    /// To the closer tick.
    Nearest,
}

impl PriceRule {
    /// The distance between two prices at `price`.
    pub fn tick_at(&self, price: Decimal) -> Decimal {
        match self {
            Self::Tick(tick) => *tick,
            Self::SignificantDigits {
                digits,
                max_decimals,
            } => {
                let decimals = *digits as i32 - 1 - magnitude(price);
                Decimal::new(1, decimals.clamp(0, *max_decimals as i32) as u32)
            }
            Self::Bands(bands) => bands
                .iter()
                .rev()
                .find(|band| price >= band.from)
                .or(bands.first())
                .map_or(Decimal::ZERO, |band| band.tick),
        }
    }

    /// Move `price` to an accepted one.
    pub fn round(&self, price: Decimal, rounding: Rounding) -> Decimal {
        let tick = self.tick_at(price);
        if tick <= Decimal::ZERO {
            return price;
        }
        let rest = price % tick;
        if rest.is_zero() {
            return price.normalize();
        }
        let down = price - rest;
        let up = match rounding {
            Rounding::Down => false,
            Rounding::Up => true,
            Rounding::Nearest => rest * Decimal::TWO >= tick,
        };
        (if up { down + tick } else { down }).normalize()
    }
}

/// Power of ten of the first significant digit: 0 for 5, 2 for 123, -3 for 0.001.
fn magnitude(value: Decimal) -> i32 {
    let value = value.normalize();
    let digits = value
        .mantissa()
        .unsigned_abs()
        .checked_ilog10()
        .unwrap_or(0);
    digits as i32 - value.scale() as i32
}

/// An instrument and its order rules.
///
/// Sizes here and in every call of the crate are in base coins, on inverse
/// perpetuals in the quote currency. They are never in contracts: an adapter
/// converts with [`Instrument::to_contracts`] right before it sends an order.
///
/// ```
/// use rust_decimal::Decimal;
/// use tradersdk_core::exchange::Instrument;
///
/// // One contract is 0.01 BTC, orders go in steps of 0.1 contract.
/// let btc = Instrument::perp("BTC-USDT-SWAP", "BTC", "USDT", "USDT")
///     .with_contract_size("0.01".parse().unwrap())
///     .with_lots("0.1".parse().unwrap(), Some("0.1".parse().unwrap()), None);
/// assert_eq!(btc.symbol, "BTC/USDT:USDT");
/// assert_eq!(btc.qty_step.to_string(), "0.001");
/// assert_eq!(btc.to_contracts("0.5".parse().unwrap()), Decimal::from(50));
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Instrument {
    /// Unified symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
    pub symbol: String,
    /// Symbol of the exchange.
    pub native: String,
    /// Numeric or internal id, on exchanges that use one in requests.
    pub native_id: Option<String>,
    /// Base coin.
    pub base: String,
    /// Quote currency.
    pub quote: String,
    /// Settlement currency of a perpetual.
    pub settle: Option<String>,
    /// Spot or swap.
    pub market_type: MarketType,
    /// How sizes are counted.
    pub kind: InstrumentKind,
    /// Size of one contract, in the unit of sizes. 1 on spot.
    pub contract_size: Decimal,
    /// Accepted prices.
    pub price_rule: PriceRule,
    /// Sizes are multiples of this.
    pub qty_step: Decimal,
    /// Smallest size of an order.
    pub min_qty: Option<Decimal>,
    /// Largest size of a limit order.
    pub max_qty: Option<Decimal>,
    /// Largest size of a market order, when it differs from `max_qty`.
    pub max_market_qty: Option<Decimal>,
    /// Step of an amount given in the quote currency (spot market orders).
    pub quote_step: Decimal,
    /// Smallest value of an order in the quote currency.
    pub min_notional: Option<Decimal>,
    /// Highest leverage.
    pub max_leverage: Option<u32>,
    /// Whether the instrument trades normally. When it does not, only orders
    /// that reduce a position are sent.
    pub active: bool,
}

impl Instrument {
    /// A spot pair with no rules yet.
    pub fn spot(native: impl Into<String>, base: &str, quote: &str) -> Self {
        let (base, quote) = (base.to_uppercase(), quote.to_uppercase());
        Self {
            symbol: unified(&base, &quote, None),
            native: native.into(),
            native_id: None,
            base,
            quote,
            settle: None,
            market_type: MarketType::Spot,
            kind: InstrumentKind::Spot,
            contract_size: Decimal::ONE,
            price_rule: PriceRule::Tick(Decimal::new(1, 8)),
            qty_step: Decimal::new(1, 8),
            min_qty: None,
            max_qty: None,
            max_market_qty: None,
            quote_step: Decimal::new(1, 8),
            min_notional: None,
            max_leverage: None,
            active: true,
        }
    }

    /// A perpetual with no rules yet. It is inverse when it settles in `base`.
    pub fn perp(native: impl Into<String>, base: &str, quote: &str, settle: &str) -> Self {
        let spot = Self::spot(native, base, quote);
        let settle = settle.to_uppercase();
        Self {
            symbol: unified(&spot.base, &spot.quote, Some(&settle)),
            kind: if settle == spot.base {
                InstrumentKind::Inverse
            } else {
                InstrumentKind::Linear
            },
            settle: Some(settle),
            market_type: MarketType::Swap,
            ..spot
        }
    }

    /// Set the size of one contract. Call it before [`Instrument::with_lots`].
    pub fn with_contract_size(mut self, size: Decimal) -> Self {
        self.contract_size = size;
        self
    }

    /// Set the size rules from numbers the exchange gives in contracts.
    pub fn with_lots(mut self, step: Decimal, min: Option<Decimal>, max: Option<Decimal>) -> Self {
        let size = |contracts: Decimal| (contracts * self.contract_size).normalize();
        (self.qty_step, self.min_qty, self.max_qty) = (size(step), min.map(size), max.map(size));
        self
    }

    /// Set the size rules from numbers the exchange gives in coins.
    pub fn with_sizes(mut self, step: Decimal, min: Option<Decimal>, max: Option<Decimal>) -> Self {
        (self.qty_step, self.min_qty, self.max_qty) = (step, min, max);
        self
    }

    /// Set one tick for all prices.
    pub fn with_tick(mut self, tick: Decimal) -> Self {
        self.price_rule = PriceRule::Tick(tick);
        self
    }

    /// Size in contracts.
    pub fn to_contracts(&self, qty: Decimal) -> Decimal {
        if self.contract_size.is_zero() {
            return qty;
        }
        (qty / self.contract_size).normalize()
    }

    /// Size of a number of contracts.
    pub fn from_contracts(&self, contracts: Decimal) -> Decimal {
        (contracts * self.contract_size).normalize()
    }

    /// Value of a size in the quote currency.
    pub fn notional(&self, qty: Decimal, price: Decimal) -> Decimal {
        match self.kind {
            InstrumentKind::Inverse => qty,
            _ => qty * price,
        }
    }

    /// Size worth `amount` of the quote currency.
    pub fn qty_for_quote(&self, amount: Decimal, price: Decimal) -> Decimal {
        match self.kind {
            InstrumentKind::Inverse => amount,
            _ if price.is_zero() => Decimal::ZERO,
            _ => amount / price,
        }
    }

    /// Round a size down to the step.
    pub fn round_qty(&self, qty: Decimal) -> Decimal {
        if self.qty_step <= Decimal::ZERO {
            return qty.normalize();
        }
        (qty - qty % self.qty_step).normalize()
    }

    /// The price before a change, given as a share: 0.05 is a rise of 5%.
    /// Rounded to the closer price step.
    pub fn price_before(&self, now: Decimal, change: Decimal) -> Option<Decimal> {
        let factor = Decimal::ONE + change;
        if now <= Decimal::ZERO || factor <= Decimal::ZERO {
            return None;
        }
        let before = now.checked_div(factor)?;
        Some(self.nearest_price(before))
    }

    /// Round the price of a limit order so that it is never worse than asked:
    /// a buy goes down, a sell goes up.
    pub fn round_price(&self, price: Decimal, side: OrderSide) -> Decimal {
        self.price_rule.round(
            price,
            match side {
                OrderSide::Buy => Rounding::Down,
                OrderSide::Sell => Rounding::Up,
            },
        )
    }

    /// Round a trigger price to the closest accepted one.
    pub fn nearest_price(&self, price: Decimal) -> Decimal {
        self.price_rule.round(price, Rounding::Nearest)
    }

    /// Largest size of one order.
    pub fn max_order_qty(&self, market: bool) -> Option<Decimal> {
        if market {
            self.max_market_qty.or(self.max_qty)
        } else {
            self.max_qty
        }
    }
}

/// The instruments of one market, found by any common spelling.
#[derive(Debug, Default)]
pub struct InstrumentBook {
    all: Vec<Arc<Instrument>>,
    exact: HashMap<String, usize>,
    compact: HashMap<String, Vec<usize>>,
}

impl InstrumentBook {
    /// Index a list of instruments.
    pub fn new(instruments: Vec<Instrument>) -> Self {
        let mut book = Self::default();
        for (index, instrument) in instruments.into_iter().enumerate() {
            let Instrument {
                symbol,
                native,
                base,
                quote,
                ..
            } = &instrument;
            // The unified symbol wins over a native one with the same text.
            book.exact.insert(symbol.clone(), index);
            book.exact.entry(native.clone()).or_insert(index);
            for spelling in [
                compact(symbol),
                compact(native),
                compact(&format!("{base}{quote}")),
            ] {
                let same = book.compact.entry(spelling).or_default();
                if same.last() != Some(&index) {
                    same.push(index);
                }
            }
            book.all.push(Arc::new(instrument));
        }
        book
    }

    /// Every instrument.
    pub fn all(&self) -> &[Arc<Instrument>] {
        &self.all
    }

    /// Whether the list is empty.
    pub fn is_empty(&self) -> bool {
        self.all.is_empty()
    }

    /// Find an instrument by its unified symbol, its native symbol, or a
    /// spelling without separators such as `btcusdt`.
    ///
    /// A spelling that fits several instruments is an error, and so is a bare
    /// coin: nothing is guessed.
    pub fn find(&self, exchange: &'static str, symbol: &str) -> ExchangeResult<Arc<Instrument>> {
        let symbol = symbol.trim();
        if let Some(index) = self.exact.get(symbol) {
            return Ok(self.all[*index].clone());
        }
        match self.compact.get(&compact(symbol)).map(Vec::as_slice) {
            Some([index]) => Ok(self.all[*index].clone()),
            Some(several) => {
                let names: Vec<&str> = several
                    .iter()
                    .map(|index| self.all[*index].symbol.as_str())
                    .collect();
                Err(ExchangeError::new(
                    ErrorKind::SymbolNotFound,
                    exchange,
                    format!("{symbol} is ambiguous: {}", names.join(", ")),
                ))
            }
            None => Err(ExchangeError::symbol_not_found(exchange, symbol)),
        }
    }
}

fn compact(symbol: &str) -> String {
    symbol
        .chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_uppercase)
        .collect()
}

/// Keeps the instruments of an adapter in memory.
///
/// The list is loaded once however many calls wait for it. If a reload fails,
/// the old list stays in use.
///
/// An adapter takes its cache from
/// [`ExchangeConfig::instrument_cache`](super::ExchangeConfig::instrument_cache),
/// and shares it with the adapters and streams made from clones of the config.
#[derive(Debug, Default)]
pub struct InstrumentCache {
    state: RwLock<Option<Loaded>>,
    loading: tokio::sync::Mutex<()>,
    beside: Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

#[derive(Debug, Clone)]
struct Loaded {
    book: Arc<InstrumentBook>,
    /// When the list was read.
    read_at: Instant,
    /// When the last attempt to read it ended.
    tried_at: Instant,
}

impl InstrumentCache {
    /// Age at which a request for the whole list reloads it.
    pub const FRESH: Duration = Duration::from_secs(3600);
    /// Age at which an order reloads the list. An order does not wait for a
    /// reload before that, so read the whole list from time to time to keep
    /// the rules fresh.
    pub const USABLE: Duration = Duration::from_secs(24 * 3600);
    /// Shortest time between two attempts.
    pub const RETRY: Duration = Duration::from_secs(10);

    /// An empty cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// What an adapter reads together with the list and does not find in an
    /// [`Instrument`]: one value of each type, empty at first.
    ///
    /// Adapters that share a list load it once for all of them, so what comes
    /// with it has to be shared as well.
    pub fn beside<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        let mut beside = self.beside.lock().unwrap_or_else(PoisonError::into_inner);
        let value = beside
            .entry(TypeId::of::<T>())
            .or_insert_with(|| Arc::new(T::default()))
            .clone();
        value.downcast().expect("the value is kept under its type")
    }

    /// The list, read again when it is older than `max_age`.
    pub async fn get<L, F>(
        &self,
        exchange: &'static str,
        max_age: Duration,
        load: L,
    ) -> ExchangeResult<Arc<InstrumentBook>>
    where
        L: FnOnce() -> F + Send,
        F: Future<Output = ExchangeResult<Vec<Instrument>>> + Send,
    {
        if let Some(book) = self.fresh(max_age) {
            return Ok(book);
        }
        let _one_at_a_time = self.loading.lock().await;
        if let Some(book) = self.fresh(max_age) {
            return Ok(book);
        }
        let result = load().await.and_then(|list| {
            if list.is_empty() {
                Err(ExchangeError::invalid_response(
                    exchange,
                    "the list of instruments is empty",
                ))
            } else {
                Ok(Arc::new(InstrumentBook::new(list)))
            }
        });
        let now = Instant::now();
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        match (result, state.as_mut()) {
            (Ok(book), _) => {
                *state = Some(Loaded {
                    book: book.clone(),
                    read_at: now,
                    tried_at: now,
                });
                Ok(book)
            }
            (Err(error), Some(old)) => {
                tracing::warn!(exchange, %error, "instruments not reloaded, the old list stays");
                old.tried_at = now;
                Ok(old.book.clone())
            }
            (Err(error), None) => Err(error),
        }
    }

    fn fresh(&self, max_age: Duration) -> Option<Arc<InstrumentBook>> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        let loaded = state.as_ref()?;
        let usable = loaded.read_at.elapsed() < max_age
            || (loaded.tried_at > loaded.read_at && loaded.tried_at.elapsed() < Self::RETRY);
        usable.then(|| loaded.book.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::num::plain;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn d(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    #[test]
    fn sizes_round_down_without_float_dust() {
        let pair = Instrument::spot("X", "X", "USDT").with_sizes(d("0.1"), None, None);
        let dust = crate::num::decimal_from_f64(0.1 + 0.2).unwrap();
        assert_eq!(plain(pair.round_qty(dust)), "0.3");
        let pair = pair.with_sizes(d("0.01"), None, None);
        assert_eq!(plain(pair.round_qty(d("0.29"))), "0.29");
        assert_eq!(plain(pair.round_qty(d("0.57"))), "0.57");
        assert_eq!(plain(pair.round_qty(d("1.239"))), "1.23");
        let pair = pair.with_sizes(d("10"), None, None);
        assert_eq!(plain(pair.round_qty(d("1234"))), "1230");
    }

    #[test]
    fn prices_are_never_worse_than_asked() {
        let pair = Instrument::spot("X", "X", "USDT").with_tick(d("0.05"));
        assert_eq!(plain(pair.round_price(d("1.08"), OrderSide::Buy)), "1.05");
        assert_eq!(plain(pair.round_price(d("1.08"), OrderSide::Sell)), "1.1");
        assert_eq!(plain(pair.nearest_price(d("1.08"))), "1.1");
        assert_eq!(plain(pair.nearest_price(d("1.07"))), "1.05");
        assert_eq!(plain(pair.round_price(d("1.10"), OrderSide::Buy)), "1.1");
    }

    #[test]
    fn the_price_before_a_change() {
        let pair = Instrument::spot("X", "X", "USDT").with_tick(d("0.05"));
        let before = |now, change| pair.price_before(d(now), d(change)).map(plain);
        assert_eq!(before("105", "0.05").as_deref(), Some("100"));
        assert_eq!(before("80", "-0.2").as_deref(), Some("100"));
        assert_eq!(before("100", "0").as_deref(), Some("100"));
        // 100 / 1.0333 = 96.777...
        assert_eq!(before("100", "0.0333").as_deref(), Some("96.8"));
        assert_eq!(before("100", "-1"), None);
        assert_eq!(before("0", "0.05"), None);
    }

    #[test]
    fn significant_digits() {
        let rule = PriceRule::SignificantDigits {
            digits: 5,
            max_decimals: 6,
        };
        for (price, expected) in [
            ("1234.56", "1234.5"),
            ("0.0012345678", "0.001234"),
            ("123456.7", "123456"),
            ("1.234567", "1.2345"),
        ] {
            assert_eq!(plain(rule.round(d(price), Rounding::Down)), expected);
        }
    }

    #[test]
    fn price_bands() {
        let rule = PriceRule::Bands(vec![
            PriceBand {
                from: d("0"),
                tick: d("0.01"),
            },
            PriceBand {
                from: d("100"),
                tick: d("0.5"),
            },
        ]);
        assert_eq!(plain(rule.round(d("99.999"), Rounding::Down)), "99.99");
        assert_eq!(plain(rule.round(d("100.7"), Rounding::Down)), "100.5");
    }

    #[test]
    fn contracts_and_coins() {
        let linear = Instrument::perp("BTC_USDT", "BTC", "USDT", "USDT")
            .with_contract_size(d("0.0001"))
            .with_lots(d("1"), Some(d("1")), Some(d("1000000")));
        assert_eq!(linear.kind, InstrumentKind::Linear);
        assert_eq!(plain(linear.to_contracts(d("0.05"))), "500");
        assert_eq!(plain(linear.from_contracts(d("500"))), "0.05");
        assert_eq!(linear.max_qty, Some(d("100")));
        assert_eq!(linear.notional(d("0.05"), d("60000")), d("3000"));

        let inverse = Instrument::perp("BTCUSD", "BTC", "USD", "BTC").with_contract_size(d("100"));
        assert_eq!(inverse.kind, InstrumentKind::Inverse);
        assert_eq!(inverse.symbol, "BTC/USD:BTC");
        assert_eq!(plain(inverse.to_contracts(d("500"))), "5");
        assert_eq!(inverse.notional(d("500"), d("60000")), d("500"));
    }

    #[test]
    fn symbols_are_found_by_any_spelling_and_never_guessed() {
        let book = InstrumentBook::new(vec![
            Instrument::perp("BTC-USDT-SWAP", "BTC", "USDT", "USDT"),
            Instrument::perp("BTC-USDC-SWAP", "BTC", "USDC", "USDC"),
            Instrument::perp("BTC-USD-SWAP", "BTC", "USD", "BTC"),
            Instrument::perp("BTC-USD_UM-SWAP", "BTC", "USD", "USDC"),
        ]);
        for spelling in [
            "BTC/USDT:USDT",
            "BTC-USDT-SWAP",
            "BTCUSDT",
            "btcusdt",
            "BTC_USDT",
            "BTC/USDT",
        ] {
            let found = book.find("okx", spelling).unwrap();
            assert_eq!(found.native, "BTC-USDT-SWAP", "{spelling}");
        }
        assert_eq!(book.find("okx", "BTCUSDC").unwrap().quote, "USDC");
        for wrong in ["BTC", "BTCUSD", "ETHUSDT", ""] {
            let error = book.find("okx", wrong).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::SymbolNotFound, "{wrong}");
        }
        assert!(book
            .find("okx", "BTCUSD")
            .unwrap_err()
            .message()
            .contains("ambiguous"));
    }

    #[tokio::test]
    async fn the_list_is_loaded_once_and_survives_a_failed_reload() {
        let cache = InstrumentCache::new();
        let loads = AtomicUsize::new(0);
        let load = || async {
            loads.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(vec![Instrument::spot("BTCUSDT", "BTC", "USDT")])
        };
        let hour = InstrumentCache::FRESH;
        let (a, b) = tokio::join!(cache.get("x", hour, load), cache.get("x", hour, load));
        assert_eq!(a.unwrap().all().len(), 1);
        assert_eq!(b.unwrap().all().len(), 1);
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let fail = || async { Err(ExchangeError::new(ErrorKind::Timeout, "x", "")) };
        let kept = cache.get("x", Duration::ZERO, fail).await.unwrap();
        assert_eq!(kept.all().len(), 1);

        let empty = InstrumentCache::new();
        assert!(empty.get("x", hour, fail).await.is_err());
        let nothing = || async { Ok(vec![]) };
        assert!(empty.get("x", hour, nothing).await.is_err());
    }

    #[test]
    fn a_value_beside_the_list_is_one_for_everybody() {
        let cache = InstrumentCache::new();
        let names: Arc<Mutex<Vec<&str>>> = cache.beside();
        names.lock().unwrap().push("BTC");
        assert_eq!(*cache.beside::<Mutex<Vec<&str>>>().lock().unwrap(), ["BTC"]);
        assert_eq!(*cache.beside::<Mutex<u32>>().lock().unwrap(), 0);
    }
}
