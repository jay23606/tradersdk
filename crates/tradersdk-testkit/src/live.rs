//! Public endpoints of the real exchange, checked by hand.
//!
//! Put the call into an ignored test of the adapter and run it with
//! `cargo test -p <crate> -- --ignored --nocapture`. No key is needed and no
//! order is sent.

use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tradersdk_core::exchange::{
    Candle, Capability, ErrorKind, Exchange, ExchangeError, ExchangeResult, Interval, Ticker,
};

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

/// Candles that [`check_public`] reads to look at the seams of the pages. No
/// exchange but Hyperliquid gives as many at once.
const LONG: u32 = 2_500;

const INTERVALS: [Interval; 12] = [
    Interval::M1,
    Interval::M3,
    Interval::M5,
    Interval::M15,
    Interval::M30,
    Interval::H1,
    Interval::H2,
    Interval::H4,
    Interval::H6,
    Interval::H12,
    Interval::D1,
    Interval::W1,
];

/// How far the data of a market may be off. The default is for a busy market.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Age of the order book.
    pub book_age_us: i64,
    /// Age of the ticker.
    pub ticker_age_us: i64,
    /// Age of the last trade.
    pub trade_age_us: i64,
    /// Distance of the prices of the ticker from the best bid, as a share of it.
    pub price_band: Decimal,
    /// Difference between the volume of 24 hours in the ticker and that of the
    /// candles, as a share of it.
    pub volume_band: Decimal,
    /// Whether candles may be missing, because nobody traded in that time.
    pub holes: bool,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            book_age_us: MINUTE,
            ticker_age_us: 10 * MINUTE,
            trade_age_us: HOUR,
            price_band: Decimal::new(2, 2),
            volume_band: Decimal::new(5, 2),
            holes: false,
        }
    }
}

impl Limits {
    /// For a market with hours between two trades.
    pub fn quiet() -> Self {
        Self {
            book_age_us: HOUR,
            ticker_age_us: 24 * HOUR,
            trade_age_us: 24 * HOUR,
            price_band: Decimal::new(1, 1),
            holes: true,
            ..Self::default()
        }
    }
}

struct Report {
    lines: Vec<String>,
    problems: Vec<String>,
}

impl Report {
    fn read<T>(&mut self, what: &str, answer: ExchangeResult<T>) -> Option<T> {
        match answer {
            Ok(value) => Some(value),
            Err(error) => {
                self.problems.push(format!("{what}: {error}"));
                None
            }
        }
    }

    fn expect(&mut self, true_: bool, problem: impl Into<String>) {
        if !true_ {
            self.problems.push(problem.into());
        }
    }

    fn line(&mut self, line: String) {
        self.lines.push(line);
    }
}

fn now_us() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |time| time.as_micros() as i64)
}

/// Read every public call the adapter lists for a busy symbol and compare the
/// answers with each other and with the clock. Returns what was read.
///
/// # Panics
///
/// With the list of problems.
pub async fn check_public(exchange: &dyn Exchange, symbol: &str) -> String {
    check_public_within(exchange, symbol, &Limits::default()).await
}

/// [`check_public`] for a market that needs other limits.
///
/// # Panics
///
/// With the list of problems.
pub async fn check_public_within(exchange: &dyn Exchange, symbol: &str, limits: &Limits) -> String {
    look(exchange, symbol, limits).await.finish()
}

/// Read again after the wait that a used up limit asks for: this check sends more
/// requests at once than some exchanges allow.
async fn patient<T, F>(read: impl Fn() -> F) -> ExchangeResult<T>
where
    F: Future<Output = ExchangeResult<T>>,
{
    for _ in 0..5 {
        let answer = read().await;
        let wait = answer.as_ref().err().and_then(ExchangeError::retry_after);
        let Some(wait) = wait.filter(|wait| *wait <= Duration::from_secs(60)) else {
            return answer;
        };
        tokio::time::sleep(wait).await;
    }
    read().await
}

async fn look(exchange: &dyn Exchange, symbol: &str, limits: &Limits) -> Report {
    let mut report = Report {
        lines: vec![format!("{} {:?}", exchange.name(), exchange.market_type())],
        problems: Vec::new(),
    };
    let listed = exchange.capabilities();

    report.read("ping", patient(|| exchange.ping()).await);
    if listed.has(Capability::ServerTime) {
        // The first call may open a connection, which takes time.
        report.read("server time", patient(|| exchange.server_time_us()).await);
        let before = now_us();
        let time = patient(|| exchange.server_time_us()).await;
        let now = before + (now_us() - before) / 2;
        if let Some(time) = report.read("server time", time) {
            report.line(format!("clock differs by {} us", time - now));
            report.expect(
                (time - now).abs() < MINUTE,
                format!("server time is {time}"),
            );
        }
    }
    if let Some(book) = report.read("instruments", patient(|| exchange.instruments()).await) {
        let active = book.all().iter().filter(|item| item.active).count();
        report.line(format!("{} instruments, {active} active", book.all().len()));
        report.expect(active > 0, "no active instruments");
        for item in book.all() {
            let sane = item.qty_step > Decimal::ZERO
                && item.contract_size > Decimal::ZERO
                && !item.base.is_empty()
                && !item.quote.is_empty();
            report.expect(sane || !item.active, format!("bad instrument {item:?}"));
        }
    }
    let Some(instrument) = report.read(symbol, patient(|| exchange.instrument(symbol)).await)
    else {
        return report;
    };
    report.line(format!("{instrument:?}"));

    let mut price = None;
    if listed.has(Capability::OrderBook) {
        if let Some(book) = report.read(
            "order book",
            patient(|| exchange.order_book(symbol, 20)).await,
        ) {
            let bids = book
                .bids
                .windows(2)
                .all(|pair| pair[0].price > pair[1].price);
            let asks = book
                .asks
                .windows(2)
                .all(|pair| pair[0].price < pair[1].price);
            report.expect(bids && asks, "the book is not sorted");
            report.expect(
                (1..=20).contains(&book.bids.len()) && (1..=20).contains(&book.asks.len()),
                format!("{} bids, {} asks", book.bids.len(), book.asks.len()),
            );
            if let (Some(bid), Some(ask)) = (book.bids.first(), book.asks.first()) {
                report.expect(bid.price < ask.price, "the book is crossed");
                report.line(format!("best bid {bid:?}, best ask {ask:?}"));
                price = Some(bid.price);
            }
            report.recent("order book", book.ts_us, limits.book_age_us);
        }
    }
    let near = |other: Decimal| {
        price.is_none_or(|price: Decimal| (other - price).abs() < price * limits.price_band)
    };
    if listed.has(Capability::Ticker) {
        if let Some(ticker) = report.read("ticker", patient(|| exchange.ticker(symbol)).await) {
            report.line(format!("{ticker:?}"));
            for value in [
                ticker.last,
                ticker.bid,
                ticker.ask,
                ticker.mark,
                ticker.index,
            ] {
                report.expect(
                    value.is_none_or(near),
                    format!("a price is far off: {value:?}"),
                );
            }
            report.expect(ticker.last.is_some(), "no last price");
            if let (Some(volume), Some(turnover), Some(last)) =
                (ticker.volume_24h, ticker.turnover_24h, ticker.last)
            {
                // Contracts or a mixed-up pair of fields show here.
                let worth = instrument.notional(volume, last);
                let ratio = turnover / worth.max(Decimal::new(1, 9));
                let fits = ratio > Decimal::new(7, 1) && ratio < Decimal::new(14, 1);
                report.expect(
                    fits,
                    format!("turnover is {ratio} of the value of the volume"),
                );
            }
            report.recent("ticker", ticker.ts_us, limits.ticker_age_us);
            if listed.has(Capability::Candles) {
                report.day(exchange, symbol, &ticker, limits).await;
            }
        }
    }
    if listed.has(Capability::Candles) {
        report.pages(exchange, symbol, limits).await;
        let now = now_us();
        let since = now - 10 * HOUR;
        for (what, since) in [("last candles", None), ("candles since", Some(since))] {
            let answer = patient(|| exchange.candles(symbol, Interval::H1, since, 5)).await;
            let Some(candles) = report.read(what, answer) else {
                continue;
            };
            report.line(format!(
                "{what}: {} from {:?}",
                candles.len(),
                candles.first()
            ));
            let holes = report.steps(what, &candles, HOUR);
            report.expect(
                limits.holes || holes == 0,
                format!("{holes} holes in the {what}"),
            );
            report.expect(
                candles.len() == 5,
                format!("{what}: {} of 5", candles.len()),
            );
            let last = candles.last().map(|candle| candle.open_us);
            match since {
                None => report.recent(what, last, 2 * HOUR + limits.trade_age_us - HOUR),
                Some(since) => report.expect(
                    candles.first().is_some_and(|candle| {
                        candle.open_us >= since && (limits.holes || candle.open_us <= since + HOUR)
                    }),
                    format!("{what} do not start at the asked time"),
                ),
            }
        }
        // Long before the listing: the first candles, not some later ones.
        let mut starts = Vec::new();
        for hours in [15 * 365 * 24, 300] {
            let since = starts.last().unwrap_or(&now) - hours * HOUR;
            let answer = patient(|| exchange.candles(symbol, Interval::H1, Some(since), 5)).await;
            let Some(oldest) = report.read("oldest candles", answer) else {
                break;
            };
            report.line(format!("oldest candles: {:?}", oldest.first()));
            let ascending = oldest
                .windows(2)
                .all(|pair| pair[1].open_us > pair[0].open_us);
            report.expect(ascending, "the oldest candles are not ascending");
            let Some(first) = oldest.first() else {
                report.problems.push("no oldest candles".into());
                break;
            };
            starts.push(first.open_us);
        }
        if let [first, again] = starts[..] {
            // Where only the last candles are kept, one may be dropped meanwhile.
            report.expect(
                (first - again).abs() <= 2 * HOUR,
                format!("the oldest candle opens at {first}, and asked again at {again}"),
            );
        }
    }
    if listed.has(Capability::PublicTrades) {
        if let Some(trades) = report.read(
            "trades",
            patient(|| exchange.public_trades(symbol, 10)).await,
        ) {
            report.line(format!("{} trades, {:?}", trades.len(), trades.first()));
            report.expect(
                !trades.is_empty() && trades.len() <= 10,
                "a wrong number of trades",
            );
            let last = trades.iter().map(|trade| trade.ts_us).max();
            report.recent("trades", last, limits.trade_age_us);
        }
    }
    if listed.has(Capability::FundingRate) {
        if let Some(rate) = report.read(
            "funding rate",
            patient(|| exchange.funding_rate(symbol)).await,
        ) {
            report.line(format!("{rate:?}"));
            report.expect(rate.rate.abs() < Decimal::new(5, 2), "a wild funding rate");
            let ahead = rate.funding_us - now_us();
            report.expect(
                (-MINUTE..=24 * HOUR).contains(&ahead),
                format!("next funding is in {ahead} us"),
            );
        }
    }
    if listed.has(Capability::FundingHistory) {
        let answer = patient(|| exchange.funding_history(symbol, None, 5)).await;
        if let Some(rates) = report.read("funding history", answer) {
            report.line(format!("{} funding rates, {:?}", rates.len(), rates.last()));
            let last = rates.iter().map(|rate| rate.funding_us).max();
            report.recent("funding history", last, 24 * HOUR);
        }
    }
    if listed.has(Capability::OpenInterest) {
        if let Some(open) = report.read(
            "open interest",
            patient(|| exchange.open_interest(symbol)).await,
        ) {
            report.line(format!("{open:?}"));
            report.expect(open.quantity > Decimal::ZERO, "no open interest");
            if let (Some(value), Some(price)) = (open.value, price) {
                let worth = instrument.notional(open.quantity, price);
                let ratio = value / worth.max(Decimal::new(1, 9));
                let fits = ratio > Decimal::new(9, 1) && ratio < Decimal::new(11, 1);
                report.expect(
                    fits,
                    format!("open interest value is {ratio} of the value of its size"),
                );
            }
        }
    }
    if listed.has(Capability::OpenInterestHistory) {
        let answer =
            patient(|| exchange.open_interest_history(symbol, Interval::H1, None, 5)).await;
        if let Some(history) = report.read("open interest history", answer) {
            report.line(format!("{} open interest values", history.len()));
            let last = history.iter().filter_map(|item| item.ts_us).max();
            report.recent("open interest history", last, 3 * HOUR);
        }
    }
    report
}

impl Report {
    /// The volume, high and low of the ticker against the candles of the last 24
    /// hours. The day of the ticker starts inside a candle, so its values lie
    /// between those with and without that candle.
    async fn day(
        &mut self,
        exchange: &dyn Exchange,
        symbol: &str,
        ticker: &Ticker,
        limits: &Limits,
    ) {
        let now = now_us();
        let first = now / HOUR * HOUR - 24 * HOUR;
        let answer = patient(|| exchange.candles(symbol, Interval::H1, Some(first), 25)).await;
        let Some(mut candles) = self.read("candles of the day", answer) else {
            return;
        };
        // Some exchanges do not send the candle that is still open.
        let next = candles.last().map_or(first, |last| last.open_us + HOUR);
        if next < now {
            let answer = patient(|| exchange.candles(symbol, Interval::M1, Some(next), 60)).await;
            candles.extend(self.read("minutes of the day", answer).unwrap_or_default());
        }
        let inside = candles.iter().filter(|candle| candle.open_us > first);
        let inside: Vec<Candle> = inside.copied().collect();
        let (Some(least), Some(most)) = (Candle::join(&inside), Candle::join(&candles)) else {
            return;
        };
        if let Some(volume) = ticker.volume_24h.filter(|_| !least.volume.is_zero()) {
            let least = volume / least.volume;
            let most = volume / most.volume;
            self.line(format!(
                "volume of the day is {least:.4} to {most:.4} of that of the candles"
            ));
            self.expect(
                least >= Decimal::ONE - limits.volume_band
                    && most <= Decimal::ONE + limits.volume_band,
                format!("the volume of the day is {least:.4} to {most:.4} of that of the candles"),
            );
        }
        for (what, value, lowest, highest) in [
            ("high", ticker.high_24h, least.high, most.high),
            ("low", ticker.low_24h, most.low, least.low),
        ] {
            let Some(value) = value else { continue };
            // The ticker and the candles are not of the same moment.
            let slack = value * Decimal::new(1, 3);
            self.expect(
                value >= lowest - slack && value <= highest + slack,
                format!("the {what} of the day is {value}, and {lowest} to {highest} by candles"),
            );
        }
    }

    /// Candles over several pages, read twice from different moments. A candle at
    /// the end of a page has to be the same as in the middle of one.
    async fn pages(&mut self, exchange: &dyn Exchange, symbol: &str, limits: &Limits) {
        let started = now_us();
        let since = started - i64::from(LONG + 100) * MINUTE;
        let answer = patient(|| exchange.candles(symbol, Interval::M1, Some(since), LONG)).await;
        let Some(minutes) = self.read("candles of minutes", answer) else {
            return;
        };
        let holes = self.steps("candles of minutes", &minutes, MINUTE);
        if minutes.len() < LONG as usize {
            let last = minutes.last().map(|candle| candle.open_us);
            self.recent("candles of minutes", last, limits.trade_age_us);
        }
        let Some(middle) = minutes.get(minutes.len() / 3) else {
            self.problems.push("no candles of minutes".into());
            return;
        };
        let answer =
            patient(|| exchange.candles(symbol, Interval::M1, Some(middle.open_us), LONG / 2))
                .await;
        let again = self.read("candles of minutes", answer).unwrap_or_default();
        // A candle that was open during the first call has changed since.
        let last = minutes.last().map_or(0, |candle| candle.open_us);
        let last = last.min(started - 2 * MINUTE);
        let last = again.last().map_or(0, |candle| candle.open_us.min(last));
        let shared = |candles: &[Candle]| -> BTreeMap<i64, Candle> {
            let times = middle.open_us..=last;
            let shared = candles.iter().filter(|one| times.contains(&one.open_us));
            shared.map(|one| (one.open_us, *one)).collect()
        };
        let (one, other) = (shared(&minutes), shared(&again));
        self.expect(!one.is_empty(), "no candles of minutes to compare");
        let mut same = 0;
        for time in one.keys().chain(other.keys()).collect::<BTreeSet<_>>() {
            let (first, second) = (one.get(time), other.get(time));
            if first == second {
                same += 1;
                continue;
            }
            self.problems.push(format!(
                "a candle differs on another page: {first:?} and {second:?}"
            ));
        }
        self.line(format!(
            "{} candles of minutes, {holes} holes, {same} the same on other pages",
            minutes.len()
        ));

        let start = now_us() - 21 * 24 * HOUR;
        let answer = patient(|| exchange.candles(symbol, Interval::H1, Some(start), 600)).await;
        let hours = self
            .read("candles of three weeks", answer)
            .unwrap_or_default();
        let holes = self.steps("candles of three weeks", &hours, HOUR);
        self.expect(
            limits.holes || holes == 0,
            format!("{holes} holes in the candles of three weeks"),
        );
        for interval in INTERVALS {
            let length = interval.to_seconds() as i64 * SECOND;
            let (parts, part) = match interval {
                Interval::M1 => continue,
                _ if length <= HOUR => (&minutes, MINUTE),
                _ => (&hours, HOUR),
            };
            self.interval(exchange, symbol, interval, parts, part).await;
        }
    }

    /// A candle has to be what the smaller ones of its time make together.
    async fn interval(
        &mut self,
        exchange: &dyn Exchange,
        symbol: &str,
        interval: Interval,
        parts: &[Candle],
        part: i64,
    ) {
        let what = format!("{interval:?} candles");
        let length = interval.to_seconds() as i64 * SECOND;
        let (Some(first), Some(last)) = (parts.first(), parts.last()) else {
            return;
        };
        let answer = patient(|| exchange.candles(symbol, interval, Some(first.open_us), 3)).await;
        if matches!(&answer, Err(error) if error.kind() == ErrorKind::Unsupported) {
            self.line(format!("no {what}"));
            return;
        }
        let candles = self.read(&what, answer).unwrap_or_default();
        self.expect(!candles.is_empty(), format!("no {what}"));
        for candle in candles {
            let end = candle.open_us + length;
            if candle.open_us < first.open_us || end > last.open_us + part {
                continue;
            }
            let inside = parts
                .iter()
                .filter(|one| (candle.open_us..end).contains(&one.open_us));
            let inside: Vec<Candle> = inside.copied().collect();
            let Some(joined) = Candle::join(&inside) else {
                self.problems
                    .push(format!("{what}: nothing makes {candle:?}"));
                continue;
            };
            let near = |one: Decimal, other: Decimal, parts: i64| {
                (one - other).abs() * Decimal::from(parts) <= other
            };
            // Some exchanges open a candle at the close of the one before it, and
            // only in some intervals. That price may be the high or the low then.
            let opens = [candle.open, joined.open];
            let edge = |one: Decimal, other: Decimal| {
                near(one, other, 1_000) || opens.contains(&one) || opens.contains(&other)
            };
            // XT leaves up to 1.5 percent of an hour out of its minutes.
            self.expect(
                near(joined.volume, candle.volume, 50)
                    && near(joined.close, candle.close, 1_000)
                    && edge(joined.high, candle.high)
                    && edge(joined.low, candle.low),
                format!("{what}: {candle:?} is {joined:?} by smaller ones"),
            );
        }
    }

    /// Candles are whole intervals apart. Returns how many times one or more are
    /// missing: some exchanges send none for a time without trades.
    fn steps(&mut self, what: &str, candles: &[Candle], length: i64) -> usize {
        let steps = candles
            .windows(2)
            .map(|pair| pair[1].open_us - pair[0].open_us);
        let wrong = steps.clone().find(|step| *step <= 0 || step % length != 0);
        self.expect(
            wrong.is_none(),
            format!("{what} are {} us apart", wrong.unwrap_or(0)),
        );
        steps.filter(|step| *step > length).count()
    }

    fn recent(&mut self, what: &str, time: Option<i64>, limit: i64) {
        if let Some(time) = time {
            let age = now_us() - time;
            self.expect(
                (-MINUTE..=limit).contains(&age),
                format!("{what}: {time} is {age} us old"),
            );
        }
    }

    fn finish(self) -> String {
        let text = self.lines.join("\n");
        assert!(
            self.problems.is_empty(),
            "{} problems:\n{}\n\n{text}",
            self.problems.len(),
            self.problems.join("\n")
        );
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use tradersdk_core::exchange::*;

    #[derive(Clone, Copy, PartialEq)]
    enum Fault {
        None,
        /// Not a fault: a minute without a trade has no candle.
        QuietMinutes,
        /// The candle at the end of a page comes again at the start of the next.
        RepeatedCandle,
        /// The candle at the end of a page is lost.
        LostCandle,
        /// The candle at the end of a page has a part of its volume.
        HalfCandle,
        /// The day of the ticker is half as long.
        ShortDay,
        /// The high of the day is that of a longer time.
        HighOfTheWeek,
        /// Candles of four hours hold two hours.
        WrongInterval,
    }

    struct Fake {
        fault: Fault,
        cache: InstrumentCache,
    }

    const PAGE: usize = 1_000;

    /// The candle of one minute, always the same for the same minute.
    fn minute(open_us: i64) -> Candle {
        let count = open_us / MINUTE;
        let price = |count: i64| Decimal::new(100_000 + count * 37 % 100, 3);
        let (open, close) = (price(count), price(count + 1));
        let volume = Decimal::from(1 + count % 7);
        Candle {
            open_us,
            open,
            high: open.max(close),
            low: open.min(close),
            close,
            volume,
            turnover: Some(volume * close),
        }
    }

    impl Fake {
        fn new(fault: Fault) -> Self {
            Self {
                fault,
                cache: InstrumentCache::new(),
            }
        }

        async fn problems(fault: Fault) -> Vec<String> {
            let report = look(&Self::new(fault), "BTC/USDT", &Limits::default()).await;
            report.problems
        }

        fn all(&self, interval: Interval, since: i64, limit: usize) -> Vec<Candle> {
            let length = interval.to_seconds() as i64 * SECOND;
            let first = (since + length - 1) / length;
            let content = match (self.fault, interval) {
                (Fault::WrongInterval, Interval::H4) => 2 * HOUR,
                _ => length,
            };
            (first..=now_us() / length)
                .filter_map(|count| self.joined(count * length, count * length + content))
                .take(limit)
                .collect()
        }

        fn joined(&self, from: i64, to: i64) -> Option<Candle> {
            let minutes: Vec<Candle> = (from / MINUTE..to / MINUTE)
                .filter(|count| self.fault != Fault::QuietMinutes || count % 50 != 0)
                .map(|count| minute(count * MINUTE))
                .collect();
            let candle = Candle::join(&minutes)?;
            Some(Candle {
                open_us: from,
                ..candle
            })
        }
    }

    #[async_trait]
    impl Exchange for Fake {
        fn name(&self) -> &'static str {
            "fake"
        }

        fn market_type(&self) -> MarketType {
            MarketType::Spot
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::of(&[Capability::Ticker, Capability::Candles])
        }

        fn order_rules(&self) -> OrderRules {
            OrderRules::BASIC
        }

        fn instrument_cache(&self) -> &InstrumentCache {
            &self.cache
        }

        async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
            Ok(vec![Instrument::spot("BTCUSDT", "BTC", "USDT")])
        }

        async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
            let now = now_us();
            let hours = if self.fault == Fault::ShortDay {
                12
            } else {
                24
            };
            let day = self.joined(now - hours * HOUR, now).unwrap();
            let above = match self.fault {
                Fault::HighOfTheWeek => Decimal::ONE,
                _ => Decimal::ZERO,
            };
            Ok(Ticker {
                symbol: symbol.into(),
                last: Some(day.close),
                high_24h: Some(day.high + above),
                low_24h: Some(day.low),
                volume_24h: Some(day.volume),
                ts_us: Some(now),
                ..Ticker::default()
            })
        }

        async fn candles(
            &self,
            _symbol: &str,
            interval: Interval,
            since_us: Option<i64>,
            limit: u32,
        ) -> ExchangeResult<Vec<Candle>> {
            let length = interval.to_seconds() as i64 * SECOND;
            let since = since_us.unwrap_or_else(|| now_us() - i64::from(limit) * length);
            // The first day of the exchange.
            let since = since.max(now_us() / HOUR * HOUR - 30 * 24 * HOUR);
            let mut candles = self.all(interval, since, limit as usize);
            for end in (PAGE..candles.len()).step_by(PAGE).rev() {
                match self.fault {
                    Fault::RepeatedCandle => candles.insert(end, candles[end - 1]),
                    Fault::LostCandle => drop(candles.remove(end - 1)),
                    Fault::HalfCandle => candles[end - 1].volume /= Decimal::TWO,
                    _ => {}
                }
            }
            Ok(candles)
        }
    }

    #[tokio::test]
    async fn a_sound_exchange_has_no_problems() {
        for fault in [Fault::None, Fault::QuietMinutes] {
            assert_eq!(Fake::problems(fault).await, Vec::<String>::new());
        }
    }

    #[tokio::test]
    async fn every_fault_is_found() {
        for (fault, sign) in [
            (Fault::RepeatedCandle, "candles of minutes are 0 us apart"),
            (Fault::LostCandle, "a candle differs on another page"),
            (Fault::HalfCandle, "a candle differs on another page"),
            (Fault::ShortDay, "the volume of the day"),
            (Fault::HighOfTheWeek, "the high of the day"),
            (Fault::WrongInterval, "H4 candles: "),
        ] {
            let problems = Fake::problems(fault).await;
            assert!(
                problems.iter().any(|problem| problem.starts_with(sign)),
                "{sign}: {problems:?}"
            );
        }
    }
}
