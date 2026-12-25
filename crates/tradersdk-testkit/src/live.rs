//! Public endpoints of the real exchange, checked by hand.
//!
//! Put the call into an ignored test of the adapter and run it with
//! `cargo test -p <crate> -- --ignored --nocapture`. No key is needed and no
//! order is sent.

use rust_decimal::Decimal;
use std::time::{SystemTime, UNIX_EPOCH};
use tradersdk_core::exchange::{Capability, Exchange, ExchangeResult, Interval};

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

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

/// Read every public call the adapter lists for a liquid symbol and compare the
/// answers with each other and with the clock. Returns what was read.
///
/// # Panics
///
/// With the list of problems.
pub async fn check_public(exchange: &dyn Exchange, symbol: &str) -> String {
    let mut report = Report {
        lines: vec![format!("{} {:?}", exchange.name(), exchange.market_type())],
        problems: Vec::new(),
    };
    let listed = exchange.capabilities();
    let now = now_us();

    report.read("ping", exchange.ping().await);
    if listed.has(Capability::ServerTime) {
        let now = now_us();
        if let Some(time) = report.read("server time", exchange.server_time_us().await) {
            report.line(format!("clock differs by {} us", time - now));
            report.expect(
                (time - now).abs() < MINUTE,
                format!("server time is {time}"),
            );
        }
    }
    if let Some(book) = report.read("instruments", exchange.instruments().await) {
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
    let Some(instrument) = report.read(symbol, exchange.instrument(symbol).await) else {
        return report.finish();
    };
    report.line(format!("{instrument:?}"));

    let mut price = None;
    if listed.has(Capability::OrderBook) {
        if let Some(book) = report.read("order book", exchange.order_book(symbol, 20).await) {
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
            report.recent("order book", book.ts_us, now, MINUTE);
        }
    }
    let near = |other: Decimal| {
        price.is_none_or(|price: Decimal| (other - price).abs() * Decimal::from(50) < price)
    };
    if listed.has(Capability::Ticker) {
        if let Some(ticker) = report.read("ticker", exchange.ticker(symbol).await) {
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
            report.recent("ticker", ticker.ts_us, now, 10 * MINUTE);
        }
    }
    if listed.has(Capability::Candles) {
        let since = now - 10 * HOUR;
        for (what, since) in [("last candles", None), ("candles since", Some(since))] {
            let answer = exchange.candles(symbol, Interval::H1, since, 5).await;
            let Some(candles) = report.read(what, answer) else {
                continue;
            };
            report.line(format!(
                "{what}: {} from {:?}",
                candles.len(),
                candles.first()
            ));
            let hourly = candles
                .windows(2)
                .all(|pair| pair[1].open_us - pair[0].open_us == HOUR);
            report.expect(hourly, format!("{what} are not hourly and ascending"));
            report.expect(
                candles.len() == 5,
                format!("{what}: {} of 5", candles.len()),
            );
            let last = candles.last().map(|candle| candle.open_us);
            match since {
                None => report.recent(what, last, now, 2 * HOUR),
                Some(since) => report.expect(
                    candles.first().is_some_and(|candle| {
                        candle.open_us >= since && candle.open_us <= since + HOUR
                    }),
                    format!("{what} do not start at the asked time"),
                ),
            }
        }
        // Long before the listing: the first candles, not some later ones.
        let mut starts = Vec::new();
        for hours in [15 * 365 * 24, 300] {
            let since = starts.last().unwrap_or(&now) - hours * HOUR;
            let answer = exchange.candles(symbol, Interval::H1, Some(since), 5).await;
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
        if let Some(trades) = report.read("trades", exchange.public_trades(symbol, 10).await) {
            report.line(format!("{} trades, {:?}", trades.len(), trades.first()));
            report.expect(
                !trades.is_empty() && trades.len() <= 10,
                "a wrong number of trades",
            );
            let last = trades.iter().map(|trade| trade.ts_us).max();
            report.recent("trades", last, now, HOUR);
        }
    }
    if listed.has(Capability::FundingRate) {
        if let Some(rate) = report.read("funding rate", exchange.funding_rate(symbol).await) {
            report.line(format!("{rate:?}"));
            report.expect(rate.rate.abs() < Decimal::new(5, 2), "a wild funding rate");
            let ahead = rate.funding_us - now;
            report.expect(
                (-MINUTE..=24 * HOUR).contains(&ahead),
                format!("next funding is in {ahead} us"),
            );
        }
    }
    if listed.has(Capability::FundingHistory) {
        let answer = exchange.funding_history(symbol, None, 5).await;
        if let Some(rates) = report.read("funding history", answer) {
            report.line(format!("{} funding rates, {:?}", rates.len(), rates.last()));
            let last = rates.iter().map(|rate| rate.funding_us).max();
            report.recent("funding history", last, now, 24 * HOUR);
        }
    }
    if listed.has(Capability::OpenInterest) {
        if let Some(open) = report.read("open interest", exchange.open_interest(symbol).await) {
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
        let answer = exchange
            .open_interest_history(symbol, Interval::H1, None, 5)
            .await;
        if let Some(history) = report.read("open interest history", answer) {
            report.line(format!("{} open interest values", history.len()));
            let last = history.iter().filter_map(|item| item.ts_us).max();
            report.recent("open interest history", last, now, 3 * HOUR);
        }
    }
    report.finish()
}

impl Report {
    fn recent(&mut self, what: &str, time: Option<i64>, now: i64, limit: i64) {
        if let Some(time) = time {
            let age = now - time;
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
