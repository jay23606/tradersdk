//! Reads public data of the real Bithumb, without a key:
//! `cargo test -p tradersdk-bithumb --test live -- --ignored --nocapture`
//!
//! The order books are followed for 30 seconds, or for `BOOK_SECONDS`.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;
use tradersdk_bithumb::{BithumbTrader, MarketStreamService};
use tradersdk_core::exchange::{Exchange, ExchangeConfig, MarketType, OrderBook};
use tradersdk_core::models::{LocalBook, MarketDataEvent, MarketDataSubscription, OrderbookLevel};
use tradersdk_core::MarketDataStream;
use tradersdk_testkit::live::check_public;

fn trader() -> BithumbTrader {
    BithumbTrader::with_config(ExchangeConfig::new(MarketType::Spot)).unwrap()
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    for symbol in ["BTC/KRW", "ORBS/KRW", "ETH/BTC"] {
        let checked = tokio::spawn(async move { check_public(&trader(), symbol).await }).await;
        match checked {
            Ok(report) => println!("{report}\n"),
            Err(failed) => {
                let panic = failed.into_panic();
                let text = panic.downcast_ref::<String>().unwrap();
                println!("{text}\n");
                let problems = text.split("\n\n").next().unwrap();
                for problem in problems.lines().skip(1) {
                    assert!(expected(symbol, problem), "{symbol}: {problem}");
                }
            }
        }
    }
}

/// What the check counts as a problem and Bithumb just does: it tells no
/// server time, and a quiet market has no candle for an hour without trades.
fn expected(symbol: &str, problem: &str) -> bool {
    let quiet = symbol != "BTC/KRW";
    problem.starts_with("server time:") || (quiet && problem.ends_with("not hourly and ascending"))
}

/// The bands of price steps are Bithumb's own: every price in the books of the
/// won markets has to be a multiple of the step of its band.
#[tokio::test]
#[ignore = "asks the real exchange"]
async fn prices_of_the_books_fit_the_steps() {
    let trader = trader();
    let instruments = trader.instruments().await.unwrap();
    let won: Vec<_> = instruments
        .all()
        .iter()
        .filter(|one| one.native.starts_with("KRW-"))
        .collect();
    let mut checked = 0;
    for instrument in won.iter().step_by(won.len() / 40 + 1) {
        let book = trader.order_book(&instrument.symbol, 30).await.unwrap();
        for level in book.bids.iter().chain(&book.asks) {
            let tick = instrument.price_rule.tick_at(level.price);
            assert!(
                (level.price % tick).is_zero(),
                "{}: {} with the step {tick}",
                instrument.native,
                level.price
            );
            checked += 1;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("{checked} prices fit");
    assert!(checked > 500);
}

/// Price to size, for one side of a book.
type Side = HashMap<u64, f64>;

/// Side, price, size by REST and size here, as bits.
type Difference = (bool, u64, u64, Option<u64>);

struct State {
    /// Time of the book, the only version Bithumb gives.
    ms: i64,
    bids: Side,
    asks: Side,
}

#[derive(Default)]
struct Followed {
    book: LocalBook,
    states: VecDeque<State>,
    waiting: Option<OrderBook>,
    updates: u64,
    compared: u64,
    differed: Vec<Difference>,
}

fn side(levels: Vec<OrderbookLevel>) -> Side {
    levels
        .into_iter()
        .map(|level| (level.price.to_bits(), level.quantity))
        .collect()
}

/// Levels of one REST snapshot the local book does not agree with: price, side
/// and the two sizes. A size that did not change between the local states around
/// the time of the REST answer should have been there too.
///
/// The stream does not send every change, so an order that came and went between
/// two messages shows up here without anything being wrong.
fn differences(rest: &OrderBook, before: &State, after: &State) -> Vec<Difference> {
    let same = |one: f64, two: f64| (one - two).abs() <= one.abs() * 1e-9;
    let mut found = Vec::new();
    for (bid, rows, before, after) in [
        (true, &rest.bids, &before.bids, &after.bids),
        (false, &rest.asks, &before.asks, &after.asks),
    ] {
        for row in rows.iter().take(10) {
            let price = row.price.to_f64().unwrap();
            let size = row.quantity.to_f64().unwrap();
            let (old, new) = (before.get(&price.to_bits()), after.get(&price.to_bits()));
            let unchanged = match (old, new) {
                (Some(old), Some(new)) => same(*old, *new),
                (None, None) => true,
                _ => false,
            };
            if unchanged && !old.is_some_and(|old| same(*old, size)) {
                let here = old.map(|old| old.to_bits());
                found.push((bid, price.to_bits(), size.to_bits(), here));
            }
        }
    }
    found
}

async fn follow(symbols: [&str; 2], seconds: u64) -> Vec<String> {
    let trader = trader();
    let config = ExchangeConfig::new(MarketType::Spot);
    let service = MarketStreamService::with_config(config).unwrap();
    let mut natives = Vec::new();
    for symbol in symbols {
        natives.push(trader.instrument(symbol).await.unwrap().native.clone());
    }
    let subscription = MarketDataSubscription {
        symbols: natives.clone(),
        trades: true,
        book: true,
        book_depth: None,
    };
    let (mut events, handle) = service.subscribe(subscription, 16_384).await.unwrap();
    let mut followed: HashMap<String, Followed> = HashMap::new();
    let mut problems = Vec::new();
    let mut trades = 0_u64;
    let mut turn = 0_usize;
    let mut ask = tokio::time::interval(Duration::from_secs(3));
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(seconds) {
        let event = tokio::select! {
            _ = ask.tick() => {
                let (symbol, native) = (symbols[turn % 2], &natives[turn % 2]);
                turn += 1;
                let rest = trader.order_book(symbol, 30).await.unwrap();
                followed.entry(native.clone()).or_default().waiting = Some(rest);
                continue;
            }
            event = tokio::time::timeout(Duration::from_secs(120), events.recv()) => event,
        };
        let Ok(Some(event)) = event else {
            problems.push("the stream stopped".into());
            break;
        };
        let at = started.elapsed().as_secs();
        match event {
            MarketDataEvent::Trade(_) => trades += 1,
            MarketDataEvent::Gap {
                symbol,
                expected,
                got,
                ..
            } => {
                problems.push(format!("{at} s: gap {symbol} {expected:?} {got:?}"));
                followed.entry(symbol).or_default().book.clear();
            }
            MarketDataEvent::Reconnected { .. } => problems.push(format!("{at} s: reconnected")),
            MarketDataEvent::Book(update) => {
                let one = followed.entry(update.symbol.clone()).or_default();
                if let Err(error) = one.book.apply(&update) {
                    problems.push(format!("{at} s: {} {error}", update.symbol));
                    continue;
                }
                one.updates += 1;
                if let (Some(bid), Some(asked)) = (one.book.best_bid(), one.book.best_ask()) {
                    if bid >= asked {
                        problems.push(format!("{at} s: {} crossed", update.symbol));
                    }
                }
                let ms = update.ts_exchange_ms;
                one.states.push_back(State {
                    ms,
                    bids: side(one.book.top_bids(200)),
                    asks: side(one.book.top_asks(200)),
                });
                while one.states.len() > 500 {
                    one.states.pop_front();
                }
                let Some(asked) = one.waiting.as_ref().and_then(|book| book.ts_us) else {
                    continue;
                };
                let version = asked / 1_000;
                if ms < version {
                    continue;
                }
                let rest = one.waiting.take().unwrap();
                let before = one.states.iter().rev().find(|s| s.ms <= version);
                let after = one.states.iter().find(|s| s.ms >= version);
                if let (Some(before), Some(after)) = (before, after) {
                    one.compared += 1;
                    // Only a difference that two snapshots in a row agree
                    // on is a wrong book: a level lost by us stays wrong.
                    let now = differences(&rest, before, after);
                    for (bid, price, size, here) in
                        now.iter().filter(|item| one.differed.contains(item))
                    {
                        let name = if *bid { "bid" } else { "ask" };
                        problems.push(format!(
                            "{at} s: {} {name} {}: {} by REST, {:?} here",
                            update.symbol,
                            f64::from_bits(*price),
                            f64::from_bits(*size),
                            here.map(f64::from_bits),
                        ));
                    }
                    one.differed = now;
                }
            }
        }
    }
    handle.abort();
    for native in &natives {
        let one = followed.entry(native.clone()).or_default();
        println!(
            "{native}: {} book updates, {} compared with REST",
            one.updates, one.compared
        );
        if one.updates == 0 || one.compared == 0 {
            problems.push(format!("{native} was not checked"));
        }
    }
    println!("{trades} trades, {} problems, {seconds} s", problems.len());
    problems
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "asks the real exchange"]
async fn order_books_follow_the_exchange() {
    let seconds = std::env::var("BOOK_SECONDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(30);
    let problems = follow(["BTC/KRW", "ORBS/KRW"], seconds).await;
    assert!(problems.is_empty(), "{problems:#?}");
}
