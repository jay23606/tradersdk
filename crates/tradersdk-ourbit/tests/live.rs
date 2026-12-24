//! Reads public data of the real Ourbit, without a key:
//! `cargo test -p tradersdk-ourbit --test live -- --ignored --nocapture`
//!
//! The order books are followed for 30 seconds, or for `BOOK_SECONDS`.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, MarketType, OrderBook};
use tradersdk_core::models::{LocalBook, MarketDataEvent, MarketDataSubscription, OrderbookLevel};
use tradersdk_core::MarketDataStream;
use tradersdk_ourbit::{MarketStreamService, OurbitTrader};
use tradersdk_testkit::live::check_public;

async fn read(market: MarketType, symbol: &str) {
    let trader = OurbitTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    read(MarketType::Spot, "BTC/USDT").await;
    read(MarketType::Spot, "KAS/USDT").await;
    read(MarketType::Swap, "BTC/USDT:USDT").await;
    read(MarketType::Swap, "KAS/USDT:USDT").await;
    read(MarketType::Swap, "BTC/USD:BTC").await;
}

/// Price to size, for one side of a book.
type Side = HashMap<u64, f64>;

/// Side, price, size by REST and size here, as bits.
type Difference = (bool, u64, u64, Option<u64>);

struct State {
    sequence: u64,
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
/// the REST version should have been there too.
///
/// A change message covers many versions, so an order that came and went inside
/// one shows up here without anything being wrong.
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

async fn follow(market: MarketType, symbols: [&str; 2], seconds: u64) -> Vec<String> {
    let trader = OurbitTrader::with_config(ExchangeConfig::new(market)).unwrap();
    let service = MarketStreamService::with_config(ExchangeConfig::new(market)).unwrap();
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
                let rest = trader.order_book(symbol, 20).await.unwrap();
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
                let Some(sequence) = update.last_seq else {
                    continue;
                };
                one.states.push_back(State {
                    sequence,
                    bids: side(one.book.top_bids(200)),
                    asks: side(one.book.top_asks(200)),
                });
                while one.states.len() > 500 {
                    one.states.pop_front();
                }
                let Some(version) = one.waiting.as_ref().and_then(|book| book.sequence) else {
                    continue;
                };
                if sequence < version {
                    continue;
                }
                let rest = one.waiting.take().unwrap();
                let before = one.states.iter().rev().find(|s| s.sequence <= version);
                let after = one.states.iter().find(|s| s.sequence >= version);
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
            "{market:?} {native}: {} book updates, {} compared with REST",
            one.updates, one.compared
        );
        if one.updates == 0 || one.compared == 0 {
            problems.push(format!("{native} was not checked"));
        }
    }
    println!(
        "{market:?}: {trades} trades, {} problems, {seconds} s",
        problems.len()
    );
    problems
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "asks the real exchange"]
async fn order_books_follow_the_exchange() {
    let seconds = std::env::var("BOOK_SECONDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(30);
    let (spot, swap) = tokio::join!(
        follow(MarketType::Spot, ["BTC/USDT", "KAS/USDT"], seconds),
        follow(
            MarketType::Swap,
            ["BTC/USDT:USDT", "KAS/USDT:USDT"],
            seconds
        ),
    );
    let problems: Vec<String> = spot.into_iter().chain(swap).collect();
    assert!(problems.is_empty(), "{problems:#?}");
}
