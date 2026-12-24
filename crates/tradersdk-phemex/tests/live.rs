//! Reads public data of the real Phemex, without a key:
//! `cargo test -p tradersdk-phemex --test live -- --ignored --nocapture`
//!
//! The book test runs for ten minutes, or for `PHEMEX_BOOK_SECS` seconds.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use tokio::time::Instant;
use tradersdk_core::exchange::{BookLevel, Exchange, ExchangeConfig, MarketType, OrderBook};
use tradersdk_core::models::{LocalBook, MarketDataEvent, MarketDataSubscription, OrderbookLevel};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_phemex::{MarketStreamService, PhemexTrader};
use tradersdk_testkit::live::check_public;

fn trader(market: MarketType) -> PhemexTrader {
    PhemexTrader::with_config(ExchangeConfig::new(market)).unwrap()
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    for (market, symbol) in [
        (MarketType::Spot, "BTC/USDT"),
        (MarketType::Swap, "BTC/USDT:USDT"),
        (MarketType::Swap, "BTC/USDC:USDC"),
        (MarketType::Swap, "BTC/USD:BTC"),
    ] {
        println!("{}\n", check_public(&trader(market), symbol).await);
    }
}

/// Levels that are compared.
const LEVELS: usize = 10;

/// How often a book is compared with one asked over REST.
const EVERY: Duration = Duration::from_secs(20);

type Top = (Vec<OrderbookLevel>, Vec<OrderbookLevel>);

#[derive(Default)]
struct Watched {
    book: LocalBook,
    /// The best levels after each update, by its sequence.
    states: VecDeque<(u64, Top)>,
    updates: u64,
    gaps: u64,
    refused: u64,
    same: u64,
    different: u64,
    /// A book over REST older than what is kept, or newer than the stream.
    unmatched: u64,
    waiting: Option<OrderBook>,
}

impl Watched {
    /// Compare the book over REST with the state at the same sequence, once
    /// the stream has passed it or has been quiet for long enough.
    fn compare(&mut self, symbol: &str, quiet: bool) {
        let Some(rest) = &self.waiting else { return };
        let Some(at) = rest.sequence else { return };
        let newest = self.states.back().map_or(0, |state| state.0);
        // Messages of one moment can share a number: wait for the next one.
        if newest <= at && !quiet {
            return;
        }
        let state = self.states.iter().rev().find(|state| state.0 <= at);
        match state {
            None => self.unmatched += 1,
            Some((_, (bids, asks))) => {
                let close = |ours: &[OrderbookLevel], theirs: &[_]| {
                    let theirs: &[BookLevel] = theirs;
                    theirs
                        .iter()
                        .take(LEVELS)
                        .enumerate()
                        .all(|(index, level)| {
                            let price: f64 = level.price.to_string().parse().unwrap();
                            let size: f64 = level.quantity.to_string().parse().unwrap();
                            ours.get(index).is_some_and(|ours| {
                                (ours.price - price).abs() <= price * 1e-9
                                    && (ours.quantity - size).abs() <= size * 1e-6
                            })
                        })
                };
                let exact = self.states.iter().any(|state| state.0 == at);
                if close(bids, &rest.bids) && close(asks, &rest.asks) {
                    self.same += 1;
                } else if !exact {
                    // The book over REST is of a moment between two messages.
                    self.unmatched += 1;
                } else {
                    self.different += 1;
                    let count = |ours: &[OrderbookLevel], theirs: &[BookLevel]| {
                        let same = |level: &BookLevel| {
                            let price: f64 = level.price.to_string().parse().unwrap();
                            let size: f64 = level.quantity.to_string().parse().unwrap();
                            ours.iter().any(|ours| {
                                (ours.price - price).abs() <= price * 1e-9
                                    && (ours.quantity - size).abs() <= size * 1e-6
                            })
                        };
                        theirs
                            .iter()
                            .take(LEVELS)
                            .filter(|level| same(level))
                            .count()
                    };
                    println!(
                        "{symbol}: differs at {at}, stream at {newest}, \
                         bids found {}, asks found {}\n ours {:?} {:?}\n rest {:?} {:?}",
                        count(bids, &rest.bids),
                        count(asks, &rest.asks),
                        &bids[..3],
                        &asks[..3],
                        &rest.bids[..3],
                        &rest.asks[..3],
                    );
                }
            }
        }
        self.waiting = None;
    }
}

async fn watch(market: MarketType, symbols: &[&str], run: Duration) -> Vec<String> {
    let trader = trader(market);
    let mut natives = HashMap::new();
    for symbol in symbols {
        let instrument = trader.instrument(symbol).await.unwrap();
        natives.insert(instrument.native.clone(), (*symbol).to_owned());
    }
    let wanted = MarketDataSubscription {
        symbols: symbols.iter().map(|symbol| (*symbol).to_owned()).collect(),
        trades: false,
        book: true,
        book_depth: None,
    };
    let stream = MarketStreamService::new(false, market);
    let (mut events, _task) = stream.subscribe(wanted, 4_096).await.unwrap();
    let mut books: HashMap<String, Watched> = HashMap::new();
    let mut reconnects = 0;
    let end = Instant::now() + run;
    let mut compare_at = Instant::now() + Duration::from_secs(5);
    let mut settle_at = None;
    while Instant::now() < end {
        let event = tokio::select! {
            event = events.recv() => Some(event.expect("the stream ended")),
            () = tokio::time::sleep_until(compare_at) => None,
            () = tokio::time::sleep_until(settle_at.unwrap_or(end)) => {
                for (symbol, watched) in &mut books {
                    watched.compare(symbol, true);
                }
                settle_at = None;
                continue;
            }
        };
        match event {
            None => {
                for (native, symbol) in &natives {
                    let watched = books.entry(native.clone()).or_default();
                    match trader.order_book(symbol, LEVELS as u32).await {
                        Ok(book) => watched.waiting = Some(book),
                        Err(error) => println!("{native}: no book over REST: {error}"),
                    }
                }
                compare_at = Instant::now() + EVERY;
                settle_at = Some(Instant::now() + Duration::from_secs(10));
            }
            Some(MarketDataEvent::Book(update)) => {
                let watched = books.entry(update.symbol.clone()).or_default();
                watched.updates += 1;
                if let Err(error) = watched.book.apply(&update) {
                    println!("{}: LocalBook refuses an update: {error}", update.symbol);
                    watched.refused += 1;
                    continue;
                }
                let sequence = update.last_seq.unwrap();
                watched
                    .states
                    .push_back((sequence, watched.book.top(LEVELS)));
                if watched.states.len() > 2_000 {
                    watched.states.pop_front();
                }
                watched.compare(&update.symbol, false);
            }
            Some(MarketDataEvent::Gap {
                symbol,
                expected,
                got,
                ..
            }) => {
                println!("{symbol}: gap, expected {expected:?}, got {got:?}");
                let watched = books.entry(symbol.clone()).or_default();
                watched.gaps += 1;
                watched.book.clear();
                watched.states.clear();
            }
            Some(MarketDataEvent::Reconnected { .. }) => {
                reconnects += 1;
                for watched in books.values_mut() {
                    watched.book.clear();
                    watched.states.clear();
                }
            }
            Some(MarketDataEvent::Trade(_)) => {}
        }
    }
    natives
        .keys()
        .map(|native| {
            let w = books.remove(native).unwrap_or_default();
            format!(
                "{market:?} {native}: updates {}, gaps {}, refused {}, reconnects {reconnects}, \
                 compared with REST: same {}, different {}, not comparable {}",
                w.updates, w.gaps, w.refused, w.same, w.different, w.unmatched
            )
        })
        .collect()
}

#[tokio::test]
#[ignore = "asks the real exchange for ten minutes"]
async fn books_follow_the_exchange() {
    let seconds = std::env::var("PHEMEX_BOOK_SECS").ok();
    let run = Duration::from_secs(seconds.and_then(|s| s.parse().ok()).unwrap_or(600));
    let (contracts, spot) = tokio::join!(
        watch(
            MarketType::Swap,
            &["BTC/USDT:USDT", "1000PEPE/USDT:USDT", "BTC/USD:BTC"],
            run
        ),
        watch(MarketType::Spot, &["BTC/USDT", "SHIB/USDT"], run),
    );
    let lines: Vec<String> = contracts.into_iter().chain(spot).collect();
    println!("{}", lines.join("\n"));
    assert!(lines.iter().all(|line| line.contains("refused 0,")));
}
