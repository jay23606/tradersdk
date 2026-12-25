//! Reads public data of the real Upbit, without a key:
//! `cargo test -p tradersdk-upbit --test live -- --ignored --nocapture`
//!
//! The order books are followed for 30 seconds, or for `BOOK_SECONDS`.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, MarketType, OrderBook};
use tradersdk_core::models::{LocalBook, MarketDataEvent, MarketDataSubscription};
use tradersdk_core::MarketDataStream;
use tradersdk_testkit::live::check_public;
use tradersdk_upbit::{MarketStreamService, UpbitTrader};

fn upbit() -> UpbitTrader {
    UpbitTrader::with_config(ExchangeConfig::new(MarketType::Spot)).unwrap()
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    println!("{}\n", check_public(&upbit(), "BTC/KRW").await);
}

/// The top ten levels of a side, price and size.
type Top = Vec<(f64, f64)>;

#[derive(Default)]
struct Followed {
    book: LocalBook,
    /// Time of the exchange and both sides, of the latest books.
    states: VecDeque<(i64, Top, Top)>,
    /// REST books that no socket book of the same time was seen for yet.
    waiting: Vec<OrderBook>,
    updates: u64,
    compared: u64,
    differed: u64,
}

impl Followed {
    /// Upbit has no sequence numbers: a REST book and a socket book of one
    /// millisecond have to be the same.
    fn compare(&mut self, name: &str, problems: &mut Vec<String>) {
        let states = &self.states;
        self.waiting.retain(|rest| {
            let time = rest.ts_us.unwrap_or_default() / 1_000;
            let same: Vec<_> = states.iter().filter(|state| state.0 == time).collect();
            if same.is_empty() {
                return states.back().is_none_or(|state| state.0 < time);
            }
            let top = |levels: &[tradersdk_core::exchange::BookLevel]| -> Top {
                levels
                    .iter()
                    .take(10)
                    .map(|l| (l.price.to_f64().unwrap(), l.quantity.to_f64().unwrap()))
                    .collect()
            };
            let (bids, asks) = (top(&rest.bids), top(&rest.asks));
            self.compared += 1;
            if !same.iter().any(|state| state.1 == bids && state.2 == asks) {
                self.differed += 1;
                problems.push(format!("{name}: the book of {time} differs from REST"));
            }
            false
        });
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "asks the real exchange"]
async fn order_books_follow_the_exchange() {
    let seconds = std::env::var("BOOK_SECONDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(30);
    let symbols = ["BTC/KRW", "DENT/KRW"];
    let trader = upbit();
    let service = MarketStreamService::with_config(ExchangeConfig::new(MarketType::Spot)).unwrap();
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
    let mut ask = tokio::time::interval(Duration::from_secs(1));
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(seconds) {
        let event = tokio::select! {
            _ = ask.tick() => {
                let (symbol, native) = (symbols[turn % 2], &natives[turn % 2]);
                turn += 1;
                match trader.order_book(symbol, 30).await {
                    Ok(rest) => {
                        let one = followed.entry(native.clone()).or_default();
                        one.waiting.push(rest);
                        one.compare(native, &mut problems);
                    }
                    Err(error) => println!("REST book: {error}"),
                }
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
            MarketDataEvent::Gap { symbol, .. } => problems.push(format!("{at} s: gap {symbol}")),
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
                let top = |levels: Vec<tradersdk_core::models::OrderbookLevel>| -> Top {
                    levels.iter().map(|l| (l.price, l.quantity)).collect()
                };
                one.states.push_back((
                    update.ts_exchange_ms,
                    top(one.book.top_bids(10)),
                    top(one.book.top_asks(10)),
                ));
                while one.states.len() > 2_000 {
                    one.states.pop_front();
                }
                one.compare(&update.symbol, &mut problems);
            }
        }
    }
    handle.abort();
    for native in &natives {
        let one = followed.entry(native.clone()).or_default();
        println!(
            "{native}: {} books, {} compared with REST, {} differed",
            one.updates, one.compared, one.differed
        );
        if one.updates == 0 || one.compared == 0 {
            problems.push(format!("{native} was not checked"));
        }
    }
    println!("{trades} trades, {} problems, {seconds} s", problems.len());
    assert!(problems.is_empty(), "{problems:#?}");
}
