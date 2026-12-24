//! Reads public data of the real Deribit, without a key:
//! `cargo test -p tradersdk-deribit --test live -- --ignored --nocapture`
//!
//! The book check takes ten minutes; `BOOK_SECONDS` changes that.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use tradersdk_core::exchange::*;
use tradersdk_core::models::{self, LocalBook, MarketDataEvent, MarketDataSubscription};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_deribit::{DeribitTrader, MarketStreamService};
use tradersdk_testkit::live::check_public;

async fn read(market: MarketType, symbol: &str) {
    let trader = DeribitTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    let _turn = TURN.lock().await;
    read(MarketType::Swap, "BTC/USD:BTC").await;
    read(MarketType::Swap, "BTC/USDC:USDC").await;
}

/// Not `check_public`: a liquid pair here is routed to Coinbase and gives no
/// public trades, and the pairs of Deribit's own book are too thin for it.
#[tokio::test]
#[ignore = "asks the real exchange"]
async fn spot_data_is_readable() {
    let _turn = TURN.lock().await;
    let config = ExchangeConfig::new(MarketType::Spot);
    let trader = DeribitTrader::with_config(config).unwrap();
    let ticker = trader.ticker("BTC/USDC").await.unwrap();
    let book = trader.order_book("BTC/USDC", 5).await.unwrap();
    let candles = trader
        .candles("BTC/USDC", Interval::M1, None, 5)
        .await
        .unwrap();
    println!("{ticker:?}\n{book:?}\n{candles:?}");
    assert!(book.bids[0].price < book.asks[0].price);
    assert!(!candles.is_empty());
    let refused = trader.public_trades("BTC/USDC", 5).await;
    println!("public trades: {refused:?}");
}

const DEPTH: usize = 20;

/// The tests share one address, which Deribit limits.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type Levels = Vec<(f64, f64)>;

#[derive(Default, Debug)]
struct Seen {
    updates: u64,
    refused: u64,
    gaps: u64,
    reconnects: u64,
    compared: u64,
    different: u64,
    unmatched: u64,
    /// Of the levels of the unmatched snapshots, those the stream showed just
    /// before or just after.
    levels_between: u64,
    levels_found: u64,
}

fn count_found(levels: &Levels, before: &Levels, after: &Levels) -> u64 {
    let found = |level: &&(f64, f64)| before.contains(level) || after.contains(level);
    levels.iter().filter(found).count() as u64
}

fn local(levels: Vec<models::OrderbookLevel>) -> Levels {
    levels.iter().map(|l| (l.price, l.quantity)).collect()
}

fn remote(levels: &[BookLevel]) -> Levels {
    let number = |value: rust_decimal::Decimal| value.to_string().parse::<f64>().unwrap();
    levels
        .iter()
        .map(|l| (number(l.price), number(l.quantity)))
        .collect()
}

async fn follow(market: MarketType, symbol: &'static str, period: Duration) -> Seen {
    let trader = DeribitTrader::with_config(ExchangeConfig::new(market)).unwrap();
    let kind = match market {
        MarketType::Spot => models::MarketType::Spot,
        _ => models::MarketType::Swap,
    };
    let service = MarketStreamService::new(false, kind);
    let mut wanted = MarketDataSubscription::trades_and_book(&[symbol]);
    // A pair routed to Coinbase has no public trades.
    wanted.trades = symbol != "BTC/USDC";
    let (mut events, task) = service.subscribe(wanted, 4_096).await.unwrap();

    let mut book = LocalBook::new();
    let mut seen = Seen::default();
    // The books of the last updates, and snapshots still ahead of the stream.
    let mut past: VecDeque<(u64, Levels, Levels)> = VecDeque::new();
    let mut waiting: Vec<OrderBook> = Vec::new();
    let mut poll = tokio::time::interval(Duration::from_secs(3));
    let end = Instant::now() + period;
    while Instant::now() < end {
        tokio::select! {
            _ = poll.tick() => {
                if let Ok(snapshot) = trader.order_book(symbol, DEPTH as u32).await {
                    waiting.push(snapshot);
                }
            }
            event = events.recv() => match event.unwrap_or_else(|| panic!("{symbol}: the stream ended")) {
                MarketDataEvent::Book(update) => {
                    seen.updates += 1;
                    if let Err(error) = book.apply(&update) {
                        seen.refused += 1;
                        println!("{symbol}: refused {error}");
                    }
                    past.push_back((
                        update.last_seq.unwrap(),
                        local(book.top_bids(DEPTH)),
                        local(book.top_asks(DEPTH)),
                    ));
                    if past.len() > 500 {
                        past.pop_front();
                    }
                }
                MarketDataEvent::Gap { .. } => seen.gaps += 1,
                MarketDataEvent::Reconnected { .. } => seen.reconnects += 1,
                MarketDataEvent::Trade(_) => {}
            },
        }
        let newest = past.back().map_or(0, |row| row.0);
        waiting.retain(|snapshot| {
            let sequence = snapshot.sequence.unwrap();
            if sequence > newest {
                // A quiet book publishes nothing after the snapshot.
                return true;
            }
            match past.iter().find(|row| row.0 == sequence) {
                Some((_, bids, asks)) => {
                    seen.compared += 1;
                    if *bids != remote(&snapshot.bids) || *asks != remote(&snapshot.asks) {
                        seen.different += 1;
                        println!("{symbol}: differs at {sequence}");
                        println!("  stream {bids:?} {asks:?}");
                        println!("  rest   {:?} {:?}", snapshot.bids, snapshot.asks);
                    }
                }
                // Taken between two publications of the stream: a level is
                // that of the one before or after, unless it lived for less
                // than 100 ms.
                None => {
                    let next = past.iter().position(|row| row.0 > sequence);
                    if let Some(next @ 1..) = next {
                        let (before, after) = (&past[next - 1], &past[next]);
                        let (bids, asks) = (remote(&snapshot.bids), remote(&snapshot.asks));
                        seen.unmatched += 1;
                        seen.levels_between += (bids.len() + asks.len()) as u64;
                        seen.levels_found += count_found(&bids, &before.1, &after.1)
                            + count_found(&asks, &before.2, &after.2);
                    }
                }
            }
            false
        });
    }
    task.abort();
    seen
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "asks the real exchange for ten minutes"]
async fn books_stay_equal_to_the_rest_ones() {
    let _turn = TURN.lock().await;
    let seconds = std::env::var("BOOK_SECONDS").ok();
    let period = Duration::from_secs(seconds.and_then(|s| s.parse().ok()).unwrap_or(600));
    let found = tokio::join!(
        follow(MarketType::Swap, "BTC/USD:BTC", period),
        follow(MarketType::Swap, "DOGE/USDC:USDC", period),
        follow(MarketType::Spot, "BTC/USDC", period),
        follow(MarketType::Spot, "ETH/BTC", period),
    );
    let found = [
        ("BTC inverse", found.0),
        ("DOGE linear", found.1),
        ("BTC/USDC spot", found.2),
        ("ETH/BTC spot", found.3),
    ];
    for (name, seen) in &found {
        println!("{name}: {seen:?}");
    }
    for (name, seen) in found {
        assert_eq!(
            (seen.refused, seen.gaps, seen.different),
            (0, 0, 0),
            "{name}"
        );
        assert!(
            seen.compared + seen.unmatched > 0,
            "{name}: nothing to compare"
        );
        assert!(
            seen.levels_found * 10 >= seen.levels_between * 9,
            "{name}: the stream and the REST book are apart"
        );
    }
}
