//! Reads public data of the real Bitfinex, without a key:
//! `cargo test -p tradersdk-bitfinex --test live -- --ignored --nocapture`
//!
//! The books are followed for half a minute. `BITFINEX_LIVE_SECONDS` makes it
//! longer.

use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::Instant;
use tradersdk_bitfinex::{BitfinexTrader, MarketStreamService};
use tradersdk_core::exchange::{Exchange, ExchangeConfig, Interval, MarketType};
use tradersdk_core::models::{BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::live::check_public;

async fn read(market: MarketType, symbol: &str) {
    let trader = BitfinexTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    read(MarketType::Spot, "BTC/USDT").await;
    read(MarketType::Swap, "BTC/USDT:USDT").await;
    read(MarketType::Swap, "DOGE/USDT:USDT").await;
}

/// A start from long before the first day finds the oldest data there is.
#[tokio::test]
#[ignore = "asks the real exchange"]
async fn history_from_before_the_listing_is_found() {
    let since = Some(1_230_768_000_000_000);
    for (market, symbol) in [
        (MarketType::Spot, "BTC/USD"),
        (MarketType::Swap, "BTC/USDT:USDT"),
    ] {
        let trader = BitfinexTrader::with_config(ExchangeConfig::new(market)).unwrap();
        for interval in [Interval::M1, Interval::H1, Interval::D1] {
            let candles = trader.candles(symbol, interval, since, 12_000);
            let candles = candles.await.unwrap();
            let first = candles[0].open_us;
            println!("{symbol} {interval:?}: {} from {first}", candles.len());
            assert!(candles.windows(2).all(|w| w[0].open_us < w[1].open_us));
        }
        if market == MarketType::Swap {
            // Ten rates take a request, so not more.
            let rates = trader.funding_history(symbol, since, 30).await.unwrap();
            println!("funding: {} from {:?}", rates.len(), rates[0]);
        }
    }
}

/// The levels of one book: the price as its bits, which sort like the price.
#[derive(Default)]
struct Book {
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
    updates: usize,
    snapshots: usize,
    crossed: usize,
    /// The book of the core, fed with the same events, and what it refused.
    local: LocalBook,
    refused: usize,
}

async fn follow(market: MarketType, symbols: [&str; 2], length: Duration) {
    let service = MarketStreamService::new(false, market);
    let subscription = MarketDataSubscription {
        symbols: symbols.map(str::to_owned).to_vec(),
        trades: true,
        book: true,
        book_depth: None,
    };
    let (mut events, task) = service.subscribe(subscription, 1024).await.unwrap();
    let mut books: BTreeMap<String, Book> = BTreeMap::new();
    let (mut trades, mut gaps, mut reconnected) = (0, Vec::new(), 0);
    let until = Instant::now() + length;
    while let Ok(event) = tokio::time::timeout_at(until, events.recv()).await {
        match event.expect("an open stream") {
            MarketDataEvent::Trade(_) => trades += 1,
            MarketDataEvent::Book(update) => {
                let book = books.entry(update.symbol.clone()).or_default();
                book.updates += 1;
                book.refused += usize::from(book.local.apply(&update).is_err());
                if update.kind == BookUpdateKind::Snapshot {
                    book.snapshots += 1;
                    book.bids.clear();
                    book.asks.clear();
                }
                for (side, levels) in [
                    (&mut book.bids, &update.bids),
                    (&mut book.asks, &update.asks),
                ] {
                    for level in levels {
                        if level.quantity == 0.0 {
                            side.remove(&level.price.to_bits());
                        } else {
                            side.insert(level.price.to_bits(), level.quantity);
                        }
                    }
                }
                let bid = book.bids.last_key_value().map(|(price, _)| *price);
                let ask = book.asks.first_key_value().map(|(price, _)| *price);
                if bid.zip(ask).is_some_and(|(bid, ask)| bid >= ask) {
                    book.crossed += 1;
                }
            }
            MarketDataEvent::Gap {
                symbol,
                expected,
                got,
                ..
            } => gaps.push((symbol, expected, got)),
            MarketDataEvent::Reconnected { .. } => reconnected += 1,
        }
    }
    task.abort();
    for (symbol, book) in &books {
        println!(
            "{symbol}: {} updates, {} snapshots, {} crossed, {} refused, {} bids, {} asks",
            book.updates,
            book.snapshots,
            book.crossed,
            book.refused,
            book.bids.len(),
            book.asks.len()
        );
    }
    println!("{market:?}: {trades} trades, {reconnected} reconnects, gaps {gaps:?}");
    assert_eq!(books.len(), symbols.len());
    assert!(gaps.is_empty(), "{gaps:?}");
    assert!(books
        .values()
        .all(|book| book.crossed == 0 && book.refused == 0));
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn the_books_stay_whole() {
    let seconds = std::env::var("BITFINEX_LIVE_SECONDS").ok();
    let seconds = seconds.and_then(|text| text.parse().ok()).unwrap_or(30);
    let length = Duration::from_secs(seconds);
    tokio::join!(
        follow(MarketType::Spot, ["BTC/USDT", "DOGE/USDT"], length),
        follow(
            MarketType::Swap,
            ["BTC/USDT:USDT", "DOGE/USDT:USDT"],
            length
        ),
    );
}
