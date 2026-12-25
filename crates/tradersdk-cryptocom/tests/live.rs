//! Reads public data of the real Crypto.com, without a key:
//! `cargo test -p tradersdk-cryptocom --test live -- --ignored --nocapture`
//!
//! The order books are followed for a minute; BOOK_SECONDS asks for longer.

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::models::{LocalBook, MarketDataEvent, MarketDataSubscription};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_cryptocom::{CryptocomTrader, MarketStreamService};
use tradersdk_testkit::live::check_public;

async fn read(market: MarketType, symbol: &str) {
    let trader = CryptocomTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    read(MarketType::Spot, "BTC/USDT").await;
    read(MarketType::Swap, "BTC/USD:USD").await;
    read(MarketType::Swap, "ETH/USD:USD").await;
}

#[derive(Default)]
struct Seen {
    books: HashMap<String, (LocalBook, usize)>,
    trades: usize,
    faults: Vec<String>,
}

/// Follow a busy and a quiet book and say what went wrong.
async fn follow(market: MarketType, symbols: [&str; 2], time: Duration) -> Seen {
    let stream = MarketStreamService::new(false, market);
    let subscription = MarketDataSubscription::trades_and_book(&symbols);
    let (mut events, task) = stream.subscribe(subscription, 4_096).await.unwrap();
    let until = Instant::now() + time;
    let mut seen = Seen::default();
    while let Ok(event) = tokio::time::timeout_at(until, events.recv()).await {
        match event.expect("an open stream") {
            MarketDataEvent::Trade(_) => seen.trades += 1,
            MarketDataEvent::Book(update) => {
                let (book, count) = seen.books.entry(update.symbol.clone()).or_default();
                *count += 1;
                if let Err(error) = book.apply(&update) {
                    seen.faults.push(format!("{}: {error}", update.symbol));
                }
                if let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) {
                    if bid >= ask {
                        seen.faults
                            .push(format!("{}: crossed {bid} {ask}", update.symbol));
                    }
                }
            }
            MarketDataEvent::Gap { symbol, .. } => seen.faults.push(format!("{symbol}: gap")),
            MarketDataEvent::Reconnected { .. } => seen.faults.push("reconnected".into()),
        }
    }
    task.abort();
    seen
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn order_books_stay_whole() {
    let seconds = std::env::var("BOOK_SECONDS")
        .ok()
        .and_then(|text| text.parse().ok());
    let time = Duration::from_secs(seconds.unwrap_or(60));
    let (spot, swap) = tokio::join!(
        follow(MarketType::Spot, ["BTC/USDT", "SNX/USDT"], time),
        follow(MarketType::Swap, ["BTC/USD:USD", "SNX/USD:USD"], time),
    );
    for (market, seen) in [("spot", spot), ("perpetuals", swap)] {
        for (symbol, (book, count)) in &seen.books {
            println!(
                "{market} {symbol}: {count} book events, best {:?} {:?}",
                book.best_bid(),
                book.best_ask()
            );
        }
        println!("{market}: {} trades, faults {:?}", seen.trades, seen.faults);
        assert_eq!(seen.books.len(), 2, "{market}");
        assert!(seen.faults.is_empty(), "{market}: {:?}", seen.faults);
    }
}
