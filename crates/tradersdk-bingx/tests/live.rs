//! Reads public data of the real BingX, without a key:
//! `cargo test -p tradersdk-bingx --test live -- --ignored --nocapture`
//!
//! `BINGX_BOOK_SECONDS` sets how long the stream books are followed.

use std::time::{Duration, Instant};

use tradersdk_bingx::{BingxTrader, MarketStreamService};
use tradersdk_core::exchange::{Exchange, ExchangeConfig, MarketType};
use tradersdk_core::models::{Interval, LocalBook, MarketDataEvent, MarketDataSubscription};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::live::check_public;

fn trader(market: MarketType) -> BingxTrader {
    BingxTrader::with_config(ExchangeConfig::new(market)).unwrap()
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    for (market, symbol) in [
        (MarketType::Spot, "BTC/USDT"),
        (MarketType::Swap, "BTC/USDT:USDT"),
    ] {
        println!("{}\n", check_public(&trader(market), symbol).await);
    }
}

/// `check_public` asks for trades and funding history, which BingX does not give
/// for coin margined contracts, so their calls are listed here.
#[tokio::test]
#[ignore = "asks the real exchange"]
async fn coin_margined_data_is_readable() {
    let trader = trader(MarketType::Swap);
    let symbol = "BTC/USD:BTC";
    let instrument = trader.instrument(symbol).await.unwrap();
    let book = trader.order_book(symbol, 5).await.unwrap();
    assert!(book.bids[0].price < book.asks[0].price);
    let ticker = trader.ticker(symbol).await.unwrap();
    assert_eq!(ticker.turnover_24h, ticker.volume_24h);
    let candles = trader.candles(symbol, Interval::H1, None, 5).await.unwrap();
    assert_eq!(candles.len(), 5);
    let funding = trader.funding_rate(symbol).await.unwrap();
    let interest = trader.open_interest(symbol).await.unwrap();
    println!("{instrument:?}\n{ticker:?}\n{funding:?}\n{interest:?}");
}

/// Pages follow each other without a hole, from the first candle BingX has.
#[tokio::test]
#[ignore = "asks the real exchange"]
async fn old_candles_are_complete() {
    const DAY_US: i64 = 86_400_000_000;
    let now = tradersdk_core::models::now_ns() / 1_000;
    for (market, symbol, interval, length, since) in [
        (
            MarketType::Spot,
            "BTC/USDT",
            Interval::M1,
            60,
            now - 9 * DAY_US,
        ),
        (MarketType::Spot, "BTC/USDT", Interval::H1, 3_600, 0),
        (
            MarketType::Spot,
            "BTC/USDT",
            Interval::D1,
            86_400,
            now - 300 * DAY_US,
        ),
        (MarketType::Swap, "BTC/USDT:USDT", Interval::H1, 3_600, 0),
        (MarketType::Swap, "BTC/USD:BTC", Interval::H1, 3_600, 0),
    ] {
        let started = Instant::now();
        let candles = trader(market)
            .candles(symbol, interval, Some(since), 4_000)
            .await
            .unwrap();
        let holes = candles
            .windows(2)
            .filter(|pair| pair[1].open_us - pair[0].open_us != length * 1_000_000)
            .count();
        println!(
            "{symbol} {interval:?}: {} candles from {} days ago, {holes} holes, {:?}",
            candles.len(),
            (now - candles[0].open_us) / DAY_US,
            started.elapsed(),
        );
        assert_eq!(candles[0].open_us % (length * 1_000_000), 0);
        assert!(holes <= candles.len() / 100, "{holes} holes");
    }
}

/// Follow a stream book and compare it with the REST book every ten seconds.
async fn follow(market: MarketType, symbol: &str, time: Duration) -> (String, bool) {
    let rest = trader(market);
    let subscription = MarketDataSubscription {
        symbols: vec![symbol.into()],
        trades: false,
        book: true,
        book_depth: None,
    };
    let service = MarketStreamService::new(false, market);
    let (mut events, task) = service.subscribe(subscription, 1024).await.unwrap();
    let started = Instant::now();
    let mut local = LocalBook::new();
    let mut every = tokio::time::interval(Duration::from_secs(10));
    let (mut updates, mut gaps, mut reconnects, mut crossed) = (0, 0, 0, 0);
    let (mut checks, mut apart, mut worst) = (0, 0, 0.0_f64);
    while started.elapsed() < time {
        tokio::select! {
            event = events.recv() => match event.expect("an open stream") {
                MarketDataEvent::Book(update) => {
                    local.apply(&update).expect("an update that fits the book");
                    updates += 1;
                    if let (Some(bid), Some(ask)) = (local.best_bid(), local.best_ask()) {
                        crossed += u32::from(bid >= ask);
                    }
                }
                MarketDataEvent::Gap { .. } => {
                    gaps += 1;
                    local.clear();
                }
                MarketDataEvent::Reconnected { .. } => reconnects += 1,
                _ => {}
            },
            _ = every.tick() => {
                let Some(mid) = local.mid() else { continue };
                let Ok(book) = rest.order_book(symbol, 5).await else { continue };
                let best = |level: Option<&tradersdk_core::exchange::BookLevel>| {
                    level.map(|level| level.price.to_string().parse::<f64>().unwrap())
                };
                let (Some(bid), Some(ask)) = (best(book.bids.first()), best(book.asks.first()))
                else { continue };
                let distance = ((bid + ask) / 2.0 / mid - 1.0).abs();
                checks += 1;
                apart += u32::from(distance > 0.003);
                worst = worst.max(distance);
            }
        }
    }
    task.abort();
    let line = format!(
        "{market:?} {symbol}: {updates} updates, {gaps} gaps, {reconnects} reconnects, \
         {crossed} crossed, {checks} checks, {apart} apart, worst mid distance {:.4}%",
        worst * 100.0
    );
    // REST and stream are read at different moments, so a fast move may differ.
    (line, updates > 0 && checks > 0 && apart * 10 <= checks)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "follows the real exchange for ten minutes"]
async fn stream_books_match_rest() {
    let seconds = std::env::var("BINGX_BOOK_SECONDS")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(600);
    let time = Duration::from_secs(seconds);
    let (a, b, c, d) = tokio::join!(
        follow(MarketType::Spot, "BTC/USDT", time),
        follow(MarketType::Spot, "ARB/USDT", time),
        follow(MarketType::Swap, "BTC/USDT:USDT", time),
        follow(MarketType::Swap, "ARB/USDT:USDT", time),
    );
    let mut good = true;
    for (line, matched) in [a, b, c, d] {
        println!("{line}");
        good &= matched;
    }
    assert!(good);
}
