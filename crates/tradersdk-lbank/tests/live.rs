//! The public endpoints of LBank itself. No key is used and no order is sent.
//!
//! `cargo test -p tradersdk-lbank --test live -- --ignored --nocapture`
//!
//! `LBANK_BOOK_SECONDS` sets how long the books are followed (30 by default).

use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    LocalBook, MarketDataEvent, MarketDataSubscription, MarketType as Market, OrderbookLevel,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_lbank::{LbankTrader, MarketStreamService};

fn trader(market: MarketType) -> LbankTrader {
    LbankTrader::with_config(ExchangeConfig::new(market)).unwrap()
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_spot() {
    let report = tradersdk_testkit::live::check_public(&trader(MarketType::Spot), "BTC/USDT").await;
    println!("{report}");
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_contracts() {
    let report =
        tradersdk_testkit::live::check_public(&trader(MarketType::Swap), "BTC/USDT:USDT").await;
    println!("{report}");
}

#[derive(Default)]
struct Followed {
    book: LocalBook,
    books: u32,
    refused: u32,
    crossed: u32,
    trades: u32,
    last: Option<Instant>,
    longest_silence: Duration,
    /// The newest books, by the time LBank gave them.
    recent: BTreeMap<i64, [Vec<(f64, f64)>; 2]>,
    compared: u32,
    different: u32,
}

/// Follow the books and trades of some pairs, and compare the books with the
/// ones of the REST interface that carry the same time.
async fn follow(market: Market, pairs: [&str; 2], seconds: u64) {
    let rest = trader(match market {
        Market::Spot => MarketType::Spot,
        Market::Swap => MarketType::Swap,
    });
    let service = MarketStreamService::new(false, market);
    let subscription = MarketDataSubscription::trades_and_book(&pairs);
    let (mut events, _task) = service.subscribe(subscription, 4096).await.unwrap();

    let mut followed: HashMap<String, Followed> = HashMap::new();
    let (mut reconnected, mut gaps) = (0, 0);
    let started = Instant::now();
    let end = tokio::time::Instant::now() + Duration::from_secs(seconds);
    let mut check = tokio::time::interval(Duration::from_secs(5));
    let mut asked = 0;
    loop {
        tokio::select! {
            () = tokio::time::sleep_until(end) => break,
            _ = check.tick() => {
                let pair = pairs[asked % pairs.len()];
                asked += 1;
                let Ok(answer) = rest.order_book(pair, 25).await else {
                    continue;
                };
                let native = rest.instrument(pair).await.unwrap().native.clone();
                let Some(entry) = followed.get_mut(&native) else {
                    continue;
                };
                let time = answer.ts_us.unwrap_or(0) / 1_000;
                if let Some(pushed) = entry.recent.get(&time) {
                    entry.compared += 1;
                    let number = |value: Decimal| value.to_string().parse::<f64>().unwrap();
                    for (pushed, got) in pushed.iter().zip([&answer.bids, &answer.asks]) {
                        let got: Vec<_> = got
                            .iter()
                            .map(|level| (number(level.price), number(level.quantity)))
                            .collect();
                        let levels = pushed.len().min(got.len());
                        if pushed[..levels] != got[..levels] {
                            let at = (0..levels).find(|i| pushed[*i] != got[*i]).unwrap();
                            println!(
                                "{pair} at {time}: level {at} pushed {:?}, REST {:?}",
                                pushed[at], got[at]
                            );
                            entry.different += 1;
                        }
                    }
                }
            }
            event = events.recv() => match event.expect("the stream ended") {
                MarketDataEvent::Book(update) => {
                    let entry = followed.entry(update.symbol.clone()).or_default();
                    entry.books += 1;
                    if let Some(last) = entry.last {
                        entry.longest_silence = entry.longest_silence.max(last.elapsed());
                    }
                    entry.last = Some(Instant::now());
                    entry.refused += u32::from(entry.book.apply(&update).is_err());
                    if let (Some(bid), Some(ask)) = (update.bids.first(), update.asks.first()) {
                        entry.crossed += u32::from(bid.price >= ask.price);
                    }
                    let level = |level: &OrderbookLevel| (level.price, level.quantity);
                    let sides = [
                        update.bids.iter().map(level).collect(),
                        update.asks.iter().map(level).collect(),
                    ];
                    entry.recent.insert(update.ts_exchange_ms, sides);
                    while entry.recent.len() > 2_000 {
                        entry.recent.pop_first();
                    }
                }
                MarketDataEvent::Trade(trade) => {
                    followed.entry(trade.symbol).or_default().trades += 1;
                }
                MarketDataEvent::Reconnected { .. } => reconnected += 1,
                MarketDataEvent::Gap { .. } => gaps += 1,
            }
        }
    }
    println!(
        "{market:?} after {} s: {reconnected} reconnects, {gaps} gaps",
        started.elapsed().as_secs()
    );
    for (pair, entry) in &followed {
        println!(
            "  {pair}: {} books, {} refused, {} crossed, silent for {:?} at most, {} trades, \
             {} compared with REST, {} different",
            entry.books,
            entry.refused,
            entry.crossed,
            entry.longest_silence,
            entry.trades,
            entry.compared,
            entry.different,
        );
    }
    for entry in followed.values() {
        assert_eq!((entry.refused, entry.crossed), (0, 0));
    }
    assert_eq!(followed.values().filter(|entry| entry.books > 0).count(), 2);
}

fn seconds() -> u64 {
    std::env::var("LBANK_BOOK_SECONDS")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(30)
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn books_of_spot() {
    follow(Market::Spot, ["btc_usdt", "aixbt_usdt"], seconds()).await;
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn books_of_contracts() {
    follow(Market::Swap, ["BTCUSDT", "AIXBTUSDT"], seconds()).await;
}
