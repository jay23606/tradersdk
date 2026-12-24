//! Reads public data of the real KuCoin, without a key:
//! `cargo test -p tradersdk-kucoin --test live -- --ignored --nocapture`
//!
//! `KUCOIN_BOOK_MINUTES=10` keeps the books of the stream open for longer.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, MarketType};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, OrderbookLevel,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_kucoin::{KucoinTrader, MarketStreamService};
use tradersdk_testkit::live::check_public;

async fn read(market: MarketType, symbol: &str) {
    let trader = KucoinTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    read(MarketType::Spot, "BTC/USDT").await;
    read(MarketType::Swap, "BTC/USDT:USDT").await;
    read(MarketType::Swap, "BTC/USDC:USDC").await;
    read_inverse("BTC/USD:BTC").await;
}

// The testkit's checks take value to be size times price, which does not hold
// where the size is already in the quote currency.
async fn read_inverse(symbol: &str) {
    let trader = KucoinTrader::with_config(ExchangeConfig::new(MarketType::Swap)).unwrap();
    let book = trader.order_book(symbol, 20).await.expect("a book");
    let ticker = trader.ticker(symbol).await.expect("a ticker");
    let open = trader.open_interest(symbol).await.expect("open interest");
    println!("{ticker:?}\n{open:?}\nbest bid {:?}", book.bids.first());
    assert_eq!(ticker.turnover_24h, ticker.volume_24h);
    assert_eq!(open.value, Some(open.quantity));
}

// Price bits to size. The order of the bits is the order of the prices.
type Side = BTreeMap<u64, f64>;

#[derive(Default, Clone)]
struct Book {
    bids: Side,
    asks: Side,
    sequence: u64,
}

fn put(side: &mut Side, rows: &[OrderbookLevel]) {
    for row in rows {
        match row.quantity == 0.0 {
            true => side.remove(&row.price.to_bits()),
            false => side.insert(row.price.to_bits(), row.quantity),
        };
    }
}

impl Book {
    fn apply(&mut self, update: &BookUpdate) {
        if update.kind == BookUpdateKind::Snapshot {
            *self = Self::default();
        }
        put(&mut self.bids, &update.bids);
        put(&mut self.asks, &update.asks);
        self.sequence = update.last_seq.expect("a numbered book");
    }
}

/// Levels of the top of `rest` that `ours` shows differently. A level outside
/// `first`, the range of our own snapshot, that we do not have at all has never
/// been sent: that is counted apart.
fn differences(
    ours: &Side,
    rest: &Side,
    first: &Side,
    bids: bool,
    touched: &HashSet<u64>,
) -> (Vec<String>, usize) {
    let top = |side: &Side| -> Vec<u64> {
        match bids {
            true => side.keys().rev().take(50).copied().collect(),
            false => side.keys().take(50).copied().collect(),
        }
    };
    let Some(&edge) = top(rest).last() else {
        return (Vec::new(), 0);
    };
    let within = |price: u64| if bids { price >= edge } else { price <= edge };
    let mut prices: Vec<u64> = top(rest);
    prices.extend(ours.keys().copied().filter(|price| within(*price)));
    prices.sort_unstable();
    prices.dedup();
    let deepest = match bids {
        true => first.keys().next(),
        false => first.keys().next_back(),
    };
    let unseen = |price: u64| {
        deepest.is_none_or(|&deepest| match bids {
            true => price < deepest,
            false => price > deepest,
        })
    };
    let (mut wrong, mut never_sent) = (Vec::new(), 0);
    for price in prices {
        if touched.contains(&price) || ours.get(&price) == rest.get(&price) {
            continue;
        }
        if !ours.contains_key(&price) && unseen(price) {
            never_sent += 1;
            continue;
        }
        wrong.push(format!(
            "{}: ours {:?}, REST {:?}",
            f64::from_bits(price),
            ours.get(&price),
            rest.get(&price)
        ));
    }
    (wrong, never_sent)
}

async fn open(market: MarketType, symbol: &str) -> (Receiver<MarketDataEvent>, JoinHandle<()>) {
    let mut subscription = MarketDataSubscription::trades_and_book(&[symbol]);
    subscription.trades = false;
    MarketStreamService::new(false, market)
        .subscribe(subscription, 100_000)
        .await
        .expect("a stream")
}

// A second stream starts with the book as REST has it now, with its number.
async fn rest_book(market: MarketType, symbol: &str) -> Book {
    let (mut events, task) = open(market, symbol).await;
    let book = loop {
        let event = tokio::time::timeout(Duration::from_secs(30), events.recv()).await;
        if let Some(MarketDataEvent::Book(update)) = event.expect("a snapshot") {
            assert_eq!(update.kind, BookUpdateKind::Snapshot);
            let mut book = Book::default();
            book.apply(&update);
            break book;
        }
    };
    task.abort();
    book
}

async fn follow(market: MarketType, symbol: &'static str, minutes: u64) -> Vec<String> {
    let (mut events, task) = open(market, symbol).await;
    let end = Instant::now() + Duration::from_secs(60 * minutes);
    let mut book = Book::default();
    let mut first = Book::default();
    let (mut updates, mut gaps, mut reconnects, mut compared, mut never_sent) = (0, 0, 0, 0, 0);
    let mut failures = Vec::new();
    // The changes since the last comparison began, and the book before them.
    let mut since: Option<(Book, Vec<BookUpdate>)> = None;
    let mut next_check = Instant::now() + Duration::from_secs(20);
    let mut asked: Option<JoinHandle<Book>> = None;
    let mut rest: Option<Book> = None;
    loop {
        if Instant::now() >= next_check && asked.is_none() && rest.is_none() && book.sequence > 0 {
            since = Some((book.clone(), Vec::new()));
            asked = Some(tokio::spawn(rest_book(market, symbol)));
        }
        if asked.as_ref().is_some_and(JoinHandle::is_finished) {
            rest = Some(asked.take().unwrap().await.expect("a REST book"));
        }
        // Compare when the stream has reached the number of the REST book.
        if rest
            .as_ref()
            .is_some_and(|rest| book.sequence >= rest.sequence)
        {
            let rest = rest.take().unwrap();
            let (mut ours, changes) = since.take().expect("changes");
            let before = ours.sequence;
            let mut touched = HashSet::new();
            for update in &changes {
                if update.first_seq.unwrap_or_default() > rest.sequence {
                    break;
                }
                // A batch that crosses the number cannot be cut: its own
                // levels are left out of the comparison.
                if update.last_seq.unwrap_or_default() > rest.sequence {
                    let levels = update.bids.iter().chain(&update.asks);
                    touched.extend(levels.map(|level| level.price.to_bits()));
                }
                ours.apply(update);
            }
            // REST answers from a copy that can be older than the stream was
            // when it was asked: then there is nothing to compare with.
            if before <= rest.sequence && ours.sequence >= rest.sequence {
                compared += 1;
                let reached = ours.sequence;
                for (bids, mine, theirs, start) in [
                    (true, &ours.bids, &rest.bids, &first.bids),
                    (false, &ours.asks, &rest.asks, &first.asks),
                ] {
                    let (wrong, unseen) = differences(mine, theirs, start, bids, &touched);
                    never_sent += unseen;
                    if !wrong.is_empty() {
                        failures.push(format!(
                            "{symbol} at {} (from {before}, to {reached}): {} levels, {:?}",
                            rest.sequence,
                            wrong.len(),
                            &wrong[..wrong.len().min(5)]
                        ));
                    }
                }
            }
            next_check = Instant::now() + Duration::from_secs(45);
        }
        if Instant::now() >= end && asked.is_none() && rest.is_none() {
            break;
        }
        // A quiet book may take long to reach the number: give up then.
        if Instant::now() >= end + Duration::from_secs(60) {
            break;
        }
        let event = tokio::time::timeout(Duration::from_millis(500), events.recv()).await;
        match event {
            Err(_) => {}
            Ok(None) => {
                failures.push(format!("{symbol}: the stream ended"));
                break;
            }
            Ok(Some(MarketDataEvent::Book(update))) => {
                updates += 1;
                if update.kind == BookUpdateKind::Snapshot {
                    since = None;
                    rest = None;
                    book.apply(&update);
                    first = book.clone();
                } else {
                    assert_eq!(update.prev_seq, Some(book.sequence), "{symbol}");
                    book.apply(&update);
                    if let Some((_, changes)) = &mut since {
                        changes.push(update);
                    }
                }
                let crossed = book.bids.keys().next_back() >= book.asks.keys().next();
                if crossed && !book.asks.is_empty() {
                    failures.push(format!("{symbol}: crossed at {}", book.sequence));
                }
            }
            Ok(Some(MarketDataEvent::Gap { expected, got, .. })) => {
                gaps += 1;
                println!("{symbol}: gap, expected {expected:?}, got {got:?}");
                since = None;
                rest = None;
            }
            Ok(Some(MarketDataEvent::Reconnected { .. })) => {
                reconnects += 1;
                since = None;
                rest = None;
            }
            Ok(Some(MarketDataEvent::Trade(_))) => {}
        }
        // A comparison dropped by a gap leaves no changes to compare with.
        if since.is_none() {
            rest = None;
        }
    }
    task.abort();
    println!(
        "{market:?} {symbol}: {minutes} min, {updates} book events, {gaps} gaps, {reconnects} \
         reconnects, {compared} comparisons with REST, {never_sent} REST levels never sent, \
         {} mismatches",
        failures.len()
    );
    if compared == 0 {
        failures.push(format!("{symbol}: never compared"));
    }
    failures
}

fn name(variable: &str, default: &'static str) -> &'static str {
    match std::env::var(variable) {
        Ok(name) => name.leak(),
        Err(_) => default,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "asks the real exchange"]
async fn books_of_the_stream_match_rest() {
    let minutes = std::env::var("KUCOIN_BOOK_MINUTES")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(2);
    let small_spot = name("KUCOIN_SMALL_SPOT", "TRAC-USDT");
    let small_swap = name("KUCOIN_SMALL_SWAP", "SXTUSDTM");
    let (a, b, c, d) = tokio::join!(
        follow(MarketType::Spot, "BTC-USDT", minutes),
        follow(MarketType::Spot, small_spot, minutes),
        follow(MarketType::Swap, "XBTUSDTM", minutes),
        follow(MarketType::Swap, small_swap, minutes),
    );
    let failures = [a, b, c, d].concat();
    assert!(failures.is_empty(), "{failures:#?}");
}
