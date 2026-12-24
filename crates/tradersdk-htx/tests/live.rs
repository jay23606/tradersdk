//! Reads public data of the real HTX, without a key:
//! `cargo test -p tradersdk-htx --test live -- --ignored --nocapture`
//!
//! The order books are followed for ten minutes; `HTX_BOOK_SECONDS` changes
//! that.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use tokio::time::Instant;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_htx::{HtxTrader, MarketStreamService};
use tradersdk_testkit::live::check_public;

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    for (market, symbol) in [
        (MarketType::Spot, "BTC/USDT"),
        (MarketType::Swap, "BTC/USDT:USDT"),
        (MarketType::Swap, "BTC/USD:BTC"),
    ] {
        let trader = HtxTrader::with_config(ExchangeConfig::new(market)).unwrap();
        println!("{}\n", check_public(&trader, symbol).await);
    }
}

/// The levels compared between two streams of one book.
const DEPTH: usize = 20;

type Levels = Vec<(f64, f64)>;

fn levels(book: &LocalBook) -> (Levels, Levels) {
    let (bids, asks) = book.top(DEPTH);
    let pairs = |side: Vec<tradersdk_core::models::OrderbookLevel>| {
        side.iter()
            .map(|level| (level.price, level.quantity))
            .collect()
    };
    (pairs(bids), pairs(asks))
}

/// How long a state of a contract book is kept to be compared with.
const WINDOW: Duration = Duration::from_secs(15);

/// A contract server numbers its books its own way, and its states are not the
/// ones of another server, so two books cannot be matched state by state. What
/// they must agree on: a price the other one shows was here within the window,
/// and a level that stayed here all that time is shown by the other one. A lost
/// change or removal breaks one of the two.
fn apart(
    states: &[&(Levels, Levels)],
    side: impl Fn(&(Levels, Levels)) -> &Levels,
    theirs: &Levels,
    at_least_as_good: fn(f64, f64) -> bool,
) -> Option<String> {
    let (&(worst, _), &(last, _)) = (theirs.last()?, theirs.get(theirs.len() * 3 / 4)?);
    for level in theirs {
        // By price only: a quantity may live shorter than one server's batch.
        let here = states
            .iter()
            .any(|state| side(state).iter().any(|ours| ours.0 == level.0));
        if !here && at_least_as_good(level.0, last) {
            return Some(format!("{level:?} was never here"));
        }
    }
    side(states[0])
        .iter()
        .filter(|level| at_least_as_good(level.0, worst))
        .filter(|level| states.iter().all(|state| side(state).contains(level)))
        .find(|level| !theirs.contains(level))
        .map(|level| format!("{level:?} is only here"))
}

#[derive(Default)]
struct Seen {
    updates: u64,
    trades: u64,
    matched: u64,
    not_comparable: u64,
    problems: Vec<String>,
}

async fn subscribe(
    market: MarketType,
    symbol: &str,
    trades: bool,
) -> Option<(
    tokio::sync::mpsc::Receiver<MarketDataEvent>,
    tokio::task::JoinHandle<()>,
)> {
    let subscription = MarketDataSubscription {
        symbols: vec![symbol.into()],
        trades,
        book: true,
        book_depth: Some(150),
    };
    MarketStreamService::new(false, market)
        .subscribe(subscription, 10_000)
        .await
        .map_err(|error| println!("{symbol}: no stream: {error}"))
        .ok()
}

/// The first snapshot of a stream of its own, with the number it is of.
async fn fresh(market: MarketType, symbol: String) -> Option<BookUpdate> {
    // A list of instruments that did not come in time skips one comparison.
    let (mut events, handle) = subscribe(market, &symbol, false).await?;
    let first = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(event) = events.recv().await {
            if let MarketDataEvent::Book(update) = event {
                if update.kind == BookUpdateKind::Snapshot {
                    return Some(update);
                }
            }
        }
        None
    })
    .await;
    handle.abort();
    first.ok().flatten()
}

async fn follow(market: MarketType, symbol: &str, run: Duration) -> Seen {
    let (mut events, handle) = subscribe(market, symbol, true).await.expect("a stream");
    let mut seen = Seen::default();
    let mut book = LocalBook::new();
    let mut past: BTreeMap<u64, (Levels, Levels)> = BTreeMap::new();
    let mut recent: VecDeque<(Instant, (Levels, Levels))> = VecDeque::new();
    let end = Instant::now() + run;
    let mut check_at = Instant::now() + Duration::from_secs(5);
    let mut asked: Option<tokio::task::JoinHandle<Option<BookUpdate>>> = None;
    let mut waiting: Option<(BookUpdate, Instant)> = None;
    while let Ok(event) = tokio::time::timeout_at(end, events.recv()).await {
        match event {
            None => {
                seen.problems.push("the stream ended".into());
                break;
            }
            Some(MarketDataEvent::Trade(_)) => seen.trades += 1,
            Some(MarketDataEvent::Gap { expected, got, .. }) => {
                seen.problems.push(format!("gap: {expected:?} {got:?}"));
                book.clear();
            }
            Some(MarketDataEvent::Reconnected { .. }) => {
                seen.problems.push(format!(
                    "reconnected after {:?}",
                    run - (end - Instant::now())
                ));
                book.clear();
            }
            Some(MarketDataEvent::Book(update)) => {
                seen.updates += 1;
                if let Err(error) = book.apply(&update) {
                    seen.problems.push(format!("refused: {error}"));
                    book.clear();
                } else if let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) {
                    if bid >= ask {
                        seen.problems.push(format!("crossed: {bid} {ask}"));
                    }
                    past.insert(update.last_seq.unwrap(), levels(&book));
                    recent.push_back((Instant::now(), levels(&book)));
                    while recent.front().is_some_and(|(at, _)| at.elapsed() > WINDOW) {
                        recent.pop_front();
                    }
                    while past.len() > 20_000 {
                        past.pop_first();
                    }
                }
            }
        }
        if asked.is_none() && waiting.is_none() && Instant::now() >= check_at {
            asked = Some(tokio::spawn(fresh(market, symbol.to_owned())));
        }
        if asked.as_ref().is_some_and(|task| task.is_finished()) {
            waiting = asked
                .take()
                .unwrap()
                .await
                .unwrap()
                .map(|other| (other, Instant::now() + Duration::from_secs(5)));
            if waiting.is_none() {
                seen.not_comparable += 1;
                check_at = Instant::now() + Duration::from_secs(30);
            }
        }
        // Either way this stream gets a moment to come as far as the other one.
        if waiting
            .as_ref()
            .is_some_and(|(_, at)| Instant::now() >= *at)
        {
            let (other, _) = waiting.take().unwrap();
            let number = other.last_seq.unwrap();
            let mut theirs = LocalBook::new();
            theirs.apply(&other).unwrap();
            let theirs = levels(&theirs);
            let found = match market {
                MarketType::Spot => past.get(&number).map(|ours| match *ours == theirs {
                    true => None,
                    false => Some(format!("{ours:?} and {theirs:?}")),
                }),
                MarketType::Swap => (!recent.is_empty()).then(|| {
                    let states: Vec<&(Levels, Levels)> =
                        recent.iter().map(|(_, state)| state).collect();
                    let bids = apart(&states, |state| &state.0, &theirs.0, |a, b| a >= b);
                    let asks = apart(&states, |state| &state.1, &theirs.1, |a, b| a <= b);
                    bids.or(asks)
                }),
            };
            match found {
                Some(None) => seen.matched += 1,
                Some(Some(difference)) => seen
                    .problems
                    .push(format!("differs at {number}: {difference}")),
                None => seen.not_comparable += 1,
            }
            check_at = Instant::now() + Duration::from_secs(30);
        }
    }
    handle.abort();
    seen
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "asks the real exchange for ten minutes"]
async fn order_books_stay_whole() {
    let seconds = std::env::var("HTX_BOOK_SECONDS")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(600);
    let run = Duration::from_secs(seconds);
    let mut books = tokio::task::JoinSet::new();
    for (market, symbol) in [
        (MarketType::Spot, "BTC/USDT"),
        (MarketType::Spot, "ALGO/USDT"),
        (MarketType::Swap, "BTC/USDT:USDT"),
        (MarketType::Swap, "ALGO/USDT:USDT"),
        (MarketType::Swap, "BTC/USD:BTC"),
        (MarketType::Swap, "TRX/USD:TRX"),
    ] {
        books.spawn(async move { (symbol, follow(market, symbol, run).await) });
    }
    let mut failed = Vec::new();
    while let Some(done) = books.join_next().await {
        let (symbol, seen) = done.unwrap();
        println!(
            "{symbol}: {} book updates, {} trades, {} checks equal, {} not comparable, \
             {} problems",
            seen.updates,
            seen.trades,
            seen.matched,
            seen.not_comparable,
            seen.problems.len()
        );
        for problem in seen.problems.iter().take(10) {
            println!("  {problem}");
        }
        if !seen.problems.is_empty() || seen.updates < 2 || seen.matched == 0 {
            failed.push(symbol);
        }
    }
    assert!(failed.is_empty(), "{failed:?}");
}
