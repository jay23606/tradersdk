//! Every market stream made by name, against the real exchanges. Public data only:
//! `cargo test -p tradersdk-providers --features full --test live_streams -- --ignored --nocapture`.

use std::time::Duration;

use tradersdk_core::exchange::ExchangeConfig;
use tradersdk_core::models::{
    BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription, MarketType,
};
use tradersdk_providers::{
    create_exchange, create_market_stream, supported_exchanges, tradersdk_core,
};

/// Exchanges that have no contracts.
const SPOT_ONLY: [&str; 2] = ["upbit", "bithumb"];
const WAIT: Duration = Duration::from_secs(60);

/// The best prices of the first book.
async fn first_book(name: &str, market: MarketType) -> Result<String, String> {
    let config = ExchangeConfig::new(market);
    let exchange = create_exchange(name, config.clone()).map_err(|error| error.to_string())?;
    let stream = create_market_stream(name, config).map_err(|error| error.to_string())?;
    let book = exchange.instruments().await.map_err(|e| e.to_string())?;
    let wanted: &[&str] = match market {
        MarketType::Spot => &["BTC/USDT", "BTC/USD", "BTC/KRW", "BTC/JPY", "UBTC/USDC"],
        MarketType::Swap => &[
            "BTC/USDT:USDT",
            "BTC/USD:USD",
            "BTC/USDC:USDC",
            "BTC/GUSD:GUSD",
            "BTC/USD:BTC",
            "BTC/JPY:JPY",
        ],
    };
    let instrument = wanted
        .iter()
        .find_map(|symbol| book.find(exchange.name(), symbol).ok())
        .ok_or("no market of bitcoin")?;
    let subscription = MarketDataSubscription {
        symbols: vec![instrument.native.clone()],
        trades: false,
        book: true,
        book_depth: None,
    };
    let subscribed = stream.subscribe(subscription, 1024).await;
    let (mut events, task) = subscribed.map_err(|error| format!("{error:#}"))?;
    let read = async {
        while let Some(event) = events.recv().await {
            match event {
                MarketDataEvent::Book(update) if update.kind == BookUpdateKind::Snapshot => {
                    let mut book = LocalBook::new();
                    book.apply(&update).map_err(|error| error.to_string())?;
                    let (bid, ask) = (book.best_bid(), book.best_ask());
                    let sound = matches!((bid, ask), (Some(bid), Some(ask)) if bid < ask);
                    let text = format!("{} {bid:?} {ask:?}", update.symbol);
                    return if sound { Ok(text) } else { Err(text) };
                }
                _ => {}
            }
        }
        Err("the stream ended".to_owned())
    };
    let answer = tokio::time::timeout(WAIT, read).await;
    task.abort();
    answer.unwrap_or_else(|_| Err("no book in time".to_owned()))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "reads public data of the real exchanges"]
async fn every_exchange_sends_a_book() {
    let mut tasks = Vec::new();
    for name in supported_exchanges() {
        for market in [MarketType::Spot, MarketType::Swap] {
            if market == MarketType::Spot || !SPOT_ONLY.contains(&name) {
                let task = tokio::spawn(async move { first_book(name, market).await });
                tasks.push((name, market, task));
            }
        }
    }
    let mut failed = Vec::new();
    for (name, market, task) in tasks {
        let answer = task.await.unwrap();
        println!("{name} {market}: {answer:?}");
        if answer.is_err() {
            failed.push(format!("{name} {market}"));
        }
    }
    assert!(failed.is_empty(), "{failed:?}");
}
