//! Run with:
//! `cargo run -p tradersdk-binance --example binance_market_stream -- binance spot BTCUSDT`

use std::{collections::HashMap, env, time::Duration};

use anyhow::{bail, Result};
use tradersdk_binance::MarketStreamService;
use tradersdk_core::{
    models::{now_ns, LocalBook, MarketDataEvent, MarketDataSubscription, MarketType},
    MarketDataStream,
};

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1).collect::<Vec<_>>();
    if args.len() < 3 {
        bail!("usage: binance_market_stream <binance> <spot|swap> <SYMBOL...>");
    }
    let exchange = args.remove(0);
    if !exchange.eq_ignore_ascii_case("binance") {
        bail!("this example streams Binance; got exchange {exchange:?}");
    }
    let market_type = parse_market_type(&args.remove(0))?;
    let subscription = MarketDataSubscription {
        symbols: args,
        trades: true,
        book: true,
        book_depth: None,
    };

    let service = MarketStreamService::new(false, market_type);
    let (mut events, handle) = service.subscribe(subscription, 4_096).await?;
    let mut books = HashMap::<String, LocalBook>::new();
    let mut trades = 0_u64;
    let mut book_messages = 0_u64;
    let mut gaps = 0_u64;
    let mut summary = tokio::time::interval(Duration::from_secs(5));
    summary.tick().await;

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = summary.tick() => {
                let books = books
                    .iter()
                    .map(|(symbol, book)| serde_json::json!({
                        "symbol": symbol,
                        "best_bid": book.best_bid(),
                        "best_ask": book.best_ask(),
                    }))
                    .collect::<Vec<_>>();
                println!("{}", serde_json::json!({
                    "type": "summary",
                    "exchange": "binance",
                    "ts_local_ns": now_ns(),
                    "window_secs": 5,
                    "trades_per_sec": trades as f64 / 5.0,
                    "book_messages_per_sec": book_messages as f64 / 5.0,
                    "gaps": gaps,
                    "books": books,
                }));
                trades = 0;
                book_messages = 0;
            }
            event = events.recv() => {
                let Some(event) = event else { break; };
                println!("{}", serde_json::to_string(&event)?);
                match event {
                    MarketDataEvent::Trade(_) => trades += 1,
                    MarketDataEvent::Book(update) => {
                        book_messages += 1;
                        if let Err(error) = books.entry(update.symbol.clone()).or_default().apply(&update) {
                            eprintln!("local book apply error for {}: {error}", update.symbol);
                        }
                    }
                    MarketDataEvent::Gap { symbol, .. } => {
                        gaps += 1;
                        if let Some(book) = books.get_mut(&symbol) {
                            book.clear();
                        }
                    }
                    MarketDataEvent::Reconnected { .. } => {}
                }
            }
        }
    }

    drop(events);
    handle.abort();
    let _ = handle.await;
    Ok(())
}

fn parse_market_type(value: &str) -> Result<MarketType> {
    match value.to_ascii_lowercase().as_str() {
        "spot" => Ok(MarketType::Spot),
        "swap" => Ok(MarketType::Swap),
        _ => bail!("market type must be spot or swap, got {value:?}"),
    }
}
