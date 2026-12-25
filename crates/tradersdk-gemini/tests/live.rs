//! The public data of the real exchange. No credentials, no orders.
//!
//! `cargo test -p tradersdk-gemini --test live -- --ignored --nocapture`

use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_gemini::GeminiTrader;
use tradersdk_testkit::live::check_public;

async fn check(market: MarketType, symbols: &[&str]) {
    let trader = GeminiTrader::with_config(ExchangeConfig::new(market)).unwrap();
    for symbol in symbols {
        println!("{}\n", check_public(&trader, symbol).await);
    }
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn spot() {
    check(MarketType::Spot, &["BTC/USD", "PEPE/USD"]).await;
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn contracts() {
    check(MarketType::Swap, &["BTC/GUSD:GUSD", "SOL/GUSD:GUSD"]).await;
}
