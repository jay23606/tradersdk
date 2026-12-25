//! The public data of the real exchange. No credentials, no orders.
//!
//! `cargo test -p tradersdk-gemini --test live -- --ignored --nocapture`

use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_gemini::GeminiTrader;
use tradersdk_testkit::live::{check_public_within, Limits};

async fn check(market: MarketType, symbols: &[&str], limits: Limits) {
    let trader = GeminiTrader::with_config(ExchangeConfig::new(market)).unwrap();
    for symbol in symbols {
        println!("{}\n", check_public_within(&trader, symbol, &limits).await);
    }
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn spot() {
    check(MarketType::Spot, &["BTC/USD", "SOL/USD"], Limits::default()).await;
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn contracts() {
    // Hours can go by without a trade.
    check(
        MarketType::Swap,
        &["BTC/GUSD:GUSD", "ETH/GUSD:GUSD"],
        Limits::quiet(),
    )
    .await;
}
