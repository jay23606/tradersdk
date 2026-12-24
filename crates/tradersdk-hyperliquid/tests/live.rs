//! Reads public data of the real Hyperliquid, without a key:
//! `cargo test -p tradersdk-hyperliquid --test live -- --ignored --nocapture`

use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_hyperliquid::HyperliquidTrader;
use tradersdk_testkit::live::check_public;

async fn read(market: MarketType, symbol: &str) {
    let trader = HyperliquidTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    read(MarketType::Spot, "HYPE/USDC").await;
    read(MarketType::Spot, "PURR/USDC").await;
    read(MarketType::Swap, "BTC/USDC:USDC").await;
    read(MarketType::Swap, "kPEPE/USDC:USDC").await;
}
