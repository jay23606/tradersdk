//! Reads public data of the real Bitget, without a key:
//! `cargo test -p tradersdk-bitget --test live -- --ignored --nocapture`

use tradersdk_bitget::BitgetTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_testkit::live::check_public;

async fn read(market: MarketType, symbol: &str) {
    let trader = BitgetTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    read(MarketType::Spot, "BTC/USDT").await;
    read(MarketType::Swap, "BTC/USDT:USDT").await;
    read(MarketType::Swap, "BTC/USDC:USDC").await;
}
