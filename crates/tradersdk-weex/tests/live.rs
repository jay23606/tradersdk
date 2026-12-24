//! Reads public data of the real WEEX, without a key:
//! `cargo test -p tradersdk-weex --test live -- --ignored --nocapture`

use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_testkit::live::check_public;
use tradersdk_weex::WeexTrader;

async fn read(market: MarketType, symbol: &str) {
    let trader = WeexTrader::with_config(ExchangeConfig::new(market)).unwrap();
    println!("{}\n", check_public(&trader, symbol).await);
}

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data_is_readable() {
    read(MarketType::Spot, "BTC/USDT").await;
    read(MarketType::Swap, "BTC/USDT:USDT").await;
}
