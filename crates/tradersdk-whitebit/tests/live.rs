//! Asks the real exchange for public data:
//! `cargo test -p tradersdk-whitebit --test live -- --ignored --nocapture`

use tradersdk_core::exchange::*;
use tradersdk_testkit::live::check_public;
use tradersdk_whitebit::WhitebitTrader;

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn public_data() {
    for (market, symbol) in [
        (MarketType::Spot, "BTC/USDT"),
        (MarketType::Swap, "BTC/USDT:USDT"),
    ] {
        let trader = WhitebitTrader::with_config(ExchangeConfig::new(market)).unwrap();
        println!("{}\n", check_public(&trader, symbol).await);
    }
}
