//! Public data of the real bitFlyer.

use tradersdk_bitflyer::BitflyerTrader;
use tradersdk_core::exchange::{ExchangeConfig, MarketType};

#[tokio::test]
#[ignore = "reads the real exchange"]
async fn public_data() {
    for (market, symbol) in [
        (MarketType::Spot, "BTC/JPY"),
        (MarketType::Spot, "XLM/JPY"),
        (MarketType::Swap, "BTC/JPY:JPY"),
    ] {
        let trader = BitflyerTrader::with_config(ExchangeConfig::new(market)).unwrap();
        tradersdk_testkit::live::check_public(&trader, symbol).await;
    }
}
