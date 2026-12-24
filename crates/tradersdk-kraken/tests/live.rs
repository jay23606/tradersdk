//! The public calls against the real exchange. No keys, no orders.

use tradersdk_core::exchange::*;
use tradersdk_kraken::KrakenTrader;

#[tokio::test]
#[ignore = "asks the real exchange"]
async fn live_public_data() {
    for (market, symbol) in [
        (MarketType::Spot, "BTC/USD"),
        (MarketType::Spot, "DOGE/USD"),
        (MarketType::Swap, "BTC/USD"),
        (MarketType::Swap, "DOGE/USD"),
    ] {
        let trader = KrakenTrader::with_config(ExchangeConfig::new(market)).unwrap();
        println!("== {market:?} {symbol}");
        println!(
            "{}",
            tradersdk_testkit::live::check_public(&trader, symbol).await
        );
    }
}
