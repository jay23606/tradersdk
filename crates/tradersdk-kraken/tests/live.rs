//! The public calls against the real exchange. No keys, no orders.

use tradersdk_core::exchange::*;
use tradersdk_kraken::KrakenTrader;

/// A start from long before the first day finds the oldest data there is.
#[tokio::test]
#[ignore = "asks the real exchange"]
async fn live_history_from_before_the_listing() {
    let config = ExchangeConfig::new(MarketType::Swap);
    let trader = KrakenTrader::with_config(config).unwrap();
    let since = Some(1_483_228_800_000_000);
    for interval in [Interval::M1, Interval::H1, Interval::D1] {
        let candles = trader.candles("BTC/USD", interval, since, 2_500);
        let candles = candles.await.unwrap();
        println!("{interval:?} {} from {}", candles.len(), candles[0].open_us);
        assert!(candles.windows(2).all(|w| w[0].open_us < w[1].open_us));
    }
    for interval in [Interval::M5, Interval::H1, Interval::D1] {
        let rows = trader.open_interest_history("BTC/USD", interval, since, 2_500);
        let rows = rows.await.unwrap();
        println!("{interval:?} {} from {:?}", rows.len(), rows[0].ts_us);
        assert!(rows.windows(2).all(|w| w[0].ts_us < w[1].ts_us));
    }
}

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
