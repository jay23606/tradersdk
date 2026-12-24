//! Every adapter is reachable through the facade as `tradersdk::exchanges::<name>`.

#[cfg(all(feature = "binance", feature = "bybit", feature = "gate"))]
#[test]
fn public_streams_are_reachable_through_the_facade() {
    use std::any::type_name;
    use tradersdk::exchanges::{binance, bybit, gate};

    for (name, exchange) in [
        (type_name::<binance::MarketStreamService>(), "binance"),
        (type_name::<bybit::MarketStreamService>(), "bybit"),
        (type_name::<gate::MarketStreamService>(), "gate"),
    ] {
        assert!(name.contains(exchange), "{name} is not from {exchange}");
    }
}

/// Fails to compile when an adapter is missing from the facade.
#[cfg(feature = "full")]
#[test]
fn every_exchange_has_a_module() {
    #[allow(unused_imports)]
    use tradersdk::exchanges::{
        binance, bingx, bitfinex, bitget, bitmart, bybit, deribit, gate, htx, hyperliquid, kraken,
        kucoin, lbank, mexc, okx, ourbit, phemex, weex, xt,
    };
}
