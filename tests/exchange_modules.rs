//! Every adapter is reachable through the facade as `tradersdk::exchanges::<name>`.

/// Compiles only when the types and the trait can be named without another crate.
#[cfg(all(feature = "binance", feature = "bybit", feature = "gate"))]
#[test]
fn public_streams_are_usable_through_the_facade() {
    use tradersdk::exchanges::{binance, bybit, gate};
    use tradersdk::MarketDataStream;

    fn is_a_stream<S: MarketDataStream>() {}
    is_a_stream::<binance::MarketStreamService>();
    is_a_stream::<bybit::MarketStreamService>();
    is_a_stream::<gate::MarketStreamService>();
}

/// Fails to compile when an adapter is missing from the facade.
#[cfg(feature = "full")]
#[test]
fn every_exchange_has_a_module() {
    #[allow(unused_imports)]
    use tradersdk::exchanges::{
        binance, bingx, bitfinex, bitflyer, bitget, bithumb, bybit, cryptocom, deribit, gate,
        gemini, htx, hyperliquid, kraken, kucoin, lbank, mexc, okx, ourbit, phemex, upbit, weex,
        whitebit, xt,
    };
}
