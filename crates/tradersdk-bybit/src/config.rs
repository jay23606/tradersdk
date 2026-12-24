//! Addresses of Bybit.

use tradersdk_core::exchange::MarketType;

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "bybit";

pub(crate) const HTTP: &str = "https://api.bybit.com";
pub(crate) const HTTP_TEST: &str = "https://api-testnet.bybit.com";

pub(crate) const PRIVATE_WS: &str = "wss://stream.bybit.com/v5/private";
pub(crate) const PRIVATE_WS_TEST: &str = "wss://stream-testnet.bybit.com/v5/private";

/// Orders are made, changed and cancelled here.
pub(crate) const TRADE_WS: &str = "wss://stream.bybit.com/v5/trade";
pub(crate) const TRADE_WS_TEST: &str = "wss://stream-testnet.bybit.com/v5/trade";

/// Text that keeps a stream open.
pub(crate) const PING: &str = r#"{"op":"ping"}"#;

/// The public stream of a market.
pub(crate) fn public_ws(market: MarketType, testnet: bool) -> &'static str {
    match (market, testnet) {
        (MarketType::Swap, false) => "wss://stream.bybit.com/v5/public/linear",
        (MarketType::Swap, true) => "wss://stream-testnet.bybit.com/v5/public/linear",
        (MarketType::Spot, false) => "wss://stream.bybit.com/v5/public/spot",
        (MarketType::Spot, true) => "wss://stream-testnet.bybit.com/v5/public/spot",
    }
}
