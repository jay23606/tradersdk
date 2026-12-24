//! Addresses and names that do not change.

use tradersdk_core::exchange::MarketType;

pub(crate) const NAME: &str = "bitget";

/// Demo trading lives on the same host, a header tells the two apart.
pub(crate) const HTTP: &str = "https://api.bitget.com";

/// What a request to demo trading carries.
pub(crate) const DEMO_HEADER: (&str, &str) = ("paptrading", "1");

/// Demo trading has its own WebSocket host.
const PRIVATE_WS: (&str, &str) = (
    "wss://ws.bitget.com/v2/ws/private",
    "wss://wspap.bitget.com/v2/ws/private",
);
const PUBLIC_WS: (&str, &str) = (
    "wss://ws.bitget.com/v2/ws/public",
    "wss://wspap.bitget.com/v2/ws/public",
);

/// Bitget closes a connection that sent no "ping" for two minutes.
pub(crate) const PING: &str = "ping";
pub(crate) const PONG: &str = "pong";

/// Product types of the perpetuals. The coin-margined type of this API has no
/// contracts.
pub(crate) const PRODUCTS: [&str; 2] = ["USDT-FUTURES", "USDC-FUTURES"];

/// Addresses of the private stream: live and demo.
pub(crate) fn private_ws() -> (&'static str, &'static str) {
    PRIVATE_WS
}

pub(crate) fn public_ws(testnet: bool) -> &'static str {
    if testnet {
        PUBLIC_WS.1
    } else {
        PUBLIC_WS.0
    }
}

/// The product type of a contract settled in `settle`.
pub(crate) fn product(settle: &str) -> &'static str {
    match settle {
        "USDC" => PRODUCTS[1],
        _ => PRODUCTS[0],
    }
}

/// The coin that the contracts of a product type are settled in.
pub(crate) fn coin(product: &str) -> &'static str {
    match product {
        "USDC-FUTURES" => "USDC",
        _ => "USDT",
    }
}

/// The market as subscriptions name it.
pub(crate) fn inst_type(market: MarketType, settle: Option<&str>) -> &'static str {
    match market {
        MarketType::Spot => "SPOT",
        MarketType::Swap => product(settle.unwrap_or("USDT")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_trading_has_web_socket_hosts_of_its_own() {
        assert_eq!(
            private_ws(),
            (
                "wss://ws.bitget.com/v2/ws/private",
                "wss://wspap.bitget.com/v2/ws/private"
            )
        );
        assert_eq!(public_ws(true), "wss://wspap.bitget.com/v2/ws/public");
    }
}
