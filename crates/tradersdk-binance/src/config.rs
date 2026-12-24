//! Addresses of Binance.

use tradersdk_core::exchange::MarketType;

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "binance";

/// An address of the exchange and the one of its testnet.
#[derive(Clone, Copy)]
pub(crate) struct Host {
    pub live: &'static str,
    pub test: &'static str,
}

const fn host(live: &'static str, test: &'static str) -> Host {
    Host { live, test }
}

pub(crate) const fn http(market: MarketType) -> Host {
    match market {
        MarketType::Spot => host("https://api.binance.com", "https://testnet.binance.vision"),
        MarketType::Swap => host(
            "https://fapi.binance.com",
            "https://testnet.binancefuture.com",
        ),
    }
}

/// Where orders are made, changed and cancelled.
pub(crate) const fn orders_ws(market: MarketType) -> Host {
    match market {
        MarketType::Spot => SPOT_API,
        MarketType::Swap => host(
            "wss://ws-fapi.binance.com/ws-fapi/v1",
            "wss://testnet.binancefuture.com/ws-fapi/v1",
        ),
    }
}

/// Where the events of an account come from.
pub(crate) const fn account_ws(market: MarketType) -> Host {
    match market {
        MarketType::Spot => SPOT_API,
        MarketType::Swap => host(
            "wss://fstream.binance.com/private/ws",
            "wss://fstream.binancefuture.com/private/ws",
        ),
    }
}

/// Where trades come from.
pub(crate) const fn trades_ws(market: MarketType) -> Host {
    match market {
        MarketType::Spot => SPOT_STREAMS,
        MarketType::Swap => host(
            "wss://fstream.binance.com/market/stream",
            "wss://fstream.binancefuture.com/market/stream",
        ),
    }
}

/// Where changes of order books come from.
pub(crate) const fn books_ws(market: MarketType) -> Host {
    match market {
        MarketType::Spot => SPOT_STREAMS,
        MarketType::Swap => host(
            "wss://fstream.binance.com/public/stream",
            "wss://fstream.binancefuture.com/public/stream",
        ),
    }
}

const SPOT_API: Host = host(
    "wss://ws-api.binance.com:443/ws-api/v3",
    "wss://ws-api.testnet.binance.vision/ws-api/v3",
);

const SPOT_STREAMS: Host = host(
    "wss://stream.binance.com:9443/stream",
    "wss://stream.testnet.binance.vision/stream",
);
