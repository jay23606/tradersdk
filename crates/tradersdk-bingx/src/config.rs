use tradersdk_core::exchange::MarketType;

pub(crate) const NAME: &str = "bingx";

pub(crate) const HTTP: &str = "https://open-api.bingx.com";
/// Simulated trading (VST). Only the USDT-margined contracts are served there.
pub(crate) const HTTP_TEST: &str = "https://open-api-vst.bingx.com";

pub(crate) const SWAP_WS: &str = "wss://open-api-swap.bingx.com/swap-market";
pub(crate) const SWAP_WS_TEST: &str = "wss://vst-open-api-ws.bingx.com/swap-market";
pub(crate) const SPOT_WS: &str = "wss://open-api-ws.bingx.com/market";
/// Coin-margined contracts have their own stream host and no documented demo one.
pub(crate) const COIN_WS: &str = "wss://open-api-cswap-ws.bingx.com/market";

pub(crate) fn public_ws(market: MarketType, testnet: bool) -> &'static str {
    match (market, testnet) {
        (MarketType::Swap, false) => SWAP_WS,
        (MarketType::Swap, true) => SWAP_WS_TEST,
        (MarketType::Spot, _) => SPOT_WS,
    }
}
