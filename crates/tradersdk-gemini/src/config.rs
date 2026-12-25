//! Addresses of Gemini.

/// Name of the exchange in errors and events.
pub(crate) const NAME: &str = "gemini";

pub(crate) const HTTP: &str = "https://api.gemini.com";
pub(crate) const HTTP_TEST: &str = "https://api.sandbox.gemini.com";

/// Public streams, the private stream and orders share this address.
pub(crate) const WS: &str = "wss://ws.gemini.com";
pub(crate) const WS_TEST: &str = "wss://ws.sandbox.gemini.com";

/// The address of the WebSocket.
pub(crate) fn ws(testnet: bool) -> &'static str {
    match testnet {
        false => WS,
        true => WS_TEST,
    }
}
