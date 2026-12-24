//! Orders over the WebSocket.

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::ws::WsConnection;

use crate::account::sign_in;
use crate::config::{INVERSE_TRADE_WS, LINEAR_TRADE_WS, NAME, SPOT_TRADE_WS};

/// Where an instrument trades. The three have APIs of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Venue {
    Spot,
    /// USDT-margined perpetuals.
    Linear,
    /// Coin-margined perpetuals.
    Inverse,
}

impl Venue {
    pub fn of(instrument: &Instrument) -> Self {
        match (instrument.market_type, instrument.kind) {
            (MarketType::Spot, _) => Self::Spot,
            (_, InstrumentKind::Inverse) => Self::Inverse,
            _ => Self::Linear,
        }
    }
}

/// An order connection of an account.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
    pub venue: Venue,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let host = match self.venue {
            Venue::Spot => SPOT_TRADE_WS,
            Venue::Linear => LINEAR_TRADE_WS,
            Venue::Inverse => INVERSE_TRADE_WS,
        };
        sign_in(&self.config, host, self.venue).await
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(message) = serde_json::from_str::<Value>(text) else {
            return Incoming::Other;
        };
        if let Some(pong) = pong(self.venue, &message) {
            return Incoming::Ping(pong);
        }
        if message["op"] == "close" {
            return Incoming::Leaving { refused: None };
        }
        match message["cid"].as_str() {
            Some(id) => Incoming::Answer(id.to_owned()),
            None => Incoming::Other,
        }
    }
}

/// The answer to a ping of HTX, when the message is one.
pub(crate) fn pong(venue: Venue, message: &Value) -> Option<String> {
    // The sockets of public data write it the shortest way.
    if let Some(time) = message.get("ping") {
        return Some(json!({ "pong": time }).to_string());
    }
    match venue {
        Venue::Spot if message["action"] == "ping" => {
            Some(json!({ "action": "pong", "data": { "ts": message["data"]["ts"] } }).to_string())
        }
        // The time is sent back as it came, text or number.
        Venue::Linear | Venue::Inverse if message["op"] == "ping" => {
            Some(json!({ "op": "pong", "ts": message["ts"] }).to_string())
        }
        _ => None,
    }
}

/// The message for a request with this body.
pub(crate) fn request(venue: Venue, id: &str, action: &str, body: &Value) -> String {
    match venue {
        Venue::Spot => json!({ "cid": id, "ch": action, "params": body }),
        Venue::Linear | Venue::Inverse => json!({ "op": action, "cid": id, "data": body }),
    }
    .to_string()
}

/// Read an answer. It says whether it was done the way the HTTP API does.
pub(crate) fn decode<T: DeserializeOwned>(text: &str) -> ExchangeResult<T> {
    let unreadable = |error: serde_json::Error| {
        ExchangeError::invalid_response(NAME, format!("order connection: {error}"))
    };
    let body: Value = serde_json::from_str(text).map_err(unreadable)?;
    crate::api::check(&body)?;
    serde_json::from_value(body).map_err(unreadable)
}
