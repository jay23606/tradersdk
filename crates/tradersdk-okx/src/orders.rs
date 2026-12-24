//! Orders over the WebSocket.

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::Reply;
use tradersdk_core::ws::WsConnection;

use crate::account::{sign_in, RECONNECT_NOTICE};
use crate::api;
use crate::config::{NAME, PRIVATE_WS, PRIVATE_WS_DEMO};
use crate::held::{self, Held};

/// The order connection of an account. It also tells the open positions,
/// because an order that closes one has to name its margin mode.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
    pub held: Held,
}

#[derive(Deserialize)]
struct Head {
    #[serde(default)]
    id: String,
    event: Option<String>,
    #[serde(default)]
    code: String,
    arg: Option<Channel>,
}

#[derive(Deserialize)]
struct Channel {
    #[serde(default)]
    channel: String,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let host = self
            .config
            .choose(NAME, PRIVATE_WS, Some(PRIVATE_WS_DEMO))?;
        // What the last connection said is out of date.
        self.held.forget();
        let mut socket = sign_in(&self.config, host).await?;
        if self.config.market_type == MarketType::Swap {
            // Orders do not wait for the answer: without the channel the
            // positions are read before an order that closes one.
            socket.send(held::subscribe().to_string()).await?;
        }
        Ok(socket)
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(head) = serde_json::from_str::<Head>(text) else {
            // The pong is not JSON.
            return Incoming::Other;
        };
        match head.event.as_deref() {
            Some("notice") if head.code == RECONNECT_NOTICE => {
                return Incoming::Leaving { refused: None };
            }
            // Too many connections of the account have the channel. OKX ends the
            // newest subscription, sometimes an older one.
            Some("channel-conn-count-error" | "unsubscribe") => self.held.forget(),
            None if head.arg.is_some_and(|arg| arg.channel == held::CHANNEL) => {
                self.held.update(text);
            }
            _ => {}
        }
        // An error event with an id answers that request. One without an id
        // names no order: the order waits until the core gives up on it, and
        // its outcome stays unknown.
        match head.id.is_empty() {
            true => Incoming::Other,
            false => Incoming::Answer(head.id),
        }
    }
}

/// The message for a request with the body of the HTTP API. The socket names
/// the instrument by its number.
pub(crate) fn request(id: &str, op: &str, instrument: u64, body: &Value) -> String {
    let mut order = body.clone();
    if let Some(fields) = order.as_object_mut() {
        fields.remove("instId");
        fields.insert("instIdCode".into(), json!(instrument));
    }
    json!({"id": id, "op": op, "args": [order]}).to_string()
}

/// Read an answer. Its envelope and codes are those of the HTTP API at `path`.
pub(crate) fn decode<T: DeserializeOwned>(text: &str, path: &str) -> ExchangeResult<T> {
    let reply = Reply::new(NAME, 200, text);
    let row = api::first(api::decode(&reply, path, true)?, path)?;
    // The code of the message alone says nothing about the order.
    if row["sCode"] != "0" {
        let message = format!("{path}: an answer without the code of the order");
        return Err(ExchangeError::invalid_response(NAME, message));
    }
    api::read(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::login;

    const PATH: &str = "/api/v5/trade/order";

    /// The expected value was made with
    /// `printf 1538054050GET/users/self/verify |
    /// openssl dgst -sha256 -hmac testsecret -binary | base64`.
    #[test]
    fn the_sign_in_is_signed_as_documented() {
        let message = login("key", "phrase", "testsecret", 1_538_054_050);
        assert_eq!(
            message,
            json!({"op": "login", "args": [{
                "apiKey": "key",
                "passphrase": "phrase",
                "timestamp": "1538054050",
                "sign": "VyJvLYKdt5mmtB09t5AQMDyaVn4SuI91Bma+IPsDhG8=",
            }]})
        );
    }

    #[test]
    fn a_request_names_the_instrument_by_its_number() {
        let body = json!({"instId": "BTC-USDT", "ordId": "7"});
        let message: Value =
            serde_json::from_str(&request("a1", "cancel-order", 10459, &body)).unwrap();
        assert_eq!(
            message,
            json!({"id": "a1", "op": "cancel-order", "args": [{"instIdCode": 10459, "ordId": "7"}]})
        );
    }

    #[test]
    fn messages_are_told_apart() {
        let protocol = Protocol {
            config: ExchangeConfig::new(MarketType::Spot),
            held: Held::default(),
        };
        for (text, expected) in [
            ("pong", Incoming::Other),
            (
                r#"{"id":"a1","op":"order","code":"0","data":[]}"#,
                Incoming::Answer("a1".into()),
            ),
            (
                r#"{"id":"a1","event":"error","code":"60012","msg":"Invalid request"}"#,
                Incoming::Answer("a1".into()),
            ),
            (
                r#"{"event":"error","code":"60012","msg":"Invalid request"}"#,
                Incoming::Other,
            ),
            (
                r#"{"event":"notice","code":"64008","msg":"upgrade"}"#,
                Incoming::Leaving { refused: None },
            ),
            (
                r#"{"event":"notice","code":"64010","msg":"port 8443"}"#,
                Incoming::Other,
            ),
        ] {
            assert_eq!(protocol.read(text), expected, "{text}");
        }
    }

    #[test]
    fn success_needs_both_codes() {
        let answer = |code: &str, row: Value| {
            let text = json!({"id": "a1", "code": code, "msg": "", "data": [row]}).to_string();
            decode::<Value>(&text, PATH).map_err(|error| error.kind())
        };
        assert!(answer("0", json!({"ordId": "7", "sCode": "0"})).is_ok());
        for (code, row, kind) in [
            ("0", json!({"sCode": "51008"}), ErrorKind::InsufficientFunds),
            ("1", json!({"sCode": "51400"}), ErrorKind::OrderNotFound),
            ("1", json!({"sCode": "50011"}), ErrorKind::RateLimited),
            ("1", json!({"sCode": "0"}), ErrorKind::Exchange),
            ("0", json!({"ordId": "7"}), ErrorKind::InvalidResponse),
        ] {
            assert_eq!(answer(code, row).unwrap_err(), kind, "{code}");
        }
    }

    #[test]
    fn a_message_refused_as_a_whole_has_the_kind_of_its_code() {
        for (code, kind) in [
            ("60014", ErrorKind::RateLimited),
            ("60013", ErrorKind::Exchange),
            ("64007", ErrorKind::Unavailable),
        ] {
            let text = json!({"id": "a1", "code": code, "msg": "no", "data": []}).to_string();
            let error = decode::<Value>(&text, PATH).unwrap_err();
            assert_eq!((error.kind(), error.code()), (kind, Some(code)));
        }
        let empty = r#"{"id":"a1","code":"0","msg":"","data":[]}"#;
        let error = decode::<Value>(empty, PATH).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
    }
}
