//! Orders, and the reads they need, over the WebSocket as `post` requests.
//!
//! There is no sign-in: each action carries its signature.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Ping, WsConfig, WsConnection};

use crate::api::{accepted, refusal, Envelope};
use crate::config::{NAME, PING, WS, WS_TEST};

const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// Requests whose answers are still looked for.
const REMEMBERED: usize = 1024;

/// The last number given out, and which request of the core each one stands for.
type Numbered = (u64, VecDeque<(u64, String)>);

/// A request is numbered on this exchange, the core names it by text.
#[derive(Clone, Default)]
pub(crate) struct Posts(Arc<Mutex<Numbered>>);

impl Posts {
    /// The message that posts an action, numbered and remembered.
    pub fn request(&self, id: &str, kind: &str, payload: &str) -> String {
        let mut posts = self.0.lock().unwrap_or_else(|e| e.into_inner());
        posts.0 += 1;
        let number = posts.0;
        posts.1.push_back((number, id.to_owned()));
        if posts.1.len() > REMEMBERED {
            posts.1.pop_front();
        }
        format!(
            r#"{{"method":"post","id":{number},"request":{{"type":"{kind}","payload":{payload}}}}}"#
        )
    }

    fn name(&self, number: u64) -> Option<String> {
        let posts = self.0.lock().unwrap_or_else(|e| e.into_inner());
        posts
            .1
            .iter()
            .find(|(known, _)| *known == number)
            .map(|(_, id)| id.clone())
    }
}

/// The order connection of an account.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
    pub posts: Posts,
}

#[derive(Deserialize)]
struct Message {
    channel: String,
    #[serde(default)]
    data: Value,
}

/// The number of a request that the server could not read: it repeats the
/// request in the text of its error.
fn echoed_number(text: &str) -> Option<u64> {
    let (_, rest) = text.split_once("\"id\":")?;
    let digits: String = rest
        .trim_start()
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        self.config.require_credentials(NAME)?;
        let host = self.config.choose(NAME, WS, Some(WS_TEST))?;
        let settings = WsConfig::new(NAME, self.config.ws_url(host))
            .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
            .idle_timeout(SILENCE);
        WsConnection::connect(settings).await
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(message) = serde_json::from_str::<Message>(text) else {
            return Incoming::Other;
        };
        let number = match message.channel.as_str() {
            "post" => message.data["id"].as_u64(),
            "error" => message.data.as_str().and_then(echoed_number),
            _ => None,
        };
        match number.and_then(|number| self.posts.name(number)) {
            Some(id) => Incoming::Answer(id),
            None => Incoming::Other,
        }
    }
}

/// Read an answer to a posted read.
pub(crate) fn decode_info<T: DeserializeOwned>(text: &str) -> ExchangeResult<T> {
    let unreadable = |error: serde_json::Error| {
        ExchangeError::invalid_response(NAME, format!("order connection: {error}"))
    };
    let mut message: Message = serde_json::from_str(text).map_err(unreadable)?;
    if message.data["response"]["type"] != "info" {
        let error = "order connection: the read was not answered";
        return Err(ExchangeError::invalid_response(NAME, error));
    }
    let data = message.data["response"]["payload"]["data"].take();
    serde_json::from_value(data).map_err(unreadable)
}

/// Whether the text of an error, which begins with the status that HTTP would
/// have had, names a failure of the server.
fn server_failed(payload: &str) -> bool {
    let status = payload.split(|c: char| !c.is_ascii_digit()).next();
    status.is_some_and(|status| status.len() == 3 && status.starts_with('5'))
}

/// Read an answer to a posted action.
pub(crate) fn decode(text: &str) -> ExchangeResult<Value> {
    let unreadable = |error: serde_json::Error| {
        ExchangeError::invalid_response(NAME, format!("order connection: {error}"))
    };
    let message: Message = serde_json::from_str(text).map_err(unreadable)?;
    if message.channel == "error" {
        // The text repeats the request with its signature, so it is not shown.
        let error = "the server could not read the request and did not take it";
        return Err(refusal(error, "err"));
    }
    let response = &message.data["response"];
    match response["type"].as_str() {
        Some("action") => {
            let envelope: Envelope =
                serde_json::from_value(response["payload"].clone()).map_err(unreadable)?;
            accepted(envelope)
        }
        Some("error") => {
            let payload = response["payload"].as_str().unwrap_or("no reason given");
            if payload.starts_with("429") {
                Err(ExchangeError::rate_limited(NAME, None))
            } else if server_failed(payload) {
                // The action may have been taken before the server failed.
                Err(ExchangeError::new(
                    ErrorKind::Unavailable,
                    NAME,
                    "the server failed",
                ))
            } else {
                Err(refusal(payload, "err"))
            }
        }
        _ => Err(ExchangeError::invalid_response(
            NAME,
            "order connection: an answer of an unknown kind",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tradersdk_core::exchange::MarketType;

    #[test]
    fn a_failure_of_the_server_is_not_a_refusal() {
        let answer = |payload: &str| {
            let response = serde_json::json!({ "type": "error", "payload": payload });
            let data = serde_json::json!({ "id": 1, "response": response });
            serde_json::json!({ "channel": "post", "data": data }).to_string()
        };
        for (payload, kind) in [
            ("502 Bad Gateway", ErrorKind::Unavailable),
            ("500: Internal Server Error", ErrorKind::Unavailable),
            ("429 Too Many Requests", ErrorKind::RateLimited),
            ("422 Failed to deserialize", ErrorKind::InvalidOrder),
            ("5000 is too many", ErrorKind::RateLimited),
        ] {
            assert_eq!(
                decode(&answer(payload)).unwrap_err().kind(),
                kind,
                "{payload}"
            );
        }
    }

    #[test]
    fn an_answer_finds_its_request() {
        let posts = Posts::default();
        let sent = posts.request("first", "action", "{}");
        assert_eq!(
            sent,
            r#"{"method":"post","id":1,"request":{"type":"action","payload":{}}}"#
        );
        let protocol = Protocol {
            config: ExchangeConfig::new(MarketType::Swap),
            posts,
        };
        let answer = r#"{"channel":"post","data":{"id":1,"response":{}}}"#;
        assert!(matches!(protocol.read(answer), Incoming::Answer(id) if id == "first"));
        // As recorded from the server for a request it could not parse.
        let error = r#"{"channel":"error","data":"Error parsing JSON into valid websocket request: {\"method\": \"post\", \"id\": 1}"}"#;
        assert!(matches!(protocol.read(error), Incoming::Answer(id) if id == "first"));
        assert_eq!(decode(error).unwrap_err().kind(), ErrorKind::Exchange);
        assert!(matches!(
            protocol.read(r#"{"channel":"pong"}"#),
            Incoming::Other
        ));
    }
}
