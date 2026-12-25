//! Orders over the WebSocket.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::WsConnection;

use crate::account::sign_in;
use crate::api::refusal;
use crate::config::{NAME, USER_WS, USER_WS_TEST};
use crate::wire::{Body, Head};

/// Most requests whose answer is still waited for.
const REMEMBERED: usize = 1024;

/// The exchange takes whole numbers as request ids, the order connection names
/// requests by text. This keeps the pairs.
#[derive(Clone, Default)]
pub(crate) struct Posts(Arc<Mutex<Numbered>>);

/// The last number given out, and the requests waiting with theirs.
type Numbered = (u64, VecDeque<(u64, String)>);

impl Posts {
    /// The message for a request.
    pub fn request(&self, id: &str, method: &str, params: &Value) -> String {
        let mut posts = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        posts.0 += 1;
        let number = posts.0;
        if posts.1.len() == REMEMBERED {
            posts.1.pop_front();
        }
        posts.1.push_back((number, id.to_string()));
        json!({
            "id": number,
            "method": method,
            "params": params,
            "nonce": timestamp_ms(),
        })
        .to_string()
    }

    fn id(&self, number: i64) -> Option<String> {
        let number = u64::try_from(number).ok()?;
        let posts = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let found = posts.1.iter().find(|(sent, _)| *sent == number)?;
        Some(found.1.clone())
    }
}

/// The order connection of an account.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
    pub posts: Posts,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let host = self.config.choose(NAME, USER_WS, Some(USER_WS_TEST))?;
        sign_in(&self.config, host).await
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(head) = serde_json::from_str::<Head>(text) else {
            return Incoming::Other;
        };
        if head.method.as_deref() == Some("public/heartbeat") {
            return match head.id {
                Some(id) => Incoming::Ping(heartbeat(id)),
                None => Incoming::Other,
            };
        }
        // A request the server could not read comes back inside `original`.
        let id = match head.id {
            Some(id) if id >= 0 => Some(id),
            _ => head.original.as_deref().and_then(original_id),
        };
        match id.and_then(|id| self.posts.id(id)) {
            Some(id) => Incoming::Answer(id),
            None => Incoming::Other,
        }
    }
}

fn original_id(original: &str) -> Option<i64> {
    serde_json::from_str::<Head>(original).ok()?.id
}

/// The reply that keeps a connection open.
pub(crate) fn heartbeat(id: i64) -> String {
    json!({ "id": id, "method": "public/respond-heartbeat" }).to_string()
}

/// Read the answer to a command.
pub(crate) fn decode<T: DeserializeOwned>(text: &str, method: &str) -> ExchangeResult<T> {
    let unreadable = |error: serde_json::Error| {
        ExchangeError::invalid_response(NAME, format!("order connection: {error}"))
    };
    let head: Head = serde_json::from_str(text).map_err(unreadable)?;
    let Some(code) = head.code else {
        let message = "order connection: an answer without a code";
        return Err(ExchangeError::invalid_response(NAME, message));
    };
    if code != 0 {
        return Err(refusal(code, &head.message.unwrap_or_default(), method));
    }
    let body: Body<T> = serde_json::from_str(text).map_err(unreadable)?;
    Ok(body.result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn protocol() -> Protocol {
        Protocol {
            config: ExchangeConfig::new(MarketType::Spot),
            posts: Posts::default(),
        }
    }

    #[test]
    fn answers_and_heartbeats_are_told_apart() {
        let protocol = protocol();
        let sent = protocol
            .posts
            .request("abc", "private/create-order", &json!({}));
        let number = serde_json::from_str::<Value>(&sent).unwrap()["id"].clone();
        let answer = json!({"id": number, "method": "private/create-order", "code": 0});
        assert!(matches!(protocol.read(&answer.to_string()), Incoming::Answer(id) if id == "abc"));
        let refused = json!({"id": -1, "method": "ERROR", "code": 40001, "original": sent});
        assert!(matches!(protocol.read(&refused.to_string()), Incoming::Answer(id) if id == "abc"));
        let beat = r#"{"id":7,"method":"public/heartbeat","code":0}"#;
        assert!(
            matches!(protocol.read(beat), Incoming::Ping(reply) if reply.contains("respond-heartbeat"))
        );
        let update = r#"{"id":-1,"method":"subscribe","code":0,"result":{}}"#;
        assert!(matches!(protocol.read(update), Incoming::Other));
    }
}
