//! The order connection, and the sign-in it shares with the private stream.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::{Incoming, OrderProtocol};
use tradersdk_core::http::Mode;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};
use tradersdk_core::{ErrorKind, ExchangeError, ExchangeResult};

use crate::api::{ws_error, Rest};
use crate::config::NAME;

/// The server closes a connection that was silent for 60 seconds.
const PING_EVERY: Duration = Duration::from_secs(50);
/// How long the answer to a sign-in or a subscription may take.
pub(crate) const ANSWER: Duration = Duration::from_secs(10);
/// Requests whose answer is still expected.
const REMEMBERED: usize = 1024;

pub(crate) fn ping() -> String {
    r#"{"id":0,"method":"ping","params":[]}"#.to_string()
}

/// The request numbers of the order connection, and whose they are.
#[derive(Default)]
pub(crate) struct Session {
    asked: Mutex<BTreeMap<u64, String>>,
    last: AtomicU64,
}

impl Session {
    /// WhiteBIT takes only numbers as request ids.
    pub(crate) fn number(&self, id: &str) -> u64 {
        let number = self.last.fetch_add(1, Ordering::Relaxed) + 1;
        let mut asked = lock(&self.asked);
        while asked.len() >= REMEMBERED {
            asked.pop_first();
        }
        asked.insert(number, id.to_string());
        number
    }
}

pub(crate) struct Protocol {
    pub(crate) rest: Rest,
    pub(crate) session: Arc<Session>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A new connection, signed in with a token of its own.
pub(crate) async fn signed_in(rest: &Rest) -> ExchangeResult<WsConnection> {
    #[derive(serde::Deserialize)]
    struct Token {
        websocket_token: String,
    }
    let token: Token = rest
        .private(Mode::Read, "/api/v4/profile/websocket_token", &Map::new())
        .await?;
    let config = WsConfig::new(NAME, rest.ws_url()).ping(Ping::Text(PING_EVERY, ping));
    let mut ws = WsConnection::connect(config).await?;
    let authorize = json!({
        "id": 0,
        "method": "authorize",
        "params": [token.websocket_token, "public"],
    });
    ws.send(authorize.to_string()).await?;
    answer_to(&mut ws, 0).await.map_err(|error| {
        match error.kind() {
            // Whatever code it has, a refused sign-in is about the key.
            ErrorKind::Exchange | ErrorKind::InvalidOrder | ErrorKind::OrderNotFound => {
                error.with_kind(ErrorKind::Authentication)
            }
            _ => error,
        }
    })?;
    Ok(ws)
}

/// Read until the request with this id is answered. Pushes are left out.
pub(crate) async fn answer_to(ws: &mut WsConnection, id: u64) -> ExchangeResult<()> {
    let answered = async {
        loop {
            let Frame::Text(text) = ws.next().await? else {
                continue;
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if message["id"].as_u64() == Some(id) {
                return refused(&message).map_or(Ok(()), Err);
            }
        }
    };
    tokio::time::timeout(ANSWER, answered)
        .await
        .map_err(|_| ExchangeError::new(ErrorKind::Timeout, NAME, "no answer to the sign-in"))?
}

/// The error of an answer, if it has one.
pub(crate) fn refused(message: &Value) -> Option<ExchangeError> {
    let error = &message["error"];
    (!error.is_null()).then(|| {
        ws_error(
            error["code"].as_i64().unwrap_or_default(),
            error["message"].as_str().unwrap_or("request refused"),
        )
    })
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        signed_in(&self.rest).await
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(message) = serde_json::from_str::<Value>(text) else {
            return Incoming::Other;
        };
        let Some(id) = message["id"]
            .as_u64()
            .and_then(|number| lock(&self.session.asked).remove(&number))
        else {
            return Incoming::Other;
        };
        // The connection lost its sign-in: it takes nothing more.
        match refused(&message) {
            Some(error) if error.kind() == ErrorKind::Authentication => {
                Incoming::Leaving { refused: Some(id) }
            }
            _ => Incoming::Answer(id),
        }
    }
}
