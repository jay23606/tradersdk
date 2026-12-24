//! Orders over the WebSocket.

use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::WsConnection;

use crate::account::sign_in;
use crate::api::{refusal, wait_until, Answer, RECV_WINDOW};
use crate::config::{NAME, TRADE_WS, TRADE_WS_TEST};

/// The code of a server that is about to restart. It has not taken the request
/// it answers so, and still answers those it took before.
const RESTARTING: i64 = 10_019;

/// The order connection of an account.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Head {
    #[serde(default)]
    req_id: String,
    #[serde(default)]
    ret_code: i64,
    #[serde(default)]
    ret_msg: String,
    #[serde(default)]
    header: Limits,
}

#[derive(Deserialize, Default)]
struct Limits {
    #[serde(rename = "X-Bapi-Limit-Reset-Timestamp")]
    limit_ends: Option<String>,
    #[serde(rename = "Timenow", default, with = "num::ms_opt")]
    time: Option<i64>,
}

#[derive(Deserialize)]
struct Body<T> {
    data: T,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let host = self.config.choose(NAME, TRADE_WS, Some(TRADE_WS_TEST))?;
        sign_in(&self.config, host).await
    }

    fn read(&self, text: &str) -> Incoming {
        match serde_json::from_str::<Head>(text) {
            Ok(head) if head.req_id.is_empty() => Incoming::Other,
            Ok(head) if head.ret_code == RESTARTING => Incoming::Leaving {
                refused: Some(head.req_id),
            },
            Ok(head) => Incoming::Answer(head.req_id),
            Err(_) => Incoming::Other,
        }
    }
}

/// The message for a request with this body.
pub(crate) fn request(id: &str, op: &str, body: &Value) -> String {
    json!({
        "reqId": id,
        "header": {
            "X-BAPI-TIMESTAMP": timestamp_ms().to_string(),
            "X-BAPI-RECV-WINDOW": RECV_WINDOW,
        },
        "op": op,
        "args": [body],
    })
    .to_string()
}

/// Read an answer. The codes are those of the HTTP API at `path`.
pub(crate) fn decode<T: DeserializeOwned>(text: &str, path: &str) -> ExchangeResult<Answer<T>> {
    let unreadable = |error: serde_json::Error| {
        ExchangeError::invalid_response(NAME, format!("order connection: {error}"))
    };
    let head: Head = serde_json::from_str(text).map_err(unreadable)?;
    if head.ret_code != 0 {
        let error = refusal(head.ret_code, &head.ret_msg, path);
        let wait: Option<Duration> = head.header.limit_ends.as_deref().and_then(wait_until);
        return Err(match wait {
            Some(wait) if error.is_rate_limited() => error.with_retry_after(wait),
            _ => error,
        });
    }
    let body: Body<T> = serde_json::from_str(text).map_err(unreadable)?;
    Ok(Answer {
        result: body.data,
        time_us: head.header.time,
    })
}
