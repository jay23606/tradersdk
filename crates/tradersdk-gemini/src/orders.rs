//! Orders over the WebSocket, and the signed handshake of that connection.

use async_trait::async_trait;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_secs;
use tradersdk_core::ws::{WsConfig, WsConnection};

use crate::api::{base64, refusal, sign, RETRY_AFTER};
use crate::config::NAME;

/// Open a signed connection. Gemini checks the headers of the handshake and has
/// no sign-in message.
pub(crate) async fn connect(config: &ExchangeConfig, url: &str) -> ExchangeResult<WsConnection> {
    let credentials = config.require_credentials(NAME)?;
    // The time in seconds, as for HTTP.
    let nonce = timestamp_secs().to_string();
    let payload = base64(nonce.as_bytes());
    let signature = sign(credentials.api_secret.expose(), &payload)?;
    let settings = WsConfig::new(NAME, url)
        .header("X-GEMINI-APIKEY", credentials.api_key.expose())
        .header("X-GEMINI-NONCE", &nonce)
        .header("X-GEMINI-PAYLOAD", &payload)
        .header("X-GEMINI-SIGNATURE", &signature);
    WsConnection::connect(settings).await.map_err(handshake)
}

/// A refused handshake says why by its HTTP status only.
fn handshake(error: ExchangeError) -> ExchangeError {
    let text = error.to_string();
    let kind = if text.contains("HTTP 401") {
        ErrorKind::Authentication
    } else if text.contains("HTTP 403") {
        ErrorKind::PermissionDenied
    } else if text.contains("HTTP 429") {
        return ExchangeError::rate_limited(NAME, Some(RETRY_AFTER));
    } else {
        return error;
    };
    ExchangeError::new(kind, NAME, "Gemini refused the signed connection")
}

pub(crate) struct Protocol {
    pub(crate) config: ExchangeConfig,
    pub(crate) url: String,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        connect(&self.config, &self.url).await
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(message) = serde_json::from_str::<Value>(text) else {
            return Incoming::Other;
        };
        match (message["id"].as_str(), message["status"].as_u64()) {
            (Some(id), Some(_)) => Incoming::Answer(id.to_owned()),
            _ => Incoming::Other,
        }
    }
}

/// The text of a request.
pub(crate) fn request(id: &str, method: &str, params: &Value) -> String {
    json!({ "id": id, "method": method, "params": params }).to_string()
}

/// The `result` of an answer, or the refusal it holds.
pub(crate) fn decode(text: &str) -> ExchangeResult<Value> {
    let mut message: Value = serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))?;
    let status = message["status"].as_u64();
    if status == Some(200) {
        return Ok(message["result"].take());
    }
    let code = message["error"]["code"].as_i64();
    let reason = message["error"]["msg"]
        .as_str()
        .unwrap_or("no reason given");
    let kind = match (code, status) {
        // "Internal error": the order may have been placed.
        (Some(-1000), _) => ErrorKind::Unavailable,
        (Some(-1002), _) | (None, Some(401)) => ErrorKind::Authentication,
        (None, Some(403)) => ErrorKind::PermissionDenied,
        (Some(-1003), _) | (None, Some(429)) => {
            let error = ExchangeError::rate_limited(NAME, Some(RETRY_AFTER));
            return Err(error.with_code("-1003"));
        }
        (Some(-1013 | -1020), _) => ErrorKind::InvalidOrder,
        (Some(-2010), _) if reason.to_ascii_lowercase().contains("insufficient") => {
            ErrorKind::InsufficientFunds
        }
        (Some(-2010), _) => ErrorKind::InvalidOrder,
        (Some(_), _) => refusal("", reason).kind(),
        (None, _) => ErrorKind::Unavailable,
    };
    let error = ExchangeError::new(kind, NAME, reason);
    Err(match code {
        Some(code) => error.with_code(code.to_string()),
        None => error,
    })
}

/// What `order.place` answers.
pub(crate) struct Placed {
    pub(crate) order_id: String,
    pub(crate) status: OrderStatus,
}

/// Read the answer to `order.place`.
pub(crate) fn placed(text: &str) -> ExchangeResult<Placed> {
    let result = decode(text)?;
    // The documentation does not list the fields of the result.
    let order_id = ["orderId", "order_id", "i"]
        .iter()
        .find_map(|field| match &result[*field] {
            Value::String(id) if !id.is_empty() => Some(id.clone()),
            Value::Number(id) => Some(id.to_string()),
            _ => None,
        })
        .ok_or_else(|| {
            ExchangeError::invalid_response(NAME, "an accepted order without an order id")
        })?;
    let status = result["status"]
        .as_str()
        .or_else(|| result["X"].as_str())
        .map_or(OrderStatus::Pending, |status| match status {
            "NEW" | "OPEN" => OrderStatus::New,
            "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
            "FILLED" => OrderStatus::Filled,
            "CANCELED" => OrderStatus::Cancelled,
            "REJECTED" => OrderStatus::Rejected,
            _ => OrderStatus::Pending,
        });
    Ok(Placed { order_id, status })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(text: &str) -> ErrorKind {
        decode(text).unwrap_err().kind()
    }

    #[test]
    fn refusals_of_the_socket_keep_their_meaning() {
        let cases = [
            (-1000, "Internal error", ErrorKind::Unavailable),
            (-1002, "Authentication required", ErrorKind::Authentication),
            (-1003, "Too many requests", ErrorKind::RateLimited),
            (-1013, "Invalid quantity", ErrorKind::InvalidOrder),
            (-1020, "Unsupported", ErrorKind::InvalidOrder),
            (-2010, "Insufficient funds", ErrorKind::InsufficientFunds),
            (-2010, "Order rejected", ErrorKind::InvalidOrder),
            (-9999, "Something new", ErrorKind::Exchange),
        ];
        for (code, msg, expected) in cases {
            let text = json!({"id": "1", "status": 400, "error": {"code": code, "msg": msg}});
            assert_eq!(kind(&text.to_string()), expected, "{code} {msg}");
        }
    }

    #[test]
    fn a_large_order_id_is_read_exactly() {
        let text = r#"{"id":"1","status":200,"result":{"orderId":73101234567890123}}"#;
        assert_eq!(placed(text).unwrap().order_id, "73101234567890123");
        let empty = placed(r#"{"id":"1","status":200,"result":{}}"#)
            .err()
            .unwrap();
        assert_eq!(empty.kind(), ErrorKind::InvalidResponse);
    }
}
