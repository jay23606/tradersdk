//! Orders over the WebSocket: the sign-in, a request and its answer.

use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, Incoming, OrderProtocol,
};
use tradersdk_core::http::percent_encode;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::{kind_of, partner_sign};
use crate::config::{NAME, TRADE_WS};

/// How long each step of the sign-in may take.
const STEP: Duration = Duration::from_secs(10);
// The values of the welcome message. A connection takes its ping before that
// message arrives, so they are fixed here.
const PING_EVERY: Duration = Duration::from_millis(18_000);
const PONG_WAIT: Duration = Duration::from_millis(10_000);

pub(crate) struct Protocol {
    config: ExchangeConfig,
}

impl Protocol {
    pub(crate) fn new(config: ExchangeConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        // There is no test environment: a test config is refused here.
        let live = self.config.choose(NAME, TRADE_WS, None)?;
        let keys = self.config.require_credentials(NAME)?;
        let passphrase = keys.passphrase.as_ref().ok_or_else(|| {
            ExchangeError::new(ErrorKind::Authentication, NAME, "no API passphrase")
        })?;
        let secret = keys.api_secret.expose();
        let timestamp = timestamp_ms().to_string();
        let sign = hmac_sign_base64(secret, &format!("{}{timestamp}", keys.api_key.expose()));
        let passphrase = hmac_sign_base64(secret, passphrase.expose());
        let mut url = format!(
            "{}?apikey={}&timestamp={timestamp}&sign={}&passphrase={}",
            self.config.ws_url(live),
            percent_encode(keys.api_key.expose()),
            percent_encode(&sign),
            percent_encode(&passphrase),
        );
        let mut hidden = vec![sign, passphrase];
        if let Some(partner) = &self.config.partner {
            // The documentation does not say what is signed here. This is what
            // the HTTP API takes.
            let signature = partner_sign(partner, &timestamp, keys.api_key.expose());
            url += &format!(
                "&partner={}&partner_sign={}",
                percent_encode(&partner.id),
                percent_encode(&signature),
            );
            hidden.push(signature);
        }
        let settings = WsConfig::new(NAME, url)
            .ping(Ping::Text(PING_EVERY, ping))
            .idle_timeout(PING_EVERY + PONG_WAIT);
        let mut socket = WsConnection::connect(settings).await?;

        // The exchange speaks first. The text is signed exactly as it came.
        let greeting = hear(&mut socket).await.map_err(|e| hide(e, &hidden))?;
        let session: Value = serde_json::from_str(&greeting).map_err(|_| unexpected())?;
        if session.get("sessionId").is_none() || session.get("code").is_some() {
            return Err(hide(refusal(&session), &hidden));
        }
        let signed = hmac_sign_base64(secret, &greeting);
        socket.send(signed.clone()).await?;
        hidden.push(signed);
        let welcome = hear(&mut socket).await.map_err(|e| hide(e, &hidden))?;
        let welcome: Value = serde_json::from_str(&welcome).map_err(|_| unexpected())?;
        match welcome["data"].as_str() {
            Some("welcome") => Ok(socket),
            _ => Err(hide(refusal(&welcome), &hidden)),
        }
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(message) = serde_json::from_str::<Value>(text) else {
            return Incoming::Other;
        };
        match message["id"].as_str() {
            Some(id) if message["op"] != "pong" => Incoming::Answer(id.to_owned()),
            _ => Incoming::Other,
        }
    }
}

fn ping() -> String {
    json!({ "id": "ping", "op": "ping", "timestamp": timestamp_ms() }).to_string()
}

/// The next message of the sign-in. The exchange refuses a key with a message
/// or by closing, so a close counts as a refusal and silence does not.
async fn hear(socket: &mut WsConnection) -> ExchangeResult<String> {
    let failed = |kind, message: String| Err(ExchangeError::new(kind, NAME, message));
    match tokio::time::timeout(STEP, socket.next()).await {
        Ok(Ok(Frame::Text(text))) => Ok(text),
        Ok(Ok(Frame::Binary(_))) => Err(unexpected()),
        Ok(Err(error)) => failed(
            ErrorKind::Authentication,
            format!("the sign-in was not accepted: {}", error.message()),
        ),
        Err(_) => failed(ErrorKind::WebSocket, "no answer to the sign-in".into()),
    }
}

fn unexpected() -> ExchangeError {
    ExchangeError::new(ErrorKind::WebSocket, NAME, "an unexpected sign-in message")
}

// The core removes the credentials from errors, but not what was made of them.
fn hide(error: ExchangeError, secrets: &[String]) -> ExchangeError {
    error.map_message(|mut message| {
        for secret in secrets {
            message = message.replace(secret, "***");
            message = message.replace(&percent_encode(secret), "***");
        }
        message
    })
}

/// A request with the arguments that the HTTP call has in its body.
pub(crate) fn request(id: &str, op: &str, args: &Value) -> String {
    json!({ "id": id, "op": op, "args": args }).to_string()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    code: String,
    #[serde(default)]
    msg: Option<String>,
    #[serde(default)]
    data: Value,
    #[serde(default)]
    rate_limit: Option<Limit>,
}

#[derive(Deserialize)]
struct Limit {
    /// Milliseconds until the limit is free again.
    reset: u64,
}

impl Answer {
    fn error(&self) -> ExchangeError {
        let message = self.msg.clone().unwrap_or_default();
        // There is no HTTP status here: the code alone says what happened.
        let kind = kind_of(&self.code, &message, 200);
        let mut error = ExchangeError::new(kind, NAME, message).with_code(&self.code);
        if let Some(limit) = self.rate_limit.as_ref().filter(|_| error.is_rate_limited()) {
            error = error.with_retry_after(Duration::from_millis(limit.reset));
        }
        error
    }
}

/// An error message of the sign-in.
fn refusal(message: &Value) -> ExchangeError {
    match Answer::deserialize(message) {
        Ok(answer) if answer.code != "200000" => answer.error(),
        _ => unexpected(),
    }
}

/// The answer to a request.
pub(crate) fn decode<T: DeserializeOwned>(text: &str) -> ExchangeResult<T> {
    let unexpected = |error: serde_json::Error| {
        ExchangeError::invalid_response(NAME, format!("unexpected answer: {error}"))
    };
    let answer: Answer = serde_json::from_str(text).map_err(unexpected)?;
    if answer.code != "200000" {
        return Err(answer.error());
    }
    serde_json::from_value(answer.data).map_err(unexpected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tradersdk_core::exchange::MarketType;

    fn protocol() -> Protocol {
        Protocol::new(ExchangeConfig::new(MarketType::Spot))
    }

    // Computed with
    // `printf %s '<text>' | openssl dgst -sha256 -hmac test-secret -binary | base64`.
    #[test]
    fn the_signatures_of_the_sign_in_are_what_openssl_computes() {
        let signed = |text| hmac_sign_base64("test-secret", text);
        assert_eq!(
            signed("test-key1700000000000"),
            "AVMFHrXVDyB9u1tnFSj7UKlBrdeFHmum2KT0m6fVIbI="
        );
        assert_eq!(
            signed(r#"{"sessionId":"abc-123","timestamp":1700000000000}"#),
            "jvcL26R3eXWvAX6/CYEEtrHr05hh1qg9HAbIHzUiJHU="
        );
    }

    #[test]
    fn a_request_has_an_id_an_operation_and_the_arguments() {
        let text = request("a1", "spot.cancel", &json!({ "symbol": "BTC-USDT" }));
        let sent: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            sent,
            json!({ "id": "a1", "op": "spot.cancel", "args": { "symbol": "BTC-USDT" } })
        );
    }

    #[test]
    fn answers_are_matched_by_their_id() {
        for (text, incoming) in [
            (
                r#"{"id":"a1","code":"200000"}"#,
                Incoming::Answer("a1".into()),
            ),
            (
                r#"{"id":"ping","op":"pong","timestamp":1}"#,
                Incoming::Other,
            ),
            (r#"{"code":"4001002","msg":"bad id"}"#, Incoming::Other),
            ("hello", Incoming::Other),
        ] {
            assert_eq!(protocol().read(text), incoming, "{text}");
        }
    }

    #[test]
    fn only_the_success_code_is_success() {
        let ok = r#"{"id":"a","code":"200000","data":{"orderId":"7"}}"#;
        assert_eq!(decode::<Value>(ok).unwrap()["orderId"], "7");
        for (text, kind) in [
            (
                r#"{"code":"200004","msg":"Balance insufficient"}"#,
                ErrorKind::InsufficientFunds,
            ),
            (
                r#"{"code":"100003","msg":"Contract parameter invalid."}"#,
                ErrorKind::Exchange,
            ),
            (r#"{"data":{"orderId":"7"}}"#, ErrorKind::InvalidResponse),
        ] {
            assert_eq!(decode::<Value>(text).unwrap_err().kind(), kind, "{text}");
        }
    }

    #[test]
    fn a_rate_limit_says_how_long_to_wait() {
        let text = r#"{"id":"a","code":"429000","msg":"Too many requests",
            "rateLimit":{"limit":1600,"reset":15244,"remaining":0}}"#;
        let error = decode::<Value>(text).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::RateLimited);
        assert_eq!(error.retry_after(), Some(Duration::from_millis(15_244)));
    }
}
