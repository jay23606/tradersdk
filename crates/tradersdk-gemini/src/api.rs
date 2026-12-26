//! Sending a request to Gemini and reading what it answers.

use std::time::Duration;

use base64::Engine;
use hmac::{Hmac, Mac};
use serde::de::DeserializeOwned;
use serde_json::{json, Map, Value};
use sha2::Sha384;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::timestamp_secs;

use crate::config::{ws, HTTP, HTTP_TEST, NAME};
use crate::orders::Protocol;

/// Gemini allows 600 private and 120 public requests a minute, and advises 5
/// and 1 a second. This is between the two, the refusals are handled.
const LIMIT: RateLimit = RateLimit::per_second(5);

/// The HTTP API, and the connection for orders.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    ws: String,
    orders: OrderSocket,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, Some(HTTP_TEST))?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let ws = config.ws_url(ws(config.testnet));
        let protocol = Protocol {
            config: config.clone(),
            url: ws.clone(),
        };
        Ok(Self {
            orders: OrderSocket::new(&http, protocol),
            http,
            base: config.http_url(base),
            ws,
            config,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// Address of the WebSocket.
    pub fn ws_url(&self) -> &str {
        &self.ws
    }

    /// The connection for orders.
    pub fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    /// Read a public `path`, with its query.
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> ExchangeResult<T> {
        let url = format!("{}{path}", self.base);
        let request = || Ok(ApiRequest::new(Method::Get, url.clone()));
        self.http.send(Mode::Read, request, decode).await
    }

    /// A signed request. Gemini reads its parameters from a signed header and
    /// takes an empty body. `Mode::Write` is never repeated.
    pub async fn private<T: DeserializeOwned>(
        &self,
        mode: Mode,
        path: &str,
        params: &Value,
    ) -> ExchangeResult<T> {
        let url = format!("{}{path}", self.base);
        let request = || {
            let credentials = self.config.require_credentials(NAME)?;
            // Built anew each time: the nonce is the time of the request.
            let payload = payload(path, timestamp_secs(), params);
            let signature = sign(credentials.api_secret.expose(), &payload)?;
            Ok(ApiRequest::new(Method::Post, url.clone())
                .header("Content-Type", "text/plain")
                .header("Content-Length", "0")
                .header("Cache-Control", "no-cache")
                .header("X-GEMINI-APIKEY", credentials.api_key.expose())
                .header("X-GEMINI-PAYLOAD", payload)
                .header("X-GEMINI-SIGNATURE", signature))
        };
        self.http.send(mode, request, decode).await
    }
}

/// The JSON that is signed, in base64.
fn payload(path: &str, nonce: i64, params: &Value) -> String {
    let mut body = Map::new();
    body.insert("request".into(), json!(path));
    body.insert("nonce".into(), json!(nonce));
    if let Some(params) = params.as_object() {
        body.extend(params.clone());
    }
    base64(Value::Object(body).to_string().as_bytes())
}

pub(crate) fn base64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// Hex of HMAC-SHA384.
pub(crate) fn sign(secret: &str, payload: &str) -> ExchangeResult<String> {
    let mut mac = Hmac::<Sha384>::new_from_slice(secret.as_bytes()).map_err(|_| {
        ExchangeError::new(ErrorKind::Authentication, NAME, "the secret cannot be used")
    })?;
    mac.update(payload.as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

/// Read an answer. Gemini refuses with a status and a reason.
fn decode<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    let failed = !reply.is_success();
    let value: Value = reply.json()?;
    if failed || value.get("result").and_then(Value::as_str) == Some("error") {
        let reason = value.get("reason").and_then(Value::as_str);
        let Some(reason) = reason else {
            return Err(ExchangeError::invalid_response(
                NAME,
                format!("status {} without a reason", reply.status),
            ));
        };
        let message = value
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or(reason);
        return Err(refusal(reason, message));
    }
    reply.json()
}

/// The error for a reason of Gemini.
pub(crate) fn refusal(reason: &str, message: &str) -> ExchangeError {
    let kind = match reason {
        "InvalidApiKey"
        | "InvalidSignature"
        | "InvalidNonce"
        | "MissingNonce"
        | "MissingApikeyHeader"
        | "MissingPayloadHeader"
        | "MissingSignatureHeader"
        | "MissingSecurityHeaders"
        | "AmbiguousAuthentication" => ErrorKind::Authentication,
        "MissingRole" | "ApiKeyIpFilteringFailure" => ErrorKind::PermissionDenied,
        "RateLimit" | "RateLimited" | "Too Many Requests" => ErrorKind::RateLimited,
        "InsufficientFunds" => ErrorKind::InsufficientFunds,
        "OrderNotFound" => ErrorKind::OrderNotFound,
        "InvalidSymbol" => ErrorKind::SymbolNotFound,
        "Bad Request" if message.contains("not a valid symbol") => ErrorKind::SymbolNotFound,
        "InvalidPrice"
        | "InvalidQuantity"
        | "InvalidStopPrice"
        | "InvalidStopPriceBuy"
        | "InvalidStopPriceSell"
        | "InvalidSide"
        | "InvalidOrderType"
        | "InvalidTotalSpend"
        | "ClientOrderIdTooLong"
        | "ClientOrderIdMustBeString"
        | "ConflictingOptions"
        | "UnsupportedOption" => ErrorKind::InvalidOrder,
        // The request may have been carried out.
        "System" | "Maintenance" => ErrorKind::Unavailable,
        _ => ErrorKind::Exchange,
    };
    let error = ExchangeError::new(kind, NAME, message).with_code(reason);
    match kind {
        ErrorKind::RateLimited => error.with_retry_after(RETRY_AFTER),
        _ => error,
    }
}

/// What to wait after a refusal for the limit, which names no time.
pub(crate) const RETRY_AFTER: Duration = Duration::from_secs(10);

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected value was made with `openssl dgst -sha384 -hmac`.
    #[test]
    fn the_signature_is_hmac_sha384_of_the_payload() {
        let payload = base64(br#"{"request":"/v1/balances","nonce":1700000000}"#);
        assert_eq!(
            payload,
            "eyJyZXF1ZXN0IjoiL3YxL2JhbGFuY2VzIiwibm9uY2UiOjE3MDAwMDAwMDB9"
        );
        assert_eq!(sign("testsecret", &payload).unwrap(), "203aca74214ab8b73c029ba42287929e99995c0613509d6e5e55ff359863cdcaba94cf43813a7bb4f71506aa04cff21a");
    }

    #[test]
    fn reasons_have_their_kinds() {
        let kinds = [
            ("InvalidSignature", "", ErrorKind::Authentication),
            ("MissingRole", "", ErrorKind::PermissionDenied),
            ("RateLimit", "", ErrorKind::RateLimited),
            ("InsufficientFunds", "", ErrorKind::InsufficientFunds),
            ("OrderNotFound", "", ErrorKind::OrderNotFound),
            ("InvalidSymbol", "", ErrorKind::SymbolNotFound),
            (
                "Bad Request",
                "Supplied value 'NOSUCH' is not a valid symbol",
                ErrorKind::SymbolNotFound,
            ),
            ("InvalidPrice", "", ErrorKind::InvalidOrder),
            ("System", "", ErrorKind::Unavailable),
            ("SomethingNew", "", ErrorKind::Exchange),
        ];
        for (reason, message, expected) in kinds {
            let error = refusal(reason, message);
            assert_eq!(error.kind(), expected, "{reason}");
            assert_eq!(error.code(), Some(reason));
        }
    }
}
