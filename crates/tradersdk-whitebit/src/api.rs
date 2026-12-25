//! REST calls, their signature and the meaning of WhiteBIT errors.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use hmac::{Hmac, Mac};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use sha2::Sha512;
use tradersdk_core::exchange::{ExchangeConfig, OrderSocket};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::{ErrorKind, ExchangeError, ExchangeResult};

use crate::config::{HTTP_URL, NAME, WS_URL};
use crate::orders::{Protocol, Session};

/// The widest limit of the endpoints used here, per address.
const LIMIT: RateLimit = RateLimit {
    requests: 10_000,
    period: Duration::from_secs(10),
};

/// A nonce the exchange refused is replaced at once, this many times.
const NONCE_TRIES: u32 = 3;
const NONCE_CODE: &str = "nonce";

/// What a signed call needs. The order connection holds one too.
#[derive(Clone)]
pub(crate) struct Rest {
    pub(crate) config: ExchangeConfig,
    http: HttpClient,
    base: String,
    nonce: Arc<AtomicI64>,
}

#[derive(Clone)]
pub(crate) struct Api {
    rest: Rest,
    orders: OrderSocket,
    session: Arc<Session>,
}

impl Api {
    pub(crate) fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        // There is no test network: a testnet config is refused.
        config.choose(NAME, (), None)?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let rest = Rest {
            base: config.http_url(HTTP_URL),
            config,
            http: http.clone(),
            nonce: Arc::default(),
        };
        let session = Arc::<Session>::default();
        let protocol = Protocol {
            rest: rest.clone(),
            session: session.clone(),
        };
        let orders = OrderSocket::new(&http, protocol);
        Ok(Self {
            rest,
            orders,
            session,
        })
    }

    pub(crate) fn rest(&self) -> &Rest {
        &self.rest
    }

    pub(crate) fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    pub(crate) fn session(&self) -> Arc<Session> {
        self.session.clone()
    }

    pub(crate) fn config(&self) -> &ExchangeConfig {
        &self.rest.config
    }
}

impl Rest {
    pub(crate) fn ws_url(&self) -> String {
        self.config.ws_url(WS_URL)
    }

    /// `weight` is the cost of the call against the widest limit.
    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        weight: u32,
    ) -> ExchangeResult<T> {
        let url = format!("{}{path}", self.base);
        self.http
            .send(
                Mode::Read,
                || Ok(ApiRequest::new(Method::Get, url.clone()).weight(weight)),
                decode::<T>,
            )
            .await
    }

    /// A signed call. WhiteBIT takes every one of them as a POST.
    pub(crate) async fn private<T: DeserializeOwned>(
        &self,
        mode: Mode,
        path: &str,
        params: &Map<String, Value>,
    ) -> ExchangeResult<T> {
        let mut tries = 0;
        loop {
            let answer = self
                .http
                .send(mode, || self.signed(path, params), decode::<T>)
                .await;
            tries += 1;
            match answer {
                Err(error) if error.code() == Some(NONCE_CODE) && tries < NONCE_TRIES => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                answer => return answer,
            }
        }
    }

    fn signed(&self, path: &str, params: &Map<String, Value>) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let mut body = params.clone();
        body.insert("request".into(), path.into());
        body.insert("nonce".into(), self.next_nonce().into());
        // Accept nonces out of order within a few seconds, so that calls made
        // at once do not refuse each other.
        body.insert("nonceWindow".into(), true.into());
        let body = Value::Object(body).to_string();
        let payload = STANDARD.encode(&body);
        let signature = sign(credentials.api_secret.expose(), &payload)?;
        Ok(
            ApiRequest::new(Method::Post, format!("{}{path}", self.base))
                .header("X-TXC-APIKEY", credentials.api_key.expose())
                .header("X-TXC-PAYLOAD", &payload)
                .header("X-TXC-SIGNATURE", &signature)
                .json(body),
        )
    }

    /// The time in milliseconds, and always above the one before.
    fn next_nonce(&self) -> i64 {
        let now = timestamp_ms();
        let mut last = self.nonce.load(Ordering::SeqCst);
        loop {
            let next = now.max(last + 1);
            match self
                .nonce
                .compare_exchange(last, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return next,
                Err(taken) => last = taken,
            }
        }
    }
}

fn sign(secret: &str, payload: &str) -> ExchangeResult<String> {
    let mut mac = Hmac::<Sha512>::new_from_slice(secret.as_bytes())
        .map_err(|_| ExchangeError::new(ErrorKind::Authentication, NAME, "unusable API secret"))?;
    mac.update(payload.as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

fn decode<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    if !reply.is_success() {
        return Err(refusal(reply.status, &reply.text()));
    }
    let value: Value = reply.json()?;
    // The older public endpoints wrap the data and report errors with 200.
    let value = match value {
        Value::Object(mut body) if body.contains_key("success") => {
            if body.get("success").and_then(Value::as_bool) != Some(true) {
                return Err(refusal(reply.status, &reply.text()));
            }
            body.remove("result").unwrap_or_default()
        }
        value => value,
    };
    serde_json::from_value(value)
        .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
}

/// The message and the texts of the fields of an error answer.
fn words(body: &Value) -> String {
    let mut words = Vec::new();
    if let Some(message) = body["message"].as_str() {
        words.push(message.to_string());
    }
    let fields = match &body["errors"] {
        Value::Null if body["message"].is_null() => body,
        Value::Null => &body["message"],
        errors => errors,
    };
    for texts in fields.as_object().into_iter().flat_map(Map::values) {
        for text in texts.as_array().into_iter().flatten() {
            words.extend(text.as_str().map(str::to_string));
        }
    }
    words.join(" ")
}

/// What a REST refusal means.
fn refusal(status: u16, text: &str) -> ExchangeError {
    let body: Value = serde_json::from_str(text).unwrap_or_default();
    let code = body["code"].as_i64();
    let message = words(&body);
    let lower = message.to_lowercase();
    let region = lower.contains("region") || lower.contains("country");
    let error = |kind| {
        let text = match message.is_empty() {
            true => format!("HTTP {status}"),
            false => message.clone(),
        };
        let error = ExchangeError::new(kind, NAME, text);
        match code {
            Some(code) => error.with_code(code.to_string()),
            None => error,
        }
    };
    // A refused nonce comes with the status of the rate limit.
    if lower.contains("nonce") {
        return error(ErrorKind::RateLimited)
            .with_code(NONCE_CODE)
            .with_retry_after(Duration::from_millis(1));
    }
    if status == 429 {
        return error(ErrorKind::RateLimited);
    }
    if status == 453 {
        return error(ErrorKind::PermissionDenied);
    }
    if lower.contains("unexecuted order was not found")
        || lower.contains("orderhistory was not found")
    {
        return error(ErrorKind::OrderNotFound);
    }
    let kind = match code {
        None | Some(0) => match status {
            401 => ErrorKind::Authentication,
            403 => ErrorKind::PermissionDenied,
            500..=599 => ErrorKind::Unavailable,
            _ if lower.contains("market is not available") => ErrorKind::SymbolNotFound,
            _ => ErrorKind::Exchange,
        },
        Some(30) if body["errors"]["market"].is_array() => match region {
            true => ErrorKind::PermissionDenied,
            false => ErrorKind::SymbolNotFound,
        },
        Some(31) => ErrorKind::SymbolNotFound,
        Some(1 | 11 | 30 | 32 | 33 | 37 | 40 | 101..=103 | 105..=116 | 250) => {
            ErrorKind::InvalidOrder
        }
        Some(10 | 15..=17) => ErrorKind::InsufficientFunds,
        Some(13 | 14 | 42) => ErrorKind::OrderRejected,
        // Our ids are checked before sending, so this is an id already in use:
        // the order it names may be the one of an earlier attempt.
        Some(36) => ErrorKind::OutcomeUnknown,
        Some(4 | 51) => ErrorKind::PermissionDenied,
        Some(104) => ErrorKind::PositionNotFound,
        Some(_) => ErrorKind::Exchange,
    };
    error(kind)
}

/// What an error of the order connection or of a stream means.
pub(crate) fn ws_error(code: i64, message: &str) -> ExchangeError {
    let lower = message.to_lowercase();
    let kind = match code {
        6 if lower.contains("auth") => ErrorKind::Authentication,
        6 => ErrorKind::OrderNotFound,
        2 | 3 | 5 | 43 => ErrorKind::OutcomeUnknown,
        1 | 11 | 19 | 40 | 101 | 103 | 105 | 106 | 108 | 111..=116 | 250 => ErrorKind::InvalidOrder,
        8 | 9 => ErrorKind::SymbolNotFound,
        10 | 15..=17 => ErrorKind::InsufficientFunds,
        13 | 14 | 42 => ErrorKind::OrderRejected,
        51 | 601 | 602 | 10006..=10010 => ErrorKind::PermissionDenied,
        104 => ErrorKind::PositionNotFound,
        10000 | 10001 => ErrorKind::RateLimited,
        _ => ErrorKind::Exchange,
    };
    ExchangeError::new(kind, NAME, message).with_code(code.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Computed with `openssl dgst -sha512 -hmac`, not with this code.
    #[test]
    fn signs_the_payload_with_sha512() {
        let body = r#"{"request":"/api/v4/trade-account/balance","nonce":1594297865000}"#;
        let payload = STANDARD.encode(body);
        assert_eq!(payload, "eyJyZXF1ZXN0IjoiL2FwaS92NC90cmFkZS1hY2NvdW50L2JhbGFuY2UiLCJub25jZSI6MTU5NDI5Nzg2NTAwMH0=");
        assert_eq!(sign("testkit-secret-a93e", &payload).unwrap(), "da8a5136e7f82ce5121eaf80be28612ef3c56258a9afb57ddb18083b78e3654521c7f7ba56b69d137d07ea0105ce6c7df5d8f5cc0ecc5bf7cf234d3201eda975");
    }

    #[test]
    fn a_nonce_goes_up_within_one_millisecond() {
        let api = Api::new(ExchangeConfig::new(
            tradersdk_core::exchange::MarketType::Spot,
        ))
        .unwrap();
        let first = api.rest().next_nonce();
        let second = api.rest().next_nonce();
        assert!(second > first);
    }

    #[test]
    fn a_refused_nonce_is_not_an_order_error() {
        let text =
            r#"{"code":0,"message":"Nonce must be greater than the previous one.","errors":{}}"#;
        assert_eq!(refusal(429, text).code(), Some(NONCE_CODE));
    }

    #[test]
    fn refusals_name_what_happened() {
        for (status, text, kind) in [
            (
                401,
                r#"{"code":0,"errors":{},"message":"This action is unauthorized."}"#,
                ErrorKind::Authentication,
            ),
            (
                422,
                r#"{"code":10,"message":"Inner validation failed","errors":{"amount":["Not enough balance."]}}"#,
                ErrorKind::InsufficientFunds,
            ),
            (
                422,
                r#"{"code":32,"message":"Validation failed","errors":{"amount":["Given amount is less than min amount."]}}"#,
                ErrorKind::InvalidOrder,
            ),
            (
                422,
                r#"{"code":31,"message":"Validation failed","errors":{"market":["Market is not available."]}}"#,
                ErrorKind::SymbolNotFound,
            ),
            (
                400,
                r#"{"code":2,"message":"Inner validation failed","errors":{"orderId":["Unexecuted order was not found."]}}"#,
                ErrorKind::OrderNotFound,
            ),
            (
                422,
                r#"{"code":36,"message":"Validation failed","errors":{"clientOrderId":["ClientOrderId is already used."]}}"#,
                ErrorKind::OutcomeUnknown,
            ),
            (
                422,
                r#"{"code":987,"message":"Something new","errors":{}}"#,
                ErrorKind::Exchange,
            ),
        ] {
            assert_eq!(refusal(status, text).kind(), kind, "{text}");
        }
    }
}
