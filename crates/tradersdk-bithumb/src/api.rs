//! Sending a request to Bithumb and reading what it answers.

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha512};
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};

use crate::config::{HTTP, NAME};

/// Bithumb allows an address 150 public and 140 private requests a second.
const LIMIT: RateLimit = RateLimit::per_second(100);

/// Cancelling many orders is limited to 20 requests a second.
const BATCH_WEIGHT: u32 = 5;

/// Orders are made and cancelled under these paths.
const NEW_ORDER: &str = "/v2/orders";
const ONE_ORDER: &str = "/v2/order";

/// Parameters of a request, in the order they are signed in.
pub(crate) type Params = Vec<(&'static str, String)>;

/// A field of a request body.
pub(crate) enum Field {
    Text(String),
    List(Vec<String>),
}

/// Whether a request carries the token of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// The HTTP API.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, None)?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        Ok(Self {
            http,
            base: config.http_url(base),
            config,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    pub async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        params: &Params,
    ) -> ExchangeResult<T> {
        let url = self.url(path, params);
        let hashed = raw(params);
        let request = || {
            let request = ApiRequest::new(Method::Get, url.clone());
            match access {
                Access::Public => Ok(request),
                Access::Signed => self.signed(request, &hashed),
            }
        };
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Read, request, decode).await
    }

    /// Cancel by query. Never repeated.
    pub async fn delete<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &Params,
    ) -> ExchangeResult<T> {
        let url = self.url(path, params);
        let hashed = raw(params);
        let request = || self.signed(ApiRequest::new(Method::Delete, url.clone()), &hashed);
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Write, request, decode).await
    }

    /// Change something. Never repeated.
    pub async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        fields: &[(&'static str, Field)],
    ) -> ExchangeResult<T> {
        let url = format!("{}{path}", self.base);
        let (body, hashed) = body(fields);
        let weight = if path == NEW_ORDER { 1 } else { BATCH_WEIGHT };
        let request = || {
            let request = ApiRequest::new(Method::Post, url.clone())
                .json(body.clone())
                .weight(weight);
            self.signed(request, &hashed)
        };
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Write, request, decode).await
    }

    fn url(&self, path: &str, params: &Params) -> String {
        let query: Vec<String> = params
            .iter()
            .map(|(name, value)| format!("{name}={}", percent_encode(value)))
            .collect();
        match query.is_empty() {
            true => format!("{}{path}", self.base),
            false => format!("{}{path}?{}", self.base, query.join("&")),
        }
    }

    /// The `Authorization` of a request with these parameters.
    pub(crate) fn authorization(&self, hashed: &str) -> ExchangeResult<String> {
        let credentials = self.config.require_credentials(NAME)?;
        let token = token(
            credentials.api_key.expose(),
            credentials.api_secret.expose(),
            &uuid::Uuid::new_v4().to_string(),
            timestamp_ms(),
            hashed,
        );
        Ok(format!("Bearer {token}"))
    }

    fn signed(&self, request: ApiRequest, hashed: &str) -> ExchangeResult<ApiRequest> {
        Ok(request.header("Authorization", self.authorization(hashed)?))
    }
}

/// What the hash of the token is made of: the values as they are, not encoded.
fn raw(params: &Params) -> String {
    let pairs: Vec<String> = params
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    pairs.join("&")
}

/// The body of a request and what its hash is made of, both in one order.
fn body(fields: &[(&'static str, Field)]) -> (String, String) {
    let quoted = |text: &str| Value::String(text.to_owned()).to_string();
    let mut json = Vec::new();
    let mut hashed = Vec::new();
    for (name, field) in fields {
        match field {
            Field::Text(text) => {
                json.push(format!("{}:{}", quoted(name), quoted(text)));
                hashed.push(format!("{name}={text}"));
            }
            Field::List(items) => {
                let list: Vec<String> = items.iter().map(|item| quoted(item)).collect();
                json.push(format!("{}:[{}]", quoted(name), list.join(",")));
                hashed.extend(items.iter().map(|item| format!("{name}[]={item}")));
            }
        }
    }
    (format!("{{{}}}", json.join(",")), hashed.join("&"))
}

/// A JSON web token signed with HMAC-SHA256.
fn token(key: &str, secret: &str, nonce: &str, time_ms: i64, hashed: &str) -> String {
    let quoted = |text: &str| Value::String(text.to_owned()).to_string();
    let mut payload = format!(
        "{{\"access_key\":{},\"nonce\":{},\"timestamp\":{time_ms}",
        quoted(key),
        quoted(nonce)
    );
    if !hashed.is_empty() {
        let hash: String = Sha512::digest(hashed.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        payload.push_str(&format!(
            ",\"query_hash\":\"{hash}\",\"query_hash_alg\":\"SHA512\""
        ));
    }
    payload.push('}');
    let head = base64_url(br#"{"alg":"HS256","typ":"JWT"}"#);
    let signed = format!("{head}.{}", base64_url(payload.as_bytes()));
    let signature = hmac_sign_base64(secret, &signed)
        .trim_end_matches('=')
        .replace('+', "-")
        .replace('/', "_");
    format!("{signed}.{signature}")
}

/// Base64 with the alphabet of web addresses and no padding.
fn base64_url(bytes: &[u8]) -> String {
    const LETTERS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut text = String::with_capacity(bytes.len() * 4 / 3 + 3);
    for chunk in bytes.chunks(3) {
        let mut group = [0; 4];
        group[1..=chunk.len()].copy_from_slice(chunk);
        let bits = u32::from_be_bytes(group);
        for index in 0..=chunk.len() {
            let letter = (bits >> (18 - 6 * index)) & 63;
            text.push(char::from(LETTERS[letter as usize]));
        }
    }
    text
}

#[derive(Deserialize)]
struct Refusal {
    error: Option<Value>,
}

/// Read an answer. A refusal has an `error`, also with status 200.
fn decode<T: DeserializeOwned>(reply: &Reply, path: &str) -> ExchangeResult<T> {
    if reply.text().trim_start().starts_with('{') {
        let refused: Refusal = reply.json()?;
        if let Some(error) = refused.error {
            return Err(refusal(&error, path));
        }
    }
    if !reply.is_success() {
        let message = format!("status {}", reply.status);
        return Err(ExchangeError::invalid_response(NAME, message));
    }
    reply.json()
}

/// The error for the `error` object of an answer.
pub(crate) fn refusal(error: &Value, path: &str) -> ExchangeError {
    // The name is a text, or a number like 404.
    let name = match &error["name"] {
        Value::String(name) => name.clone(),
        Value::Null => "unnamed".to_owned(),
        other => other.to_string(),
    };
    let message = error["message"].as_str().unwrap_or(&name).to_owned();
    ExchangeError::new(kind(&name, path), NAME, message).with_code(name)
}

fn kind(name: &str, path: &str) -> ErrorKind {
    match name {
        "invalid_query_payload"
        | "jwt_verification"
        | "expired_jwt"
        | "invalid_jwt"
        | "invalid_access_key" => ErrorKind::Authentication,
        "NotAllowIP"
        | "out_of_scope"
        | "blocked_member_id"
        | "bank_account_required"
        | "two_factor_auth_required"
        | "travel_rule_consent_required" => ErrorKind::PermissionDenied,
        "order_not_found" => ErrorKind::OrderNotFound,
        "404" => ErrorKind::SymbolNotFound,
        "under_min_total_bid"
        | "under_min_total_ask"
        | "under_price_limit_ask"
        | "under_price_limit_bid"
        | "invalid_price"
        | "invalid_price_ask"
        | "invalid_price_bid" => ErrorKind::InvalidOrder,
        "invalid_parameter" if path == NEW_ORDER || path == ONE_ORDER => ErrorKind::InvalidOrder,
        "cross_trading" => ErrorKind::OrderRejected,
        "insufficient_funds_bid" | "insufficient_funds_ask" => ErrorKind::InsufficientFunds,
        "too_many_requests" => ErrorKind::RateLimited,
        // The order exists but cannot be changed yet, or the server failed.
        "server_error" | "order_not_ready" => ErrorKind::Unavailable,
        // It may be the answer to the order that was sent before.
        name if name.contains("duplicate") => ErrorKind::OutcomeUnknown,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_is_the_one_of_rfc_4648() {
        let vectors = [
            ("", ""),
            ("f", "Zg"),
            ("fo", "Zm8"),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg"),
            ("fooba", "Zm9vYmE"),
            ("foobar", "Zm9vYmFy"),
        ];
        for (text, expected) in vectors {
            assert_eq!(base64_url(text.as_bytes()), expected);
        }
        assert_eq!(base64_url(&[0xfb, 0xff]), "-_8");
    }

    /// The expected tokens were made with `openssl dgst` and `openssl base64`.
    #[test]
    fn tokens_are_those_of_another_implementation() {
        let made = |hashed| token("key-1", "secret-1", "nonce-1", 1_712_230_310_689, hashed);
        assert_eq!(
            made("market=KRW-BTC&side=bid"),
            "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhY2Nlc3Nfa2V5Ijoia2V5LTEiLCJub25jZSI6Im5vbmNlLTEiLCJ0aW1lc3RhbXAiOjE3MTIyMzAzMTA2ODksInF1ZXJ5X2hhc2giOiI1MWRhYzFjZmI1ZjFlZDEwYWMyMDliMmZiMDc2OWQ1MjdiZjUzNTQ1M2Y4MTZlNzAyZTg3MTVmMjkyNmU0OGQyYTJlYjIxMmUzNmYxY2NlYmJkODg2ZDEwOGJhNDhmODg0MGViODAwMjEyNzVlN2JkMGE5OTZhMDMyNjc2ODY3OCIsInF1ZXJ5X2hhc2hfYWxnIjoiU0hBNTEyIn0.whdT4obiOjDqewNIsYUgG8uF6F0XjkvJh4Qk1enW8D8"
        );
        assert_eq!(
            made(""),
            "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhY2Nlc3Nfa2V5Ijoia2V5LTEiLCJub25jZSI6Im5vbmNlLTEiLCJ0aW1lc3RhbXAiOjE3MTIyMzAzMTA2ODl9.YKYs4S-A91-_wW_jNdejSCBlkFWO3t-M_rraJ3pIVJ4"
        );
    }

    #[test]
    fn a_body_is_hashed_in_its_own_order() {
        let fields = [
            ("market", Field::Text("KRW-BTC".into())),
            ("order_ids", Field::List(vec!["a".into(), "b".into()])),
        ];
        let (json, hashed) = body(&fields);
        assert_eq!(json, r#"{"market":"KRW-BTC","order_ids":["a","b"]}"#);
        assert_eq!(hashed, "market=KRW-BTC&order_ids[]=a&order_ids[]=b");
    }

    #[test]
    fn codes_have_their_kinds() {
        let kinds = [
            (
                "jwt_verification",
                "/v1/accounts",
                ErrorKind::Authentication,
            ),
            ("NotAllowIP", "/v1/accounts", ErrorKind::PermissionDenied),
            ("order_not_found", "/v2/order", ErrorKind::OrderNotFound),
            ("under_min_total_bid", "/v2/orders", ErrorKind::InvalidOrder),
            ("invalid_parameter", "/v2/orders", ErrorKind::InvalidOrder),
            ("invalid_parameter", "/v1/orderbook", ErrorKind::Exchange),
            ("order_not_ready", "/v2/order", ErrorKind::Unavailable),
            ("server_error", "/v2/orders", ErrorKind::Unavailable),
            ("something_new", "/v2/orders", ErrorKind::Exchange),
        ];
        for (name, path, expected) in kinds {
            let error = refusal(&serde_json::json!({ "name": name }), path);
            assert_eq!(error.kind(), expected, "{name} {path}");
            assert_eq!(error.code(), Some(name));
        }
        let numbered = refusal(&serde_json::json!({ "name": 404 }), "/v1/ticker");
        assert_eq!(numbered.kind(), ErrorKind::SymbolNotFound);
    }
}
