//! HTTP calls, the JWT that signs private ones, and the errors of Upbit.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha512};
use tradersdk_core::exchange::*;
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::Credentials;
use uuid::Uuid;

use crate::config::{HTTP, NAME};

/// Upbit counts per group and second: 10 for public data per address, 30 for
/// most private calls, 8 for orders and one cancel-all in two seconds.
const LIMIT: RateLimit = RateLimit::per_second(30);
const PUBLIC_WEIGHT: u32 = 3;
pub(crate) const READ_WEIGHT: u32 = 1;
pub(crate) const ORDER_WEIGHT: u32 = 4;
pub(crate) const CANCEL_ALL_WEIGHT: u32 = 30;

/// Parameters in the order they are sent and hashed.
pub(crate) type Params = Vec<(&'static str, String)>;

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
}

/// The text that `query_hash` is made of: not URL encoded.
fn joined(params: &Params) -> String {
    let pairs: Vec<String> = params
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    pairs.join("&")
}

fn query(params: &Params) -> String {
    let pairs: Vec<String> = params
        .iter()
        .map(|(name, value)| format!("{name}={}", percent_encode(value)))
        .collect();
    pairs.join("&")
}

/// A JSON object with the keys in the given order, which the hash follows.
fn body(params: &Params) -> String {
    let fields: Vec<String> = params
        .iter()
        .map(|(name, value)| format!("{}:{}", Value::from(*name), Value::from(value.as_str())))
        .collect();
    format!("{{{}}}", fields.join(","))
}

#[derive(Serialize)]
struct Claims<'a> {
    access_key: &'a str,
    nonce: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_hash_alg: Option<&'static str>,
}

/// The token of one request. `hashed` is its parameters, when it has any.
pub(crate) fn token(credentials: &Credentials, hashed: Option<&str>, nonce: &str) -> String {
    let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS512","typ":"JWT"}"#);
    let claims = Claims {
        access_key: credentials.api_key.expose(),
        nonce,
        query_hash: hashed.map(|text| hex::encode(Sha512::digest(text.as_bytes()))),
        query_hash_alg: hashed.map(|_| "SHA512"),
    };
    let claims = serde_json::to_vec(&claims).expect("strings serialize");
    let signed = format!("{header}.{}", URL_SAFE_NO_PAD.encode(claims));
    let mut mac = Hmac::<Sha512>::new_from_slice(credentials.api_secret.expose().as_bytes())
        .expect("HMAC takes a key of any length");
    mac.update(signed.as_bytes());
    let signature = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    format!("{signed}.{signature}")
}

/// What the name of an error says. `None` for a name that is not known.
fn kind_of(name: &str, writes: bool) -> Option<ErrorKind> {
    Some(match name {
        "insufficient_funds_bid" | "insufficient_funds_ask" => ErrorKind::InsufficientFunds,
        "create_bid_error"
        | "create_ask_error"
        | "under_min_total_bid"
        | "under_min_total_ask"
        | "invalid_price_bid"
        | "invalid_price_ask"
        | "invalid_post_only"
        | "invalid_time_in_force"
        | "over_krw_funds_bid" => ErrorKind::InvalidOrder,
        "validation_error" | "invalid_parameter" if writes => ErrorKind::InvalidOrder,
        "notfoundmarket" => ErrorKind::SymbolNotFound,
        "order_not_found" => ErrorKind::OrderNotFound,
        "invalid_access_key"
        | "invalid_jwt"
        | "jwt_verification"
        | "invalid_query_payload"
        | "nonce_used"
        | "expired_access_key"
        | "no_authorization_token" => ErrorKind::Authentication,
        "out_of_scope" | "no_authorization_ip" => ErrorKind::PermissionDenied,
        "market_offline" => ErrorKind::Unavailable,
        // The order with this id may be the one that was just sent.
        "duplicated_identifier" => ErrorKind::OutcomeUnknown,
        "too_many_requests" => ErrorKind::RateLimited,
        _ => return None,
    })
}

#[derive(Deserialize)]
struct Refusal {
    error: RefusalBody,
}

#[derive(Deserialize)]
struct RefusalBody {
    /// A text on private calls, a number on public ones.
    name: Value,
    #[serde(default)]
    message: String,
}

fn decode<T: DeserializeOwned>(reply: &Reply, writes: bool) -> ExchangeResult<T> {
    if reply.is_success() {
        return reply.json();
    }
    let by_status = match reply.status {
        401 => ErrorKind::Authentication,
        403 => ErrorKind::PermissionDenied,
        418 | 429 => ErrorKind::RateLimited,
        500..=599 => ErrorKind::Unavailable,
        _ => ErrorKind::Exchange,
    };
    let Ok(Refusal { error }) = serde_json::from_slice(reply.body()) else {
        return Err(ExchangeError::new(
            by_status,
            NAME,
            format!("HTTP {}", reply.status),
        ));
    };
    let name = match error.name {
        Value::String(name) => name,
        other => other.to_string(),
    };
    let kind = kind_of(&name, writes).unwrap_or(by_status);
    Err(ExchangeError::new(kind, NAME, error.message).with_code(name))
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        Ok(Self { config, http })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    fn url(&self, path: &str, params: &Params) -> String {
        let base = self.config.http_url(HTTP);
        let base = base.trim_end_matches('/');
        match params.is_empty() {
            true => format!("{base}{path}"),
            false => format!("{base}{path}?{}", query(params)),
        }
    }

    pub async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &Params,
    ) -> ExchangeResult<T> {
        let request =
            || Ok(ApiRequest::new(Method::Get, self.url(path, params)).weight(PUBLIC_WEIGHT));
        self.http
            .send(Mode::Read, request, |reply| decode(reply, false))
            .await
    }

    /// A signed call. The parameters of a `POST` are its JSON body, those of
    /// the other methods its query.
    pub async fn private<T: DeserializeOwned>(
        &self,
        method: Method,
        weight: u32,
        path: &str,
        params: &Params,
    ) -> ExchangeResult<T> {
        let credentials = self.config.require_credentials(NAME)?;
        let writes = method != Method::Get;
        let request = || {
            let hashed = (!params.is_empty()).then(|| joined(params));
            let token = token(credentials, hashed.as_deref(), &Uuid::new_v4().to_string());
            let request = match method {
                Method::Post => {
                    ApiRequest::new(method, self.url(path, &Vec::new())).json(body(params))
                }
                _ => ApiRequest::new(method, self.url(path, params)),
            };
            Ok(request
                .header("Authorization", format!("Bearer {token}"))
                .weight(weight))
        };
        let mode = if writes { Mode::Write } else { Mode::Read };
        self.http
            .send(mode, request, |reply| decode(reply, writes))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected token was made with `openssl dgst -sha512 -hmac`, not by
    /// this crate.
    #[test]
    fn a_token_is_signed_as_openssl_signs_it() {
        let credentials = Credentials::new("test-access", "test-secret");
        let hashed = "market=KRW-BTC&states[]=wait&states[]=watch";
        let nonce = "6f5f3a9e-0000-4000-8000-000000000001";
        assert_eq!(
            token(&credentials, Some(hashed), nonce),
            concat!(
                "eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.",
                "eyJhY2Nlc3Nfa2V5IjoidGVzdC1hY2Nlc3MiLCJub25jZSI6IjZmNWYzYTllLTAwMDAtNDAwMC04MDAwLTAwMDAwMDAwMDAwMSIsInF1ZXJ5X2hhc2giOiJjMDFiYmNiODAwOTRkMjIyNWM5MGVkYTY1MTI4YmFmN2VmODAwNDcxZmJkZWI3NjU3OTg1NmQxNTMyY2QyNjMwNjBlNDFlZGU5YzUyYmZjOTI2YTBiNDZjNGI3Nzk3YTYxZTQzMjdjZGE1OWQyMzZmODI5Y2RlNGM4NzVkZmU3NyIsInF1ZXJ5X2hhc2hfYWxnIjoiU0hBNTEyIn0.",
                "pV2BRo5PIkKEfAbZDWvzYaVcUwMHDCydmKpp7m4eY1OoinYK3Q7-WMhtlZNAGQAREGF3HwYFKLiM8R23MMFk3w",
            )
        );
    }
}
