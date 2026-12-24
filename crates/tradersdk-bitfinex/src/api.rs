//! Signing, requests and the refusals of Bitfinex.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha384;
use tradersdk_core::exchange::*;
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};

use crate::config::{NAME, PRIVATE_REST, PUBLIC_REST};
use crate::orders::{OrderCache, Protocol};

/// Limits are per endpoint, 10 to 90 requests a minute. The weight of a request
/// is its share of the loosest one. Orders have an endpoint of their own, so
/// reads do not use up their limit.
const LIMIT: RateLimit = RateLimit::per_minute(90);

/// An address that broke a limit is blocked for this long.
const BLOCKED: Duration = Duration::from_secs(60);

/// The largest nonce that Bitfinex takes.
const MAX_NONCE: i64 = 9_007_199_254_740_991;

/// Bitfinex refuses with this status, the reason is in the body.
const REFUSED: u16 = 500;

/// The next nonce: microseconds, and always above the one before. One counter
/// serves the HTTP API and the WebSockets, which share it for a key.
pub(crate) fn nonce() -> i64 {
    static LAST: AtomicI64 = AtomicI64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_micros() as i64);
    let mut last = LAST.load(Ordering::Relaxed);
    loop {
        let next = now.max(last + 1).min(MAX_NONCE);
        match LAST.compare_exchange_weak(last, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(seen) => last = seen,
        }
    }
}

/// Bitfinex refuses a nonce below one it has seen, so requests of one key are
/// sent one at a time.
pub(crate) fn turn(key: &str) -> Arc<tokio::sync::Mutex<()>> {
    static TURNS: LazyLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
        LazyLock::new(Mutex::default);
    let mut turns = TURNS.lock().unwrap_or_else(PoisonError::into_inner);
    turns.entry(key.to_owned()).or_default().clone()
}

/// HMAC-SHA384 in hexadecimal.
pub(crate) fn sign(secret: &str, payload: &str) -> String {
    let mut mac = Hmac::<Sha384>::new_from_slice(secret.as_bytes()).expect("any length is a key");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    /// For orders. The reads have their own clients, so a limit that one of
    /// them breaks does not hold back an order or a cancellation.
    writes: HttpClient,
    reads: HttpClient,
    open: HttpClient,
    public: String,
    private: String,
    orders: Arc<OrderSocket>,
    cache: Arc<OrderCache>,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        // Paper trading uses the same hosts, see the config module.
        let public = config.choose(NAME, PUBLIC_REST, Some(PUBLIC_REST))?;
        let private = config.choose(NAME, PRIVATE_REST, Some(PRIVATE_REST))?;
        let client = |credentials, limit| -> ExchangeResult<HttpClient> {
            Ok(HttpClient::new(NAME, credentials, limit)?.refusing_with(REFUSED))
        };
        let writes = client(config.credentials.clone(), None)?;
        let cache = Arc::new(OrderCache::default());
        let protocol = Protocol::new(config.clone(), cache.clone());
        Ok(Self {
            orders: Arc::new(OrderSocket::new(&writes, protocol)),
            public: config.http_url(public),
            private: config.http_url(private),
            writes,
            reads: client(config.credentials.clone(), Some(LIMIT))?,
            open: client(None, Some(LIMIT))?,
            config,
            cache,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The connection for orders.
    pub fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    /// What is known about the open orders of the account.
    pub fn cache(&self) -> &OrderCache {
        &self.cache
    }

    /// Read `/v2/{path}` without a key.
    pub async fn get(&self, path: &str, weight: u32) -> ExchangeResult<Value> {
        let url = format!("{}/v2/{path}", self.public);
        let request = || Ok(ApiRequest::new(Method::Get, url.clone()).weight(weight));
        self.open.send(Mode::Read, request, decode).await
    }

    /// A signed request that only reads.
    pub async fn read(&self, path: &str, body: &Value) -> ExchangeResult<Value> {
        self.post(Mode::Read, path, body, decode).await
    }

    /// A signed request that changes something. Never repeated. The answer is a
    /// notification, and one that is not a success is an error.
    pub async fn write(&self, path: &str, body: &Value) -> ExchangeResult<Value> {
        let decode = |reply: &Reply| notification(decode(reply)?);
        self.post(Mode::Write, path, body, decode).await
    }

    async fn post(
        &self,
        mode: Mode,
        path: &str,
        body: &Value,
        decode: impl Fn(&Reply) -> ExchangeResult<Value>,
    ) -> ExchangeResult<Value> {
        let credentials = self.config.require_credentials(NAME)?;
        let key = credentials.api_key.expose();
        let secret = credentials.api_secret.expose();
        let url = format!("{}/v2/{path}", self.private);
        let body = body.to_string();
        let request = || {
            let nonce = nonce().to_string();
            let signature = sign(secret, &format!("/api/v2/{path}{nonce}{body}"));
            Ok(ApiRequest::new(Method::Post, url.clone())
                .header("bfx-nonce", nonce)
                .header("bfx-apikey", key)
                .header("bfx-signature", signature)
                .json(body.clone()))
        };
        let http = match mode {
            Mode::Read => &self.reads,
            Mode::Write => &self.writes,
        };
        let turn = turn(key);
        let _turn = turn.lock().await;
        http.send(mode, request, decode).await
    }
}

/// Read an answer. A refusal is `["error", code, message]`, and a broken limit
/// can be `{"error": "ERR_RATE_LIMIT"}`.
fn decode(reply: &Reply) -> ExchangeResult<Value> {
    let value: Value = reply.json()?;
    if value[0] == "error" {
        let message = value[2].as_str().unwrap_or_default();
        let error = refusal(value[1].as_i64(), message);
        return Err(match value[1].as_i64() {
            // "Unknown error" and "not ready" do not say what became of the
            // request.
            Some(10000 | 11000) => error.with_kind(ErrorKind::Unavailable),
            _ => error,
        });
    }
    if let Some(message) = value["error"].as_str() {
        return Err(refusal(value["code"].as_i64(), message));
    }
    if !reply.is_success() {
        let message = format!("HTTP {}", reply.status);
        let error = ExchangeError::new(ErrorKind::Exchange, NAME, message);
        return Err(match reply.status {
            // Not a refusal: the answer names no reason.
            REFUSED => error,
            status => error.with_code(status),
        });
    }
    Ok(value)
}

/// A notification is `[time, type, id, null, data, code, status, text]`. This
/// returns its data.
pub(crate) fn notification(mut value: Value) -> ExchangeResult<Value> {
    let Some(status) = value[6].as_str() else {
        let message = "the answer is not a notification";
        return Err(ExchangeError::invalid_response(NAME, message));
    };
    if status != "SUCCESS" {
        let message = value[7].as_str().unwrap_or(status);
        return Err(refusal(value[5].as_i64(), message));
    }
    Ok(value[4].take())
}

/// The error of a refusal. Bitfinex has few codes, so the message decides.
pub(crate) fn refusal(code: Option<i64>, message: &str) -> ExchangeError {
    let text = message.to_ascii_lowercase();
    let has = |part: &str| text.contains(part);
    let kind = match code {
        Some(11010) => return limited(message, code),
        Some(10100 | 10111 | 10112 | 10113) => ErrorKind::Authentication,
        // A nonce that is too small. The key is fine.
        Some(10114) => ErrorKind::Exchange,
        _ if has("rate_limit") || has("ratelimit") || has("rate limit") => {
            return limited(message, code)
        }
        _ if has("apikey: invalid") || has("apikey: digest invalid") => ErrorKind::Authentication,
        _ if has("permission") => ErrorKind::PermissionDenied,
        _ if has("symbol: invalid") || has("pair: invalid") => ErrorKind::SymbolNotFound,
        _ if has("order") && has("not found") => ErrorKind::OrderNotFound,
        _ if has("not enough") && (has("balance") || has("margin")) => ErrorKind::InsufficientFunds,
        _ if has("available balance is only") => ErrorKind::InsufficientFunds,
        _ if has("maintenance") => ErrorKind::Unavailable,
        _ if has("invalid order") || has("minimum size") || has("maximum size") => {
            ErrorKind::InvalidOrder
        }
        _ if has("price: invalid") || has("amount: invalid") || has("type: invalid") => {
            ErrorKind::InvalidOrder
        }
        _ => ErrorKind::Exchange,
    };
    let error = ExchangeError::new(kind, NAME, message);
    match code {
        Some(code) => error.with_code(code),
        None => error,
    }
}

fn limited(message: &str, code: Option<i64>) -> ExchangeError {
    let error = ExchangeError::new(ErrorKind::RateLimited, NAME, message).with_retry_after(BLOCKED);
    match code {
        Some(code) => error.with_code(code),
        None => error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Made with another implementation:
    // printf '%s' "$payload" | openssl dgst -sha384 -hmac secret
    #[test]
    fn a_signature_matches_openssl() {
        let payload = "/api/v2/auth/r/orders1700000000000000{}";
        assert_eq!(sign("secret", payload), "409e248105be171c488ac1970f247035b11a07e5f7a7ebdbd71242060fc0456d76e36b4b29baa4851411eff28b2dfd1f");
    }

    #[test]
    fn nonces_only_grow() {
        let mut last = 0;
        for _ in 0..1_000 {
            let next = nonce();
            assert!(next > last && next <= MAX_NONCE);
            last = next;
        }
    }
}
