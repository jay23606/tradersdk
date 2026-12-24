//! Sending a request to Kraken and reading what it answers.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use hmac::{Hmac, Mac};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use sha2::{Digest, Sha256, Sha512};
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::utils::timestamp_ms;

use crate::config::{FUTURES_HTTP, NAME, SPOT_HTTP};

/// The private counter of an account refills slowly, and Kraken asks for about
/// one public request a second with short bursts.
const LIMIT: RateLimit = RateLimit::per_second(5);

const COOL_DOWN: Duration = Duration::from_secs(5);

/// The HTTP API.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    /// Public data has limits of its own: a refusal there must not hold back
    /// orders and cancellations.
    public: HttpClient,
    spot: String,
    futures: String,
    /// Signed requests are sent one at a time: Kraken refuses a nonce that
    /// arrives after a larger one.
    turn: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Deserialize)]
struct Envelope<T> {
    #[serde(default = "Option::default")]
    result: Option<T>,
}

#[derive(Deserialize)]
struct Errors {
    #[serde(default)]
    error: Vec<String>,
}

/// The contract API names its error in `error`, the chart API in `errors`.
#[derive(Deserialize, Default)]
struct Outcome {
    #[serde(default)]
    result: serde_json::Value,
    #[serde(default)]
    error: String,
    #[serde(default)]
    errors: Vec<Cause>,
}

#[derive(Deserialize)]
struct Cause {
    #[serde(default)]
    message: String,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let spot = config.choose(NAME, SPOT_HTTP, None)?;
        let futures = config.choose(NAME, FUTURES_HTTP, None)?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let public = HttpClient::new(NAME, None, Some(LIMIT))?;
        Ok(Self {
            spot: config.http_url(spot),
            futures: config.http_url(futures),
            http,
            public,
            turn: Arc::default(),
            config,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The client that keeps the limits of the account.
    pub fn http(&self) -> &HttpClient {
        &self.http
    }

    /// Read `/0/public/{call}?{query}`.
    pub async fn spot_public<T: DeserializeOwned>(
        &self,
        call: &str,
        query: &str,
    ) -> ExchangeResult<T> {
        let url = with_query(&format!("{}/0/public/{call}", self.spot), query);
        let request = || Ok(ApiRequest::new(Method::Get, url.clone()));
        self.public.send(Mode::Read, request, decode_spot).await
    }

    /// Call `/0/private/{call}`. A write is never repeated.
    pub async fn spot_private<T: DeserializeOwned>(
        &self,
        mode: Mode,
        call: &str,
        params: &[(&str, String)],
    ) -> ExchangeResult<T> {
        let path = format!("/0/private/{call}");
        let url = format!("{}{path}", self.spot);
        let _turn = self.turn.lock().await;
        let request = || {
            let credentials = self.config.require_credentials(NAME)?;
            let nonce = next_nonce().to_string();
            let mut body = format!("nonce={nonce}");
            for (name, value) in params {
                body.push('&');
                body.push_str(name);
                body.push('=');
                body.push_str(&percent_encode(value));
            }
            let signature = sign(&path, &nonce, &body, credentials.api_secret.expose())?;
            Ok(ApiRequest::new(Method::Post, url.clone())
                .form(body)
                .header("API-Key", credentials.api_key.expose())
                .header("API-Sign", signature))
        };
        self.http.send(mode, request, decode_spot).await
    }

    /// A token for one private WebSocket connection. It is a secret.
    pub async fn token(&self) -> ExchangeResult<String> {
        #[derive(Deserialize)]
        struct Token {
            token: String,
        }
        let token: Token = self
            .spot_private(Mode::Read, "GetWebSocketsToken", &[])
            .await?;
        Ok(token.token)
    }

    /// Read public data of the contracts at `path`.
    pub async fn futures<T: DeserializeOwned>(&self, path: &str, query: &str) -> ExchangeResult<T> {
        let url = with_query(&format!("{}{path}", self.futures), query);
        let request = || Ok(ApiRequest::new(Method::Get, url.clone()));
        self.public.send(Mode::Read, request, decode_futures).await
    }
}

fn with_query(url: &str, query: &str) -> String {
    match query {
        "" => url.to_string(),
        _ => format!("{url}?{query}"),
    }
}

/// A nonce larger than every one before it in this process.
fn next_nonce() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = u64::try_from(timestamp_ms()).unwrap_or(0);
    let mut last = LAST.load(Ordering::Relaxed);
    loop {
        let next = now.max(last + 1);
        match LAST.compare_exchange_weak(last, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(seen) => last = seen,
        }
    }
}

/// `base64(HMAC-SHA512(secret, path + SHA256(nonce + body)))`.
fn sign(path: &str, nonce: &str, body: &str, secret: &str) -> ExchangeResult<String> {
    let secret = STANDARD.decode(secret.trim()).map_err(|_| {
        ExchangeError::new(
            ErrorKind::Authentication,
            NAME,
            "the API secret is not base64",
        )
    })?;
    let mut mac = Hmac::<Sha512>::new_from_slice(&secret).expect("HMAC takes any key");
    mac.update(path.as_bytes());
    mac.update(&Sha256::digest(format!("{nonce}{body}")));
    Ok(STANDARD.encode(mac.finalize().into_bytes()))
}

/// The spot API refuses with a list of errors, also with status 200.
fn decode_spot<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    let errors: Errors = reply.json()?;
    if let Some(message) = errors.error.iter().find(|error| error.starts_with('E')) {
        return Err(refusal(message));
    }
    let envelope: Envelope<T> = reply.json()?;
    envelope
        .result
        .ok_or_else(|| ExchangeError::invalid_response(NAME, "an answer without a result"))
}

fn decode_futures<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    let outcome: Outcome = reply.json().unwrap_or_default();
    if outcome.result == "error" || !outcome.error.is_empty() {
        let cause = outcome.errors.first().map(|cause| cause.message.as_str());
        let message = match outcome.error.as_str() {
            "" => cause.unwrap_or_default(),
            error => error,
        };
        return Err(refusal(message));
    }
    if !reply.is_success() {
        let message = format!("HTTP {}", reply.status);
        return Err(ExchangeError::new(ErrorKind::Exchange, NAME, message));
    }
    reply.json()
}

/// The error for an error text of Kraken.
pub(crate) fn refusal(message: &str) -> ExchangeError {
    let kind = kind(message);
    let error = match kind {
        // This limit is the one of a single pair: the others are not held back
        // for longer than usual.
        ErrorKind::RateLimited if message.starts_with("EOrder:") => {
            ExchangeError::rate_limited(NAME, None)
        }
        // Kraken names no time; its counters free up within seconds.
        ErrorKind::RateLimited => ExchangeError::rate_limited(NAME, Some(COOL_DOWN)),
        _ => ExchangeError::new(kind, NAME, message),
    };
    error.with_code(message)
}

fn kind(message: &str) -> ErrorKind {
    let starts = |prefixes: &[&str]| prefixes.iter().any(|p| message.starts_with(p));
    if starts(&[
        "EAPI:Invalid key",
        "EAPI:Invalid signature",
        "EAPI:Invalid nonce",
        "ESession:Invalid session",
    ]) {
        ErrorKind::Authentication
    } else if starts(&["EGeneral:Permission denied", "EAPI:Feature disabled"]) {
        ErrorKind::PermissionDenied
    } else if starts(&[
        "EAPI:Rate limit exceeded",
        "EOrder:Rate limit exceeded",
        "EGeneral:Too many requests",
        "EGeneral:Temporary lockout",
        "EService:Throttled",
    ]) {
        ErrorKind::RateLimited
    } else if starts(&["EOrder:Unknown order"]) {
        ErrorKind::OrderNotFound
    } else if starts(&[
        "EOrder:Insufficient funds",
        "EOrder:Insufficient margin",
        "EOrder:Insufficient initial margin",
        "EOrder:Margin allowance exceeded",
        "Insufficient margin",
    ]) {
        ErrorKind::InsufficientFunds
    } else if starts(&[
        "EQuery:Unknown asset pair",
        "EGeneral:Unknown asset pair",
        "Currency pair not supported",
        "Unknown symbol",
        "contractNotFound",
        "invalidArgument: symbol",
    ]) {
        ErrorKind::SymbolNotFound
    } else if starts(&[
        "EOrder:Order minimum not met",
        "EOrder:Cost minimum not met",
        "EOrder:Tick size check failed",
        "EOrder:Invalid price",
        "EOrder:Invalid order",
        "EGeneral:Invalid arguments",
        "invalidArgument",
    ]) {
        ErrorKind::InvalidOrder
    } else if starts(&["EOrder:", "EService:Market in"]) {
        ErrorKind::OrderRejected
    } else if starts(&[
        "EService:Unavailable",
        "EService:Busy",
        "EService:Deadline elapsed",
        "EGeneral:Internal error",
        "marketUnavailable",
    ]) {
        // For a request that changes something the core calls this unknown.
        ErrorKind::Unavailable
    } else {
        ErrorKind::Exchange
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example of Kraken's guide to REST authentication.
    #[test]
    fn the_signature_is_the_documented_one() {
        let signature = sign(
            "/0/private/AddOrder",
            "1616492376594",
            "nonce=1616492376594&ordertype=limit&pair=XBTUSD&price=37500&type=buy&volume=1.25",
            "kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg==",
        )
        .unwrap();
        assert_eq!(
            signature,
            "4/dpxb3iT4tp/ZCVEwSnEsLxx0bqyhLpdfOpc6fn7OR8+UClSV5n9E6aSS8MPtnRfp32bAb0nmbRn6H8ndwLUQ=="
        );
    }

    #[test]
    fn nonces_rise_between_threads() {
        let taken: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(|| (0..1000).map(|_| next_nonce()).collect::<Vec<_>>()))
            .collect();
        let mut all = Vec::new();
        for thread in taken {
            let nonces = thread.join().unwrap();
            assert!(nonces.windows(2).all(|pair| pair[0] < pair[1]));
            all.extend(nonces);
        }
        let count = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), count);
    }

    #[test]
    fn errors_have_their_kinds() {
        for (message, expected) in [
            ("EAPI:Invalid key", ErrorKind::Authentication),
            ("EAPI:Rate limit exceeded", ErrorKind::RateLimited),
            ("EOrder:Insufficient funds", ErrorKind::InsufficientFunds),
            ("EOrder:Unknown order", ErrorKind::OrderNotFound),
            ("EOrder:Order minimum not met", ErrorKind::InvalidOrder),
            (
                "EService:Market in cancel_only mode",
                ErrorKind::OrderRejected,
            ),
            ("EService:Deadline elapsed", ErrorKind::Unavailable),
            ("EGeneral:Something new", ErrorKind::Exchange),
        ] {
            let error = refusal(message);
            assert_eq!(error.kind(), expected, "{message}");
            assert_eq!(error.code(), Some(message));
        }
    }
}
