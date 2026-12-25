//! The HTTP client of the adapters.
//!
//! It decides once for all exchanges what a timeout, a lost answer, a rate
//! limit and an unreadable answer mean:
//!
//! - A read is repeated up to two times after a connection error, a timeout or
//!   a server error. It is signed again each time.
//! - A write is sent once. If its answer is lost or unreadable, the error is
//!   [`ErrorKind::OutcomeUnknown`].
//! - A server error is a lost answer, unless the exchange is known to refuse
//!   with that status, see [`HttpClient::refusing_with`].
//! - After a rate limit nothing of that kind is sent until the time the exchange
//!   named: a limit met by a read stops reads, one met by a write stops writes.
//!   The status 418 stops both. A write goes ahead of the reads in the budget.
//! - Errors and logs contain no query, no header and no credential.

use crate::error::{ErrorKind, ExchangeError, ExchangeResult};
use crate::secret::Credentials;
use serde::de::DeserializeOwned;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// HTTP method.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(missing_docs)]
pub enum Method {
    Get,
    Post,
    Put,
    Delete,
}

impl Method {
    /// Uppercase name, as signatures use it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Delete => "DELETE",
        }
    }
}

/// Whether a request changes something on the exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// It only reads. It may be repeated.
    Read,
    /// It changes something. It is sent once.
    Write,
}

/// A request, signed and complete.
#[derive(Clone)]
pub struct ApiRequest {
    /// Method.
    pub method: Method,
    /// Address with the query, exactly as signed.
    pub url: String,
    /// Headers.
    pub headers: Vec<(&'static str, String)>,
    /// Body, exactly as signed.
    pub body: Option<String>,
    /// Cost against the request limit. 1 for most calls.
    pub weight: u32,
}

impl ApiRequest {
    /// A request without a body.
    pub fn new(method: Method, url: impl Into<String>) -> Self {
        Self {
            method,
            url: url.into(),
            headers: Vec::new(),
            body: None,
            weight: 1,
        }
    }

    /// Set a header. It takes the place of a header with the same name, in any
    /// case of its letters: an exchange may refuse a request that has one twice.
    pub fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        let header = (name, value.into());
        let same = |known: &&mut (&str, String)| known.0.eq_ignore_ascii_case(name);
        match self.headers.iter_mut().find(same) {
            Some(known) => *known = header,
            None => self.headers.push(header),
        }
        self
    }

    /// Set a JSON body.
    pub fn json(self, body: impl Into<String>) -> Self {
        self.body_as("application/json", body)
    }

    /// Set a form body.
    pub fn form(self, body: impl Into<String>) -> Self {
        self.body_as("application/x-www-form-urlencoded", body)
    }

    /// Set the cost against the request limit.
    pub fn weight(mut self, weight: u32) -> Self {
        self.weight = weight;
        self
    }

    fn body_as(mut self, content_type: &str, body: impl Into<String>) -> Self {
        self.body = Some(body.into());
        self.header("Content-Type", content_type)
    }

    /// Host and path, without the query: safe to log.
    fn place(&self) -> (&str, &str) {
        let rest = self.url.split_once("://").map_or("", |(_, rest)| rest);
        let rest = rest.split(['?', '#']).next().unwrap_or("");
        match rest.find('/') {
            Some(at) => rest.split_at(at),
            None => (rest, "/"),
        }
    }
}

impl fmt::Debug for ApiRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (host, path) = self.place();
        write!(f, "{} {host}{path}", self.method.as_str())
    }
}

/// An answer of the exchange.
#[derive(Clone)]
pub struct Reply {
    /// HTTP status.
    pub status: u16,
    headers: HashMap<String, String>,
    body: Vec<u8>,
    exchange: &'static str,
}

impl Reply {
    /// An answer made by hand, to test a decoder.
    pub fn new(exchange: &'static str, status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: HashMap::new(),
            body: body.into(),
            exchange,
        }
    }

    /// Whether the status is 2xx.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    /// A header by its lowercase name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    /// Body as bytes.
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// Body as text.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// Body as JSON, or [`ErrorKind::InvalidResponse`].
    pub fn json<T: DeserializeOwned>(&self) -> ExchangeResult<T> {
        serde_json::from_slice(&self.body).map_err(|error| {
            // The error of serde_json names the field and the place. The body
            // can hold account data, so only its first characters are shown,
            // and only when it is not JSON at all.
            let start = self.body.iter().find(|b| !b.is_ascii_whitespace());
            let not_json = !matches!(start, Some(b'{' | b'[' | b'"' | b'0'..=b'9'));
            let sample = if not_json {
                let text: String = self.text().chars().take(80).collect();
                format!(": {:?}", text.trim())
            } else {
                String::new()
            };
            ExchangeError::invalid_response(
                self.exchange,
                format!("HTTP {}: {error}{sample}", self.status),
            )
        })
    }
}

impl fmt::Debug for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HTTP {} ({} bytes)", self.status, self.body.len())
    }
}

/// A budget of requests: `requests` in every `period`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateLimit {
    /// Requests, or their weight.
    pub requests: u32,
    /// Time in which they are allowed.
    pub period: Duration,
}

impl RateLimit {
    /// `requests` per second.
    pub const fn per_second(requests: u32) -> Self {
        Self {
            requests,
            period: Duration::from_secs(1),
        }
    }

    /// `requests` per minute.
    pub const fn per_minute(requests: u32) -> Self {
        Self {
            requests,
            period: Duration::from_secs(60),
        }
    }
}

/// How long an unused connection of [`HttpClient`] stays open. The next request
/// after a longer pause waits for a new connection.
pub const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TOTAL_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_PAUSES: [Duration; 2] = [Duration::from_millis(200), Duration::from_millis(600)];
/// Pause after a rate limit without a time.
const DEFAULT_BLOCK: Duration = Duration::from_secs(1);
/// How long a read may wait for its turn. Enough for a limit that is counted
/// over 10 seconds, so that a read of many pages goes on after a pause.
const READ_PATIENCE: Duration = Duration::from_secs(10);
/// How long an order may wait for its turn. Late orders are worse than refused
/// ones.
const WRITE_PATIENCE: Duration = Duration::from_millis(250);

/// Until when nothing is sent after a limit was reached.
///
/// Reads and writes are apart: most exchanges count orders by themselves, so a
/// limit that reads have used up must not hold back an order or a cancellation.
#[derive(Debug, Default)]
struct Blocks {
    reads: Option<Instant>,
    writes: Option<Instant>,
}

impl Blocks {
    fn add(&mut self, mode: Mode, until: Instant) {
        let block = match mode {
            Mode::Read => &mut self.reads,
            Mode::Write => &mut self.writes,
        };
        *block = (*block).max(Some(until));
    }

    fn left(&self, mode: Mode, now: Instant) -> Option<Duration> {
        let until = match mode {
            Mode::Read => self.reads,
            Mode::Write => self.writes,
        };
        until
            .map(|until| until.saturating_duration_since(now))
            .filter(|wait| !wait.is_zero())
    }
}

/// The limits of one host. All accounts of the process share them, because an
/// exchange counts requests by IP address.
#[derive(Debug, Default)]
struct HostState {
    blocks: Blocks,
    /// When requests were sent and their weight, for one period, oldest first.
    sent: VecDeque<(Instant, u32)>,
}

impl HostState {
    /// Take `weight` from the budget, or say how long to wait.
    ///
    /// Reads never pass the limit, wherever the period begins: an exchange may
    /// block an address for minutes after one request too many.
    ///
    /// A write does not wait for what reads have used up. It borrows up to one
    /// more budget, and the reads after it wait longer.
    fn take(
        &mut self,
        now: Instant,
        mode: Mode,
        limit: Option<RateLimit>,
        weight: u32,
    ) -> Option<Duration> {
        if let Some(wait) = self.blocks.left(mode, now) {
            return Some(wait);
        }
        let limit = limit?;
        let left = |at: Instant| (at + limit.period).saturating_duration_since(now);
        while self.sent.front().is_some_and(|(at, _)| left(*at).is_zero()) {
            self.sent.pop_front();
        }
        let weight = weight.min(limit.requests);
        let allowed = match mode {
            Mode::Read => limit.requests,
            Mode::Write => limit.requests * 2,
        };
        let used: u32 = self.sent.iter().map(|(_, weight)| weight).sum();
        let mut missing = (used + weight).saturating_sub(allowed);
        if missing == 0 {
            self.sent.push_back((now, weight));
            return None;
        }
        for (at, weight) in &self.sent {
            missing = missing.saturating_sub(*weight);
            if missing == 0 {
                return Some(left(*at));
            }
        }
        Some(limit.period)
    }
}

static HOSTS: LazyLock<Mutex<HashMap<String, Arc<Mutex<HostState>>>>> =
    LazyLock::new(Mutex::default);

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sends the requests of one adapter. Cheap to clone.
#[derive(Clone)]
pub struct HttpClient {
    shared: Arc<Shared>,
    /// The server error that this exchange also uses for refusals.
    refusal_status: Option<u16>,
}

struct Shared {
    exchange: &'static str,
    client: reqwest::Client,
    credentials: Option<Credentials>,
    limit: Option<RateLimit>,
    total_timeout: Duration,
    /// Limits of this account, apart from the limits of the host.
    blocks: Mutex<Blocks>,
}

impl fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HttpClient({})", self.shared.exchange)
    }
}

impl HttpClient {
    /// A client for one exchange. `credentials` are only used to remove them
    /// from error messages, and to know whether there is an account.
    pub fn new(
        exchange: &'static str,
        credentials: Option<Credentials>,
        limit: Option<RateLimit>,
    ) -> ExchangeResult<Self> {
        Self::with_timeout(exchange, credentials, limit, TOTAL_TIMEOUT)
    }

    /// A client that waits `total_timeout` for an answer.
    pub fn with_timeout(
        exchange: &'static str,
        credentials: Option<Credentials>,
        limit: Option<RateLimit>,
        total_timeout: Duration,
    ) -> ExchangeResult<Self> {
        let client = reqwest::Client::builder()
            .user_agent(concat!("tradersdk/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(total_timeout)
            // A redirect would send the signed request and the key elsewhere.
            .redirect(reqwest::redirect::Policy::none())
            .tcp_nodelay(true)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build()
            .map_err(|error| {
                ExchangeError::new(
                    ErrorKind::Other,
                    exchange,
                    format!("no HTTP client: {error}"),
                )
            })?;
        Ok(Self {
            shared: Arc::new(Shared {
                exchange,
                client,
                credentials,
                limit,
                total_timeout,
                blocks: Mutex::default(),
            }),
            refusal_status: None,
        })
    }

    /// For an exchange that refuses requests with this server error, such as
    /// 500: `decode` gets those answers too. An error with a code is then the
    /// refusal of the exchange, and nothing was done. Any other answer with this
    /// status stays a server error, so `decode` must name a code only when the
    /// answer itself holds one.
    #[must_use]
    pub fn refusing_with(mut self, status: u16) -> Self {
        self.refusal_status = Some(status);
        self
    }

    /// Send a request and decode the answer.
    ///
    /// `build` is called again for every attempt, so a repeated read has a new
    /// timestamp and signature. `decode` gets every answer except a server
    /// error, see [`refusing_with`](Self::refusing_with). It returns the typed
    /// error of the exchange when the answer holds one, whatever the HTTP status
    /// is. The status 429 or 418 is a rate limit whatever `decode` makes of it;
    /// code, message and time to wait are kept.
    pub async fn send<T>(
        &self,
        mode: Mode,
        build: impl Fn() -> ExchangeResult<ApiRequest>,
        decode: impl Fn(&Reply) -> ExchangeResult<T>,
    ) -> ExchangeResult<T> {
        let mut pauses = RETRY_PAUSES.iter();
        loop {
            let error = match self.attempt(mode, build()?, &decode).await {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            let again = mode == Mode::Read
                && matches!(
                    error.kind(),
                    ErrorKind::Network | ErrorKind::Timeout | ErrorKind::Unavailable
                );
            match pauses.next() {
                Some(pause) if again => tokio::time::sleep(*pause).await,
                _ => return Err(self.scrub(error)),
            }
        }
    }

    async fn attempt<T>(
        &self,
        mode: Mode,
        request: ApiRequest,
        decode: impl Fn(&Reply) -> ExchangeResult<T>,
    ) -> ExchangeResult<T> {
        let exchange = self.shared.exchange;
        let (host, path) = request.place();
        let (host, path) = (host.to_string(), path.to_string());
        let method = request.method;
        self.wait_for_turn(mode, &host, request.weight).await?;

        let started = Instant::now();
        let answer = self.exchange_bytes(mode, request).await;
        let elapsed_us = started.elapsed().as_micros() as u64;
        let status = answer.as_ref().map_or(0, |reply| reply.status);
        tracing::debug!(exchange, method = method.as_str(), %host, %path, status, elapsed_us);
        let reply = answer?;

        if matches!(reply.status, 418 | 429) {
            // The body may say which limit it is and for how long.
            let named = decode(&reply)
                .err()
                .filter(|error| error.kind() != ErrorKind::InvalidResponse);
            let wait = named.as_ref().and_then(ExchangeError::retry_after);
            let wait = wait.max(retry_after(&reply)).unwrap_or(DEFAULT_BLOCK);
            self.block_host(&host, mode, wait);
            if reply.status == 418 {
                // The exchange has banned the address, whatever the request does.
                let other = match mode {
                    Mode::Read => Mode::Write,
                    Mode::Write => Mode::Read,
                };
                self.block_host(&host, other, wait);
            }
            let error = named.filter(|error| error.code().is_some()).map(|error| {
                error
                    .with_kind(ErrorKind::RateLimited)
                    .with_retry_after(wait)
            });
            return Err(error.unwrap_or_else(|| {
                ExchangeError::rate_limited(exchange, Some(wait)).with_code(reply.status)
            }));
        }
        let lost = |message: String| {
            ExchangeError::new(
                match mode {
                    Mode::Read => ErrorKind::Unavailable,
                    Mode::Write => ErrorKind::OutcomeUnknown,
                },
                exchange,
                message,
            )
        };
        if reply.status >= 500 || reply.status == 408 {
            let refusal = (self.refusal_status == Some(reply.status))
                .then(|| decode(&reply).err())
                .flatten()
                .filter(|error| error.code().is_some());
            if let Some(refusal) = refusal.filter(|e| e.kind() != ErrorKind::InvalidResponse) {
                return Err(self.settle(mode, refusal));
            }
            return Err(lost(format!("HTTP {}", reply.status)).with_code(reply.status));
        }
        match decode(&reply) {
            Ok(value) if reply.is_success() => Ok(value),
            Ok(_) => Err(refused(exchange, &reply)),
            Err(error) => Err(match error.kind() {
                // An error page: only the status says something.
                ErrorKind::InvalidResponse if !reply.is_success() => refused(exchange, &reply),
                _ => self.settle(mode, error),
            }),
        }
    }

    /// What the error of an answer means for the caller and for the requests
    /// that follow.
    pub(crate) fn settle(&self, mode: Mode, error: ExchangeError) -> ExchangeError {
        let error = match error.kind() {
            ErrorKind::RateLimited => {
                let wait = error.retry_after().unwrap_or(DEFAULT_BLOCK);
                lock(&self.shared.blocks).add(mode, Instant::now() + wait);
                error.with_retry_after(wait)
            }
            // The exchange took a write and did not say what became of it.
            ErrorKind::InvalidResponse | ErrorKind::Timeout | ErrorKind::Unavailable
                if mode == Mode::Write =>
            {
                error.with_kind(ErrorKind::OutcomeUnknown)
            }
            _ => error,
        };
        self.scrub(error)
    }

    async fn exchange_bytes(&self, mode: Mode, request: ApiRequest) -> ExchangeResult<Reply> {
        let shared = &self.shared;
        let method = match request.method {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
            Method::Put => reqwest::Method::PUT,
            Method::Delete => reqwest::Method::DELETE,
        };
        let mut builder = shared.client.request(method, &request.url);
        for (name, value) in &request.headers {
            builder = builder.header(*name, value);
        }
        if let Some(body) = request.body {
            builder = builder.body(body);
        }
        let failed = |error: reqwest::Error| {
            let error = error.without_url();
            let (kind, message) = if error.is_builder() {
                (ErrorKind::Other, format!("bad request: {error}"))
            } else if error.is_connect() {
                (ErrorKind::Network, source_text(&error))
            } else if mode == Mode::Write {
                (ErrorKind::OutcomeUnknown, source_text(&error))
            } else if error.is_timeout() {
                let limit = shared.total_timeout.as_millis();
                (ErrorKind::Timeout, format!("no answer in {limit} ms"))
            } else {
                (ErrorKind::Network, source_text(&error))
            };
            ExchangeError::new(kind, shared.exchange, message)
        };
        let response = builder.send().await.map_err(failed)?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_string())))
            .collect();
        let body = response.bytes().await.map_err(failed)?.to_vec();
        Ok(Reply {
            status,
            headers,
            body,
            exchange: shared.exchange,
        })
    }

    async fn wait_for_turn(&self, mode: Mode, host: &str, weight: u32) -> ExchangeResult<()> {
        let state = lock(&HOSTS).entry(host.to_string()).or_default().clone();
        self.wait_while(mode, |now| {
            self.account_blocked(mode, now)
                .or_else(|| lock(&state).take(now, mode, self.shared.limit, weight))
        })
        .await
    }

    /// Wait for the end of a rate limit of the account, or refuse to.
    pub(crate) async fn wait_for_account(&self, mode: Mode) -> ExchangeResult<()> {
        self.wait_while(mode, |now| self.account_blocked(mode, now))
            .await
    }

    fn account_blocked(&self, mode: Mode, now: Instant) -> Option<Duration> {
        lock(&self.shared.blocks).left(mode, now)
    }

    async fn wait_while(
        &self,
        mode: Mode,
        mut wait: impl FnMut(Instant) -> Option<Duration>,
    ) -> ExchangeResult<()> {
        let patience = match mode {
            Mode::Read => READ_PATIENCE,
            Mode::Write => WRITE_PATIENCE,
        };
        let deadline = Instant::now() + patience;
        loop {
            let now = Instant::now();
            match wait(now) {
                None => return Ok(()),
                Some(wait) if now + wait <= deadline => tokio::time::sleep(wait).await,
                Some(wait) => {
                    let error = ExchangeError::rate_limited(self.shared.exchange, Some(wait));
                    return Err(error.map_message(|_| "not sent, the limit is used up".into()));
                }
            }
        }
    }

    fn block_host(&self, host: &str, mode: Mode, wait: Duration) {
        let state = lock(&HOSTS).entry(host.to_string()).or_default().clone();
        lock(&state).blocks.add(mode, Instant::now() + wait);
    }

    /// Lowercase name of the exchange.
    pub(crate) fn exchange(&self) -> &'static str {
        self.shared.exchange
    }

    /// An error when the client signs for no account.
    pub(crate) fn require_credentials(&self) -> ExchangeResult<()> {
        match self.shared.credentials {
            Some(_) => Ok(()),
            None => Err(ExchangeError::no_credentials(self.shared.exchange)),
        }
    }

    pub(crate) fn scrub(&self, error: ExchangeError) -> ExchangeError {
        match &self.shared.credentials {
            Some(credentials) => error.map_message(|message| credentials.scrub(message)),
            None => error,
        }
    }
}

/// The error of an answer that only has a status.
fn refused(exchange: &'static str, reply: &Reply) -> ExchangeError {
    let kind = match reply.status {
        401 => ErrorKind::Authentication,
        403 => ErrorKind::PermissionDenied,
        _ => ErrorKind::Exchange,
    };
    ExchangeError::new(kind, exchange, format!("HTTP {}", reply.status)).with_code(reply.status)
}

/// `Retry-After` in seconds.
fn retry_after(reply: &Reply) -> Option<Duration> {
    let seconds: f64 = reply.header("retry-after")?.trim().parse().ok()?;
    (seconds.is_finite() && seconds >= 0.0)
        .then(|| Duration::from_secs_f64(seconds.clamp(0.1, 7.0 * 86_400.0)))
}

/// The deepest cause: "connection refused" says more than "error sending
/// request".
fn source_text(error: &reqwest::Error) -> String {
    let mut cause: &dyn std::error::Error = error;
    while let Some(next) = cause.source() {
        cause = next;
    }
    cause.to_string()
}

/// Percent-encode a query value (RFC 3986).
pub fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Build a query in the given order: `a=1&b=x%20y`.
pub fn query<K: AsRef<str>, V: AsRef<str>>(pairs: impl IntoIterator<Item = (K, V)>) -> String {
    let mut out = String::new();
    for (key, value) in pairs {
        if !out.is_empty() {
            out.push('&');
        }
        out.push_str(&percent_encode(key.as_ref()));
        out.push('=');
        out.push_str(&percent_encode(value.as_ref()));
    }
    out
}

#[cfg(test)]
mod tests;
