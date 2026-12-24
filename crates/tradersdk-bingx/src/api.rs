//! Signing, sending, and reading BingX's `{code, msg, data}` envelope.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::num;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::config::{HTTP, HTTP_TEST, NAME};

const RECV_WINDOW: &str = "5000";

const LIMIT: RateLimit = RateLimit::per_second(10);

pub(crate) type Params = Vec<(&'static str, String)>;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    /// The API key header and nothing else: the listen key calls.
    Key,
    Signed,
}

pub(crate) struct Answer<T> {
    pub data: T,
    pub time_us: Option<i64>,
}

#[derive(Deserialize)]
struct Head {
    #[serde(default, with = "num::int_opt")]
    code: Option<i64>,
    #[serde(default)]
    msg: String,
}

#[derive(Deserialize)]
struct Envelope {
    #[serde(default)]
    data: Value,
    #[serde(default, with = "num::ms_opt")]
    timestamp: Option<i64>,
}

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    /// Public calls. BingX limits them apart from the calls of the account, so
    /// too many of them must not hold an order back.
    market: HttpClient,
    account: HttpClient,
    /// Absent when this market has no test environment and one was asked for.
    base: Option<String>,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let test = match config.market_type {
            tradersdk_core::exchange::MarketType::Swap => Some(HTTP_TEST),
            tradersdk_core::exchange::MarketType::Spot => None,
        };
        // Never fall back to the real host: a call fails instead.
        let base = config
            .choose(NAME, HTTP, test)
            .ok()
            .map(|url| config.http_url(url));
        let market = HttpClient::new(NAME, None, Some(LIMIT))?;
        let account = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        Ok(Self {
            config,
            market,
            account,
            base,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    pub async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: Params,
    ) -> ExchangeResult<Answer<T>> {
        self.call(Method::Get, Access::Public, path, params).await
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str, params: Params) -> ExchangeResult<T> {
        Ok(self
            .call(Method::Get, Access::Signed, path, params)
            .await?
            .data)
    }

    pub async fn post<T: DeserializeOwned>(&self, path: &str, params: Params) -> ExchangeResult<T> {
        Ok(self
            .call(Method::Post, Access::Signed, path, params)
            .await?
            .data)
    }

    pub async fn delete<T: DeserializeOwned>(
        &self,
        path: &str,
        params: Params,
    ) -> ExchangeResult<T> {
        Ok(self
            .call(Method::Delete, Access::Signed, path, params)
            .await?
            .data)
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        access: Access,
        path: &str,
        params: Params,
    ) -> ExchangeResult<Answer<T>> {
        let mode = match method {
            Method::Get => Mode::Read,
            _ => Mode::Write,
        };
        let request = || self.request(method, access, path, &params);
        let decode = |reply: &Reply| {
            check(reply, path, mode)?;
            let envelope: Envelope = reply.json()?;
            let data = T::deserialize(envelope.data).map_err(|error| {
                ExchangeError::invalid_response(NAME, format!("{path}: {error}"))
            })?;
            Ok(Answer {
                data,
                time_us: envelope.timestamp,
            })
        };
        let http = match access {
            Access::Public => &self.market,
            Access::Key | Access::Signed => &self.account,
        };
        http.send(mode, request, decode).await
    }

    /// The private stream's key. These answers have no envelope.
    pub async fn listen_key(&self) -> ExchangeResult<String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Key {
            listen_key: String,
        }
        let path = LISTEN_KEY;
        let request = || self.request(Method::Post, Access::Key, path, &Vec::new());
        let decode = |reply: &Reply| {
            check(reply, path, Mode::Write)?;
            let key: Key = reply.json()?;
            Ok(key.listen_key)
        };
        self.account.send(Mode::Write, request, decode).await
    }

    pub async fn renew_listen_key(&self, key: &str) -> ExchangeResult<()> {
        let path = LISTEN_KEY;
        let params = vec![("listenKey", key.to_owned())];
        let request = || self.request(Method::Put, Access::Key, path, &params);
        let decode = |reply: &Reply| {
            // Success has an empty body.
            if reply.status < 300 && reply.text().trim().is_empty() {
                return Ok(());
            }
            check(reply, path, Mode::Write)
        };
        self.account.send(Mode::Write, request, decode).await
    }

    fn request(
        &self,
        method: Method,
        access: Access,
        path: &str,
        params: &Params,
    ) -> ExchangeResult<ApiRequest> {
        let base = self.base.as_deref().ok_or_else(|| {
            ExchangeError::unsupported(NAME, "this market has no test environment")
        })?;
        let mut params = params.clone();
        let credentials = match access {
            Access::Public => None,
            _ => Some(self.config.require_credentials(NAME)?),
        };
        if access != Access::Key {
            params.push(("timestamp", timestamp_ms().to_string()));
        }
        if access == Access::Signed {
            params.push(("recvWindow", RECV_WINDOW.to_owned()));
        }
        params.sort_by(|a, b| a.0.cmp(b.0));
        let mut query = encode(&params);
        if let (Access::Signed, Some(credentials)) = (access, credentials) {
            // The signature covers the values as they are, not as the URL spells them.
            let signature = hmac_sign(credentials.api_secret.expose(), &join(&params));
            query.push_str("&signature=");
            query.push_str(&signature);
        }
        let url = match query.as_str() {
            "" => format!("{base}{path}"),
            _ => format!("{base}{path}?{query}"),
        };
        let request = ApiRequest::new(method, url);
        Ok(match credentials {
            Some(credentials) => request.header("X-BX-APIKEY", credentials.api_key.expose()),
            None => request,
        })
    }
}

const LISTEN_KEY: &str = "/openApi/user/auth/userDataStream";

fn join(params: &Params) -> String {
    let pairs: Vec<String> = params.iter().map(|(k, v)| format!("{k}={v}")).collect();
    pairs.join("&")
}

fn encode(params: &Params) -> String {
    let pairs: Vec<String> = params
        .iter()
        .map(|(k, v)| format!("{k}={}", percent_encode(v)))
        .collect();
    pairs.join("&")
}

/// Fails for a refusal, which BingX sends with HTTP 200 as often as not.
fn check(reply: &Reply, path: &str, mode: Mode) -> ExchangeResult<()> {
    let head: Head = match reply.json() {
        Ok(head) => head,
        Err(_) if reply.status == 429 || reply.status == 418 => {
            return Err(ExchangeError::rate_limited(NAME, retry_after(reply, "")));
        }
        Err(error) => return Err(error),
    };
    let code = head.code.unwrap_or(0);
    if code == 0 && reply.status < 300 {
        return Ok(());
    }
    let message = match reply.status {
        200 => head.msg.clone(),
        status => format!("HTTP {status}: {}", head.msg),
    };
    let mut error = refusal(code, &message, path, mode);
    if reply.status == 429 || reply.status == 418 {
        error = error.with_kind(ErrorKind::RateLimited);
    }
    if error.is_rate_limited() {
        if let Some(wait) = retry_after(reply, &head.msg) {
            error = error.with_retry_after(wait);
        } else if mode == Mode::Read && reply.status < 300 {
            // A few calls at once get this with most of the limit left, and the
            // next call passes. Core repeats a read that was unavailable.
            error = error.with_kind(ErrorKind::Unavailable);
        }
    }
    Err(error)
}

/// The `Retry-After` header, or the unblock time 109429 writes into its text.
fn retry_after(reply: &Reply, message: &str) -> Option<Duration> {
    if let Some(seconds) = reply.header("retry-after").and_then(|v| v.parse().ok()) {
        return Some(Duration::from_secs(seconds));
    }
    let at: i64 = message
        .split(|c: char| !c.is_ascii_digit())
        .find(|digits| digits.len() == 13)?
        .parse()
        .ok()?;
    u64::try_from(at - timestamp_ms())
        .ok()
        .map(Duration::from_millis)
}

pub(crate) fn refusal(code: i64, message: &str, path: &str, mode: Mode) -> ExchangeError {
    ExchangeError::new(kind(code, message, path, mode), NAME, message).with_code(code)
}

fn kind(code: i64, message: &str, path: &str, mode: Mode) -> ErrorKind {
    let text = message.to_lowercase();
    let order = path.contains("/trade/");
    match code {
        100_001 | 100_412 | 100_413 | 100_421 => ErrorKind::Authentication,
        100_004 | 100_419 => ErrorKind::PermissionDenied,
        100_410 | 109_429 => ErrorKind::RateLimited,
        100_202 | 101_204 | 101_206 | 101_212 | 101_253 => ErrorKind::InsufficientFunds,
        // The exchange gave up part way: an order may or may not exist.
        100_500 | 101_500 | 101_505 | 104_500 | 106_500 | 109_500 | 109_501 | 109_702 => match mode
        {
            Mode::Write => ErrorKind::OutcomeUnknown,
            Mode::Read => ErrorKind::Unavailable,
        },
        80_016 | 100_404 | 101_425 | 109_404 | 109_421 if order => ErrorKind::OrderNotFound,
        100_400 if order && (text.contains("not exist") || text.contains("not found")) => {
            ErrorKind::OrderNotFound
        }
        109_425 => ErrorKind::SymbolNotFound,
        100_400 | 109_400 if text.contains("symbol") && text.contains("not exist") => {
            ErrorKind::SymbolNotFound
        }
        80_014 | 101_202 | 101_211 => ErrorKind::InvalidOrder,
        100_400 | 109_400 if order && mode == Mode::Write => ErrorKind::InvalidOrder,
        101_215 | 101_290 | 101_400 | 101_415 | 101_481 | 109_415 | 110_280 => {
            ErrorKind::OrderRejected
        }
        _ => ErrorKind::Exchange,
    }
}

/// Whether a refusal says the account's position mode is not the one we assumed.
pub(crate) fn about_position_mode(error: &ExchangeError) -> bool {
    error.to_string().to_lowercase().contains("positionside")
}
