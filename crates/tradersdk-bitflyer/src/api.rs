//! Requests, signatures and what an error of bitFlyer means.

use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::Deserialize;
use tradersdk_core::exchange::*;
use tradersdk_core::http::{query, ApiRequest, HttpClient, Method, Mode, Reply};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::config::{LIMIT, NAME, ORDER_WEIGHT, REST};
use crate::time::parse_http_date_us;

#[derive(Deserialize)]
struct Failure {
    status: i64,
    error_message: String,
}

#[derive(Clone)]
pub(crate) struct Api {
    config: Arc<ExchangeConfig>,
    http: HttpClient,
    base: String,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.http_url(config.choose(NAME, REST, None)?);
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        Ok(Self {
            config: Arc::new(config),
            http,
            base,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// Read a public address.
    pub async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, &str)],
    ) -> ExchangeResult<T> {
        let url = format!("{}{}", self.base, target(path, params));
        let build = || Ok(ApiRequest::new(Method::Get, url.clone()));
        self.http.send(Mode::Read, build, |reply| read(reply)).await
    }

    /// Read a private address.
    pub async fn private<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, &str)],
    ) -> ExchangeResult<T> {
        let target = target(path, params);
        let build = || self.signed(Method::Get, &target, None);
        self.http.send(Mode::Read, build, |reply| read(reply)).await
    }

    /// Send an order, or cancel all of them. It is sent once.
    pub async fn order<T: DeserializeOwned>(
        &self,
        path: &str,
        body: String,
        decode: impl Fn(&Reply) -> ExchangeResult<T>,
    ) -> ExchangeResult<T> {
        let build = || {
            Ok(self
                .signed(Method::Post, path, Some(&body))?
                .weight(ORDER_WEIGHT))
        };
        self.http.send(Mode::Write, build, decode).await
    }

    /// Cancel one order. bitFlyer answers with nothing.
    pub async fn cancel(&self, path: &str, body: String, weight: u32) -> ExchangeResult<()> {
        let build = || Ok(self.signed(Method::Post, path, Some(&body))?.weight(weight));
        self.http.send(Mode::Write, build, done).await
    }

    /// The clock of the exchange, from the `Date` header of a public answer:
    /// there is no address for the time.
    pub async fn server_time_us(&self) -> ExchangeResult<i64> {
        let url = format!("{}/v1/gethealth", self.base);
        let build = || Ok(ApiRequest::new(Method::Get, url.clone()));
        let decode = |reply: &Reply| {
            read::<serde_json::Value>(reply)?;
            let date = reply.header("date").and_then(parse_http_date_us);
            date.ok_or_else(|| ExchangeError::invalid_response(NAME, "no time in the answer"))
        };
        self.http.send(Mode::Read, build, decode).await
    }

    /// `target` is the path with its query, exactly as it goes out.
    fn signed(
        &self,
        method: Method,
        target: &str,
        body: Option<&String>,
    ) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let timestamp = timestamp_ms().to_string();
        let signature = signature(
            credentials.api_secret.expose(),
            &timestamp,
            method,
            target,
            body.map_or("", String::as_str),
        );
        let request = ApiRequest::new(method, format!("{}{target}", self.base))
            .header("ACCESS-KEY", credentials.api_key.expose())
            .header("ACCESS-TIMESTAMP", timestamp)
            .header("ACCESS-SIGN", signature);
        Ok(match body {
            Some(body) => request.json(body.clone()),
            None => request,
        })
    }
}

/// `ACCESS-SIGN`: the time, the method, the path with its query and the body.
fn signature(secret: &str, timestamp: &str, method: Method, target: &str, body: &str) -> String {
    let text = format!("{timestamp}{}{target}{body}", method.as_str());
    hmac_sign(secret, &text)
}

fn target(path: &str, params: &[(&str, &str)]) -> String {
    match params.is_empty() {
        true => path.to_owned(),
        false => format!("{path}?{}", query(params.iter().copied())),
    }
}

/// The error that an answer holds, if it holds one. A success has no numeric
/// `status`.
fn failure(reply: &Reply) -> Option<ExchangeError> {
    let failure: Failure = serde_json::from_slice(reply.body()).ok()?;
    (failure.status < 0).then(|| refusal(failure.status, &failure.error_message))
}

/// What a code means. A code that is not listed says nothing about an order: on
/// a request that changes something its outcome stays unknown.
pub(crate) fn refusal(code: i64, message: &str) -> ExchangeError {
    let lower = message.to_lowercase();
    let kind = match code {
        -2 => ErrorKind::Unavailable,
        -100 => ErrorKind::SymbolNotFound,
        -106 | -107 | -204 => ErrorKind::OrderRejected,
        -200 => ErrorKind::InsufficientFunds,
        -208 => ErrorKind::Unavailable,
        -500 => ErrorKind::Authentication,
        -505 => ErrorKind::PermissionDenied,
        // bitFlyer documents no code for an order that does not exist.
        _ if lower.contains("order") && lower.contains("not found") => ErrorKind::OrderNotFound,
        _ => ErrorKind::Exchange,
    };
    ExchangeError::new(kind, NAME, message).with_code(code)
}

/// Whether the code proves that nothing was done.
fn refused_nothing_done(kind: ErrorKind) -> bool {
    !matches!(kind, ErrorKind::Unavailable | ErrorKind::Exchange)
}

fn read<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    match failure(reply) {
        Some(error) => Err(error),
        None => reply.json(),
    }
}

/// The answer to a request that changes something: an unlisted code, a
/// maintenance or a busy system leave its outcome unknown.
pub(crate) fn changed<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    read(reply).map_err(unknown_unless_refused)
}

fn unknown_unless_refused(error: ExchangeError) -> ExchangeError {
    let refused = error.kind() == ErrorKind::InvalidResponse
        || error.kind() == ErrorKind::RateLimited
        || refused_nothing_done(error.kind());
    match refused {
        true => error,
        false => error.with_kind(ErrorKind::OutcomeUnknown),
    }
}

/// A cancellation is taken with an empty answer.
fn done(reply: &Reply) -> ExchangeResult<()> {
    if let Some(error) = failure(reply) {
        return Err(unknown_unless_refused(error));
    }
    match reply.body().iter().all(u8::is_ascii_whitespace) {
        true => Ok(()),
        false => Err(ExchangeError::invalid_response(
            NAME,
            "an answer to a cancellation that is not empty",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected value is from `openssl dgst -sha256 -hmac secret`:
    /// bitFlyer publishes no test vector.
    #[test]
    fn a_request_is_signed_as_documented() {
        let signed = signature("secret", "1700000000", Method::Get, "/v1/me/getbalance", "");
        assert_eq!(
            signed,
            "79587a758aa701507d18db547f65f26852404ed7ed2a6a536f4229c9f0eec306"
        );
    }
}
