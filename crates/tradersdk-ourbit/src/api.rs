//! Sending a request to Ourbit and reading what it answers.
//!
//! Spot and futures are two APIs with their own signatures, envelopes and
//! error codes.

use std::fmt::Display;

use serde::de::DeserializeOwned;
use serde_json::Value;
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::config::{FUTURES_HTTP, NAME, SPOT_HTTP};

/// Ourbit documents no limits for contracts. MEXC, whose API it is, limits each
/// call on its own, the tightest to 20 requests in 2 seconds.
const LIMIT: RateLimit = RateLimit::per_second(10);

/// How long a signed spot request stays valid, in milliseconds.
const RECV_WINDOW: &str = "5000";

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        Ok(Self { config, http })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The address of `path`. A test account has none, so that it cannot reach
    /// the live market by mistake.
    fn url(&self, path: &str) -> ExchangeResult<String> {
        let host = match path.starts_with("/api/v3/") {
            true => SPOT_HTTP,
            false => FUTURES_HTTP,
        };
        let base = self.config.choose(NAME, host, None)?;
        Ok(format!("{}{path}", self.config.http_url(base)))
    }

    /// A spot request. Parameters travel in the query, also for POST and
    /// DELETE.
    pub async fn spot<T: DeserializeOwned>(
        &self,
        method: Method,
        mode: Mode,
        access: Access,
        path: &str,
        params: &[(&str, String)],
    ) -> ExchangeResult<T> {
        let query = encode(params);
        let request = || {
            let mut url = self.url(path)?;
            let mut query = query.clone();
            let mut headers = None;
            if access == Access::Signed {
                let credentials = self.config.require_credentials(NAME)?;
                let secret = credentials.api_secret.expose();
                query = spot_query(secret, &query, timestamp_ms());
                headers = Some(credentials.api_key.expose().to_owned());
            }
            if !query.is_empty() {
                url = format!("{url}?{query}");
            }
            let request = ApiRequest::new(method, url);
            Ok(match headers {
                Some(key) => request
                    .header("X-OURBIT-APIKEY", key)
                    .header("Content-Type", "application/json"),
                None => request,
            })
        };
        let decode = |reply: &Reply| decode_spot(reply, path);
        self.http.send(mode, request, decode).await
    }

    /// Read from the futures API.
    pub async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        params: &[(&str, String)],
    ) -> ExchangeResult<T> {
        // The signature is over the parameters in the order of their names.
        let mut params = params.to_vec();
        params.sort_by(|a, b| a.0.cmp(b.0));
        let query = encode(&params);
        let request = || {
            let mut url = self.url(path)?;
            if !query.is_empty() {
                url = format!("{url}?{query}");
            }
            let request = ApiRequest::new(Method::Get, url);
            match access {
                Access::Public => Ok(request),
                Access::Signed => self.signed_futures(request, &query),
            }
        };
        let decode = |reply: &Reply| decode_futures(reply, path);
        self.http.send(Mode::Read, request, decode).await
    }

    /// Change something on futures. Never repeated.
    pub async fn post<T: DeserializeOwned>(&self, path: &str, body: &Value) -> ExchangeResult<T> {
        let body = body.to_string();
        let request = || {
            let request = ApiRequest::new(Method::Post, self.url(path)?).json(body.clone());
            self.signed_futures(request, &body)
        };
        let decode = |reply: &Reply| decode_futures(reply, path);
        self.http.send(Mode::Write, request, decode).await
    }

    fn signed_futures(&self, request: ApiRequest, params: &str) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let key = credentials.api_key.expose();
        let time = timestamp_ms().to_string();
        let signature = futures_signature(key, credentials.api_secret.expose(), &time, params);
        Ok(request
            .header("ApiKey", key)
            .header("Request-Time", time)
            .header("Signature", signature)
            .header("Content-Type", "application/json"))
    }
}

/// The query of a signed spot request: the parameters, the time and the
/// HMAC-SHA256 of both.
fn spot_query(secret: &str, params: &str, time: impl Display) -> String {
    let separator = if params.is_empty() { "" } else { "&" };
    let query = format!("{params}{separator}timestamp={time}&recvWindow={RECV_WINDOW}");
    let signature = hmac_sign(secret, &query);
    format!("{query}&signature={signature}")
}

/// HMAC-SHA256 over the key, the time and the parameters, in hex.
pub(crate) fn futures_signature(key: &str, secret: &str, time: &str, params: &str) -> String {
    hmac_sign(secret, &format!("{key}{time}{params}"))
}

fn encode(params: &[(&str, String)]) -> String {
    params
        .iter()
        .map(|(name, value)| format!("{name}={}", percent_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

/// The code and the message of an answer, when it has them.
fn envelope(body: &Value) -> (Option<i64>, String) {
    let code = body.get("code").and_then(|code| match code {
        Value::String(text) => text.parse().ok(),
        other => other.as_i64(),
    });
    let message = body
        .get("msg")
        .or_else(|| body.get("message"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    (code, message)
}

fn failed(
    reply: &Reply,
    path: &str,
    kind: ErrorKind,
    code: Option<i64>,
    message: &str,
) -> ExchangeError {
    let message = match message {
        "" => format!("HTTP {} on {path}", reply.status),
        _ => format!("{message} (HTTP {} on {path})", reply.status),
    };
    let mut error = ExchangeError::new(kind, NAME, message);
    if let Some(code) = code {
        error = error.with_code(code.to_string());
    }
    error
}

fn by_status(status: u16) -> ErrorKind {
    match status {
        401 => ErrorKind::Authentication,
        403 => ErrorKind::PermissionDenied,
        418 | 429 => ErrorKind::RateLimited,
        500..=599 => ErrorKind::Unavailable,
        _ => ErrorKind::Exchange,
    }
}

fn unreadable(reply: &Reply, path: &str) -> ExchangeError {
    if !reply.is_success() {
        return failed(reply, path, by_status(reply.status), None, "");
    }
    ExchangeError::invalid_response(NAME, format!("not an answer of {path}"))
}

fn parse<T: DeserializeOwned>(value: Value, path: &str) -> ExchangeResult<T> {
    serde_json::from_value(value)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("{path}: {error}")))
}

/// Spot answers with the data itself, and with `code` and `msg` when it fails.
fn decode_spot<T: DeserializeOwned>(reply: &Reply, path: &str) -> ExchangeResult<T> {
    let Ok(body) = serde_json::from_slice::<Value>(reply.body()) else {
        return Err(unreadable(reply, path));
    };
    let (code, message) = envelope(&body);
    let refused = code.filter(|code| !matches!(code, 0 | 200));
    if refused.is_some() || !reply.is_success() {
        let kind = match refused.and_then(spot_kind) {
            Some(kind) => kind,
            None if reply.is_success() => ErrorKind::Exchange,
            None => by_status(reply.status),
        };
        return Err(failed(reply, path, kind, refused, &message));
    }
    parse(body, path)
}

/// Futures wrap everything in `success`, `code` and `data`.
fn decode_futures<T: DeserializeOwned>(reply: &Reply, path: &str) -> ExchangeResult<T> {
    let Ok(mut body) = serde_json::from_slice::<Value>(reply.body()) else {
        return Err(unreadable(reply, path));
    };
    let (code, message) = envelope(&body);
    match body.get("success").and_then(Value::as_bool) {
        Some(true) if reply.is_success() => {
            let data = body.get_mut("data").map(Value::take).unwrap_or(Value::Null);
            parse(data, path)
        }
        Some(_) => {
            let kind = code
                .and_then(|code| futures_kind(code, path))
                .unwrap_or_else(|| by_status(reply.status));
            Err(failed(reply, path, kind, code, &message))
        }
        None => Err(match code {
            Some(code) if !matches!(code, 0 | 200) => {
                let kind = futures_kind(code, path).unwrap_or_else(|| by_status(reply.status));
                failed(reply, path, kind, Some(code), &message)
            }
            _ => unreadable(reply, path),
        }),
    }
}

/// The documented codes of the spot calls this crate makes.
fn spot_kind(code: i64) -> Option<ErrorKind> {
    Some(match code {
        400 | 401 | 602 | 10072 | 700001 | 700002 => ErrorKind::Authentication,
        26 | 403 | 30020 | 700006 | 700007 | 70011 => ErrorKind::PermissionDenied,
        418 | 429 => ErrorKind::RateLimited,
        500 | 503 | 504 => ErrorKind::Unavailable,
        10007 | 30014 | 30021 | -1121 => ErrorKind::SymbolNotFound,
        2005 | 10101 | 30004 | 30005 => ErrorKind::InsufficientFunds,
        -2013 | -2011 => ErrorKind::OrderNotFound,
        10095..=10098
        | 10102
        | 30001..=30003
        | 30010
        | 30016
        | 30018
        | 30019
        | 30025..=30029
        | 30032
        | 30041 => ErrorKind::InvalidOrder,
        _ => return None,
    })
}

/// The documented codes of the futures calls this crate makes.
pub(crate) fn futures_kind(code: i64, path: &str) -> Option<ErrorKind> {
    Some(match code {
        401 | 402 | 602 | 1000 | 10072 => ErrorKind::Authentication,
        406 | 511 | 701..=704 | 6001 | 6002 | 6026..=6028 => ErrorKind::PermissionDenied,
        500 | 501 | 503 | 504 | 604 | 801 | 3016..=3019 | 9999 => ErrorKind::Unavailable,
        429 | 510 | 2036 | 2037 => ErrorKind::RateLimited,
        1001 => ErrorKind::SymbolNotFound,
        2040 | 2041 => ErrorKind::OrderNotFound,
        2005 | 2044 | 8012 => ErrorKind::InsufficientFunds,
        // "Parameter error": the order is wrong where an order was sent.
        600 if path.starts_with("/api/v1/private/order/") => ErrorKind::InvalidOrder,
        1002
        | 1004
        | 2001..=2004
        | 2006..=2009
        | 2011
        | 2015
        | 2021
        | 2022
        | 2025
        | 2028..=2033
        | 2035
        | 2042
        | 2043
        | 2051..=2053
        | 2055
        | 2057
        | 7002..=7005
        | 7008 => ErrorKind::InvalidOrder,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tradersdk_core::exchange::MarketType;

    /// The vector was computed with openssl:
    /// `printf %s 'mx0key1700000000000symbol=BTC_USDT' | openssl dgst -sha256 -hmac secret`.
    #[test]
    fn futures_are_signed_over_key_time_and_parameters() {
        assert_eq!(
            futures_signature("mx0key", "secret", "1700000000000", "symbol=BTC_USDT"),
            "2d164d4b7154f8c66a3b8496b537c809c33a0e1d69025ab66e3aff432b36224b"
        );
    }

    /// The key and the parameters are the example of the spot documentation,
    /// which shows no result: the signature was computed with openssl,
    /// `printf %s "$query" | openssl dgst -sha256 -hmac "$secret"`.
    #[test]
    fn spot_is_signed_over_the_query() {
        let params = "symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=1&price=11";
        assert_eq!(
            spot_query(
                "45d0b3c26f2644f19bfb98b07741b2f5",
                params,
                1_644_489_390_087_i64
            ),
            format!(
                "{params}&timestamp=1644489390087&recvWindow=5000&signature=\
                 cde30661a0504b2b922f1b00c74dc328308279854bb4899494e675e87a61f452"
            )
        );
    }

    #[test]
    fn each_api_has_its_host() {
        let api = Api::new(ExchangeConfig::new(MarketType::Swap)).unwrap();
        assert_eq!(
            api.url("/api/v1/contract/ping").unwrap(),
            "https://futures.ourbit.com/api/v1/contract/ping"
        );
        assert_eq!(
            api.url("/api/v3/time").unwrap(),
            "https://api.ourbit.com/api/v3/time"
        );
    }

    #[test]
    fn a_code_is_read_as_a_number_or_a_string() {
        let body = serde_json::json!({"code": "30004", "msg": "Insufficient position"});
        assert_eq!(envelope(&body).0, Some(30004));
        assert_eq!(spot_kind(30004), Some(ErrorKind::InsufficientFunds));
    }

    #[test]
    fn a_parameter_error_is_an_order_error_only_on_orders() {
        let order = "/api/v1/private/order/submit";
        assert_eq!(futures_kind(600, order), Some(ErrorKind::InvalidOrder));
        assert_eq!(futures_kind(600, "/api/v1/contract/detail"), None);
    }
}
