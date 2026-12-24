//! Sending a request to Phemex and reading what it answers.

use std::time::Duration;

use serde_json::Value;
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::{hmac_sign, timestamp_secs};

use crate::config::{HTTP, HTTP_TEST, NAME};

/// Phemex allows an address 5000 requests in 5 minutes.
const LIMIT: RateLimit = RateLimit::per_second(10);

/// How long a signed request stays valid, in seconds.
const EXPIRES_IN: u64 = 60;

/// Groups that requests are counted in. A refusal names the group that is full.
const GROUPS: [&str; 3] = ["contract", "spotorder", "others"];

/// The longest wait that is taken from a refusal.
const LONGEST_WAIT: u64 = 300;

/// Whether a request carries the signature of the account.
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
        let base = config.choose(NAME, HTTP, Some(HTTP_TEST))?;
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

    /// Read `path?query` of public data.
    pub async fn public(&self, path: &str, query: &str) -> ExchangeResult<Value> {
        self.send(Method::Get, Access::Public, path, query, None)
            .await
    }

    /// Read `path?query` of the account.
    pub async fn private(&self, path: &str, query: &str) -> ExchangeResult<Value> {
        self.send(Method::Get, Access::Signed, path, query, None)
            .await
    }

    /// Change something. Never repeated.
    pub async fn change(
        &self,
        method: Method,
        path: &str,
        query: &str,
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let body = body.map(Value::to_string);
        self.send(method, Access::Signed, path, query, body).await
    }

    async fn send(
        &self,
        method: Method,
        access: Access,
        path: &str,
        query: &str,
        body: Option<String>,
    ) -> ExchangeResult<Value> {
        let url = match query {
            "" => format!("{}{path}", self.base),
            _ => format!("{}{path}?{query}", self.base),
        };
        let mode = match method {
            Method::Get => Mode::Read,
            _ => Mode::Write,
        };
        let request = || {
            let mut request = ApiRequest::new(method, url.clone());
            if let Some(body) = &body {
                request = request.json(body.clone());
            }
            match access {
                Access::Public => Ok(request),
                Access::Signed => {
                    self.signed(request, path, query, body.as_deref().unwrap_or_default())
                }
            }
        };
        self.http.send(mode, request, decode).await
    }

    fn signed(
        &self,
        request: ApiRequest,
        path: &str,
        query: &str,
        body: &str,
    ) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let expiry = timestamp_secs() as u64 + EXPIRES_IN;
        let signature = sign(credentials.api_secret.expose(), path, query, expiry, body);
        Ok(request
            .header("x-phemex-access-token", credentials.api_key.expose())
            .header("x-phemex-request-expiry", expiry.to_string())
            .header("x-phemex-request-signature", signature))
    }
}

/// The signature covers the path, the query without its question mark, the
/// moment the request stops being valid, in seconds, and the body.
pub(crate) fn sign(secret: &str, path: &str, query: &str, expiry: u64, body: &str) -> String {
    hmac_sign(secret, &format!("{path}{query}{expiry}{body}"))
}

/// Read an answer and take the data out of its envelope.
///
/// Trading calls answer with `code`, `msg` and `data`, market data with
/// `error` and `result`, and the history lists with the list itself.
fn decode(reply: &Reply) -> ExchangeResult<Value> {
    if reply.status == 429 {
        return Err(ExchangeError::rate_limited(NAME, wait_of(reply)).with_code(429));
    }
    let success = (200..300).contains(&reply.status);
    let mut answer: Value = match reply.json() {
        Ok(answer) => answer,
        // The client names the error by the status.
        Err(_) if !success => return Ok(Value::Null),
        Err(error) => return Err(error),
    };
    let Some(object) = answer.as_object_mut() else {
        return Ok(answer);
    };
    if let Some(code) = object.get("code").and_then(Value::as_i64) {
        if code != 0 {
            let message = object.get("msg").and_then(Value::as_str);
            return Err(refusal(code, message.unwrap_or_default()));
        }
        return Ok(object.remove("data").unwrap_or_default());
    }
    if let Some(error) = object.get("error") {
        if !error.is_null() {
            let code = error.get("code").and_then(Value::as_i64).unwrap_or(-1);
            let message = error.get("message").and_then(Value::as_str);
            return Err(refusal(code, message.unwrap_or_default()));
        }
        return Ok(object.remove("result").unwrap_or_default());
    }
    Ok(answer)
}

fn wait_of(reply: &Reply) -> Option<Duration> {
    GROUPS.iter().find_map(|group| {
        let header = format!("x-ratelimit-retry-after-{group}");
        let seconds: u64 = reply.header(&header)?.trim().parse().ok()?;
        Some(Duration::from_secs(seconds.min(LONGEST_WAIT)))
    })
}

/// The error for a code of Phemex.
pub(crate) fn refusal(code: i64, message: &str) -> ExchangeError {
    ExchangeError::new(kind(code), NAME, message).with_code(code)
}

fn kind(code: i64) -> ErrorKind {
    match code {
        401 | 6012 => ErrorKind::Authentication,
        403 | 11022 => ErrorKind::PermissionDenied,
        429 => ErrorKind::RateLimited,
        // The matching engine was not reached, or an HTTP status as a code.
        11107 | 500..=599 => ErrorKind::Unavailable,
        10002 => ErrorKind::OrderNotFound,
        11001 | 11003 | 11005 | 11010 | 11082 | 11100 | 11101 | 11105 | 11106 | 116 | 117 => {
            ErrorKind::InsufficientFunds
        }
        11006 | 11013 | 11017 | 11057 | 11059 => ErrorKind::PositionNotFound,
        11027 | 11028 | 11070 => ErrorKind::SymbolNotFound,
        11053..=11056 | 11058 | 11111 | 11114 | 11115 => ErrorKind::InvalidOrder,
        100
        | 101
        | 10001
        | 10003..=10005
        | 11011
        | 11012
        | 11014
        | 11015
        | 11023
        | 11024
        | 11031..=11052
        | 11060..=11068
        | 11071
        | 11074..=11081
        | 11083..=11096
        | 11108..=11110
        | 11112
        | 11116..=11150
        | 19999 => ErrorKind::OrderRejected,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The three requests that the documentation signs, with the digests that
    /// `openssl dgst -sha256 -hmac` gives for the strings it shows.
    #[test]
    fn signs_the_requests_of_the_documentation() {
        assert_eq!(
            sign(
                "test-secret",
                "/accounts/accountPositions",
                "currency=BTC",
                1575735514,
                ""
            ),
            "67d89b9219c70d257edbb084c147b965e3bf6b420c19a5a9366b50a05f6ca196"
        );
        assert_eq!(
            sign(
                "test-secret",
                "/orders/activeList",
                "ordStatus=New&ordStatus=PartiallyFilled&ordStatus=Untriggered&symbol=BTCUSD",
                1575735951,
                ""
            ),
            "efc5ec6ed8efd6c858528330c46179aab784422fb4b02e81c154d704f1517e8a"
        );
        assert_eq!(
            sign(
                "test-secret",
                "/orders",
                "",
                1575735514,
                r#"{"symbol":"BTCUSD","clOrdID":"uuid-1573058952273","side":"Sell","priceEp":93185000,"orderQty":7,"ordType":"Limit","reduceOnly":false,"timeInForce":"GoodTillCancel","takeProfitEp":0,"stopLossEp":0}"#
            ),
            "71efd44b2b6147f75af8a5199f5dcecdc3f6a39bd1b4ac8442e5b0f0e8ce0171"
        );
        assert_eq!(
            sign(
                "test-secret",
                "/g-orders/cancel",
                "symbol=BTCUSDT&orderID=7310042&posSide=Merged",
                1575735514,
                ""
            ),
            "81c9e27239172e9712f7354101abb77e2c0d8e5411d4480cbe2ee23e256d96c3"
        );
    }

    #[test]
    fn codes_have_their_kinds() {
        assert_eq!(kind(10002), ErrorKind::OrderNotFound);
        assert_eq!(kind(11001), ErrorKind::InsufficientFunds);
        assert_eq!(kind(6012), ErrorKind::Authentication);
        assert_eq!(kind(11011), ErrorKind::OrderRejected);
        assert_eq!(kind(11095), ErrorKind::OrderRejected);
        assert_eq!(kind(11107), ErrorKind::Unavailable);
        // A code that no list names says nothing about an order.
        assert_eq!(kind(30000), ErrorKind::Exchange);
    }
}
