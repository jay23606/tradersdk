//! Sending a request to WEEX and reading what it answers.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::Value;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, MarketType,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};

use crate::config::{FUTURES_HTTP, NAME, SIM_HTTP, SPOT_HTTP};

/// WEEX allows an address a weight of 500 in 10 seconds.
const LIMIT: RateLimit = RateLimit {
    requests: 500,
    period: Duration::from_secs(10),
};

/// How long an address that went over the limit is refused.
const BLOCK: Duration = Duration::from_secs(10);

/// Orders are made and cancelled under these paths.
const ORDER_PATHS: [&str; 4] = [
    "/capi/v3/order",
    "/capi/v3/algoOrder",
    "/api/v3/order",
    "/api/v3/openOrders",
];

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// The HTTP API of one market.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    /// `None` for the spot test network, which does not exist.
    base: Option<String>,
}

/// The address of the market, or `None` when it has no test network.
fn host(config: &ExchangeConfig) -> Option<&'static str> {
    match (config.market_type, config.testnet) {
        (MarketType::Swap, false) => Some(FUTURES_HTTP),
        (MarketType::Spot, false) => Some(SPOT_HTTP),
        (MarketType::Swap, true) => Some(SIM_HTTP),
        (MarketType::Spot, true) => None,
    }
}

impl Api {
    /// An error when the market has no test network and one is asked for.
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let live = match config.market_type {
            MarketType::Swap => FUTURES_HTTP,
            MarketType::Spot => SPOT_HTTP,
        };
        config.choose(NAME, live, host(&config).filter(|_| config.testnet))?;
        Self::unchecked(config)
    }

    /// The same, but for the spot test network every request fails instead.
    pub fn unchecked(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = host(&config).map(|host| config.http_url(host));
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        Ok(Self { config, http, base })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    fn base(&self) -> ExchangeResult<&str> {
        self.base
            .as_deref()
            .ok_or_else(|| ExchangeError::unsupported(NAME, "a spot test network"))
    }

    fn url(&self, path: &str, query: &str) -> ExchangeResult<String> {
        let base = self.base()?;
        Ok(match query {
            "" => format!("{base}{path}"),
            _ => format!("{base}{path}?{query}"),
        })
    }

    /// Read `path?query`.
    pub async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        query: &str,
        weight: u32,
    ) -> ExchangeResult<T> {
        let url = self.url(path, query)?;
        let request = || {
            let request = ApiRequest::new(Method::Get, url.clone()).weight(weight);
            match access {
                Access::Public => Ok(request),
                Access::Signed => self.signed(request, "GET", path, query, ""),
            }
        };
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Read, request, decode).await
    }

    /// Change something with a body. Never repeated.
    pub async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
        weight: u32,
    ) -> ExchangeResult<T> {
        let url = self.url(path, "")?;
        let body = body.to_string();
        let request = || {
            let request = ApiRequest::new(Method::Post, url.clone())
                .json(body.clone())
                .weight(weight);
            self.signed(request, "POST", path, "", &body)
        };
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Write, request, decode).await
    }

    /// Cancel what the query names. Never repeated.
    pub async fn delete<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &str,
        weight: u32,
    ) -> ExchangeResult<T> {
        let url = self.url(path, query)?;
        let request = || {
            let request = ApiRequest::new(Method::Delete, url.clone())
                .header("Content-Type", "application/json")
                .weight(weight);
            self.signed(request, "DELETE", path, query, "")
        };
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Write, request, decode).await
    }

    fn signed(
        &self,
        request: ApiRequest,
        method: &str,
        path: &str,
        query: &str,
        body: &str,
    ) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let time = timestamp_ms().to_string();
        let secret = credentials.api_secret.expose();
        let signature = sign(secret, &time, method, path, query, body);
        let passphrase = credentials.passphrase.as_ref();
        Ok(request
            .header("ACCESS-KEY", credentials.api_key.expose())
            .header("ACCESS-SIGN", signature)
            .header("ACCESS-PASSPHRASE", passphrase.map_or("", |p| p.expose()))
            .header("ACCESS-TIMESTAMP", time))
    }
}

/// HMAC-SHA256 of time, method, path, query and body, in base64.
pub(crate) fn sign(
    secret: &str,
    time: &str,
    method: &str,
    path: &str,
    query: &str,
    body: &str,
) -> String {
    let mark = if query.is_empty() { "" } else { "?" };
    hmac_sign_base64(secret, &format!("{time}{method}{path}{mark}{query}{body}"))
}

/// A refusal is `{"code":..,"msg":..}`. Code 200 says success.
fn decode<T: DeserializeOwned>(reply: &Reply, path: &str) -> ExchangeResult<T> {
    if reply.status == 429 {
        return Err(ExchangeError::rate_limited(NAME, Some(BLOCK)));
    }
    let value: Value = reply.json()?;
    if let (Some(code), Some(message)) = (value.get("code"), value.get("msg")) {
        let code = text(code);
        if code != "200" && code != "0" {
            let message = message.as_str().unwrap_or_default();
            return Err(refusal(&code, message, path));
        }
    }
    if !(200..300).contains(&reply.status) {
        let message = format!("status {} from {path}", reply.status);
        return Err(ExchangeError::new(ErrorKind::Exchange, NAME, message));
    }
    serde_json::from_value(value)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("{path}: {error}")))
}

fn text(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

/// The error for a code of WEEX. A code is a number, or a name in the answers
/// about single orders.
pub(crate) fn refusal(code: &str, message: &str, path: &str) -> ExchangeError {
    let error =
        ExchangeError::new(kind(code, message, path), NAME, message).with_code(code.to_owned());
    match error.is_rate_limited() {
        true => error.with_retry_after(BLOCK),
        false => error,
    }
}

fn kind(code: &str, message: &str, path: &str) -> ErrorKind {
    let lower = message.to_lowercase();
    // Sent with code -1054, which says nothing.
    if lower.contains("amount not enough") {
        return ErrorKind::InsufficientFunds;
    }
    let Ok(number) = code.parse::<i64>() else {
        return named_kind(code);
    };
    let of_order = ORDER_PATHS.contains(&path);
    match number {
        // The request may have been carried out.
        -1000 | -1054 => ErrorKind::Unavailable,
        -1044..=-1040 | -1049 | -1047 | -1046 => ErrorKind::Authentication,
        -1053..=-1050 | -1058..=-1055 | -1060 | -1190 | -1192 | -3236 | -3235 => {
            ErrorKind::PermissionDenied
        }
        -1059 => ErrorKind::RateLimited,
        -1121 | -2007 | -3613 => ErrorKind::SymbolNotFound,
        -2200 | -2202 | -2203 | -3200 => ErrorKind::OrderNotFound,
        -1117..=-1115 | -1160 | -1180 | -2201 | -3007 | -3006 | -3201 | -3313 => {
            ErrorKind::InvalidOrder
        }
        -1142 if message.contains("'symbol'") => ErrorKind::SymbolNotFound,
        -1142 | -1141 | -1140 | -1128 if of_order => ErrorKind::InvalidOrder,
        _ => ErrorKind::Exchange,
    }
}

fn named_kind(code: &str) -> ErrorKind {
    let code = code.to_uppercase();
    if code.contains("ORDER_NOT_FOUND") || code.contains("ORDER_NOT_EXIST") {
        ErrorKind::OrderNotFound
    } else if code.contains("NOT_ENOUGH") || code.contains("INSUFFICIENT_BALANCE") {
        ErrorKind::InsufficientFunds
    } else {
        ErrorKind::OrderRejected
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected values were made with
    /// `openssl dgst -sha256 -hmac secret -binary | base64`.
    #[test]
    fn the_signature_is_the_documented_one() {
        let signature = sign(
            "secret",
            "1700000000000",
            "GET",
            "/capi/v3/account/balance",
            "",
            "",
        );
        assert_eq!(signature, "AVQt2sp8/6pN1xfQgvItC8xgqR8Zy/LNPQrjcJ92K4w=");
        let signature = sign(
            "secret",
            "1700000000000",
            "POST",
            "/api/v3/order",
            "",
            r#"{"symbol":"BTCUSDT"}"#,
        );
        assert_eq!(signature, "lQWc/V8xIVAwkPdV+IPkVnmNy/pBT4AB8D8Z3Ip7pFM=");
        let signature = sign(
            "secret",
            "1700000000000",
            "DELETE",
            "/capi/v3/order",
            "orderId=1",
            "",
        );
        assert_eq!(signature, "AOzbQ/2sieEbqMchymSX2nzm7ByJQ9vqzrWYlOokxrY=");
    }

    #[test]
    fn codes_have_their_kinds() {
        let order = "/capi/v3/order";
        let kinds = [
            ("-1054", "System error", ErrorKind::Unavailable),
            (
                "-1054",
                "FAILED_PRECONDITION: Move margin available amount not enough.",
                ErrorKind::InsufficientFunds,
            ),
            ("-1049", "", ErrorKind::Authentication),
            ("-1046", "", ErrorKind::Authentication),
            ("-1052", "", ErrorKind::PermissionDenied),
            ("-1059", "", ErrorKind::RateLimited),
            (
                "-1142",
                "Parameter 'symbol' is invalid.",
                ErrorKind::SymbolNotFound,
            ),
            (
                "-1142",
                "Parameter 'price' is invalid.",
                ErrorKind::InvalidOrder,
            ),
            ("-1160", "", ErrorKind::InvalidOrder),
            ("-2200", "", ErrorKind::OrderNotFound),
            ("-3200", "", ErrorKind::OrderNotFound),
            ("-9999", "", ErrorKind::Exchange),
            ("FAILED_ORDER_NOT_FOUND", "", ErrorKind::OrderNotFound),
        ];
        for (code, message, expected) in kinds {
            let error = refusal(code, message, order);
            assert_eq!(error.kind(), expected, "{code} {message}");
            assert_eq!(error.code(), Some(code));
        }
        let elsewhere = refusal("-1140", "limit", "/capi/v3/openOrders");
        assert_eq!(elsewhere.kind(), ErrorKind::Exchange);
    }
}
