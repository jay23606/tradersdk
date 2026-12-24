//! Sending a request to Gate and reading what it answers.

use std::time::Duration;

use hmac::{Hmac, Mac};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha512};
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, MarketType, OrderSocket,
};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::utils::{timestamp_ms, timestamp_us};

use crate::config::{HTTP, HTTP_TEST, NAME, ROOT, SETTLES};
use crate::orders::{self, Protocol};

/// Gate allows 200 requests in 10 seconds to each public endpoint.
const LIMIT: RateLimit = RateLimit::per_second(20);

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// The HTTP API and the order WebSockets.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    /// The connections that take orders, by settlement coin: `None` on the spot
    /// market, the USDT one first on the contracts.
    orders: Vec<(Option<&'static str>, OrderSocket)>,
}

/// One request. The path is the part after [`ROOT`].
pub(crate) struct Call {
    method: Method,
    access: Access,
    path: String,
    query: Vec<(&'static str, String)>,
    body: Option<Value>,
}

impl Call {
    fn new(method: Method, access: Access, path: impl Into<String>) -> Self {
        Self {
            method,
            access,
            path: path.into(),
            query: Vec::new(),
            body: None,
        }
    }

    pub fn public(path: impl Into<String>) -> Self {
        Self::new(Method::Get, Access::Public, path)
    }

    pub fn get(path: impl Into<String>) -> Self {
        Self::new(Method::Get, Access::Signed, path)
    }

    pub fn post(path: impl Into<String>) -> Self {
        Self::new(Method::Post, Access::Signed, path)
    }

    pub fn put(path: impl Into<String>) -> Self {
        Self::new(Method::Put, Access::Signed, path)
    }

    pub fn delete(path: impl Into<String>) -> Self {
        Self::new(Method::Delete, Access::Signed, path)
    }

    pub fn query(mut self, name: &'static str, value: impl ToString) -> Self {
        self.query.push((name, value.to_string()));
        self
    }

    pub fn body(mut self, body: Value) -> Self {
        self.body = Some(body);
        self
    }
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, Some(HTTP_TEST))?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let settles = match config.market_type {
            MarketType::Spot => vec![None],
            MarketType::Swap => SETTLES.into_iter().map(Some).collect(),
        };
        let orders = settles
            .into_iter()
            .filter(|settle| orders::address(*settle, config.testnet).is_some())
            .map(|settle| {
                let protocol = Protocol {
                    config: config.clone(),
                    settle,
                };
                (settle, OrderSocket::new(&http, protocol))
            })
            .collect();
        Ok(Self {
            http,
            base: config.http_url(base),
            config,
            orders,
        })
    }

    /// Open the order WebSocket of the spot market, or that of the USDT
    /// contracts. Those of other coins open with their first order.
    pub async fn connect_orders(&self) -> ExchangeResult<()> {
        match self.orders.first() {
            Some((_, socket)) => socket.open().await,
            None => Err(ExchangeError::unsupported(NAME, "no order WebSocket")),
        }
    }

    /// Ask the order WebSocket of a settlement coin, `None` for spot, about one
    /// order. `name` is the end of the channel, `param` what the HTTP API takes.
    ///
    /// `None` means that Gate has not got the request. Send it over HTTP then.
    pub async fn over_socket<T: DeserializeOwned>(
        &self,
        settle: Option<&str>,
        name: &str,
        param: &Value,
    ) -> Option<ExchangeResult<T>> {
        let (_, socket) = self.orders.iter().find(|(coin, _)| *coin == settle)?;
        let channel = orders::channel(self.config.market_type, name);
        let build = |id: &str| Ok(orders::request(id, &channel, param));
        socket.call(build, orders::decode).await
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// Send a request. A read is one of `GET`, everything else is never repeated.
    pub async fn send<T: DeserializeOwned>(&self, call: &Call) -> ExchangeResult<T> {
        let path = format!("{ROOT}{}", call.path);
        // The signature covers the query as it is, the address has it encoded.
        let plain = join(&call.query, str::to_owned);
        let encoded = join(&call.query, |value| percent_encode(value).to_string());
        let url = match encoded.as_str() {
            "" => format!("{}{path}", self.base),
            _ => format!("{}{path}?{encoded}", self.base),
        };
        let body = call.body.as_ref().map(Value::to_string);
        let futures = call.path.starts_with("/futures/");
        let request = || {
            let mut request = ApiRequest::new(call.method, url.clone());
            if let Some(body) = &body {
                request = request.json(body.clone());
            }
            // Without this the sizes of contracts with decimals are cut.
            if futures {
                request = request.header("X-Gate-Size-Decimal", "1");
            }
            if call.access == Access::Public {
                return Ok(request);
            }
            let credentials = self.config.require_credentials(NAME)?;
            let secret = credentials.api_secret.expose();
            let time = timestamp_ms() / 1_000;
            let signature = sign(
                secret,
                call.method.as_str(),
                &path,
                &plain,
                body.as_deref().unwrap_or(""),
                time,
            );
            Ok(request
                .header("KEY", credentials.api_key.expose())
                .header("Timestamp", time.to_string())
                .header("SIGN", signature))
        };
        let mode = match call.method {
            Method::Get => Mode::Read,
            _ => Mode::Write,
        };
        self.http.send(mode, request, decode).await
    }
}

fn join(query: &[(&str, String)], value: impl Fn(&str) -> String) -> String {
    let pairs: Vec<String> = query
        .iter()
        .map(|(name, text)| format!("{name}={}", value(text)))
        .collect();
    pairs.join("&")
}

/// The HMAC-SHA512 of a text, in hex.
pub(crate) fn hmac_sha512(secret: &str, text: &str) -> String {
    let mut mac =
        Hmac::<Sha512>::new_from_slice(secret.as_bytes()).expect("HMAC takes a key of any length");
    mac.update(text.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn sign(secret: &str, method: &str, path: &str, query: &str, body: &str, time: i64) -> String {
    let body = hex::encode(Sha512::digest(body.as_bytes()));
    hmac_sha512(
        secret,
        &format!("{method}\n{path}\n{query}\n{body}\n{time}"),
    )
}

/// An answer that says no.
#[derive(Deserialize)]
pub(crate) struct Refusal {
    pub label: String,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub detail: Option<String>,
}

fn decode<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    if reply.is_success() {
        return reply.json();
    }
    let refused: Refusal = reply.json()?;
    let message = refused.message.or(refused.detail).unwrap_or_default();
    let error = refusal(&refused.label, &message);
    Err(match limit_ends_in(reply) {
        Some(wait) if error.is_rate_limited() => error.with_retry_after(wait),
        _ => error,
    })
}

/// When the limit of a kind of request starts anew.
fn limit_ends_in(reply: &Reply) -> Option<Duration> {
    let at: i64 = reply
        .header("X-Gate-RateLimit-Reset-Timestamp")?
        .parse()
        .ok()?;
    let wait = u64::try_from(at - timestamp_us() / 1_000_000).ok()?;
    Some(Duration::from_secs(wait.clamp(1, 60)))
}

/// The error for a label of Gate.
pub(crate) fn refusal(label: &str, message: &str) -> ExchangeError {
    let text = match message {
        "" => label.to_owned(),
        _ => format!("{label}: {message}"),
    };
    ExchangeError::new(kind(label), NAME, text).with_code(label)
}

fn kind(label: &str) -> ErrorKind {
    match label {
        "INVALID_KEY"
        | "INVALID_CREDENTIALS"
        | "INVALID_SIGNATURE"
        | "MISSING_REQUIRED_HEADER"
        | "REQUEST_EXPIRED" => ErrorKind::Authentication,
        "IP_FORBIDDEN" | "READ_ONLY" | "FORBIDDEN" | "ACCOUNT_LOCKED" => {
            ErrorKind::PermissionDenied
        }
        "ORDER_NOT_FOUND" | "ORDER_CLOSED" | "ORDER_CANCELLED" | "ORDER_FINISHED" => {
            ErrorKind::OrderNotFound
        }
        "INVALID_CURRENCY" | "INVALID_CURRENCY_PAIR" | "CONTRACT_NOT_FOUND" => {
            ErrorKind::SymbolNotFound
        }
        "BALANCE_NOT_ENOUGH" | "MARGIN_BALANCE_NOT_ENOUGH" | "INSUFFICIENT_AVAILABLE" => {
            ErrorKind::InsufficientFunds
        }
        "TOO_MANY_REQUESTS" => ErrorKind::RateLimited,
        "INTERNAL" | "SERVER_ERROR" | "INTERNAL_SERVER_ERROR" | "TOO_BUSY" | "SERVER_TIMEOUT" => {
            ErrorKind::Unavailable
        }
        "INVALID_PARAM_VALUE"
        | "INVALID_PRECISION"
        | "INVALID_CLIENT_ORDER_ID"
        | "ORDER_EXISTS"
        | "DUPLICATE_REQUEST"
        | "POC_FILL_IMMEDIATELY"
        | "ORDER_POC_IMMEDIATE"
        | "QUANTITY_NOT_ENOUGH"
        | "AMOUNT_TOO_LITTLE"
        | "AMOUNT_TOO_MUCH"
        | "FOK_NOT_FILL"
        | "ORDER_FOK"
        | "LIQUIDATE_IMMEDIATELY"
        | "LEVERAGE_TOO_HIGH"
        | "LEVERAGE_TOO_LOW"
        | "SIZE_TOO_LARGE"
        | "SIZE_TOO_SMALL"
        | "PRICE_TOO_DEVIATED"
        | "INCREASE_POSITION"
        | "REDUCE_EXCEEDED"
        | "RISK_LIMIT_EXCEEDED"
        | "CONTRACT_IN_DELISTING"
        | "POSITION_DUAL_MODE" => ErrorKind::InvalidOrder,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected values were made with `openssl dgst -sha512 -hmac secret`
    /// from the two example requests of the Gate documentation.
    #[test]
    fn the_signature_is_the_documented_one() {
        let listed = sign(
            "secret",
            "GET",
            "/api/v4/futures/orders",
            "contract=BTC_USD&status=finished&limit=50",
            "",
            1_541_993_715,
        );
        assert_eq!(listed, "55f84ea195d6fe57ce62464daaa7c3c02fa9d1dde954e4c898289c9a2407a3d6fb3faf24deff16790d726b66ac9f74526668b13bd01029199cc4fcc522418b8a");
        let body = r#"{"contract":"BTC_USD","type":"limit","size":100,"price":6800,"time_in_force":"gtc"}"#;
        let made = sign(
            "secret",
            "POST",
            "/api/v4/futures/orders",
            "",
            body,
            1_541_993_715,
        );
        assert_eq!(made, "eae42da914a590ddf727473aff25fc87d50b64783941061f47a3fdb92742541fc4c2c14017581b4199a1418d54471c269c03a38d788d802e2c306c37636389f0");
    }

    #[test]
    fn labels_have_their_kinds() {
        let kinds = [
            ("INVALID_KEY", ErrorKind::Authentication),
            ("READ_ONLY", ErrorKind::PermissionDenied),
            ("ORDER_NOT_FOUND", ErrorKind::OrderNotFound),
            ("CONTRACT_NOT_FOUND", ErrorKind::SymbolNotFound),
            ("BALANCE_NOT_ENOUGH", ErrorKind::InsufficientFunds),
            ("INVALID_PARAM_VALUE", ErrorKind::InvalidOrder),
            ("TOO_MANY_REQUESTS", ErrorKind::RateLimited),
            ("SERVER_ERROR", ErrorKind::Unavailable),
            ("SOMETHING_NEW", ErrorKind::Exchange),
        ];
        for (label, expected) in kinds {
            let error = refusal(label, "why");
            assert_eq!(error.kind(), expected, "{label}");
            assert_eq!(error.code(), Some(label));
        }
    }
}
