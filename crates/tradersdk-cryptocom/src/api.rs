//! Sending a request to Crypto.com and reading what it answers.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::config::{HTTP, HTTP_TEST, NAME};
use crate::orders::{self, Posts, Protocol};
use crate::wire::{Body, Head};

/// The documented limits are counted in 100 ms or in seconds. A request weighs
/// its share of this.
const LIMIT: RateLimit = RateLimit::per_second(100);

/// Weight of the order history and the trade list, one request a second.
const SLOW: u32 = 100;

/// Weight of the other private reads, 3 requests in 100 ms.
const PRIVATE: u32 = 4;

/// The HTTP API, and the connection for orders.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    orders: OrderSocket,
    posts: Posts,
    requests: Arc<AtomicU64>,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, Some(HTTP_TEST))?;
        // Business refusals often come with status 500 and a code in the body.
        let http =
            HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?.refusing_with(500);
        let posts = Posts::default();
        let protocol = Protocol {
            config: config.clone(),
            posts: posts.clone(),
        };
        Ok(Self {
            orders: OrderSocket::new(&http, protocol),
            http,
            base: config.http_url(base),
            config,
            posts,
            requests: Arc::new(AtomicU64::new(1)),
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The connection for orders.
    pub fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    /// Read public market data.
    pub async fn public<T: DeserializeOwned>(
        &self,
        method: &str,
        query: &str,
    ) -> ExchangeResult<T> {
        let url = match query {
            "" => format!("{}/{method}", self.base),
            _ => format!("{}/{method}?{query}", self.base),
        };
        let request = || Ok(ApiRequest::new(Method::Get, url.clone()));
        let decode = |reply: &Reply| decode(reply, method);
        self.http.send(Mode::Read, request, decode).await
    }

    /// Read something of the account. Such reads are signed POST requests.
    pub async fn read<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &Value,
    ) -> ExchangeResult<T> {
        self.post(Mode::Read, method, params).await
    }

    async fn post<T: DeserializeOwned>(
        &self,
        mode: Mode,
        method: &str,
        params: &Value,
    ) -> ExchangeResult<T> {
        let url = format!("{}/{method}", self.base);
        let weight = match method {
            "private/get-order-history"
            | "private/advanced/get-order-history"
            | "private/get-trades" => SLOW,
            "private/get-order-detail" | "private/advanced/get-order-detail" => 1,
            _ if mode == Mode::Write => 1,
            _ => PRIVATE,
        };
        let request = || {
            let body = self.signed(method, params)?;
            Ok(ApiRequest::new(Method::Post, url.clone())
                .json(body)
                .weight(weight))
        };
        let decode = |reply: &Reply| decode(reply, method);
        self.http.send(mode, request, decode).await
    }

    /// Make, change or cancel an order: over the WebSocket, and over HTTP while
    /// that is not open. Never repeated.
    pub async fn command<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &Value,
    ) -> ExchangeResult<T> {
        let request = |id: &str| Ok(self.posts.request(id, method, params));
        let decode = |text: &str| orders::decode(text, method);
        match self.orders.call(request, decode).await {
            Some(answer) => answer,
            None => self.post(Mode::Write, method, params).await,
        }
    }

    /// The body of a private request.
    fn signed(&self, method: &str, params: &Value) -> ExchangeResult<String> {
        let credentials = self.config.require_credentials(NAME)?;
        let key = credentials.api_key.expose();
        let id = self.requests.fetch_add(1, Ordering::Relaxed);
        let nonce = timestamp_ms();
        let payload = format!("{method}{id}{key}{}{nonce}", param_string(params));
        let signature = hmac_sign(credentials.api_secret.expose(), &payload);
        Ok(json!({
            "id": id,
            "method": method,
            "api_key": key,
            "params": params,
            "nonce": nonce,
            "sig": signature,
        })
        .to_string())
    }
}

/// The parameters as they are signed: each key with its value, keys in
/// alphabetical order, and lists item by item.
pub(crate) fn param_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::String(text) => text.clone(),
        Value::Array(items) => items.iter().map(param_string).collect(),
        Value::Object(fields) => {
            let mut keys: Vec<&String> = fields.keys().collect();
            keys.sort();
            keys.into_iter()
                .map(|key| format!("{key}{}", param_string(&fields[key])))
                .collect()
        }
        other => other.to_string(),
    }
}

/// Read an answer. A refusal has a code other than zero.
fn decode<T: DeserializeOwned>(reply: &Reply, method: &str) -> ExchangeResult<T> {
    let head: Head = reply.json()?;
    let Some(code) = head.code else {
        let message = format!("{method}: an answer without a code");
        return Err(ExchangeError::invalid_response(NAME, message));
    };
    if code != 0 {
        let error = refusal(code, &head.message.unwrap_or_default(), method);
        // A server error with a code nobody knows may follow a request that was
        // carried out.
        return Err(
            match reply.status >= 500 && error.kind() == ErrorKind::Exchange {
                true => error.with_kind(ErrorKind::Unavailable),
                false => error,
            },
        );
    }
    let body: Body<T> = reply.json()?;
    Ok(body.result)
}

/// The error for a code of Crypto.com.
pub(crate) fn refusal(code: i64, message: &str, method: &str) -> ExchangeError {
    let error = ExchangeError::new(kind(code, message, method), NAME, message).with_code(code);
    match error.kind() {
        // No time to wait is named. The limits are counted within a second.
        ErrorKind::RateLimited => error.with_retry_after(Duration::from_secs(1)),
        _ => error,
    }
}

fn kind(code: i64, message: &str, method: &str) -> ErrorKind {
    // Some codes mean one thing for orders and another for the rest.
    let about_orders = method.contains("order");
    match code {
        42901 => ErrorKind::RateLimited,
        40101 | 40102 => ErrorKind::Authentication,
        40103 | 40104 | 202 | 401 | 406 | 408..=412 => ErrorKind::PermissionDenied,
        209 => ErrorKind::SymbolNotFound,
        40004 if message.to_lowercase().contains("instrument") => ErrorKind::SymbolNotFound,
        306 | 320 | 321 => ErrorKind::InsufficientFunds,
        213 | 218..=221 | 227..=230 | 308 | 312..=315 | 415 => ErrorKind::InvalidOrder,
        40001 | 40003..=40005 if about_orders => ErrorKind::InvalidOrder,
        207
        | 208
        | 222
        | 224
        | 225
        | 301..=305
        | 309..=311
        | 318
        | 319
        | 1110
        | 43003
        | 43004
        | 43005
        | 43012 => ErrorKind::OrderRejected,
        212 | 316 => ErrorKind::OrderNotFound,
        40401 if about_orders => ErrorKind::OrderNotFound,
        201 | 317 => ErrorKind::PositionNotFound,
        // The request may have been carried out.
        40801 | 50001 | 620 | 204 | 40006 | 9_010_001 => ErrorKind::Unavailable,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected value was made by the signing code of ccxt 4.x for the same
    /// id, key, secret, nonce and parameters.
    #[test]
    fn the_signature_is_the_one_ccxt_makes() {
        let params = json!({
            "instrument_name": "BTC_USDT",
            "side": "BUY",
            "type": "LIMIT",
            "quantity": "0.5",
            "price": "47000.1",
            "client_oid": "abc-1",
            "exec_inst": ["POST_ONLY"],
        });
        let payload = format!(
            "private/create-order1700000000000testkey{}1700000000000",
            param_string(&params)
        );
        assert_eq!(
            hmac_sign("testsecret", &payload),
            "7bc02ce3a83b6172bc8c6b1e3e38658656af84400afde0124cb8f05c36aa0e91"
        );
    }

    #[test]
    fn parameters_are_signed_by_key_order() {
        let params = json!({"b": "2", "a": ["x", "y"], "c": null, "d": 3});
        assert_eq!(param_string(&params), "axyb2cnulld3");
    }

    #[test]
    fn codes_have_their_kinds() {
        let kinds = [
            (40101, "", ErrorKind::Authentication),
            (40103, "", ErrorKind::PermissionDenied),
            (42901, "", ErrorKind::RateLimited),
            (306, "", ErrorKind::InsufficientFunds),
            (308, "", ErrorKind::InvalidOrder),
            (213, "", ErrorKind::InvalidOrder),
            (40004, "Invalid instrument_name", ErrorKind::SymbolNotFound),
            (40004, "Invalid quantity", ErrorKind::InvalidOrder),
            (316, "", ErrorKind::OrderNotFound),
            (40401, "", ErrorKind::OrderNotFound),
            (40801, "", ErrorKind::Unavailable),
            (43005, "", ErrorKind::OrderRejected),
            (99999, "", ErrorKind::Exchange),
        ];
        for (code, message, expected) in kinds {
            let error = refusal(code, message, "private/create-order");
            assert_eq!(error.kind(), expected, "{code} {message}");
            assert_eq!(error.code(), Some(code.to_string().as_str()));
        }
    }

    #[test]
    fn an_unknown_code_with_a_server_error_proves_nothing() {
        let text = r#"{"code":99999,"message":"odd"}"#;
        let status = |status| {
            decode::<Value>(&Reply::new(NAME, status, text), "private/create-order")
                .err()
                .map(|error| error.kind())
        };
        assert_eq!(status(400), Some(ErrorKind::Exchange));
        assert_eq!(status(500), Some(ErrorKind::Unavailable));
    }
}
