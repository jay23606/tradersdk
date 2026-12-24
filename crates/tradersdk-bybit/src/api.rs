//! Sending a request to Bybit and reading what it answers.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::Value;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::config::{HTTP, HTTP_TEST, NAME};
use crate::orders::{self, Protocol};
use crate::wire::{Body, Head, Page};

/// How long a signed request stays valid, in milliseconds.
pub(crate) const RECV_WINDOW: &str = "5000";

/// Bybit allows an address 600 requests in 5 seconds.
const LIMIT: RateLimit = RateLimit::per_second(100);

/// How long an address that went over that limit is refused.
const ADDRESS_BLOCK: Duration = Duration::from_secs(600);

/// Orders are made, changed and read under this path.
const ORDERS: &str = "/v5/order/";

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// A successful answer.
pub(crate) struct Answer<T> {
    pub result: T,
    /// Time of the exchange.
    pub time_us: Option<i64>,
}

/// A list that comes in pages.
pub(crate) struct List {
    pub access: Access,
    pub path: &'static str,
    pub query: String,
    /// Largest page.
    pub page: usize,
}

/// Rows of a list, in the order of the exchange.
pub(crate) struct Rows<T> {
    pub rows: Vec<T>,
    /// Whether the list has no more of them.
    pub complete: bool,
}

impl<T> Rows<T> {
    /// Keep the newest rows. What is cut off has to be read again.
    pub fn newest(mut self, most: usize) -> Self {
        if self.rows.len() > most {
            self.rows.truncate(most);
            self.complete = false;
        }
        self
    }
}

/// The HTTP API, and the connection for orders.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    orders: OrderSocket,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, Some(HTTP_TEST))?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let protocol = Protocol {
            config: config.clone(),
        };
        Ok(Self {
            orders: OrderSocket::new(&http, protocol),
            http,
            base: config.http_url(base),
            config,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The connection for orders.
    pub fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    /// Read `path?query`.
    pub async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        query: &str,
    ) -> ExchangeResult<Answer<T>> {
        let url = match query {
            "" => format!("{}{path}", self.base),
            _ => format!("{}{path}?{query}", self.base),
        };
        let request = || {
            let request = ApiRequest::new(Method::Get, url.clone());
            match access {
                Access::Public => Ok(request),
                Access::Signed => self.signed(request, query),
            }
        };
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Read, request, decode).await
    }

    /// Change something. Never repeated.
    pub async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<Answer<T>> {
        let url = format!("{}{path}", self.base);
        let body = body.to_string();
        let request = || {
            let request = ApiRequest::new(Method::Post, url.clone()).json(body.clone());
            self.signed(request, &body)
        };
        let decode = |reply: &Reply| decode(reply, path);
        self.http.send(Mode::Write, request, decode).await
    }

    /// Create, amend or cancel an order: over the WebSocket, and over HTTP
    /// while that is not open. Never repeated.
    pub async fn order<T: DeserializeOwned>(
        &self,
        action: &str,
        body: &Value,
    ) -> ExchangeResult<Answer<T>> {
        let path = format!("{ORDERS}{action}");
        let request = |id: &str| Ok(orders::request(id, &format!("order.{action}"), body));
        let decode = |text: &str| orders::decode(text, &path);
        match self.orders.call(request, decode).await {
            Some(answer) => answer,
            None => self.post(&path, body).await,
        }
    }

    /// Read a list page by page until there are `wanted` rows that `keep`
    /// accepts. The last page is not cut, so there can be more.
    pub async fn rows<T: DeserializeOwned>(
        &self,
        list: &List,
        wanted: usize,
        keep: impl Fn(&T) -> bool,
    ) -> ExchangeResult<Rows<T>> {
        let size = list.page.min(wanted);
        let mut rows = Vec::new();
        let mut cursor = String::new();
        while rows.len() < wanted {
            // The cursor comes percent-encoded and goes back as it came.
            let next = match cursor.as_str() {
                "" => String::new(),
                cursor => format!("&cursor={cursor}"),
            };
            let query = format!("{}&limit={size}{next}", list.query);
            let page: Page<T> = self.get(list.access, list.path, &query).await?.result;
            let last = page.list.is_empty();
            rows.extend(page.list.into_iter().filter(&keep));
            let next = page.next_page_cursor.unwrap_or_default();
            if last || next.is_empty() || next == cursor {
                return Ok(Rows {
                    rows,
                    complete: true,
                });
            }
            cursor = next;
        }
        Ok(Rows {
            rows,
            complete: false,
        })
    }

    /// Sign the query or the body.
    fn signed(&self, request: ApiRequest, payload: &str) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let (key, secret) = (&credentials.api_key, &credentials.api_secret);
        let time = timestamp_ms().to_string();
        let signature = sign(key.expose(), secret.expose(), &time, payload);
        Ok(request
            .header("X-BAPI-API-KEY", key.expose())
            .header("X-BAPI-TIMESTAMP", time)
            .header("X-BAPI-RECV-WINDOW", RECV_WINDOW)
            .header("X-BAPI-SIGN", signature))
    }
}

fn sign(key: &str, secret: &str, time: &str, payload: &str) -> String {
    hmac_sign(secret, &format!("{time}{key}{RECV_WINDOW}{payload}"))
}

/// Read an answer. Bybit refuses with status 200 and a code in the body.
fn decode<T: DeserializeOwned>(reply: &Reply, path: &str) -> ExchangeResult<Answer<T>> {
    if reply.status == 403 && reply.text().to_lowercase().contains("too frequent") {
        return Err(ExchangeError::rate_limited(NAME, Some(ADDRESS_BLOCK)));
    }
    let head: Head = reply.json()?;
    if head.ret_code != 0 {
        let error = refusal(head.ret_code, &head.ret_msg, path);
        return Err(match limit_ends_in(reply) {
            Some(wait) if error.is_rate_limited() => error.with_retry_after(wait),
            _ => error,
        });
    }
    let body: Body<T> = reply.json()?;
    Ok(Answer {
        result: body.result,
        time_us: body.time,
    })
}

/// When the limit of a kind of request starts anew.
fn limit_ends_in(reply: &Reply) -> Option<Duration> {
    wait_until(reply.header("X-Bapi-Limit-Reset-Timestamp")?)
}

/// How long it is until a time in milliseconds, a minute at most.
pub(crate) fn wait_until(time_ms: &str) -> Option<Duration> {
    let at: i64 = time_ms.parse().ok()?;
    let wait = u64::try_from(at - timestamp_ms()).ok()?;
    Some(Duration::from_millis(wait.min(60_000)))
}

/// The error for a code of Bybit.
pub(crate) fn refusal(code: i64, message: &str, path: &str) -> ExchangeError {
    ExchangeError::new(kind(code, message, path), NAME, message).with_code(code)
}

fn kind(code: i64, message: &str, path: &str) -> ErrorKind {
    // 140xxx are the names that the 110xxx codes had for the inverse contracts.
    let code = match code {
        140_000..=149_999 => code - 30_000,
        _ => code,
    };
    match code {
        // The answer to a request that may have been carried out.
        5004 | 10000 | 10016 | 131_003 | 131_201 | 131_230 | 170_001 | 170_007 | 170_032
        | 170_146 | 170_147 | 170_234 | 170_310 | 500_000 | 500_001 => ErrorKind::Unavailable,
        10006 | 10018 | 10403 | 10429 | 20003 | 170_005 | 170_222 => ErrorKind::RateLimited,
        10003 | 10004 | 10007 | 33004 => ErrorKind::Authentication,
        10005
        | 10008
        | 10009
        | 10010
        | 10020
        | 10024
        | 10027..=10029
        | 20096
        | 110_132
        | 131_004
        | 170_201
        | 170_209
        | 170_224 => ErrorKind::PermissionDenied,
        20001 | 30034 | 110_001 | 110_008 | 110_010 | 170_139 | 170_142 | 170_143 | 170_190
        | 170_213 => ErrorKind::OrderNotFound,
        170_121 => ErrorKind::SymbolNotFound,
        110_004
        | 110_006
        | 110_007
        | 110_012
        | 110_014
        | 110_044
        | 110_045
        | 110_047
        | 110_051..=110_053
        | 131_001
        | 131_212
        | 170_033
        | 170_034
        | 170_131
        | 170_223
        | 170_226 => ErrorKind::InsufficientFunds,
        110_003
        | 110_005
        | 110_009
        | 110_011
        | 110_016
        | 110_017
        | 110_020..=110_023
        | 110_030
        | 110_040
        | 110_058
        | 110_072
        | 110_086
        | 110_090
        | 110_092..=110_094
        | 110_098
        | 170_115..=170_117
        | 170_124
        | 170_130
        | 170_132..=170_138
        | 170_140
        | 170_141
        | 170_144
        | 170_145
        | 170_148
        | 170_191..=170_218
        | 170_228
        | 170_229
        | 170_341
        | 170_371
        | 170_372 => ErrorKind::InvalidOrder,
        10001 if message.to_lowercase().contains("symbol invalid") => ErrorKind::SymbolNotFound,
        10001 if path.starts_with(ORDERS) => ErrorKind::InvalidOrder,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected value was made with `openssl dgst -sha256 -hmac`.
    #[test]
    fn the_signature_is_the_documented_one() {
        let signature = sign(
            "testkey",
            "testsecret",
            "1700000000000",
            "category=linear&symbol=BTCUSDT",
        );
        assert_eq!(
            signature,
            "f2f79889fd1201752936b389c890e9d393e01e0311a6d8785fb80753aa26c69b"
        );
    }

    #[test]
    fn codes_have_their_kinds() {
        let kinds = [
            (
                10001,
                "params error: symbol invalid",
                ErrorKind::SymbolNotFound,
            ),
            (10001, "Qty invalid", ErrorKind::InvalidOrder),
            (10003, "", ErrorKind::Authentication),
            (10005, "", ErrorKind::PermissionDenied),
            (10006, "", ErrorKind::RateLimited),
            (10016, "", ErrorKind::Unavailable),
            (110_001, "", ErrorKind::OrderNotFound),
            (140_007, "", ErrorKind::InsufficientFunds),
            (170_140, "", ErrorKind::InvalidOrder),
            (170_213, "", ErrorKind::OrderNotFound),
            (110_043, "", ErrorKind::Exchange),
        ];
        for (code, message, expected) in kinds {
            let error = refusal(code, message, "/v5/order/create");
            assert_eq!(error.kind(), expected, "{code} {message}");
            assert_eq!(error.code(), Some(code.to_string().as_str()));
        }
        let elsewhere = refusal(10001, "leverage invalid", "/v5/position/set-leverage");
        assert_eq!(elsewhere.kind(), ErrorKind::Exchange);
    }

    #[test]
    fn a_refused_address_waits_ten_minutes() {
        let text = "{\"error\":\"403, access too frequent\"}";
        let error = decode::<Value>(&Reply::new(NAME, 403, text), "/v5/market/time")
            .err()
            .unwrap();
        assert!(error.is_rate_limited());
        assert_eq!(error.retry_after(), Some(ADDRESS_BLOCK));
    }
}
