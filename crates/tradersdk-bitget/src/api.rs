//! Sending a request to Bitget and reading what it answers.

use serde::de::DeserializeOwned;
use serde_json::Value;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};

use crate::config::{DEMO_HEADER, HTTP, NAME};
use crate::orders::{self, Frame, Protocol};
use crate::wire::{Body, Head};

/// Most endpoints take 10 or 20 requests a second.
const LIMIT: RateLimit = RateLimit::per_second(10);

/// The code of an answer that is one.
const DONE: &str = "00000";

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// A successful answer.
pub(crate) struct Answer<T> {
    pub data: T,
    /// Time of the exchange.
    pub time_us: Option<i64>,
}

/// Where the id that asks for the next, older page is.
#[derive(Clone, Copy)]
pub(crate) enum Cursor {
    /// A field next to the rows.
    Named(&'static str),
    /// A field of the last row.
    OfLastRow(&'static str),
}

/// A list of the account that comes in pages, newest first.
pub(crate) struct List {
    pub path: &'static str,
    pub query: String,
    /// The field with the rows. Empty when the data is the rows.
    pub rows: &'static str,
    pub cursor: Cursor,
    /// Largest page.
    pub page: usize,
}

/// Rows of a list, in the order of the exchange.
pub(crate) struct Rows<T> {
    pub rows: Vec<T>,
    /// Whether the list has no more of them.
    pub complete: bool,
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
        let base = config.choose(NAME, HTTP, Some(HTTP))?;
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
        let target = match query {
            "" => path.to_owned(),
            _ => format!("{path}?{query}"),
        };
        let url = format!("{}{target}", self.base);
        let request = || {
            let request = self.demo(ApiRequest::new(Method::Get, url.clone()));
            match access {
                Access::Public => Ok(request),
                Access::Signed => self.signed(request, "GET", &target, ""),
            }
        };
        let decode = |reply: &Reply| decode(reply);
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
            self.signed(self.demo(request), "POST", path, &body)
        };
        let decode = |reply: &Reply| decode(reply);
        self.http.send(Mode::Write, request, decode).await
    }

    /// Place or cancel an order: over the WebSocket where it takes this request,
    /// and over HTTP while that is not open. Never repeated.
    pub async fn order<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<Answer<T>> {
        // Demo trading has no socket: asking would try to open one.
        let frame = Frame::new(path, body).filter(|_| !self.config.testnet);
        if let Some(frame) = frame {
            let request = |id: &str| Ok(frame.message(id));
            let decode = |text: &str| orders::decode(text);
            if let Some(answer) = self.orders.call(request, decode).await {
                return answer;
            }
        }
        self.post(path, body).await
    }

    /// Read a list page by page until there are `wanted` rows. The last page is
    /// not cut, so there can be more.
    pub async fn rows<T: DeserializeOwned>(
        &self,
        list: &List,
        wanted: usize,
    ) -> ExchangeResult<Rows<T>> {
        let size = list.page.min(wanted.max(1));
        let mut rows = Vec::new();
        let mut cursor = String::new();
        while rows.len() < wanted {
            let older = match cursor.as_str() {
                "" => String::new(),
                cursor => format!("&idLessThan={cursor}"),
            };
            let joint = if list.query.is_empty() { "" } else { "&" };
            let query = format!("{}{joint}limit={size}{older}", list.query);
            let data: Value = self.get(Access::Signed, list.path, &query).await?.data;
            let next = next_cursor(&data, list);
            let page = take_rows(data, list)?;
            let empty = page.is_empty();
            for row in page {
                rows.push(serde_json::from_value(row).map_err(|error| {
                    ExchangeError::invalid_response(NAME, format!("{}: {error}", list.path))
                })?);
            }
            // A cursor that does not move would bring the same page again.
            match next {
                Some(next) if !empty && next != cursor => cursor = next,
                _ => {
                    return Ok(Rows {
                        rows,
                        complete: true,
                    })
                }
            }
        }
        Ok(Rows {
            rows,
            complete: false,
        })
    }

    fn demo(&self, request: ApiRequest) -> ApiRequest {
        match self.config.testnet {
            true => request.header(DEMO_HEADER.0, DEMO_HEADER.1),
            false => request,
        }
    }

    /// Sign the method, the path with its query and the body.
    fn signed(
        &self,
        request: ApiRequest,
        method: &str,
        target: &str,
        body: &str,
    ) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let passphrase = credentials.passphrase.as_ref().ok_or_else(|| {
            let message = "a passphrase is needed next to the key and the secret";
            ExchangeError::new(ErrorKind::Authentication, NAME, message)
        })?;
        let time = timestamp_ms().to_string();
        let prehash = format!("{time}{method}{target}{body}");
        let signature = hmac_sign_base64(credentials.api_secret.expose(), &prehash);
        Ok(request
            .header("ACCESS-KEY", credentials.api_key.expose())
            .header("ACCESS-SIGN", signature)
            .header("ACCESS-TIMESTAMP", time)
            .header("ACCESS-PASSPHRASE", passphrase.expose())
            .header("locale", "en-US"))
    }
}

/// The id to ask for older rows with.
fn next_cursor(data: &Value, list: &List) -> Option<String> {
    let value = match list.cursor {
        Cursor::Named(field) => &data[field],
        Cursor::OfLastRow(field) => {
            let rows = if list.rows.is_empty() {
                data
            } else {
                &data[list.rows]
            };
            &rows.as_array()?.last()?[field]
        }
    };
    match value {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// The rows of a page. Bitget writes an empty list as `null`.
fn take_rows(mut data: Value, list: &List) -> ExchangeResult<Vec<Value>> {
    let rows = match list.rows {
        "" => data,
        field => match data.get_mut(field) {
            Some(rows) => rows.take(),
            None => {
                let message = format!("{} has no {field}", list.path);
                return Err(ExchangeError::invalid_response(NAME, message));
            }
        },
    };
    match rows {
        Value::Array(rows) => Ok(rows),
        Value::Null => Ok(Vec::new()),
        _ => {
            let message = format!("{} is not a list", list.path);
            Err(ExchangeError::invalid_response(NAME, message))
        }
    }
}

/// Read an answer. A refusal has a code in the body, with any status.
fn decode<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<Answer<T>> {
    let head: Head = reply.json()?;
    if head.code != DONE {
        return Err(refusal(&head.code, &head.msg));
    }
    let body: Body<T> = reply.json()?;
    Ok(Answer {
        data: body.data,
        time_us: body.request_time,
    })
}

/// The error for a code of Bitget.
pub(crate) fn refusal(code: &str, message: &str) -> ExchangeError {
    ExchangeError::new(kind(code, message), NAME, message).with_code(code)
}

fn kind(code: &str, message: &str) -> ErrorKind {
    let Ok(code) = code.parse::<u32>() else {
        return ErrorKind::Exchange;
    };
    match code {
        // Those of five digits below 40000 come over the WebSocket.
        429 | 25004 | 30006 | 30007 => ErrorKind::RateLimited,
        // The answer to a request that may have been carried out.
        25000 | 25001 | 40010 | 40015 | 40200 | 40725 | 40910 | 45001 => ErrorKind::Unavailable,
        40001..=40003
        | 40005
        | 40006
        | 40008
        | 40009
        | 40011
        | 40012
        | 40036
        | 40037
        | 40041
        | 30004
        | 30005
        | 30011..=30015 => ErrorKind::Authentication,
        40014 | 40018 | 40025 | 40035 | 40038 | 40040 | 40101 | 40103 | 40104 | 40111 | 40301
        | 40081 | 40105 | 40110 => ErrorKind::PermissionDenied,
        43001 | 43004 | 43025 | 40109 | 40768 | 45057 | 22001 | 25204 => ErrorKind::OrderNotFound,
        40102 | 40309 | 42016 | 25100 => ErrorKind::SymbolNotFound,
        // "Parameter {0} does not exist" also names a symbol.
        40034 if message.to_lowercase().contains("symbol") => ErrorKind::SymbolNotFound,
        25202
        | 25203
        | 40754..=40758
        | 40762
        | 40798
        | 40800
        | 43012
        | 43132
        | 45002..=45006
        | 49023 => ErrorKind::InsufficientFunds,
        22002
        | 30002
        | 30003
        | 30016
        | 40017
        | 40019
        | 40034
        | 40304
        | 40305
        | 40774
        | 40808
        | 43006
        | 43007
        | 43027
        | 43118
        | 45045
        | 45055
        | 45110..=45114
        | 400172 => ErrorKind::InvalidOrder,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected value was made with
    /// `openssl dgst -sha256 -hmac testsecret -binary | base64`.
    #[test]
    fn the_signature_is_the_documented_one() {
        let prehash = "16273667200000GET/api/v2/mix/order/detail?symbol=BTCUSDT";
        assert_eq!(
            hmac_sign_base64("testsecret", prehash),
            "BrKP4RNspsSMv4lcVR6VkKpfCIbW0R0XpsihdC5Ji54="
        );
    }

    #[test]
    fn codes_have_their_kinds() {
        let kinds = [
            ("429", "", ErrorKind::RateLimited),
            ("30006", "", ErrorKind::RateLimited),
            ("25001", "", ErrorKind::Unavailable),
            ("30015", "", ErrorKind::Authentication),
            ("30016", "", ErrorKind::InvalidOrder),
            ("25204", "", ErrorKind::OrderNotFound),
            ("25203", "", ErrorKind::InsufficientFunds),
            ("40009", "", ErrorKind::Authentication),
            ("40014", "", ErrorKind::PermissionDenied),
            ("40015", "", ErrorKind::Unavailable),
            (
                "40034",
                "Parameter BTCX symbol does not exist",
                ErrorKind::SymbolNotFound,
            ),
            (
                "40034",
                "Parameter x does not exist",
                ErrorKind::InvalidOrder,
            ),
            ("40762", "", ErrorKind::InsufficientFunds),
            ("43001", "", ErrorKind::OrderNotFound),
            ("43012", "", ErrorKind::InsufficientFunds),
            ("45111", "", ErrorKind::InvalidOrder),
            ("99999", "", ErrorKind::Exchange),
        ];
        for (code, message, expected) in kinds {
            let error = refusal(code, message);
            assert_eq!(error.kind(), expected, "{code} {message}");
            assert_eq!(error.code(), Some(code));
        }
    }
}
