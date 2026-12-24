//! Requests to the JSON-RPC API of Deribit.

use std::sync::{Arc, Mutex, PoisonError};

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::value::RawValue;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::account::Grant;
use crate::config::{API, HTTP, HTTP_TEST, NAME};
use crate::orders::Protocol;
use crate::wire::{message, read, Params};

const LIMIT: RateLimit = RateLimit::per_second(10);

/// What the order connection signed in with. Private calls on it carry the
/// access token.
pub(crate) type Session = Arc<Mutex<Option<Grant>>>;

pub(crate) struct Answer<T> {
    pub result: T,
    /// When the exchange sent the answer.
    pub time_us: Option<i64>,
}

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    orders: OrderSocket,
    session: Session,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, Some(HTTP_TEST))?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let session = Session::default();
        let protocol = Protocol {
            config: config.clone(),
            session: session.clone(),
        };
        Ok(Self {
            orders: OrderSocket::new(&http, protocol),
            http,
            base: config.http_url(base),
            config,
            session,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    pub fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    /// A read. Methods under `private/` are signed.
    pub async fn get<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &Params,
    ) -> ExchangeResult<Answer<T>> {
        let query = params.query();
        let path = match query.as_str() {
            "" => format!("{API}{method}"),
            query => format!("{API}{method}?{query}"),
        };
        let url = format!("{}{path}", self.base);
        let request = || {
            let request = ApiRequest::new(Method::Get, url.clone());
            match method.starts_with("private/") {
                true => self.signed(request, "GET", &path, ""),
                false => Ok(request),
            }
        };
        let decode = |reply: &Reply| decode(&reply.text(), method);
        self.http.send(Mode::Read, request, decode).await
    }

    /// A call that changes something, never sent again by itself.
    pub async fn post<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &Params,
    ) -> ExchangeResult<Answer<T>> {
        let path = format!("{API}{method}");
        let url = format!("{}{path}", self.base);
        let body = message("1", method, params);
        let request = || {
            let request = ApiRequest::new(Method::Post, url.clone()).json(body.clone());
            self.signed(request, "POST", &path, &body)
        };
        let decode = |reply: &Reply| decode(&reply.text(), method);
        self.http.send(Mode::Write, request, decode).await
    }

    /// An order call: over the WebSocket, and over HTTP when nothing could be
    /// sent there.
    pub async fn trade<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &Params,
    ) -> ExchangeResult<Answer<T>> {
        let build = |id: &str| {
            let token = self.token();
            let params = match token {
                Some(token) => params.clone().text("access_token", token),
                None => params.clone(),
            };
            Ok(message(id, method, &params))
        };
        let decode = |text: &str| decode(text, method);
        match self.orders.call(build, decode).await {
            Some(answer) => answer,
            None => self.post(method, params).await,
        }
    }

    fn token(&self) -> Option<String> {
        let session = self.session.lock().unwrap_or_else(PoisonError::into_inner);
        session.as_ref().map(|grant| grant.token.clone())
    }

    fn signed(
        &self,
        request: ApiRequest,
        verb: &str,
        path: &str,
        body: &str,
    ) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let time = timestamp_ms().to_string();
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let signature = sign(
            credentials.api_secret.expose(),
            &time,
            &nonce,
            verb,
            path,
            body,
        );
        let key = credentials.api_key.expose();
        let header = format!("deri-hmac-sha256 id={key},ts={time},sig={signature},nonce={nonce}");
        Ok(request.header("Authorization", header))
    }
}

/// The HTTP signature covers the path with its query and the body.
fn sign(secret: &str, time: &str, nonce: &str, verb: &str, path: &str, body: &str) -> String {
    hmac_sign(
        secret,
        &format!("{time}\n{nonce}\n{verb}\n{path}\n{body}\n"),
    )
}

#[derive(Deserialize)]
struct Envelope {
    result: Option<Box<RawValue>>,
    error: Option<Refusal>,
    #[serde(rename = "usOut")]
    us_out: Option<i64>,
}

#[derive(Deserialize)]
pub(crate) struct Refusal {
    pub code: i64,
    #[serde(default)]
    pub message: String,
    pub data: Option<Box<RawValue>>,
}

#[derive(Deserialize, Default)]
struct Detail {
    #[serde(default)]
    param: String,
    #[serde(default)]
    reason: String,
}

/// An answer of the API, from an HTTP reply or a socket message.
pub(crate) fn decode<T: DeserializeOwned>(text: &str, method: &str) -> ExchangeResult<Answer<T>> {
    let envelope: Envelope = read(text, method)?;
    if let Some(error) = envelope.error {
        return Err(refusal(&error, method));
    }
    let result = envelope.result.ok_or_else(|| {
        ExchangeError::invalid_response(NAME, format!("{method}: an answer without result"))
    })?;
    Ok(Answer {
        result: read(result.get(), method)?,
        time_us: envelope.us_out,
    })
}

pub(crate) fn refusal(error: &Refusal, method: &str) -> ExchangeError {
    let detail: Detail = error
        .data
        .as_ref()
        .and_then(|data| serde_json::from_str(data.get()).ok())
        .unwrap_or_default();
    let kind = kind(error.code, &detail.param, method);
    let message = match (detail.param.as_str(), detail.reason.as_str()) {
        ("", "") => error.message.clone(),
        (param, reason) => format!("{} ({param}: {reason})", error.message),
    };
    ExchangeError::new(kind, NAME, message).with_code(error.code)
}

fn kind(code: i64, param: &str, method: &str) -> ErrorKind {
    match code {
        10000 | 13004 | 13009 => ErrorKind::Authentication,
        10019 | 10029 | 11042 | 11098 | 13021 | 13031 | 13403 => ErrorKind::PermissionDenied,
        10028 | 10066 => ErrorKind::RateLimited,
        10004 | 10008 | 10010 | 11044 => ErrorKind::OrderNotFound,
        10009 | 10039 => ErrorKind::InsufficientFunds,
        10020 => ErrorKind::SymbolNotFound,
        11060 | 13922 => ErrorKind::Unsupported,
        // After these an order may or may not have been taken.
        10040 | 10041 | 10047 | 10048 | 11051 | 11094 | 13028 | 13503 | 13888 => {
            ErrorKind::Unavailable
        }
        10002
        | 10003
        | 10005..=10007
        | 10011
        | 10013..=10018
        | 10021..=10027
        | 10031
        | 10032
        | 10034
        | 10035
        | 10043
        | 10044
        | 11013
        | 11021
        | 11022
        | 11036
        | 11054
        | 11055
        | 13032
        | 13901 => ErrorKind::InvalidOrder,
        -32602 | -32600 | 11029 | 11043 | 11047 | 11049 | 11050 => {
            match (param, is_order_call(method)) {
                ("instrument_name", _) => ErrorKind::SymbolNotFound,
                (_, true) => ErrorKind::InvalidOrder,
                _ => ErrorKind::Exchange,
            }
        }
        _ => ErrorKind::Exchange,
    }
}

fn is_order_call(method: &str) -> bool {
    matches!(method, "private/buy" | "private/sell" | "private/edit")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_have_their_kinds() {
        let kinds = [
            (13009, "", ErrorKind::Authentication),
            (13021, "", ErrorKind::PermissionDenied),
            (10028, "", ErrorKind::RateLimited),
            (11044, "", ErrorKind::OrderNotFound),
            (10009, "", ErrorKind::InsufficientFunds),
            (11060, "", ErrorKind::Unsupported),
            (13888, "", ErrorKind::Unavailable),
            (10005, "", ErrorKind::InvalidOrder),
            (-32602, "amount", ErrorKind::InvalidOrder),
            (-32602, "instrument_name", ErrorKind::SymbolNotFound),
            (13020, "", ErrorKind::Exchange),
            (999_999, "", ErrorKind::Exchange),
        ];
        for (code, param, expected) in kinds {
            assert_eq!(kind(code, param, "private/buy"), expected, "{code} {param}");
        }
        assert_eq!(
            kind(-32602, "amount", "private/get_position"),
            ErrorKind::Exchange
        );
    }

    #[test]
    fn a_refusal_names_its_parameter() {
        let text = r#"{"jsonrpc":"2.0","error":{"code":-32602,"message":"Invalid params",
            "data":{"param":"price","reason":"wrong format"}}}"#;
        let error = decode::<Box<RawValue>>(text, "private/buy").err().unwrap();
        assert_eq!(error.code(), Some("-32602"));
        assert!(error.to_string().contains("price: wrong format"), "{error}");
    }

    /// The text that is signed, against a value computed with OpenSSL.
    #[test]
    fn the_signature_covers_the_documented_text() {
        let signature = sign(
            "testsecret",
            "1700000000000",
            "abcd1234",
            "GET",
            "/api/v2/private/get_account_summaries",
            "",
        );
        assert_eq!(
            signature,
            "38fdf4a7030cacf3452c34f737205d065aaf9f7962e2e5a548fce3ab5c1ae342"
        );
    }
}
