//! Sending a request to OKX and reading what it answers.

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, Instrument, OrderSocket,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::num;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};

use crate::config::{DEMO_HEADER, HTTP, NAME};
use crate::held::Held;
use crate::orders::{self, Protocol};

/// OKX limits each endpoint on its own, most of them to 10 or more requests a
/// second.
const LIMIT: RateLimit = RateLimit::per_second(10);

/// Orders are made, changed and read under this path.
const TRADE: &str = "/api/v5/trade/";

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// The envelope of every answer.
#[derive(Deserialize)]
struct Envelope {
    #[serde(with = "num::text")]
    code: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    data: Vec<Value>,
}

/// The result of one entry of a request that changes something.
#[derive(Deserialize)]
pub(crate) struct Outcome {
    #[serde(rename = "sCode", default, with = "num::text_opt")]
    code: Option<String>,
    #[serde(rename = "sMsg", default)]
    message: String,
}

impl Outcome {
    /// The refusal of this entry, if it is one.
    pub fn refusal(row: &Value, path: &str) -> Option<ExchangeError> {
        let outcome = Outcome::deserialize(row).ok()?;
        let code = outcome.code.filter(|code| code != "0")?;
        Some(refusal(&code, &outcome.message, path))
    }
}

/// The HTTP API, and the connection for orders.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    orders: OrderSocket,
    held: Held,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, Some(HTTP))?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let held = Held::default();
        let protocol = Protocol {
            config: config.clone(),
            held: held.clone(),
        };
        Ok(Self {
            orders: OrderSocket::new(&http, protocol),
            http,
            base: config.http_url(base),
            config,
            held,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The connection for orders.
    pub fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    /// The open positions, as the connection for orders told them last.
    pub fn held(&self) -> &Held {
        &self.held
    }

    /// Place, change or cancel an ordinary order: over the WebSocket, and over
    /// HTTP while that is not open. `op` is the operation of the socket and the
    /// end of the path. Never repeated.
    pub async fn order<T: DeserializeOwned>(
        &self,
        op: &str,
        instrument: &Instrument,
        body: &Value,
    ) -> ExchangeResult<T> {
        match self.order_over_socket(op, instrument, body).await {
            Some(answer) => answer,
            None => self.post(&format!("{TRADE}{op}"), body).await,
        }
    }

    /// The same without HTTP: `None` means that OKX has not got the request.
    pub async fn order_over_socket<T: DeserializeOwned>(
        &self,
        op: &str,
        instrument: &Instrument,
        body: &Value,
    ) -> Option<ExchangeResult<T>> {
        // The socket is not documented to take attached exits.
        if body.get("attachAlgoOrds").is_some() {
            return None;
        }
        let code: u64 = instrument.native_id.as_deref()?.parse().ok()?;
        let path = format!("{TRADE}{op}");
        let request = |id: &str| Ok(orders::request(id, op, code, body));
        let decode = |text: &str| orders::decode(text, &path);
        self.orders.call(request, decode).await
    }

    /// Read the rows of `path?query`.
    pub async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        query: &str,
    ) -> ExchangeResult<Vec<T>> {
        let target = match query {
            "" => path.to_owned(),
            _ => format!("{path}?{query}"),
        };
        let request = || {
            let request = ApiRequest::new(Method::Get, format!("{}{target}", self.base));
            let request = self.environment(request);
            match access {
                Access::Public => Ok(request),
                Access::Signed => self.signed(request, "GET", &target, ""),
            }
        };
        let decode = |reply: &Reply| rows(decode(reply, path, true)?);
        self.http.send(Mode::Read, request, decode).await
    }

    /// Read the one row that `path?query` has.
    pub async fn one<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        query: &str,
    ) -> ExchangeResult<T> {
        first(self.get(access, path, query).await?, path)
    }

    /// Change something. Never repeated.
    pub async fn post<T: DeserializeOwned>(&self, path: &str, body: &Value) -> ExchangeResult<T> {
        let answer = |data| first(rows(data)?, path);
        self.send(path, body, true, answer).await
    }

    /// The same for a list of entries. Each row has its own result, read it
    /// with [`Outcome::refusal`].
    pub async fn post_batch(&self, path: &str, body: &Value) -> ExchangeResult<Vec<Value>> {
        self.send(path, body, false, Ok).await
    }

    async fn send<T>(
        &self,
        path: &str,
        body: &Value,
        check_rows: bool,
        answer: impl Fn(Vec<Value>) -> ExchangeResult<T>,
    ) -> ExchangeResult<T> {
        let body = body.to_string();
        let request = || {
            let url = format!("{}{path}", self.base);
            let request = ApiRequest::new(Method::Post, url).json(body.clone());
            self.signed(self.environment(request), "POST", path, &body)
        };
        let decode = |reply: &Reply| answer(decode(reply, path, check_rows)?);
        self.http.send(Mode::Write, request, decode).await
    }

    fn environment(&self, request: ApiRequest) -> ApiRequest {
        match self.config.testnet {
            true => request.header(DEMO_HEADER, "1"),
            false => request,
        }
    }

    fn signed(
        &self,
        request: ApiRequest,
        method: &str,
        target: &str,
        body: &str,
    ) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let Some(passphrase) = &credentials.passphrase else {
            let message = "OKX needs the passphrase of the API key";
            return Err(ExchangeError::new(ErrorKind::Authentication, NAME, message));
        };
        let time = iso_time(timestamp_ms());
        let secret = credentials.api_secret.expose();
        let signature = sign(secret, &time, method, target, body);
        Ok(request
            .header("OK-ACCESS-KEY", credentials.api_key.expose())
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", time)
            .header("OK-ACCESS-PASSPHRASE", passphrase.expose()))
    }
}

pub(crate) fn sign(secret: &str, time: &str, method: &str, target: &str, body: &str) -> String {
    hmac_sign_base64(secret, &format!("{time}{method}{target}{body}"))
}

/// A moment as `2020-12-08T09:08:57.715Z`.
fn iso_time(ms: i64) -> String {
    let (days, ms_of_day) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    // Days since the epoch to a date, counted from 1 March of the year 0.
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = match month_from_march < 10 {
        true => month_from_march + 3,
        false => month_from_march - 9,
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        ms_of_day / 3_600_000,
        ms_of_day / 60_000 % 60,
        ms_of_day / 1_000 % 60,
        ms_of_day % 1_000,
    )
}

fn rows<T: DeserializeOwned>(data: Vec<Value>) -> ExchangeResult<Vec<T>> {
    data.into_iter().map(read).collect()
}

pub(crate) fn read<T: DeserializeOwned>(row: Value) -> ExchangeResult<T> {
    serde_json::from_value(row)
        .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
}

pub(crate) fn first<T>(rows: Vec<T>, path: &str) -> ExchangeResult<T> {
    rows.into_iter()
        .next()
        .ok_or_else(|| ExchangeError::invalid_response(NAME, format!("{path}: an empty answer")))
}

/// Read an answer. OKX refuses with a code in the body, often with status 200.
/// A request about one order says what is wrong in `sCode` of its row.
pub(crate) fn decode(reply: &Reply, path: &str, check_rows: bool) -> ExchangeResult<Vec<Value>> {
    let envelope: Envelope = reply.json()?;
    let of_row = envelope
        .data
        .iter()
        .find_map(|row| Outcome::refusal(row, path));
    let whole = envelope.code == "0";
    match of_row {
        // The rows of a batch are read by the caller.
        _ if !check_rows && !envelope.data.is_empty() => Ok(envelope.data),
        Some(error) => Err(error),
        None if whole => Ok(envelope.data),
        None => Err(refusal(&envelope.code, &envelope.msg, path)),
    }
}

/// The error for a code of OKX.
pub(crate) fn refusal(code: &str, message: &str, path: &str) -> ExchangeError {
    let error = ExchangeError::new(kind(code, path), NAME, message);
    error.with_code(code)
}

fn kind(code: &str, path: &str) -> ErrorKind {
    let Ok(number) = code.parse::<u32>() else {
        return ErrorKind::Exchange;
    };
    match number {
        // The answer to a request that may have been carried out.
        50001 | 50004 | 50013 | 50026 | 51412 | 63999 | 64007 => ErrorKind::Unavailable,
        50011 | 50040 | 50061 | 60014 | 60023 => ErrorKind::RateLimited,
        50101..=50109 | 50111..=50114 | 50119 | 60005..=60009 | 60024 | 60032 => {
            ErrorKind::Authentication
        }
        50007
        | 50027..=50030
        | 50035
        | 50038
        | 50041
        | 50110
        | 50120
        | 50121
        | 50123
        | 51009
        | 51024
        | 59113
        | 59114 => ErrorKind::PermissionDenied,
        51400..=51402 | 51503 | 51509 | 51510 | 51603 => ErrorKind::OrderNotFound,
        51001 | 51021 => ErrorKind::SymbolNotFound,
        51008 | 51119 | 51127 | 51131 | 51502 | 59200 | 59303 => ErrorKind::InsufficientFunds,
        51023 | 51169 => ErrorKind::PositionNotFound,
        51000..=51599 if path.starts_with(TRADE) => ErrorKind::InvalidOrder,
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
        let signature = sign(
            "testsecret",
            "2020-12-08T09:08:57.715Z",
            "GET",
            "/api/v5/account/balance?ccy=BTC",
            "",
        );
        assert_eq!(signature, "tIo2xfZqxiQFcz9betm1JatDBrl8kfcdIERDUPL6kR0=");
    }

    #[test]
    fn times_are_written_as_okx_takes_them() {
        for (ms, text) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (1_607_418_537_715, "2020-12-08T09:08:57.715Z"),
            (1_709_251_199_999, "2024-02-29T23:59:59.999Z"),
            (1_709_251_200_000, "2024-03-01T00:00:00.000Z"),
            (1_798_761_600_000, "2027-01-01T00:00:00.000Z"),
        ] {
            assert_eq!(iso_time(ms), text);
        }
    }

    #[test]
    fn codes_have_their_kinds() {
        for (code, path, expected) in [
            ("50001", "/api/v5/trade/order", ErrorKind::Unavailable),
            ("50011", "/api/v5/market/books", ErrorKind::RateLimited),
            (
                "50113",
                "/api/v5/account/balance",
                ErrorKind::Authentication,
            ),
            ("50120", "/api/v5/trade/order", ErrorKind::PermissionDenied),
            ("51603", "/api/v5/trade/order", ErrorKind::OrderNotFound),
            ("51008", "/api/v5/trade/order", ErrorKind::InsufficientFunds),
            ("51121", "/api/v5/trade/order", ErrorKind::InvalidOrder),
            ("51000", "/api/v5/account/set-leverage", ErrorKind::Exchange),
        ] {
            let error = refusal(code, "", path);
            assert_eq!(error.kind(), expected, "{code}");
            assert_eq!(error.code(), Some(code));
        }
    }

    #[test]
    fn a_row_code_counts_even_when_the_answer_says_success() {
        let body = r#"{"code":"0","msg":"","data":[{"ordId":"","sCode":"51008","sMsg":"low"}]}"#;
        let reply = Reply::new(NAME, 200, body);
        let error = decode(&reply, "/api/v5/trade/order", true).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InsufficientFunds);
        assert_eq!(error.code(), Some("51008"));
    }
}
