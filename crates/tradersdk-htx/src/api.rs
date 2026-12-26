//! Sending a request to HTX and reading what it answers.

use serde::de::DeserializeOwned;
use serde_json::Value;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket,
};
use tradersdk_core::http::{query, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};

use crate::config::{CONTRACT_HTTP, NAME, SPOT_HTTP};
use crate::orders::{self, Protocol, Venue};

/// A UID may make 72 requests about orders and 72 other private ones in 3
/// seconds. They are not counted apart here, so all of them fit in 72.
const LIMIT: RateLimit = RateLimit::per_second(24);

/// Parameters of a query.
pub(crate) type Params = Vec<(&'static str, String)>;

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// The HTTP API, and the connections for orders.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    /// Orders of spot, or of USDT-margined contracts.
    orders: OrderSocket,
    /// Orders of coin-margined contracts.
    inverse_orders: OrderSocket,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let spot = config.market_type == tradersdk_core::exchange::MarketType::Spot;
        let base = if spot { SPOT_HTTP } else { CONTRACT_HTTP };
        let base = config.choose(NAME, base, None)?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let socket = |venue| {
            let protocol = Protocol {
                config: config.clone(),
                venue,
            };
            OrderSocket::new(&http, protocol)
        };
        Ok(Self {
            orders: socket(if spot { Venue::Spot } else { Venue::Linear }),
            inverse_orders: socket(Venue::Inverse),
            base: config.http_url(base),
            http,
            config,
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    pub fn orders(&self, venue: Venue) -> &OrderSocket {
        match venue {
            Venue::Inverse => &self.inverse_orders,
            Venue::Spot | Venue::Linear => &self.orders,
        }
    }

    /// Read `path` with these parameters.
    pub async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        params: &[(&'static str, String)],
    ) -> ExchangeResult<T> {
        let request = || {
            let query = match access {
                Access::Public => query(params.iter().map(|(k, v)| (*k, v.as_str()))),
                Access::Signed => self.signed("GET", path, params)?,
            };
            let url = match query.as_str() {
                "" => format!("{}{path}", self.base),
                _ => format!("{}{path}?{query}", self.base),
            };
            Ok(ApiRequest::new(Method::Get, url))
        };
        self.http.send(Mode::Read, request, decode).await
    }

    /// Change something. Never repeated.
    pub async fn post<T: DeserializeOwned>(&self, path: &str, body: &Value) -> ExchangeResult<T> {
        self.send_post(Mode::Write, path, body).await
    }

    /// Read something that HTX only answers to a POST.
    pub async fn post_read<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<T> {
        self.send_post(Mode::Read, path, body).await
    }

    async fn send_post<T: DeserializeOwned>(
        &self,
        mode: Mode,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<T> {
        let body = body.to_string();
        let request = || {
            let query = self.signed("POST", path, &[])?;
            let url = format!("{}{path}?{query}", self.base);
            Ok(ApiRequest::new(Method::Post, url).json(body.clone()))
        };
        self.http.send(mode, request, decode).await
    }

    /// Place or cancel an order over the WebSocket. `None` means that the
    /// connection is not open and nothing was sent: use HTTP then.
    pub async fn socket<T: DeserializeOwned>(
        &self,
        venue: Venue,
        action: &str,
        body: &Value,
    ) -> Option<ExchangeResult<T>> {
        let request = |id: &str| Ok(orders::request(venue, id, action, body));
        let answer = |text: &str| orders::decode(text);
        self.orders(venue).call(request, answer).await
    }

    /// The query of a signed request, the signature included.
    fn signed(
        &self,
        method: &str,
        path: &str,
        params: &[(&'static str, String)],
    ) -> ExchangeResult<String> {
        let credentials = self.config.require_credentials(NAME)?;
        let mut all = vec![
            ("AccessKeyId", credentials.api_key.expose().to_owned()),
            ("SignatureMethod", "HmacSHA256".to_owned()),
            ("SignatureVersion", "2".to_owned()),
            ("Timestamp", utc(timestamp_ms())),
        ];
        all.extend(params.iter().cloned());
        all.sort_by(|a, b| a.0.cmp(b.0));
        let sorted = query(all.iter().map(|(k, v)| (*k, v.as_str())));
        let signature = sign(
            credentials.api_secret.expose(),
            method,
            host_of(&self.base),
            path,
            &sorted,
        );
        Ok(format!(
            "{sorted}&Signature={}",
            tradersdk_core::http::percent_encode(&signature)
        ))
    }
}

/// The signature HTX asks for, over HTTP and over WebSockets.
pub(crate) fn sign(secret: &str, method: &str, host: &str, path: &str, sorted: &str) -> String {
    hmac_sign_base64(secret, &format!("{method}\n{host}\n{path}\n{sorted}"))
}

/// Host and port of a URL, as the signature names them.
pub(crate) fn host_of(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    rest.split('/').next().unwrap_or(rest)
}

/// `YYYY-MM-DDThh:mm:ss` in UTC.
pub(crate) fn utc(time_ms: i64) -> String {
    let seconds = time_ms.div_euclid(1_000);
    let (days, rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Days to a calendar date, counted in 400 year cycles from 0000-03-01.
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = (month_from_march + 2) % 12 + 1;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
        rest / 3_600,
        rest % 3_600 / 60,
        rest % 60
    )
}

/// The parts of an answer that say whether it was done. Spot, the two kinds of
/// contracts and the order sockets each name them their own way.
pub(crate) fn check(body: &Value) -> ExchangeResult<()> {
    let text = |names: &[&str]| {
        names.iter().find_map(|name| match &body[*name] {
            Value::String(text) if !text.is_empty() => Some(text.clone()),
            Value::Number(number) => Some(number.to_string()),
            _ => None,
        })
    };
    let code = text(&["code", "err-code", "err_code"]);
    let status = body["status"].as_str();
    let message = text(&["err-msg", "err_msg", "message", "msg"]).unwrap_or_default();
    let done = match (status, code.as_deref()) {
        (Some("error"), _) => false,
        (_, Some("200" | "0")) | (Some("ok"), None) => true,
        (_, None) => {
            return Err(ExchangeError::invalid_response(
                NAME,
                "the answer does not say whether it was done",
            ))
        }
        _ => false,
    };
    match done {
        true => Ok(()),
        false => Err(refusal(code.as_deref().unwrap_or(""), &message)),
    }
}

/// Read an answer. HTX refuses with status 200 and a code in the body.
fn decode<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    let body: Value = reply.json()?;
    check(&body)?;
    serde_json::from_value(body)
        .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
}

/// The error for a code of HTX.
pub(crate) fn refusal(code: &str, message: &str) -> ExchangeError {
    let error = ExchangeError::new(kind(code, message), NAME, message);
    match code {
        "" => error,
        _ => error.with_code(code),
    }
}

fn kind(code: &str, message: &str) -> ErrorKind {
    let lower = message.to_lowercase();
    match code {
        "401"
        | "403"
        | "1003"
        | "2001"
        | "2002"
        | "2003"
        | "api-signature-check-failed"
        | "api-signature-not-valid"
        | "login-required" => ErrorKind::Authentication,
        "api-not-support-temp-addr" | "2011" | "1220" => ErrorKind::PermissionDenied,
        "1013" | "1014" | "1066" | "base-symbol-error" | "invalid symbol" | "require-symbol" => {
            ErrorKind::SymbolNotFound
        }
        "1017"
        | "1061"
        | "order-orderstate-error"
        | "order-queryorder-invalid"
        | "base-record-invalid"
        | "base-not-found" => ErrorKind::OrderNotFound,
        "1047"
        | "1048"
        | "account-frozen-balance-insufficient-error"
        | "dw-insufficient-balance" => ErrorKind::InsufficientFunds,
        "1032" | "2004" | "base-request-exceed-frequency-limit" | "rate-too-many-requests" => {
            ErrorKind::RateLimited
        }
        "500"
        | "1000"
        | "1001"
        | "1002"
        | "1004"
        | "6021"
        | "system-maintenance"
        | "gateway-internal-error"
        | "timeout"
        | "order-update-error" => ErrorKind::Unavailable,
        "1034"
        | "1036"
        | "1037"
        | "1038"
        | "1039"
        | "1040"
        | "1041"
        | "1042"
        | "1043"
        | "1044"
        | "1051"
        | "1067"
        | "1094"
        | "1461"
        | "14610"
        | "14620"
        | "invalid-amount"
        | "invalid.client.order.id"
        | "base-symbol-trade-disabled"
        | "symbol trade not open now" => ErrorKind::InvalidOrder,
        _ if code.starts_with("order-") => ErrorKind::InvalidOrder,
        _ if lower.contains("insufficient") => ErrorKind::InsufficientFunds,
        _ if lower.contains("request limit") || lower.contains("too many requests") => {
            ErrorKind::RateLimited
        }
        _ if lower.contains("no permission") => ErrorKind::PermissionDenied,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected values come from `openssl dgst -sha256 -hmac` over the same
    /// lines.
    #[test]
    fn signatures_match_openssl() {
        let spot = "accessKey=0000-key&signatureMethod=HmacSHA256&signatureVersion=2.1\
                    &timestamp=2026-12-24T11%3A22%3A33";
        assert_eq!(
            sign("test-secret", "GET", "api.huobi.pro", "/ws/v2", spot),
            "QOtap+vhXg7hlJ7eAYnh68v7gKng7XEVOCyrAoT3uAU="
        );
        let contracts = "AccessKeyId=0000-key&SignatureMethod=HmacSHA256&SignatureVersion=2\
                         &Timestamp=2026-12-24T11%3A22%3A33";
        assert_eq!(
            sign(
                "test-secret",
                "POST",
                "api.hbdm.com",
                "/v5/trade/order",
                contracts
            ),
            "V235Yz1zxkI8ZJ7w8Ait0CLHWupl3bOquDhwGiHInhY="
        );
    }

    #[test]
    fn times_are_written_as_htx_reads_them() {
        assert_eq!(utc(1_798_111_353_999), "2026-12-24T11:22:33");
        assert_eq!(utc(951_827_696_000), "2000-02-29T12:34:56");
    }
}
