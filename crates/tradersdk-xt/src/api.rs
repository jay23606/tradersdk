//! Sending a request to XT and reading what it answers.
//!
//! Spot and contracts are two APIs with their own signatures, envelopes and
//! error codes.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::Value;
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::config::{FUTURES_HTTP, NAME, SPOT_HTTP};

/// Public data is limited to 10 requests a second for one address.
const LIMIT: RateLimit = RateLimit::per_second(8);

/// How long a signed spot request stays valid, in milliseconds.
const RECV_WINDOW: &str = "5000";

/// The two lists of instruments. XT sends them unpacked, about 1 MB and 3 MB,
/// which takes longer than the time allowed for any other request.
const LISTS: [&str; 2] = ["/v4/public/symbol", "/future/market/v1/public/symbol/list"];
const LIST_TIMEOUT: Duration = Duration::from_secs(60);

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// What a request carries besides its path.
#[derive(Default)]
pub(crate) struct Params<'a> {
    pub query: &'a [(&'a str, String)],
    /// JSON text. The signature covers these exact bytes.
    pub body: Option<String>,
}

impl<'a> Params<'a> {
    pub fn query(query: &'a [(&'a str, String)]) -> Self {
        Self { query, body: None }
    }

    pub fn body(body: &Value) -> Self {
        Self {
            query: &[],
            body: Some(body.to_string()),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    /// Waits longer, for [`LISTS`] only.
    lists: HttpClient,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let lists = HttpClient::with_timeout(NAME, None, Some(LIMIT), LIST_TIMEOUT)?;
        Ok(Self {
            config,
            http,
            lists,
        })
    }

    fn client(&self, path: &str) -> &HttpClient {
        match LISTS.contains(&path) {
            true => &self.lists,
            false => &self.http,
        }
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The address of `path`. A test account has none, so that it cannot reach
    /// the live market by mistake.
    fn url(&self, base: &'static str, path: &str, query: &str) -> ExchangeResult<String> {
        let base = self.config.choose(NAME, base, None)?;
        let base = self.config.http_url(base);
        Ok(match query {
            "" => format!("{base}{path}"),
            _ => format!("{base}{path}?{query}"),
        })
    }

    /// A request to the spot API. Returns `result` of the answer.
    pub async fn spot<T: DeserializeOwned>(
        &self,
        method: Method,
        mode: Mode,
        access: Access,
        path: &str,
        params: Params<'_>,
    ) -> ExchangeResult<T> {
        let query = encode(params.query);
        let body = params.body;
        let request = || {
            let url = self.url(SPOT_HTTP, path, &query)?;
            let mut request = ApiRequest::new(method, url);
            if let Some(body) = &body {
                request = request.json(body.clone());
            }
            if access == Access::Public {
                return Ok(request);
            }
            let credentials = self.config.require_credentials(NAME)?;
            let key = credentials.api_key.expose();
            let time = timestamp_ms().to_string();
            let signature = hmac_sign(
                credentials.api_secret.expose(),
                &spot_payload(key, &time, method.as_str(), path, &query, body.as_deref()),
            );
            if body.is_none() {
                request = request.header("Content-Type", "application/json");
            }
            Ok(request
                .header("validate-algorithms", "HmacSHA256")
                .header("validate-appkey", key)
                .header("validate-recvwindow", RECV_WINDOW)
                .header("validate-timestamp", time)
                .header("validate-signature", signature))
        };
        let decode = |reply: &Reply| decode(reply, path, spot_envelope);
        self.client(path).send(mode, request, decode).await
    }

    /// A request to the contracts API. Returns `result` of the answer.
    pub async fn futures<T: DeserializeOwned>(
        &self,
        method: Method,
        mode: Mode,
        access: Access,
        path: &str,
        params: Params<'_>,
    ) -> ExchangeResult<T> {
        let query = encode(params.query);
        let body = params.body;
        let request = || {
            let url = self.url(FUTURES_HTTP, path, &query)?;
            let mut request = ApiRequest::new(method, url);
            if let Some(body) = &body {
                request = request.json(body.clone());
            }
            if access == Access::Public {
                return Ok(request);
            }
            let credentials = self.config.require_credentials(NAME)?;
            let key = credentials.api_key.expose();
            let time = timestamp_ms().to_string();
            let signed = body.as_deref().unwrap_or(&query);
            let signature = hmac_sign(
                credentials.api_secret.expose(),
                &futures_payload(key, &time, path, signed),
            );
            if body.is_none() {
                request = request.header("Content-Type", "application/json");
            }
            Ok(request
                .header("validate-appkey", key)
                .header("validate-timestamp", time)
                .header("validate-signature", signature))
        };
        let decode = |reply: &Reply| decode(reply, path, futures_envelope);
        self.client(path).send(mode, request, decode).await
    }
}

/// The text a spot signature covers: the signed headers, then the method, the
/// path, the query and the body.
fn spot_payload(
    key: &str,
    time: &str,
    method: &str,
    path: &str,
    query: &str,
    body: Option<&str>,
) -> String {
    let mut payload = format!(
        "validate-algorithms=HmacSHA256&validate-appkey={key}\
         &validate-recvwindow={RECV_WINDOW}&validate-timestamp={time}#{method}#{path}"
    );
    for part in [Some(query), body].into_iter().flatten() {
        if !part.is_empty() {
            payload.push('#');
            payload.push_str(part);
        }
    }
    payload
}

/// The text a contracts signature covers. Unlike spot it has no method.
fn futures_payload(key: &str, time: &str, path: &str, params: &str) -> String {
    let mut payload = format!("validate-appkey={key}&validate-timestamp={time}#{path}");
    if !params.is_empty() {
        payload.push('#');
        payload.push_str(params);
    }
    payload
}

/// The signature covers the query in the order of its names.
fn encode(params: &[(&str, String)]) -> String {
    let mut params: Vec<_> = params.iter().collect();
    params.sort_by(|a, b| a.0.cmp(b.0));
    params
        .iter()
        .map(|(name, value)| format!("{name}={}", percent_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

/// An answer, unwrapped.
enum Envelope {
    Done(Value),
    /// The code and the message of a refusal.
    Refused(String, String),
}

/// `{"rc":0,"mc":"SUCCESS","ma":[],"result":..}`
fn spot_envelope(body: &mut Value) -> Option<Envelope> {
    Some(match body.get("rc")?.as_i64()? {
        0 => Envelope::Done(body.get_mut("result").map(Value::take).unwrap_or_default()),
        _ => {
            let code = body["mc"].as_str().unwrap_or_default().to_owned();
            let message = match body["ma"].as_array().filter(|list| !list.is_empty()) {
                Some(list) => format!("{code} {}", Value::Array(list.clone())),
                None => code.clone(),
            };
            Envelope::Refused(code, message)
        }
    })
}

/// `{"returnCode":0,"msgInfo":"success","error":null,"result":..}`
fn futures_envelope(body: &mut Value) -> Option<Envelope> {
    Some(match body.get("returnCode")?.as_i64()? {
        0 => Envelope::Done(body.get_mut("result").map(Value::take).unwrap_or_default()),
        _ => {
            let code = match &body["error"]["code"] {
                Value::String(code) => code.clone(),
                Value::Number(code) => code.to_string(),
                _ => String::new(),
            };
            let text = body["error"]["msg"]
                .as_str()
                .or_else(|| body["msgInfo"].as_str())
                .unwrap_or_default();
            let message = format!("{code} {text}").trim().to_owned();
            Envelope::Refused(code, message)
        }
    })
}

fn decode<T: DeserializeOwned>(
    reply: &Reply,
    path: &str,
    envelope: fn(&mut Value) -> Option<Envelope>,
) -> ExchangeResult<T> {
    let unreadable = || match reply.is_success() {
        true => ExchangeError::invalid_response(NAME, format!("not an answer of {path}")),
        false => ExchangeError::new(
            by_status(reply.status),
            NAME,
            format!("HTTP {} on {path}", reply.status),
        ),
    };
    let Ok(mut body) = serde_json::from_slice::<Value>(reply.body()) else {
        return Err(unreadable());
    };
    match envelope(&mut body) {
        Some(Envelope::Done(result)) if reply.is_success() => serde_json::from_value(result)
            .map_err(|error| ExchangeError::invalid_response(NAME, format!("{path}: {error}"))),
        Some(Envelope::Refused(code, message)) => {
            let kind = match kind_of(&code) {
                Some(kind) => kind,
                None if reply.is_success() => ErrorKind::Exchange,
                // A code that is not known yet, not a missing key.
                None if reply.status == 400 && !code.is_empty() => ErrorKind::Exchange,
                None => by_status(reply.status),
            };
            let message = format!("{message} (HTTP {} on {path})", reply.status);
            let error = ExchangeError::new(kind, NAME, message);
            Err(match code.as_str() {
                "" => error,
                _ => error.with_code(code),
            })
        }
        _ => Err(unreadable()),
    }
}

/// The kind of a code of either API. Spot codes are in capitals, contract codes
/// are words.
pub(crate) fn kind_of(code: &str) -> Option<ErrorKind> {
    use ErrorKind::*;
    Some(match code {
        "AUTH_106" => PermissionDenied,
        _ if code.starts_with("AUTH_") => Authentication,
        "SYMBOL_001" | "invalid_symbol" => SymbolNotFound,
        "ORDER_002" | "more_than_available" => InsufficientFunds,
        "ORDER_005" => OrderNotFound,
        "ORDER_006" | "ORDER_008" => InvalidOrder,
        _ if code.starts_with("ORDER_F") || code.starts_with("SYMBOL_") => InvalidOrder,
        "invalid_price"
        | "invalid_quantity_scale"
        | "quantity_can_not_less_than"
        | "invalid_params"
        | "invalid_leverage"
        | "exceed_max_leverage"
        | "symbol_is_not_open_position"
        | "symbol_is_not_trading"
        | "symbol_not_support_openapi"
        | "contract_not_open" => InvalidOrder,
        _ if code.starts_with("trigger_profit_price") || code.starts_with("trigger_stop_price") => {
            InvalidOrder
        }
        "user_can_not_trade"
        | "user_can_not_open_position"
        | "sub_account_not_trade"
        | "account_error" => PermissionDenied,
        _ if code.starts_with("GATEWAY_") || code.starts_with("gateway_") => PermissionDenied,
        "COMMON_002" | "COMMON_003" => Unavailable,
        _ => return None,
    })
}

/// Contracts answer a missing or unknown key with 400 and a refused signature
/// with 403, without a word that says so.
fn by_status(status: u16) -> ErrorKind {
    match status {
        400 | 401 | 403 => ErrorKind::Authentication,
        418 | 429 => ErrorKind::RateLimited,
        500..=599 => ErrorKind::Unavailable,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Key and secret of the examples in the XT documentation. The expected
    // values were computed with openssl over the texts the documentation
    // describes, not with this code.
    const KEY: &str = "3976eb88-76d0-4f6e-a6b2-a57980770085";
    const SECRET: &str = "bc6630d0231fda5cd98794f52c4998659beda290";
    const TIME: &str = "1641446237201";

    fn spot(method: &str, path: &str, query: &str, body: Option<&str>) -> String {
        hmac_sign(SECRET, &spot_payload(KEY, TIME, method, path, query, body))
    }

    fn futures(path: &str, params: &str) -> String {
        hmac_sign(SECRET, &futures_payload(KEY, TIME, path, params))
    }

    #[test]
    fn spot_signatures() {
        let order = r#"{"symbol":"btc_usdt","side":"BUY","type":"LIMIT","timeInForce":"GTC","bizType":"SPOT","price":"39000","quantity":"2"}"#;
        assert_eq!(
            spot("POST", "/v4/order", "", Some(order)),
            "bafd4e1289c00cdec5f79b597c5683a496f57fdd1c293bd15bd15e8162072394"
        );
        assert_eq!(
            spot("GET", "/v4/order", "clientOrderId=abc_1234", None),
            "b7ab196a97dc10ba21c3af6b8d835194bbde91e25fee889881176826d3abbf00"
        );
        assert_eq!(
            spot("GET", "/v4/balances", "", None),
            "6f65f1289568e3ce07cfa8b1b9664e897e19fcaedc063aac74e4e4e510ab006b"
        );
        assert_eq!(
            spot("DELETE", "/v4/order/6216559590087220004", "", None),
            "f272d3795d7046860575678eeda73de44a44101c840a0b6e6f29dc34bbd7a7d4"
        );
    }

    #[test]
    fn contract_signatures() {
        let order = r#"{"symbol":"btc_usdt","orderSide":"BUY","orderType":"LIMIT","origQty":"2","price":"39000","timeInForce":"GTC","positionSide":"LONG"}"#;
        assert_eq!(
            futures("/future/trade/v1/order/create", order),
            "176644c08c019ccd1bff0910f91384bfdabe6814f0a3b324859e2f5b39136b03"
        );
        assert_eq!(
            futures("/future/trade/v1/order/detail", "orderId=1234"),
            "afd5f1d22241700420c3b534762ca18b1f1ccfc078141fe878beb7dfb0d372ea"
        );
        assert_eq!(
            futures("/future/user/v1/balance/list", ""),
            "866cd718030736690ac19cc293859dcfb3330747fd6291e0de7e6fece4821c02"
        );
    }

    #[test]
    fn the_query_is_sorted() {
        let params = [("symbol", "btc_usdt".to_owned()), ("limit", "1".to_owned())];
        assert_eq!(encode(&params), "limit=1&symbol=btc_usdt");
    }
}
