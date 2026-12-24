//! Requests to LBank: how they are signed and how answers and errors are read.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::utils::hmac_sign;

use crate::config::{HTTP, NAME};

/// The documented limit of a private endpoint and of public requests of an
/// address.
const LIMIT: RateLimit = RateLimit::per_second(10);

/// The code of "nothing to change": the leverage or the mode already is what
/// was asked for.
pub(crate) const UNCHANGED: [&str; 2] = ["2021062", "2021067"];

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
}

impl Api {
    /// An adapter made for a test network can be built by
    /// [`LbankTrader::new`](crate::LbankTrader::new), but every call of it is
    /// refused: there is no such network.
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        Ok(Self { config, http })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    fn url(&self, path: &str) -> ExchangeResult<String> {
        let base = self.config.choose(NAME, HTTP, None)?;
        Ok(format!("{}{path}", self.config.http_url(base)))
    }

    /// Public market data, which LBank takes as a POST with a JSON body.
    pub async fn public<T: DeserializeOwned>(&self, path: &str, body: &Value) -> ExchangeResult<T> {
        let url = self.url(path)?;
        let body = body.to_string();
        let request = || {
            let request = ApiRequest::new(Method::Post, url.clone()).json(body.clone());
            Ok(stamped(request, &now_ns()))
        };
        self.http.send(Mode::Read, request, decode).await
    }

    /// A signed GET.
    pub async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, &str)],
    ) -> ExchangeResult<T> {
        let query = sorted_query(params);
        let url = match query.as_str() {
            "" => self.url(path)?,
            _ => format!("{}?{query}", self.url(path)?),
        };
        let request = || {
            let request = ApiRequest::new(Method::Get, url.clone());
            self.signed(request, "GET", path, &query, "")
        };
        self.http.send(Mode::Read, request, decode).await
    }

    /// A signed POST that only reads, and may be repeated.
    pub async fn read<T: DeserializeOwned>(&self, path: &str, body: &Value) -> ExchangeResult<T> {
        self.post(Mode::Read, path, body).await
    }

    /// A signed POST that changes something. It is sent once: when its answer
    /// is lost the outcome is unknown.
    pub async fn write<T: DeserializeOwned>(&self, path: &str, body: &Value) -> ExchangeResult<T> {
        self.post(Mode::Write, path, body).await
    }

    async fn post<T: DeserializeOwned>(
        &self,
        mode: Mode,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<T> {
        let url = self.url(path)?;
        let body = body.to_string();
        let request = || {
            let request = ApiRequest::new(Method::Post, url.clone()).json(body.clone());
            let hash = hex::encode(Sha256::digest(body.as_bytes()));
            self.signed(request, "POST", path, "", &hash)
        };
        self.http.send(mode, request, decode).await
    }

    fn signed(
        &self,
        request: ApiRequest,
        method: &str,
        path: &str,
        query: &str,
        body_hash: &str,
    ) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        let time = now_ns();
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let signature = sign(
            credentials.api_secret.expose(),
            [method, path, query, body_hash, &time, &nonce],
        );
        Ok(stamped(request, &time)
            .header("ex-api-key", credentials.api_key.expose())
            .header("ex-nonce", nonce)
            .header("ex-signature", signature))
    }
}

/// The headers LBank wants on every request. The time is in nanoseconds.
fn stamped(request: ApiRequest, time_ns: &str) -> ApiRequest {
    request
        .header("ex-timestamp", time_ns)
        .header("ex-client-type", "API")
}

fn now_ns() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .to_string()
}

/// The signed text is six lines: method, path, sorted query, hash of the body,
/// time and nonce.
fn sign(secret: &str, parts: [&str; 6]) -> String {
    hmac_sign(secret, &parts.join("\n"))
}

/// The query in the order it is signed and sent in: by name, then by value.
fn sorted_query(params: &[(&str, &str)]) -> String {
    let mut pairs: Vec<(String, String)> = params
        .iter()
        .map(|(name, value)| (percent_encode(name), percent_encode(value)))
        .collect();
    pairs.sort();
    let pairs: Vec<String> = pairs
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    pairs.join("&")
}

/// Every answer has HTTP status 200 and says itself how the request went.
#[derive(Deserialize)]
struct Head {
    code: Value,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Deserialize)]
struct Body<T> {
    data: T,
}

/// The code comes first: a failed public request still carries `data` with
/// empty values.
fn decode<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    let head: Head = reply.json()?;
    let code = match &head.code {
        Value::String(code) => code.clone(),
        code => code.to_string(),
    };
    if code != "200" && code != "0" {
        return Err(refusal(&code, head.message.as_deref().unwrap_or_default()));
    }
    let body: Body<T> = reply.json()?;
    Ok(body.data)
}

pub(crate) fn refusal(code: &str, message: &str) -> ExchangeError {
    let note = match code {
        "1710015" => " (LBank takes only V3 API keys here)",
        "1710018" => " (LBank opens order placement to an account on request)",
        _ => "",
    };
    ExchangeError::new(kind(code, message), NAME, format!("{message}{note}")).with_code(code)
}

fn kind(code: &str, message: &str) -> ErrorKind {
    let Ok(code) = code.parse::<i64>() else {
        return ErrorKind::Exchange;
    };
    match code {
        // The order may or may not be there.
        1_710_011 | 2_020_023 | 2_021_001 | 2_022_019 => ErrorKind::OutcomeUnknown,
        // Busy: after a write the client turns this into an unknown outcome.
        2_020_002 | 2_021_073 | 2_022_061 => ErrorKind::Unavailable,
        1_710_012 | 2_020_020 => ErrorKind::RateLimited,
        1_710_004 | 1_710_015 | 1_710_017 | 1_710_018 | 1_710_019 | 2_020_010 | 2_020_024
        | 2_020_026 | 2_020_027 | 2_020_032 => ErrorKind::PermissionDenied,
        1_710_002..=1_710_010 | 1_710_013..=1_710_023 => ErrorKind::Authentication,
        2_021_008 | 2_021_032 | 2_021_038 | 2_021_044 | 2_021_049 | 2_022_038 | 2_023_042 => {
            ErrorKind::InsufficientFunds
        }
        2_020_029 | 2_022_039 | 2_021_039 | 2_022_031 | 2_022_032 => ErrorKind::OrderNotFound,
        2_021_069 => ErrorKind::PositionNotFound,
        2_021_064 | 2_022_001 | 2_022_002 => ErrorKind::SymbolNotFound,
        // The same code also refuses a range of history that is too long.
        2_012_001 if message.to_lowercase().contains("symbol") => ErrorKind::SymbolNotFound,
        2_021_003
        | 2_021_004
        | 2_021_124
        | 2_021_170
        | 2_021_171
        | 2_021_252
        | 2_021_253
        | 2_022_006..=2_022_013
        | 2_022_023..=2_022_025
        | 2_022_112
        | 2_022_113 => ErrorKind::InvalidOrder,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIME: &str = "1716508800000000000";
    const NONCE: &str = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4";

    /// The expected values were made with openssl from the rule in the
    /// documentation, not with this code.
    #[test]
    fn signs_as_documented() {
        let body = concat!(
            r#"{"category":"spot","symbol":"btc_usdt","side":"BUY","orderType":"Limit","#,
            r#""qty":"20","price":"0.7","timeInForce":"GTC"}"#,
        );
        let hash = hex::encode(Sha256::digest(body.as_bytes()));
        assert_eq!(
            hash,
            "e89a20c7a3ffb82a15963e63826da804ca93f396cdc4a87f56ac6897d73d8575"
        );
        let parts = ["POST", "/api/v3/order/create", "", &hash, TIME, NONCE];
        assert_eq!(
            sign("test-secret", parts),
            "233372fb1feba8830769a7233b76d2e4daa97776bc48bb0b8f90e233660ffed5"
        );
        let query = sorted_query(&[("symbol", "BTCUSDT"), ("category", "linear")]);
        assert_eq!(query, "category=linear&symbol=BTCUSDT");
        let parts = ["GET", "/api/v3/order/realtime", &query, "", TIME, NONCE];
        assert_eq!(
            sign("test-secret", parts),
            "5bdec4a480e334792d5e9336d3b72ca62ed43d49b166f9ef283e4519f663c27c"
        );
    }

    #[test]
    fn codes_say_what_happened() {
        for (code, message, expected) in [
            ("1710003", "Invalid api key", ErrorKind::Authentication),
            ("1710018", "no access", ErrorKind::PermissionDenied),
            ("1710012", "too many", ErrorKind::RateLimited),
            ("2021001", "timeout", ErrorKind::OutcomeUnknown),
            ("2020002", "busy", ErrorKind::Unavailable),
            ("2021008", "balance", ErrorKind::InsufficientFunds),
            ("2020029", "no order", ErrorKind::OrderNotFound),
            ("2012001", "invalid symbol", ErrorKind::SymbolNotFound),
            (
                "2012001",
                "history range cannot exceed 90 days",
                ErrorKind::Exchange,
            ),
            ("2022006", "price", ErrorKind::InvalidOrder),
            ("9999999", "something new", ErrorKind::Exchange),
            ("odd", "not a number", ErrorKind::Exchange),
        ] {
            let error = refusal(code, message);
            assert_eq!(error.kind(), expected, "{code} {message}");
            assert_eq!(error.code(), Some(code));
        }
    }
}
