//! Signing, the reply envelope and the error codes.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket, Partner,
};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::config::{FUTURES_HTTP, KEY_VERSION, NAME, REQUESTS_PER_SECOND, SPOT_HTTP};
use crate::orders;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Host {
    Spot,
    Futures,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Public,
    Private,
}

#[derive(Deserialize)]
struct Envelope {
    code: String,
    #[serde(default)]
    msg: Option<String>,
    #[serde(default)]
    data: Value,
}

#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    orders: OrderSocket,
    pub(crate) key_version: &'static str,
}

impl Api {
    pub(crate) fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let http = HttpClient::new(
            NAME,
            config.credentials.clone(),
            Some(RateLimit::per_second(REQUESTS_PER_SECOND)),
        )?;
        let orders = OrderSocket::new(&http, orders::Protocol::new(config.clone()));
        Ok(Self {
            config,
            http,
            orders,
            key_version: KEY_VERSION,
        })
    }

    pub(crate) fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    pub(crate) fn orders(&self) -> &OrderSocket {
        &self.orders
    }

    /// Send an order request over the WebSocket. `None` means that the exchange
    /// has not got it: send it over HTTP then.
    pub(crate) async fn over_socket<T: DeserializeOwned>(
        &self,
        op: &str,
        args: &Value,
    ) -> Option<ExchangeResult<T>> {
        let request = |id: &str| Ok(orders::request(id, op, args));
        self.orders.call(request, orders::decode::<T>).await
    }

    // A test config fails here, so no request can reach the real market with it.
    fn base(&self, host: Host) -> ExchangeResult<String> {
        let live = match host {
            Host::Spot => SPOT_HTTP,
            Host::Futures => FUTURES_HTTP,
        };
        Ok(self.config.http_url(self.config.choose(NAME, live, None)?))
    }

    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        host: Host,
        path: &str,
    ) -> ExchangeResult<T> {
        self.send(Mode::Read, access, Method::Get, host, path, None)
            .await
    }

    pub(crate) async fn post<T: DeserializeOwned>(
        &self,
        host: Host,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<T> {
        let body = body.to_string();
        self.send(
            Mode::Write,
            Access::Private,
            Method::Post,
            host,
            path,
            Some(&body),
        )
        .await
    }

    pub(crate) async fn delete<T: DeserializeOwned>(
        &self,
        host: Host,
        path: &str,
    ) -> ExchangeResult<T> {
        self.send(
            Mode::Write,
            Access::Private,
            Method::Delete,
            host,
            path,
            None,
        )
        .await
    }

    /// The token request of a websocket, which only reads however it is sent.
    pub(crate) async fn token<T: DeserializeOwned>(
        &self,
        access: Access,
        host: Host,
        path: &str,
    ) -> ExchangeResult<T> {
        self.send(Mode::Read, access, Method::Post, host, path, None)
            .await
    }

    // `path` carries its query, which is part of what gets signed.
    async fn send<T: DeserializeOwned>(
        &self,
        mode: Mode,
        access: Access,
        method: Method,
        host: Host,
        path: &str,
        body: Option<&str>,
    ) -> ExchangeResult<T> {
        let url = format!("{}{path}", self.base(host)?);
        let keys = match access {
            Access::Public => None,
            Access::Private => {
                let keys = self.config.require_credentials(NAME)?;
                let passphrase = keys.passphrase.as_ref().ok_or_else(|| {
                    ExchangeError::new(ErrorKind::Authentication, NAME, "no API passphrase")
                })?;
                Some((keys, passphrase))
            }
        };
        let build = || {
            let mut request = ApiRequest::new(method, url.clone());
            if let Some(body) = body {
                request = request.json(body);
            }
            if let Some((keys, passphrase)) = keys {
                let timestamp = timestamp_ms().to_string();
                let verb = match method {
                    Method::Get => "GET",
                    Method::Post => "POST",
                    Method::Put => "PUT",
                    Method::Delete => "DELETE",
                };
                let (signature, passphrase) = sign(
                    keys.api_secret.expose(),
                    passphrase.expose(),
                    &timestamp,
                    verb,
                    path,
                    body.unwrap_or_default(),
                );
                request = request
                    .header("KC-API-KEY", keys.api_key.expose())
                    .header("KC-API-SIGN", signature)
                    .header("KC-API-TIMESTAMP", &timestamp)
                    .header("KC-API-PASSPHRASE", passphrase)
                    .header("KC-API-KEY-VERSION", self.key_version);
                if let Some(partner) = &self.config.partner {
                    let signature = partner_sign(partner, &timestamp, keys.api_key.expose());
                    request = request
                        .header("KC-API-PARTNER", &partner.id)
                        .header("KC-API-PARTNER-SIGN", signature)
                        .header("KC-BROKER-NAME", &partner.name)
                        // Without it a wrong signature is ignored in silence
                        // and the order is counted for nobody.
                        .header("KC-API-PARTNER-VERIFY", "true");
                }
            }
            Ok(request)
        };
        self.http.send(mode, build, decode::<T>).await
    }
}

// The signature and the signed passphrase. `path` carries its query.
fn sign(
    secret: &str,
    passphrase: &str,
    timestamp: &str,
    verb: &str,
    path: &str,
    body: &str,
) -> (String, String) {
    let signed = format!("{timestamp}{verb}{path}{body}");
    (
        hmac_sign_base64(secret, &signed),
        hmac_sign_base64(secret, passphrase),
    )
}

/// The signature of a broker over a request with this time and API key.
pub(crate) fn partner_sign(partner: &Partner, timestamp: &str, api_key: &str) -> String {
    let signed = format!("{timestamp}{}{api_key}", partner.id);
    hmac_sign_base64(partner.key.expose(), &signed)
}

/// How long the exchange may take to greet a new connection.
const WELCOME: Duration = Duration::from_secs(10);

// The exchange ignores the id of a ping.
const PING: &str = r#"{"id":"ping","type":"ping"}"#;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Token {
    token: String,
    instance_servers: Vec<Server>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Server {
    endpoint: String,
    ping_interval: u64,
    ping_timeout: u64,
}

impl Api {
    /// Ask for a token, connect with it and wait to be welcomed.
    pub(crate) async fn connect(&self, access: Access, host: Host) -> ExchangeResult<WsConnection> {
        let path = match access {
            Access::Public => "/api/v1/bullet-public",
            Access::Private => "/api/v1/bullet-private",
        };
        let token: Token = self.token(access, host, path).await?;
        let Some(server) = token.instance_servers.first() else {
            return Err(ExchangeError::invalid_response(NAME, "no websocket server"));
        };
        let url = format!(
            "{}?token={}&connectId={}",
            self.config.ws_url(&server.endpoint),
            percent_encode(&token.token),
            uuid::Uuid::new_v4().simple(),
        );
        let every = Duration::from_millis(server.ping_interval.max(10));
        // Without a pong for this long the connection is dead.
        let silence = every + Duration::from_millis(server.ping_timeout.max(10));
        let settings = WsConfig::new(NAME, url)
            .ping(Ping::Text(every, || PING.to_owned()))
            .idle_timeout(silence);
        let mut socket = WsConnection::connect(settings).await?;
        let Frame::Text(text) = socket.next_within(WELCOME).await? else {
            return Err(no_welcome("bytes"));
        };
        let answer: Value = serde_json::from_str(&text).map_err(|_| no_welcome("not JSON"))?;
        match answer["type"].as_str() {
            Some("welcome") => Ok(socket),
            _ => Err(refusal(&answer)),
        }
    }
}

fn no_welcome(got: &str) -> ExchangeError {
    ExchangeError::new(ErrorKind::WebSocket, NAME, format!("no welcome: {got}"))
}

/// A websocket message of type `error`.
pub(crate) fn refusal(message: &Value) -> ExchangeError {
    let code = match &message["code"] {
        Value::String(code) => code.clone(),
        other => other.to_string(),
    };
    let text = message["data"].as_str().unwrap_or("refused");
    let kind = match code.as_str() {
        "401" => ErrorKind::Authentication,
        "403" => ErrorKind::PermissionDenied,
        "429" | "509" => ErrorKind::RateLimited,
        _ => ErrorKind::WebSocket,
    };
    ExchangeError::new(kind, NAME, text.to_owned()).with_code(code)
}

fn decode<T: DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    let succeeded = (200..300).contains(&reply.status);
    let envelope = match reply.json::<Envelope>() {
        Ok(envelope) => envelope,
        Err(error) if succeeded => return Err(error),
        Err(_) => return Err(http_failure(reply)),
    };
    if envelope.code != "200000" {
        let message = envelope.msg.unwrap_or_default();
        let mut error = ExchangeError::new(
            kind_of(&envelope.code, &message, reply.status),
            NAME,
            message,
        )
        .with_code(&envelope.code);
        if error.is_rate_limited() {
            if let Some(wait) = reset_after(reply) {
                error = error.with_retry_after(wait);
            }
        }
        return Err(error);
    }
    if !succeeded {
        return Err(http_failure(reply));
    }
    serde_json::from_value(envelope.data).map_err(|error| {
        ExchangeError::invalid_response(NAME, format!("unexpected reply: {error}"))
    })
}

fn reset_after(reply: &Reply) -> Option<Duration> {
    let millis = reply.header("gw-ratelimit-reset")?.parse().ok()?;
    Some(Duration::from_millis(millis))
}

fn http_failure(reply: &Reply) -> ExchangeError {
    let kind = match reply.status {
        401 => ErrorKind::Authentication,
        403 => ErrorKind::PermissionDenied,
        429 => ErrorKind::RateLimited,
        500..=599 => ErrorKind::Unavailable,
        _ => ErrorKind::Exchange,
    };
    let mut error = ExchangeError::new(kind, NAME, format!("HTTP {}", reply.status));
    if let Some(wait) = reset_after(reply).filter(|_| kind == ErrorKind::RateLimited) {
        error = error.with_retry_after(wait);
    }
    error
}

pub(crate) fn kind_of(code: &str, message: &str, status: u16) -> ErrorKind {
    let message = message.to_ascii_lowercase();
    match code {
        "400001" | "400002" | "400003" | "400004" | "400005" | "400008" | "400009" | "400011"
        | "400201" => ErrorKind::Authentication,
        "400006" | "400007" | "400010" | "400302" | "400303" | "400500" | "400600" | "400700"
        | "411100" => ErrorKind::PermissionDenied,
        "200004" | "102421" | "300003" | "200005" | "230003" | "210021" | "330008" => {
            ErrorKind::InsufficientFunds
        }
        "100001" | "100004" | "126043" if message.contains("not exist") => ErrorKind::OrderNotFound,
        "100004" | "126043" => ErrorKind::OrderNotFound,
        "900001" | "200003" if message.contains("symbol") => ErrorKind::SymbolNotFound,
        "429000" | "429001" | "429002" | "200002" | "1015" => ErrorKind::RateLimited,
        "500000" | "503000" | "504000" => ErrorKind::Unavailable,
        "400100" if message.contains("balance") => ErrorKind::InsufficientFunds,
        "400100" if message.contains("not_exist") || message.contains("not exist") => {
            ErrorKind::OrderNotFound
        }
        "400100" | "300000" | "300004" | "300005" | "300006" | "300007" | "300008" | "300009"
        | "300010" | "300011" | "300012" | "300016" | "300018" | "330005" | "330011" | "330012"
        | "100001" | "4001002" => ErrorKind::InvalidOrder,
        _ if status == 429 => ErrorKind::RateLimited,
        _ if status >= 500 => ErrorKind::Unavailable,
        _ => ErrorKind::Exchange,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(status: u16, body: &str) -> ExchangeError {
        decode::<Value>(&Reply::new(NAME, status, body)).unwrap_err()
    }

    // Computed with `openssl dgst -sha256 -hmac test-secret -binary | base64`.
    #[test]
    fn the_signature_is_what_openssl_computes() {
        let (signature, passphrase) = sign(
            "test-secret",
            "test-pass",
            "1700000000000",
            "POST",
            "/api/v1/orders",
            r#"{"symbol":"XBTUSDTM","size":1}"#,
        );
        assert_eq!(signature, "TgC5ymTuhJ8AIE5tlxkZiLXPKq88qST0XOy15nACyyg=");
        assert_eq!(passphrase, "+KGfNXdTCAFagUD1lg/kgwlqIgMFeba97YWwVk6avzw=");
    }

    // The example of the broker documentation of KuCoin.
    #[test]
    fn the_partner_signature_is_the_one_of_the_documentation() {
        let partner = Partner::new("goodbroker", "goodbrokerND", "e8512b82-a4aa");
        assert_eq!(
            partner_sign(&partner, "1680885532722", "6422da9c97b45100018c6e62"),
            "CN1imIGUz/USkPuhOtGWi5DlZ08VeuVfknJNOPqUEac="
        );
    }

    #[test]
    fn codes_become_kinds() {
        for (code, message, kind) in [
            (
                "400004",
                "Invalid KC-API-PASSPHRASE",
                ErrorKind::Authentication,
            ),
            (
                "200004",
                "Balance insufficient!",
                ErrorKind::InsufficientFunds,
            ),
            (
                "400100",
                "order_not_exist_or_not_allow_to_cancel",
                ErrorKind::OrderNotFound,
            ),
            (
                "400100",
                "Order size increment invalid.",
                ErrorKind::InvalidOrder,
            ),
            (
                "100004",
                "The order does not exist.",
                ErrorKind::OrderNotFound,
            ),
            ("200003", "Invalid symbol.", ErrorKind::SymbolNotFound),
            ("429000", "Too Many Requests", ErrorKind::RateLimited),
            ("999999", "something new", ErrorKind::Exchange),
        ] {
            let body = format!(r#"{{"code":"{code}","msg":"{message}"}}"#);
            let error = failure(400, &body);
            assert_eq!(error.kind(), kind, "{code} {message}");
            assert_eq!(error.code(), Some(code));
        }
    }

    #[test]
    fn a_rate_limit_page_is_a_rate_limit() {
        let error = failure(429, "<html>Too many requests</html>");
        assert_eq!(error.kind(), ErrorKind::RateLimited);
    }
}
