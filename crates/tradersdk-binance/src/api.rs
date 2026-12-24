//! Sending a request to Binance and reading what it answers.

use std::fmt::Display;

use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, MarketType, OrderSocket,
};
use tradersdk_core::http::{
    percent_encode, ApiRequest, HttpClient, Method, Mode, RateLimit, Reply,
};
use tradersdk_core::num::plain;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};

use crate::config::{self, NAME};
use crate::orders::{self, Protocol};
use crate::wire::Depth;

/// How long a signed request stays valid, in milliseconds.
pub(crate) const RECV_WINDOW: u32 = 5000;

/// Weight an address can use on the spot market.
const SPOT_LIMIT: RateLimit = RateLimit::per_minute(6000);

/// Weight an address can use on the contracts.
const SWAP_LIMIT: RateLimit = RateLimit::per_minute(2400);

/// Header with the key of the account.
const KEY: &str = "X-MBX-APIKEY";

/// Sizes of a contract book that Binance answers with.
const DEPTHS: [u32; 7] = [5, 10, 20, 50, 100, 500, 1_000];

/// Path of the key that opens the account stream of the contracts.
const LISTEN_KEY: &str = "/fapi/v1/listenKey";

/// Whether a request carries the signature of the account.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Access {
    Public,
    Signed,
}

/// Parameters of a request, in the order they were set.
#[derive(Clone, Default)]
pub(crate) struct Params(pub Vec<(&'static str, String)>);

impl Params {
    /// The parameters of a request about one instrument.
    pub fn of(native: &str) -> Self {
        Self::default().set("symbol", native)
    }

    pub fn set(mut self, name: &'static str, value: impl Display) -> Self {
        self.0.push((name, value.to_string()));
        self
    }

    pub fn number(self, name: &'static str, value: Decimal) -> Self {
        self.set(name, plain(value))
    }

    /// Set a parameter that can be absent.
    pub fn maybe(self, name: &'static str, value: Option<impl Display>) -> Self {
        match value {
            Some(value) => self.set(name, value),
            None => self,
        }
    }

    /// The parameters as HTTP takes them, percent-encoded.
    fn encoded(&self) -> String {
        let pairs = self.0.iter();
        let pairs: Vec<String> = pairs
            .map(|(name, value)| format!("{name}={}", percent_encode(value)))
            .collect();
        pairs.join("&")
    }
}

/// A refusal.
#[derive(Deserialize)]
struct Refused {
    code: i64,
    #[serde(default)]
    msg: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListenKey {
    pub listen_key: String,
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
        let host = config::http(config.market_type);
        let base = config.choose(NAME, host.live, Some(host.test))?;
        let limit = match config.market_type {
            MarketType::Spot => SPOT_LIMIT,
            MarketType::Swap => SWAP_LIMIT,
        };
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(limit))?;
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

    pub fn market(&self) -> MarketType {
        self.config.market_type
    }

    /// Read something. `weight` is what the request costs at Binance.
    pub async fn get<T: DeserializeOwned>(
        &self,
        access: Access,
        path: &str,
        weight: u32,
        params: &Params,
    ) -> ExchangeResult<T> {
        let request = || {
            let query = match access {
                Access::Public => params.encoded(),
                Access::Signed => self.sign(params)?,
            };
            let request = ApiRequest::new(Method::Get, self.url(path, &query)).weight(weight);
            match access {
                Access::Public => Ok(request),
                Access::Signed => self.with_key(request),
            }
        };
        let decode = |reply: &Reply| decode(self.market(), reply, path);
        self.http.send(Mode::Read, request, decode).await
    }

    /// Change something: an order over the WebSocket, and over HTTP while that
    /// is not open. The rest is over HTTP only. Never repeated.
    pub async fn change<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        params: &Params,
    ) -> ExchangeResult<T> {
        if let Some(name) = orders::name_of(method, path) {
            let credentials = self.config.require_credentials(NAME)?;
            let request = |id: &str| Ok(orders::request(id, name, credentials, params));
            let decode = |text: &str| orders::decode(self.market(), text, path);
            if let Some(answer) = self.orders.call(request, decode).await {
                return answer;
            }
        }
        let request = || {
            let signed = self.sign(params)?;
            // A DELETE request has no body.
            self.with_key(match method {
                Method::Get | Method::Delete => ApiRequest::new(method, self.url(path, &signed)),
                Method::Post | Method::Put => {
                    ApiRequest::new(method, self.url(path, "")).form(signed)
                }
            })
        };
        let decode = |reply: &Reply| decode(self.market(), reply, path);
        self.http.send(Mode::Write, request, decode).await
    }

    /// Get an order book with at least so many levels, as far as Binance has
    /// them.
    pub async fn depth(&self, native: &str, levels: u32) -> ExchangeResult<Depth> {
        let (path, limit, weight) = match self.market() {
            MarketType::Spot => {
                let limit = levels.clamp(1, 5_000);
                let weight = match limit {
                    ..=100 => 5,
                    101..=500 => 25,
                    501..=1_000 => 50,
                    _ => 250,
                };
                ("/api/v3/depth", limit, weight)
            }
            MarketType::Swap => {
                let limit = DEPTHS.into_iter().find(|size| *size >= levels);
                let limit = limit.unwrap_or(1_000);
                let weight = match limit {
                    ..=50 => 2,
                    51..=100 => 5,
                    101..=500 => 10,
                    _ => 20,
                };
                ("/fapi/v1/depth", limit, weight)
            }
        };
        let params = Params::of(native).set("limit", limit);
        self.get(Access::Public, path, weight, &params).await
    }

    /// Get the key of the account stream of the contracts, which lives for an
    /// hour. Asking again gives the same key and another hour.
    pub async fn listen_key(&self) -> ExchangeResult<String> {
        let request = || self.with_key(ApiRequest::new(Method::Post, self.url(LISTEN_KEY, "")));
        let decode = |reply: &Reply| decode::<ListenKey>(self.market(), reply, LISTEN_KEY);
        let answer = self.http.send(Mode::Read, request, decode).await?;
        Ok(answer.listen_key)
    }

    fn url(&self, path: &str, query: &str) -> String {
        match query {
            "" => format!("{}{path}", self.base),
            _ => format!("{}{path}?{query}", self.base),
        }
    }

    fn with_key(&self, request: ApiRequest) -> ExchangeResult<ApiRequest> {
        let credentials = self.config.require_credentials(NAME)?;
        Ok(request.header(KEY, credentials.api_key.expose()))
    }

    fn sign(&self, params: &Params) -> ExchangeResult<String> {
        let credentials = self.config.require_credentials(NAME)?;
        let params = params
            .clone()
            .set("recvWindow", RECV_WINDOW)
            .set("timestamp", timestamp_ms());
        Ok(signed(credentials.api_secret.expose(), params))
    }
}

/// The parameters with their signature, which goes last.
pub(crate) fn signed(secret: &str, params: Params) -> String {
    let signature = hmac_sign(secret, &params.encoded());
    params.set("signature", signature).encoded()
}

fn decode<T: DeserializeOwned>(market: MarketType, reply: &Reply, path: &str) -> ExchangeResult<T> {
    if reply.is_success() {
        return reply.json();
    }
    let status = reply.status;
    // An answer of the firewall or about the country of the caller.
    if matches!(status, 403 | 451) {
        return Err(ExchangeError::new(
            ErrorKind::PermissionDenied,
            NAME,
            format!("status {status} for {path}: the address is not served"),
        ));
    }
    Err(match reply.json::<Refused>() {
        Ok(refused) => refusal(market, refused.code, &refused.msg, path),
        Err(_) => ExchangeError::new(
            ErrorKind::Exchange,
            NAME,
            format!("status {status} for {path}"),
        ),
    })
}

/// The error for a code of Binance.
pub(crate) fn refusal(market: MarketType, code: i64, message: &str, path: &str) -> ExchangeError {
    let kind = match (market, code) {
        // The matching engine gives its reason in the message.
        (_, -1010 | -2010 | -2011) => reason(message),
        (MarketType::Spot, _) => spot_kind(code),
        (MarketType::Swap, _) => swap_kind(code),
    };
    let kind = kind.or_else(|| common_kind(code)).unwrap_or(
        // A wrong value: of an order, or of another request.
        if path.ends_with("rder") && matches!(code, -5999..=-4000 | -1199..=-1100) {
            ErrorKind::InvalidOrder
        } else {
            ErrorKind::Exchange
        },
    );
    ExchangeError::new(kind, NAME, message).with_code(code)
}

fn reason(message: &str) -> Option<ErrorKind> {
    let message = message.to_lowercase();
    let says = |part: &str| message.contains(part);
    Some(if says("unknown order") {
        ErrorKind::OrderNotFound
    } else if says("insufficient balance") {
        ErrorKind::InsufficientFunds
    } else if says("disabled on this account")
        || says("may not place or cancel")
        || says("not permitted for this account")
    {
        ErrorKind::PermissionDenied
    } else {
        ErrorKind::OrderRejected
    })
}

/// Codes with the same meaning on both markets.
fn common_kind(code: i64) -> Option<ErrorKind> {
    Some(match code {
        // The answer to a request that may have been carried out.
        -1000 | -1001 | -1006 | -1007 | -1016 => ErrorKind::Unavailable,
        -1003 | -1008 | -1015 | -1034 => ErrorKind::RateLimited,
        -1002 | -1021 | -1022 | -1099 | -2008 | -2014 | -2015 => ErrorKind::Authentication,
        -1121 => ErrorKind::SymbolNotFound,
        -2013 => ErrorKind::OrderNotFound,
        -1013 | -1014 | -1020 | -1111 => ErrorKind::InvalidOrder,
        _ => return None,
    })
}

fn spot_kind(code: i64) -> Option<ErrorKind> {
    Some(match code {
        -1004 | -3000 => ErrorKind::Unavailable,
        // The order is in the archive, which the API does not read.
        -2026 => ErrorKind::OrderNotFound,
        -1220 | -2016 | -2021 | -2022 => ErrorKind::OrderRejected,
        -2039 => ErrorKind::InvalidOrder,
        _ => return None,
    })
}

fn swap_kind(code: i64) -> Option<ErrorKind> {
    Some(match code {
        -4056 | -4057 | -5028 => ErrorKind::Authentication,
        -1005 | -1011 | -4087 | -4088 | -4192 | -4202 | -4203 | -4205 | -4206 | -4403..=-4400 => {
            ErrorKind::PermissionDenied
        }
        -4144 | -20121 => ErrorKind::SymbolNotFound,
        -20124 => ErrorKind::OrderNotFound,
        -2018 | -2019 | -2024 | -2028 | -4050 | -4051 => ErrorKind::InsufficientFunds,
        -2022..=-2020
        | -2027..=-2025
        | -4118..=-4116
        | -4131
        | -4142..=-4140
        | -4208
        | -4209
        | -5022
        | -5021
        | -5027..=-5024
        | -20130
        | -20132
        | -20198 => ErrorKind::OrderRejected,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORDER: &str = "/fapi/v1/order";

    /// The example of the Binance documentation (REST API, HMAC keys).
    #[test]
    fn the_signature_is_the_documented_one() {
        let params = Params::of("LTCBTC")
            .set("side", "BUY")
            .set("type", "LIMIT")
            .set("timeInForce", "GTC")
            .set("quantity", 1)
            .set("price", "0.1")
            .set("recvWindow", 5000)
            .set("timestamp", 1_499_827_319_559_i64);
        let secret = "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j";
        assert_eq!(
            signed(secret, params),
            "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1\
             &recvWindow=5000&timestamp=1499827319559\
             &signature=c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    #[test]
    fn values_are_encoded_before_they_are_signed() {
        let params = Params::of("币BTC").set("newClientOrderId", "a b");
        assert_eq!(
            params.encoded(),
            "symbol=%E5%B8%81BTC&newClientOrderId=a%20b"
        );
    }

    #[test]
    fn codes_have_their_kinds() {
        use ErrorKind::*;
        use MarketType::{Spot, Swap};
        let kinds = [
            (Spot, -1003, "", RateLimited),
            (Swap, -1007, "", Unavailable),
            (Swap, -1021, "", Authentication),
            (Spot, -2015, "", Authentication),
            (Swap, -1121, "", SymbolNotFound),
            (Spot, -1013, "Filter failure: LOT_SIZE", InvalidOrder),
            (Spot, -1102, "", InvalidOrder),
            (Spot, -2011, "Unknown order sent.", OrderNotFound),
            (Swap, -2013, "", OrderNotFound),
            (Spot, -2010, "Market is closed.", OrderRejected),
            (
                Spot,
                -2010,
                "Account has insufficient balance for requested action.",
                InsufficientFunds,
            ),
            (
                Spot,
                -2010,
                "This symbol is not permitted for this account.",
                PermissionDenied,
            ),
            (Swap, -2019, "", InsufficientFunds),
            (Swap, -2022, "", OrderRejected),
            (Swap, -4061, "", InvalidOrder),
            (Swap, -4164, "", InvalidOrder),
            (Swap, -5022, "", OrderRejected),
            (Swap, -20124, "", OrderNotFound),
        ];
        for (market, code, message, expected) in kinds {
            let error = refusal(market, code, message, ORDER);
            assert_eq!(error.kind(), expected, "{code} {message}");
            assert_eq!(error.code(), Some(code.to_string().as_str()));
        }
        let elsewhere = refusal(Swap, -4028, "", "/fapi/v1/leverage");
        assert_eq!(elsewhere.kind(), Exchange);
    }

    #[test]
    fn a_refused_country_is_not_a_parsing_error() {
        let text = r#"{"code":0,"msg":"Service unavailable from a restricted location"}"#;
        let error = decode::<Refused>(MarketType::Spot, &Reply::new(NAME, 451, text), "/x")
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    }
}
