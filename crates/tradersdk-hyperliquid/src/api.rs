//! Sending requests to Hyperliquid and reading what it answers.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tradersdk_core::exchange::{
    ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult, OrderSocket,
};
use tradersdk_core::http::{ApiRequest, HttpClient, Method, Mode, RateLimit, Reply};
use tradersdk_core::utils::timestamp_ms;

use crate::config::{HTTP, HTTP_TEST, NAME};
use crate::orders::{Posts, Protocol};
use crate::signing::{sign, Action, Signature};

/// The weight an address may spend in a minute.
const LIMIT: RateLimit = RateLimit::per_minute(1200);

/// Weights of requests, from the rate limit page.
pub(crate) const LIGHT: u32 = 2;
pub(crate) const HEAVY: u32 = 20;
const EXCHANGE_WEIGHT: u32 = 1;

/// The body of `/exchange`, and the payload of an order over the WebSocket.
#[derive(Serialize)]
pub(crate) struct Signed<'a> {
    action: &'a Action,
    nonce: u64,
    signature: Signature,
}

#[derive(Deserialize)]
pub(crate) struct Envelope {
    pub status: String,
    pub response: Value,
}

/// The HTTP API, and the connection for orders.
#[derive(Clone)]
pub(crate) struct Api {
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    orders: OrderSocket,
    posts: Posts,
    /// Whether the order connection has been asked for: a read alone does not
    /// open it.
    ordering: Arc<AtomicBool>,
    nonce: Arc<AtomicU64>,
}

impl Api {
    pub fn new(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, HTTP, Some(HTTP_TEST))?;
        let http = HttpClient::new(NAME, config.credentials.clone(), Some(LIMIT))?;
        let posts = Posts::default();
        let protocol = Protocol {
            config: config.clone(),
            posts: posts.clone(),
        };
        Ok(Self {
            orders: OrderSocket::new(&http, protocol),
            posts,
            ordering: Arc::default(),
            http,
            base: config.http_url(base),
            config,
            nonce: Arc::default(),
        })
    }

    pub fn config(&self) -> &ExchangeConfig {
        &self.config
    }

    /// The connection for orders, asked for from now on.
    pub fn orders(&self) -> &OrderSocket {
        self.ordering.store(true, Ordering::SeqCst);
        &self.orders
    }

    /// Change a setting: over the order connection if it has been asked for.
    /// A setting alone does not open it.
    pub async fn change(&self, action: &Action) -> ExchangeResult<Value> {
        if self.ordering.load(Ordering::SeqCst) {
            self.order(action).await
        } else {
            self.post(action).await
        }
    }

    /// Read what an order needs: over the order connection while it is open,
    /// and over HTTP otherwise. A read can be asked twice.
    pub async fn read<T: DeserializeOwned>(&self, body: Value, weight: u32) -> ExchangeResult<T> {
        if self.ordering.load(Ordering::SeqCst) {
            let text = body.to_string();
            let request = |id: &str| Ok(self.posts.request(id, "info", &text));
            if let Some(Ok(answer)) = self.orders.call(request, crate::orders::decode_info).await {
                return Ok(answer);
            }
        }
        self.info(body, weight).await
    }

    /// The address of the account, which all private reads name.
    pub fn user(&self) -> ExchangeResult<String> {
        let credentials = self.config.require_credentials(NAME)?;
        let address = credentials.api_key.expose().trim().to_ascii_lowercase();
        let hexadecimal = address
            .strip_prefix("0x")
            .is_some_and(|rest| rest.len() == 40 && rest.bytes().all(|b| b.is_ascii_hexdigit()));
        if hexadecimal {
            Ok(address)
        } else {
            Err(ExchangeError::new(
                ErrorKind::Authentication,
                NAME,
                "the API key is the address of the account: 0x and 40 hexadecimal digits",
            ))
        }
    }

    /// Read from `/info`.
    pub async fn info<T: DeserializeOwned>(&self, body: Value, weight: u32) -> ExchangeResult<T> {
        let url = format!("{}/info", self.base);
        let body = body.to_string();
        let request = || {
            Ok(ApiRequest::new(Method::Post, url.clone())
                .json(body.clone())
                .weight(weight))
        };
        let decode = |reply: &Reply| {
            if !reply.is_success() {
                return Err(refusal(&reply.text(), "err"));
            }
            // A refusal in the envelope of `/exchange` keeps its reason.
            reply
                .json()
                .map_err(|error| match reply.json::<Envelope>() {
                    Ok(envelope) if envelope.status == "err" => {
                        accepted(envelope).map_or_else(|refused| refused, |_| error)
                    }
                    _ => error,
                })
        };
        self.http.send(Mode::Read, request, decode).await
    }

    /// The next nonce: the time in milliseconds, and higher than the last one
    /// even when the clock stands still or goes back.
    fn next_nonce(&self) -> u64 {
        let now = u64::try_from(timestamp_ms()).unwrap_or_default();
        let next = |last: u64| now.max(last + 1);
        let mut last = self.nonce.load(Ordering::SeqCst);
        while let Err(taken) =
            self.nonce
                .compare_exchange(last, next(last), Ordering::SeqCst, Ordering::SeqCst)
        {
            last = taken;
        }
        next(last)
    }

    fn signed<'a>(&self, action: &'a Action) -> ExchangeResult<Signed<'a>> {
        let credentials = self.config.require_credentials(NAME)?;
        let nonce = self.next_nonce();
        let key = credentials.api_secret.expose();
        Ok(Signed {
            signature: sign(action, nonce, key, self.config.testnet)?,
            action,
            nonce,
        })
    }

    /// Change something over HTTP. Never repeated.
    pub async fn post(&self, action: &Action) -> ExchangeResult<Value> {
        let url = format!("{}/exchange", self.base);
        // Signed here so that a bad key is reported before anything is sent.
        let body = serialize(&self.signed(action)?)?;
        let request = || {
            Ok(ApiRequest::new(Method::Post, url.clone())
                .json(body.clone())
                .weight(EXCHANGE_WEIGHT))
        };
        let decode = |reply: &Reply| {
            let envelope: Envelope = match reply.json() {
                Ok(envelope) => envelope,
                Err(_) if !reply.is_success() => return Err(refusal(&reply.text(), "err")),
                Err(error) => return Err(error),
            };
            accepted(envelope)
        };
        self.http.send(Mode::Write, request, decode).await
    }

    /// Place, change or cancel orders: over the WebSocket, and over HTTP while
    /// that is not open. Never repeated.
    pub async fn order(&self, action: &Action) -> ExchangeResult<Value> {
        let request = |id: &str| {
            let payload = serialize(&self.signed(action)?)?;
            Ok(self.posts.request(id, "action", &payload))
        };
        match self.orders().call(request, crate::orders::decode).await {
            Some(answer) => answer,
            None => self.post(action).await,
        }
    }
}

fn serialize(signed: &Signed<'_>) -> ExchangeResult<String> {
    serde_json::to_string(signed)
        .map_err(|error| ExchangeError::new(ErrorKind::Other, NAME, error.to_string()))
}

/// The `response` of an accepted action.
pub(crate) fn accepted(envelope: Envelope) -> ExchangeResult<Value> {
    match envelope.status.as_str() {
        "ok" => Ok(envelope.response),
        "err" => Err(refusal(
            envelope.response.as_str().unwrap_or("no reason given"),
            "err",
        )),
        other => Err(ExchangeError::invalid_response(
            NAME,
            format!("unknown status {other:?}"),
        )),
    }
}

/// An error out of a text of the exchange. It has no codes of its own: `code`
/// says whether the whole request was refused (`err`) or one order (`error`).
pub(crate) fn refusal(message: &str, code: &str) -> ExchangeError {
    let text = message.to_ascii_lowercase();
    let has = |part: &str| text.contains(part);
    let kind = if has("does not exist") && has("user or api wallet") {
        ErrorKind::Authentication
    } else if has("too many") || has("rate limit") {
        ErrorKind::RateLimited
    } else if has("never placed") || has("cannot modify canceled or filled") || has("unknownoid") {
        ErrorKind::OrderNotFound
    } else if has("insufficient") || has("not enough") || has("must deposit") {
        ErrorKind::InsufficientFunds
    } else if has("minimum value")
        || has("tick size")
        || has("invalid size")
        || has("invalid price")
        || has("invalid tp/sl")
        || has("failed to deserialize")
    {
        ErrorKind::InvalidOrder
    } else if has("would have immediately matched")
        || has("could not immediately match")
        || has("reduce only")
        || code == "error"
    {
        ErrorKind::OrderRejected
    } else {
        ErrorKind::Exchange
    };
    ExchangeError::new(kind, NAME, redact(message)).with_code(code)
}

/// Hide addresses: an error can repeat the one of the account.
fn redact(message: &str) -> String {
    let mut shown = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(at) = rest.find("0x") {
        let (before, after) = rest.split_at(at);
        let digits = after[2..].bytes().take_while(u8::is_ascii_hexdigit).count();
        shown.push_str(before);
        // A client id has 32 digits and stays.
        if digits >= 40 {
            shown.push_str("0x…");
        } else {
            shown.push_str(&after[..2 + digits]);
        }
        rest = &after[2 + digits..];
    }
    shown.push_str(rest);
    shown.chars().take(400).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn texts_have_their_kinds() {
        for (text, kind) in [
            (
                "User or API Wallet 0x0123456789012345678901234567890123456789 does not exist.",
                ErrorKind::Authentication,
            ),
            ("Too many cumulative requests sent", ErrorKind::RateLimited),
            (
                "Order was never placed, already canceled, or filled.",
                ErrorKind::OrderNotFound,
            ),
            (
                "Insufficient margin to place order.",
                ErrorKind::InsufficientFunds,
            ),
            (
                "Order must have minimum value of $10.",
                ErrorKind::InvalidOrder,
            ),
            (
                "Price must be divisible by tick size.",
                ErrorKind::InvalidOrder,
            ),
            (
                "Post only order would have immediately matched, bbo was 1@2.",
                ErrorKind::OrderRejected,
            ),
            ("Something new", ErrorKind::Exchange),
        ] {
            assert_eq!(refusal(text, "err").kind(), kind, "{text}");
        }
    }

    #[test]
    fn an_address_is_hidden_and_a_client_id_is_not() {
        let address = "0x0123456789012345678901234567890123456789";
        let id = "0x00000000000000000000000000000001";
        let shown = redact(&format!("wallet {address} order {id}"));
        assert_eq!(shown, format!("wallet 0x… order {id}"));
    }

    #[test]
    fn nonces_never_repeat() {
        let api = Api::new(ExchangeConfig::new(
            tradersdk_core::exchange::MarketType::Swap,
        ))
        .unwrap();
        let threads: Vec<_> = (0..10)
            .map(|_| {
                let api = api.clone();
                std::thread::spawn(move || (0..100).map(|_| api.next_nonce()).collect::<Vec<_>>())
            })
            .collect();
        let mut nonces: Vec<u64> = threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect();
        nonces.sort_unstable();
        nonces.dedup();
        assert_eq!(nonces.len(), 1000);
    }
}
