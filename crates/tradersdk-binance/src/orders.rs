//! Orders over the WebSocket API.

use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::Method;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::ws::WsConnection;
use tradersdk_core::Credentials;

use crate::account::connect;
use crate::api::{refusal, Params, RECV_WINDOW};
use crate::config::{orders_ws, NAME};

/// Binance closes a connection after 24 hours.
const RENEW_AFTER: Duration = Duration::from_secs(23 * 3_600);

/// Parameters that are numbers in a message. Prices and sizes are text.
const NUMBERS: [&str; 4] = ["algoId", "orderId", "recvWindow", "timestamp"];

/// The order connection of an account. Every request on it is signed, so there
/// is no sign-in.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
}

/// What says which request a message answers.
#[derive(Deserialize)]
struct Head {
    id: Option<String>,
    event: Option<Event>,
}

#[derive(Deserialize)]
struct Event {
    #[serde(rename = "e", default)]
    kind: String,
}

#[derive(Deserialize)]
struct Answer<T> {
    status: u16,
    result: Option<T>,
    error: Option<Refused>,
}

#[derive(Deserialize)]
struct Refused {
    code: i64,
    #[serde(default)]
    msg: String,
    data: Option<Limit>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Limit {
    /// When requests are taken again, in milliseconds.
    retry_after: Option<i64>,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let host = orders_ws(self.config.market_type);
        let host = self.config.choose(NAME, host.live, Some(host.test))?;
        let url = self.config.ws_url(host);
        connect(format!("{url}?returnRateLimits=false")).await
    }

    fn read(&self, text: &str) -> Incoming {
        match serde_json::from_str::<Head>(text) {
            Ok(Head { id: Some(id), .. }) => Incoming::Answer(id),
            Ok(Head {
                event: Some(event), ..
            }) if event.kind == "serverShutdown" => Incoming::Leaving { refused: None },
            _ => Incoming::Other,
        }
    }

    fn renew_after(&self) -> Option<Duration> {
        Some(RENEW_AFTER)
    }
}

/// The name that a request of the HTTP API has on the order connection. `None`
/// for one that is not there.
pub(crate) fn name_of(method: Method, path: &str) -> Option<&'static str> {
    let (_, call) = path.rsplit_once('/')?;
    match (method, call) {
        (Method::Post, "order") => Some("order.place"),
        (Method::Put, "order") => Some("order.modify"),
        (Method::Delete, "order") => Some("order.cancel"),
        (Method::Post, "algoOrder") => Some("algoOrder.place"),
        (Method::Delete, "algoOrder") => Some("algoOrder.cancel"),
        _ => None,
    }
}

/// The message for a request with these parameters.
pub(crate) fn request(id: &str, name: &str, credentials: &Credentials, params: &Params) -> String {
    let params = params
        .clone()
        .set("apiKey", credentials.api_key.expose())
        .set("recvWindow", RECV_WINDOW)
        .set("timestamp", timestamp_ms());
    let params = signed(credentials.api_secret.expose(), params);
    json!({ "id": id, "method": name, "params": params }).to_string()
}

/// The parameters with their signature. It is made of the bare values in the
/// order of the names.
fn signed(secret: &str, Params(mut params): Params) -> Map<String, Value> {
    params.sort_by_key(|(name, _)| *name);
    let payload: Vec<String> = params
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    let signature = hmac_sign(secret, &payload.join("&"));
    let mut message: Map<String, Value> = params
        .into_iter()
        .map(|(name, value)| {
            let number = value.parse::<i64>().ok();
            let value = match number.filter(|_| NUMBERS.contains(&name)) {
                Some(number) => json!(number),
                None => json!(value),
            };
            (name.to_owned(), value)
        })
        .collect();
    message.insert("signature".to_owned(), json!(signature));
    message
}

/// Read an answer. The codes are those of the HTTP API at `path`.
pub(crate) fn decode<T: DeserializeOwned>(
    market: MarketType,
    text: &str,
    path: &str,
) -> ExchangeResult<T> {
    let answer: Answer<T> = serde_json::from_str(text).map_err(|error| {
        ExchangeError::invalid_response(NAME, format!("order connection: {error}"))
    })?;
    if let Some(result) = answer.result {
        return Ok(result);
    }
    let status = answer.status;
    let error = match answer.error {
        Some(refused) => {
            let error = refusal(market, refused.code, &refused.msg, path);
            let until = refused.data.and_then(|limit| limit.retry_after);
            let wait = until.and_then(|at| u64::try_from(at - timestamp_ms()).ok());
            match wait {
                Some(wait) => error.with_retry_after(Duration::from_millis(wait)),
                None => error,
            }
        }
        None => {
            let message = format!("status {status} for {path}");
            ExchangeError::new(ErrorKind::Exchange, NAME, message)
        }
    };
    // Whether the request was carried out is unknown then.
    if status >= 500 && !error.is_rate_limited() {
        return Err(error.with_kind(ErrorKind::Unavailable));
    }
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j";
    const KEY: &str = "vmPUZE6mv9SD5VNHk4HlWFsOr6aKE2zvsw0MuIgwCIPy6utIco14y7Ju91duEh8A";

    /// Both examples of the Binance documentation (WebSocket API, HMAC keys).
    #[test]
    fn the_signature_is_the_documented_one() {
        for (symbol, side, quantity, price, window, signature) in [
            (
                "BTCUSDT",
                "SELL",
                "0.01000000",
                "52000.00",
                100,
                "aa1b5712c094bc4e57c05a1a5c1fd8d88dcd628338ea863fec7b88e59fe2db24",
            ),
            (
                "１２３４５６",
                "BUY",
                "1.00000000",
                "0.10000000",
                5000,
                "b33892ae8e687c939f4468c6268ddd4c40ac1af18ad19a064864c47bae0752cd",
            ),
        ] {
            let params = Params::of(symbol)
                .set("side", side)
                .set("type", "LIMIT")
                .set("timeInForce", "GTC")
                .set("quantity", quantity)
                .set("price", price)
                .set("recvWindow", window)
                .set("timestamp", 1_645_423_376_532_i64)
                .set("apiKey", KEY);
            let expected = json!({
                "symbol": symbol, "side": side, "type": "LIMIT", "timeInForce": "GTC",
                "quantity": quantity, "price": price, "recvWindow": window,
                "timestamp": 1_645_423_376_532_i64, "apiKey": KEY, "signature": signature,
            });
            assert_eq!(Value::Object(signed(SECRET, params)), expected);
        }
    }

    #[test]
    fn a_failure_of_the_exchange_leaves_the_outcome_open() {
        let kind = |status: u16, code: i64| {
            let text = json!({"id": "1", "status": status, "error": {"code": code, "msg": ""}});
            let answer: ExchangeResult<Value> =
                decode(MarketType::Swap, &text.to_string(), "/fapi/v1/order");
            answer.unwrap_err().kind()
        };
        assert_eq!(kind(400, -2019), ErrorKind::InsufficientFunds);
        assert_eq!(kind(500, -1099), ErrorKind::Unavailable);
        assert_eq!(kind(503, -1008), ErrorKind::RateLimited);
        assert_eq!(kind(429, -1003), ErrorKind::RateLimited);
    }
}
