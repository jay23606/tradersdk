//! Orders over the WebSocket.

use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};
use tradersdk_core::Credentials;

use crate::account::{ping, PING_EVERY, SILENCE};
use crate::api::{hmac_sha512, refusal, Refusal};
use crate::config::{futures_ws, spot_ws, NAME};

/// One order connection: that of the spot market, or that of the contracts of
/// one settlement coin.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
    /// `None` on the spot market.
    pub settle: Option<&'static str>,
}

/// The name of a channel of the market: `spot.login`, `futures.order_place`.
pub(crate) fn channel(market: MarketType, name: &str) -> String {
    let group = match market {
        MarketType::Spot => "spot",
        MarketType::Swap => "futures",
    };
    format!("{group}.{name}")
}

/// The address of the connection, or `None` where Gate has none.
pub(crate) fn address(settle: Option<&str>, testnet: bool) -> Option<&'static str> {
    match settle {
        None => Some(spot_ws(testnet)),
        Some(settle) => futures_ws(settle, testnet),
    }
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    request_id: String,
    /// Gate has the request. What became of it follows.
    #[serde(default)]
    ack: bool,
    #[serde(default)]
    header: Header,
    #[serde(default)]
    data: Data,
    /// The next three are of the messages Gate sends by itself.
    #[serde(default)]
    channel: String,
    #[serde(default)]
    event: String,
    result: Option<Value>,
}

#[derive(Deserialize, Default)]
struct Header {
    #[serde(default, with = "num::text_opt")]
    status: Option<String>,
    // Milliseconds. The documentation spells the name both ways.
    #[serde(default, with = "num::int_opt")]
    x_gate_ratelimit_reset_timestamp: Option<i64>,
    #[serde(default, with = "num::int_opt")]
    x_gat_ratelimit_reset_timestamp: Option<i64>,
}

#[derive(Deserialize, Default)]
struct Data {
    result: Option<Value>,
    errs: Option<Refusal>,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let testnet = self.config.testnet;
        let url = self.config.choose(
            NAME,
            address(self.settle, false),
            address(self.settle, true).map(Some),
        )?;
        let url = url.ok_or_else(|| {
            let what = if testnet { "test" } else { "live" };
            ExchangeError::unsupported(NAME, format!("no {what} order WebSocket"))
        })?;
        let market = self.config.market_type;
        let keep_alive: fn() -> String = match market {
            MarketType::Spot => || ping("spot.ping"),
            MarketType::Swap => || ping("futures.ping"),
        };
        let mut config = WsConfig::new(NAME, self.config.ws_url(url))
            .ping(Ping::Text(PING_EVERY, keep_alive))
            .idle_timeout(SILENCE);
        // Without this the sizes of contracts with decimals are cut.
        if market == MarketType::Swap {
            config = config.header("X-Gate-Size-Decimal", "1");
        }
        let mut connection = WsConnection::connect(config).await?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let credentials = self.config.require_credentials(NAME)?;
        let time = timestamp_ms() / 1_000;
        let login = login(&id, &channel(market, "login"), credentials, time);
        connection.send(login).await?;
        loop {
            let Frame::Text(text) = connection.next().await? else {
                continue;
            };
            if matches!(self.read(&text), Incoming::Answer(answered) if answered == id) {
                result(&text)?;
                return Ok(connection);
            }
        }
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(message) = serde_json::from_str::<Message>(text) else {
            return Incoming::Other;
        };
        let upgrade = message.channel.ends_with(".system")
            && message.event == "update"
            && message
                .result
                .is_some_and(|result| result["type"] == "upgrade");
        if upgrade {
            return Incoming::Leaving { refused: None };
        }
        // The first of two answers says only that the request arrived. One that
        // says no is the last.
        let received = message.ack
            && message.data.errs.is_none()
            && message.header.status.as_deref().is_none_or(done);
        if message.request_id.is_empty() || received {
            return Incoming::Other;
        }
        Incoming::Answer(message.request_id)
    }
}

/// The message that signs in.
fn login(id: &str, channel: &str, credentials: &Credentials, time: i64) -> String {
    // The signed text has an empty line where an order would be.
    let signature = hmac_sha512(
        credentials.api_secret.expose(),
        &format!("api\n{channel}\n\n{time}"),
    );
    let payload = json!({
        "req_id": id,
        "api_key": credentials.api_key.expose(),
        "signature": signature,
        "timestamp": time.to_string(),
    });
    frame(channel, time, payload)
}

/// The message for a request. `param` is what the HTTP API takes.
pub(crate) fn request(id: &str, channel: &str, param: &Value) -> String {
    let payload = json!({ "req_id": id, "req_param": param });
    frame(channel, timestamp_ms() / 1_000, payload)
}

fn frame(channel: &str, time: i64, payload: Value) -> String {
    json!({ "time": time, "channel": channel, "event": "api", "payload": payload }).to_string()
}

/// The HTTP API answers a new contract order with 201, so any success counts.
fn done(status: &str) -> bool {
    status.starts_with('2')
}

/// What a last answer holds. The labels are those of the HTTP API.
fn result(text: &str) -> ExchangeResult<Value> {
    let message: Message = serde_json::from_str(text).map_err(|error| unreadable(&error))?;
    let status = message.header.status.as_deref().unwrap_or("");
    let error = match message.data.errs {
        Some(refused) => refusal(&refused.label, &refused.message.unwrap_or_default()),
        None if done(status) => {
            // An acknowledgement only repeats the request.
            let done = message.data.result.filter(|_| !message.ack);
            return done.ok_or_else(|| unreadable(&"an answer without a result"));
        }
        // It does not say no, so the order may be there.
        None if status.is_empty() => return Err(unreadable(&"an answer without a status")),
        None if status == "429" => refusal("TOO_MANY_REQUESTS", ""),
        None => {
            let text = format!("order connection: status {status:?}");
            ExchangeError::new(ErrorKind::Exchange, NAME, text)
        }
    };
    if status == "429" || error.is_rate_limited() {
        let error = error.with_kind(ErrorKind::RateLimited);
        let header = message.header;
        let ends = header
            .x_gate_ratelimit_reset_timestamp
            .or(header.x_gat_ratelimit_reset_timestamp);
        let wait = ends.and_then(|at| u64::try_from(at - timestamp_ms()).ok());
        return Err(match wait {
            Some(wait) => error.with_retry_after(Duration::from_millis(wait.clamp(1, 60_000))),
            None => error,
        });
    }
    // Whether the request was carried out is unknown then.
    if status.starts_with('5') {
        return Err(error.with_kind(ErrorKind::Unavailable));
    }
    Err(error)
}

/// Read the answer to a request about one order.
pub(crate) fn decode<T: DeserializeOwned>(text: &str) -> ExchangeResult<T> {
    let order = result(text)?;
    if order["succeeded"] == false {
        let label = order["label"].as_str().unwrap_or_default();
        let message = order["message"].as_str().unwrap_or_default();
        return Err(refusal(label, message));
    }
    // An answer that names no order says nothing of yours.
    if order["id"].is_null() {
        return Err(unreadable(&"an answer without an order"));
    }
    serde_json::from_value(order).map_err(|error| unreadable(&error))
}

fn unreadable(why: &dyn std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("order connection: {why}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected values were made with
    /// `printf 'api\nspot.login\n\n1681984544' | openssl dgst -sha512 -hmac secret`
    /// and the same with `futures.login`.
    #[test]
    fn the_sign_in_is_signed_as_documented() {
        let credentials = Credentials::new("key", "secret");
        for (name, signature) in [
            ("spot.login", "3e133322aeffb544225b263d43fc10fc8e6b9b14126a09e4c945363d60afc591c441f08c3eff1770c1331171386501f6843560f889840e87ba1f3d99a80daffa"),
            ("futures.login", "7d9fc2b54fe263d2c1b8a1755e918c8f606395c08a3aeab3324c72273a92e8512720ccae4a5ad994b68a7aca4c3b9e663d19247b1e461717d939c20bc1c19cd1"),
        ] {
            let sent: Value =
                serde_json::from_str(&login("abc", name, &credentials, 1_681_984_544)).unwrap();
            let expected = json!({
                "time": 1_681_984_544, "channel": name, "event": "api",
                "payload": {
                    "req_id": "abc", "api_key": "key",
                    "signature": signature, "timestamp": "1681984544",
                },
            });
            assert_eq!(sent, expected);
        }
    }

    fn protocol() -> Protocol {
        Protocol {
            config: ExchangeConfig::new(MarketType::Spot),
            settle: None,
        }
    }

    fn answer(ack: bool, status: &str, data: Value) -> String {
        json!({
            "request_id": "abc", "ack": ack,
            "header": { "status": status, "channel": "spot.order_place" },
            "data": data,
        })
        .to_string()
    }

    #[test]
    fn only_the_last_answer_answers() {
        let echo = json!({ "result": { "req_id": "abc", "req_param": {} } });
        let answered = Incoming::Answer("abc".to_owned());
        assert_eq!(
            protocol().read(&answer(true, "200", echo.clone())),
            Incoming::Other
        );
        let mut bare: Value = serde_json::from_str(&answer(true, "200", echo)).unwrap();
        bare["header"] = json!({});
        assert_eq!(protocol().read(&bare.to_string()), Incoming::Other);
        let order = json!({ "result": { "id": "1" } });
        assert_eq!(protocol().read(&answer(false, "200", order)), answered);
        // A refusal is the last word, also when it is marked as the first.
        let no = json!({ "errs": { "label": "INVALID_KEY", "message": "no" } });
        assert_eq!(protocol().read(&answer(true, "401", no)), answered);
    }

    #[test]
    fn what_gate_sends_by_itself() {
        let pong = r#"{"time":1,"channel":"spot.pong","event":"","result":null}"#;
        assert_eq!(protocol().read(pong), Incoming::Other);
        let upgrade = r#"{"time":1,"channel":"spot.system","event":"update",
            "result":{"type":"upgrade","msg":"The connection will soon be closed."}}"#;
        let leaving = Incoming::Leaving { refused: None };
        assert_eq!(protocol().read(upgrade), leaving);
    }

    #[test]
    fn only_an_order_is_success() {
        let kind = |text: String| decode::<Value>(&text).unwrap_err().kind();
        let order = json!({ "result": { "id": 1 } });
        assert!(decode::<Value>(&answer(false, "200", order.clone())).is_ok());
        assert!(decode::<Value>(&answer(false, "201", order.clone())).is_ok());
        // Each of these says nothing of an order.
        for text in [
            answer(true, "200", order.clone()),
            answer(false, "200", json!({ "result": { "req_id": "abc" } })),
            answer(false, "200", json!({})),
            answer(false, "", order.clone()),
        ] {
            assert_eq!(kind(text), ErrorKind::InvalidResponse);
        }
        let failed =
            json!({ "result": { "id": 1, "succeeded": false, "label": "ORDER_NOT_FOUND" } });
        assert_eq!(kind(answer(false, "200", failed)), ErrorKind::OrderNotFound);
        assert_eq!(kind(answer(false, "400", order)), ErrorKind::Exchange);
        let busy = json!({ "errs": { "label": "SOMETHING_NEW" } });
        assert_eq!(kind(answer(false, "502", busy)), ErrorKind::Unavailable);
    }

    #[test]
    fn a_rate_limit_says_how_long_to_wait() {
        let text = json!({
            "request_id": "abc",
            "header": { "status": "429", "x_gat_ratelimit_reset_timestamp": timestamp_ms() + 5_000 },
            "data": { "errs": { "label": "TOO_MANY_REQUESTS", "message": "Request Rate limit Exceeded (211)" } },
        });
        let error = result(&text.to_string()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::RateLimited);
        let wait = error.retry_after().unwrap();
        assert!(wait > Duration::from_secs(3) && wait <= Duration::from_secs(5));
    }
}
