//! Signing in on the WebSocket, and the private stream of orders and fills.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::Value;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::{refusal, Refusal};
use crate::config::{NAME, WS, WS_TEST};
use crate::trader::DeribitTrader;
use crate::wire::{message, read, Arg, FillRow, OrderRow, Params};

const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);
const ANSWER: Duration = Duration::from_secs(10);
/// How often the exchange is to ask whether the other side is still there.
const HEARTBEAT_SECONDS: i64 = 30;
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// A call that only asks for an answer.
fn test_message() -> String {
    message("test", "public/test", &Params::new())
}

/// What the start of any message says about it.
#[derive(Deserialize)]
pub(crate) struct Head {
    id: Option<Value>,
    method: Option<String>,
    params: Option<HeadParams>,
}

#[derive(Deserialize)]
struct HeadParams {
    #[serde(rename = "type")]
    kind: Option<String>,
}

impl Head {
    pub fn id(&self) -> Option<String> {
        match self.id.as_ref()? {
            Value::String(id) => Some(id.clone()),
            Value::Number(id) => Some(id.to_string()),
            _ => None,
        }
    }

    /// The exchange closes a connection whose test request is not answered.
    pub fn heartbeat_reply(&self) -> Option<String> {
        let kind = self.params.as_ref()?.kind.as_deref()?;
        let asked = self.method.as_deref() == Some("heartbeat") && kind == "test_request";
        asked.then(test_message)
    }
}

/// The answer to a call made while a connection is set up.
#[derive(Deserialize)]
struct Answered {
    id: Option<Value>,
    result: Option<Box<RawValue>>,
    error: Option<Refusal>,
}

/// Sends a call and waits for its answer. Only for a connection that nothing
/// else reads yet.
async fn ask(
    socket: &mut WsConnection,
    id: &str,
    method: &str,
    params: &Params,
) -> ExchangeResult<Box<RawValue>> {
    socket.send(message(id, method, params)).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let head: Head = read(&text, method)?;
            if let Some(reply) = head.heartbeat_reply() {
                socket.send(reply).await?;
            }
            let answered: Answered = read(&text, method)?;
            if answered.id.as_ref().and_then(Value::as_str) == Some(id) {
                return ExchangeResult::Ok(answered);
            }
        }
    };
    let answered = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {method}"))
    })??;
    if let Some(error) = answered.error {
        return Err(refusal(&error, method));
    }
    answered.result.ok_or_else(|| {
        ExchangeError::invalid_response(NAME, format!("{method}: an answer without result"))
    })
}

/// What signing in gives.
#[derive(Deserialize)]
pub(crate) struct Grant {
    #[serde(rename = "access_token")]
    pub token: String,
    /// Seconds the token is good for.
    expires_in: Option<u64>,
}

impl Grant {
    pub fn renew_after(&self) -> Option<Duration> {
        let seconds = self.expires_in.filter(|seconds| *seconds > 0)?;
        Some(Duration::from_secs((seconds / 4 * 3).clamp(1, 7 * 86_400)))
    }
}

/// The signature of a sign-in: of the time, a random word and no data.
fn login_signature(secret: &str, time_ms: i64, nonce: &str) -> String {
    hmac_sign(secret, &format!("{time_ms}\n{nonce}\n"))
}

/// Opens a connection and signs in on it.
pub(crate) async fn sign_in(
    config: &ExchangeConfig,
    host: &str,
) -> ExchangeResult<(WsConnection, Grant)> {
    let credentials = config.require_credentials(NAME)?;
    let settings = WsConfig::new(NAME, config.ws_url(host))
        .ping(Ping::Text(PING_EVERY, test_message))
        .idle_timeout(SILENCE);
    let mut socket = WsConnection::connect(settings).await?;
    let time = timestamp_ms();
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let signature = login_signature(credentials.api_secret.expose(), time, &nonce);
    let params = Params::new()
        .text("grant_type", "client_signature")
        .text("client_id", credentials.api_key.expose())
        .int("timestamp", time)
        .text("nonce", nonce)
        .text("data", "")
        .text("signature", signature);
    let result = ask(&mut socket, "auth", "public/auth", &params)
        .await
        // The refusal can repeat the key.
        .map_err(|error| error.map_message(|message| credentials.scrub(message)))
        .map_err(|error| match error.kind() {
            // Whatever a sign-in is refused with, the key did not get in.
            ErrorKind::Exchange => error.with_kind(ErrorKind::Authentication),
            _ => error,
        })?;
    let grant: Grant = read(result.get(), "public/auth")?;
    let params = Params::new().int("interval", HEARTBEAT_SECONDS);
    ask(&mut socket, "heartbeat", "public/set_heartbeat", &params).await?;
    Ok((socket, grant))
}

#[derive(Deserialize)]
struct Notification {
    method: Option<String>,
    params: Option<Published>,
}

#[derive(Deserialize)]
struct Published {
    channel: Option<String>,
    data: Option<Box<RawValue>>,
}

/// The items of data that is one object or a list of them.
pub(crate) fn items(data: &RawValue) -> ExchangeResult<Vec<Box<RawValue>>> {
    match data.get().starts_with('[') {
        true => read(data.get(), "a notification"),
        false => Ok(vec![data.to_owned()]),
    }
}

pub(crate) struct Feed {
    trader: DeribitTrader,
    book: Arc<InstrumentBook>,
}

impl Feed {
    pub fn new(trader: DeribitTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
        }
    }

    fn event(&self, orders: bool, row: &RawValue) -> ExchangeResult<AccountEvent> {
        let names = self.trader.names(&self.book);
        Ok(match orders {
            true => {
                let row: OrderRow = read(row.get(), "account stream, order")?;
                AccountEvent::Order(row.order(names)?)
            }
            false => {
                let row: FillRow = read(row.get(), "account stream, trade")?;
                AccountEvent::Fill(row.fill(names)?)
            }
        })
    }

    /// The channels of this market: orders first, then trades.
    fn channels(&self) -> [String; 2] {
        let kind = self.trader.kind();
        [
            format!("user.orders.{kind}.any.raw"),
            format!("user.trades.{kind}.any.raw"),
        ]
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        config.require_credentials(NAME)?;
        let host = config.choose(NAME, WS, Some(WS_TEST))?;
        self.book = self.trader.instruments().await?;
        let (mut socket, grant) = sign_in(config, host).await?;
        let channels = self.channels();
        let params = Params::new()
            .with("channels", Arg::Texts(channels.to_vec()))
            .text("access_token", grant.token);
        let method = "private/subscribe";
        let result = ask(&mut socket, "subscribe", method, &params).await?;
        // A channel that is refused is only left out of the answer.
        let subscribed: Vec<String> = read(result.get(), method)?;
        if let Some(missing) = channels.iter().find(|name| !subscribed.contains(name)) {
            return Err(ExchangeError::new(
                ErrorKind::PermissionDenied,
                NAME,
                format!("not subscribed to {missing}"),
            ));
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let head: Head = read(&text, "account stream")?;
        if let Some(reply) = head.heartbeat_reply() {
            out.replies.push(reply);
            return Ok(());
        }
        let notification: Notification = read(&text, "account stream")?;
        if notification.method.as_deref() != Some("subscription") {
            return Ok(());
        }
        let Some(Published {
            channel: Some(channel),
            data: Some(data),
        }) = notification.params
        else {
            return Ok(());
        };
        let orders = channel.starts_with("user.orders.");
        if !orders && !channel.starts_with("user.trades.") {
            return Ok(());
        }
        for row in items(&data)? {
            let event = self.event(orders, &row);
            out.events
                .push(event.unwrap_or_else(AccountEvent::Unreadable));
        }
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(NEW_LISTINGS)
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example of the documentation, "Authentication".
    #[test]
    fn the_sign_in_signature_is_the_documented_one() {
        let signature = login_signature("AMANDASECRECT", 1_576_074_319_000, "1iqt2wls");
        assert_eq!(
            signature,
            "56590594f97921b09b18f166befe0d1319b198bbcdad7ca73382de2f88fe9aa1"
        );
    }
}
