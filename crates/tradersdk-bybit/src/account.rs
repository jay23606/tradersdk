//! Orders and fills of the account as they happen.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{NAME, PING, PRIVATE_WS, PRIVATE_WS_TEST};
use crate::trader::BybitTrader;
use crate::wire::{FillRow, OrderRow};

/// Bybit answers a ping every 20 seconds, so a longer silence is a dead
/// connection.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to the sign-in and to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How long a signature of the sign-in is valid, in milliseconds.
const VALID_MS: i64 = 10_000;

/// Pause after the account has opened too many connections.
const TOO_MANY: Duration = Duration::from_secs(60);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// An answer to a request, or rows of a topic.
#[derive(Deserialize)]
struct Message {
    op: Option<String>,
    success: Option<bool>,
    /// The order connection answers with a code instead.
    #[serde(rename = "retCode")]
    code: Option<i64>,
    #[serde(default, alias = "retMsg")]
    ret_msg: String,
    topic: Option<String>,
    #[serde(default)]
    data: Vec<Value>,
}

fn read(text: &str) -> ExchangeResult<Message> {
    serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

pub(crate) struct Feed {
    trader: BybitTrader,
    book: Arc<InstrumentBook>,
}

impl Feed {
    pub fn new(trader: BybitTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
        }
    }

    /// `None` for a row that is not a trade.
    fn event(&self, kind: &str, row: Value) -> ExchangeResult<Option<AccountEvent>> {
        let names = self.trader.names(&self.book);
        let unreadable = |error: serde_json::Error| {
            ExchangeError::invalid_response(NAME, format!("account stream, {kind}: {error}"))
        };
        Ok(match kind {
            "order" => {
                let row: OrderRow = serde_json::from_value(row).map_err(unreadable)?;
                Some(AccountEvent::Order(row.order(names)?))
            }
            "execution" => {
                let row: FillRow = serde_json::from_value(row).map_err(unreadable)?;
                match row.is_trade() {
                    true => Some(AccountEvent::Fill(row.fill(names)?)),
                    false => None,
                }
            }
            _ => None,
        })
    }
}

/// Send a request and wait until it is accepted.
async fn ask(socket: &mut WsConnection, op: &str, args: Value) -> ExchangeResult<()> {
    let request = json!({ "op": op, "args": args });
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message = read(&text)?;
            if message.op.as_deref() == Some(op) {
                return ExchangeResult::Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {op}"))
    })??;
    if message.success == Some(true) || message.code == Some(0) {
        return Ok(());
    }
    let text = message.ret_msg;
    if text.to_lowercase().contains("too many") {
        return Err(ExchangeError::rate_limited(NAME, Some(TOO_MANY)));
    }
    if let Some(code) = message.code {
        return Err(refusal(code, &text, op));
    }
    let kind = match op {
        "auth" => ErrorKind::Authentication,
        _ => ErrorKind::PermissionDenied,
    };
    Err(ExchangeError::new(kind, NAME, format!("{op}: {text}")))
}

/// Open a connection to `host` and sign in.
pub(crate) async fn sign_in(config: &ExchangeConfig, host: &str) -> ExchangeResult<WsConnection> {
    let credentials = config.require_credentials(NAME)?;
    let settings = WsConfig::new(NAME, config.ws_url(host))
        .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
        .idle_timeout(SILENCE);
    let mut socket = WsConnection::connect(settings).await?;
    let expires = timestamp_ms() + VALID_MS;
    let secret = credentials.api_secret.expose();
    let signature = hmac_sign(secret, &format!("GET/realtime{expires}"));
    let key = credentials.api_key.expose();
    ask(&mut socket, "auth", json!([key, expires, signature])).await?;
    Ok(socket)
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        config.require_credentials(NAME)?;
        let host = config.choose(NAME, PRIVATE_WS, Some(PRIVATE_WS_TEST))?;
        self.book = self.trader.instruments().await?;
        let mut socket = sign_in(config, host).await?;
        let category = self.trader.category();
        let topics = json!([format!("order.{category}"), format!("execution.{category}")]);
        ask(&mut socket, "subscribe", topics).await?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message = read(&text)?;
        let Some(topic) = message.topic else {
            return Ok(());
        };
        let kind = topic.split('.').next().unwrap_or_default();
        for row in message.data {
            let event = self.event(kind, row);
            out.events
                .extend(event.unwrap_or_else(|error| Some(AccountEvent::Unreadable(error))));
        }
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(NEW_LISTINGS)
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        // The old list serves until the next time.
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        Ok(())
    }
}
