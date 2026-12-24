//! Orders and fills of the account as they happen.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{NAME, PING, PRIVATE_WS, PRIVATE_WS_DEMO};
use crate::trader::OkxTrader;
use crate::wire::OrderRow;

/// OKX closes a connection that was silent for 30 seconds.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answer to the sign-in and to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// The service is about to restart.
pub(crate) const RECONNECT_NOTICE: &str = "64008";

/// An answer to a request, a notice, or rows of a channel.
#[derive(Deserialize)]
struct Message {
    event: Option<String>,
    #[serde(default)]
    code: String,
    #[serde(default)]
    msg: String,
    arg: Option<Value>,
    #[serde(default)]
    data: Vec<Value>,
}

/// `None` for the answer to a ping.
fn read(frame: Frame) -> ExchangeResult<Option<Message>> {
    let Frame::Text(text) = frame else {
        return Ok(None);
    };
    if text == "pong" {
        return Ok(None);
    }
    serde_json::from_str(&text)
        .map(Some)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

/// The message that signs in, at this Unix time in seconds.
pub(crate) fn login(key: &str, passphrase: &str, secret: &str, time_s: i64) -> Value {
    let sign = hmac_sign_base64(secret, &format!("{time_s}GET/users/self/verify"));
    json!({"op": "login", "args": [{
        "apiKey": key,
        "passphrase": passphrase,
        "timestamp": time_s.to_string(),
        "sign": sign,
    }]})
}

/// Connect to the private address and sign in. The account stream and the order
/// connection both start so.
pub(crate) async fn sign_in(config: &ExchangeConfig, host: &str) -> ExchangeResult<WsConnection> {
    let credentials = config.require_credentials(NAME)?;
    let Some(passphrase) = &credentials.passphrase else {
        let message = "OKX needs the passphrase of the API key";
        return Err(ExchangeError::new(ErrorKind::Authentication, NAME, message));
    };
    let settings = WsConfig::new(NAME, config.ws_url(host))
        .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
        .idle_timeout(SILENCE);
    let mut socket = WsConnection::connect(settings).await?;
    // Seconds here, unlike in HTTP requests.
    let message = login(
        credentials.api_key.expose(),
        passphrase.expose(),
        credentials.api_secret.expose(),
        timestamp_ms() / 1_000,
    );
    ask(&mut socket, "login", message).await?;
    Ok(socket)
}

pub(crate) struct Feed {
    trader: OkxTrader,
    book: Arc<InstrumentBook>,
}

impl Feed {
    pub fn new(trader: OkxTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
        }
    }

    /// What a row of the orders channel says: the order, and its newest fill.
    fn events(&self, row: Value, out: &mut FeedOutput) -> ExchangeResult<()> {
        let row: OrderRow = serde_json::from_value(row).map_err(|error| {
            ExchangeError::invalid_response(NAME, format!("account stream: {error}"))
        })?;
        out.events
            .extend(Some(AccountEvent::Order(row.order(&self.book)?)));
        out.events
            .extend(row.last_fill(&self.book)?.map(AccountEvent::Fill));
        Ok(())
    }
}

/// Send a request and wait until it is accepted.
async fn ask(socket: &mut WsConnection, op: &str, request: Value) -> ExchangeResult<()> {
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Some(message) = read(socket.next().await?)? else {
                continue;
            };
            match message.event.as_deref() {
                Some(event) if event == op || event == "error" => {
                    return ExchangeResult::Ok(message)
                }
                _ => {}
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {op}"))
    })??;
    // A subscription is accepted without a code.
    if message.event.as_deref() == Some(op) && matches!(message.code.as_str(), "" | "0") {
        return Ok(());
    }
    let error = refusal(&message.code, &message.msg, "");
    if error.kind() != ErrorKind::Exchange {
        return Err(error);
    }
    let kind = match op {
        "login" => ErrorKind::Authentication,
        _ => ErrorKind::PermissionDenied,
    };
    let message = format!("{op}: {}", message.msg);
    Err(ExchangeError::new(kind, NAME, message).with_code(error.code().unwrap_or_default()))
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        let host = config.choose(NAME, PRIVATE_WS, Some(PRIVATE_WS_DEMO))?;
        self.book = self.trader.instruments().await?;
        let mut socket = sign_in(config, host).await?;
        let subscribe = json!({
            "id": "orders",
            "op": "subscribe",
            "args": [{"channel": "orders", "instType": self.trader.kind()}],
        });
        ask(&mut socket, "subscribe", subscribe).await?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Some(message) = read(frame)? else {
            return Ok(());
        };
        match message.event.as_deref() {
            // An error here makes the feed connect again.
            Some("error") => return Err(refusal(&message.code, &message.msg, "")),
            Some("notice") if message.code == RECONNECT_NOTICE => {
                let message = "OKX is restarting the connection";
                return Err(ExchangeError::new(ErrorKind::Network, NAME, message));
            }
            Some(_) => return Ok(()),
            None => {}
        }
        if message.arg.is_none_or(|arg| arg["channel"] != "orders") {
            return Ok(());
        }
        for row in message.data {
            if let Err(error) = self.events(row, out) {
                out.events.extend(Some(AccountEvent::Unreadable(error)));
            }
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
