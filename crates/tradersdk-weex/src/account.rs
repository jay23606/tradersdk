//! Orders and fills of the account as they happen.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::config::{FUTURES_PRIVATE_WS, NAME, PONG, PRIVATE_PATH, SPOT_PRIVATE_WS, USER_AGENT};
use crate::trader::WeexTrader;
use crate::wire::{is_conditional, FillRow, OrderRow};

/// How often a ping frame is sent, and how long a connection may be silent.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// The channels of the account. A subscription takes one of them.
const CHANNELS: [&str; 2] = ["orders", "fill"];

/// Rows of a channel, the answer to a subscription, or a ping.
#[derive(Deserialize)]
struct Message {
    id: Option<u64>,
    result: Option<bool>,
    #[serde(default)]
    msg: String,
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    event: String,
    #[serde(default, rename = "e")]
    channel: String,
    #[serde(default, rename = "d")]
    rows: Value,
}

impl Message {
    fn is_ping(&self) -> bool {
        self.kind == "ping" || self.event == "ping"
    }
}

fn read(text: &str) -> ExchangeResult<Message> {
    serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

pub(crate) struct Feed {
    trader: WeexTrader,
    book: Arc<InstrumentBook>,
}

impl Feed {
    pub fn new(trader: WeexTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
        }
    }

    fn event(&self, channel: &str, row: Value) -> ExchangeResult<AccountEvent> {
        let names = self.trader.names(&self.book);
        let unreadable = |error: serde_json::Error| {
            ExchangeError::invalid_response(NAME, format!("account stream, {channel}: {error}"))
        };
        if channel == "fill" {
            let row: FillRow = serde_json::from_value(row).map_err(unreadable)?;
            return Ok(AccountEvent::Fill(row.fill(names)?));
        }
        let row: OrderRow = serde_json::from_value(row).map_err(unreadable)?;
        // A contract order with a trigger has its own ids.
        let algo = names.market == MarketType::Swap && is_conditional(row.kind());
        Ok(AccountEvent::Order(row.order(names, algo)?))
    }
}

/// Subscribe one channel and wait until it is accepted.
async fn subscribe(socket: &mut WsConnection, channel: &str, id: u64) -> ExchangeResult<()> {
    let request = json!({ "method": "SUBSCRIBE", "params": [channel], "id": id });
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message = read(&text)?;
            if message.is_ping() {
                socket.send(PONG.to_owned()).await?;
            } else if message.id == Some(id) && message.result.is_some() {
                return ExchangeResult::Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        let message = format!("no answer to the subscription of {channel}");
        ExchangeError::new(ErrorKind::Timeout, NAME, message)
    })??;
    match message.result {
        Some(true) => Ok(()),
        _ => {
            let message = format!("subscription of {channel}: {}", message.msg);
            Err(ExchangeError::new(
                ErrorKind::PermissionDenied,
                NAME,
                message,
            ))
        }
    }
}

/// The exchange checks the key when the connection is opened.
fn refused(error: ExchangeError) -> ExchangeError {
    let text = error.to_string();
    let kind = if text.contains("HTTP 401") {
        ErrorKind::Authentication
    } else if text.contains("HTTP 403") {
        ErrorKind::PermissionDenied
    } else {
        return error;
    };
    ExchangeError::new(kind, NAME, "the private stream refused the key")
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        let live = match config.market_type {
            MarketType::Spot => SPOT_PRIVATE_WS,
            MarketType::Swap => FUTURES_PRIVATE_WS,
        };
        // The test network has no streams.
        let url = config.ws_url(config.choose(NAME, live, None)?);
        let credentials = config.require_credentials(NAME)?;
        self.book = self.trader.instruments().await?;
        let time = timestamp_ms().to_string();
        let secret = credentials.api_secret.expose();
        let signature = hmac_sign_base64(secret, &format!("{time}{PRIVATE_PATH}"));
        let passphrase = credentials.passphrase.as_ref();
        let settings = WsConfig::new(NAME, url)
            .header("User-Agent", USER_AGENT)
            .header("ACCESS-KEY", credentials.api_key.expose())
            .header("ACCESS-SIGN", signature)
            .header("ACCESS-PASSPHRASE", passphrase.map_or("", |p| p.expose()))
            .header("ACCESS-TIMESTAMP", time)
            .ping(Ping::Frame(PING_EVERY))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await.map_err(refused)?;
        for (id, channel) in (1..).zip(CHANNELS) {
            subscribe(&mut socket, channel, id).await?;
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message = read(&text)?;
        if message.is_ping() {
            out.replies.push(PONG.to_owned());
            return Ok(());
        }
        if !CHANNELS.contains(&message.channel.as_str()) {
            return Ok(());
        }
        let Value::Array(rows) = message.rows else {
            let message = format!("account stream, {}: no rows", message.channel);
            return Err(ExchangeError::invalid_response(NAME, message));
        };
        for row in rows {
            let event = self.event(&message.channel, row);
            out.events
                .push(event.unwrap_or_else(AccountEvent::Unreadable));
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
