//! Orders and fills of the account as they happen.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};
use tradersdk_core::{Credentials, Secret};

use crate::config::{inst_type, private_ws, NAME, PING, PONG, PRODUCTS};
use crate::trader::BitgetTrader;
use crate::wire::{FillRow, OrderRow};

/// Bitget closes a connection that is silent for two minutes. It answers every
/// ping, so a longer silence than this is a dead connection.
const PING_EVERY: Duration = Duration::from_secs(30);
const SILENCE: Duration = Duration::from_secs(75);

/// How long to wait for the answer to the sign-in and to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// Pause after too many requests.
const TOO_MANY: Duration = Duration::from_secs(60);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// Channels of every instrument type.
const CHANNELS: [&str; 3] = ["orders", "fill", "orders-algo"];

/// What a sign-in signs after the time.
const VERIFY: &str = "GET/user/verify";

/// An answer to a request, or rows of a channel.
#[derive(Deserialize)]
struct Message {
    event: Option<String>,
    #[serde(default, with = "num::text_opt")]
    code: Option<String>,
    #[serde(default)]
    msg: Option<String>,
    arg: Option<Value>,
    #[serde(default)]
    data: Vec<Value>,
}

impl Message {
    fn channel(&self) -> &str {
        self.arg
            .as_ref()
            .and_then(|arg| arg["channel"].as_str())
            .unwrap_or_default()
    }

    /// Why the exchange refused what was asked during `doing`.
    fn refusal(&self, doing: &str) -> ExchangeError {
        let text = self.msg.as_deref().unwrap_or_default();
        if text.to_lowercase().contains("too many") {
            return ExchangeError::rate_limited(NAME, Some(TOO_MANY));
        }
        let kind = match doing {
            "login" => ErrorKind::Authentication,
            _ => ErrorKind::PermissionDenied,
        };
        let error = ExchangeError::new(kind, NAME, format!("{doing}: {text}"));
        match &self.code {
            Some(code) => error.with_code(code),
            None => error,
        }
    }
}

/// `None` for the answer to a ping.
fn read(frame: Frame) -> ExchangeResult<Option<Message>> {
    let Frame::Text(text) = frame else {
        return Ok(None);
    };
    if text == PONG {
        return Ok(None);
    }
    serde_json::from_str(&text)
        .map(Some)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

pub(crate) struct Feed {
    trader: BitgetTrader,
    book: Arc<InstrumentBook>,
    /// Rows that came while the channels were still being subscribed.
    early: Vec<Message>,
}

impl Feed {
    pub fn new(trader: BitgetTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            early: Vec::new(),
        }
    }

    fn event(&self, channel: &str, row: Value) -> ExchangeResult<Option<AccountEvent>> {
        let names = self.trader.names(&self.book);
        let unreadable = |error: serde_json::Error| {
            ExchangeError::invalid_response(NAME, format!("account stream, {channel}: {error}"))
        };
        Ok(match channel {
            "orders" | "orders-algo" => {
                let row: OrderRow = serde_json::from_value(row).map_err(unreadable)?;
                Some(AccountEvent::Order(row.order(names)?))
            }
            "fill" => {
                let row: FillRow = serde_json::from_value(row).map_err(unreadable)?;
                Some(AccountEvent::Fill(row.fill(names, true)?))
            }
            _ => None,
        })
    }

    fn take(&self, message: Message, out: &mut FeedOutput) {
        let channel = message.channel().to_owned();
        for row in message.data {
            let event = self.event(&channel, row);
            out.events
                .extend(event.unwrap_or_else(|error| Some(AccountEvent::Unreadable(error))));
        }
    }
}

/// Send a request and wait until each of its parts is accepted. Rows that come
/// in between go to `early`.
async fn ask(
    socket: &mut WsConnection,
    op: &str,
    args: Vec<Value>,
    answers: usize,
    early: &mut Vec<Message>,
) -> ExchangeResult<()> {
    let request = json!({ "op": op, "args": args });
    socket.send(request.to_string()).await?;
    let wait = async {
        let mut missing = answers;
        while missing > 0 {
            let Some(message) = read(socket.next().await?)? else {
                continue;
            };
            match message.event.as_deref() {
                Some("error") => return Err(message.refusal(op)),
                Some(event) if event == op => {
                    // A sign-in answers with a code, zero when it is in.
                    if message.code.as_deref().is_some_and(|code| code != "0") {
                        return Err(message.refusal(op));
                    }
                    missing -= 1;
                }
                Some(_) => {}
                None => early.push(message),
            }
        }
        Ok(())
    };
    tokio::time::timeout(ANSWER, wait)
        .await
        .map_err(|_| ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {op}")))?
}

/// The key, and the passphrase that Bitget wants next to it.
fn key(config: &ExchangeConfig) -> ExchangeResult<(&Credentials, &Secret)> {
    let credentials = config.require_credentials(NAME)?;
    let passphrase = credentials.passphrase.as_ref().ok_or_else(|| {
        let message = "a passphrase is needed next to the key and the secret";
        ExchangeError::new(ErrorKind::Authentication, NAME, message)
    })?;
    Ok((credentials, passphrase))
}

/// Connect to a private address and sign in. The account stream and the order
/// connection share this.
pub(crate) async fn sign_in(config: &ExchangeConfig, url: &str) -> ExchangeResult<WsConnection> {
    let (credentials, passphrase) = key(config)?;
    let settings = WsConfig::new(NAME, config.ws_url(url))
        .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
        .idle_timeout(SILENCE);
    let mut socket = WsConnection::connect(settings).await?;
    // The stream takes seconds where the HTTP API takes milliseconds.
    let time = (timestamp_ms() / 1_000).to_string();
    let login = json!({
        "apiKey": credentials.api_key.expose(),
        "passphrase": passphrase.expose(),
        "timestamp": time,
        "sign": signature(credentials.api_secret.expose(), &time),
    });
    ask(&mut socket, "login", vec![login], 1, &mut Vec::new()).await?;
    Ok(socket)
}

/// The signature of a sign-in.
fn signature(secret: &str, time: &str) -> String {
    hmac_sign_base64(secret, &format!("{time}{VERIFY}"))
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config().clone();
        let (live, demo) = private_ws();
        let url = config.choose(NAME, live, Some(demo))?;
        // Without a key nothing else is asked for.
        key(&config)?;
        self.book = self.trader.instruments().await?;
        self.early.clear();
        let mut socket = sign_in(&config, url).await?;
        let types: Vec<&str> = match self.trader.swap() {
            true => PRODUCTS.to_vec(),
            false => vec![inst_type(MarketType::Spot, None)],
        };
        let topics: Vec<Value> = types
            .iter()
            .flat_map(|kind| {
                CHANNELS
                    .iter()
                    .map(move |channel| json!({ "instType": kind, "channel": channel, "instId": "default" }))
            })
            .collect();
        let answers = topics.len();
        ask(&mut socket, "subscribe", topics, answers, &mut self.early).await?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        for message in std::mem::take(&mut self.early) {
            self.take(message, out);
        }
        let Some(message) = read(frame)? else {
            return Ok(());
        };
        match message.event.as_deref() {
            // A subscription that was taken away.
            Some("error") => Err(message.refusal("subscribe")),
            Some(_) => Ok(()),
            None => {
                self.take(message, out);
                Ok(())
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected value was made with `printf %s 1627366720GET/user/verify |
    /// openssl dgst -sha256 -hmac testsecret -binary | base64`.
    #[test]
    fn the_sign_in_signature_is_the_documented_one() {
        assert_eq!(
            signature("testsecret", "1627366720"),
            "E/C3ddROZvlGArDpaIzPze2ibzCYtGGhmgzA39dZQK0="
        );
    }

    #[test]
    fn a_sign_in_code_is_read_as_a_number_or_a_text() {
        for reply in [
            r#"{"event":"login","code":0}"#,
            r#"{"event":"login","code":"0","msg":""}"#,
        ] {
            let message: Message = serde_json::from_str(reply).unwrap();
            assert_eq!(message.code.as_deref(), Some("0"), "{reply}");
        }
    }
}
