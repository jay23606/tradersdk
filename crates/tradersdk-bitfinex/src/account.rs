//! The sign-in of the private WebSocket, and orders and fills as they happen.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::{nonce, refusal, sign, turn};
use crate::config::{NAME, PRIVATE_WS};
use crate::trader::BitfinexTrader;
use crate::wire::{self, Currencies, Names};

/// Bitfinex sends a heartbeat every 15 seconds, so 30 seconds of silence are a
/// dead connection.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answer to the sign-in.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

fn ping() -> String {
    format!(r#"{{"event":"ping","cid":{}}}"#, nonce())
}

/// Open a connection and sign in. A filter limits what the connection is told.
pub(crate) async fn sign_in(
    config: &ExchangeConfig,
    filter: Option<&str>,
) -> ExchangeResult<WsConnection> {
    let credentials = config.require_credentials(NAME)?;
    let key = credentials.api_key.expose();
    let settings = WsConfig::new(NAME, config.ws_url(PRIVATE_WS))
        .ping(Ping::Text(PING_EVERY, ping))
        .idle_timeout(SILENCE);
    let mut socket = WsConnection::connect(settings).await?;
    // The nonce is shared with the requests over HTTP, which wait meanwhile.
    let turn = turn(key);
    let _turn = turn.lock().await;
    let nonce = nonce();
    let payload = format!("AUTH{nonce}");
    let mut auth = json!({
        "event": "auth",
        "apiKey": key,
        "authNonce": nonce,
        "authPayload": payload,
        "authSig": sign(credentials.api_secret.expose(), &payload),
    });
    if let Some(filter) = filter {
        auth["filter"] = json!([filter]);
    }
    socket.send(auth.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if message["platform"]["status"] == 0 {
                let message = "the platform is in maintenance";
                return Err(ExchangeError::new(ErrorKind::Unavailable, NAME, message));
            }
            if message["event"] == "auth" || message["event"] == "error" {
                return Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer)
        .await
        .map_err(|_| ExchangeError::new(ErrorKind::Timeout, NAME, "no answer to the sign-in"))??;
    if message["status"] == "OK" {
        return Ok(socket);
    }
    let text = message["msg"].as_str().unwrap_or("the sign-in was refused");
    let error = refusal(message["code"].as_i64(), text);
    Err(match error.kind() {
        ErrorKind::Exchange if message["code"] != 10114 => {
            error.with_kind(ErrorKind::Authentication)
        }
        _ => error,
    })
}

pub(crate) struct Feed {
    trader: BitfinexTrader,
    book: Arc<InstrumentBook>,
    currencies: Currencies,
}

impl Feed {
    pub fn new(trader: BitfinexTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            currencies: Currencies::default(),
        }
    }

    fn names(&self) -> Names<'_> {
        Names {
            book: &self.book,
            market: self.trader.market_type(),
        }
    }

    fn order(&self, row: &Value, live: bool) -> Option<AccountEvent> {
        match self.names().order(row, live) {
            Ok(order) => order.map(AccountEvent::Order),
            Err(error) => Some(AccountEvent::Unreadable(error)),
        }
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        config.require_credentials(NAME)?;
        self.book = self.trader.instruments().await?;
        self.currencies = self.trader.currencies();
        sign_in(config, Some("trading")).await
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message: Value =
            serde_json::from_str(&text).map_err(|_| wire::unreadable("account message"))?;
        // Before a restart and after maintenance, the connection is opened anew.
        if message["event"] == "info" {
            return match message["code"].as_i64() {
                Some(code @ (20051 | 20060 | 20061)) => Err(ExchangeError::new(
                    ErrorKind::WebSocket,
                    NAME,
                    format!("Bitfinex asks to connect again ({code})"),
                )),
                _ => Ok(()),
            };
        }
        let row = &message[2];
        match message[1].as_str() {
            Some("os") => {
                for row in wire::rows(row, "order snapshot")? {
                    out.events.extend(self.order(row, true));
                }
            }
            Some("on" | "ou") => out.events.extend(self.order(row, true)),
            Some("oc") => out.events.extend(self.order(row, false)),
            // `te` comes first and has no fee, `tu` follows with it.
            Some("tu") => match self.names().fill(row, &self.currencies) {
                Ok(fill) => out.events.extend(fill.map(AccountEvent::Fill)),
                Err(error) => out.events.push(AccountEvent::Unreadable(error)),
            },
            _ => {}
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
            self.currencies = self.trader.currencies();
        }
        Ok(())
    }
}
