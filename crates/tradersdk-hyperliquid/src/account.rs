//! Orders and fills of the account as they happen.
//!
//! The streams of an account need only its address, but they are offered with
//! credentials alone, like every private call.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{NAME, PING, WS, WS_TEST};
use crate::trader::HyperliquidTrader;
use crate::wire::{FillRow, StatusRow};

const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

#[derive(Deserialize)]
struct Message {
    channel: String,
    #[serde(default)]
    data: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fills {
    #[serde(default)]
    is_snapshot: bool,
    fills: Vec<Value>,
}

fn invalid(error: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {error}"))
}

fn read(text: &str) -> ExchangeResult<Message> {
    serde_json::from_str(text).map_err(invalid)
}

pub(crate) struct Feed {
    trader: HyperliquidTrader,
    book: Arc<InstrumentBook>,
}

impl Feed {
    pub fn new(trader: HyperliquidTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
        }
    }

    /// `None` for a row of the other market.
    fn order(&self, row: Value) -> ExchangeResult<Option<AccountEvent>> {
        let row: StatusRow = serde_json::from_value(row).map_err(invalid)?;
        let Some(symbol) = self.trader.names(&self.book).symbol(&row.order.coin)? else {
            return Ok(None);
        };
        let order = row
            .order
            .order(symbol, &row.status, row.status_timestamp)?;
        Ok(Some(AccountEvent::Order(order)))
    }

    fn fill(&self, row: Value) -> ExchangeResult<Option<AccountEvent>> {
        let row: FillRow = serde_json::from_value(row).map_err(invalid)?;
        let Some(symbol) = self.trader.names(&self.book).symbol(&row.coin)? else {
            return Ok(None);
        };
        Ok(Some(AccountEvent::Fill(row.fill(symbol)?)))
    }
}

/// Subscribe and wait until that is confirmed.
async fn subscribe(socket: &mut WsConnection, kind: &str, user: &str) -> ExchangeResult<()> {
    let request = json!({
        "method": "subscribe",
        "subscription": { "type": kind, "user": user },
    });
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message = read(&text)?;
            match message.channel.as_str() {
                "subscriptionResponse" if message.data["subscription"]["type"] == kind => {
                    return Ok(());
                }
                "error" => {
                    let text = message.data.as_str().unwrap_or("no reason given");
                    return Err(refusal(text, "err"));
                }
                _ => {}
            }
        }
    };
    tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        let message = format!("no answer to the subscription of {kind}");
        ExchangeError::new(ErrorKind::Timeout, NAME, message)
    })?
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let user = self.trader.api().user()?;
        let config = self.trader.api().config();
        let host = config.choose(NAME, WS, Some(WS_TEST))?;
        self.book = self.trader.instruments().await?;
        let settings = WsConfig::new(NAME, config.ws_url(host))
            .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        // Fills first: what comes while the second one is confirmed is dropped,
        // and no order can have been placed for this stream yet.
        subscribe(&mut socket, "userFills", &user).await?;
        subscribe(&mut socket, "orderUpdates", &user).await?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message = read(&text)?;
        let events: Vec<ExchangeResult<Option<AccountEvent>>> = match message.channel.as_str() {
            "orderUpdates" => {
                let rows: Vec<Value> = serde_json::from_value(message.data).map_err(invalid)?;
                rows.into_iter().map(|row| self.order(row)).collect()
            }
            "userFills" => {
                let fills: Fills = serde_json::from_value(message.data).map_err(invalid)?;
                // The first message repeats old fills, also after a reconnect.
                if fills.is_snapshot {
                    return Ok(());
                }
                fills.fills.into_iter().map(|row| self.fill(row)).collect()
            }
            _ => return Ok(()),
        };
        for event in events {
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
