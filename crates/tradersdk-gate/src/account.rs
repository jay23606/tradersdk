//! Orders and fills of the account as they happen.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};
use tradersdk_core::Credentials;

use crate::api::hmac_sha512;
use crate::config::{futures_ws, spot_ws, NAME, SETTLES};
use crate::trader::GateTrader;
use crate::wire::{ContractOrder, Executed, SpotOrder};

pub(crate) const PING_EVERY: Duration = Duration::from_secs(10);
pub(crate) const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// An answer to a request, or rows of a channel.
#[derive(Deserialize)]
struct Message {
    id: Option<u64>,
    #[serde(default)]
    channel: String,
    #[serde(default)]
    event: String,
    error: Option<Refused>,
    #[serde(default)]
    result: Value,
}

#[derive(Deserialize)]
struct Refused {
    code: i64,
    #[serde(default)]
    message: String,
}

fn read(text: &str) -> ExchangeResult<Message> {
    serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

/// The events of the whole account: one connection on the spot market, one for
/// each settlement coin that has an account on the contract market.
pub(crate) async fn account_events(
    trader: &GateTrader,
    buffer: usize,
) -> ExchangeResult<AccountStream> {
    let config = trader.api().config();
    config.require_credentials(NAME)?;
    if trader.market_type() == MarketType::Spot {
        let url = config.choose(NAME, spot_ws(false), Some(spot_ws(true)))?;
        let feed = Feed::new(trader.clone(), config.ws_url(url), None);
        return run_account_feed(feed, buffer).await;
    }
    let mut streams = Vec::new();
    let mut missing = None;
    for settle in SETTLES {
        let Some(live) = futures_ws(settle, false) else {
            continue;
        };
        let Ok(url) = config.choose(NAME, live, futures_ws(settle, true)) else {
            continue;
        };
        // The subscription names the user, and each coin has its own account.
        match trader.user_id(settle).await {
            Ok(user) => {
                let url = config.ws_url(url);
                let feed = Feed::new(trader.clone(), url, Some(user));
                streams.push(run_account_feed(feed, buffer).await?);
            }
            Err(error) if matches!(error.code(), Some("USER_NOT_FOUND" | "NOT_FOUND")) => {
                missing = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    match (streams.len(), missing) {
        (0, Some(error)) => Err(error),
        (1, _) => Ok(streams.remove(0)),
        _ => Ok(merge(streams, buffer)),
    }
}

/// One stream of several. It ends as a whole when one of them ends.
fn merge(streams: Vec<AccountStream>, buffer: usize) -> AccountStream {
    let (middle, mut arrived) = mpsc::channel(buffer.max(16));
    let (events, receiver) = mpsc::channel(buffer.max(16));
    for mut stream in streams {
        let middle = middle.clone();
        tokio::spawn(async move {
            let forward = async {
                while let Some(event) = stream.recv().await {
                    if middle.send(event).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                () = middle.closed() => {}
                () = forward => {}
            }
        });
    }
    drop(middle);
    tokio::spawn(async move {
        let forward = async {
            while let Some(event) = arrived.recv().await {
                let last = matches!(event, AccountEvent::Closed(_));
                if events.send(event).await.is_err() || last {
                    break;
                }
            }
        };
        tokio::select! {
            () = events.closed() => {}
            () = forward => {}
        }
    });
    AccountStream::new(receiver)
}

struct Feed {
    trader: GateTrader,
    url: String,
    /// The user of a contract account. `None` on the spot market.
    user: Option<String>,
    book: Arc<InstrumentBook>,
}

impl Feed {
    fn new(trader: GateTrader, url: String, user: Option<String>) -> Self {
        Self {
            trader,
            url,
            user,
            book: Arc::default(),
        }
    }

    fn channels(&self) -> [&'static str; 2] {
        match self.user {
            None => ["spot.orders", "spot.usertrades"],
            Some(_) => ["futures.orders", "futures.usertrades"],
        }
    }

    /// `None` for a contract the list of instruments does not have yet.
    fn event(&self, channel: &str, row: Value) -> ExchangeResult<AccountEvent> {
        let names = self.trader.names(&self.book);
        let unreadable = |error: serde_json::Error| {
            ExchangeError::invalid_response(NAME, format!("account stream, {channel}: {error}"))
        };
        Ok(match channel {
            "spot.orders" => {
                let row: SpotOrder = serde_json::from_value(row).map_err(unreadable)?;
                AccountEvent::Order(row.order(names)?)
            }
            "futures.orders" => {
                let row: ContractOrder = serde_json::from_value(row).map_err(unreadable)?;
                AccountEvent::Order(row.order(names)?)
            }
            _ => {
                let row: Executed = serde_json::from_value(row).map_err(unreadable)?;
                AccountEvent::Fill(row.fill(names)?)
            }
        })
    }

    /// Subscribe to a channel and wait until it is accepted.
    async fn subscribe(
        &self,
        socket: &mut WsConnection,
        credentials: &Credentials,
        id: u64,
        channel: &str,
    ) -> ExchangeResult<()> {
        let time = timestamp_ms() / 1_000;
        let text = format!("channel={channel}&event=subscribe&time={time}");
        let payload = match &self.user {
            None => json!(["!all"]),
            Some(user) => json!([user, "!all"]),
        };
        let request = json!({
            "time": time,
            "id": id,
            "channel": channel,
            "event": "subscribe",
            "payload": payload,
            "auth": {
                "method": "api_key",
                "KEY": credentials.api_key.expose(),
                "SIGN": hmac_sha512(credentials.api_secret.expose(), &text),
            },
        });
        socket.send(request.to_string()).await?;
        let answer = async {
            loop {
                let Frame::Text(text) = socket.next().await? else {
                    continue;
                };
                let message = read(&text)?;
                if message.id == Some(id) && message.event == "subscribe" {
                    return ExchangeResult::Ok(message);
                }
            }
        };
        let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
            let message = format!("no answer to {channel}");
            ExchangeError::new(ErrorKind::Timeout, NAME, message)
        })??;
        let Some(refused) = message.error else {
            return Ok(());
        };
        // 4 is a failed sign-in, 2 a subscription the key or user may not have.
        let kind = match refused.code {
            4 => ErrorKind::Authentication,
            2 => ErrorKind::PermissionDenied,
            _ => ErrorKind::Exchange,
        };
        let text = format!("{channel}: {}", refused.message);
        Err(ExchangeError::new(kind, NAME, text).with_code(refused.code.to_string()))
    }
}

fn spot_ping() -> String {
    ping("spot.ping")
}

fn futures_ping() -> String {
    ping("futures.ping")
}

pub(crate) fn ping(channel: &str) -> String {
    json!({"time": timestamp_ms() / 1_000, "channel": channel}).to_string()
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        let credentials = config.require_credentials(NAME)?.clone();
        self.book = self.trader.instruments().await?;
        let ping: fn() -> String = match self.user {
            None => spot_ping,
            Some(_) => futures_ping,
        };
        let settings = WsConfig::new(NAME, &self.url)
            .ping(Ping::Text(PING_EVERY, ping))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        for (id, channel) in (1..).zip(self.channels()) {
            self.subscribe(&mut socket, &credentials, id, channel)
                .await?;
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message = read(&text)?;
        if message.event != "update" || !self.channels().contains(&message.channel.as_str()) {
            return Ok(());
        }
        let rows = match message.result {
            Value::Array(rows) => rows,
            row => vec![row],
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
