//! Orders and fills of the account as they happen.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{account_ws, NAME};
use crate::trader::BinanceTrader;
use crate::wire::{AlgoEvent, OrderEvent, OrderRow};

/// The other side answers every ping, so a longer silence is a dead connection.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// The key of the contract stream is valid for an hour after each request.
const EXTEND_KEY: Duration = Duration::from_secs(30 * 60);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// The request that opens the stream of a spot account.
const SUBSCRIBE: &str = "userDataStream.subscribe.signature";

/// An answer to a request.
#[derive(Deserialize)]
struct Answer {
    status: u16,
    error: Option<Refused>,
}

#[derive(Deserialize)]
struct Refused {
    code: i64,
    #[serde(default)]
    msg: String,
}

/// What a contract stream tells about an order.
#[derive(Deserialize)]
struct Update<T> {
    #[serde(rename = "T", default, with = "num::ms_opt")]
    time: Option<i64>,
    o: T,
}

fn unreadable(error: serde_json::Error) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {error}"))
}

fn read<T: DeserializeOwned>(value: Value) -> ExchangeResult<T> {
    serde_json::from_value(value).map_err(unreadable)
}

pub(crate) struct Feed {
    trader: BinanceTrader,
    book: Arc<InstrumentBook>,
    /// The key of the open contract stream.
    key: String,
}

impl Feed {
    pub fn new(trader: BinanceTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            key: String::new(),
        }
    }

    fn order(&self, event: OrderEvent, out: &mut FeedOutput) -> ExchangeResult<()> {
        let names = self.trader.names(&self.book);
        let fill = event.fill(names)?;
        let order = OrderRow::from(event).order(names)?;
        out.events.push(AccountEvent::Order(order));
        out.events.extend(fill.map(AccountEvent::Fill));
        Ok(())
    }
}

/// Open a connection that notices when the other side is gone.
pub(crate) async fn connect(url: String) -> ExchangeResult<WsConnection> {
    let settings = WsConfig::new(NAME, url)
        .ping(Ping::Frame(PING_EVERY))
        .idle_timeout(SILENCE);
    WsConnection::connect(settings).await
}

/// Ask for the events of a spot account and wait until that is accepted.
async fn subscribe(socket: &mut WsConnection, key: &str, secret: &str) -> ExchangeResult<()> {
    let timestamp = timestamp_ms();
    let signature = hmac_sign(secret, &format!("apiKey={key}&timestamp={timestamp}"));
    let request = json!({
        "id": SUBSCRIBE,
        "method": SUBSCRIBE,
        "params": { "apiKey": key, "timestamp": timestamp, "signature": signature },
    });
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
            if message.get("status").is_some() {
                return read::<Answer>(message);
            }
        }
    };
    let answer = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(
            ErrorKind::Timeout,
            NAME,
            format!("no answer to {SUBSCRIBE}"),
        )
    })??;
    match answer.error {
        Some(error) => Err(refusal(MarketType::Spot, error.code, &error.msg, SUBSCRIBE)),
        None if answer.status == 200 => Ok(()),
        None => Err(ExchangeError::invalid_response(
            NAME,
            format!("{SUBSCRIBE}: status {}", answer.status),
        )),
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        let credentials = config.require_credentials(NAME)?;
        let host = account_ws(config.market_type);
        let url = config.ws_url(config.choose(NAME, host.live, Some(host.test))?);
        self.book = self.trader.instruments().await?;
        match self.trader.market_type() {
            MarketType::Spot => {
                let mut socket = connect(url).await?;
                let key = credentials.api_key.expose();
                subscribe(&mut socket, key, credentials.api_secret.expose()).await?;
                Ok(socket)
            }
            MarketType::Swap => {
                self.key = self.trader.api().listen_key().await?;
                connect(format!("{url}?listenKey={}", self.key)).await
            }
        }
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let mut message: Value = serde_json::from_str(&text).map_err(unreadable)?;
        // Spot events come in an envelope.
        for envelope in ["event", "data"] {
            if message.get(envelope).is_some_and(Value::is_object) {
                message = message[envelope].take();
            }
        }
        let kind = message["e"].as_str().unwrap_or_default().to_owned();
        match kind.as_str() {
            "executionReport" => self.order(read(message)?, out),
            "ORDER_TRADE_UPDATE" => {
                let update: Update<OrderEvent> = read(message)?;
                self.order(update.o, out)
            }
            "ALGO_UPDATE" => {
                let update: Update<AlgoEvent> = read(message)?;
                let row = update.o.row(update.time);
                let order = row.order(self.trader.names(&self.book))?;
                out.events.push(AccountEvent::Order(order));
                Ok(())
            }
            "listenKeyExpired" | "eventStreamTerminated" | "serverShutdown" => {
                let message = format!("the account stream has ended: {kind}");
                Err(ExchangeError::new(ErrorKind::Unavailable, NAME, message))
            }
            _ => Ok(()),
        }
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(match self.trader.market_type() {
            MarketType::Spot => NEW_LISTINGS,
            MarketType::Swap => EXTEND_KEY,
        })
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        // The old list serves until the next time.
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        if self.trader.market_type() == MarketType::Swap {
            let key = self.trader.api().listen_key().await?;
            if key != self.key {
                let message = "the key of the account stream has expired";
                return Err(ExchangeError::new(ErrorKind::Unavailable, NAME, message));
            }
        }
        Ok(())
    }
}
