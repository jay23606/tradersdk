//! Public trades and order books over the socket.
//!
//! Every order book message is the whole book, at most 30 levels a side, so
//! each one is a snapshot and there are no sequence numbers to check. A
//! reconnect is followed by snapshots like any other message.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, OrderbookLevel,
    PublicTrade as StreamTrade, TakerSide,
};
use tradersdk_core::num::decimal_to_f64;
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};
use uuid::Uuid;

use crate::config::{NAME, PUBLIC_WS};
use crate::trader::UpbitTrader;
use crate::wire::{BookRow, Num};

const PING_EVERY: Duration = Duration::from_secs(30);
/// Upbit sends a status line every ten seconds or so.
const SILENCE: Duration = Duration::from_secs(45);
/// A connection that lived this long resets the pause before the next one.
const STABLE: Duration = Duration::from_secs(60);
/// Numbers of levels a subscription can ask for.
const DEPTHS: [u32; 4] = [1, 5, 15, 30];
/// Trade ids remembered for each market.
const REMEMBERED: usize = 1_000;

pub struct MarketStreamService {
    trader: UpbitTrader,
    ws_url: String,
}

impl MarketStreamService {
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let ws_url = config.ws_url(PUBLIC_WS);
        Ok(Self {
            trader: UpbitTrader::with_config(config)?,
            ws_url,
        })
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }

    /// Symbols are `BTC/KRW` or `KRW-BTC`. Events carry the second form.
    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> anyhow::Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        anyhow::ensure!(!subscription.symbols.is_empty(), "no symbols");
        anyhow::ensure!(
            subscription.trades || subscription.book,
            "neither trades nor books"
        );
        let (events, reader) = mpsc::channel(buffer.max(1));
        let stream = Stream {
            trader: self.trader.clone(),
            url: self.ws_url.clone(),
            subscription,
            events,
            seen: HashMap::new(),
        };
        let task = tokio::spawn(async move {
            let gone = stream.events.clone();
            tokio::select! {
                _ = gone.closed() => {}
                _ = stream.run() => {}
            }
        });
        Ok((reader, task))
    }
}

/// Why a connection ended.
enum End {
    /// Nobody reads the events.
    Gone,
    Lost(String),
    /// Trying again would give the same answer.
    Refused(String),
}

/// Trade ids of one market, the oldest forgotten first.
#[derive(Default)]
struct Seen {
    order: VecDeque<String>,
    ids: HashSet<String>,
}

impl Seen {
    fn first(&mut self, id: &str) -> bool {
        if !self.ids.insert(id.to_owned()) {
            return false;
        }
        self.order.push_back(id.to_owned());
        if self.order.len() > REMEMBERED {
            if let Some(old) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
        true
    }
}

#[derive(Deserialize)]
struct Trade {
    code: String,
    trade_price: Num,
    trade_volume: Num,
    ask_bid: String,
    trade_timestamp: i64,
    sequential_id: Box<serde_json::value::RawValue>,
}

struct Stream {
    trader: UpbitTrader,
    url: String,
    subscription: MarketDataSubscription,
    events: mpsc::Sender<MarketDataEvent>,
    seen: HashMap<String, Seen>,
}

impl Stream {
    async fn run(mut self) {
        let mut backoff = Backoff::default();
        let mut connected_before = false;
        loop {
            let started = Instant::now();
            let end = match self.connect().await {
                Ok(socket) => {
                    if connected_before {
                        let event = MarketDataEvent::Reconnected {
                            exchange: NAME.to_owned(),
                            ts_local_ns: now_ns(),
                        };
                        if self.events.send(event).await.is_err() {
                            return;
                        }
                    }
                    connected_before = true;
                    self.read(socket).await
                }
                Err(end) => end,
            };
            match end {
                End::Gone => return,
                End::Refused(why) => {
                    tracing::error!("upbit: market data stopped: {why}");
                    return;
                }
                End::Lost(why) => tracing::warn!("upbit: market data connection lost: {why}"),
            }
            if started.elapsed() >= STABLE {
                backoff = Backoff::default();
            }
            tokio::time::sleep(backoff.next_pause()).await;
        }
    }

    /// The Upbit names of the symbols. Upbit says nothing about a market it
    /// does not have, so they are checked against its list here.
    async fn markets(&self) -> Result<Vec<String>, End> {
        let book = self
            .trader
            .instruments()
            .await
            .map_err(|error| match error.kind() {
                ErrorKind::Unsupported => End::Refused(error.to_string()),
                _ => End::Lost(error.to_string()),
            })?;
        self.subscription
            .symbols
            .iter()
            .map(|wanted| {
                let wanted = wanted.to_uppercase();
                book.all()
                    .iter()
                    .find(|known| known.symbol == wanted || known.native == wanted)
                    .map(|known| known.native.clone())
                    .ok_or_else(|| End::Refused(format!("no market {wanted}")))
            })
            .collect()
    }

    async fn connect(&self) -> Result<WsConnection, End> {
        let markets = self.markets().await?;
        let lost = |error: ExchangeError| End::Lost(error.to_string());
        let settings = WsConfig::new(NAME, self.url.clone())
            .ping(Ping::Text(PING_EVERY, || "PING".to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await.map_err(lost)?;
        let mut request = vec![json!({"ticket": Uuid::new_v4().to_string()})];
        if self.subscription.book {
            let wanted = self.subscription.book_depth.unwrap_or(30);
            let depth = DEPTHS
                .into_iter()
                .find(|depth| *depth >= wanted)
                .unwrap_or(30);
            let codes: Vec<String> = markets.iter().map(|m| format!("{m}.{depth}")).collect();
            request.push(json!({"type": "orderbook", "codes": codes}));
        }
        if self.subscription.trades {
            request.push(json!({"type": "trade", "codes": markets}));
        }
        request.push(json!({"format": "DEFAULT"}));
        socket
            .send(Value::from(request).to_string())
            .await
            .map_err(lost)?;
        Ok(socket)
    }

    async fn read(&mut self, mut socket: WsConnection) -> End {
        loop {
            let text = match socket.next().await {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(bytes)) => match String::from_utf8(bytes) {
                    Ok(text) => text,
                    Err(error) => return End::Lost(error.to_string()),
                },
                Err(error) => return End::Lost(error.to_string()),
            };
            match self.event(&text) {
                Ok(Some(event)) => {
                    if self.events.send(event).await.is_err() {
                        return End::Gone;
                    }
                }
                Ok(None) => {}
                Err(end) => return end,
            }
        }
    }

    fn event(&mut self, text: &str) -> Result<Option<MarketDataEvent>, End> {
        let unreadable =
            |error: serde_json::Error| End::Lost(format!("unreadable message: {error}"));
        let message: Value = serde_json::from_str(text).map_err(unreadable)?;
        if let Some(error) = message.get("error") {
            let why = format!("{} {}", error["name"], error["message"]);
            return Err(match error["name"].as_str() {
                Some("Too Many Requests") => End::Lost(why),
                _ => End::Refused(why),
            });
        }
        match message["type"].as_str() {
            Some("orderbook") => {
                let code = message["code"].as_str().unwrap_or_default().to_owned();
                // The code of a book with a depth can carry its suffix.
                let code = code.split('.').next().unwrap_or_default().to_owned();
                let row: BookRow = serde_json::from_str(text).map_err(unreadable)?;
                let book = row.book(&code);
                let levels = |side: Vec<BookLevel>| {
                    side.into_iter()
                        .map(|level| {
                            OrderbookLevel::new(
                                decimal_to_f64(level.price),
                                decimal_to_f64(level.quantity),
                            )
                        })
                        .collect()
                };
                Ok(Some(MarketDataEvent::Book(BookUpdate {
                    exchange: NAME.to_owned(),
                    symbol: code,
                    kind: BookUpdateKind::Snapshot,
                    ts_exchange_ms: book.ts_us.map(|us| us / 1_000).unwrap_or_default(),
                    bids: levels(book.bids),
                    asks: levels(book.asks),
                    first_seq: None,
                    last_seq: None,
                    prev_seq: None,
                    ts_local_ns: now_ns(),
                })))
            }
            Some("trade") => {
                let trade: Trade = serde_json::from_str(text).map_err(unreadable)?;
                // The first messages repeat the last trade after a reconnect.
                let id = trade.sequential_id.get().to_owned();
                if !self.seen.entry(trade.code.clone()).or_default().first(&id) {
                    return Ok(None);
                }
                Ok(Some(MarketDataEvent::Trade(StreamTrade {
                    exchange: NAME.to_owned(),
                    symbol: trade.code,
                    trade_id: id,
                    price: decimal_to_f64(trade.trade_price.0),
                    quantity: decimal_to_f64(trade.trade_volume.0),
                    taker_side: match trade.ask_bid.as_str() {
                        "BID" => TakerSide::Buy,
                        "ASK" => TakerSide::Sell,
                        _ => TakerSide::Unknown,
                    },
                    ts_exchange_ms: trade.trade_timestamp,
                    ts_local_ns: now_ns(),
                })))
            }
            _ => Ok(None),
        }
    }
}
