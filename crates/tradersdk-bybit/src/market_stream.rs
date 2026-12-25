//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{ExchangeConfig, ExchangeResult};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{public_ws, NAME, PING};

/// Bybit answers a ping every 20 seconds, so a longer silence is a dead
/// connection.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Most topics in one request on spot.
const TOPICS_AT_ONCE: usize = 10;

/// Depths of the order book stream.
const DEPTHS: [u32; 4] = [1, 50, 200, 1_000];
const DEFAULT_DEPTH: u32 = 50;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of Bybit.
///
/// The stream connects again by itself, and asks for a new order book when
/// updates are missing. It ends when the reader has gone, and when Bybit refuses
/// a subscription, for example to an unknown symbol: the reason is in the log.
/// A stream made with [`MarketStreamService::subscribe_observed`] reports the
/// refusal and goes on.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        Self {
            market_type,
            url: public_ws(market_type, testnet).to_owned(),
            silence: SILENCE,
        }
    }

    /// Stream with these settings. No credentials are needed.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let stream = Self::new(config.testnet, config.market_type);
        if config.ws_host.is_none() {
            return Ok(stream);
        }
        let url = config.ws_url(stream.get_ws_url());
        Ok(stream.with_ws_url(url))
    }

    /// Connect to another server.
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    pub fn get_ws_url(&self) -> &str {
        &self.url
    }

    /// Opt-in single ordered channel; no changes to MarketDataStream consumers.
    /// Missing terminal records (abort/crash) leave the connection unqualified.
    pub async fn subscribe_observed(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<ObservedMarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let output = Output::Observed {
            tx,
            attempt: String::new(),
            sequence: 0,
        };
        Ok((rx, self.spawn(&subscription, output)))
    }

    fn spawn(&self, subscription: &MarketDataSubscription, output: Output) -> JoinHandle<()> {
        let reader = output.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            topics: topics(self.market_type, subscription),
            output,
            connected_before: false,
        };
        tokio::spawn(async move {
            tokio::select! {
                () = reader.closed() => {}
                () = stream.run() => {}
            }
        })
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        Ok((rx, self.spawn(&subscription, Output::Plain(tx))))
    }
}

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// Bybit does not accept a subscription.
    Refused(String),
}

impl From<Gone> for End {
    fn from(_: Gone) -> Self {
        Self::Gone
    }
}

#[derive(Clone)]
enum Output {
    Plain(mpsc::Sender<MarketDataEvent>),
    Observed {
        tx: mpsc::Sender<ObservedMarketDataEvent>,
        attempt: String,
        sequence: u64,
    },
}

impl Output {
    async fn closed(&self) {
        match self {
            Self::Plain(tx) => tx.closed().await,
            Self::Observed { tx, .. } => tx.closed().await,
        }
    }

    fn observed(&self) -> bool {
        matches!(self, Self::Observed { .. })
    }

    fn begin_attempt(&mut self) {
        if let Self::Observed {
            attempt, sequence, ..
        } = self
        {
            *attempt = uuid::Uuid::new_v4().to_string();
            *sequence = 0;
        }
    }

    async fn observe(&mut self, payload: StreamObservation, ns: i64) -> Result<(), Gone> {
        let Self::Observed {
            tx,
            attempt,
            sequence,
        } = self
        else {
            return Ok(());
        };
        *sequence = sequence.checked_add(1).ok_or(Gone)?;
        let event = ObservedMarketDataEvent {
            attempt_id: attempt.clone(),
            sequence: *sequence,
            observed_ns: ns.to_string(),
            payload,
        };
        match tokio::time::timeout(READER, tx.send(event)).await {
            Ok(Ok(())) => Ok(()),
            _ => Err(Gone),
        }
    }

    async fn send(&mut self, event: MarketDataEvent) -> Result<(), Gone> {
        if let Self::Plain(tx) = self {
            return tx.send(event).await.map_err(|_| Gone);
        }
        let ns = match &event {
            MarketDataEvent::Trade(trade) => trade.ts_local_ns,
            MarketDataEvent::Book(book) => book.ts_local_ns,
            MarketDataEvent::Reconnected { ts_local_ns, .. } => *ts_local_ns,
            MarketDataEvent::Gap { .. } => now_ns(),
        };
        self.observe(StreamObservation::Data(event), ns).await
    }
}

/// Subscriptions without an answer yet.
struct Asked {
    /// Topics by request.
    first: HashMap<String, Vec<String>>,
    /// Requests for a new order book.
    again: HashSet<String>,
    requests: usize,
    until: Instant,
}

impl Asked {
    fn is_answered(&self) -> bool {
        self.first.is_empty() && self.again.is_empty()
    }
}

struct Stream {
    url: String,
    silence: Duration,
    topics: Vec<String>,
    output: Output,
    connected_before: bool,
}

impl Stream {
    async fn run(mut self) {
        let mut pauses = Backoff::default();
        loop {
            let started = Instant::now();
            let Err(end) = self.attempt().await;
            match end {
                End::Gone => return,
                End::Refused(reason) => {
                    tracing::error!("bybit: the market stream ends, {reason}");
                    return;
                }
                End::Lost(_) => {}
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    /// Connect and read until the connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        self.output.begin_attempt();
        self.output
            .observe(StreamObservation::ConnectAttempt, now_ns())
            .await?;
        let config = WsConfig::new(NAME, &self.url)
            .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
            .idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("bybit: no market stream: {error}");
                self.output
                    .observe(StreamObservation::ConnectFailed, now_ns())
                    .await?;
                return Err(End::Lost(LOOP_ENDED));
            }
        };
        self.output
            .observe(StreamObservation::Connected, now_ns())
            .await?;
        // The socket is closed before a reader that is behind is waited for.
        let Err(end) = self.follow(socket).await;
        if let End::Lost(reason) = end {
            let reason = reason.to_owned();
            self.output
                .observe(StreamObservation::Disconnected { reason }, now_ns())
                .await?;
        }
        Err(end)
    }

    async fn follow(&mut self, mut socket: WsConnection) -> Result<Infallible, End> {
        let mut asked = self.subscribe(&mut socket).await?;
        if self.connected_before {
            self.output
                .send(MarketDataEvent::Reconnected {
                    exchange: NAME.into(),
                    ts_local_ns: now_ns(),
                })
                .await?;
        }
        self.connected_before = true;
        // The last update of each order book. A book without one waits for a
        // snapshot.
        let mut books = HashMap::new();
        loop {
            let frame = match asked.is_answered() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("bybit: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("bybit: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            if message["op"] == "subscribe" {
                self.answered(&message, &mut asked, local_ns).await?;
            }
            let Some(topic) = message["topic"].as_str() else {
                continue;
            };
            if topic.starts_with("publicTrade.") {
                self.trades(topic, &message, local_ns).await?;
            } else if topic.starts_with("orderbook.")
                && !self.book(topic, &message, &mut books, local_ns).await?
            {
                asked.requests += 1;
                let id = format!("again-{}", asked.requests);
                for request in [
                    json!({"op": "unsubscribe", "args": [topic]}),
                    json!({"op": "subscribe", "args": [topic], "req_id": id}),
                ] {
                    let sent = socket.send(request.to_string()).await;
                    sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                }
                asked.again.insert(id);
                asked.until = Instant::now() + ANSWER;
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut first = HashMap::new();
        for (index, topics) in self.topics.chunks(TOPICS_AT_ONCE).enumerate() {
            let id = format!("initial-{index}");
            let request = json!({"op": "subscribe", "args": topics, "req_id": id});
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            first.insert(id.clone(), topics.to_vec());
            let observation = StreamObservation::SubscriptionSent {
                request_id: id,
                topics: topics.to_vec(),
            };
            self.output.observe(observation, now_ns()).await?;
        }
        Ok(Asked {
            first,
            again: HashSet::new(),
            requests: 0,
            until: Instant::now() + ANSWER,
        })
    }

    async fn answered(
        &mut self,
        message: &Value,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let id = message["req_id"].as_str().unwrap_or_default();
        let success = message["success"].as_bool();
        let again = asked.again.remove(id);
        let topics = success.and_then(|_| asked.first.remove(id));
        let observation = match (success, topics) {
            (Some(success), Some(topics)) => StreamObservation::SubscriptionResponse {
                request_id: id.to_owned(),
                topics,
                success,
            },
            _ => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        if success != Some(false) {
            return Ok(());
        }
        let reason = message["ret_msg"].as_str().unwrap_or("no reason given");
        let refused = format!("a subscription is refused: {reason}");
        warn!("bybit: {refused}");
        match (again, self.output.observed()) {
            (true, _) => Err(End::Lost(LOOP_ENDED)),
            (false, true) => Ok(()),
            (false, false) => Err(End::Refused(refused)),
        }
    }

    async fn trades(&mut self, topic: &str, message: &Value, local_ns: i64) -> Result<(), Gone> {
        let rejected = || StreamObservation::TradeParseRejected {
            topic: topic.to_owned(),
        };
        let rows = message["data"].as_array().map_or(&[][..], Vec::as_slice);
        if rows.is_empty() {
            return self.output.observe(rejected(), local_ns).await;
        }
        for row in rows {
            let trade = parse_trade(topic, row, local_ns)
                .filter(|trade| !self.output.observed() || valid_observed_trade(topic, trade));
            match trade {
                Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                None => {
                    warn!("bybit: unreadable trade in {topic}");
                    self.output.observe(rejected(), local_ns).await?;
                }
            }
        }
        Ok(())
    }

    /// Pass an order book on. `false` when updates are missing before this one.
    async fn book(
        &mut self,
        topic: &str,
        message: &Value,
        books: &mut HashMap<String, u64>,
        local_ns: i64,
    ) -> Result<bool, Gone> {
        let Some(book) = parse_book(topic, message, local_ns) else {
            warn!("bybit: unreadable order book in {topic}");
            return Ok(true);
        };
        if book.kind == BookUpdateKind::Delta {
            // An update ahead of the snapshot has nothing to change.
            let Some(previous) = books.get(&book.symbol).copied() else {
                return Ok(true);
            };
            if let Some(got) = book
                .last_seq
                .filter(|got| sequence_gap(Some(previous), *got))
            {
                books.remove(&book.symbol);
                self.output
                    .send(MarketDataEvent::Gap {
                        exchange: NAME.into(),
                        symbol: book.symbol,
                        expected: Some(previous.saturating_add(1)),
                        got: Some(got),
                    })
                    .await?;
                return Ok(false);
            }
        }
        if let Some(sequence) = book.last_seq {
            books.insert(book.symbol.clone(), sequence);
        }
        self.output.send(MarketDataEvent::Book(book)).await?;
        Ok(true)
    }
}

fn topics(market: MarketType, subscription: &MarketDataSubscription) -> Vec<String> {
    let depth = selected_depth(subscription.book_depth);
    let mut topics = Vec::new();
    for symbol in &subscription.symbols {
        let symbol = native(market, symbol);
        if subscription.trades {
            topics.push(format!("publicTrade.{symbol}"));
        }
        if subscription.book {
            topics.push(format!("orderbook.{depth}.{symbol}"));
        }
    }
    topics
}

/// The name of an instrument on Bybit: `BTC/USDT` and `BTC/USDT:USDT` are
/// `BTCUSDT`, and the USDC perpetual is `BTCPERP`.
fn native(market: MarketType, symbol: &str) -> String {
    let symbol = symbol.trim().to_ascii_uppercase();
    let pair = symbol.split(':').next().unwrap_or_default();
    match pair.split_once('/') {
        Some((base, "USDC")) if market == MarketType::Swap => format!("{base}PERP"),
        Some((base, quote)) => format!("{base}{quote}"),
        None => symbol,
    }
}

/// The depth next to the one asked for.
fn selected_depth(requested: Option<u32>) -> u32 {
    let wanted = requested.unwrap_or(DEFAULT_DEPTH);
    DEPTHS
        .into_iter()
        .min_by_key(|depth| depth.abs_diff(wanted))
        .unwrap_or(DEFAULT_DEPTH)
}

fn sequence_gap(previous: Option<u64>, got: u64) -> bool {
    previous.is_some_and(|previous| got != previous.saturating_add(1))
}

fn valid_observed_trade(topic: &str, trade: &PublicTrade) -> bool {
    topic.strip_prefix("publicTrade.") == Some(trade.symbol.as_str())
        && !trade.trade_id.trim().is_empty()
        && trade.price.is_finite()
        && trade.price > 0.0
        && trade.quantity.is_finite()
        && trade.quantity > 0.0
        && trade.ts_exchange_ms > 0
        && !matches!(trade.taker_side, TakerSide::Unknown)
}

fn parse_trade(topic: &str, row: &serde_json::Value, local_ns: i64) -> Option<PublicTrade> {
    let symbol = row.get("s")?.as_str()?.to_owned();
    let side = match row.get("S")?.as_str()? {
        "Buy" => TakerSide::Buy,
        "Sell" => TakerSide::Sell,
        _ => TakerSide::Unknown,
    };
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: if symbol.is_empty() {
            topic.rsplit('.').next()?.into()
        } else {
            symbol
        },
        trade_id: row.get("i")?.as_str()?.to_owned(),
        price: parse_num(row.get("p")?)?,
        quantity: parse_num(row.get("v")?)?,
        taker_side: side,
        ts_exchange_ms: row.get("T")?.as_i64()?,
        ts_local_ns: local_ns,
    })
}

fn parse_book(topic: &str, value: &serde_json::Value, local_ns: i64) -> Option<BookUpdate> {
    let data = value.get("data")?;
    let symbol = data.get("s")?.as_str()?.to_owned();
    let seq = data.get("u").and_then(|v| v.as_u64());
    let kind = if value.get("type").and_then(|v| v.as_str()) == Some("snapshot") || seq == Some(1) {
        BookUpdateKind::Snapshot
    } else {
        BookUpdateKind::Delta
    };
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: if symbol.is_empty() {
            topic.rsplit('.').next()?.into()
        } else {
            symbol
        },
        kind,
        bids: parse_levels(data.get("b")?)?,
        asks: parse_levels(data.get("a")?)?,
        first_seq: seq,
        last_seq: seq,
        prev_seq: None,
        ts_exchange_ms: value
            .get("ts")
            .and_then(|v| v.as_i64())
            .or_else(|| data.get("ts").and_then(|v| v.as_i64()))
            .unwrap_or(0),
        ts_local_ns: local_ns,
    })
}

fn parse_levels(value: &serde_json::Value) -> Option<Vec<OrderbookLevel>> {
    value
        .as_array()?
        .iter()
        .map(|level| {
            Some(OrderbookLevel::new(
                parse_num(level.get(0)?)?,
                parse_num(level.get(1)?)?,
            ))
        })
        .collect()
}

fn parse_num(value: &serde_json::Value) -> Option<f64> {
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

#[cfg(test)]
mod tests;
