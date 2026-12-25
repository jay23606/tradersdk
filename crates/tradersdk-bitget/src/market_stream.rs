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

use crate::config::{public_ws, NAME, PING, PONG};

/// Bitget closes a connection that is silent for two minutes. It answers every
/// ping, so a longer silence than this is a dead connection.
const PING_EVERY: Duration = Duration::from_secs(25);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Channels in one request, which has to fit in 4096 bytes.
const TOPICS_AT_ONCE: usize = 20;

/// The pause between requests: ten a second are allowed.
const BETWEEN_REQUESTS: Duration = Duration::from_millis(125);

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of Bitget.
///
/// Without a depth, or with more than 15 levels asked for, a book comes from
/// the `books` channel: up to 500 levels once, then changes linked by sequence
/// numbers. Bitget sends no checksum for it. With 1, 5 or 15 levels each event
/// is a whole snapshot.
///
/// The stream connects again by itself, and asks for a new order book when
/// updates are missing. It ends when the reader has gone, and when Bitget refuses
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
            url: public_ws(testnet).to_owned(),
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
    /// Bitget does not accept a subscription.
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

/// One channel of one instrument.
#[derive(Debug, Clone, PartialEq)]
struct Topic {
    inst_type: &'static str,
    channel: &'static str,
    inst_id: String,
}

impl Topic {
    fn name(&self) -> String {
        format!("{}.{}", self.channel, self.inst_id)
    }

    fn arg(&self) -> Value {
        json!({"instType": self.inst_type, "channel": self.channel, "instId": self.inst_id})
    }
}

/// Subscriptions without an answer yet, by the name of the topic.
struct Asked {
    /// The request each was sent in.
    first: HashMap<String, String>,
    /// Those that ask for a new order book.
    again: HashSet<String>,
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
    topics: Vec<Topic>,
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
                    tracing::error!("bitget: the market stream ends, {reason}");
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
                warn!("bitget: no market stream: {error}");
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
                        warn!("bitget: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("bitget: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            if text == PONG {
                continue;
            }
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            if matches!(message["event"].as_str(), Some("subscribe" | "error")) {
                self.answered(&message, &mut asked, local_ns).await?;
                continue;
            }
            let (Some(channel), Some(inst_id)) = (
                message["arg"]["channel"].as_str(),
                message["arg"]["instId"].as_str(),
            ) else {
                continue;
            };
            if message["data"].is_null() {
                continue;
            }
            if channel == "trade" {
                self.trades(inst_id, &message, local_ns).await?;
            } else if channel.starts_with("books")
                && !self.book(inst_id, &message, &mut books, local_ns).await?
            {
                let name = format!("{channel}.{inst_id}");
                let Some(topic) = self.topics.iter().find(|topic| topic.name() == name) else {
                    continue;
                };
                for op in ["unsubscribe", "subscribe"] {
                    let request = json!({"op": op, "args": [topic.arg()]});
                    let sent = socket.send(request.to_string()).await;
                    sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                }
                asked.again.insert(name);
                asked.until = Instant::now() + ANSWER;
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut first = HashMap::new();
        for (index, topics) in self.topics.chunks(TOPICS_AT_ONCE).enumerate() {
            if index > 0 {
                tokio::time::sleep(BETWEEN_REQUESTS).await;
            }
            let id = format!("initial-{index}");
            let args: Vec<Value> = topics.iter().map(Topic::arg).collect();
            let request = json!({"op": "subscribe", "args": args});
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            let names: Vec<String> = topics.iter().map(Topic::name).collect();
            first.extend(names.iter().map(|name| (name.clone(), id.clone())));
            let observation = StreamObservation::SubscriptionSent {
                request_id: id,
                topics: names,
            };
            self.output.observe(observation, now_ns()).await?;
        }
        Ok(Asked {
            first,
            again: HashSet::new(),
            until: Instant::now() + ANSWER,
        })
    }

    async fn answered(
        &mut self,
        message: &Value,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let success = message["event"] == "subscribe";
        let name = format!(
            "{}.{}",
            message["arg"]["channel"].as_str().unwrap_or_default(),
            message["arg"]["instId"].as_str().unwrap_or_default()
        );
        let again = asked.again.remove(&name);
        let observation = match asked.first.remove(&name) {
            Some(request_id) => StreamObservation::SubscriptionResponse {
                request_id,
                topics: vec![name],
                success,
            },
            None => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        if success {
            return Ok(());
        }
        let reason = message["msg"].as_str().unwrap_or("no reason given");
        let refused = format!("a subscription is refused: {reason}");
        warn!("bitget: {refused}");
        match (again, self.output.observed()) {
            (true, _) => Err(End::Lost(LOOP_ENDED)),
            (false, true) => Ok(()),
            (false, false) => Err(End::Refused(refused)),
        }
    }

    async fn trades(&mut self, symbol: &str, message: &Value, local_ns: i64) -> Result<(), Gone> {
        // A snapshot holds trades of the past.
        if message["action"] == "snapshot" {
            return Ok(());
        }
        let rejected = || StreamObservation::TradeParseRejected {
            topic: format!("trade.{symbol}"),
        };
        let rows = message["data"].as_array().map_or(&[][..], Vec::as_slice);
        if rows.is_empty() {
            return self.output.observe(rejected(), local_ns).await;
        }
        // The newest is first.
        for row in rows.iter().rev() {
            let trade = parse_trade(symbol, row, local_ns)
                .filter(|trade| !self.output.observed() || valid_observed_trade(trade));
            match trade {
                Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                None => {
                    warn!("bitget: unreadable trade of {symbol}");
                    self.output.observe(rejected(), local_ns).await?;
                }
            }
        }
        Ok(())
    }

    /// Pass an order book on. `false` when updates are missing before this one.
    async fn book(
        &mut self,
        symbol: &str,
        message: &Value,
        books: &mut HashMap<String, u64>,
        local_ns: i64,
    ) -> Result<bool, Gone> {
        let Some(book) = parse_book(symbol, message, local_ns) else {
            warn!("bitget: unreadable order book of {symbol}");
            // What it changed is not known, so the book is no longer whole.
            return Ok(books.remove(symbol).is_none());
        };
        if book.kind == BookUpdateKind::Delta {
            // An update ahead of the snapshot has nothing to change.
            let Some(previous) = books.get(&book.symbol).copied() else {
                return Ok(true);
            };
            if book.prev_seq != Some(previous) {
                books.remove(&book.symbol);
                self.output
                    .send(MarketDataEvent::Gap {
                        exchange: NAME.into(),
                        symbol: book.symbol,
                        expected: Some(previous),
                        got: book.prev_seq,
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

fn topics(market: MarketType, subscription: &MarketDataSubscription) -> Vec<Topic> {
    let channel = book_channel(subscription.book_depth);
    let mut topics = Vec::new();
    for symbol in &subscription.symbols {
        let (inst_type, inst_id) = instrument(market, symbol);
        let channels = [
            subscription.trades.then_some("trade"),
            subscription.book.then_some(channel),
        ];
        for channel in channels.into_iter().flatten() {
            let topic = Topic {
                inst_type,
                channel,
                inst_id: inst_id.clone(),
            };
            if !topics.contains(&topic) {
                topics.push(topic);
            }
        }
    }
    topics
}

/// Instrument type and name of a symbol: `BTC/USDT` and `BTC/USDT:USDT` are
/// `BTCUSDT`, and the USDC perpetual `BTC/USDC:USDC` is `BTCPERP`.
fn instrument(market: MarketType, symbol: &str) -> (&'static str, String) {
    let symbol = symbol.trim().to_ascii_uppercase();
    let pair = symbol.split(':').next().unwrap_or_default();
    let (name, usdc) = match pair.split_once('/') {
        Some((base, "USDC")) if market == MarketType::Swap => (format!("{base}PERP"), true),
        Some((base, quote)) => (format!("{base}{quote}"), false),
        None => (symbol.clone(), symbol.ends_with("PERP")),
    };
    let inst_type = match (market, usdc) {
        (MarketType::Spot, _) => "SPOT",
        (MarketType::Swap, false) => "USDT-FUTURES",
        (MarketType::Swap, true) => "USDC-FUTURES",
    };
    (inst_type, name)
}

/// The channel for the depth asked for.
fn book_channel(depth: Option<u32>) -> &'static str {
    match depth {
        Some(0 | 1) => "books1",
        Some(2..=5) => "books5",
        Some(6..=15) => "books15",
        _ => "books",
    }
}

fn valid_observed_trade(trade: &PublicTrade) -> bool {
    !trade.trade_id.trim().is_empty()
        && trade.price.is_finite()
        && trade.price > 0.0
        && trade.quantity.is_finite()
        && trade.quantity > 0.0
        && trade.ts_exchange_ms > 0
        && !matches!(trade.taker_side, TakerSide::Unknown)
}

fn parse_trade(symbol: &str, row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let side = match row.get("side")?.as_str()? {
        "buy" => TakerSide::Buy,
        "sell" => TakerSide::Sell,
        _ => TakerSide::Unknown,
    };
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: symbol.into(),
        trade_id: row.get("tradeId")?.as_str()?.to_owned(),
        price: parse_num(row.get("price")?)?,
        quantity: parse_num(row.get("size")?)?,
        taker_side: side,
        ts_exchange_ms: parse_integer(row.get("ts")?)?,
        ts_local_ns: local_ns,
    })
}

fn parse_book(symbol: &str, message: &Value, local_ns: i64) -> Option<BookUpdate> {
    let kind = match message["action"].as_str()? {
        "snapshot" => BookUpdateKind::Snapshot,
        "update" => BookUpdateKind::Delta,
        _ => return None,
    };
    let data = message["data"].get(0)?;
    let sequence = |field: &str| data.get(field).and_then(parse_sequence);
    let seq = sequence("seq");
    // A change without its place in the line cannot be checked.
    if seq.is_none() && kind == BookUpdateKind::Delta {
        return None;
    }
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: symbol.into(),
        kind,
        bids: parse_levels(data.get("bids")?)?,
        asks: parse_levels(data.get("asks")?)?,
        first_seq: seq,
        last_seq: seq,
        prev_seq: sequence("pseq").filter(|pseq| *pseq > 0),
        ts_exchange_ms: data.get("ts").and_then(parse_integer).unwrap_or(0),
        ts_local_ns: local_ns,
    })
}

fn parse_levels(value: &Value) -> Option<Vec<OrderbookLevel>> {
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

fn parse_num(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

fn parse_integer(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| value.as_str()?.parse().ok())
}

fn parse_sequence(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}
