//! Public trades and order books as they happen.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, ExchangeResult, Instrument};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::num::parse_decimal;
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{NAME, PING, PUBLIC_WS, PUBLIC_WS_DEMO};
use crate::trader::OkxTrader;
use crate::wire::coins;

/// OKX closes a connection that was silent for 30 seconds.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Most topics in one request.
const TOPICS_AT_ONCE: usize = 100;

/// The service is about to restart.
const RECONNECT_NOTICE: &str = "64008";

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of OKX.
///
/// Symbols can be given as `BTC/USDT:USDT` or as `BTC-USDT-SWAP`, events name
/// instruments as OKX does. Sizes are in the base coin, on inverse contracts in
/// the quote currency. The order book has 400 levels whatever depth is asked
/// for, and OKX puts trades of one moment and price together.
///
/// The stream connects again by itself, and asks for a new order book when
/// updates are missing. It ends when the reader has gone, and when OKX refuses a
/// subscription: the reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
#[derive(Clone)]
pub struct MarketStreamService {
    /// Tells the sizes of contracts.
    trader: OkxTrader,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    /// # Panics
    ///
    /// When the TLS library cannot start. [`MarketStreamService::with_config`]
    /// returns that as an error.
    #[must_use]
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let config = ExchangeConfig::new(market_type).testnet(testnet);
        Self::with_config(config).expect("the HTTP client starts")
    }

    /// Connect with these settings. No credentials are needed.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let base = config.choose(NAME, PUBLIC_WS, Some(PUBLIC_WS_DEMO))?;
        Ok(Self {
            url: config.ws_url(base),
            silence: SILENCE,
            trader: OkxTrader::with_config(config)?,
        })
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
        Ok((rx, self.spawn(&subscription, output).await?))
    }

    /// The instrument of a symbol. A contract can be named by its pair.
    async fn find(&self, symbol: &str) -> ExchangeResult<Arc<Instrument>> {
        let symbol = symbol.trim().to_ascii_uppercase();
        let found = self.trader.instrument(&symbol).await;
        match (found, self.trader.market_type(), symbol.split_once('/')) {
            (Err(_), MarketType::Swap, Some((_, quote))) if !quote.contains(':') => {
                self.trader.instrument(&format!("{symbol}:{quote}")).await
            }
            (found, ..) => found,
        }
    }

    async fn spawn(
        &self,
        subscription: &MarketDataSubscription,
        output: Output,
    ) -> ExchangeResult<JoinHandle<()>> {
        let mut topics = Vec::new();
        let mut instruments = HashMap::new();
        for symbol in &subscription.symbols {
            let instrument = self.find(symbol).await?;
            let native = instrument.native.clone();
            if subscription.trades {
                topics.push(Topic::new("trades", &native));
            }
            if subscription.book {
                topics.push(Topic::new("books", &native));
            }
            instruments.insert(native, instrument);
        }
        let reader = output.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            topics,
            instruments,
            output,
            connected_before: false,
        };
        Ok(tokio::spawn(async move {
            tokio::select! {
                () = reader.closed() => {}
                () = stream.run() => {}
            }
        }))
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.trader.market_type()
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        Ok((rx, self.spawn(&subscription, Output::Plain(tx)).await?))
    }
}

/// A channel of one instrument.
#[derive(Clone, PartialEq)]
struct Topic {
    channel: &'static str,
    instrument: String,
}

impl Topic {
    fn new(channel: &'static str, instrument: &str) -> Self {
        Self {
            channel,
            instrument: instrument.to_owned(),
        }
    }

    fn name(&self) -> String {
        format!("{}:{}", self.channel, self.instrument)
    }

    fn arg(&self) -> Value {
        json!({"channel": self.channel, "instId": self.instrument})
    }
}

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// OKX does not accept a subscription.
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

/// Subscriptions without an answer yet. OKX answers each topic on its own.
struct Asked {
    /// The id of a request, its topics and those without an answer.
    waiting: HashMap<String, (Vec<Topic>, Vec<Topic>)>,
    /// How many order books were asked for again.
    requests: usize,
    until: Instant,
}

/// Order books by instrument: the last update of each.
type Books = HashMap<String, i64>;

struct Stream {
    url: String,
    silence: Duration,
    topics: Vec<Topic>,
    instruments: HashMap<String, Arc<Instrument>>,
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
                    tracing::error!("okx: the market stream ends, {reason}");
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
                warn!("okx: no market stream: {error}");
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
        // A book without an entry waits for a snapshot.
        let mut books = Books::new();
        loop {
            let frame = match asked.waiting.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("okx: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("okx: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            if text == "pong" {
                continue;
            }
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            match message["event"].as_str() {
                Some("subscribe" | "error") => {
                    self.answered(&message, &mut asked, local_ns).await?;
                    continue;
                }
                Some("notice") if message["code"] == RECONNECT_NOTICE => {
                    return Err(End::Lost(LOOP_ENDED));
                }
                Some(_) => continue,
                None => {}
            }
            let channel = message["arg"]["channel"].as_str();
            let instrument = message["arg"]["instId"].as_str();
            let Some(instrument) = instrument.and_then(|name| self.instruments.get(name)) else {
                continue;
            };
            let instrument = Arc::clone(instrument);
            match channel {
                Some("trades") => self.trades(&instrument, &message, local_ns).await?,
                Some("books")
                    if !self
                        .book(&instrument, &message, &mut books, local_ns)
                        .await? =>
                {
                    self.ask_again(&mut socket, &instrument.native, &mut asked)
                        .await?;
                }
                _ => {}
            }
        }
    }

    /// Subscribe to an order book again, which starts with a snapshot.
    async fn ask_again(
        &self,
        socket: &mut WsConnection,
        instrument: &str,
        asked: &mut Asked,
    ) -> Result<(), End> {
        asked.requests += 1;
        // Letters and digits only.
        let id = format!("again{}", asked.requests);
        let topic = Topic::new("books", instrument);
        for request in [
            json!({"op": "unsubscribe", "args": [topic.arg()]}),
            json!({"id": id, "op": "subscribe", "args": [topic.arg()]}),
        ] {
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(LOOP_ENDED))?;
        }
        asked.waiting.insert(id, (vec![topic.clone()], vec![topic]));
        asked.until = Instant::now() + ANSWER;
        Ok(())
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut waiting = HashMap::new();
        for (index, topics) in self.topics.chunks(TOPICS_AT_ONCE).enumerate() {
            let id = format!("initial{index}");
            let args: Vec<Value> = topics.iter().map(Topic::arg).collect();
            let request = json!({"id": id, "op": "subscribe", "args": args});
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            waiting.insert(id.clone(), (topics.to_vec(), topics.to_vec()));
            let observation = StreamObservation::SubscriptionSent {
                request_id: id,
                topics: topics.iter().map(Topic::name).collect(),
            };
            self.output.observe(observation, now_ns()).await?;
        }
        Ok(Asked {
            waiting,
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
        let id = message["id"].as_str().unwrap_or_default();
        let success = message["event"] == "subscribe";
        let mut done = None;
        let mut known = false;
        if let Some((_, waiting)) = asked.waiting.get_mut(id) {
            known = true;
            waiting.retain(|topic| !success || topic.arg() != message["arg"]);
            if waiting.is_empty() || !success {
                done = asked.waiting.remove(id);
            }
        }
        if let Some((topics, _)) = done {
            let observation = StreamObservation::SubscriptionResponse {
                request_id: id.to_owned(),
                topics: topics.iter().map(Topic::name).collect(),
                success,
            };
            self.output.observe(observation, local_ns).await?;
        } else if !known {
            self.output
                .observe(
                    StreamObservation::UncorrelatedSubscriptionResponse,
                    local_ns,
                )
                .await?;
        }
        if success {
            return Ok(());
        }
        let reason = message["msg"].as_str().unwrap_or("no reason given");
        let refused = format!("a subscription is refused: {reason}");
        warn!("okx: {refused}");
        match (id.starts_with("again"), self.output.observed()) {
            (true, _) => Err(End::Lost(LOOP_ENDED)),
            (false, true) => Ok(()),
            (false, false) => Err(End::Refused(refused)),
        }
    }

    async fn trades(
        &mut self,
        instrument: &Instrument,
        message: &Value,
        local_ns: i64,
    ) -> Result<(), Gone> {
        let rejected = || StreamObservation::TradeParseRejected {
            topic: Topic::new("trades", &instrument.native).name(),
        };
        let rows = message["data"].as_array().map_or(&[][..], Vec::as_slice);
        if rows.is_empty() {
            return self.output.observe(rejected(), local_ns).await;
        }
        for row in rows {
            let trade = parse_trade(instrument, row, local_ns)
                .filter(|trade| !self.output.observed() || valid_observed_trade(trade));
            match trade {
                Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                None => {
                    warn!("okx: unreadable trade of {}", instrument.native);
                    self.output.observe(rejected(), local_ns).await?;
                }
            }
        }
        Ok(())
    }

    /// Pass an order book on. `false` when updates are missing before this one.
    async fn book(
        &mut self,
        instrument: &Instrument,
        message: &Value,
        books: &mut Books,
        local_ns: i64,
    ) -> Result<bool, Gone> {
        let Some((book, previous, sequence)) = parse_book(instrument, message, local_ns) else {
            warn!("okx: unreadable order book of {}", instrument.native);
            // What is missing now would go unnoticed.
            return Ok(books.remove(&instrument.native).is_none());
        };
        if book.kind == BookUpdateKind::Delta {
            // An update ahead of the snapshot has nothing to change.
            let Some(last) = books.get(&book.symbol).copied() else {
                return Ok(true);
            };
            if previous != last {
                books.remove(&book.symbol);
                self.output
                    .send(MarketDataEvent::Gap {
                        exchange: NAME.into(),
                        symbol: book.symbol,
                        expected: u64::try_from(last).ok(),
                        got: u64::try_from(previous).ok(),
                    })
                    .await?;
                return Ok(false);
            }
        }
        books.insert(book.symbol.clone(), sequence);
        self.output.send(MarketDataEvent::Book(book)).await?;
        Ok(true)
    }
}

fn valid_observed_trade(trade: &PublicTrade) -> bool {
    !trade.trade_id.trim().is_empty()
        && trade.price > 0.0
        && trade.quantity > 0.0
        && trade.ts_exchange_ms > 0
        && !matches!(trade.taker_side, TakerSide::Unknown)
}

fn parse_trade(instrument: &Instrument, row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let size = parse_decimal(row["sz"].as_str()?)?;
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: instrument.native.clone(),
        trade_id: row["tradeId"].as_str()?.to_owned(),
        price: parse_decimal(row["px"].as_str()?)?.to_f64()?,
        quantity: coins(instrument, size).to_f64()?,
        taker_side: match row["side"].as_str()? {
            "buy" => TakerSide::Buy,
            "sell" => TakerSide::Sell,
            _ => TakerSide::Unknown,
        },
        ts_exchange_ms: row["ts"].as_str()?.parse().ok()?,
        ts_local_ns: local_ns,
    })
}

/// An update of an order book, the number of the one before it and its own.
fn parse_book(
    instrument: &Instrument,
    message: &Value,
    local_ns: i64,
) -> Option<(BookUpdate, i64, i64)> {
    let kind = match message["action"].as_str()? {
        "snapshot" => BookUpdateKind::Snapshot,
        "update" => BookUpdateKind::Delta,
        _ => return None,
    };
    let data = message["data"].get(0)?;
    let sequence = data["seqId"].as_i64()?;
    let previous = data["prevSeqId"].as_i64()?;
    let levels = |side: &Value| {
        side.as_array()?
            .iter()
            .map(|level| {
                let price = parse_decimal(level.get(0)?.as_str()?)?;
                let size = parse_decimal(level.get(1)?.as_str()?)?;
                Some(OrderbookLevel::new(
                    price.to_f64()?,
                    coins(instrument, size).to_f64()?,
                ))
            })
            .collect::<Option<Vec<_>>>()
    };
    let book = BookUpdate {
        exchange: NAME.into(),
        symbol: instrument.native.clone(),
        kind,
        bids: levels(&data["bids"])?,
        asks: levels(&data["asks"])?,
        first_seq: u64::try_from(sequence).ok(),
        last_seq: u64::try_from(sequence).ok(),
        prev_seq: u64::try_from(previous).ok(),
        ts_exchange_ms: data["ts"].as_str()?.parse().ok()?,
        ts_local_ns: local_ns,
    };
    Some((book, previous, sequence))
}

#[cfg(test)]
mod tests;
