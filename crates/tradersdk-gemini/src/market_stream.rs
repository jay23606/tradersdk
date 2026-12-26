//! Public trades and order books as they happen.

use std::collections::HashMap;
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
use tradersdk_core::ws::{Backoff, Frame, WsConfig, WsConnection};

use crate::config::{ws, NAME};

/// Gemini answers a ping every 20 seconds, so a longer silence is a dead
/// connection.
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";
const MISSING_UPDATES: &str = "order_book_gap";

/// Public trades and order books of Gemini.
///
/// An order book starts with a snapshot of the whole book, whatever depth is
/// asked for, and is followed by changes every 100 milliseconds. The symbol of
/// an event is the name of Gemini in capitals, as `Instrument::native`.
///
/// The stream connects again by itself, also when updates of a book are missing:
/// a new connection brings new snapshots. It ends when the reader has gone, and
/// when Gemini refuses a subscription, for example to an unknown symbol: the
/// reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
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
            url: ws(testnet).to_owned(),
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
        let url = match subscription.book {
            // Every new book subscription then begins with the whole book.
            // The slash is needed: without it the request line has no path.
            true => format!("{}/?snapshot=-1", self.url.trim_end_matches('/')),
            false => self.url.clone(),
        };
        let stream = Stream {
            url,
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
    /// Gemini does not accept a subscription.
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
    /// Streams by request.
    waiting: HashMap<u64, Vec<String>>,
    until: Instant,
}

struct Stream {
    url: String,
    silence: Duration,
    /// The streams of each symbol: one request each, so that a symbol Gemini
    /// does not know takes no other one with it.
    topics: Vec<Vec<String>>,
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
                    tracing::error!("gemini: the market stream ends, {reason}");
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
        let config = WsConfig::new(NAME, &self.url).idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("gemini: no market stream: {error}");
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
            let frame = match asked.waiting.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("gemini: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("gemini: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            if message["status"].is_u64() {
                self.answered(&message, &mut asked, local_ns).await?;
            } else if message["e"] == "depthUpdate" {
                self.book(&message, &mut books, local_ns).await?;
            } else if !message["t"].is_null() {
                // A trade has no name of its own.
                self.trade(&message, local_ns).await?;
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut waiting = HashMap::new();
        for (id, topics) in (1_u64..).zip(&self.topics) {
            let request = json!({"id": id, "method": "subscribe", "params": topics});
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            waiting.insert(id, topics.clone());
            let observation = StreamObservation::SubscriptionSent {
                request_id: id.to_string(),
                topics: topics.clone(),
            };
            self.output.observe(observation, now_ns()).await?;
        }
        Ok(Asked {
            waiting,
            until: Instant::now() + ANSWER,
        })
    }

    async fn answered(
        &mut self,
        message: &Value,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let id = &message["id"];
        let id = id.as_u64().or_else(|| id.as_str()?.parse().ok());
        let success = message["status"] == 200;
        let observation = match id.and_then(|id| Some((id, asked.waiting.remove(&id)?))) {
            Some((id, topics)) => StreamObservation::SubscriptionResponse {
                request_id: id.to_string(),
                topics,
                success,
            },
            None => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        if success {
            return Ok(());
        }
        let reason = message["error"]["msg"]
            .as_str()
            .unwrap_or("no reason given");
        let refused = format!("a subscription is refused: {reason}");
        warn!("gemini: {refused}");
        match self.output.observed() {
            true => Ok(()),
            false => Err(End::Refused(refused)),
        }
    }

    async fn trade(&mut self, message: &Value, local_ns: i64) -> Result<(), Gone> {
        match parse_trade(message, local_ns) {
            Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await,
            None => {
                warn!("gemini: unreadable trade");
                let symbol = message["s"].as_str().unwrap_or_default();
                let topic = format!("{symbol}@trade");
                let rejected = StreamObservation::TradeParseRejected { topic };
                self.output.observe(rejected, local_ns).await
            }
        }
    }

    /// Pass an order book on. When updates are missing the connection is given
    /// up: a new one brings a new snapshot.
    async fn book(
        &mut self,
        message: &Value,
        books: &mut HashMap<String, u64>,
        local_ns: i64,
    ) -> Result<(), End> {
        // An update that cannot be read shows as a gap with the next one.
        let Some(mut book) = parse_book(message, local_ns) else {
            warn!("gemini: unreadable order book");
            return Ok(());
        };
        let (Some(first), Some(last)) = (book.first_seq, book.last_seq) else {
            return Ok(());
        };
        match books.get(&book.symbol).copied() {
            // The first message of a book is its snapshot, which is at one
            // update.
            None if first == last => book.kind = BookUpdateKind::Snapshot,
            None => {
                warn!("gemini: an order book did not start with a snapshot");
                return Err(End::Lost(MISSING_UPDATES));
            }
            // An update from before the snapshot.
            Some(previous) if last <= previous => return Ok(()),
            Some(previous) if first > previous => {
                self.output
                    .send(MarketDataEvent::Gap {
                        exchange: NAME.into(),
                        symbol: book.symbol,
                        expected: Some(previous),
                        got: Some(first),
                    })
                    .await?;
                return Err(End::Lost(MISSING_UPDATES));
            }
            Some(previous) => book.prev_seq = Some(previous),
        }
        books.insert(book.symbol.clone(), last);
        self.output.send(MarketDataEvent::Book(book)).await?;
        Ok(())
    }
}

fn topics(market: MarketType, subscription: &MarketDataSubscription) -> Vec<Vec<String>> {
    let mut topics = Vec::new();
    for symbol in &subscription.symbols {
        let symbol = native(market, symbol);
        let mut streams = Vec::new();
        if subscription.trades {
            streams.push(format!("{symbol}@trade"));
        }
        if subscription.book {
            streams.push(format!("{symbol}@depth@100ms"));
        }
        if !streams.is_empty() {
            topics.push(streams);
        }
    }
    topics
}

/// The name of an instrument in a stream: `BTC/USD` is `btcusd`, and
/// `BTC/GUSD:GUSD` is `btcgusdperp`.
fn native(market: MarketType, symbol: &str) -> String {
    let symbol = symbol.trim().to_ascii_lowercase();
    let pair = symbol.split(':').next().unwrap_or_default();
    match pair.split_once('/') {
        Some((base, quote)) if market == MarketType::Swap => format!("{base}{quote}perp"),
        Some((base, quote)) => format!("{base}{quote}"),
        None => symbol,
    }
}

fn parse_trade(message: &Value, local_ns: i64) -> Option<PublicTrade> {
    let number = |value: &Value| -> Option<f64> {
        parse_num(value).filter(|number| number.is_finite() && *number > 0.0)
    };
    let trade_id = match &message["t"] {
        Value::String(id) if !id.is_empty() => id.clone(),
        Value::Number(id) => id.to_string(),
        _ => return None,
    };
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: message["s"].as_str()?.to_ascii_uppercase(),
        trade_id,
        price: number(&message["p"])?,
        quantity: number(&message["q"])?,
        // Whether the buyer was the maker.
        taker_side: match message["m"].as_bool() {
            Some(true) => TakerSide::Sell,
            Some(false) => TakerSide::Buy,
            None => TakerSide::Unknown,
        },
        ts_exchange_ms: message["E"].as_i64()? / 1_000_000,
        ts_local_ns: local_ns,
    })
}

/// A change of a book. The caller decides whether it is the snapshot.
fn parse_book(message: &Value, local_ns: i64) -> Option<BookUpdate> {
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: message["s"].as_str()?.to_ascii_uppercase(),
        kind: BookUpdateKind::Delta,
        bids: parse_levels(&message["b"])?,
        asks: parse_levels(&message["a"])?,
        first_seq: Some(message["U"].as_u64()?),
        last_seq: Some(message["u"].as_u64()?),
        prev_seq: None,
        ts_exchange_ms: message["E"].as_i64().unwrap_or(0) / 1_000_000,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbols_of_both_markets_name_their_streams() {
        assert_eq!(native(MarketType::Spot, "BTC/USD"), "btcusd");
        assert_eq!(native(MarketType::Spot, "BTCUSD"), "btcusd");
        assert_eq!(native(MarketType::Swap, "BTC/GUSD:GUSD"), "btcgusdperp");
        assert_eq!(native(MarketType::Swap, "BTC/USDC:GUSD"), "btcusdcperp");
        assert_eq!(native(MarketType::Swap, "BTCGUSDPERP"), "btcgusdperp");
    }
}
