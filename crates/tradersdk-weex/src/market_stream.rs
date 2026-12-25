//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::{bail, Result};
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

use crate::config::{FUTURES_PUBLIC_WS, NAME, PONG, SPOT_PUBLIC_WS, USER_AGENT};

/// How often a ping frame is sent, and how long a connection may be silent.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Most channels one connection takes.
const CHANNELS_AT_MOST: usize = 100;

/// Trade ids remembered for each symbol, to drop repeated trades.
const REMEMBERED: usize = 1_000;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of WEEX.
///
/// An order book has 15 or 200 levels, 200 when no depth is asked for. The
/// stream connects again by itself, and asks for a new order book when updates
/// are missing. It ends when the reader has gone, and when WEEX refuses a
/// subscription, for example to an unknown symbol: the reason is in the log. A
/// stream made with [`MarketStreamService::subscribe_observed`] reports the
/// refusal and goes on.
///
/// The test network has no streams, so subscribing on it fails.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    /// `None` on the test network until another server is named.
    url: Option<String>,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let live = match market_type {
            MarketType::Spot => SPOT_PUBLIC_WS,
            MarketType::Swap => FUTURES_PUBLIC_WS,
        };
        Self {
            market_type,
            url: (!testnet).then(|| live.to_owned()),
            silence: SILENCE,
        }
    }

    /// Stream with these settings. No credentials are needed.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Unsupported`](tradersdk_core::ErrorKind::Unsupported) for the
    /// test network: there is none.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        config.choose(NAME, (), None)?;
        let stream = Self::new(config.testnet, config.market_type);
        if config.ws_host.is_none() {
            return Ok(stream);
        }
        let url = config.ws_url(stream.get_ws_url());
        Ok(stream.with_ws_url(url))
    }

    /// Connect to another server.
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// The address, empty on the test network.
    pub fn get_ws_url(&self) -> &str {
        self.url.as_deref().unwrap_or_default()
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
        Ok((rx, self.spawn(&subscription, output)?))
    }

    fn spawn(
        &self,
        subscription: &MarketDataSubscription,
        output: Output,
    ) -> Result<JoinHandle<()>> {
        let Some(url) = self.url.clone() else {
            bail!("weex: the test network has no market stream");
        };
        let topics = topics(subscription);
        if topics.len() > CHANNELS_AT_MOST {
            bail!("weex: one stream takes at most {CHANNELS_AT_MOST} channels");
        }
        let reader = output.clone();
        let stream = Stream {
            url,
            silence: self.silence,
            topics,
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
        self.market_type
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        Ok((rx, self.spawn(&subscription, Output::Plain(tx))?))
    }
}

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// WEEX does not accept a subscription.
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
    /// Topics of the first subscription, by request.
    first: HashMap<u64, String>,
    /// Requests for a new order book.
    again: HashSet<u64>,
    /// The last request id used.
    requests: u64,
    until: Instant,
}

impl Asked {
    fn is_answered(&self) -> bool {
        self.first.is_empty() && self.again.is_empty()
    }
}

/// The last trades of one symbol.
#[derive(Default)]
struct Seen {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

impl Seen {
    /// `false` for a trade that was here before.
    fn add(&mut self, id: &str) -> bool {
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
        // Kept over connections, as a new one may repeat the last trades.
        let mut seen = HashMap::new();
        loop {
            let started = Instant::now();
            let Err(end) = self.attempt(&mut seen).await;
            match end {
                End::Gone => return,
                End::Refused(reason) => {
                    tracing::error!("weex: the market stream ends, {reason}");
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
    async fn attempt(&mut self, seen: &mut HashMap<String, Seen>) -> Result<Infallible, End> {
        self.output.begin_attempt();
        self.output
            .observe(StreamObservation::ConnectAttempt, now_ns())
            .await?;
        // The exchange refuses a client without a name.
        let config = WsConfig::new(NAME, &self.url)
            .header("User-Agent", USER_AGENT)
            .ping(Ping::Frame(PING_EVERY))
            .idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("weex: no market stream: {error}");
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
        let Err(end) = self.follow(socket, seen).await;
        if let End::Lost(reason) = end {
            let reason = reason.to_owned();
            self.output
                .observe(StreamObservation::Disconnected { reason }, now_ns())
                .await?;
        }
        Err(end)
    }

    async fn follow(
        &mut self,
        mut socket: WsConnection,
        seen: &mut HashMap<String, Seen>,
    ) -> Result<Infallible, End> {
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
                        warn!("weex: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("weex: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            if message["event"] == "ping" || message["type"] == "ping" {
                let sent = socket.send(PONG.to_owned()).await;
                sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                continue;
            }
            if message["result"].is_boolean() {
                self.answered(&message, &mut asked, local_ns).await?;
                continue;
            }
            match message["e"].as_str() {
                Some("trade") => self.trades(&message, seen, local_ns).await?,
                // The trades from before the subscription are not news, but the
                // updates may repeat them.
                Some("tradeSnapshot") => {
                    for trade in parse_trades(&message, local_ns).into_iter().flatten() {
                        seen.entry(trade.symbol).or_default().add(&trade.trade_id);
                    }
                }
                Some("depth" | "depthSnapshot") => {
                    let Some(topic) = self.book(&message, &mut books, local_ns).await? else {
                        continue;
                    };
                    asked.requests += 2;
                    let id = asked.requests;
                    for request in [
                        json!({"method": "UNSUBSCRIBE", "params": [topic], "id": id - 1}),
                        json!({"method": "SUBSCRIBE", "params": [topic], "id": id}),
                    ] {
                        let sent = socket.send(request.to_string()).await;
                        sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                    }
                    asked.again.insert(id);
                    asked.until = Instant::now() + ANSWER;
                }
                _ => {}
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut first = HashMap::new();
        let mut requests = 0;
        // One channel a request, so that a refusal names it.
        for topic in &self.topics {
            requests += 1;
            let request = json!({"method": "SUBSCRIBE", "params": [topic], "id": requests});
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            first.insert(requests, topic.clone());
            let observation = StreamObservation::SubscriptionSent {
                request_id: requests.to_string(),
                topics: vec![topic.clone()],
            };
            self.output.observe(observation, now_ns()).await?;
        }
        Ok(Asked {
            first,
            again: HashSet::new(),
            requests,
            until: Instant::now() + ANSWER,
        })
    }

    async fn answered(
        &mut self,
        message: &Value,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let id = message["id"].as_u64().unwrap_or_default();
        let success = message["result"].as_bool().unwrap_or_default();
        let again = asked.again.remove(&id);
        let topic = asked.first.remove(&id);
        // A yes to an unsubscription is of no interest.
        if success && topic.is_none() {
            return Ok(());
        }
        let observation = match topic {
            Some(topic) => StreamObservation::SubscriptionResponse {
                request_id: id.to_string(),
                topics: vec![topic],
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
        warn!("weex: {refused}");
        // Without a topic it is one of the two requests of a repair, and a new
        // connection puts the book right.
        match (
            again || id > self.topics.len() as u64,
            self.output.observed(),
        ) {
            (true, _) => Err(End::Lost(LOOP_ENDED)),
            (false, true) => Ok(()),
            (false, false) => Err(End::Refused(refused)),
        }
    }

    async fn trades(
        &mut self,
        message: &Value,
        seen: &mut HashMap<String, Seen>,
        local_ns: i64,
    ) -> Result<(), Gone> {
        let topic = format!("{}@trade", message["s"].as_str().unwrap_or_default());
        let rejected = || StreamObservation::TradeParseRejected {
            topic: topic.clone(),
        };
        let trades = parse_trades(message, local_ns);
        if trades.is_empty() {
            return self.output.observe(rejected(), local_ns).await;
        }
        for trade in trades {
            match trade {
                Some(trade) => {
                    if seen
                        .entry(trade.symbol.clone())
                        .or_default()
                        .add(&trade.trade_id)
                    {
                        self.output.send(MarketDataEvent::Trade(trade)).await?;
                    }
                }
                None => {
                    warn!("weex: unreadable trade in {topic}");
                    self.output.observe(rejected(), local_ns).await?;
                }
            }
        }
        Ok(())
    }

    /// Pass an order book on. Names the channel to subscribe again when updates
    /// are missing before this one.
    async fn book(
        &mut self,
        message: &Value,
        books: &mut HashMap<String, u64>,
        local_ns: i64,
    ) -> Result<Option<String>, Gone> {
        let Some(book) = parse_book(message, local_ns) else {
            warn!("weex: unreadable order book");
            return Ok(None);
        };
        if book.kind == BookUpdateKind::Delta {
            // An update ahead of the snapshot has nothing to change.
            let Some(previous) = books.get(&book.symbol).copied() else {
                return Ok(None);
            };
            if book.prev_seq != Some(previous) {
                books.remove(&book.symbol);
                let suffix = format!("{}@depth", book.symbol);
                let topic = self.topics.iter().find(|topic| topic.starts_with(&suffix));
                let topic = topic.cloned();
                self.output
                    .send(MarketDataEvent::Gap {
                        exchange: NAME.into(),
                        symbol: book.symbol,
                        expected: Some(previous),
                        got: book.prev_seq,
                    })
                    .await?;
                return Ok(topic);
            }
        }
        if let Some(sequence) = book.last_seq {
            books.insert(book.symbol.clone(), sequence);
        }
        self.output.send(MarketDataEvent::Book(book)).await?;
        Ok(None)
    }
}

fn topics(subscription: &MarketDataSubscription) -> Vec<String> {
    let depth = match subscription.book_depth {
        Some(depth) if depth <= 15 => 15,
        _ => 200,
    };
    let mut topics = Vec::new();
    for symbol in &subscription.symbols {
        let symbol = native(symbol);
        if subscription.trades {
            topics.push(format!("{symbol}@trade"));
        }
        if subscription.book {
            topics.push(format!("{symbol}@depth{depth}"));
        }
    }
    topics
}

/// The name of an instrument on WEEX: `BTC/USDT` and `BTC/USDT:USDT` are
/// `BTCUSDT`.
fn native(symbol: &str) -> String {
    let symbol = symbol.trim().to_ascii_uppercase();
    let pair = symbol.split(':').next().unwrap_or_default();
    pair.replace('/', "")
}

/// The trades of a message, oldest first. `None` for one that cannot be read.
fn parse_trades(message: &Value, local_ns: i64) -> Vec<Option<PublicTrade>> {
    let symbol = message["s"].as_str().filter(|symbol| !symbol.is_empty());
    let rows = message["d"].as_array().map_or(&[][..], Vec::as_slice);
    let mut trades: Vec<_> = rows
        .iter()
        .map(|row| parse_trade(symbol?, row, local_ns))
        .collect();
    trades.sort_by_key(|trade| trade.as_ref().map(|trade| trade.ts_exchange_ms));
    trades
}

fn parse_trade(symbol: &str, row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let positive = |value: &Value| parse_num(value).filter(|number| *number > 0.0);
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        trade_id: row["t"].as_str().filter(|id| !id.is_empty())?.to_owned(),
        price: positive(&row["p"])?,
        quantity: positive(&row["q"])?,
        // The one who did not put the order in the book took it.
        taker_side: match row["m"].as_bool()? {
            true => TakerSide::Sell,
            false => TakerSide::Buy,
        },
        ts_exchange_ms: row["T"].as_i64()?,
        ts_local_ns: local_ns,
    })
}

fn parse_book(message: &Value, local_ns: i64) -> Option<BookUpdate> {
    let kind = match message["d"].as_str()? {
        "SNAPSHOT" => BookUpdateKind::Snapshot,
        "CHANGED" => BookUpdateKind::Delta,
        _ => return None,
    };
    let first = message["U"].as_u64()?;
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: message["s"].as_str()?.to_owned(),
        kind,
        bids: parse_levels(&message["b"])?,
        asks: parse_levels(&message["a"])?,
        first_seq: Some(first),
        last_seq: Some(message["u"].as_u64()?),
        // An update starts where the one before it ended.
        prev_seq: (kind == BookUpdateKind::Delta).then_some(first),
        ts_exchange_ms: message["E"].as_i64().unwrap_or_default(),
        ts_local_ns: local_ns,
    })
}

fn parse_levels(value: &Value) -> Option<Vec<OrderbookLevel>> {
    value
        .as_array()?
        .iter()
        .map(|level| {
            Some(OrderbookLevel::new(
                parse_num(&level[0])?,
                parse_num(&level[1])?,
            ))
        })
        .collect()
}

fn parse_num(value: &Value) -> Option<f64> {
    let number: f64 = value.as_str()?.parse().ok()?;
    number.is_finite().then_some(number)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tradersdk_testkit::MockWs;

    #[tokio::test]
    async fn a_silent_connection_is_left() {
        let socket = MockWs::start(|frame| vec![json!({"result": true, "id": frame["id"]})]).await;
        let mut service =
            MarketStreamService::new(false, MarketType::Swap).with_ws_url(socket.url());
        service.silence = Duration::from_millis(300);
        let subscription = MarketDataSubscription::trades_and_book(&["BTC/USDT"]);
        let (mut events, task) = service.subscribe(subscription, 8).await.unwrap();
        let event = events.recv().await;
        assert!(matches!(event, Some(MarketDataEvent::Reconnected { .. })));
        assert!(socket.connections().len() >= 2);
        task.abort();
    }
}
