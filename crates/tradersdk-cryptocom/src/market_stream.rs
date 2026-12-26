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
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::{Backoff, Frame, WsConfig, WsConnection};

use crate::config::{MARKET_WS, MARKET_WS_TEST, NAME, SETTLE, SILENCE};
use crate::orders::heartbeat;

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Pause between requests, under the limit of 100 a second.
const PACE: Duration = Duration::from_millis(15);

/// Depths of the order book stream.
const SHALLOW: u32 = 10;
const DEEP: u32 = 50;

/// How often changes of a book are sent, in milliseconds.
const EVERY_MS: u32 = 100;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of Crypto.com.
///
/// Books have 10 or 50 levels a side. The stream connects again by itself, and
/// asks for a new order book when updates are missing. It ends when the reader
/// has gone, and when the exchange refuses a subscription, for example to an
/// unknown symbol: the reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
///
/// Events name instruments as the exchange does: `BTC_USDT`, `BTCUSD-PERP`.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    url: String,
    settle: Duration,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let url = match testnet {
            true => MARKET_WS_TEST,
            false => MARKET_WS,
        };
        Self {
            market_type,
            url: url.to_owned(),
            settle: SETTLE,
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
        self.settle = Duration::ZERO;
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
            settle: self.settle,
            silence: self.silence,
            topics: topics(subscription),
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
    /// Crypto.com does not accept a subscription.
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
    /// The topic of each first request.
    first: HashMap<i64, String>,
    /// Requests for a new order book.
    again: HashSet<i64>,
    requests: i64,
    until: Instant,
}

impl Asked {
    fn is_answered(&self) -> bool {
        self.first.is_empty() && self.again.is_empty()
    }
}

struct Stream {
    url: String,
    settle: Duration,
    silence: Duration,
    topics: Vec<String>,
    output: Output,
    connected_before: bool,
}

/// The request for one topic.
fn request(id: i64, method: &str, topic: &str) -> String {
    let mut params = json!({ "channels": [topic] });
    if method == "subscribe" && topic.starts_with("book.") {
        params["book_subscription_type"] = json!("SNAPSHOT_AND_UPDATE");
        params["book_update_frequency"] = json!(EVERY_MS);
    }
    json!({ "id": id, "method": method, "params": params, "nonce": timestamp_ms() }).to_string()
}

async fn send(socket: &mut WsConnection, text: String, reason: &'static str) -> Result<(), End> {
    socket.send(text).await.map_err(|_| End::Lost(reason))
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
                    tracing::error!("cryptocom: the market stream ends, {reason}");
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
                warn!("cryptocom: no market stream: {error}");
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
        // The exchange asks to wait before the first request.
        tokio::time::sleep(self.settle).await;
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
                        warn!("cryptocom: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("cryptocom: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            let id = message["id"].as_i64().unwrap_or(-1);
            match message["method"].as_str() {
                Some("public/heartbeat") => {
                    send(&mut socket, heartbeat(id), LOOP_ENDED).await?;
                    continue;
                }
                Some("unsubscribe") => continue,
                _ => {}
            }
            // Data comes with the id -1. A frame with the id of a request is
            // its answer: the trades it may carry are old ones.
            if id != -1 {
                self.answered(&message, id, &mut asked, local_ns).await?;
                continue;
            }
            if message["code"].as_i64().is_some_and(|code| code != 0) {
                warn!(
                    "cryptocom: the market stream reports {}",
                    message["message"]
                );
                return Err(End::Lost(LOOP_ENDED));
            }
            let result = &message["result"];
            let Some(topic) = result["subscription"].as_str() else {
                continue;
            };
            if topic.starts_with("trade.") {
                self.trades(topic, result, local_ns).await?;
            } else if topic.starts_with("book.")
                && !self.book(topic, result, &mut books, local_ns).await?
            {
                send(
                    &mut socket,
                    request(asked.requests + 1, "unsubscribe", topic),
                    LOOP_ENDED,
                )
                .await?;
                asked.requests += 2;
                let again = request(asked.requests, "subscribe", topic);
                send(&mut socket, again, LOOP_ENDED).await?;
                asked.again.insert(asked.requests);
                asked.until = Instant::now() + ANSWER;
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut first = HashMap::new();
        let mut requests = 0;
        for topic in &self.topics {
            if requests > 0 {
                tokio::time::sleep(PACE).await;
            }
            requests += 1;
            let text = request(requests, "subscribe", topic);
            send(socket, text, SEND_FAILED).await?;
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
        id: i64,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let success = message["code"].as_i64() == Some(0);
        let again = asked.again.remove(&id);
        let observation = match asked.first.remove(&id) {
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
        let reason = message["message"].as_str().unwrap_or("no reason given");
        let topic = message["channel"].as_str().unwrap_or_default();
        let refused = format!("a subscription is refused: {reason} {topic}");
        warn!("cryptocom: {refused}");
        match (again, self.output.observed()) {
            (true, _) => Err(End::Lost(LOOP_ENDED)),
            (false, true) => Ok(()),
            (false, false) => Err(End::Refused(refused)),
        }
    }

    async fn trades(&mut self, topic: &str, result: &Value, local_ns: i64) -> Result<(), Gone> {
        let rejected = || StreamObservation::TradeParseRejected {
            topic: topic.to_owned(),
        };
        let rows = result["data"].as_array().map_or(&[][..], Vec::as_slice);
        if rows.is_empty() {
            return self.output.observe(rejected(), local_ns).await;
        }
        // The newest trade comes first.
        for row in rows.iter().rev() {
            let trade = parse_trade(topic, row, local_ns)
                .filter(|trade| !self.output.observed() || valid_observed_trade(topic, trade));
            match trade {
                Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                None => {
                    warn!("cryptocom: unreadable trade in {topic}");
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
        result: &Value,
        books: &mut HashMap<String, u64>,
        local_ns: i64,
    ) -> Result<bool, Gone> {
        let Some(updates) = parse_books(result, local_ns) else {
            warn!("cryptocom: unreadable order book in {topic}");
            // What it changed is not known, so the book is asked for again.
            let known = result["instrument_name"]
                .as_str()
                .is_some_and(|symbol| books.remove(symbol).is_some());
            return Ok(!known);
        };
        for book in updates {
            if book.kind == BookUpdateKind::Delta {
                // An update ahead of the snapshot has nothing to change.
                let Some(previous) = books.get(&book.symbol).copied() else {
                    continue;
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
        }
        Ok(true)
    }
}

fn topics(subscription: &MarketDataSubscription) -> Vec<String> {
    let depth = match subscription.book_depth {
        Some(wanted) if wanted <= SHALLOW => SHALLOW,
        _ => DEEP,
    };
    let mut topics = Vec::new();
    for symbol in &subscription.symbols {
        let symbol = native(symbol);
        if subscription.trades {
            topics.push(format!("trade.{symbol}"));
        }
        if subscription.book {
            topics.push(format!("book.{symbol}.{depth}"));
        }
    }
    topics
}

/// The name of an instrument on Crypto.com: `BTC/USDT` is `BTC_USDT`, and
/// `BTC/USD:USD` is `BTCUSD-PERP`.
fn native(symbol: &str) -> String {
    let symbol = symbol.trim().to_ascii_uppercase();
    match symbol.split_once('/') {
        Some((base, rest)) => match rest.split_once(':') {
            Some((quote, _)) => format!("{base}{quote}-PERP"),
            None => format!("{base}_{rest}"),
        },
        None => symbol,
    }
}

fn valid_observed_trade(topic: &str, trade: &PublicTrade) -> bool {
    topic.strip_prefix("trade.") == Some(trade.symbol.as_str())
        && !trade.trade_id.trim().is_empty()
        && trade.price.is_finite()
        && trade.price > 0.0
        && trade.quantity.is_finite()
        && trade.quantity > 0.0
        && trade.ts_exchange_ms > 0
        && !matches!(trade.taker_side, TakerSide::Unknown)
}

fn parse_trade(topic: &str, row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let symbol = match row["i"].as_str() {
        Some(symbol) => symbol,
        None => topic.strip_prefix("trade.")?,
    };
    let side = match row["s"].as_str()? {
        "BUY" | "buy" => TakerSide::Buy,
        "SELL" | "sell" => TakerSide::Sell,
        _ => TakerSide::Unknown,
    };
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        trade_id: row["d"].as_str()?.to_owned(),
        price: parse_num(&row["p"])?,
        quantity: parse_num(&row["q"])?,
        taker_side: side,
        ts_exchange_ms: row["t"].as_i64()?,
        ts_local_ns: local_ns,
    })
}

/// The snapshots or changes of a book message. `None` if any part of it cannot
/// be read.
fn parse_books(result: &Value, local_ns: i64) -> Option<Vec<BookUpdate>> {
    let symbol = result["instrument_name"].as_str()?;
    let kind = match result["channel"].as_str()? {
        "book" => BookUpdateKind::Snapshot,
        "book.update" => BookUpdateKind::Delta,
        _ => return None,
    };
    result["data"]
        .as_array()?
        .iter()
        .map(|row| {
            let levels = match kind {
                BookUpdateKind::Snapshot => row,
                BookUpdateKind::Delta => &row["update"],
            };
            let sequence = row["u"].as_u64()?;
            let previous = match kind {
                BookUpdateKind::Snapshot => None,
                BookUpdateKind::Delta => Some(row["pu"].as_u64()?),
            };
            Some(BookUpdate {
                exchange: NAME.into(),
                symbol: symbol.to_owned(),
                kind,
                bids: parse_levels(&levels["bids"])?,
                asks: parse_levels(&levels["asks"])?,
                first_seq: Some(sequence),
                last_seq: Some(sequence),
                prev_seq: previous,
                ts_exchange_ms: row["t"].as_i64().unwrap_or(0),
                ts_local_ns: local_ns,
            })
        })
        .collect()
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
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

#[cfg(test)]
mod tests;
