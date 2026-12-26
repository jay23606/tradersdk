//! Public trades and order books as they happen.

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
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

use crate::config::{FUTURES_PUBLIC_WS, NAME, SPOT_PUBLIC_WS};
use crate::num::rfc3339_us;
use crate::wire::number;

/// Kraken closes a connection that has been quiet for a minute, and sends a
/// heartbeat every second while there is nothing else to say.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(30);
const PING: &str = r#"{"method":"ping"}"#;

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Depths of the order book channel.
const DEPTHS: [u32; 5] = [10, 25, 100, 500, 1_000];
const DEFAULT_DEPTH: u32 = 25;

/// The checksum of a book covers this many levels of each side.
const CHECKED: usize = 10;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of Kraken.
///
/// Events name instruments as Kraken does: `BTC/USD` on spot, `PF_XBTUSD` for a
/// perpetual contract. A book is checked against the checksum of the exchange,
/// and asked for again when they differ.
///
/// The stream connects again by itself. It ends when the reader has gone, and
/// when Kraken refuses a subscription, for example to an unknown symbol: the
/// reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    /// # Panics
    ///
    /// With `testnet`: Kraken has no test network.
    #[must_use]
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        assert!(!testnet, "Kraken has no test network");
        let url = match market_type {
            MarketType::Spot => SPOT_PUBLIC_WS,
            MarketType::Swap => FUTURES_PUBLIC_WS,
        };
        Self {
            market_type,
            url: url.to_owned(),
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
    #[must_use]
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
        let depth = selected_depth(subscription.book_depth);
        let mut topics = Vec::new();
        for symbol in &subscription.symbols {
            let symbol = native(self.market_type, symbol);
            for (channel, wanted) in [("trade", subscription.trades), ("book", subscription.book)] {
                if wanted {
                    topics.push(Topic {
                        channel,
                        symbol: symbol.clone(),
                    });
                }
            }
        }
        let stream = Stream {
            market_type: self.market_type,
            url: self.url.clone(),
            silence: self.silence,
            depth,
            topics,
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
    /// Kraken does not accept a subscription.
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
#[derive(Debug, Clone)]
struct Topic {
    channel: &'static str,
    symbol: String,
}

impl Topic {
    fn name(&self) -> String {
        format!("{}.{}", self.channel, self.symbol)
    }
}

/// Subscriptions without an answer yet, by request number.
struct Asked {
    /// The topic of a request, and whether it asks for a book again.
    waiting: HashMap<u64, (String, bool)>,
    requests: u64,
    until: Instant,
}

struct Stream {
    market_type: MarketType,
    url: String,
    silence: Duration,
    depth: u32,
    topics: Vec<Topic>,
    output: Output,
    connected_before: bool,
}

#[derive(Deserialize)]
struct Message {
    method: Option<String>,
    req_id: Option<u64>,
    success: Option<bool>,
    error: Option<String>,
    channel: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    data: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct BookData {
    symbol: String,
    #[serde(default)]
    bids: Vec<Level>,
    #[serde(default)]
    asks: Vec<Level>,
    checksum: u32,
    #[serde(default)]
    timestamp: String,
}

/// The text of each number is kept: the checksum is made of it.
#[derive(Deserialize)]
struct Level {
    price: Box<RawValue>,
    qty: Box<RawValue>,
}

/// One side of a book: price to the text of the price and the size.
type Side = BTreeMap<Decimal, (Box<RawValue>, Box<RawValue>)>;

#[derive(Default)]
struct Book {
    bids: Side,
    asks: Side,
}

fn level(price: Decimal, size: Decimal) -> Option<OrderbookLevel> {
    Some(OrderbookLevel::new(price.to_f64()?, size.to_f64()?))
}

/// Put changes into a side, and answer them as levels.
fn patch(side: &mut Side, rows: Vec<Level>) -> Option<Vec<OrderbookLevel>> {
    let mut changed = Vec::with_capacity(rows.len());
    for row in rows {
        let (price, size) = (number(&row.price)?, number(&row.qty)?);
        changed.push(level(price, size)?);
        if size.is_zero() {
            side.remove(&price);
        } else {
            side.insert(price, (row.price, row.qty));
        }
    }
    Some(changed)
}

/// Drop what is beyond the depth. Kraken does not tell of those levels again,
/// so a reader has to remove them too.
fn cut(side: &mut Side, depth: usize, best_is_highest: bool, changed: &mut Vec<OrderbookLevel>) {
    while side.len() > depth {
        let worst = match best_is_highest {
            true => side.pop_first(),
            false => side.pop_last(),
        };
        let gone = worst.and_then(|(price, _)| level(price, Decimal::ZERO));
        changed.extend(gone);
    }
}

/// CRC32 of the digits of the best ten levels, asks first.
fn checksum(book: &Book) -> u32 {
    let mut text = String::new();
    let best_bids = book.bids.values().rev().take(CHECKED);
    for (price, size) in book.asks.values().take(CHECKED).chain(best_bids) {
        for part in [price, size] {
            let digits = part.get().trim_matches('"').chars().filter(|c| *c != '.');
            text.extend(digits.skip_while(|c| *c == '0'));
        }
    }
    crc32(text.as_bytes())
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
        }
    }
    !crc
}

/// What became of one message of a book.
enum Booked {
    Passed,
    /// The book differs from the one of the exchange.
    Broken(String),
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
                    tracing::error!("kraken: the market stream ends, {reason}");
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
                warn!("kraken: no market stream: {error}");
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

    fn request(&self, method: &str, topic: &Topic, id: u64) -> String {
        let mut params = json!({"channel": topic.channel, "symbol": [topic.symbol]});
        if self.market_type == MarketType::Swap {
            params["asset_class"] = Value::from("derivatives");
        }
        if topic.channel == "book" {
            params["depth"] = Value::from(self.depth);
        } else if method == "subscribe" {
            // Old trades would come again after every new connection.
            params["snapshot"] = Value::from(false);
        }
        json!({"method": method, "params": params, "req_id": id}).to_string()
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut asked = Asked {
            waiting: HashMap::new(),
            requests: 0,
            until: Instant::now() + ANSWER,
        };
        for topic in self.topics.clone() {
            asked.requests += 1;
            let request = self.request("subscribe", &topic, asked.requests);
            let sent = socket.send(request).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            asked.waiting.insert(asked.requests, (topic.name(), false));
            let observation = StreamObservation::SubscriptionSent {
                request_id: asked.requests.to_string(),
                topics: vec![topic.name()],
            };
            self.output.observe(observation, now_ns()).await?;
        }
        asked.until = Instant::now() + ANSWER;
        Ok(asked)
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
        // A book that is not here waits for a snapshot.
        let mut books = HashMap::new();
        loop {
            let frame = match asked.waiting.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("kraken: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("kraken: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Message>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            if message.method.as_deref() == Some("subscribe") {
                self.answered(&message, &mut asked, local_ns).await?;
                continue;
            }
            let (Some(channel), Some(data)) = (&message.channel, &message.data) else {
                continue;
            };
            match channel.as_str() {
                "trade" => self.trades(data, local_ns).await?,
                "book" => {
                    let snapshot = message.kind.as_deref() == Some("snapshot");
                    let booked = self.book(data, snapshot, &mut books, local_ns).await?;
                    for broken in booked {
                        let Booked::Broken(symbol) = broken else {
                            continue;
                        };
                        let topic = Topic {
                            channel: "book",
                            symbol,
                        };
                        asked.requests += 1;
                        let leave = self.request("unsubscribe", &topic, asked.requests);
                        asked.requests += 1;
                        let ask = self.request("subscribe", &topic, asked.requests);
                        for request in [leave, ask] {
                            let sent = socket.send(request).await;
                            sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                        }
                        asked.waiting.insert(asked.requests, (topic.name(), true));
                        asked.until = Instant::now() + ANSWER;
                    }
                }
                _ => {}
            }
        }
    }

    async fn answered(
        &mut self,
        message: &Message,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let found = message.req_id.and_then(|id| {
            let topic = asked.waiting.remove(&id)?;
            Some((id, topic))
        });
        let (Some(success), Some((id, (topic, again)))) = (message.success, found) else {
            let observation = StreamObservation::UncorrelatedSubscriptionResponse;
            self.output.observe(observation, local_ns).await?;
            return Ok(());
        };
        let observation = StreamObservation::SubscriptionResponse {
            request_id: id.to_string(),
            topics: vec![topic.clone()],
            success,
        };
        self.output.observe(observation, local_ns).await?;
        if success {
            return Ok(());
        }
        let reason = message.error.as_deref().unwrap_or("no reason given");
        let refused = format!("the subscription to {topic} is refused: {reason}");
        warn!("kraken: {refused}");
        match (again, self.output.observed()) {
            (true, _) => Err(End::Lost(LOOP_ENDED)),
            (false, true) => Ok(()),
            (false, false) => Err(End::Refused(refused)),
        }
    }

    async fn trades(&mut self, data: &RawValue, local_ns: i64) -> Result<(), Gone> {
        let rows: Vec<Value> = serde_json::from_str(data.get()).unwrap_or_default();
        if rows.is_empty() {
            return self.output.observe(rejected("trade"), local_ns).await;
        }
        for row in rows {
            match parse_trade(&row, local_ns) {
                Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                None => {
                    warn!("kraken: unreadable trade");
                    self.output.observe(rejected("trade"), local_ns).await?;
                }
            }
        }
        Ok(())
    }

    /// Pass order books on, and name those that no longer match.
    async fn book(
        &mut self,
        data: &RawValue,
        snapshot: bool,
        books: &mut HashMap<String, Book>,
        local_ns: i64,
    ) -> Result<Vec<Booked>, Gone> {
        let Ok(rows) = serde_json::from_str::<Vec<BookData>>(data.get()) else {
            warn!("kraken: unreadable order book");
            return Ok(Vec::new());
        };
        let depth = self.depth as usize;
        let mut done = Vec::new();
        for row in rows {
            if snapshot {
                books.insert(row.symbol.clone(), Book::default());
            }
            // An update ahead of the snapshot has nothing to change.
            let Some(book) = books.get_mut(&row.symbol) else {
                continue;
            };
            let time_us = rfc3339_us(&row.timestamp);
            let sides = patch(&mut book.bids, row.bids)
                .and_then(|bids| Some((bids, patch(&mut book.asks, row.asks)?)));
            let sides = sides.map(|(mut bids, mut asks)| {
                cut(&mut book.bids, depth, true, &mut bids);
                cut(&mut book.asks, depth, false, &mut asks);
                (bids, asks)
            });
            let matching = sides.filter(|_| checksum(book) == row.checksum);
            let Some((bids, asks)) = matching else {
                warn!("kraken: the book of {} differs, asking again", row.symbol);
                books.remove(&row.symbol);
                self.output
                    .send(MarketDataEvent::Gap {
                        exchange: NAME.into(),
                        symbol: row.symbol.clone(),
                        expected: None,
                        got: None,
                    })
                    .await?;
                done.push(Booked::Broken(row.symbol));
                continue;
            };
            self.output
                .send(MarketDataEvent::Book(BookUpdate {
                    exchange: NAME.into(),
                    symbol: row.symbol,
                    kind: match snapshot {
                        true => BookUpdateKind::Snapshot,
                        false => BookUpdateKind::Delta,
                    },
                    bids,
                    asks,
                    // Kraken numbers no book updates.
                    first_seq: None,
                    last_seq: None,
                    prev_seq: None,
                    ts_exchange_ms: time_us.unwrap_or(0) / 1_000,
                    ts_local_ns: local_ns,
                }))
                .await?;
            done.push(Booked::Passed);
        }
        Ok(done)
    }
}

fn rejected(topic: &str) -> StreamObservation {
    StreamObservation::TradeParseRejected {
        topic: topic.to_owned(),
    }
}

fn parse_trade(row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let side = match row.get("side")?.as_str()? {
        "buy" => TakerSide::Buy,
        "sell" => TakerSide::Sell,
        _ => TakerSide::Unknown,
    };
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: row.get("symbol")?.as_str()?.to_owned(),
        trade_id: row.get("trade_id")?.as_u64()?.to_string(),
        price: row.get("price")?.as_f64()?,
        quantity: row.get("qty")?.as_f64()?,
        taker_side: side,
        ts_exchange_ms: rfc3339_us(row.get("timestamp")?.as_str()?)? / 1_000,
        ts_local_ns: local_ns,
    })
}

/// The name of an instrument on Kraken: `BTC/USD` on spot, and `PF_XBTUSD` for
/// the contract `BTC/USD:USD`.
fn native(market: MarketType, symbol: &str) -> String {
    let symbol = symbol.trim().to_ascii_uppercase();
    let pair = symbol.split(':').next().unwrap_or_default();
    let Some((base, quote)) = pair.split_once('/') else {
        return symbol;
    };
    match market {
        MarketType::Spot => {
            let base = match base {
                "XBT" => "BTC",
                "XDG" => "DOGE",
                other => other,
            };
            format!("{base}/{quote}")
        }
        MarketType::Swap => {
            let base = match base {
                "BTC" => "XBT",
                other => other,
            };
            format!("PF_{base}{quote}")
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_silent_server_is_left() {
        let server = tradersdk_testkit::MockWs::start(|frame| {
            vec![json!({"method": "subscribe", "success": true, "req_id": frame["req_id"]})]
        })
        .await;
        let mut stream =
            MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
        stream.silence = Duration::from_millis(200);
        let subscription = MarketDataSubscription {
            symbols: vec!["BTC/USD".into()],
            trades: true,
            book: false,
            book_depth: None,
        };
        let (mut events, _task) = stream.subscribe(subscription, 8).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(8), events.recv()).await;
        let event = event.expect("an event in time");
        assert!(matches!(event, Some(MarketDataEvent::Reconnected { .. })));
        assert_eq!(server.connections().len(), 2);
    }

    #[test]
    fn symbols_become_names_of_kraken() {
        assert_eq!(native(MarketType::Spot, "xbt/usd"), "BTC/USD");
        assert_eq!(native(MarketType::Spot, "ETH/BTC"), "ETH/BTC");
        assert_eq!(native(MarketType::Swap, "BTC/USD:USD"), "PF_XBTUSD");
        assert_eq!(native(MarketType::Swap, "pf_xbtusd"), "PF_XBTUSD");
    }

    #[test]
    fn crc32_matches_the_standard_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }
}
