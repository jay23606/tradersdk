//! Public trades and order books as they happen.

use std::collections::{BTreeMap, HashMap, HashSet};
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

use crate::config::{NAME, PUBLIC_WS, TEST_PREFIX};

/// Bitfinex sends a heartbeat every 15 seconds, so 30 seconds of silence are a
/// dead connection.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Ask for the time, a sequence number and the order book checksum.
const FLAGS: u32 = 32_768 | 65_536 | 131_072;

/// Most subscriptions on one connection.
const SUBSCRIPTIONS: usize = 25;

/// Depths of the order book stream.
const DEPTHS: [u32; 4] = [1, 25, 100, 250];
const DEFAULT_DEPTH: u32 = 25;

/// Levels of each side that the checksum covers.
const CHECKED: usize = 25;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of Bitfinex.
///
/// The stream connects again by itself, and asks for a new order book when
/// updates are missing or the checksum does not match. It ends when the reader
/// has gone, and when Bitfinex refuses a subscription, for example to an unknown
/// symbol: the reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
///
/// Symbols are `BTC/USDT`, `BTC/USDT:USDT` or a Bitfinex name such as
/// `tBTCUST`, and events carry the Bitfinex name. One connection takes 25
/// subscriptions, so a larger request is refused.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    testnet: bool,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        Self {
            market_type,
            testnet,
            url: PUBLIC_WS.to_owned(),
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
        Ok((rx, self.spawn(&subscription, output)?))
    }

    fn spawn(
        &self,
        subscription: &MarketDataSubscription,
        output: Output,
    ) -> Result<JoinHandle<()>> {
        let channels = channels(self.testnet, subscription);
        anyhow::ensure!(
            channels.len() <= SUBSCRIPTIONS,
            "bitfinex takes {SUBSCRIPTIONS} subscriptions on a connection, asked for {}",
            channels.len()
        );
        let reader = output.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            channels,
            depth: selected_depth(subscription.book_depth),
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
    /// Bitfinex does not accept a subscription.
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
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Channel {
    book: bool,
    symbol: String,
}

impl Channel {
    fn name(&self) -> &'static str {
        if self.book {
            "book"
        } else {
            "trades"
        }
    }

    fn topic(&self) -> String {
        format!("{}.{}", self.name(), self.symbol)
    }

    fn request(&self, depth: u32) -> String {
        let mut request = json!({
            "event": "subscribe",
            "channel": self.name(),
            "symbol": self.symbol,
        });
        if self.book {
            request["prec"] = json!("P0");
            request["freq"] = json!("F0");
            request["len"] = json!(depth.to_string());
        }
        request.to_string()
    }
}

/// An order book as the connection has told it, to check its checksum. Levels
/// are kept by the bits of their price, which sort as positive prices do.
#[derive(Default)]
struct Book {
    bids: BTreeMap<u64, (f64, f64)>,
    asks: BTreeMap<u64, (f64, f64)>,
    /// The number of the last update passed on. `None` until a snapshot.
    last: Option<u64>,
}

impl Book {
    /// Take in `[price, count, amount]`. An amount is negative for an ask, and a
    /// count of zero removes the level.
    fn apply(&mut self, price: f64, count: i64, amount: f64) {
        let side = if amount < 0.0 {
            &mut self.asks
        } else {
            &mut self.bids
        };
        if count == 0 {
            side.remove(&price.to_bits());
        } else {
            side.insert(price.to_bits(), (price, amount));
        }
    }

    /// The CRC32 of the best levels, the two sides taking turns.
    fn checksum(&self) -> i32 {
        let mut bids = self.bids.values().rev().take(CHECKED);
        let mut asks = self.asks.values().take(CHECKED);
        let mut text = String::new();
        loop {
            let (bid, ask) = (bids.next(), asks.next());
            if bid.is_none() && ask.is_none() {
                break;
            }
            for (price, amount) in [bid, ask].into_iter().flatten() {
                if !text.is_empty() {
                    text.push(':');
                }
                text.push_str(&js_number(*price));
                text.push(':');
                text.push_str(&js_number(*amount));
            }
        }
        crc32(text.as_bytes()) as i32
    }
}

/// A number as JavaScript writes it, which is what the checksum is made of.
fn js_number(value: f64) -> String {
    let size = value.abs();
    if size == 0.0 {
        "0".to_owned()
    } else if size >= 1e21 {
        format!("{value:e}").replace('e', "e+")
    } else if size < 1e-6 {
        format!("{value:e}")
    } else {
        format!("{value}")
    }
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

/// What a connection is waiting for and what it carries.
#[derive(Default)]
struct Session {
    /// Subscriptions without an answer yet.
    asked: HashSet<Channel>,
    until: Option<Instant>,
    channels: HashMap<i64, Channel>,
    books: HashMap<i64, Book>,
    /// Books that were dropped, to be asked for again.
    again: HashMap<i64, Channel>,
    /// Books that have been asked for again.
    repairing: HashSet<Channel>,
    /// The number of the last message of the connection.
    sequence: Option<u64>,
}

struct Stream {
    url: String,
    silence: Duration,
    channels: Vec<Channel>,
    depth: u32,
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
                    tracing::error!("bitfinex: the market stream ends, {reason}");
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
            .ping(Ping::Text(PING_EVERY, || r#"{"event":"ping"}"#.to_owned()))
            .idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("bitfinex: no market stream: {error}");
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
        let mut session = self.subscribe(&mut socket).await?;
        if self.connected_before {
            self.output
                .send(MarketDataEvent::Reconnected {
                    exchange: NAME.into(),
                    ts_local_ns: now_ns(),
                })
                .await?;
        }
        self.connected_before = true;
        loop {
            let frame = match session.until {
                None => socket.next().await,
                Some(until) => match tokio::time::timeout_at(until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("bitfinex: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("bitfinex: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            match message.as_array() {
                Some(row) => {
                    self.data(row, &mut session, &mut socket, local_ns).await?;
                }
                None => {
                    self.event(&message, &mut session, &mut socket, local_ns)
                        .await?;
                }
            }
            if session.asked.is_empty() {
                session.until = None;
            }
        }
    }

    async fn send(socket: &mut WsConnection, request: String) -> Result<(), End> {
        let sent = socket.send(request).await;
        sent.map_err(|_| End::Lost(SEND_FAILED))
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Session, End> {
        let flags = json!({"event": "conf", "flags": FLAGS});
        Self::send(socket, flags.to_string()).await?;
        let mut session = Session::default();
        for channel in self.channels.clone() {
            Self::send(socket, channel.request(self.depth)).await?;
            let observation = StreamObservation::SubscriptionSent {
                request_id: channel.topic(),
                topics: vec![channel.topic()],
            };
            self.output.observe(observation, now_ns()).await?;
            session.asked.insert(channel);
        }
        session.until = Some(Instant::now() + ANSWER);
        Ok(session)
    }

    /// A message with a name: the answer to a request, or news of the server.
    async fn event(
        &mut self,
        message: &Value,
        session: &mut Session,
        socket: &mut WsConnection,
        local_ns: i64,
    ) -> Result<(), End> {
        let channel = || {
            Some(Channel {
                book: match message["channel"].as_str()? {
                    "book" => true,
                    "trades" => false,
                    _ => return None,
                },
                symbol: message["symbol"].as_str()?.to_owned(),
            })
        };
        match message["event"].as_str() {
            // Before a restart and around maintenance the server asks to
            // connect again.
            Some("info") => {
                let leaving = matches!(message["code"].as_i64(), Some(20051 | 20060 | 20061));
                if leaving || message["platform"]["status"] == 0 {
                    return Err(End::Lost(LOOP_ENDED));
                }
            }
            Some("subscribed") => {
                let found = channel().filter(|channel| session.asked.remove(channel));
                let (Some(channel), Some(id)) = (found, message["chanId"].as_i64()) else {
                    let observation = StreamObservation::UncorrelatedSubscriptionResponse;
                    self.output.observe(observation, local_ns).await?;
                    return Ok(());
                };
                session.repairing.remove(&channel);
                let observation = StreamObservation::SubscriptionResponse {
                    request_id: channel.topic(),
                    topics: vec![channel.topic()],
                    success: true,
                };
                self.output.observe(observation, local_ns).await?;
                if channel.book {
                    session.books.insert(id, Book::default());
                }
                session.channels.insert(id, channel);
            }
            Some("unsubscribed") => {
                let dropped = message["chanId"].as_i64();
                if let Some(channel) = dropped.and_then(|id| session.again.remove(&id)) {
                    Self::send(socket, channel.request(self.depth)).await?;
                    session.repairing.insert(channel.clone());
                    session.asked.insert(channel);
                    session.until = Some(Instant::now() + ANSWER);
                }
            }
            Some("error") => {
                let reason = message["msg"].as_str().unwrap_or("no reason given");
                let refused = format!("a subscription is refused: {reason}");
                warn!("bitfinex: {refused}");
                let Some(channel) = channel().filter(|channel| session.asked.remove(channel))
                else {
                    // A refused unsubscribe would leave a book without updates.
                    return Err(End::Lost(LOOP_ENDED));
                };
                let observation = StreamObservation::SubscriptionResponse {
                    request_id: channel.topic(),
                    topics: vec![channel.topic()],
                    success: false,
                };
                self.output.observe(observation, local_ns).await?;
                if session.repairing.contains(&channel) {
                    return Err(End::Lost(LOOP_ENDED));
                }
                if !self.output.observed() {
                    return Err(End::Refused(refused));
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// A list: `[channel, payload.., sequence, time]`.
    async fn data(
        &mut self,
        row: &[Value],
        session: &mut Session,
        socket: &mut WsConnection,
        local_ns: i64,
    ) -> Result<(), End> {
        let [id, middle @ .., sequence, time] = row else {
            return Ok(());
        };
        let (Some(id), Some(sequence), Some(first)) =
            (id.as_i64(), sequence.as_u64(), middle.first())
        else {
            self.output
                .observe(StreamObservation::MalformedText, local_ns)
                .await?;
            return Ok(());
        };
        // Numbers count every message of the connection: a jump says that
        // something is lost, without saying of which channel.
        let expected = session.sequence.map(|last| last.saturating_add(1));
        session.sequence = Some(sequence);
        if expected.is_some_and(|expected| expected != sequence) {
            for channel in session.channels.values().filter(|channel| channel.book) {
                let gap = MarketDataEvent::Gap {
                    exchange: NAME.into(),
                    symbol: channel.symbol.clone(),
                    expected,
                    got: Some(sequence),
                };
                self.output.send(gap).await?;
            }
            warn!("bitfinex: messages are missing, connecting again");
            return Err(End::Lost(LOOP_ENDED));
        }
        let Some(channel) = session.channels.get(&id) else {
            return Ok(());
        };
        let time_ms = time.as_i64().unwrap_or_default();
        if !channel.book {
            // `te` is a new trade. `tu` tells the same one again, and the first
            // list is the trades of the past.
            if first == "te" {
                let symbol = channel.symbol.clone();
                let trade = middle
                    .get(1)
                    .and_then(|row| parse_trade(&symbol, row, local_ns));
                match trade {
                    Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                    None => {
                        warn!("bitfinex: unreadable trade of {symbol}");
                        let observation = StreamObservation::TradeParseRejected {
                            topic: channel.topic(),
                        };
                        self.output.observe(observation, local_ns).await?;
                    }
                }
            }
            return Ok(());
        }
        let symbol = channel.symbol.clone();
        let Some(book) = session.books.get_mut(&id) else {
            return Ok(());
        };
        if first == "hb" {
            return Ok(());
        }
        let broken = if first == "cs" {
            let theirs = middle.get(1).and_then(Value::as_i64);
            book.last.is_some() && theirs != Some(i64::from(book.checksum()))
        } else {
            match parse_levels(first) {
                Some((snapshot, levels)) => {
                    if snapshot {
                        *book = Book::default();
                    }
                    for &(price, count, amount) in &levels {
                        book.apply(price, count, amount);
                    }
                    // An update ahead of the snapshot has nothing to change.
                    if snapshot || book.last.is_some() {
                        let update =
                            book_update(&symbol, snapshot, &levels, book.last, sequence, time_ms);
                        book.last = Some(sequence);
                        let update = BookUpdate {
                            ts_local_ns: local_ns,
                            ..update
                        };
                        self.output.send(MarketDataEvent::Book(update)).await?;
                    }
                    false
                }
                None => true,
            }
        };
        if broken {
            warn!("bitfinex: the order book of {symbol} is wrong, asking for it again");
            let gap = MarketDataEvent::Gap {
                exchange: NAME.into(),
                symbol,
                expected: None,
                got: None,
            };
            self.output.send(gap).await?;
            session.books.remove(&id);
            if let Some(channel) = session.channels.remove(&id) {
                session.again.insert(id, channel);
                let request = json!({"event": "unsubscribe", "chanId": id});
                Self::send(socket, request.to_string()).await?;
            }
        }
        Ok(())
    }
}

/// The channels of a subscription.
fn channels(testnet: bool, subscription: &MarketDataSubscription) -> Vec<Channel> {
    let mut channels = Vec::new();
    for symbol in &subscription.symbols {
        let symbol = native(testnet, symbol);
        for (wanted, book) in [(subscription.trades, false), (subscription.book, true)] {
            let channel = Channel {
                book,
                symbol: symbol.clone(),
            };
            if wanted && !channels.contains(&channel) {
                channels.push(channel);
            }
        }
    }
    channels
}

/// The Bitfinex name of an instrument: `BTC/USDT` is `tBTCUST` and
/// `BTC/USDT:USDT` is `tBTCF0:USTF0`. A name without a slash is taken as is.
fn native(testnet: bool, symbol: &str) -> String {
    let symbol = symbol.trim();
    let (pair, contract) = match symbol.split_once(':') {
        Some((pair, _)) if pair.contains('/') => (pair, true),
        _ => (symbol, false),
    };
    let Some((base, quote)) = pair.split_once('/') else {
        return symbol.to_owned();
    };
    let code = |name: &str| {
        let name = name.to_ascii_uppercase();
        let code = match name.as_str() {
            "USDT" => "UST",
            "USDC" => "UDC",
            "DASH" => "DSH",
            "IOTA" => "IOT",
            other => other,
        };
        // Paper trading has its own currencies.
        let prefix = if testnet { TEST_PREFIX } else { "" };
        match (testnet, code) {
            (true, "UST") => format!("{prefix}USDT"),
            _ => format!("{prefix}{code}"),
        }
    };
    let (base, quote) = (code(base), code(quote));
    if contract {
        format!("t{base}F0:{quote}F0")
    } else if base.len() == 3 && quote.len() == 3 {
        format!("t{base}{quote}")
    } else {
        format!("t{base}:{quote}")
    }
}

/// The depth next to the one asked for, not below it.
fn selected_depth(requested: Option<u32>) -> u32 {
    let wanted = requested.unwrap_or(DEFAULT_DEPTH);
    DEPTHS
        .into_iter()
        .find(|depth| *depth >= wanted)
        .unwrap_or(DEPTHS[DEPTHS.len() - 1])
}

/// `[id, time, amount, price]`, a negative amount being a sale.
fn parse_trade(symbol: &str, row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let amount = row[2].as_f64().filter(|amount| *amount != 0.0)?;
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        trade_id: row[0].as_i64()?.to_string(),
        price: row[3].as_f64().filter(|price| *price > 0.0)?,
        quantity: amount.abs(),
        taker_side: if amount > 0.0 {
            TakerSide::Buy
        } else {
            TakerSide::Sell
        },
        ts_exchange_ms: row[1].as_i64()?,
        ts_local_ns: local_ns,
    })
}

/// A whole book, or one `[price, count, amount]` level of it.
#[allow(clippy::type_complexity)]
fn parse_levels(value: &Value) -> Option<(bool, Vec<(f64, i64, f64)>)> {
    let level = |row: &Value| Some((row[0].as_f64()?, row[1].as_i64()?, row[2].as_f64()?));
    let list = value.as_array()?;
    let snapshot = list.first().is_none_or(Value::is_array);
    let levels = if snapshot {
        list.iter().map(level).collect::<Option<Vec<_>>>()?
    } else {
        vec![level(value)?]
    };
    Some((snapshot, levels))
}

fn book_update(
    symbol: &str,
    snapshot: bool,
    levels: &[(f64, i64, f64)],
    previous: Option<u64>,
    sequence: u64,
    time_ms: i64,
) -> BookUpdate {
    let side = |asks: bool| {
        levels
            .iter()
            .filter(|level| (level.2 < 0.0) == asks)
            .map(|&(price, count, amount)| {
                let quantity = if count == 0 { 0.0 } else { amount.abs() };
                OrderbookLevel::new(price, quantity)
            })
            .collect()
    };
    BookUpdate {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        kind: if snapshot {
            BookUpdateKind::Snapshot
        } else {
            BookUpdateKind::Delta
        },
        bids: side(false),
        asks: side(true),
        first_seq: Some(sequence),
        last_seq: Some(sequence),
        prev_seq: previous.filter(|_| !snapshot),
        ts_exchange_ms: time_ms,
        ts_local_ns: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_written_as_javascript_does() {
        assert_eq!(js_number(61234.0), "61234");
        assert_eq!(js_number(-0.5), "-0.5");
        assert_eq!(js_number(0.000001), "0.000001");
        assert_eq!(js_number(0.00000015), "1.5e-7");
        assert_eq!(js_number(-1e-7), "-1e-7");
    }

    #[test]
    fn the_checksum_is_the_crc_of_the_levels_in_turns() {
        // The reference value of CRC-32 for these digits.
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        let mut book = Book::default();
        book.apply(10.0, 1, 1.0);
        book.apply(9.0, 1, 2.0);
        book.apply(11.0, 1, -3.0);
        assert_eq!(book.checksum(), crc32(b"10:1:11:-3:9:2") as i32);
        book.apply(10.0, 0, 1.0);
        assert_eq!(book.checksum(), crc32(b"9:2:11:-3") as i32);
    }

    #[test]
    fn symbols_get_the_names_of_bitfinex() {
        assert_eq!(native(false, "BTC/USDT"), "tBTCUST");
        assert_eq!(native(false, "BTC/USDT:USDT"), "tBTCF0:USTF0");
        assert_eq!(native(false, "DOGE/USD"), "tDOGE:USD");
        assert_eq!(native(false, "BTC/USDC"), "tBTCUDC");
        assert_eq!(native(false, "tBTCF0:USTF0"), "tBTCF0:USTF0");
        assert_eq!(native(true, "BTC/USDT:USDT"), "tTESTBTCF0:TESTUSDTF0");
    }
}
