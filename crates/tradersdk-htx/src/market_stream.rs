//! Public trades and order books as they happen.
//!
//! HTX has no single stream: spot books come from one address and spot trades
//! from another, and contracts margined in USDT and in the coin have their own.
//! Each address a subscription needs gets a connection of its own.

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, Instrument, OrderSide};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Packing, WsConfig, WsConnection};

use crate::config::{INVERSE_WS, LINEAR_WS, NAME, SPOT_FEED_WS, SPOT_WS};
use crate::orders::{pong, Venue};
use crate::trader::HtxTrader;
use crate::wire::TradeRow;

/// HTX pings every 5 to 20 seconds, so a longer silence is a dead connection.
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription or for a snapshot.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Most updates kept while a spot snapshot is on its way.
const BUFFERED: usize = 5_000;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of HTX.
///
/// Symbols are unified (`BTC/USDT`, `BTC/USDT:USDT`) or those of HTX
/// (`btcusdt`, `BTC-USDT`), and events carry the latter. Sizes are in the base
/// coin, and in US dollars on coin margined contracts.
///
/// The book is the best 150 levels on spot, and the best 20 or 150 on
/// contracts. The stream connects again by itself, and gets a new order book
/// when updates are missing. It ends when the reader has gone, and when HTX
/// refuses a subscription: the reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
///
/// HTX has no test network: subscribing with `testnet` fails.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    config: ExchangeConfig,
    /// The address of the main stream.
    main: String,
    ws_url: Option<String>,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        Self::with_config(ExchangeConfig::new(market_type).testnet(testnet))
    }

    /// The stream with these settings. Credentials are not needed. A clone of
    /// the config of a trader shares its list of instruments.
    pub fn with_config(config: ExchangeConfig) -> Self {
        let main = match config.market_type {
            MarketType::Spot => SPOT_WS,
            MarketType::Swap => LINEAR_WS,
        };
        Self {
            main: config.ws_url(main),
            config,
            ws_url: None,
            silence: SILENCE,
        }
    }

    /// Connect to this address for everything.
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = Some(url.into());
        self
    }

    /// Read the instruments from another host, for example
    /// `http://127.0.0.1:8080`.
    pub fn with_rest_url(mut self, url: impl Into<String>) -> Self {
        self.config = self.config.http_host(url);
        self
    }

    /// The address of the main stream of this market.
    pub fn get_ws_url(&self) -> &str {
        self.ws_url.as_deref().unwrap_or(&self.main)
    }

    /// Opt-in ordered channel with what happens to the connections.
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
        let handle = self.spawn(&subscription, output).await?;
        Ok((rx, handle))
    }

    /// Sizes of contracts come from the instrument list, and an unknown symbol
    /// is an error here rather than a silent stream.
    async fn lines(
        &self,
        subscription: &MarketDataSubscription,
    ) -> Result<BTreeMap<Line, Vec<Arc<Instrument>>>> {
        let trader = HtxTrader::with_config(self.config.clone())?;
        let mut lines: BTreeMap<Line, Vec<Arc<Instrument>>> = BTreeMap::new();
        for symbol in &subscription.symbols {
            let found = trader.instrument(symbol).await?;
            let needed = match Venue::of(&found) {
                Venue::Spot => [
                    subscription.book.then_some(Line::SpotBook),
                    subscription.trades.then_some(Line::SpotTrades),
                ],
                Venue::Linear => [Some(Line::Linear), None],
                Venue::Inverse => [Some(Line::Inverse), None],
            };
            for line in needed.into_iter().flatten() {
                lines.entry(line).or_default().push(found.clone());
            }
        }
        Ok(lines)
    }

    async fn spawn(
        &self,
        subscription: &MarketDataSubscription,
        output: Output,
    ) -> Result<JoinHandle<()>> {
        let levels = match subscription.book_depth {
            Some(depth) if depth <= 20 => 20,
            _ => 150,
        };
        let mut streams = Vec::new();
        for (line, instruments) in self.lines(subscription).await? {
            let url = match &self.ws_url {
                Some(url) => url.clone(),
                None => self.config.ws_url(line.url()),
            };
            streams.push(Stream {
                line,
                url,
                silence: self.silence,
                instruments: instruments
                    .into_iter()
                    .map(|found| (found.native.clone(), found))
                    .collect(),
                trades: subscription.trades && line != Line::SpotBook,
                book: subscription.book && line != Line::SpotTrades,
                levels,
                output: output.clone(),
            });
        }
        Ok(tokio::spawn(async move {
            tokio::select! {
                () = output.closed() => {}
                () = run(streams) => {}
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
        self.config.market_type
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let handle = self.spawn(&subscription, Output::Plain(tx)).await?;
        Ok((rx, handle))
    }
}

/// One address of HTX.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Line {
    SpotBook,
    SpotTrades,
    Linear,
    Inverse,
}

impl Line {
    fn url(self) -> &'static str {
        match self {
            Self::SpotBook => SPOT_FEED_WS,
            Self::SpotTrades => SPOT_WS,
            Self::Linear => LINEAR_WS,
            Self::Inverse => INVERSE_WS,
        }
    }

    fn venue(self) -> Venue {
        match self {
            Self::SpotBook | Self::SpotTrades => Venue::Spot,
            Self::Linear => Venue::Linear,
            Self::Inverse => Venue::Inverse,
        }
    }
}

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// HTX does not accept a subscription.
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

/// Where the book of one instrument is.
enum Book {
    /// Contracts: the next snapshot starts it. After a gap it has to come by
    /// a moment.
    Awaited(Option<Instant>),
    /// Spot: updates are kept until the asked snapshot says where they start.
    Asked { kept: Vec<SpotTick>, until: Instant },
    /// Every update up to this number has been passed on.
    Live(u64),
}

/// Bids and asks as HTX writes them.
type Sides<'a> = (&'a [(Decimal, Decimal)], &'a [(Decimal, Decimal)]);

#[derive(Deserialize)]
struct SpotTick {
    #[serde(rename = "seqNum")]
    seq: u64,
    #[serde(rename = "prevSeqNum")]
    prev: u64,
    #[serde(default)]
    bids: Vec<(Decimal, Decimal)>,
    #[serde(default)]
    asks: Vec<(Decimal, Decimal)>,
}

#[derive(Deserialize)]
struct SpotSnapshot {
    #[serde(rename = "seqNum")]
    seq: u64,
    bids: Vec<(Decimal, Decimal)>,
    asks: Vec<(Decimal, Decimal)>,
}

#[derive(Deserialize)]
struct ContractTick {
    event: String,
    version: u64,
    #[serde(default)]
    bids: Vec<(Decimal, Decimal)>,
    #[serde(default)]
    asks: Vec<(Decimal, Decimal)>,
}

struct Stream {
    line: Line,
    url: String,
    silence: Duration,
    /// By the name HTX gives them.
    instruments: HashMap<String, Arc<Instrument>>,
    trades: bool,
    book: bool,
    levels: u32,
    output: Output,
}

/// What one connection has asked for and knows.
struct Session {
    /// Topics without an answer yet, by request id.
    unanswered: HashMap<String, String>,
    until: Instant,
    books: HashMap<String, Book>,
    requests: usize,
}

/// The lines of one subscription live and die together. A reader drops every
/// book at `Reconnected`, so after a break on any line all books start anew.
async fn run(mut streams: Vec<Stream>) {
    let mut pauses = Backoff::default();
    let mut connected_before = false;
    loop {
        let started = Instant::now();
        let Err(end) = attempt(&mut streams, &mut connected_before).await;
        match end {
            End::Gone => return,
            End::Refused(reason) => {
                tracing::error!("htx: the market stream ends, {reason}");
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

/// Connect every line and read until one of the connections is over.
async fn attempt(streams: &mut [Stream], connected_before: &mut bool) -> Result<Infallible, End> {
    let mut sockets = Vec::new();
    for stream in streams.iter_mut() {
        sockets.push(stream.connect().await?);
    }
    // Ahead of everything the new connections bring.
    if std::mem::replace(connected_before, true) {
        let event = MarketDataEvent::Reconnected {
            exchange: NAME.into(),
            ts_local_ns: now_ns(),
        };
        streams[0].output.send(event).await?;
    }
    let mut sockets = sockets.into_iter();
    // Spot has a line of books and one of trades, contracts one line for
    // those settled in USDT and one for those settled in coin.
    let end = match (streams, sockets.next(), sockets.next()) {
        ([only], Some(socket), None) => {
            let end = only.follow(socket).await;
            if let Err(End::Lost(reason)) = end {
                only.disconnected(reason).await?;
            }
            end
        }
        ([first, second], Some(one), Some(two)) => {
            let end = tokio::select! {
                end = first.follow(one) => end,
                end = second.follow(two) => end,
            };
            if let Err(End::Lost(reason)) = end {
                first.disconnected(reason).await?;
                second.disconnected(reason).await?;
            }
            end
        }
        _ => return Err(End::Refused("nothing to subscribe to".into())),
    };
    end
}

impl Stream {
    async fn connect(&mut self) -> Result<WsConnection, End> {
        self.output.begin_attempt();
        self.output
            .observe(StreamObservation::ConnectAttempt, now_ns())
            .await?;
        let config = WsConfig::new(NAME, &self.url)
            .packed(Packing::Gzip)
            .idle_timeout(self.silence);
        match WsConnection::connect(config).await {
            Ok(socket) => {
                self.output
                    .observe(StreamObservation::Connected, now_ns())
                    .await?;
                Ok(socket)
            }
            Err(error) => {
                warn!("htx: no market stream: {error}");
                self.output
                    .observe(StreamObservation::ConnectFailed, now_ns())
                    .await?;
                Err(End::Lost(LOOP_ENDED))
            }
        }
    }

    async fn disconnected(&mut self, reason: &str) -> Result<(), Gone> {
        let reason = reason.to_owned();
        self.output
            .observe(StreamObservation::Disconnected { reason }, now_ns())
            .await
    }

    fn book_topic(&self, native: &str) -> String {
        match self.line.venue() {
            Venue::Spot => format!("market.{native}.mbp.150"),
            Venue::Linear | Venue::Inverse => {
                format!("market.{native}.depth.size_{}.high_freq", self.levels)
            }
        }
    }

    /// Subscribe to `topic`, or ask HTX to stop with `action` `unsub`.
    fn request(&self, action: &str, topic: &str, id: &str) -> String {
        let mut request = json!({ action: topic, "id": id });
        if self.line.venue() != Venue::Spot && topic.ends_with(".high_freq") {
            request["data_type"] = json!("incremental");
        }
        request.to_string()
    }

    async fn follow(&mut self, mut socket: WsConnection) -> Result<Infallible, End> {
        let mut session = Session {
            unanswered: HashMap::new(),
            until: Instant::now() + ANSWER,
            books: HashMap::new(),
            requests: 0,
        };
        let mut topics = Vec::new();
        for native in self.instruments.keys() {
            if self.trades {
                topics.push(format!("market.{native}.trade.detail"));
            }
            if self.book {
                topics.push(self.book_topic(native));
                session.books.insert(native.clone(), Book::Awaited(None));
            }
        }
        for topic in topics {
            session.requests += 1;
            let id = format!("sub-{}", session.requests);
            let sent = socket.send(self.request("sub", &topic, &id)).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            session.unanswered.insert(id.clone(), topic.clone());
            let observation = StreamObservation::SubscriptionSent {
                request_id: id,
                topics: vec![topic],
            };
            self.output.observe(observation, now_ns()).await?;
        }
        loop {
            let frame = match session.unanswered.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(session.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("htx: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("htx: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(mut message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            if let Some(reply) = pong(self.line.venue(), &message) {
                let sent = socket.send(reply).await;
                sent.map_err(|_| End::Lost(LOOP_ENDED))?;
            } else if message["rep"].is_string() {
                self.snapshot(&mut socket, &mut message, &mut session, local_ns)
                    .await?;
            } else if message["ch"].is_string() {
                self.data(&mut socket, &mut message, &mut session, local_ns)
                    .await?;
            } else if message["status"].is_string() {
                self.answered(&mut socket, &message, &mut session, local_ns)
                    .await?;
            }
            self.ask_again(&mut socket, &mut session).await?;
        }
    }

    /// Ask for the snapshot of a spot book.
    async fn ask_snapshot(
        &self,
        socket: &mut WsConnection,
        session: &mut Session,
        native: &str,
        kept: Vec<SpotTick>,
    ) -> Result<(), End> {
        session.requests += 1;
        let id = format!("book-{}", session.requests);
        let request = json!({ "req": self.book_topic(native), "id": id });
        let sent = socket.send(request.to_string()).await;
        sent.map_err(|_| End::Lost(LOOP_ENDED))?;
        let until = Instant::now() + ANSWER;
        let book = Book::Asked { kept, until };
        session.books.insert(native.to_owned(), book);
        Ok(())
    }

    /// Snapshots that did not come are asked for once more on spot. Contracts
    /// send them only at the start of a subscription, so they connect again.
    async fn ask_again(&self, socket: &mut WsConnection, session: &mut Session) -> Result<(), End> {
        let now = Instant::now();
        let overdue = |book: &Book| matches!(book, Book::Awaited(Some(until)) if *until <= now);
        if session.books.values().any(overdue) {
            warn!("htx: no order book after a gap, connecting again");
            return Err(End::Lost(LOOP_ENDED));
        }
        let late: Vec<String> = session
            .books
            .iter()
            .filter(|(_, book)| matches!(book, Book::Asked { until, .. } if *until <= now))
            .map(|(native, _)| native.clone())
            .collect();
        for native in late {
            let Some(Book::Asked { kept, .. }) = session.books.remove(&native) else {
                continue;
            };
            warn!("htx: no order book of {native}, asking again");
            self.ask_snapshot(socket, session, &native, kept).await?;
        }
        Ok(())
    }

    async fn answered(
        &mut self,
        socket: &mut WsConnection,
        message: &Value,
        session: &mut Session,
        local_ns: i64,
    ) -> Result<(), End> {
        let id = message["id"].as_str().unwrap_or_default();
        let success = message["status"] == "ok";
        let observation = match session.unanswered.remove(id) {
            Some(topic) => {
                // The snapshot is asked for once updates are on their way.
                if success && self.line == Line::SpotBook {
                    let native = topic.split('.').nth(1).unwrap_or_default();
                    self.ask_snapshot(socket, session, native, Vec::new())
                        .await?;
                }
                StreamObservation::SubscriptionResponse {
                    request_id: id.to_owned(),
                    topics: vec![topic],
                    success,
                }
            }
            None => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        if success {
            return Ok(());
        }
        let reason = message["err-msg"].as_str().unwrap_or("no reason given");
        let refused = format!("a request is refused: {reason}");
        warn!("htx: {refused}");
        // A snapshot that is refused, for example as one too many, is asked
        // for again when its time is up.
        if id.starts_with("sub-") && !self.output.observed() {
            return Err(End::Refused(refused));
        }
        // Without it the book would stay silent after a gap.
        if id.starts_with("again-") {
            return Err(End::Lost(LOOP_ENDED));
        }
        Ok(())
    }

    async fn data(
        &mut self,
        socket: &mut WsConnection,
        message: &mut Value,
        session: &mut Session,
        local_ns: i64,
    ) -> Result<(), End> {
        let topic = message["ch"].as_str().unwrap_or_default().to_owned();
        let native = topic.split('.').nth(1).unwrap_or_default();
        let Some(instrument) = self.instruments.get(native).cloned() else {
            return Ok(());
        };
        if topic.ends_with(".trade.detail") {
            self.trades(&instrument, &topic, message, local_ns).await?;
            return Ok(());
        }
        let ts_ms = message["ts"].as_i64().unwrap_or(0);
        let tick = message["tick"].take();
        if self.line == Line::SpotBook {
            match serde_json::from_value(tick) {
                Ok(tick) => {
                    self.spot_update(socket, &instrument, tick, ts_ms, session, local_ns)
                        .await
                }
                Err(error) => {
                    warn!("htx: unreadable order book in {topic}: {error}");
                    Ok(())
                }
            }
        } else {
            match serde_json::from_value(tick) {
                Ok(tick) => {
                    self.contract_update(socket, &instrument, tick, ts_ms, session, local_ns)
                        .await
                }
                Err(error) => {
                    warn!("htx: unreadable order book in {topic}: {error}");
                    Ok(())
                }
            }
        }
    }

    async fn trades(
        &mut self,
        instrument: &Instrument,
        topic: &str,
        message: &mut Value,
        local_ns: i64,
    ) -> Result<(), Gone> {
        let rejected = || StreamObservation::TradeParseRejected {
            topic: topic.to_owned(),
        };
        let Value::Array(rows) = message["tick"]["data"].take() else {
            return self.output.observe(rejected(), local_ns).await;
        };
        for row in rows {
            let row = serde_json::from_value::<TradeRow>(row).ok();
            if row.as_ref().is_some_and(TradeRow::has_no_side) {
                continue;
            }
            let trade = row
                .and_then(|row| row.trade(instrument).ok())
                .and_then(|trade| {
                    Some(PublicTrade {
                        exchange: NAME.into(),
                        symbol: instrument.native.clone(),
                        trade_id: trade.id.unwrap_or_default(),
                        price: trade.price.to_f64()?,
                        quantity: trade.quantity.to_f64()?,
                        taker_side: match trade.side {
                            OrderSide::Buy => TakerSide::Buy,
                            OrderSide::Sell => TakerSide::Sell,
                        },
                        ts_exchange_ms: trade.ts_us / 1_000,
                        ts_local_ns: local_ns,
                    })
                });
            match trade {
                Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                None => {
                    warn!("htx: unreadable trade in {topic}");
                    self.output.observe(rejected(), local_ns).await?;
                }
            }
        }
        Ok(())
    }

    fn levels_of(
        &self,
        instrument: &Instrument,
        levels: &[(Decimal, Decimal)],
    ) -> Vec<OrderbookLevel> {
        levels
            .iter()
            .filter_map(|(price, amount)| {
                let quantity = crate::wire::size(instrument, *amount);
                Some(OrderbookLevel::new(price.to_f64()?, quantity.to_f64()?))
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn update(
        &self,
        instrument: &Instrument,
        kind: BookUpdateKind,
        (bids, asks): Sides<'_>,
        seq: u64,
        prev_seq: Option<u64>,
        ts_ms: i64,
        local_ns: i64,
    ) -> MarketDataEvent {
        MarketDataEvent::Book(BookUpdate {
            exchange: NAME.into(),
            symbol: instrument.native.clone(),
            kind,
            bids: self.levels_of(instrument, bids),
            asks: self.levels_of(instrument, asks),
            first_seq: Some(seq),
            last_seq: Some(seq),
            prev_seq,
            ts_exchange_ms: ts_ms,
            ts_local_ns: local_ns,
        })
    }

    async fn gap(&mut self, instrument: &Instrument, expected: u64, got: u64) -> Result<(), Gone> {
        self.output
            .send(MarketDataEvent::Gap {
                exchange: NAME.into(),
                symbol: instrument.native.clone(),
                expected: Some(expected),
                got: Some(got),
            })
            .await
    }

    async fn spot_update(
        &mut self,
        socket: &mut WsConnection,
        instrument: &Instrument,
        tick: SpotTick,
        ts_ms: i64,
        session: &mut Session,
        local_ns: i64,
    ) -> Result<(), End> {
        let native = &instrument.native;
        match session.books.get_mut(native) {
            Some(Book::Asked { kept, .. }) => {
                if kept.len() >= BUFFERED {
                    kept.remove(0);
                }
                kept.push(tick);
            }
            Some(Book::Live(last)) => {
                let last = *last;
                if tick.prev == last {
                    session.books.insert(native.clone(), Book::Live(tick.seq));
                    let sides = (&tick.bids[..], &tick.asks[..]);
                    let kind = BookUpdateKind::Delta;
                    let event = self.update(
                        instrument,
                        kind,
                        sides,
                        tick.seq,
                        Some(last),
                        ts_ms,
                        local_ns,
                    );
                    self.output.send(event).await?;
                } else if tick.seq > last {
                    self.gap(instrument, last, tick.prev).await?;
                    self.ask_snapshot(socket, session, native, vec![tick])
                        .await?;
                }
            }
            // Before the answer to the subscription there is nothing to keep:
            // the snapshot is asked for after it.
            _ => {}
        }
        Ok(())
    }

    /// The answer with the snapshot of a spot book.
    async fn snapshot(
        &mut self,
        socket: &mut WsConnection,
        message: &mut Value,
        session: &mut Session,
        local_ns: i64,
    ) -> Result<(), End> {
        let topic = message["rep"].as_str().unwrap_or_default().to_owned();
        let native = topic.split('.').nth(1).unwrap_or_default();
        let Some(instrument) = self.instruments.get(native).cloned() else {
            return Ok(());
        };
        let ts_ms = message["ts"].as_i64().unwrap_or(0);
        let Ok(snapshot) = serde_json::from_value::<SpotSnapshot>(message["data"].take()) else {
            warn!("htx: unreadable order book in {topic}");
            return Ok(());
        };
        // An answer that nothing waits for would take the book back in time.
        let Some(Book::Asked { kept, .. }) = session.books.get_mut(native) else {
            return Ok(());
        };
        let mut kept = std::mem::take(kept);
        kept.retain(|tick| tick.seq > snapshot.seq);
        // The updates that follow must start where the snapshot ends.
        if kept.first().is_some_and(|tick| tick.prev != snapshot.seq) {
            return self.ask_snapshot(socket, session, native, kept).await;
        }
        let sides = (&snapshot.bids[..], &snapshot.asks[..]);
        let kind = BookUpdateKind::Snapshot;
        let event = self.update(
            &instrument,
            kind,
            sides,
            snapshot.seq,
            None,
            ts_ms,
            local_ns,
        );
        self.output.send(event).await?;
        session
            .books
            .insert(native.to_owned(), Book::Live(snapshot.seq));
        for tick in kept {
            self.spot_update(socket, &instrument, tick, ts_ms, session, local_ns)
                .await?;
        }
        Ok(())
    }

    async fn contract_update(
        &mut self,
        socket: &mut WsConnection,
        instrument: &Instrument,
        tick: ContractTick,
        ts_ms: i64,
        session: &mut Session,
        local_ns: i64,
    ) -> Result<(), End> {
        let native = &instrument.native;
        let Some(state) = session.books.get(native) else {
            return Ok(());
        };
        let (kind, prev) = match (tick.event.as_str(), state) {
            ("snapshot", _) => (BookUpdateKind::Snapshot, None),
            (_, Book::Live(last)) => {
                let last = *last;
                if tick.version <= last {
                    return Ok(());
                }
                if tick.version != last + 1 {
                    self.gap(instrument, last + 1, tick.version).await?;
                    let awaited = Book::Awaited(Some(Instant::now() + ANSWER));
                    session.books.insert(native.clone(), awaited);
                    // A new subscription starts with a snapshot.
                    let topic = self.book_topic(native);
                    for action in ["unsub", "sub"] {
                        session.requests += 1;
                        let id = format!("again-{}", session.requests);
                        let sent = socket.send(self.request(action, &topic, &id)).await;
                        sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                    }
                    return Ok(());
                }
                (BookUpdateKind::Delta, None)
            }
            // An update ahead of the snapshot has nothing to change.
            _ => return Ok(()),
        };
        session
            .books
            .insert(native.clone(), Book::Live(tick.version));
        let sides = (&tick.bids[..], &tick.asks[..]);
        let event = self.update(instrument, kind, sides, tick.version, prev, ts_ms, local_ns);
        self.output.send(event).await?;
        Ok(())
    }
}
