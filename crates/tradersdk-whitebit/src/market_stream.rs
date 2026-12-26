//! Public order books and trades.
//!
//! An order book push names the update before it, so a lost one is seen. The
//! exchange expects the client to cut the book to the depth it asked for, so a
//! level that falls below the depth is reported as removed.

use std::collections::{BTreeSet, HashMap};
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

use crate::config::{NAME, WS_URL};
use crate::orders::ping;
use crate::wire::PERP;

/// The server closes a connection that was silent for 60 seconds.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long the answer to a subscription may take.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long ends the growth of the pauses.
const STABLE: Duration = Duration::from_secs(60);

const READER: Duration = Duration::from_secs(5);

const DEPTHS: [u32; 7] = [1, 5, 10, 20, 30, 50, 100];
const DEFAULT_DEPTH: u32 = 50;

const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Order books and public trades of one market type.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(market_type: MarketType) -> Self {
        Self {
            market_type,
            url: WS_URL.to_owned(),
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
        let stream = Self::new(config.market_type);
        if config.ws_host.is_none() {
            return Ok(stream);
        }
        let url = config.ws_url(stream.get_ws_url());
        Ok(stream.with_ws_url(url))
    }

    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    /// How long a connection may say nothing before it is opened again.
    pub fn with_silence(mut self, silence: Duration) -> Self {
        self.silence = silence;
        self
    }

    pub fn get_ws_url(&self) -> &str {
        &self.url
    }

    /// The stream with what happens to its connection and subscriptions.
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
        let mut markets: Vec<String> = subscription
            .symbols
            .iter()
            .map(|symbol| native(self.market_type, symbol))
            .collect();
        markets.sort();
        markets.dedup();
        let reader = output.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            markets,
            trades: subscription.trades,
            book: subscription.book,
            depth: selected_depth(subscription.book_depth),
            output,
            connected_before: false,
            last_trades: HashMap::new(),
            requests: 0,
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

struct Gone;

enum End {
    Gone,
    Lost(&'static str),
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

/// A subscription whose answer is awaited.
struct Sent {
    topics: Vec<String>,
    /// Sent again after a gap.
    again: bool,
}

struct Asked {
    waiting: HashMap<u64, Sent>,
    until: Instant,
}

/// The levels of one side inside the depth, as the bits of their prices,
/// which sort like the positive prices themselves.
type Prices = BTreeSet<u64>;

/// What is known of a book since its snapshot.
struct Held {
    update: u64,
    bids: Prices,
    asks: Prices,
}

fn keep(prices: &mut Prices, levels: &[OrderbookLevel]) {
    for level in levels {
        match level.quantity > 0.0 {
            true => prices.insert(level.price.to_bits()),
            false => prices.remove(&level.price.to_bits()),
        };
    }
}

impl Held {
    /// Take an update in and add the removal of what fell below the depth.
    fn apply(&mut self, book: &mut BookUpdate, depth: usize) {
        keep(&mut self.bids, &book.bids);
        keep(&mut self.asks, &book.asks);
        while self.bids.len() > depth {
            let Some(price) = self.bids.pop_first() else {
                break;
            };
            book.bids
                .push(OrderbookLevel::new(f64::from_bits(price), 0.0));
        }
        while self.asks.len() > depth {
            let Some(price) = self.asks.pop_last() else {
                break;
            };
            book.asks
                .push(OrderbookLevel::new(f64::from_bits(price), 0.0));
        }
    }
}

/// What lives as long as one connection.
#[derive(Default)]
struct Link {
    books: HashMap<String, Held>,
    /// Markets whose first push of trades, the past ones, has come.
    traded: BTreeSet<String>,
}

struct Stream {
    url: String,
    silence: Duration,
    markets: Vec<String>,
    trades: bool,
    book: bool,
    depth: u32,
    output: Output,
    connected_before: bool,
    /// The newest trade passed on, by market.
    last_trades: HashMap<String, u64>,
    requests: u64,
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
                    tracing::error!("whitebit: the market stream ends, {reason}");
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

    async fn attempt(&mut self) -> Result<Infallible, End> {
        self.output.begin_attempt();
        self.output
            .observe(StreamObservation::ConnectAttempt, now_ns())
            .await?;
        let config = WsConfig::new(NAME, &self.url)
            .ping(Ping::Text(PING_EVERY, ping))
            .idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("whitebit: no market stream: {error}");
                self.output
                    .observe(StreamObservation::ConnectFailed, now_ns())
                    .await?;
                return Err(End::Lost(LOOP_ENDED));
            }
        };
        self.output
            .observe(StreamObservation::Connected, now_ns())
            .await?;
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
        let mut asked = Asked {
            waiting: HashMap::new(),
            until: Instant::now() + ANSWER,
        };
        self.subscribe(&mut socket, &mut asked).await?;
        if self.connected_before {
            self.output
                .send(MarketDataEvent::Reconnected {
                    exchange: NAME.into(),
                    ts_local_ns: now_ns(),
                })
                .await?;
        }
        self.connected_before = true;
        let mut link = Link::default();
        loop {
            let frame = match asked.waiting.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("whitebit: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("whitebit: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            let params = &message["params"];
            match message["method"].as_str() {
                Some("trades_update") => self.trades(params, &mut link, local_ns).await?,
                Some("depth_update") => {
                    if let Some(market) = self.book(params, &mut link, local_ns).await? {
                        self.repair(&mut socket, &mut asked, &market).await?;
                    }
                }
                _ => self.answered(&message, &mut asked, local_ns).await?,
            }
        }
    }

    async fn request(
        &mut self,
        socket: &mut WsConnection,
        method: &str,
        params: Value,
    ) -> Result<u64, End> {
        self.requests += 1;
        let id = self.requests;
        let request = json!({ "id": id, "method": method, "params": params });
        let sent = socket.send(request.to_string()).await;
        sent.map_err(|_| End::Lost(SEND_FAILED))?;
        Ok(id)
    }

    async fn ask(
        &mut self,
        socket: &mut WsConnection,
        asked: &mut Asked,
        method: &str,
        params: Value,
        sent: Sent,
    ) -> Result<(), End> {
        let id = self.request(socket, method, params).await?;
        let observation = StreamObservation::SubscriptionSent {
            request_id: id.to_string(),
            topics: sent.topics.clone(),
        };
        asked.waiting.insert(id, sent);
        asked.until = Instant::now() + ANSWER;
        self.output.observe(observation, now_ns()).await?;
        Ok(())
    }

    async fn ask_book(
        &mut self,
        socket: &mut WsConnection,
        asked: &mut Asked,
        market: &str,
        again: bool,
    ) -> Result<(), End> {
        // The last value adds the market to those already followed.
        let params = json!([market, self.depth, "0", true]);
        let sent = Sent {
            topics: vec![format!("depth.{market}")],
            again,
        };
        self.ask(socket, asked, "depth_subscribe", params, sent)
            .await
    }

    async fn subscribe(&mut self, socket: &mut WsConnection, asked: &mut Asked) -> Result<(), End> {
        let markets = self.markets.clone();
        // One request: each one replaces the list of the one before.
        if self.trades && !markets.is_empty() {
            let sent = Sent {
                topics: markets
                    .iter()
                    .map(|market| format!("trades.{market}"))
                    .collect(),
                again: false,
            };
            self.ask(socket, asked, "trades_subscribe", json!(markets), sent)
                .await?;
        }
        if self.book {
            for market in &markets {
                self.ask_book(socket, asked, market, false).await?;
            }
        }
        Ok(())
    }

    async fn repair(
        &mut self,
        socket: &mut WsConnection,
        asked: &mut Asked,
        market: &str,
    ) -> Result<(), End> {
        self.request(socket, "depth_unsubscribe", json!([market]))
            .await?;
        self.ask_book(socket, asked, market, true).await
    }

    async fn answered(
        &mut self,
        message: &Value,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let error = &message["error"];
        // Pings and unsubscriptions are not waited for.
        let Some(sent) = message["id"]
            .as_u64()
            .and_then(|id| asked.waiting.remove(&id))
        else {
            return Ok(());
        };
        let success = error.is_null();
        let observation = StreamObservation::SubscriptionResponse {
            request_id: message["id"].to_string(),
            topics: sent.topics,
            success,
        };
        self.output.observe(observation, local_ns).await?;
        if success {
            return Ok(());
        }
        let reason = error["message"].as_str().unwrap_or("no reason given");
        let refused = format!("a subscription is refused: {reason}");
        warn!("whitebit: {refused}");
        match (sent.again, self.output.observed()) {
            (true, _) => Err(End::Lost(LOOP_ENDED)),
            (false, true) => Ok(()),
            (false, false) => Err(End::Refused(refused)),
        }
    }

    async fn trades(&mut self, params: &Value, link: &mut Link, local_ns: i64) -> Result<(), Gone> {
        let (Some(market), Some(rows)) = (params[0].as_str(), params[1].as_array()) else {
            warn!("whitebit: unreadable trades");
            return Ok(());
        };
        let topic = format!("trades.{market}");
        let mut trades = Vec::with_capacity(rows.len());
        for row in rows {
            match parse_trade(market, row, local_ns) {
                Some(trade) => trades.push(trade),
                None => {
                    warn!("whitebit: unreadable trade in {topic}");
                    let rejected = StreamObservation::TradeParseRejected {
                        topic: topic.clone(),
                    };
                    self.output.observe(rejected, local_ns).await?;
                }
            }
        }
        trades.sort_by_key(|trade| trade.0);
        let last = self.last_trades.get(market).copied();
        // The first push holds past trades. They are wanted only to fill what
        // a lost connection missed.
        if link.traded.insert(market.to_owned()) && last.is_none() {
            if let Some((newest, _)) = trades.last() {
                self.last_trades.insert(market.to_owned(), *newest);
            }
            return Ok(());
        }
        for (id, trade) in trades {
            if last.is_some_and(|last| id <= last) {
                continue;
            }
            self.last_trades.insert(market.to_owned(), id);
            self.output.send(MarketDataEvent::Trade(trade)).await?;
        }
        Ok(())
    }

    /// The market to subscribe again, when an update of its book was lost.
    async fn book(
        &mut self,
        params: &Value,
        link: &mut Link,
        local_ns: i64,
    ) -> Result<Option<String>, Gone> {
        let Some((mut book, update)) = parse_book(params, local_ns) else {
            warn!("whitebit: unreadable order book");
            // A push that cannot be read is a push that is lost.
            let market = params[2].as_str();
            return Ok(market
                .filter(|market| link.books.remove(*market).is_some())
                .map(str::to_owned));
        };
        let held = match book.kind {
            BookUpdateKind::Snapshot => {
                let held = Held {
                    update,
                    bids: Prices::new(),
                    asks: Prices::new(),
                };
                link.books.entry(book.symbol.clone()).insert_entry(held)
            }
            BookUpdateKind::Delta => {
                // Nothing to add to until the snapshot comes.
                let std::collections::hash_map::Entry::Occupied(held) =
                    link.books.entry(book.symbol.clone())
                else {
                    return Ok(None);
                };
                if book.prev_seq != Some(held.get().update) {
                    let expected = Some(held.remove().update);
                    self.output
                        .send(MarketDataEvent::Gap {
                            exchange: NAME.into(),
                            symbol: book.symbol.clone(),
                            expected,
                            got: book.prev_seq,
                        })
                        .await?;
                    return Ok(Some(book.symbol));
                }
                held
            }
        };
        let held = held.into_mut();
        held.update = update;
        held.apply(&mut book, self.depth as usize);
        self.output.send(MarketDataEvent::Book(book)).await?;
        Ok(None)
    }
}

/// The exchange's name of a unified symbol.
fn native(market: MarketType, symbol: &str) -> String {
    let symbol = symbol.trim().to_ascii_uppercase();
    let pair = symbol.split(':').next().unwrap_or_default();
    match pair.split_once('/') {
        Some((base, _)) if market == MarketType::Swap => format!("{base}{PERP}"),
        Some((base, quote)) => format!("{base}_{quote}"),
        None => symbol,
    }
}

fn selected_depth(requested: Option<u32>) -> u32 {
    let wanted = requested.unwrap_or(DEFAULT_DEPTH);
    DEPTHS
        .into_iter()
        .min_by_key(|depth| depth.abs_diff(wanted))
        .unwrap_or(DEFAULT_DEPTH)
}

fn parse_num(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|number: &f64| number.is_finite() && *number >= 0.0)
}

/// Seconds with a fraction, as milliseconds.
fn parse_ms(value: &Value) -> Option<i64> {
    Some((parse_num(value)? * 1_000.0) as i64)
}

fn parse_trade(market: &str, row: &Value, local_ns: i64) -> Option<(u64, PublicTrade)> {
    let id = row["id"].as_u64()?;
    let trade = PublicTrade {
        exchange: NAME.into(),
        symbol: market.to_owned(),
        trade_id: id.to_string(),
        price: parse_num(&row["price"]).filter(|price| *price > 0.0)?,
        quantity: parse_num(&row["amount"]).filter(|amount| *amount > 0.0)?,
        taker_side: match row["type"].as_str() {
            Some("buy") => TakerSide::Buy,
            Some("sell") => TakerSide::Sell,
            _ => TakerSide::Unknown,
        },
        ts_exchange_ms: parse_ms(&row["time"])?,
        ts_local_ns: local_ns,
    };
    Some((id, trade))
}

/// A book push and the number of its update.
fn parse_book(params: &Value, local_ns: i64) -> Option<(BookUpdate, u64)> {
    let full = params[0].as_bool()?;
    let data = &params[1];
    let update = data["update_id"].as_u64()?;
    let previous = data["past_update_id"].as_u64();
    if !full && previous.is_none() {
        return None;
    }
    let book = BookUpdate {
        exchange: NAME.into(),
        symbol: params[2].as_str()?.to_owned(),
        kind: match full {
            true => BookUpdateKind::Snapshot,
            false => BookUpdateKind::Delta,
        },
        bids: parse_levels(&data["bids"])?,
        asks: parse_levels(&data["asks"])?,
        first_seq: Some(update),
        last_seq: Some(update),
        prev_seq: previous.filter(|_| !full),
        ts_exchange_ms: parse_ms(&data["event_time"]).or_else(|| parse_ms(&data["timestamp"]))?,
        ts_local_ns: local_ns,
    };
    Some((book, update))
}

/// A side that did not change is left out of a push.
fn parse_levels(value: &Value) -> Option<Vec<OrderbookLevel>> {
    if value.is_null() {
        return Some(Vec::new());
    }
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
